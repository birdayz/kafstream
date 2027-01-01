//! All decisions of a consumer, without network and clock (K-21). [`Core`] is told what happens and when, and says what
//! to do in [`Core::jobs`]. The group protocols are in `classic` and `modern`.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::Duration;

use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::offset_commit_request::{
    OffsetCommitRequestPartition, OffsetCommitRequestTopic,
};
use kafka_protocol::messages::offset_fetch_request::{
    OffsetFetchRequestGroup, OffsetFetchRequestTopics,
};
use kafka_protocol::messages::offset_fetch_response::OffsetFetchResponseGroup;
use kafka_protocol::messages::{
    ConsumerGroupHeartbeatRequest, ConsumerGroupHeartbeatResponse, DescribeGroupsRequest,
    DescribeGroupsResponse, GroupId, HeartbeatRequest, HeartbeatResponse, JoinGroupRequest,
    JoinGroupResponse, LeaveGroupRequest, OffsetCommitRequest, OffsetCommitResponse,
    OffsetFetchRequest, SyncGroupRequest, SyncGroupResponse,
};
use rand::rngs::SmallRng;
use rand::{Rng, SeedableRng};
use tokio::sync::oneshot;
use tokio::time::Instant;
use uuid::Uuid;

use super::classic::Classic;
use super::modern::Modern;
use super::subscription::{Kind, Subscriptions};
use super::{
    ConsumerConfig, ConsumerError, Event, GroupProtocol, LeaveGroup, OffsetAndMetadata,
    OffsetReset, Position,
};
use crate::assignor::{PartitionAssignor, TopicPartition};
use crate::backoff::Backoff;
use crate::client::{str_bytes, topic_name};
use crate::{Error, Result};

pub(super) type Offsets = BTreeMap<TopicPartition, OffsetAndMetadata>;

/// What the consumer knows about the topics of the cluster.
#[derive(Debug, Clone, Default, PartialEq)]
pub(super) struct Topics(pub BTreeMap<String, Topic>);

#[derive(Debug, Clone, Default, PartialEq)]
pub(super) struct Topic {
    pub id: Uuid,
    pub internal: bool,
    pub error: Option<ResponseError>,
    /// For each partition, the racks of its replicas.
    pub partitions: Vec<Vec<String>>,
}

/// Something to do for the task around it.
#[derive(Debug)]
pub(super) enum Order {
    /// Finds the coordinator of the group and connects to it.
    FindCoordinator,
    /// Asks for the metadata of [`Core::interest`], from now or later.
    Refresh,
    /// To the coordinator, in this order.
    Join(JoinGroupRequest, Duration),
    Sync(SyncGroupRequest),
    Heartbeat(HeartbeatRequest),
    Leave(LeaveGroupRequest),
    DescribeGroup(DescribeGroupsRequest),
    ModernHeartbeat(ConsumerGroupHeartbeatRequest),
    Commit(OffsetCommitRequest),
    FetchOffsets(OffsetFetchRequest),
    /// Each leader answers a reset separately. None means we still need metadata.
    Reset(Option<i32>, BTreeMap<TopicPartition, OffsetReset>),
    EndOffset(TopicPartition),
    /// The names of topics.
    Resolve(Vec<Uuid>),
}

#[derive(Debug)]
pub(super) enum Answer {
    /// The coordinator is connected.
    Coordinator,
    Topics(Topics),
    Join(JoinGroupResponse),
    Sync(SyncGroupResponse),
    Heartbeat(HeartbeatResponse),
    Leave,
    DescribeGroup(DescribeGroupsResponse),
    ModernHeartbeat(ConsumerGroupHeartbeatResponse),
    Commit(OffsetCommitResponse),
    FetchOffsets(OffsetFetchResponseGroup),
    ListOffsets(BTreeMap<TopicPartition, Position>),
    ResetLeaders(BTreeSet<TopicPartition>),
    /// Those that the broker knows.
    Resolve(BTreeMap<Uuid, String>),
}

#[derive(Debug)]
pub(super) struct Job {
    pub id: u64,
    pub order: Order,
}

/// The member of the group as it was when a request was sent. An answer to a former self counts for nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Generation {
    /// Or the member epoch.
    pub id: i32,
    pub member: String,
    pub protocol: Option<String>,
}

impl Generation {
    pub const NO_ID: i32 = -1;

    pub fn none() -> Self {
        Generation {
            id: Self::NO_ID,
            member: String::new(),
            protocol: None,
        }
    }
}

/// What an answer belongs to.
pub(super) enum Purpose {
    FindCoordinator,
    Refresh,
    Join(Generation),
    Sync(Generation),
    Heartbeat(Generation),
    Leave,
    Owners(Generation),
    ModernHeartbeat {
        leaving: bool,
    },
    Commit(u64, Generation),
    FetchOffsets(u64),
    Reset(BTreeMap<TopicPartition, OffsetReset>),
    /// Where partitions end, for the lag.
    Ends,
    Resolve,
}

/// Who hears about a commit, and whether it is tried again.
pub(super) enum Committer {
    /// Tried again for as long as somebody waits.
    Sync(oneshot::Sender<Result<()>>),
    /// Once.
    Async(oneshot::Sender<Result<()>>),
    /// Every now and then.
    Interval,
    /// Before partitions go away. Tried again until then.
    Revocation,
}

pub(super) struct Commit {
    pub offsets: Offsets,
    pub by: Committer,
    pub attempts: u32,
    pub not_before: Instant,
    pub in_flight: bool,
}

type OffsetWaiter = oneshot::Sender<Result<BTreeMap<TopicPartition, Option<OffsetAndMetadata>>>>;

pub(super) enum Asker {
    /// Positions for new partitions.
    Positions,
    Application(OffsetWaiter),
}

pub(super) struct OffsetQuestion {
    /// With the numbers of [`Subscriptions::jumps`] of now.
    pub partitions: BTreeMap<TopicPartition, u64>,
    pub by: Asker,
    // A single application call can overlap a position lookup.
    duplicate: Option<OffsetWaiter>,
    pub attempts: u32,
    pub not_before: Instant,
    pub in_flight: bool,
}

/// Something that the application has to know before it goes on.
pub(super) struct Callback {
    pub event: Event,
    /// The application has it. When it comes back, it is done with it.
    pub delivered: bool,
    pub then: Then,
}

/// What happens when the application is done with an event.
pub(super) enum Then {
    /// Joins again, with these partitions.
    Join(BTreeSet<TopicPartition>),
    /// The next step of an assignment that has arrived.
    Assign {
        assigned: BTreeSet<TopicPartition>,
        added: BTreeSet<TopicPartition>,
    },
    /// Reads these.
    Enable(BTreeSet<TopicPartition>),
    /// For the new protocol.
    Modern,
}

pub(super) enum Coordinator {
    Unknown { retry_at: Option<Instant> },
    Looking,
    Known { rediscover_at: Option<Instant> },
}

/// Settings that are those of the [`Client`](crate::Client).
#[derive(Debug, Clone, Copy)]
pub(super) struct Times {
    pub request_timeout: Duration,
    pub retry_backoff: Duration,
    pub retry_backoff_max: Duration,
}

pub(super) struct Core {
    pub config: ConsumerConfig,
    pub times: Times,
    pub subscriptions: Subscriptions,
    pub topics: Topics,
    /// Its topics have an error that the application has to see.
    topic_error: Option<Error>,
    pub coordinator: Coordinator,
    coordinator_attempts: u32,
    pub classic: Classic,
    pub modern: Modern,
    /// The application has heard that everything is lost.
    pub modern_loss_told: bool,
    /// The last call of the application has come after everything that it got before. So that has been processed, and
    /// positions may be committed and partitions given away.
    pub polling: bool,
    /// It waits right now.
    pub in_poll: bool,
    /// The application waits for a position, and not for records.
    pub positions_wanted: bool,
    /// Reading has found out that a position is not good any more.
    pub positions_lost: bool,
    pub callback: Option<Callback>,
    pub failures: VecDeque<Error>,
    pub commits: BTreeMap<u64, Commit>,
    questions: BTreeMap<u64, OffsetQuestion>,
    resets: BTreeMap<TopicPartition, OffsetReset>,
    next_auto_commit: Instant,
    /// It stays like this until the end: another member has the same `group.instance.id`, for example.
    pub fatal: Option<Error>,
    /// Try again to get metadata.
    refresh_at: Option<Instant>,
    purposes: BTreeMap<u64, Purpose>,
    out: Vec<Job>,
    next_id: u64,
    rng: SmallRng,
    closing: Option<Closing>,
}

/// The consumer ends.
struct Closing {
    how: LeaveGroup,
    /// Then it ends anyway.
    until: Instant,
    /// Nothing more will be sent for close: the goodbye was sent or given up.
    left: bool,
}

impl Core {
    pub fn new(
        config: ConsumerConfig,
        times: Times,
        assignors: Vec<Box<dyn PartitionAssignor>>,
        seed: u64,
        now: Instant,
    ) -> Result<Self> {
        config.check()?;
        let mut rng = SmallRng::seed_from_u64(seed);
        let member_id = Uuid::from_u128(rng.r#gen()).to_string();
        Ok(Core {
            modern: Modern::new(&config, member_id, now),
            modern_loss_told: false,
            subscriptions: Subscriptions::new(config.auto_offset_reset),
            topics: Topics::default(),
            topic_error: None,
            coordinator: Coordinator::Unknown { retry_at: None },
            coordinator_attempts: 0,
            classic: Classic::new(&config, assignors, now)?,
            polling: false,
            in_poll: false,
            positions_wanted: false,
            positions_lost: false,
            callback: None,
            failures: VecDeque::new(),
            commits: BTreeMap::new(),
            questions: BTreeMap::new(),
            resets: BTreeMap::new(),
            next_auto_commit: now + config.auto_commit_interval,
            fatal: None,
            refresh_at: None,
            purposes: BTreeMap::new(),
            out: Vec::new(),
            next_id: 0,
            rng,
            closing: None,
            config,
            times,
        })
    }

    /// What to do since the last call.
    pub fn jobs(&mut self, leader: impl Fn(&TopicPartition) -> Option<i32>) -> Vec<Job> {
        let mut groups = BTreeMap::new();
        for (tp, strategy) in std::mem::take(&mut self.resets) {
            let group = groups.entry(leader(&tp)).or_insert_with(BTreeMap::new);
            group.insert(tp, strategy);
        }
        for (broker, asked) in groups {
            self.send(Order::Reset(broker, asked.clone()), Purpose::Reset(asked));
        }
        std::mem::take(&mut self.out)
    }

    pub fn send(&mut self, order: Order, purpose: Purpose) -> u64 {
        let id = self.id();
        self.purposes.insert(id, purpose);
        self.out.push(Job { id, order });
        id
    }

    fn id(&mut self) -> u64 {
        self.next_id += 1;
        self.next_id
    }

    /// Longer after each attempt, and never the same for all consumers.
    pub fn backoff(&mut self, attempts: u32) -> Duration {
        let backoff = Backoff::new(self.times.retry_backoff, self.times.retry_backoff_max);
        backoff.after(attempts, self.rng.r#gen())
    }

    pub(super) fn heartbeat_backoff(&mut self, attempts: u32) -> Duration {
        let backoff = Backoff::new(self.times.retry_backoff, self.times.retry_backoff_max);
        backoff.heartbeat_after(attempts, self.rng.r#gen(), self.config.max_poll_interval)
    }

    pub fn group_id(&self) -> Result<GroupId> {
        match &self.config.group_id {
            Some(id) => Ok(GroupId(str_bytes(id))),
            None => Err(Error::Config(
                "to use the group management or offset commit APIs, there has to be a group.id"
                    .into(),
            )),
        }
    }

    pub fn is_modern(&self) -> bool {
        self.config.group_protocol == GroupProtocol::Consumer
    }

    // What the application does.

    /// The application asks for records. Everything that it has got before is processed.
    pub fn begin_poll(&mut self, now: Instant) -> Result<()> {
        if matches!(self.subscriptions.kind(), Kind::None) {
            return Err(ConsumerError::State(
                "consumer is not subscribed to any topics or assigned any partitions".into(),
            )
            .into());
        }
        self.polling = true;
        self.classic.heartbeat.poll(now);
        self.modern.poll_until = now + self.config.max_poll_interval;
        if self.callback.as_ref().is_some_and(|c| c.delivered) {
            let callback = self.callback.take().expect("it is there");
            self.done_with(callback, now);
        }
        self.advance(now);
        Ok(())
    }

    /// What the application has to know before it gets more records.
    pub fn take_event(&mut self) -> Option<Result<Event>> {
        if let Some(callback) = &mut self.callback
            && !callback.delivered
        {
            callback.delivered = true;
            self.polling = false;
            return Some(Ok(callback.event.clone()));
        }
        if let Some(error) = self.fatal.clone() {
            return Some(Err(error));
        }
        let error = self.failures.pop_front()?;
        self.polling = false;
        Some(Err(error))
    }

    pub fn has_event(&self) -> bool {
        self.callback.as_ref().is_some_and(|c| !c.delivered)
            || self.fatal.is_some()
            || !self.failures.is_empty()
    }

    /// Tells the application something, and goes on when it is done with it.
    pub fn tell(&mut self, event: Event, then: Then) {
        debug_assert!(self.callback.is_none());
        self.callback = Some(Callback {
            event,
            delivered: false,
            then,
        });
    }

    fn done_with(&mut self, callback: Callback, now: Instant) {
        match callback.then {
            Then::Join(keep) => self.prepared(keep),
            Then::Assign { assigned, added } => self.assign(assigned, added, now),
            Then::Enable(added) => self.subscriptions.enable_awaiting_callback(&added),
            Then::Modern => self.modern_callback_done(&callback.event),
        }
    }

    /// Returns its number in `commits`, where it is until it has ended.
    pub fn commit(&mut self, offsets: Offsets, by: Committer, now: Instant) -> u64 {
        let id = self.id();
        if let Some(error) = self.fatal.clone() {
            answer_commit(by, Err(error));
            return id;
        }
        if let Some((tp, _)) = offsets.iter().find(|(_, o)| o.offset < 0) {
            let error = ConsumerError::State(format!("invalid offset for {}-{}", tp.0, tp.1));
            answer_commit(by, Err(error.into()));
            return id;
        }
        if offsets.is_empty()
            && self.is_modern()
            && matches!(by, Committer::Async(_) | Committer::Sync(_))
        {
            // The application waits for its last async result, not for the whole queue.
            answer_commit(by, Ok(()));
            return id;
        }
        let commit = Commit {
            offsets,
            by,
            attempts: 0,
            not_before: now,
            in_flight: false,
        };
        self.commits.insert(id, commit);
        self.send_commits(now);
        id
    }

    /// Returns true if this caller follows just one attempt of another lookup.
    pub fn committed(
        &mut self,
        partitions: BTreeSet<TopicPartition>,
        by: Asker,
        now: Instant,
    ) -> bool {
        if self.is_modern()
            && let Some(question) = self.questions.values_mut().find(|q| {
                matches!(q.by, Asker::Positions) && q.partitions.keys().eq(partitions.iter())
            })
            && let Asker::Application(waiting) = by
        {
            question.duplicate = Some(waiting);
            return true;
        }
        let id = self.id();
        let partitions = partitions.into_iter().map(|tp| {
            let jumps = self.subscriptions.jumps(&tp);
            (tp, jumps)
        });
        let question = OffsetQuestion {
            partitions: partitions.collect(),
            by,
            duplicate: None,
            attempts: 0,
            not_before: now,
            in_flight: false,
        };
        self.questions.insert(id, question);
        self.send_questions(now);
        false
    }

    // What happens.

    /// Does everything that can be done now.
    pub fn advance(&mut self, now: Instant) {
        // Once commits drain, do not start an ordinary heartbeat ahead of the leave.
        if self.is_modern() && self.closing.is_some() && self.commits.is_empty() {
            self.advance_closing(now);
            return;
        }
        if self.refresh_at.is_some_and(|at| at <= now) {
            self.refresh();
        }
        let settled = match self.is_modern() {
            true => self.advance_modern(now),
            false => self.advance_classic(now),
        };
        let settled =
            settled && self.polling && self.failures.is_empty() && self.callback.is_none();
        if settled {
            self.auto_commit(now);
        }
        if settled || self.positions_wanted {
            self.update_positions(now);
        }
        self.send_commits(now);
        self.send_questions(now);
        self.advance_closing(now);
        self.find_coordinator_if_needed(now);
    }

    /// When to call [`Core::advance`] if nothing else happens.
    pub fn wake_at(&self, now: Instant) -> Option<Instant> {
        let mut at = Vec::new();
        at.extend(self.refresh_at);
        at.extend(self.closing.as_ref().map(|c| c.until));
        match self.is_modern() {
            true => at.extend(self.modern.wake_at(self.in_poll)),
            false => at.extend(self.classic_wake_at()),
        }
        at.extend(self.subscriptions.next_retry());
        if self.polling && self.config.auto_commit() {
            at.push(self.next_auto_commit);
        }
        if let Coordinator::Unknown { retry_at } = self.coordinator {
            at.extend(retry_at);
        }
        let waiting = self.commits.values().filter(|c| !c.in_flight);
        at.extend(waiting.map(|c| c.not_before));
        let waiting = self.questions.values().filter(|q| !q.in_flight);
        at.extend(waiting.map(|q| q.not_before));
        at.into_iter().filter(|at| *at > now).min()
    }

    pub fn answer(&mut self, id: u64, now: Instant, result: Result<Answer>) {
        let Some(purpose) = self.purposes.remove(&id) else {
            return;
        };
        match (purpose, result) {
            (Purpose::FindCoordinator, result) => self.found_coordinator(result.map(|_| ()), now),
            (Purpose::Refresh, result) => match result {
                Ok(Answer::Topics(topics)) => {
                    self.on_topics(topics);
                    self.fresh_topics(id, now);
                }
                Ok(_) => {}
                Err(error) => {
                    tracing::debug!("no metadata: {error}");
                    let backoff = self.backoff(0);
                    self.refresh_at = Some(now + backoff);
                }
            },
            (Purpose::Join(sent), Ok(Answer::Join(resp))) => self.on_join(resp, &sent, now),
            (Purpose::Join(_), Err(e)) => {
                self.lost_coordinator(&e);
                self.join_failed(e, now);
            }
            (Purpose::Sync(sent), Ok(Answer::Sync(resp))) => self.on_sync(resp, &sent, now),
            (Purpose::Sync(_), Err(e)) => {
                self.lost_coordinator(&e);
                self.join_failed(e, now);
            }
            (Purpose::Heartbeat(sent), Ok(Answer::Heartbeat(resp))) => {
                self.on_heartbeat(resp, &sent, now);
            }
            (Purpose::Heartbeat(_), Err(e)) => {
                self.lost_coordinator(&e);
                self.heartbeat_failed(now);
            }
            (Purpose::Commit(commit, sent), result) => {
                let result = result.and_then(|a| match a {
                    Answer::Commit(resp) => self.check_commit(&resp, &sent),
                    _ => Err(Error::protocol("not the answer to a commit")),
                });
                self.lost_coordinator_if(&result);
                self.committed_or_not(commit, result, now);
            }
            (Purpose::FetchOffsets(question), result) => {
                let result = result.and_then(|a| match a {
                    Answer::FetchOffsets(resp) => self.check_offsets(resp),
                    _ => Err(Error::protocol("not the answer to a question for offsets")),
                });
                // Unlike OffsetCommit, an OffsetFetch timeout reply does not move the coordinator.
                if let Err(error) = &result
                    && error.code() != Some(ResponseError::RequestTimedOut)
                {
                    self.lost_coordinator(error);
                }
                self.got_offsets(question, result, now);
            }
            (Purpose::Ends, Ok(Answer::ListOffsets(found))) => {
                let ends = found.into_iter().map(|(tp, p)| (tp, p.offset));
                self.on_ends(&ends.collect());
            }
            (Purpose::Ends, Err(e)) => tracing::debug!("where partitions end is not known: {e}"),
            (Purpose::Reset(asked), result) => self.got_resets(&asked, result, now),
            (Purpose::Owners(sent), result) => {
                let result = result.and_then(|a| match a {
                    Answer::DescribeGroup(resp) => Ok(resp),
                    _ => Err(Error::protocol("an answer to another request")),
                });
                self.on_owners(result, &sent, now);
            }
            (Purpose::Leave, Err(e)) => self.lost_coordinator(&e),
            (Purpose::Leave, Ok(_)) => {}
            (Purpose::ModernHeartbeat { leaving: true }, _) => {}
            (Purpose::ModernHeartbeat { .. }, result) => {
                let result = result.and_then(|a| match a {
                    Answer::ModernHeartbeat(resp) => Ok(resp),
                    _ => Err(Error::protocol("not the answer to a heartbeat")),
                });
                self.on_modern_heartbeat(id, result, now);
            }
            (Purpose::Resolve, Ok(Answer::Resolve(names))) => self.on_names(Ok(names), now),
            (Purpose::Resolve, Err(e)) => self.on_names(Err(e), now),
            // Our own task never mixes them up.
            (_, Ok(_)) => debug_assert!(false, "an answer to something else"),
        }
        self.advance(now);
    }

    /// Commits, leaves the group and waits for the answers. The application gets nothing any more.
    pub fn close(&mut self, how: LeaveGroup, until: Instant, now: Instant) {
        self.end_with(how, until, self.config.auto_commit(), now);
    }

    /// The same without a commit.
    pub fn abandon(&mut self, until: Instant, now: Instant) {
        self.end_with(LeaveGroup::Default, until, false, now);
    }

    fn end_with(&mut self, how: LeaveGroup, until: Instant, commit: bool, now: Instant) {
        self.polling = false;
        self.callback = None;
        if commit {
            let offsets = self.subscriptions.all_consumed();
            self.commit(offsets, Committer::Revocation, now);
        }
        let left = false;
        self.closing = Some(Closing { how, until, left });
        self.advance(now);
    }

    fn advance_closing(&mut self, now: Instant) {
        let Some(closing) = &mut self.closing else {
            return;
        };
        let expired = now >= closing.until;
        if !closing.left && (expired || self.commits.is_empty()) {
            self.commits.clear();
            // Java's dynamic REMAIN_IN_GROUP disables the immediate leave path, but the
            // ordinary urgent path still sends the leave when the pending heartbeat ends.
            if closing.how == LeaveGroup::Never
                && self.config.group_instance_id.is_none()
                && self.modern.heartbeat_pending()
            {
                closing.left = expired;
                return;
            }
            closing.left = true;
            let how = closing.how;
            if self.subscriptions.has_group_assignment() {
                self.drop_partitions();
                self.leave(how, "the consumer is being closed");
            }
        }
    }

    /// After [`Core::close`], when there is nothing left to wait for.
    pub fn is_closed(&self, now: Instant) -> bool {
        let done = |c: &Closing| c.left && (now >= c.until || !self.is_busy());
        self.closing.as_ref().is_some_and(done)
    }

    /// Whether requests to the coordinator are on their way or are waiting for it.
    fn is_busy(&self) -> bool {
        !self.commits.is_empty()
            || self.purposes.values().any(|p| {
                matches!(
                    p,
                    Purpose::Leave | Purpose::ModernHeartbeat { leaving: true }
                )
            })
    }

    // Metadata.

    /// The topics that we need, or `None` for all of them.
    pub fn interest(&self) -> Option<BTreeSet<String>> {
        match self.subscriptions.kind() {
            Kind::Pattern(_) => None,
            Kind::RemotePattern(_) => {
                let assigned = self.subscriptions.assigned().into_iter();
                Some(assigned.map(|(topic, _)| topic).collect())
            }
            _ => Some(self.subscriptions.metadata_topics()),
        }
    }

    /// Gets metadata that is not older than now. Returns its number for [`Core::fresh_topics`].
    pub fn refresh(&mut self) -> u64 {
        self.refresh_at = None;
        self.send(Order::Refresh, Purpose::Refresh)
    }

    /// An offset reset has its own reply. Once we have a position, the fetcher just waits for the leader.
    pub fn metadata_failed(&mut self, error: Error, known: impl Fn(&TopicPartition) -> bool) {
        let mut targets = self.subscriptions.targets();
        if self.failures.is_empty() && targets.any(|(tp, target)| !target.paused && !known(tp)) {
            self.failures.push_back(error);
        }
    }

    pub fn on_topics(&mut self, topics: Topics) {
        let changed = self.topics != topics;
        self.topics = topics;
        if let Kind::Pattern(_) = self.subscriptions.kind() {
            self.match_pattern();
        }
        if changed {
            self.check_topic_errors();
        }
        self.classic
            .take_snapshot(&self.config, &self.subscriptions, &self.topics);
    }

    pub fn match_pattern(&mut self) {
        let Kind::Pattern(pattern) = self.subscriptions.kind() else {
            return;
        };
        let internal = !self.config.exclude_internal_topics;
        let matching = self.topics.0.iter().filter(|(name, topic)| {
            topic.error.is_none() && (internal || !topic.internal) && pattern.is_match(name)
        });
        let matching = matching.map(|(name, _)| name.clone()).collect();
        self.subscriptions.subscribe_from_pattern(matching);
    }

    fn check_topic_errors(&mut self) {
        let wanted = self.interest();
        let with = |error: ResponseError| -> Vec<String> {
            let topics = self.topics.0.iter().filter(|(name, topic)| {
                topic.error == Some(error) && wanted.as_ref().is_none_or(|w| w.contains(*name))
            });
            topics.map(|(name, _)| name.clone()).collect()
        };
        let denied = with(ResponseError::TopicAuthorizationFailed);
        let invalid = with(ResponseError::InvalidTopicException);
        self.topic_error = match (denied.is_empty(), invalid.is_empty()) {
            (true, true) => None,
            (false, _) => Some(ConsumerError::TopicAuthorization(denied).into()),
            (true, false) => Some(ConsumerError::InvalidTopics(invalid).into()),
        };
        self.failures.extend(self.topic_error.take());
    }

    // The coordinator.

    pub fn is_coordinator_known(&self) -> bool {
        matches!(self.coordinator, Coordinator::Known { .. })
    }

    pub fn forget_coordinator(&mut self) {
        if let Coordinator::Known { rediscover_at } = self.coordinator {
            self.coordinator = Coordinator::Unknown {
                retry_at: rediscover_at,
            };
        }
    }

    fn lost_coordinator_if<T>(&mut self, result: &Result<T>) {
        if let Err(e) = result {
            self.lost_coordinator(e);
        }
    }

    /// If this error means that it has to be looked up again.
    pub fn lost_coordinator(&mut self, error: &Error) {
        let gone = match error.code() {
            Some(code) => matches!(
                code,
                ResponseError::CoordinatorNotAvailable
                    | ResponseError::NotCoordinator
                    | ResponseError::RequestTimedOut
            ),
            None => error.is_disconnect() || error.is_timeout(),
        };
        if gone {
            self.forget_coordinator();
        }
    }

    fn find_coordinator_if_needed(&mut self, now: Instant) {
        let Coordinator::Unknown { retry_at } = self.coordinator else {
            return;
        };
        let member = match self.is_modern() {
            true => self.modern.needs_coordinator(),
            false => self.classic_needs_coordinator(),
        };
        let needed = member
            || self
                .commits
                .values()
                .any(|c| !c.in_flight && !c.offsets.is_empty())
            || self.questions.values().any(|q| !q.in_flight);
        if needed && self.config.group_id.is_some() && retry_at.is_none_or(|at| at <= now) {
            self.coordinator = Coordinator::Looking;
            self.send(Order::FindCoordinator, Purpose::FindCoordinator);
        }
    }

    fn found_coordinator(&mut self, result: Result<()>, now: Instant) {
        let Err(error) = result else {
            // The broker that was found may immediately answer that it is not the coordinator.
            let rediscover_at = self.is_modern().then(|| now + self.backoff(0));
            self.coordinator = Coordinator::Known { rediscover_at };
            self.coordinator_attempts = 0;
            self.classic.heartbeat.reset_session(now);
            return;
        };
        let backoff = self.backoff(self.coordinator_attempts);
        self.coordinator_attempts += 1;
        self.coordinator = Coordinator::Unknown {
            retry_at: Some(now + backoff),
        };
        let is_final = !error.is_retriable();
        let mut heard = false;
        for id in self.commits.keys().copied().collect::<Vec<_>>() {
            let once = matches!(
                self.commits[&id].by,
                Committer::Async(_) | Committer::Interval
            );
            if is_final || once {
                heard |= !matches!(
                    self.commits[&id].by,
                    Committer::Interval | Committer::Revocation
                );
                self.committed_or_not(id, Err(error.clone()), now);
            }
        }
        if is_final {
            for id in self.questions.keys().copied().collect::<Vec<_>>() {
                heard |= matches!(self.questions[&id].by, Asker::Application(_));
                self.got_offsets(id, Err(error.clone()), now);
            }
            if !heard && self.failures.is_empty() {
                self.failures.push_back(error);
            }
        }
    }

    // Commits.

    pub fn auto_commit(&mut self, now: Instant) {
        if !self.config.auto_commit() || now < self.next_auto_commit {
            return;
        }
        let mut commits = self.commits.values();
        if self.is_modern() && commits.any(|c| matches!(c.by, Committer::Interval)) {
            return;
        }
        self.next_auto_commit = now + self.config.auto_commit_interval;
        let offsets = self.subscriptions.all_consumed();
        if !offsets.is_empty() {
            self.commit(offsets, Committer::Interval, now);
        }
    }

    pub fn restart_auto_commit(&mut self, now: Instant) {
        self.next_auto_commit = now + self.config.auto_commit_interval;
    }

    /// As whom to commit, or why it cannot be done now.
    fn committing_as(&self) -> Result<Generation> {
        if !self.subscriptions.has_group_assignment() {
            return Ok(Generation::none());
        }
        match self.is_modern() {
            true => self.modern.committing_as(),
            false => self.classic.stable_generation(),
        }
    }

    fn send_commits(&mut self, now: Instant) {
        let ids: Vec<u64> = self.commits.keys().copied().collect();
        for id in ids {
            let commit = &self.commits[&id];
            if commit.offsets.is_empty() {
                // Waits only for those that were sent before.
                if self.commits.keys().next() == Some(&id) {
                    let commit = self.commits.remove(&id).expect("it is there");
                    answer_commit(commit.by, Ok(()));
                }
                continue;
            }
            if let Committer::Sync(waiting) = &commit.by
                && !commit.in_flight
                && waiting.is_closed()
            {
                self.commits.remove(&id);
                continue;
            }
            if commit.in_flight || commit.not_before > now || !self.is_coordinator_known() {
                continue;
            }
            let generation = match self.committing_as() {
                Ok(generation) => generation,
                Err(e) => {
                    self.committed_or_not(id, Err(e), now);
                    continue;
                }
            };
            let request = match self.commit_request(&self.commits[&id].offsets, &generation) {
                Ok(request) => request,
                Err(e) => {
                    self.committed_or_not(id, Err(e), now);
                    continue;
                }
            };
            self.commits.get_mut(&id).expect("it is there").in_flight = true;
            self.send(Order::Commit(request), Purpose::Commit(id, generation));
        }
    }

    fn commit_request(&self, offsets: &Offsets, as_: &Generation) -> Result<OffsetCommitRequest> {
        let mut topics: BTreeMap<&str, Vec<OffsetCommitRequestPartition>> = BTreeMap::new();
        for ((topic, partition), offset) in offsets {
            topics.entry(topic).or_default().push(
                OffsetCommitRequestPartition::default()
                    .with_partition_index(*partition)
                    .with_committed_offset(offset.offset)
                    .with_committed_leader_epoch(offset.leader_epoch.unwrap_or(-1))
                    .with_committed_metadata(Some(str_bytes(&offset.metadata))),
            );
        }
        let topics = topics.into_iter().map(|(topic, partitions)| {
            OffsetCommitRequestTopic::default()
                .with_name(topic_name(topic))
                .with_partitions(partitions)
        });
        let instance = match self.subscriptions.has_group_assignment() {
            true => self.config.group_instance_id.as_deref().map(str_bytes),
            false => None,
        };
        Ok(OffsetCommitRequest::default()
            .with_group_id(self.group_id()?)
            .with_generation_id_or_member_epoch(as_.id)
            .with_member_id(str_bytes(&as_.member))
            .with_group_instance_id(instance)
            .with_topics(topics.collect()))
    }

    fn check_commit(&mut self, resp: &OffsetCommitResponse, sent: &Generation) -> Result<()> {
        let mut denied = BTreeSet::new();
        for topic in &resp.topics {
            for partition in &topic.partitions {
                let Some(error) = ResponseError::try_from_code(partition.error_code) else {
                    continue;
                };
                match error {
                    ResponseError::TopicAuthorizationFailed => {
                        denied.insert(topic.name.0.to_string());
                    }
                    ResponseError::FencedInstanceId
                    | ResponseError::UnknownMemberId
                    | ResponseError::IllegalGeneration
                    | ResponseError::RebalanceInProgress
                        if !self.is_modern() =>
                    {
                        return Err(self.commit_refused(error, sent));
                    }
                    ResponseError::UnknownMemberId => {
                        let text = "the group does not know this member any more";
                        return Err(ConsumerError::CommitFailed(text).into());
                    }
                    ResponseError::CoordinatorNotAvailable
                    | ResponseError::NotCoordinator
                    | ResponseError::RequestTimedOut
                    | ResponseError::CoordinatorLoadInProgress
                    | ResponseError::UnknownTopicOrPartition => {
                        return Err(Error::broker("OffsetCommit", error));
                    }
                    _ => {
                        // Both Java coordinators treat unexpected codes as final, even if a
                        // different request could retry them. Keep ordinary broker errors intact.
                        let failure = Error::broker("OffsetCommit", error);
                        if failure.is_retriable() {
                            return Err(Error::protocol(format!("unexpected {failure}")));
                        }
                        return Err(failure);
                    }
                }
            }
        }
        match denied.is_empty() {
            true => Ok(()),
            false => Err(ConsumerError::TopicAuthorization(denied.into_iter().collect()).into()),
        }
    }

    fn committed_or_not(&mut self, id: u64, result: Result<()>, now: Instant) {
        let Some(mut commit) = self.commits.remove(&id) else {
            return;
        };
        let code = result.as_ref().err().and_then(Error::code);
        // The broker has given us a new epoch while the commit was on its way.
        let stale = code == Some(ResponseError::StaleMemberEpoch);
        let again = match commit.by {
            Committer::Revocation => {
                // Its topic is probably gone.
                let gone = code == Some(ResponseError::UnknownTopicOrPartition) && self.is_modern();
                (!gone && matches!(&result, Err(e) if e.is_retriable()))
                    || (stale && self.modern.epoch > 0)
            }
            _ => matches!(&result, Err(e) if e.is_retriable()),
        };
        let result = match stale && !again {
            true => Err(ConsumerError::CommitFailed(
                "the member has a newer epoch, so its partitions may have changed",
            )
            .into()),
            false => result,
        };
        match commit.by {
            Committer::Sync(_) | Committer::Revocation if again => {
                let backoff = self.backoff(commit.attempts);
                commit.attempts += 1;
                commit.not_before = now + backoff;
                commit.in_flight = false;
                self.commits.insert(id, commit);
            }
            Committer::Interval => {
                if let Err(error) = &result {
                    tracing::warn!("committing in the background failed: {error}");
                }
                // The modern interval keeps its deadline on a raw broker error.
                if again && !self.is_modern() {
                    self.next_auto_commit = now + self.times.retry_backoff;
                }
                self.remember_fencing(&result);
            }
            Committer::Revocation => {
                if let Err(error) = result {
                    tracing::error!("committing before a rebalance failed: {error}");
                }
            }
            Committer::Sync(_) => answer_commit(commit.by, result),
            Committer::Async(_) => {
                self.remember_fencing(&result);
                answer_commit(commit.by, result);
            }
        }
    }

    fn remember_fencing(&mut self, result: &Result<()>) {
        if let Err(error) = result
            && error.code() == Some(ResponseError::FencedInstanceId)
        {
            self.fatal = Some(error.clone());
        }
    }

    // Positions.

    fn update_positions(&mut self, now: Instant) {
        if self.subscriptions.has_all_positions() {
            return;
        }
        let initializing = self.subscriptions.initializing();
        if !initializing.is_empty() {
            if self.config.group_id.is_none() {
                self.nothing_committed(&initializing);
            } else {
                let mut asked = self.questions.values();
                if !asked.any(|q| matches!(q.by, Asker::Positions)) {
                    self.committed(initializing, Asker::Positions, now);
                }
                // The others wait for it as well, as in Java.
                return;
            }
        }
        let resets = self.subscriptions.needing_reset(now);
        if !resets.is_empty() {
            let partitions = resets.iter().map(|(tp, _)| tp.clone()).collect();
            // In case that no answer comes.
            let later = now + self.times.request_timeout;
            self.subscriptions.retry_reset_at(&partitions, later);
            self.resets.extend(resets);
        }
    }

    fn nothing_committed(&mut self, partitions: &BTreeSet<TopicPartition>) {
        if let Err(error) = self.subscriptions.reset_initializing(partitions)
            && self.failures.is_empty()
        {
            self.failures.push_back(error.into());
        }
    }

    fn send_questions(&mut self, now: Instant) {
        let ids: Vec<u64> = self.questions.keys().copied().collect();
        for id in ids {
            let question = &self.questions[&id];
            if let Asker::Application(waiting) = &question.by
                && !question.in_flight
                && waiting.is_closed()
            {
                self.questions.remove(&id);
                continue;
            }
            if question.in_flight || question.not_before > now || !self.is_coordinator_known() {
                continue;
            }
            let mut topics: BTreeMap<&str, Vec<i32>> = BTreeMap::new();
            for (topic, partition) in question.partitions.keys() {
                topics.entry(topic).or_default().push(*partition);
            }
            let topics = topics.into_iter().map(|(topic, partitions)| {
                OffsetFetchRequestTopics::default()
                    .with_name(topic_name(topic))
                    .with_partition_indexes(partitions)
            });
            let mut group = OffsetFetchRequestGroup::default()
                .with_group_id(self.group_id().unwrap_or_default())
                .with_topics(Some(topics.collect()));
            if self.is_modern() && self.modern.epoch > 0 {
                group.member_id = Some(str_bytes(&self.modern.id));
                group.member_epoch = self.modern.epoch;
            }
            let request = OffsetFetchRequest::default()
                .with_require_stable(true)
                .with_groups(vec![group]);
            self.questions.get_mut(&id).expect("it is there").in_flight = true;
            self.send(Order::FetchOffsets(request), Purpose::FetchOffsets(id));
        }
    }

    fn check_offsets(
        &mut self,
        group: OffsetFetchResponseGroup,
    ) -> Result<BTreeMap<TopicPartition, Option<OffsetAndMetadata>>> {
        const CONTEXT: &str = "OffsetFetch";
        crate::error::check(CONTEXT, group.error_code)?;
        let mut offsets = BTreeMap::new();
        let mut denied = BTreeSet::new();
        let mut unstable = None;
        for topic in group.topics {
            let name = topic.name.0.to_string();
            for p in topic.partitions {
                let tp = (name.clone(), p.partition_index);
                match ResponseError::try_from_code(p.error_code) {
                    None if p.committed_offset >= 0 => {
                        let offset = OffsetAndMetadata {
                            offset: p.committed_offset,
                            leader_epoch: Some(p.committed_leader_epoch).filter(|e| *e >= 0),
                            metadata: p.metadata.map_or(String::new(), |m| m.to_string()),
                        };
                        offsets.insert(tp, Some(offset));
                    }
                    None => drop(offsets.insert(tp, None)),
                    Some(ResponseError::TopicAuthorizationFailed) => {
                        denied.insert(name.clone());
                    }
                    Some(ResponseError::UnstableOffsetCommit) => {
                        unstable =
                            Some(Error::broker(CONTEXT, ResponseError::UnstableOffsetCommit));
                    }
                    // Java does not try this again.
                    Some(ResponseError::UnknownTopicOrPartition) => {
                        let text = format!("topic or partition {}-{} does not exist", tp.0, tp.1);
                        return Err(ConsumerError::State(text).into());
                    }
                    Some(error) => {
                        let text = format!("no committed offset for {}-{}: {error}", tp.0, tp.1);
                        return Err(ConsumerError::State(text).into());
                    }
                }
            }
        }
        if !denied.is_empty() {
            return Err(ConsumerError::TopicAuthorization(denied.into_iter().collect()).into());
        }
        unstable.map_or(Ok(offsets), Err)
    }

    fn got_offsets(
        &mut self,
        id: u64,
        result: Result<BTreeMap<TopicPartition, Option<OffsetAndMetadata>>>,
        now: Instant,
    ) {
        let Some(mut question) = self.questions.remove(&id) else {
            return;
        };
        let retry = result.as_ref().is_err_and(|e| {
            let stale = e.code() == Some(ResponseError::StaleMemberEpoch);
            e.is_retriable() || (stale && self.modern.epoch > 0)
        });
        // Java chains the duplicate future to this attempt only. It never follows a retry.
        if let Some(waiting) = question.duplicate.take()
            && !retry
        {
            drop(waiting.send(result.clone()));
        }
        // Somebody else may have had a partition since we have asked, and have gone on.
        if matches!(question.by, Asker::Positions) {
            question
                .partitions
                .retain(|tp, jumps| self.subscriptions.jumps(tp) == *jumps);
            if question.partitions.is_empty() {
                return;
            }
        }
        if retry {
            let backoff = self.backoff(question.attempts);
            question.attempts += 1;
            question.not_before = now + backoff;
            question.in_flight = false;
            self.questions.insert(id, question);
            return;
        }
        match (question.by, result) {
            (Asker::Application(waiting), result) => drop(waiting.send(result)),
            (Asker::Positions, Ok(offsets)) => {
                let mut missing = BTreeSet::new();
                for tp in question.partitions.into_keys() {
                    match offsets.get(&tp).cloned().flatten() {
                        Some(offset) => {
                            let position = Position {
                                offset: offset.offset,
                                epoch: offset.leader_epoch,
                            };
                            self.subscriptions.seek_to_committed(&tp, position);
                        }
                        None => drop(missing.insert(tp)),
                    }
                }
                self.nothing_committed(&missing);
            }
            (Asker::Positions, Err(error)) => self.failures.push_back(error),
        }
    }

    fn got_resets(
        &mut self,
        asked: &BTreeMap<TopicPartition, OffsetReset>,
        result: Result<Answer>,
        now: Instant,
    ) {
        let found = match result {
            Ok(Answer::ListOffsets(found)) => found,
            Ok(Answer::ResetLeaders(known)) => {
                // No ListOffsets request has been sent for these partitions yet.
                let missing = asked
                    .keys()
                    .filter(|tp| !known.contains(*tp))
                    .cloned()
                    .collect();
                self.subscriptions
                    .retry_reset_at(&missing, now + self.times.retry_backoff);
                self.subscriptions.retry_reset_at(&known, now);
                return;
            }
            Ok(_) => return,
            Err(error) => {
                if !error.is_retriable() {
                    self.failures.push_back(error);
                }
                BTreeMap::new()
            }
        };
        for (tp, position) in &found {
            if let Some(strategy) = asked.get(tp) {
                self.subscriptions
                    .seek_after_reset(tp, *position, *strategy);
            }
        }
        let missing = asked.keys().filter(|tp| !found.contains_key(*tp));
        let missing = missing.cloned().collect();
        self.subscriptions
            .retry_reset_at(&missing, now + self.times.retry_backoff);
    }
}

pub(super) fn answer_commit(by: Committer, result: Result<()>) {
    match by {
        // It may have stopped waiting.
        Committer::Sync(waiting) | Committer::Async(waiting) => drop(waiting.send(result)),
        Committer::Interval | Committer::Revocation => {}
    }
}
