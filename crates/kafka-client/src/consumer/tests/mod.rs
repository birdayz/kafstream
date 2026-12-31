//! Tests of the Java client that run on [`Core`] directly: nothing is sent, and time is a number. They come from Apache
//! Kafka 4.1.1 and stay under its license, see `tests/java/LICENSE-kafka`.

mod commits;
mod coordinator;
mod modern;
mod poll;
mod positions;
mod settings;
mod subscription;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::join_group_response::JoinGroupResponseMember;
use kafka_protocol::messages::offset_commit_response::{
    OffsetCommitResponsePartition, OffsetCommitResponseTopic,
};
use kafka_protocol::messages::offset_fetch_response::{
    OffsetFetchResponseGroup, OffsetFetchResponsePartitions, OffsetFetchResponseTopics,
};
use kafka_protocol::messages::{
    ConsumerGroupHeartbeatResponse, HeartbeatResponse, JoinGroupRequest, JoinGroupResponse,
    LeaveGroupResponse, OffsetCommitResponse, OffsetFetchResponse, SyncGroupRequest,
    SyncGroupResponse,
};
use parking_lot::Mutex;
use tokio::sync::oneshot;
use tokio::time::Instant;

use super::core::{
    Answer, Asker, Committer, Core, Generation, Job, Offsets, Order, Times, Topic, Topics,
};
use super::*;
use crate::assignor::{
    Assignment, Assignments, Cluster, PartitionAssignor, RebalanceProtocol, Subscription,
};
use crate::client::{str_bytes, topic_name};
use crate::{Error, Result};

const GROUP: &str = "test-group";
const MEMBER: &str = "consumer";
const SESSION: Duration = Duration::from_secs(10);
const HEARTBEAT: Duration = Duration::from_secs(5);
const REBALANCE: Duration = Duration::from_secs(60);
const BACKOFF: Duration = Duration::from_millis(100);
const AUTO_COMMIT: Duration = Duration::from_secs(2);
const TIMES: Times = Times {
    request_timeout: Duration::from_secs(30),
    retry_backoff: BACKOFF,
    retry_backoff_max: Duration::from_secs(1),
};
const LONG: Duration = Duration::from_secs(3600);
const BOTH: [RebalanceProtocol; 2] = [RebalanceProtocol::Eager, RebalanceProtocol::Cooperative];

fn tp(topic: &str, partition: i32) -> TopicPartition {
    (topic.into(), partition)
}

fn t1p() -> TopicPartition {
    tp("test1", 0)
}

fn t2p() -> TopicPartition {
    tp("test2", 0)
}

fn set<T: Ord>(all: impl IntoIterator<Item = T>) -> BTreeSet<T> {
    all.into_iter().collect()
}

fn names(all: &[&str]) -> BTreeSet<String> {
    all.iter().map(ToString::to_string).collect()
}

/// A cluster with these topics and numbers of partitions.
fn topics(all: &[(&str, usize)]) -> Topics {
    let topics = all.iter().map(|(name, partitions)| {
        let topic = Topic {
            partitions: vec![Vec::new(); *partitions],
            ..Topic::default()
        };
        (name.to_string(), topic)
    });
    Topics(topics.collect())
}

fn failed_topic(error: ResponseError) -> Topic {
    Topic {
        error: Some(error),
        ..Topic::default()
    }
}

type MockState = (
    BTreeMap<String, Vec<TopicPartition>>,
    BTreeSet<Option<String>>,
    usize,
);

/// Assigns what the test says.
#[derive(Clone)]
struct Mock {
    name: &'static str,
    protocols: Vec<RebalanceProtocol>,
    /// What everybody gets, and the racks that the members have named.
    state: Arc<Mutex<MockState>>,
}

impl Mock {
    fn new(protocols: &[RebalanceProtocol]) -> Self {
        Mock {
            name: "consumer-mock-assignor",
            protocols: protocols.to_vec(),
            state: Arc::default(),
        }
    }

    fn prepare(&self, assignments: &[(&str, Vec<TopicPartition>)]) {
        let assignments = assignments.iter().map(|(m, p)| (m.to_string(), p.clone()));
        self.state.lock().0 = assignments.collect();
    }
}

impl PartitionAssignor for Mock {
    fn name(&self) -> &str {
        self.name
    }

    fn protocols(&self) -> &[RebalanceProtocol] {
        &self.protocols
    }

    fn assign(&mut self, _: &Cluster, members: &[(String, Subscription)]) -> Assignments {
        let mut state = self.state.lock();
        state.1 = members.iter().map(|(_, m)| m.rack.clone()).collect();
        state.2 += 1;
        let all = state.0.iter().map(|(member, partitions)| {
            let assignment = Assignment {
                partitions: partitions.clone(),
                user_data: None,
            };
            (member.clone(), assignment)
        });
        all.collect()
    }
}

type Check = Box<dyn FnOnce(&Order)>;

/// A broker that says what the test has written down, one answer after the other, and an application that asks for records.
struct Rig {
    core: Core,
    now: Instant,
    script: VecDeque<(&'static str, Check, Result<Answer>)>,
    /// Requests without an answer yet.
    waiting: Vec<Job>,
    /// What the next requests for the coordinator get. Then it is always there.
    lookups: VecDeque<Result<()>>,
    /// The answers to requests for metadata. The last one stays.
    metadata: VecDeque<Topics>,
    /// What the application was told.
    events: Vec<Event>,
    mock: Mock,
    sent: Vec<&'static str>,
}

fn config() -> ConsumerConfig {
    ConsumerConfig {
        session_timeout: SESSION,
        heartbeat_interval: HEARTBEAT,
        max_poll_interval: REBALANCE,
        auto_commit_interval: AUTO_COMMIT,
        enable_auto_commit: Some(false),
        auto_offset_reset: OffsetReset::Earliest,
        ..ConsumerConfig::group(GROUP)
    }
}

fn name_of(order: &Order) -> &'static str {
    match order {
        Order::FindCoordinator => "FindCoordinator",
        Order::Refresh => "Refresh",
        Order::Join(..) => "Join",
        Order::Sync(_) => "Sync",
        Order::Heartbeat(_) => "Heartbeat",
        Order::Leave(_) => "Leave",
        Order::ModernHeartbeat(_) => "ModernHeartbeat",
        Order::Commit(_) => "Commit",
        Order::FetchOffsets(_) => "FetchOffsets",
        Order::Reset(..) | Order::EndOffset(_) => "ListOffsets",
        Order::Resolve(_) => "Resolve",
    }
}

impl Rig {
    fn new(config: ConsumerConfig, protocol: RebalanceProtocol) -> Self {
        Self::with(config, Mock::new(&[protocol]))
    }

    fn with(config: ConsumerConfig, mock: Mock) -> Self {
        let now = Instant::now();
        let core = Core::new(config, TIMES, vec![Box::new(mock.clone())], 1, now).unwrap();
        Rig {
            core,
            now,
            script: VecDeque::new(),
            waiting: Vec::new(),
            lookups: VecDeque::new(),
            metadata: VecDeque::from([topics(&[("test1", 1), ("test2", 1)])]),
            events: Vec::new(),
            mock,
            sent: Vec::new(),
        }
    }

    /// Subscribed to `test1`, with metadata.
    fn subscribed(config: ConsumerConfig, protocol: RebalanceProtocol) -> Self {
        let mut rig = Self::new(config, protocol);
        rig.subscribe(&["test1"]);
        rig
    }

    fn subscribe(&mut self, topics: &[&str]) {
        self.core.subscriptions.subscribe(names(topics)).unwrap();
        self.core.on_topics(self.metadata[0].clone());
    }

    fn subscribe_pattern(&mut self, pattern: &str) {
        let pattern = regex::Regex::new(&format!("^(?:{pattern})$")).unwrap();
        self.core.subscriptions.subscribe_pattern(pattern).unwrap();
    }

    fn update_metadata(&mut self, topics: Topics) {
        self.metadata = VecDeque::from([topics.clone()]);
        self.core.on_topics(topics);
        self.core.advance(self.now);
    }

    fn assign(&mut self, partitions: &[TopicPartition]) {
        let partitions = set(partitions.iter().cloned());
        self.core
            .subscriptions
            .assign_from_user(partitions)
            .unwrap();
    }

    fn seek(&mut self, tp: &TopicPartition, offset: i64) {
        let position = Position {
            offset,
            epoch: None,
        };
        self.core.subscriptions.seek(tp, position).unwrap();
    }

    /// The next request but for metadata and the coordinator is `kind`, and gets this answer.
    fn prepare(&mut self, kind: &'static str, answer: impl Into<Outcome>) {
        self.check(kind, |_| {}, answer);
    }

    fn check(
        &mut self,
        kind: &'static str,
        check: impl FnOnce(&Order) + 'static,
        answer: impl Into<Outcome>,
    ) {
        self.script
            .push_back((kind, Box::new(check), answer.into().0));
    }

    fn check_join(
        &mut self,
        check: impl FnOnce(&JoinGroupRequest) + 'static,
        answer: impl Into<Outcome>,
    ) {
        let check = |order: &Order| match order {
            Order::Join(request, _) => check(request),
            _ => unreachable!(),
        };
        self.check("Join", check, answer);
    }

    fn check_sync(
        &mut self,
        check: impl FnOnce(&SyncGroupRequest) + 'static,
        answer: impl Into<Outcome>,
    ) {
        let check = |order: &Order| match order {
            Order::Sync(request) => check(request),
            _ => unreachable!(),
        };
        self.check("Sync", check, answer);
    }

    /// Answers everything that has an answer.
    fn serve(&mut self) {
        loop {
            let new = self.core.jobs(|_| Some(0));
            self.sent.extend(new.iter().map(|job| name_of(&job.order)));
            self.waiting.extend(new);
            let next = self.waiting.iter().position(|job| match job.order {
                Order::FindCoordinator | Order::Refresh => true,
                _ => self
                    .script
                    .front()
                    .is_some_and(|s| s.0 == name_of(&job.order)),
            });
            let Some(job) = next.map(|n| self.waiting.remove(n)) else {
                return;
            };
            let answer = match &job.order {
                Order::FindCoordinator => match self.lookups.pop_front() {
                    Some(Err(error)) => Err(error),
                    _ => Ok(Answer::Coordinator),
                },
                Order::Refresh => {
                    if self.metadata.len() > 1 {
                        self.metadata.pop_front();
                    }
                    Ok(Answer::Topics(self.metadata[0].clone()))
                }
                order => {
                    let (_, check, answer) = self.script.pop_front().unwrap();
                    check(order);
                    answer
                }
            };
            self.core.answer(job.id, self.now, answer);
        }
    }

    /// The oldest request of this kind that has no answer gets this one.
    fn respond(&mut self, kind: &'static str, answer: impl Into<Outcome>) {
        let mut waiting = self.waiting.iter();
        let at = waiting.position(|job| name_of(&job.order) == kind);
        let job = self.waiting.remove(at.expect("such a request"));
        self.core.answer(job.id, self.now, answer.into().0);
        self.serve();
    }

    /// The application asks once, without waiting.
    fn poll(&mut self) -> Result<()> {
        loop {
            self.core.begin_poll(self.now)?;
            self.serve();
            match self.core.take_event() {
                Some(Ok(event)) => self.events.push(event),
                Some(Err(error)) => return Err(error),
                None => return Ok(()),
            }
        }
    }

    /// The application asks until the group is as it should be, at most for so long.
    fn poll_for(&mut self, time: Duration) -> Result<()> {
        let end = self.now + time;
        loop {
            self.poll()?;
            if self.is_settled() || self.now >= end {
                return Ok(());
            }
            self.now = self.core.wake_at(self.now).map_or(end, |at| at.min(end));
        }
    }

    /// Everything goes its way.
    fn join(&mut self) {
        self.poll_for(LONG).unwrap();
        assert!(self.is_settled(), "{:?}", self.sent);
    }

    fn is_settled(&mut self) -> bool {
        let subscriptions = &self.core.subscriptions;
        !self.core.classic.rejoin_needed_or_pending(subscriptions)
    }

    /// Time goes by while the application is busy.
    fn sleep(&mut self, time: Duration) {
        let end = self.now + time;
        while let Some(at) = self.core.wake_at(self.now).filter(|at| *at <= end) {
            self.now = at;
            self.core.advance(at);
            self.serve();
        }
        self.now = end;
        self.core.advance(end);
        self.serve();
    }

    /// Only time goes by, and nobody looks at the clock.
    fn jump(&mut self, time: Duration) {
        self.now += time;
    }

    fn follow(&mut self, partitions: &[TopicPartition]) {
        self.prepare("Join", follower(1, MEMBER));
        self.prepare("Sync", sync(partitions));
        self.join();
    }

    fn commit_async(&mut self, offsets: Offsets) -> oneshot::Receiver<Result<()>> {
        let (tx, rx) = oneshot::channel();
        self.core.commit(offsets, Committer::Async(tx), self.now);
        self.core.advance(self.now);
        self.serve();
        rx
    }

    fn commit_sync(&mut self, offsets: Offsets) -> oneshot::Receiver<Result<()>> {
        let (tx, rx) = oneshot::channel();
        self.core.commit(offsets, Committer::Sync(tx), self.now);
        self.core.advance(self.now);
        self.serve();
        rx
    }

    /// `None` if there is no result after that time.
    fn commit_for(&mut self, offsets: Offsets, time: Duration) -> Option<Result<()>> {
        let rx = self.commit_sync(offsets);
        self.wait(rx, time)
    }

    fn wait<T>(&mut self, mut rx: oneshot::Receiver<T>, time: Duration) -> Option<T> {
        let end = self.now + time;
        loop {
            if let Ok(result) = rx.try_recv() {
                return Some(result);
            }
            let at = self.core.wake_at(self.now).filter(|at| *at <= end)?;
            self.now = at;
            self.core.advance(at);
            self.serve();
        }
    }

    fn committed(
        &mut self,
        partitions: &[TopicPartition],
        time: Duration,
    ) -> Option<Result<BTreeMap<TopicPartition, Option<OffsetAndMetadata>>>> {
        let (tx, rx) = oneshot::channel();
        let partitions = set(partitions.iter().cloned());
        self.core
            .committed(partitions, Asker::Application(tx), self.now);
        self.core.advance(self.now);
        self.serve();
        self.wait(rx, time)
    }

    fn generation(&self) -> &Generation {
        &self.core.classic.generation
    }

    fn in_flight(&self, kind: &str) -> usize {
        let waiting = self.waiting.iter();
        waiting.filter(|j| name_of(&j.order) == kind).count()
    }

    fn assigned(&self) -> BTreeSet<TopicPartition> {
        self.core.subscriptions.assigned()
    }

    fn position(&self, tp: &TopicPartition) -> Option<i64> {
        let position = self.core.subscriptions.position(tp).unwrap();
        position.map(|p| p.offset)
    }

    /// The number of times that something was assigned, revoked and lost.
    fn told(&self) -> (usize, usize, usize) {
        let count = |f: fn(&Event) -> bool| self.events.iter().filter(|e| f(e)).count();
        (
            count(|e| matches!(e, Event::Assigned(_))),
            count(|e| matches!(e, Event::Revoked(_))),
            count(|e| matches!(e, Event::Lost(_))),
        )
    }
}

struct Outcome(Result<Answer>);

impl From<Error> for Outcome {
    fn from(e: Error) -> Self {
        Outcome(Err(e))
    }
}

macro_rules! outcomes {
    ($($kind:ident $response:ty),*) => {
        $(impl From<$response> for Outcome {
            fn from(r: $response) -> Self {
                Outcome(Ok(Answer::$kind(r)))
            }
        })*
    };
}

outcomes!(Join JoinGroupResponse, Sync SyncGroupResponse, Heartbeat HeartbeatResponse,
    Commit OffsetCommitResponse, FetchOffsets OffsetFetchResponse, ListOffsets BTreeMap<TopicPartition, Position>,
    ModernHeartbeat ConsumerGroupHeartbeatResponse, Resolve BTreeMap<uuid::Uuid, String>);

impl From<LeaveGroupResponse> for Outcome {
    fn from(_: LeaveGroupResponse) -> Self {
        Outcome(Ok(Answer::Leave))
    }
}

fn join_response(generation: i32, member: &str, leader: &str) -> JoinGroupResponse {
    JoinGroupResponse::default()
        .with_generation_id(generation)
        .with_member_id(str_bytes(member))
        .with_leader(str_bytes(leader))
        .with_protocol_type(Some(str_bytes("consumer")))
        .with_protocol_name(Some(str_bytes("consumer-mock-assignor")))
}

fn follower(generation: i32, member: &str) -> JoinGroupResponse {
    join_response(generation, member, "leader")
}

/// We lead a group of these members with these topics.
fn leader(generation: i32, member: &str, members: &[(&str, &[&str])]) -> JoinGroupResponse {
    let subscriptions = members.iter().map(|(member, topics)| {
        let subscription = Subscription {
            topics: topics.iter().map(ToString::to_string).collect(),
            ..Subscription::default()
        };
        (*member, subscription)
    });
    leader_of(generation, member, subscriptions.collect())
}

fn leader_of(
    generation: i32,
    member: &str,
    members: Vec<(&str, Subscription)>,
) -> JoinGroupResponse {
    let members = members.into_iter().map(|(member, subscription)| {
        JoinGroupResponseMember::default()
            .with_member_id(str_bytes(member))
            .with_metadata(subscription.encode().unwrap())
    });
    join_response(generation, member, member).with_members(members.collect())
}

fn join_error(error: ResponseError) -> JoinGroupResponse {
    follower(-1, MEMBER).with_error_code(error.code())
}

fn assignment(partitions: &[TopicPartition]) -> Bytes {
    let assignment = Assignment {
        partitions: partitions.to_vec(),
        user_data: None,
    };
    assignment.encode().unwrap()
}

fn sync(partitions: &[TopicPartition]) -> SyncGroupResponse {
    SyncGroupResponse::default().with_assignment(assignment(partitions))
}

fn sync_error(error: ResponseError) -> SyncGroupResponse {
    SyncGroupResponse::default().with_error_code(error.code())
}

fn heartbeat_error(error: ResponseError) -> HeartbeatResponse {
    HeartbeatResponse::default().with_error_code(error.code())
}

fn code(error: Option<ResponseError>) -> i16 {
    error.map_or(0, |e| e.code())
}

fn commit_response(tp: &TopicPartition, error: Option<ResponseError>) -> OffsetCommitResponse {
    let partition = OffsetCommitResponsePartition::default()
        .with_partition_index(tp.1)
        .with_error_code(code(error));
    OffsetCommitResponse::default().with_topics(vec![
        OffsetCommitResponseTopic::default()
            .with_name(topic_name(&tp.0))
            .with_partitions(vec![partition]),
    ])
}

fn offsets_response(
    tp: &TopicPartition,
    error: Option<ResponseError>,
    offset: OffsetAndMetadata,
) -> OffsetFetchResponse {
    let partition = OffsetFetchResponsePartitions::default()
        .with_partition_index(tp.1)
        .with_committed_offset(offset.offset)
        .with_committed_leader_epoch(offset.leader_epoch.unwrap_or(-1))
        .with_metadata(Some(str_bytes(&offset.metadata)))
        .with_error_code(code(error));
    let topic = OffsetFetchResponseTopics::default()
        .with_name(topic_name(&tp.0))
        .with_partitions(vec![partition]);
    let group = OffsetFetchResponseGroup::default().with_topics(vec![topic]);
    OffsetFetchResponse::default().with_groups(vec![group])
}

fn offsets_error(error: ResponseError) -> OffsetFetchResponse {
    let group = OffsetFetchResponseGroup::default().with_error_code(error.code());
    OffsetFetchResponse::default().with_groups(vec![group])
}

fn offset(tp: TopicPartition, offset: i64) -> Offsets {
    BTreeMap::from([(tp, offset.into())])
}

fn disconnected() -> Error {
    Error::Closed
}

/// One request of each kind that a member of a classic group sends, with everything in it.
pub(super) fn all_requests(config: ConsumerConfig) -> Vec<Order> {
    let mut rig = Rig::subscribed(config, RebalanceProtocol::Eager);
    rig.follow(&[t1p()]);
    rig.core.classic.request_rejoin("why not");
    let offset = OffsetAndMetadata {
        offset: 5,
        leader_epoch: Some(3),
        metadata: "some".into(),
    };
    drop(rig.commit_async(BTreeMap::from([(t1p(), offset)])));
    let (tx, _rx) = oneshot::channel();
    rig.core
        .committed(set([t1p()]), Asker::Application(tx), rig.now);
    rig.sleep(HEARTBEAT);
    rig.poll().unwrap();
    rig.respond("Join", leader(2, MEMBER, &[(MEMBER, &["test1"])]));
    rig.core.leave(LeaveGroup::Always, "enough");
    rig.serve();
    rig.waiting.into_iter().map(|job| job.order).collect()
}
