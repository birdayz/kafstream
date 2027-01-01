//! Membership in a group in which one of the members assigns the partitions: `AbstractCoordinator` and
//! `ConsumerCoordinator` of Java.
//!
//! A rebalance goes through these steps, all of them only while the application asks for records:
//! 1. [`Step::Committing`]: what the application has processed is committed (with auto commit).
//! 2. The application is told what it loses.
//! 3. [`Step::Prepared`]: JoinGroup, and then SyncGroup. The member that leads assigns in between.
//! 4. The application is told what it has got.
//!
//! Heartbeats do not depend on the application, until it has been away for `max.poll.interval.ms`.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use bytes::Bytes;
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::describe_groups_response::DescribedGroupMember;
use kafka_protocol::messages::join_group_request::JoinGroupRequestProtocol;
use kafka_protocol::messages::leave_group_request::MemberIdentity;
use kafka_protocol::messages::sync_group_request::SyncGroupRequestAssignment;
use kafka_protocol::messages::{
    DescribeGroupsRequest, DescribeGroupsResponse, HeartbeatRequest, HeartbeatResponse,
    JoinGroupRequest, JoinGroupResponse, LeaveGroupRequest, SyncGroupRequest, SyncGroupResponse,
};
use kafka_protocol::protocol::StrBytes;
use tokio::time::Instant;

use super::core::{Committer, Core, Generation, Order, Purpose, Then, Topics};
use super::heartbeat::Heartbeat;
use super::subscription::{Kind, Subscriptions};
use super::{ConsumerConfig, ConsumerError, Event, LeaveGroup};
use crate::assignor::{
    Assignment, Cluster, Members, PROTOCOL_TYPE, PartitionAssignor, RebalanceProtocol,
    Subscription, TopicPartition,
};
use crate::client::str_bytes;
use crate::{Error, Result};

/// Brokers answer a JoinGroup when everybody is there, or at the latest after the rebalance timeout. Some more time for
/// the way.
const JOIN_LAPSE: Duration = Duration::from_secs(5);
/// Brokers do not take longer ones.
const MAX_REASON: usize = 255;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Member {
    Unjoined,
    /// Waits for the answer to JoinGroup.
    Preparing,
    /// Waits for the answer to SyncGroup.
    Completing,
    Stable,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum Step {
    Idle,
    /// The commit has this number. After `until`, we go on without it.
    Committing {
        commit: Option<u64>,
        until: Instant,
    },
    /// The application has given up what it has to.
    Prepared,
}

#[derive(Debug, Clone, PartialEq)]
pub(super) enum Join {
    None,
    InFlight,
    /// The assignment.
    Done(Bytes),
}

/// What the leader does when it has metadata of at least this number.
#[derive(Debug)]
struct Leading {
    after_refresh: u64,
    task: LeaderTask,
}

#[derive(Debug)]
enum LeaderTask {
    Assign { members: Members, skip: bool },
    Send(Vec<SyncGroupRequestAssignment>),
}

/// A static member that has come back looks for partitions that nobody is going to ask for (K-27).
#[derive(Debug, Default, PartialEq)]
pub(super) enum Owners {
    /// Nothing more to look for: it has looked, cannot look, or never had to.
    #[default]
    Done,
    /// To be asked for after the next sync, or once more after an error.
    Ask {
        attempts: u32,
        not_before: Option<Instant>,
    },
    /// DescribeGroups is on its way.
    Asked { attempts: u32 },
    /// What the members of this generation have or claim. Waits for the metadata of our topics.
    Taken(Generation, BTreeSet<TopicPartition>),
}

/// The number and the racks of the partitions of each topic of the group. If they change, somebody has to assign again.
type Snapshot = BTreeMap<String, Vec<BTreeSet<String>>>;

pub(super) struct Classic {
    assignors: Vec<Box<dyn PartitionAssignor>>,
    /// `None` without any assignor.
    pub protocol: Option<RebalanceProtocol>,
    pub member: Member,
    pub generation: Generation,
    /// The one that the application has heard of.
    pub known_generation: Generation,
    pub step: Step,
    pub join: Join,
    retry_at: Option<Instant>,
    pub rejoin_needed: bool,
    pub rejoin_reason: String,
    /// We are waiting for the group, so we need its coordinator.
    wants_join: bool,
    joined_topics: Option<BTreeSet<String>>,
    pub is_leader: bool,
    leading: Option<Leading>,
    owners: Owners,
    /// A delayed join claimed a partition we have given up (K-27). Check once per stale generation.
    stale_claim: Option<i32>,
    last_stale_claim: Option<i32>,
    snapshot: Snapshot,
    assigned_for: Option<Snapshot>,
    /// They are not the same any more.
    is_outdated: bool,
    /// The last refresh of metadata that has succeeded, and the one that a pattern waits for before it joins.
    refreshed: u64,
    pattern_needs: Option<u64>,
    pub heartbeat: Heartbeat,
    /// There are no more heartbeats before the application has seen this.
    heartbeat_failure: Option<Error>,
}

impl Classic {
    pub fn new(
        config: &ConsumerConfig,
        assignors: Vec<Box<dyn PartitionAssignor>>,
        now: Instant,
    ) -> Result<Self> {
        let names: BTreeSet<&str> = assignors.iter().map(|a| a.name()).collect();
        if names.len() < assignors.len() {
            return Err(Error::Config("two assignors have the same name".into()));
        }
        let common = [RebalanceProtocol::Cooperative, RebalanceProtocol::Eager]
            .into_iter()
            .find(|p| assignors.iter().all(|a| a.protocols().contains(p)));
        if common.is_none() {
            return Err(Error::Config(format!(
                "the assignors {names:?} have no rebalance protocol in common"
            )));
        }
        let protocol = common.filter(|_| !assignors.is_empty());
        Ok(Classic {
            assignors,
            protocol,
            member: Member::Unjoined,
            generation: Generation::none(),
            known_generation: Generation::none(),
            step: Step::Idle,
            join: Join::None,
            retry_at: None,
            rejoin_needed: true,
            rejoin_reason: String::new(),
            wants_join: false,
            joined_topics: None,
            is_leader: false,
            leading: None,
            owners: Owners::Done,
            stale_claim: None,
            last_stale_claim: None,
            snapshot: Snapshot::new(),
            assigned_for: None,
            is_outdated: false,
            refreshed: 0,
            pattern_needs: None,
            heartbeat: Heartbeat::new(config, now),
            heartbeat_failure: None,
        })
    }

    fn assignor(&mut self, name: Option<&str>) -> Result<&mut Box<dyn PartitionAssignor>> {
        let mut assignors = self.assignors.iter_mut();
        assignors.find(|a| Some(a.name()) == name).ok_or_else(|| {
            Error::protocol(format!(
                "the group has chosen an unknown assignor: {name:?}"
            ))
        })
    }

    pub fn take_snapshot(
        &mut self,
        config: &ConsumerConfig,
        subscriptions: &Subscriptions,
        topics: &Topics,
    ) {
        let with_racks = config.client_rack.is_some();
        let topics = subscriptions
            .metadata_topics()
            .into_iter()
            .filter_map(|name| {
                let topic = topics.0.get(&name).filter(|t| t.error.is_none())?;
                let racks = topic.partitions.iter().map(|racks| match with_racks {
                    true => racks.iter().cloned().collect(),
                    false => BTreeSet::new(),
                });
                Some((name, racks.collect()))
            });
        self.snapshot = topics.collect();
        self.is_outdated = self
            .assigned_for
            .as_ref()
            .is_some_and(|s| *s != self.snapshot);
    }

    pub fn request_rejoin(&mut self, reason: impl Into<String>) {
        self.rejoin_reason = reason.into();
        self.rejoin_needed = true;
    }

    fn request_rejoin_if_necessary(&mut self, reason: &str) {
        if !self.rejoin_needed {
            self.request_rejoin(reason);
        }
    }

    /// We are not in the group any more. Without `forget_member`, the coordinator still knows our ID.
    pub fn reset_and_rejoin(&mut self, reason: &str, forget_member: bool) {
        self.member = Member::Unjoined;
        let member = match forget_member {
            true => String::new(),
            false => std::mem::take(&mut self.generation.member),
        };
        self.generation = Generation {
            member,
            ..Generation::none()
        };
        self.request_rejoin(reason);
        self.step = Step::Idle;
        // Only a local assignment has no JoinGroup or SyncGroup reply left to finish the join.
        if self.leading.take().is_some() {
            self.join = Join::None;
        }
    }

    fn heartbeat_enabled(&self) -> bool {
        // In Java the leader holds the coordinator monitor until it queues SyncGroup.
        self.leading.is_none() && matches!(self.member, Member::Completing | Member::Stable)
    }

    fn is_rebalancing(&self) -> bool {
        matches!(self.member, Member::Preparing | Member::Completing)
    }

    /// To commit as a member of the group.
    pub fn stable_generation(&self) -> Result<Generation> {
        match self.member {
            Member::Stable => Ok(self.generation.clone()),
            Member::Unjoined => Err(ConsumerError::CommitFailed(
                "the consumer is not part of an active group; it is likely that it was kicked out of it",
            )
            .into()),
            _ => Err(ConsumerError::RebalanceInProgress.into()),
        }
    }

    /// Whether it is time to join, or whether we are at it.
    pub fn rejoin_needed_or_pending(&mut self, subscriptions: &Subscriptions) -> bool {
        if !subscriptions.has_group_assignment() {
            return false;
        }
        if self.is_outdated {
            self.request_rejoin_if_necessary("cached metadata has changed");
            return true;
        }
        if let Some(joined) = &self.joined_topics
            && !subscriptions.is_subscription(joined)
        {
            self.request_rejoin_if_necessary("subscription has changed");
            return true;
        }
        self.rejoin_needed || self.join != Join::None
    }
}

impl Core {
    /// Says whether we are done: the group is as it should be, or there is none.
    pub(super) fn advance_classic(&mut self, now: Instant) -> bool {
        self.beat(now);
        self.classic.wants_join = false;
        if !self.subscriptions.has_group_assignment() {
            return true;
        }
        if self.polling
            && let Some(error) = self.classic.heartbeat_failure.take()
        {
            self.failures.push_back(error);
        }
        loop {
            // One after the other: the application has to see what there is.
            if !self.polling || !self.failures.is_empty() || self.callback.is_some() {
                return false;
            }
            if !self.classic.rejoin_needed_or_pending(&self.subscriptions) {
                if self.find_forgotten_partitions(now) {
                    continue;
                }
                return true;
            }
            self.classic.wants_join = true;
            match self.classic.step {
                Step::Idle => {
                    if !self.is_coordinator_known() || !self.has_fresh_pattern() {
                        return false;
                    }
                    let commit = self.commit_before_join(now);
                    let until = now + self.config.max_poll_interval;
                    self.classic.step = Step::Committing { commit, until };
                }
                Step::Committing { commit, until } => {
                    if let Some(id) = commit
                        && self.commits.contains_key(&id)
                    {
                        if now < until {
                            return false;
                        }
                        tracing::error!("the commit before a rebalance has taken too long");
                        self.commits.remove(&id);
                    }
                    self.give_up_partitions();
                }
                Step::Prepared => match std::mem::replace(&mut self.classic.join, Join::None) {
                    Join::InFlight => {
                        self.classic.join = Join::InFlight;
                        return false;
                    }
                    Join::Done(assignment) => self.complete_join(assignment, now),
                    Join::None => {
                        if !self.is_coordinator_known()
                            || self.classic.retry_at.is_some_and(|at| at > now)
                        {
                            return false;
                        }
                        self.classic.retry_at = None;
                        self.send_join(now);
                    }
                },
            }
        }
    }

    pub(super) fn classic_needs_coordinator(&self) -> bool {
        self.classic.wants_join
            || matches!(self.classic.member, Member::Completing | Member::Stable)
    }

    pub(super) fn classic_wake_at(&self) -> impl Iterator<Item = Instant> + use<> {
        let classic = &self.classic;
        let mut at: Vec<Instant> = classic.retry_at.into_iter().collect();
        if let Owners::Ask { not_before, .. } = classic.owners {
            at.extend(not_before);
        }
        if let Step::Committing { until, .. } = classic.step {
            at.push(until);
        }
        if classic.heartbeat_enabled() {
            at.extend([classic.heartbeat.next(), classic.heartbeat.session_ends()]);
            if !self.in_poll {
                at.push(classic.heartbeat.poll_until());
            }
        }
        at.into_iter()
    }

    /// With a pattern, we join only with the topics of now.
    fn has_fresh_pattern(&mut self) -> bool {
        if !matches!(self.subscriptions.kind(), Kind::Pattern(_)) {
            return true;
        }
        match self.classic.pattern_needs {
            Some(needed) if self.classic.refreshed >= needed => {
                self.classic.pattern_needs = None;
                true
            }
            Some(_) => false,
            None => {
                self.classic.pattern_needs = Some(self.refresh());
                false
            }
        }
    }

    pub(super) fn fresh_topics(&mut self, refresh: u64, now: Instant) {
        self.classic.refreshed = self.classic.refreshed.max(refresh);
        self.lead(now);
    }

    fn commit_before_join(&mut self, now: Instant) -> Option<u64> {
        if !self.config.auto_commit() {
            return None;
        }
        if self.classic.protocol == Some(RebalanceProtocol::Eager) {
            let assigned = self.subscriptions.assigned();
            self.subscriptions.mark_pending_revocation(&assigned);
        }
        let offsets = self.subscriptions.all_consumed();
        if offsets.is_empty() {
            return None;
        }
        Some(self.commit(offsets, Committer::Revocation, now))
    }

    /// Tells the application what it has to give up before we join.
    fn give_up_partitions(&mut self) {
        let owned = self.subscriptions.assigned();
        let generation = &self.classic.generation;
        if generation.id == Generation::NO_ID || generation.member.is_empty() {
            match owned.is_empty() {
                true => self.prepared(owned),
                false => self.tell(Event::lost(&owned), Then::Join(BTreeSet::new())),
            }
        } else if self.classic.protocol == Some(RebalanceProtocol::Cooperative) {
            // The assignment will say what else goes.
            let topics = self.subscriptions.subscription();
            let (keep, revoked): (BTreeSet<_>, BTreeSet<_>) =
                owned.into_iter().partition(|tp| topics.contains(&tp.0));
            match revoked.is_empty() {
                true => self.prepared(keep),
                false => self.tell(Event::revoked(&revoked), Then::Join(keep)),
            }
        } else {
            self.tell(Event::revoked(&owned), Then::Join(BTreeSet::new()));
        }
    }

    /// The application has given up everything but this.
    pub(super) fn prepared(&mut self, keep: BTreeSet<TopicPartition>) {
        if keep != self.subscriptions.assigned() {
            self.subscriptions.assign_from_group(keep);
        }
        self.classic.is_leader = false;
        self.subscriptions.reset_group_subscription();
        self.classic.step = Step::Prepared;
    }

    /// With a partition that nobody has or claims, a static member that restarted between the two rebalances of a
    /// handoff would leave it without an owner. Returns true if we join again for that.
    fn find_forgotten_partitions(&mut self, now: Instant) -> bool {
        match &self.classic.owners {
            Owners::Ask {
                attempts,
                not_before,
            } => {
                let attempts = *attempts;
                if self.is_coordinator_known() && not_before.is_none_or(|at| at <= now) {
                    let group = self.group_id().unwrap_or_default();
                    let request = DescribeGroupsRequest::default().with_groups(vec![group]);
                    let sent = self.classic.generation.clone();
                    self.classic.owners = Owners::Asked { attempts };
                    self.send(Order::DescribeGroup(request), Purpose::Owners(sent));
                }
                false
            }
            Owners::Taken(generation, taken) => {
                if *generation != self.classic.generation {
                    // There is another assignment now.
                    self.classic.owners = Owners::Ask {
                        attempts: 0,
                        not_before: None,
                    };
                    return self.find_forgotten_partitions(now);
                }
                let (mut forgotten, mut complete) = (false, true);
                for name in self.subscriptions.subscription() {
                    // One topic that we cannot see does not hide what is missing in the others.
                    let Some(topic) = self.topics.0.get(&name).filter(|t| t.error.is_none()) else {
                        complete = false;
                        continue;
                    };
                    let mut partitions = 0..topic.partitions.len() as i32;
                    forgotten |= partitions.any(|p| !taken.contains(&(name.clone(), p)));
                }
                if forgotten || complete {
                    self.classic.owners = Owners::Done;
                }
                if forgotten {
                    self.classic
                        .request_rejoin("nobody has or asks for some partitions");
                }
                forgotten
            }
            Owners::Done | Owners::Asked { .. } => false,
        }
    }

    pub(super) fn on_owners(
        &mut self,
        result: Result<DescribeGroupsResponse>,
        sent: &Generation,
        now: Instant,
    ) {
        let Owners::Asked { attempts } = self.classic.owners else {
            return;
        };
        let again = |attempts: u32, not_before| Owners::Ask {
            attempts,
            not_before,
        };
        if self.classic.generation != *sent {
            // There is another assignment now.
            self.classic.owners = again(0, None);
            return;
        }
        let described = result.and_then(|resp| {
            let group = resp.groups.into_iter().next();
            let group = group.ok_or_else(|| Error::protocol("DescribeGroups without the group"))?;
            let message = group.error_message.as_ref().map(|m| m.as_str());
            crate::error::check_with("DescribeGroups", group.error_code, message)?;
            Ok(group)
        });
        self.classic.owners = match described {
            // Otherwise another join is coming anyway.
            Ok(group) if group.group_state.as_str() == "Stable" => taken(&group.members)
                .map_or_else(
                    |error| {
                        tracing::warn!("cannot read what the members of the group have: {error}");
                        Owners::Done
                    },
                    |all| Owners::Taken(sent.clone(), all),
                ),
            Ok(_) => Owners::Done,
            Err(error) if error.is_retriable() => {
                self.lost_coordinator(&error);
                let backoff = self.backoff(attempts);
                again(attempts + 1, Some(now + backoff))
            }
            Err(error) => {
                tracing::warn!("cannot look for forgotten partitions: {error}");
                Owners::Done
            }
        };
    }

    fn send_join(&mut self, now: Instant) {
        // A process that begins does not know what the one before it still had to do.
        if self.config.group_instance_id.is_some() && self.classic.generation.member.is_empty() {
            self.classic.owners = Owners::Ask {
                attempts: 0,
                not_before: None,
            };
        }
        self.classic.member = Member::Preparing;
        self.classic.join = Join::InFlight;
        match self.join_request() {
            Ok(request) => {
                let lapse = self.config.max_poll_interval.saturating_add(JOIN_LAPSE);
                let timeout = lapse.max(self.times.request_timeout);
                let sent = self.classic.generation.clone();
                self.send(Order::Join(request, timeout), Purpose::Join(sent));
            }
            Err(error) => self.join_failed(error, now),
        }
    }

    fn join_request(&mut self) -> Result<JoinGroupRequest> {
        let subscription = self.subscriptions.subscription();
        let topics: Vec<String> = subscription.iter().cloned().collect();
        self.classic.joined_topics = Some(subscription);
        let owned: Vec<TopicPartition> = self.subscriptions.assigned().into_iter().collect();
        let generation = &self.classic.generation;
        let mut protocols = Vec::new();
        for assignor in &self.classic.assignors {
            let subscription = Subscription {
                topics: topics.clone(),
                user_data: assignor.user_data(&topics),
                owned: owned.clone(),
                generation: Some(generation.id),
                rack: self.config.client_rack.clone(),
                instance_id: None,
            };
            protocols.push(
                JoinGroupRequestProtocol::default()
                    .with_name(str_bytes(assignor.name()))
                    .with_metadata(subscription.encode()?),
            );
        }
        let millis = |d: Duration| i32::try_from(d.as_millis()).unwrap_or(i32::MAX);
        Ok(JoinGroupRequest::default()
            .with_group_id(self.group_id()?)
            .with_session_timeout_ms(millis(self.config.session_timeout))
            .with_rebalance_timeout_ms(millis(self.config.max_poll_interval))
            .with_member_id(str_bytes(&generation.member))
            .with_group_instance_id(self.instance_id())
            .with_protocol_type(StrBytes::from_static_str(PROTOCOL_TYPE))
            .with_protocols(protocols)
            .with_reason(Some(str_bytes(short(&self.classic.rejoin_reason)))))
    }

    pub(super) fn instance_id(&self) -> Option<StrBytes> {
        self.config.group_instance_id.as_deref().map(str_bytes)
    }

    pub(super) fn on_join(&mut self, resp: JoinGroupResponse, sent: &Generation, now: Instant) {
        const CONTEXT: &str = "JoinGroup";
        let member = resp.member_id.to_string();
        if let Some(error) = ResponseError::try_from_code(resp.error_code) {
            match error {
                ResponseError::UnknownMemberId if self.classic.generation == *sent => {
                    self.classic
                        .reset_and_rejoin(&encountered(error, CONTEXT), true);
                }
                ResponseError::CoordinatorNotAvailable | ResponseError::NotCoordinator => {
                    self.forget_coordinator();
                }
                ResponseError::MemberIdRequired => {
                    let reason = format!("need to re-join with the given member-id: {member}");
                    self.classic.generation = Generation {
                        member,
                        ..Generation::none()
                    };
                    self.classic.request_rejoin(reason);
                }
                _ => {}
            }
            return self.join_failed(Error::broker(CONTEXT, error), now);
        }
        if is_another(resp.protocol_type.as_ref(), PROTOCOL_TYPE) {
            let error = ResponseError::InconsistentGroupProtocol;
            return self.join_failed(Error::broker(CONTEXT, error), now);
        }
        if self.classic.member != Member::Preparing {
            // We have left in the meantime.
            return self.join_failed(Error::Closed, now);
        }
        self.classic.member = Member::Completing;
        self.classic.heartbeat.reset_all(now);
        self.classic.generation = Generation {
            id: resp.generation_id,
            member,
            protocol: resp.protocol_name.as_ref().map(ToString::to_string),
        };
        self.classic.stale_claim = None;
        if resp.leader != resp.member_id {
            return self.send_sync(Vec::new(), now);
        }
        let mut members = Members::new();
        for m in resp.members {
            match Subscription::decode(m.metadata) {
                Ok(mut subscription) => {
                    // Kafka can take an older JoinGroup from another connection while it waits for
                    // the others. Respect its claims, but if we already revoked we owe a fresh join.
                    if !resp.skip_assignment
                        && self.classic.protocol == Some(RebalanceProtocol::Cooperative)
                        && m.member_id == resp.member_id
                        && m.member_id.as_str() == sent.member
                        && subscription.generation.is_some_and(|id| id < sent.id)
                        && subscription
                            .owned
                            .iter()
                            .any(|tp| !self.subscriptions.is_assigned(tp))
                    {
                        self.classic.stale_claim = subscription.generation;
                    }
                    subscription.instance_id = m.group_instance_id.map(|i| i.to_string());
                    members.push((m.member_id.to_string(), subscription));
                }
                Err(error) => return self.join_failed(error, now),
            }
        }
        let topics: BTreeSet<String> = members
            .iter()
            .flat_map(|(_, m)| m.topics.iter().cloned())
            .collect();
        self.classic.is_leader = true;
        self.classic.leading = Some(Leading {
            after_refresh: self.group_topics(topics),
            task: LeaderTask::Assign {
                members,
                skip: resp.skip_assignment,
            },
        });
        self.lead(now);
    }

    /// We need the metadata of all these. Says after which refresh we have it.
    fn group_topics(&mut self, topics: BTreeSet<String>) -> u64 {
        let current = topics.iter().all(|t| {
            self.topics.0.get(t).is_some_and(|topic| {
                topic
                    .error
                    .is_none_or(|error| !Error::broker("Metadata", error).is_stale_metadata())
            })
        });
        let more = self.subscriptions.group_subscribe(topics);
        match more || !current {
            true => self.refresh(),
            false => 0,
        }
    }

    /// What the leader has to do before it sends the assignment.
    fn lead(&mut self, now: Instant) {
        while let Some(leading) = self.classic.leading.take() {
            if leading.after_refresh > self.classic.refreshed {
                self.classic.leading = Some(leading);
                return;
            }
            self.classic
                .take_snapshot(&self.config, &self.subscriptions, &self.topics);
            let result = match leading.task {
                LeaderTask::Assign { skip: true, .. } => Ok((0, Vec::new())),
                LeaderTask::Assign { members, .. } => self.assign_all(members),
                LeaderTask::Send(assignments) => Ok((0, assignments)),
            };
            match result {
                Ok((0, assignments)) => {
                    self.classic.assigned_for = Some(self.classic.snapshot.clone());
                    self.classic.is_outdated = false;
                    self.send_sync(assignments, now);
                }
                Ok((after_refresh, assignments)) => {
                    self.classic.leading = Some(Leading {
                        after_refresh,
                        task: LeaderTask::Send(assignments),
                    });
                }
                Err(error) => self.join_failed(error, now),
            }
        }
    }

    fn assign_all(&mut self, members: Members) -> Result<(u64, Vec<SyncGroupRequestAssignment>)> {
        let topics = self.topics.0.iter().filter(|(_, t)| t.error.is_none());
        let cluster: Cluster = topics
            .map(|(name, t)| (name.clone(), t.partitions.clone()))
            .collect();
        let name = self.classic.generation.protocol.clone();
        let assignments = self
            .classic
            .assignor(name.as_deref())?
            .assign(&cluster, &members);
        // Those that we have ourselves do it right.
        if self.classic.protocol == Some(RebalanceProtocol::Cooperative)
            && name.as_deref() != Some("cooperative-sticky")
        {
            check_cooperative(&members, &assignments)?;
        }
        // Another assignor may choose topics that nobody has asked for.
        let mut topics: BTreeSet<String> = members
            .iter()
            .flat_map(|(_, m)| m.topics.iter().cloned())
            .collect();
        let before = topics.len();
        let assigned = assignments.values().flat_map(|a| &a.partitions);
        topics.extend(assigned.map(|(topic, _)| topic.clone()));
        let after_refresh = match topics.len() > before {
            true => self.group_topics(topics),
            false => 0,
        };
        let assignments = assignments.iter().map(|(member, assignment)| {
            Ok(SyncGroupRequestAssignment::default()
                .with_member_id(str_bytes(member))
                .with_assignment(assignment.encode()?))
        });
        Ok((after_refresh, assignments.collect::<Result<_>>()?))
    }

    fn send_sync(&mut self, assignments: Vec<SyncGroupRequestAssignment>, now: Instant) {
        let sent = self.classic.generation.clone();
        if !self.is_coordinator_known() {
            let error = ResponseError::CoordinatorNotAvailable;
            return self.join_failed(Error::broker("SyncGroup", error), now);
        }
        let request = SyncGroupRequest::default()
            .with_group_id(self.group_id().unwrap_or_default())
            .with_generation_id(sent.id)
            .with_member_id(str_bytes(&sent.member))
            .with_group_instance_id(self.instance_id())
            .with_protocol_type(Some(StrBytes::from_static_str(PROTOCOL_TYPE)))
            .with_protocol_name(sent.protocol.as_deref().map(str_bytes))
            .with_assignments(assignments);
        self.send(Order::Sync(request), Purpose::Sync(sent));
    }

    pub(super) fn on_sync(&mut self, resp: SyncGroupResponse, sent: &Generation, now: Instant) {
        const CONTEXT: &str = "SyncGroup";
        let classic = &mut self.classic;
        if let Some(error) = ResponseError::try_from_code(resp.error_code) {
            match error {
                ResponseError::UnknownMemberId | ResponseError::IllegalGeneration
                    if classic.generation == *sent =>
                {
                    let forget = error != ResponseError::IllegalGeneration;
                    classic.reset_and_rejoin(&encountered(error, CONTEXT), forget);
                }
                ResponseError::CoordinatorNotAvailable | ResponseError::NotCoordinator => {
                    self.forget_coordinator();
                }
                _ => {}
            }
            return self.join_failed(Error::broker(CONTEXT, error), now);
        }
        let name = classic.generation.protocol.as_deref().unwrap_or_default();
        let wrong = is_another(resp.protocol_type.as_ref(), PROTOCOL_TYPE);
        let error = if wrong {
            ResponseError::InconsistentGroupProtocol
        } else if classic.member != Member::Completing || classic.generation.id == Generation::NO_ID
        {
            ResponseError::IllegalGeneration
        } else if is_another(resp.protocol_name.as_ref(), name) {
            ResponseError::InconsistentGroupProtocol
        } else {
            classic.member = Member::Stable;
            classic.rejoin_reason.clear();
            classic.rejoin_needed = false;
            if classic.stale_claim.is_some() && classic.stale_claim != classic.last_stale_claim {
                classic.request_rejoin("the coordinator still lists partitions we have revoked");
            }
            classic.last_stale_claim = classic.stale_claim;
            classic.join = Join::Done(resp.assignment);
            return;
        };
        self.join_failed(Error::broker(CONTEXT, error), now);
    }

    /// JoinGroup or SyncGroup did not work.
    pub(super) fn join_failed(&mut self, error: Error, now: Instant) {
        self.classic.join = Join::None;
        self.classic.leading = None;
        let code = error.code();
        if code != Some(ResponseError::MemberIdRequired) {
            let name = match (code, &error) {
                (Some(code), _) => format!("{code:?}"),
                (None, Error::Timeout(_) | Error::Closed | Error::Io(_)) => "Disconnect".into(),
                (None, _) => "unexpected error".into(),
            };
            tracing::info!("joining the group again after: {error}");
            self.classic
                .request_rejoin(format!("rebalance failed due to {name}"));
        }
        match code {
            Some(
                ResponseError::UnknownMemberId
                | ResponseError::IllegalGeneration
                | ResponseError::RebalanceInProgress
                | ResponseError::MemberIdRequired,
            ) => {}
            _ if error.is_retriable() => {
                self.classic.retry_at = Some(now + self.times.retry_backoff);
            }
            _ => self.failures.push_back(error),
        }
    }

    /// The group has a new assignment for us.
    fn complete_join(&mut self, assignment: Bytes, now: Instant) {
        if self.classic.member != Member::Stable || self.classic.generation.protocol.is_none() {
            // We have lost our place since then.
            let reason = "rebalance failed since the generation/state was modified by a heartbeat";
            return self.classic.reset_and_rejoin(reason, true);
        }
        self.classic.step = Step::Idle;
        if !self.classic.is_leader {
            self.classic.assigned_for = None;
            self.classic.is_outdated = false;
        }
        self.classic.known_generation = self.classic.generation.clone();
        let assignment = match Assignment::decode(assignment) {
            Ok(assignment) => assignment,
            Err(error) => {
                self.classic.request_rejoin("the assignment cannot be read");
                self.failures.push_back(error);
                return;
            }
        };
        let assigned: BTreeSet<TopicPartition> = assignment.partitions.iter().cloned().collect();
        if !self.subscriptions.matches_subscription(&assigned) {
            let reason = "received assignment does not match the current subscription";
            return self.classic.request_rejoin(reason);
        }
        let generation = self.classic.generation.clone();
        match self.classic.assignor(generation.protocol.as_deref()) {
            Ok(assignor) => assignor.assigned(&assignment, generation.id),
            Err(error) => {
                self.classic
                    .request_rejoin("the group uses an unknown assignor");
                self.failures.push_back(error);
                return;
            }
        }
        let owned = self.subscriptions.assigned();
        let added = &assigned - &owned;
        let revoked = &owned - &assigned;
        if self.classic.protocol == Some(RebalanceProtocol::Cooperative) && !revoked.is_empty() {
            // Others get them in the next round.
            self.classic
                .request_rejoin("need to revoke partitions and re-join");
            self.tell(Event::revoked(&revoked), Then::Assign { assigned, added });
        } else {
            self.assign(assigned, added, now);
        }
    }

    pub(super) fn assign(
        &mut self,
        assigned: BTreeSet<TopicPartition>,
        added: BTreeSet<TopicPartition>,
        now: Instant,
    ) {
        // The leader may know topics that match our pattern before we do.
        if let (Kind::Pattern(_), Some(joined)) =
            (self.subscriptions.kind(), &mut self.classic.joined_topics)
        {
            let new = assigned.iter().map(|(topic, _)| topic);
            let new: BTreeSet<String> = new.filter(|t| !joined.contains(*t)).cloned().collect();
            if !new.is_empty() {
                joined.extend(new.iter().cloned());
                let topics = &self.subscriptions.subscription() | &new;
                self.subscriptions.subscribe_from_pattern(topics);
            }
        }
        self.restart_auto_commit(now);
        self.subscriptions
            .assign_awaiting_callback(assigned, &added);
        self.tell(Event::assigned(&added), Then::Enable(added));
    }

    // Heartbeats, also while the application is busy.

    fn beat(&mut self, now: Instant) {
        if !self.classic.heartbeat_enabled() || self.classic.heartbeat_failure.is_some() {
            return;
        }
        if self.in_poll {
            self.classic.heartbeat.poll(now);
        }
        if !self.is_coordinator_known() {
            return;
        }
        if self.classic.heartbeat.session_expired(now) {
            tracing::info!("no answer to heartbeats within the session timeout");
            self.forget_coordinator();
        } else if self.classic.heartbeat.poll_expired(now) {
            tracing::warn!(
                "the application has not asked for records for max.poll.interval.ms, so the consumer leaves the group"
            );
            // Only a new call of the application begins again.
            self.polling = false;
            self.leave(LeaveGroup::Default, "consumer poll timeout has expired.");
        } else if self.classic.heartbeat.is_due(now) {
            self.classic.heartbeat.sent(now);
            let sent = self.classic.generation.clone();
            let request = HeartbeatRequest::default()
                .with_group_id(self.group_id().unwrap_or_default())
                .with_generation_id(sent.id)
                .with_member_id(str_bytes(&sent.member))
                .with_group_instance_id(self.instance_id());
            self.send(Order::Heartbeat(request), Purpose::Heartbeat(sent));
        }
    }

    pub(super) fn on_heartbeat(
        &mut self,
        resp: HeartbeatResponse,
        sent: &Generation,
        now: Instant,
    ) {
        let classic = &mut self.classic;
        match ResponseError::try_from_code(resp.error_code) {
            None => classic.heartbeat.received(now),
            Some(ResponseError::RebalanceInProgress) => {
                if classic.member == Member::Stable {
                    classic.request_rejoin("group is already rebalancing");
                }
                classic.heartbeat.received(now);
            }
            Some(
                error @ (ResponseError::IllegalGeneration
                | ResponseError::UnknownMemberId
                | ResponseError::FencedInstanceId),
            ) => {
                if classic.generation != *sent {
                    // About a former self.
                    classic.heartbeat.received(now);
                    return;
                }
                let forget = error != ResponseError::IllegalGeneration;
                classic.reset_and_rejoin(&encountered(error, "Heartbeat"), forget);
                match error {
                    ResponseError::FencedInstanceId => {
                        classic.heartbeat_failure = Some(Error::broker("Heartbeat", error));
                    }
                    _ => self.heartbeat_failed(now),
                }
            }
            Some(error) => {
                self.lost_coordinator(&Error::broker("Heartbeat", error));
                self.heartbeat_failed(now);
            }
        }
    }

    pub(super) fn heartbeat_failed(&mut self, now: Instant) {
        let backoff = self.backoff(self.classic.heartbeat.attempts);
        self.classic.heartbeat.failed(now, backoff);
    }

    /// The group has refused a commit because of who we are.
    pub(super) fn commit_refused(&mut self, error: ResponseError, sent: &Generation) -> Error {
        const CONTEXT: &str = "OffsetCommit";
        let classic = &mut self.classic;
        let unchanged = classic.generation == *sent;
        let joining = !unchanged && classic.member == Member::Preparing;
        match error {
            ResponseError::RebalanceInProgress => {
                classic.request_rejoin("offset commit failed since group is already rebalancing");
                ConsumerError::RebalanceInProgress.into()
            }
            ResponseError::FencedInstanceId if unchanged => Error::broker(CONTEXT, error),
            _ if joining => ConsumerError::RebalanceInProgress.into(),
            _ => {
                if error != ResponseError::FencedInstanceId {
                    let forget = error != ResponseError::IllegalGeneration;
                    classic.reset_and_rejoin(&encountered(error, CONTEXT), forget);
                }
                ConsumerError::CommitFailed(
                    "the group has already rebalanced and assigned the partitions to another member; the time between \
                     two calls of poll() was longer than max.poll.interval.ms, or heartbeats did not arrive",
                )
                .into()
            }
        }
    }

    // Leaving.

    /// The application gives up everything itself. This is what it would have been told.
    pub(super) fn drop_partitions(&mut self) -> Option<Event> {
        self.callback = None;
        let owned = self.subscriptions.assigned();
        if !self.subscriptions.has_group_assignment() || owned.is_empty() {
            return None;
        }
        let generation = &self.classic.generation;
        let lost = match self.is_modern() {
            true => self.modern.epoch <= 0,
            false => {
                generation.id == Generation::NO_ID
                    || generation.member.is_empty()
                    || self.classic.is_rebalancing()
            }
        };
        self.subscriptions.assign_from_group(BTreeSet::new());
        Some(match lost {
            true => Event::lost(&owned),
            false => Event::revoked(&owned),
        })
    }

    pub(super) fn leave(&mut self, how: LeaveGroup, reason: &str) {
        if self.is_modern() {
            return self.leave_modern(how);
        }
        let is_static = self.config.group_instance_id.is_some();
        let wanted = how == LeaveGroup::Always || (how == LeaveGroup::Default && !is_static);
        let classic = &self.classic;
        if wanted
            && self.is_coordinator_known()
            && classic.member != Member::Unjoined
            && !classic.generation.member.is_empty()
        {
            let member = MemberIdentity::default()
                .with_member_id(str_bytes(&classic.generation.member))
                .with_reason(Some(str_bytes(short(reason))));
            let request = LeaveGroupRequest::default()
                .with_group_id(self.group_id().unwrap_or_default())
                .with_members(vec![member]);
            self.send(Order::Leave(request), Purpose::Leave);
        }
        self.classic
            .reset_and_rejoin("consumer pro-actively leaving the group", true);
    }
}

fn encountered(error: ResponseError, api: &str) -> String {
    format!("encountered {error:?} from {api} response")
}

fn short(reason: &str) -> &str {
    match reason.char_indices().nth(MAX_REASON) {
        Some((end, _)) => &reason[..end],
        None => reason,
    }
}

/// Older brokers do not say.
fn is_another(name: Option<&StrBytes>, expected: &str) -> bool {
    name.is_some_and(|name| name.as_str() != expected)
}

/// A partition may only move after its owner has given it up.
fn check_cooperative(members: &Members, assignments: &BTreeMap<String, Assignment>) -> Result<()> {
    let mut added = BTreeSet::new();
    let mut revoked = BTreeSet::new();
    for (member, assignment) in assignments {
        let before = members.iter().find(|(id, _)| id == member);
        let owned: BTreeSet<_> = before.into_iter().flat_map(|(_, m)| &m.owned).collect();
        let assigned: BTreeSet<_> = assignment.partitions.iter().collect();
        added.extend(assigned.difference(&owned).copied());
        revoked.extend(owned.difference(&assigned).copied());
    }
    match added.is_disjoint(&revoked) {
        true => Ok(()),
        false => Err(Error::Config(
            "the assignor supports the cooperative protocol, but moves partitions that their owners still have".into(),
        )),
    }
}

/// What the members of a stable group have, and what they say that they own.
fn taken(members: &[DescribedGroupMember]) -> Result<BTreeSet<TopicPartition>> {
    let mut all = BTreeSet::new();
    for member in members {
        // A member that the leader has left out has no bytes at all.
        if !member.member_assignment.is_empty() {
            all.extend(Assignment::decode(member.member_assignment.clone())?.partitions);
        }
        all.extend(Subscription::decode(member.member_metadata.clone())?.owned);
    }
    Ok(all)
}
