//! Membership in a group for which the broker assigns the partitions (KIP-848): `ConsumerMembershipManager` and
//! `ConsumerHeartbeatRequestManager` of Java.
//!
//! There is only one kind of request. With each heartbeat, a member says what it wants and what it has, and hears what
//! it should have. It gives up partitions and takes new ones on its own, and tells the broker with the next heartbeat.
//! Nobody waits for the others.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::consumer_group_heartbeat_request::TopicPartitions;
use kafka_protocol::messages::{
    ConsumerGroupHeartbeatRequest, ConsumerGroupHeartbeatResponse, TopicName,
};
use tokio::time::Instant;
use uuid::Uuid;

use super::core::{Committer, Core, Generation, Order, Purpose, Then};
use super::subscription::Kind;
use super::{ConsumerConfig, ConsumerError, Event, LeaveGroup};
use crate::assignor::TopicPartition;
use crate::client::{str_bytes, topic_name};
use crate::{Error, Result};

/// Epochs that say something else.
const JOIN: i32 = 0;
const LEAVE: i32 = -1;
/// A static member that will be back.
const LEAVE_FOR_A_WHILE: i32 = -2;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Member {
    /// In no group.
    Unsubscribed,
    Joining,
    /// The broker wants us to have something else than we have.
    Reconciling,
    /// We have it, and the broker does not know yet.
    Acknowledging,
    Stable,
    /// The broker has thrown us out. When the application knows, we join again.
    Fenced,
    /// The application was away for too long, and we have left. When it comes back, we join again.
    Stale,
    /// Nothing helps.
    Fatal,
}

type Partitions = BTreeMap<Uuid, BTreeSet<i32>>;

/// The number tells an assignment from another one with the same partitions, which has to be acknowledged as well.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Numbered {
    number: u64,
    /// Member epoch in the response that supplied this target.
    epoch: i32,
    pub partitions: Partitions,
}

/// From what we have to what we should have.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Plan {
    goal: Numbered,
    assigned: BTreeSet<TopicPartition>,
    added: BTreeSet<TopicPartition>,
    revoked: BTreeSet<TopicPartition>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Step {
    Idle,
    /// What was processed is committed (with auto commit).
    Committing(Option<u64>, Plan),
    /// The application gives up partitions, or hears of new ones.
    Revoking(Plan),
    Assigning(Plan),
    /// The application hears that all is lost.
    Losing,
}

/// The broker remembers what we have said before. Only changes are sent.
#[derive(Debug, Clone, Default, PartialEq)]
struct Said {
    rebalance_timeout: Option<i32>,
    topics: Option<BTreeSet<String>>,
    pattern: Option<String>,
    assignor: Option<String>,
    /// The inner one is what we had.
    assignment: Option<Option<Numbered>>,
}

pub(super) struct Modern {
    pub member: Member,
    /// We choose it ourselves, and keep it.
    pub id: String,
    pub epoch: i32,
    /// The application has subscribed since we have joined.
    pub subscription_updated: bool,
    pub target: Option<Numbered>,
    pub current: Option<Numbered>,
    pub step: Step,
    /// We have joined again while a plan was carried out, so it is not worth anything.
    rejoined: bool,
    /// Of the topics that we have or should have.
    pub names: BTreeMap<Uuid, String>,
    resolving: bool,
    resolve_at: Option<Instant>,
    /// The broker says how often.
    interval: Duration,
    /// Earliest ordinary send, taking the reply backoff into account.
    next_heartbeat: Instant,
    in_flight: Option<u64>,
    attempts: u32,
    pub poll_until: Instant,
    said: Said,
}

impl Modern {
    pub fn new(config: &ConsumerConfig, id: String, now: Instant) -> Self {
        Modern {
            member: Member::Unsubscribed,
            id,
            epoch: JOIN,
            subscription_updated: false,
            target: None,
            current: None,
            step: Step::Idle,
            rejoined: false,
            names: BTreeMap::new(),
            resolving: false,
            resolve_at: None,
            interval: Duration::ZERO,
            next_heartbeat: now,
            in_flight: None,
            attempts: 0,
            poll_until: now + config.max_poll_interval,
            said: Said::default(),
        }
    }

    /// These do not talk to the broker.
    fn is_silent(&self) -> bool {
        matches!(
            self.member,
            Member::Unsubscribed | Member::Fenced | Member::Stale | Member::Fatal
        )
    }

    pub fn heartbeat_pending(&self) -> bool {
        self.in_flight.is_some()
    }

    pub fn needs_coordinator(&self) -> bool {
        !self.is_silent()
    }

    fn join(&mut self) {
        if self.member == Member::Fatal {
            return;
        }
        self.rejoined = self.step != Step::Idle;
        self.epoch = JOIN;
        self.member = Member::Joining;
        self.target = None;
        self.names.clear();
        self.said = Said::default();
    }

    pub fn assignment_epoch(&self) -> Option<i32> {
        match &self.step {
            Step::Assigning(plan) => Some(plan.goal.epoch),
            _ => self.current.as_ref().map(|a| a.epoch),
        }
    }

    /// To commit as a member of the group.
    pub fn generation(&self) -> Generation {
        match self.epoch > 0 {
            true => Generation {
                id: self.epoch,
                member: self.id.clone(),
                protocol: None,
            },
            false => Generation::none(),
        }
    }

    pub fn committing_as(&self) -> Result<Generation> {
        match self.epoch > 0 {
            true => Ok(self.generation()),
            false => Err(ConsumerError::CommitFailed(
                "the consumer is not part of an active group",
            )
            .into()),
        }
    }

    fn is_reconciled(&self) -> bool {
        self.current == self.target
    }

    pub fn wake_at(&self, in_poll: bool) -> impl Iterator<Item = Instant> + use<> {
        let mut at: Vec<Instant> = self.resolve_at.into_iter().collect();
        if !self.is_silent() {
            if self.in_flight.is_none() {
                at.push(self.next_heartbeat);
            }
            if !in_poll {
                at.push(self.poll_until);
            }
        }
        at.into_iter()
    }
}

impl Core {
    pub(super) fn advance_modern(&mut self, now: Instant) -> bool {
        if self.in_poll {
            self.modern.poll_until = now + self.config.max_poll_interval;
        }
        // When a part is acknowledged, there can be more to do.
        for _ in 0..2 {
            self.reconcile(now);
            self.join_if_wanted();
            // What the application has just given up or taken is news for the broker.
            self.send_modern_heartbeat(now);
        }
        true
    }

    fn join_if_wanted(&mut self) {
        if self.subscriptions.has_group_assignment() && self.polling {
            if self.modern.member == Member::Stale && self.modern.step == Step::Idle {
                self.modern.join();
            }
            if std::mem::take(&mut self.modern.subscription_updated)
                && self.modern.member == Member::Unsubscribed
            {
                self.modern.join();
            }
        }
    }

    fn send_modern_heartbeat(&mut self, now: Instant) {
        if self.modern.is_silent() || !self.is_coordinator_known() {
            return;
        }
        if now >= self.modern.poll_until {
            tracing::warn!(
                "the application has not asked for records for max.poll.interval.ms, so the consumer leaves the group"
            );
            // Only a new call of the application begins again.
            self.polling = false;
            self.send_goodbye(LeaveGroup::Default, false);
            self.lose_everything(Member::Stale);
            return;
        }
        let modern = &self.modern;
        let urgent = matches!(modern.member, Member::Joining | Member::Acknowledging);
        if modern.in_flight.is_some() || (!urgent && now < modern.next_heartbeat) {
            return;
        }
        self.modern.next_heartbeat = now + self.modern.interval;
        let request = self.modern_heartbeat(self.modern.epoch, false);
        if self.modern.member == Member::Acknowledging {
            self.modern.member = match self.modern.is_reconciled() {
                true => Member::Stable,
                false => Member::Reconciling,
            };
        }
        let purpose = Purpose::ModernHeartbeat { leaving: false };
        let id = self.send(Order::ModernHeartbeat(request), purpose);
        self.modern.in_flight = Some(id);
    }

    fn modern_heartbeat(&mut self, epoch: i32, unsubscribe: bool) -> ConsumerGroupHeartbeatRequest {
        let all = epoch >= 0 && self.modern.member == Member::Joining;
        let (pattern, topics) = match self.subscriptions.kind() {
            _ if unsubscribe => (None, BTreeSet::new()),
            Kind::RemotePattern(pattern) => (Some(pattern.clone()), BTreeSet::new()),
            _ => (None, self.subscriptions.subscription()),
        };
        let mut request = ConsumerGroupHeartbeatRequest::default()
            .with_group_id(self.group_id().unwrap_or_default())
            .with_member_id(str_bytes(&self.modern.id))
            .with_member_epoch(epoch)
            .with_instance_id(self.instance_id());
        if all {
            request.rack_id = self.config.client_rack.as_deref().map(str_bytes);
        }
        let said = &mut self.modern.said;
        let timeout = self.config.max_poll_interval.as_millis();
        let timeout = i32::try_from(timeout).unwrap_or(i32::MAX);
        if all || said.rebalance_timeout != Some(timeout) {
            request.rebalance_timeout_ms = timeout;
            said.rebalance_timeout = Some(timeout);
        }
        if all || said.topics.as_ref() != Some(&topics) {
            let names = topics
                .iter()
                .map(|t| topic_name(t))
                .collect::<Vec<TopicName>>();
            request.subscribed_topic_names = Some(names);
            said.topics = Some(topics);
        }
        if said.pattern != pattern || (all && pattern.is_some()) {
            // An empty one means that there is none any more.
            let text = pattern.as_deref().unwrap_or_default();
            request.subscribed_topic_regex = Some(str_bytes(text));
            said.pattern = pattern;
        }
        let assignor = &self.config.group_remote_assignor;
        if assignor.is_some() && (all || said.assignor != *assignor) {
            request.server_assignor = assignor.as_deref().map(str_bytes);
            said.assignor = assignor.clone();
        }
        let current = if epoch < 0 {
            &None
        } else {
            &self.modern.current
        };
        if all || said.assignment.as_ref() != Some(current) {
            let partitions = current.iter().flat_map(|c| &c.partitions);
            let partitions = partitions.map(|(topic, partitions)| {
                TopicPartitions::default()
                    .with_topic_id(*topic)
                    .with_partitions(partitions.iter().copied().collect())
            });
            request.topic_partitions = Some(partitions.collect());
            said.assignment = Some(current.clone());
        }
        request
    }

    pub(super) fn on_modern_heartbeat(
        &mut self,
        id: u64,
        result: Result<ConsumerGroupHeartbeatResponse>,
        now: Instant,
    ) {
        if self.modern.in_flight != Some(id) {
            // We have left since then.
            return;
        }
        self.modern.in_flight = None;
        let checked = result.and_then(|resp| {
            let message = resp.error_message.as_ref().map(|m| m.as_str());
            crate::error::check_with("ConsumerGroupHeartbeat", resp.error_code, message)?;
            Ok(resp)
        });
        match checked {
            Ok(resp) => {
                self.modern.attempts = 0;
                // HeartbeatRequestState restarts the timer on send, not on every success.
                let interval = Duration::from_millis(resp.heartbeat_interval_ms.max(0) as u64);
                if interval != self.modern.interval {
                    self.modern.interval = interval;
                    self.modern.next_heartbeat = now + interval;
                }
                let retry_at = now + self.heartbeat_backoff(0);
                self.modern.next_heartbeat = self.modern.next_heartbeat.max(retry_at);
                self.on_member_epoch(resp);
            }
            Err(error) => self.modern_heartbeat_failed(error, now),
        }
    }

    fn on_member_epoch(&mut self, resp: ConsumerGroupHeartbeatResponse) {
        let modern = &mut self.modern;
        if modern.is_silent() || resp.member_epoch < 0 {
            return;
        }
        modern.epoch = resp.member_epoch;
        let Some(assignment) = resp.assignment else {
            return;
        };
        let mut partitions = Partitions::new();
        for topic in assignment.topic_partitions {
            partitions
                .entry(topic.topic_id)
                .or_default()
                .extend(topic.partitions);
        }
        // The same again does not have to be acknowledged again.
        if modern.target.as_ref().map(|t| &t.partitions) != Some(&partitions) {
            let number = modern.target.as_ref().map_or(0, |t| t.number + 1);
            modern.target = Some(Numbered {
                number,
                epoch: resp.member_epoch,
                partitions,
            });
        }
        if !modern.is_reconciled() {
            modern.member = Member::Reconciling;
        } else if matches!(modern.member, Member::Reconciling | Member::Joining) {
            modern.member = Member::Stable;
        }
    }

    fn modern_heartbeat_failed(&mut self, error: Error, now: Instant) {
        // The broker may have forgotten what we have said.
        self.modern.said = Said::default();
        self.modern.next_heartbeat = now + self.heartbeat_backoff(self.modern.attempts);
        self.modern.attempts += 1;
        match error.code() {
            Some(ResponseError::NotCoordinator | ResponseError::CoordinatorNotAvailable) => {
                self.forget_coordinator();
                // The next one may be right; count heartbeat attempts from there.
                self.modern.next_heartbeat = now;
                self.modern.attempts = 0;
            }
            Some(ResponseError::FencedMemberEpoch | ResponseError::UnknownMemberId) => {
                tracing::info!("thrown out of the group: {error}");
                self.modern.next_heartbeat = now;
                self.modern.attempts = 0;
                self.lose_everything(Member::Fenced);
            }
            Some(ResponseError::CoordinatorLoadInProgress) => {}
            Some(ResponseError::TopicAuthorizationFailed) => self.failures.push_back(error),
            // Unlike a transport failure, an unexpected response error is fatal even if retriable.
            None if error.is_retriable() => self.lost_coordinator(&error),
            _ => {
                self.fatal = Some(error);
                self.lose_everything(Member::Fatal);
            }
        }
    }

    /// We are not in the group any more, for this reason.
    fn lose_everything(&mut self, why: Member) {
        self.modern.member = why;
        self.modern.epoch = JOIN;
        self.modern.in_flight = None;
        // The application does not have to hear what is not true any more.
        if self.callback.as_ref().is_some_and(|c| !c.delivered) {
            self.callback = None;
        }
        self.modern.step = Step::Losing;
        self.tell_loss();
    }

    fn tell_loss(&mut self) {
        if self.callback.is_some() {
            // It is busy with something else, and gets this afterwards.
            return;
        }
        let known = self.subscriptions.known_assigned();
        match known.is_empty() || self.modern.member == Member::Unsubscribed {
            true => self.released(),
            false => self.tell(Event::lost(&known), Then::Modern),
        }
    }

    /// The application has given up everything.
    fn released(&mut self) {
        self.modern.step = Step::Idle;
        if self.subscriptions.has_group_assignment() {
            self.subscriptions.assign_from_group(BTreeSet::new());
        }
        self.modern.current = None;
        self.modern.target = None;
        self.modern.names.clear();
        if self.modern.member == Member::Fenced {
            self.modern.join();
        }
    }

    /// Goes from what we have to what we should have, as far as it is possible now.
    fn reconcile(&mut self, now: Instant) {
        loop {
            if self.callback.is_some() {
                return;
            }
            match std::mem::replace(&mut self.modern.step, Step::Idle) {
                Step::Idle => match self.plan(now) {
                    Some(plan) => {
                        self.modern.rejoined = false;
                        self.subscriptions.mark_pending_revocation(&plan.revoked);
                        let commit = self.commit_before_reconciling(now);
                        self.modern.step = Step::Committing(commit, plan);
                    }
                    None => return,
                },
                Step::Committing(Some(id), plan) if self.commits.contains_key(&id) => {
                    self.modern.step = Step::Committing(Some(id), plan);
                    return;
                }
                Step::Committing(_, plan) => {
                    if self.is_outdated() {
                        continue;
                    }
                    match plan.revoked.is_empty() {
                        true => self.take_partitions(plan),
                        false => {
                            self.tell(Event::revoked(&plan.revoked), Then::Modern);
                            self.modern.step = Step::Revoking(plan);
                        }
                    }
                }
                // The callback is gone, so the application is done with it.
                Step::Revoking(plan) => {
                    if !self.is_outdated() {
                        self.take_partitions(plan);
                    }
                }
                Step::Assigning(plan) => {
                    if !self.is_outdated() {
                        self.modern.current = Some(plan.goal);
                        self.restart_auto_commit(now);
                        self.modern.member = Member::Acknowledging;
                    }
                }
                Step::Losing => {
                    self.modern.step = Step::Losing;
                    self.tell_loss_or_release();
                    return;
                }
            }
        }
    }

    fn tell_loss_or_release(&mut self) {
        match self.modern_loss_told {
            true => {
                self.modern_loss_told = false;
                self.released();
            }
            false => self.tell_loss(),
        }
    }

    fn is_outdated(&self) -> bool {
        self.modern.member != Member::Reconciling || self.modern.rejoined
    }

    fn take_partitions(&mut self, plan: Plan) {
        self.subscriptions
            .assign_awaiting_callback(plan.assigned.clone(), &plan.added);
        self.tell(Event::assigned(&plan.added), Then::Modern);
        self.modern.step = Step::Assigning(plan);
    }

    fn commit_before_reconciling(&mut self, now: Instant) -> Option<u64> {
        let offsets = self.subscriptions.all_consumed();
        if !self.config.auto_commit() || offsets.is_empty() {
            return None;
        }
        Some(self.commit(offsets, Committer::Revocation, now))
    }

    /// What there is to do, if there is something, and if the application is done with what it has got.
    fn plan(&mut self, now: Instant) -> Option<Plan> {
        if self.modern.member != Member::Reconciling || !self.polling || !self.failures.is_empty() {
            return None;
        }
        let target = self.modern.target.clone()?;
        if self.modern.current.as_ref() == Some(&target) {
            return None;
        }
        let known: Vec<(Uuid, String)> = self
            .topics
            .0
            .iter()
            .filter(|(_, topic)| target.partitions.contains_key(&topic.id))
            .map(|(name, topic)| (topic.id, name.clone()))
            .collect();
        self.modern.names.extend(known);
        let mut goal = Numbered {
            number: target.number,
            epoch: target.epoch,
            partitions: Partitions::new(),
        };
        let mut assigned = BTreeSet::new();
        let mut unknown = Vec::new();
        for (topic, partitions) in target.partitions {
            match self.modern.names.get(&topic) {
                Some(name) => {
                    assigned.extend(partitions.iter().map(|p| (name.clone(), *p)));
                    goal.partitions.insert(topic, partitions);
                }
                None => unknown.push(topic),
            }
        }
        if !unknown.is_empty() {
            self.resolve(unknown, now);
        }
        if let Some(current) = &mut self.modern.current
            && current.partitions == goal.partitions
        {
            if *current == goal {
                // We wait for the names of the others.
                return None;
            }
            *current = goal;
            self.modern.member = Member::Acknowledging;
            return None;
        }
        let owned = self.subscriptions.assigned();
        Some(Plan {
            goal,
            added: &assigned - &owned,
            revoked: &owned - &assigned,
            assigned,
        })
    }

    /// The broker names topics by their IDs, and may know them before we do.
    fn resolve(&mut self, topics: Vec<Uuid>, now: Instant) {
        if self.modern.resolving || self.modern.resolve_at.is_some_and(|at| now < at) {
            return;
        }
        self.modern.resolving = true;
        self.modern.resolve_at = None;
        self.send(Order::Resolve(topics), Purpose::Resolve);
    }

    pub(super) fn on_names(&mut self, names: Result<BTreeMap<Uuid, String>>, now: Instant) {
        self.modern.resolving = false;
        let backoff = self.backoff(0);
        self.modern.resolve_at = Some(now + backoff);
        match names {
            Ok(names) => self.modern.names.extend(names),
            Err(error) => tracing::debug!("no names of topics: {error}"),
        }
    }

    /// The application is done with an event.
    pub(super) fn modern_callback_done(&mut self, event: &Event) {
        self.modern_loss_told = matches!(event, Event::Lost(_));
        if let Event::Assigned(partitions) = event {
            let partitions = partitions.iter().cloned().collect();
            self.subscriptions.enable_awaiting_callback(&partitions);
        }
    }

    // Leaving.

    pub(super) fn leave_modern(&mut self, how: LeaveGroup) {
        if !self.modern.is_silent() {
            self.send_goodbye(how, true);
        }
        if self.modern.member != Member::Fatal {
            self.modern.member = Member::Unsubscribed;
        }
        self.modern.epoch = JOIN;
        self.modern.step = Step::Idle;
        self.modern.in_flight = None;
        self.modern.current = None;
        self.modern.target = None;
        self.modern.names.clear();
        self.modern_loss_told = false;
    }

    fn send_goodbye(&mut self, how: LeaveGroup, unsubscribe: bool) {
        let is_static = self.config.group_instance_id.is_some();
        let epoch = match how {
            LeaveGroup::Always => LEAVE,
            _ if is_static => LEAVE_FOR_A_WHILE,
            _ => LEAVE,
        };
        if !self.is_coordinator_known() {
            return;
        }
        let request = self.modern_heartbeat(epoch, unsubscribe);
        let purpose = Purpose::ModernHeartbeat { leaving: true };
        self.send(Order::ModernHeartbeat(request), purpose);
    }
}
