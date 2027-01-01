//! The ID and the epoch of a producer, and its transactions, as a state machine (K-21).
//!
//! It says which request comes next and gets the answers. It behaves like `TransactionManager` of the Java client.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use kafka_protocol::error::ResponseError as E;

use super::GroupMetadata;
use super::outcome::Promise;
use super::sequences::Parts;
use crate::client::Coordinator;
use crate::error::check;
use crate::{Error, Result};

pub(super) type TopicPartition = (Arc<str>, i32);

/// Who a batch is from. A broker refuses an older epoch than the newest that it has seen.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Identity {
    pub id: i64,
    pub epoch: i16,
}

impl Identity {
    pub const NONE: Identity = Identity { id: -1, epoch: -1 };

    pub fn is_valid(self) -> bool {
        self.id >= 0
    }
}

/// The next offset that a group reads, as part of a transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransactionOffset {
    pub offset: i64,
    pub leader_epoch: Option<i32>,
    pub metadata: String,
}

pub(super) type Offsets = BTreeMap<TopicPartition, TransactionOffset>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum State {
    Uninitialized,
    Initializing,
    Ready,
    InTransaction,
    Committing,
    Aborting,
    /// Only an abort helps.
    AbortableError,
    /// Nothing helps but a new producer.
    FatalError,
}

impl State {
    fn can_become(self, next: State) -> bool {
        use State::*;
        match next {
            Uninitialized => matches!(self, Ready | AbortableError),
            Initializing => matches!(self, Uninitialized | Committing | Aborting),
            Ready => matches!(self, Initializing | Committing | Aborting),
            InTransaction => self == Ready,
            Committing => self == InTransaction,
            Aborting => matches!(self, InTransaction | AbortableError),
            AbortableError => {
                matches!(
                    self,
                    InTransaction | Committing | AbortableError | Initializing
                )
            }
            FatalError => true,
        }
    }
}

/// What the task sends for us, always one at a time.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum Request {
    FindCoordinator(Coordinator, String),
    /// With the identity that we have, this asks for the next epoch.
    InitProducerId {
        current: Identity,
    },
    AddPartitions {
        by: Identity,
        partitions: Vec<TopicPartition>,
    },
    AddOffsets {
        by: Identity,
        group: GroupMetadata,
        offsets: Offsets,
    },
    CommitOffsets {
        by: Identity,
        group: GroupMetadata,
        offsets: Offsets,
        /// Fixed at submission, including across coordinator changes and retries.
        ids: BTreeMap<Arc<str>, uuid::Uuid>,
        /// With version 2 of transactions, this also adds the group to the transaction.
        v2: bool,
    },
    End {
        by: Identity,
        commit: bool,
        v2: bool,
    },
}

impl Request {
    /// Those with a lower number go first.
    fn priority(&self) -> u8 {
        match self {
            Request::FindCoordinator(..) => 0,
            Request::InitProducerId { current } if !current.is_valid() => 1,
            Request::AddPartitions { .. }
            | Request::AddOffsets { .. }
            | Request::CommitOffsets { .. } => 2,
            Request::End { .. } => 3,
            // A new epoch comes after the end of the transaction.
            Request::InitProducerId { .. } => 4,
        }
    }

    pub fn is_end(&self) -> bool {
        matches!(self, Request::End { .. })
    }
}

/// A request that waits, or that is on its way.
pub(super) struct Call {
    pub request: Request,
    pub result: Promise,
    /// Somebody who waits until this is over, however it ends.
    after: Option<Promise>,
    /// It was sent before, so it has to wait a bit.
    pub is_retry: bool,
    pub backoff: Duration,
}

impl Call {
    fn finish(self, result: Result<()>) {
        match result {
            Ok(()) => self.result.done(),
            Err(e) => self.result.fail(e),
        }
        self.after.iter().for_each(Promise::done);
    }
}

/// Where a request has to go.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Target {
    Anybody,
    Broker(i32),
    /// The coordinator is not known, or not any more.
    Unknown,
}

#[derive(Debug, Clone)]
pub(super) enum Answer {
    Coordinator {
        code: i16,
        broker: i32,
    },
    ProducerId {
        code: i16,
        new: Identity,
    },
    Partitions(Vec<(TopicPartition, i16)>),
    /// To `AddOffsets`.
    Code(i16),
    /// To `End`. A new broker says how the next transaction is stamped.
    Ended {
        code: i16,
        next: Option<Identity>,
    },
    /// Nobody knows whether the broker has got the request.
    Lost,
    /// The broker could not be reached, so it has not got it.
    NotSent,
    /// The broker does not know the request.
    Unsupported(Error),
}

/// A call of the application that changes the state, until somebody has got its result.
struct Transition {
    result: Promise,
    to: State,
    name: &'static str,
}

pub(super) struct Transactions {
    pub id: Option<String>,
    backoff: Duration,
    pub state: State,
    pub last_error: Option<Error>,
    pub identity: Identity,
    /// Partitions that the coordinator has to hear of, those that it hears of right now, and those that it knows.
    new: BTreeSet<TopicPartition>,
    pending: BTreeSet<TopicPartition>,
    added: BTreeSet<TopicPartition>,
    calls: Vec<Call>,
    in_flight: Option<Call>,
    /// Offsets that no broker has confirmed yet.
    offsets: Offsets,
    transition: Option<Transition>,
    coordinator: Option<i32>,
    group_coordinator: Option<i32>,
    /// The coordinator can give us a new epoch (KIP-360).
    can_bump: bool,
    /// The coordinator knows of the transaction, so it has to be ended.
    pub started: bool,
    /// We need a new epoch before we can go on.
    pub bump_required: bool,
    /// A request may still arrive after the marker. Renew after EndTxn, without changing its result.
    lost_request: bool,
    /// Kafka 4: a partition is added by the first batch that goes there, and each transaction has an epoch of its own
    /// (KIP-890).
    pub v2: bool,
    /// What was read last from the brokers about `transaction.version`.
    latest_v2: bool,
    /// Whether an event is worked on, and not a call. A mistake there leaves us in an unknown state.
    pub in_background: bool,
}

/// The first request of a transaction has to wait until the end of the last one is written everywhere. That does not take
/// long.
pub(super) const SHORT_BACKOFF: Duration = Duration::from_millis(20);

impl Transactions {
    pub fn new(id: Option<String>, backoff: Duration) -> Self {
        Transactions {
            id,
            backoff,
            state: State::Uninitialized,
            last_error: None,
            identity: Identity::NONE,
            new: BTreeSet::new(),
            pending: BTreeSet::new(),
            added: BTreeSet::new(),
            calls: Vec::new(),
            in_flight: None,
            offsets: Offsets::new(),
            transition: None,
            coordinator: None,
            group_coordinator: None,
            can_bump: false,
            started: false,
            bump_required: false,
            lost_request: false,
            v2: false,
            latest_v2: false,
            in_background: false,
        }
    }

    pub fn is_transactional(&self) -> bool {
        self.id.is_some()
    }

    // Calls of the application.

    pub fn initialize(&mut self) -> Result<Promise> {
        self.fail_if_broken()?;
        self.transition_call(State::Initializing, "init_transactions", |me| {
            me.become_state(State::Initializing, None)?;
            let current = Identity::NONE;
            Ok(me.enqueue(Request::InitProducerId { current }))
        })
    }

    pub fn begin(&mut self) -> Result<()> {
        self.check_transactional()?;
        self.check_no_transition("begin")?;
        self.fail_if_broken()?;
        self.become_state(State::InTransaction, None)
    }

    pub fn commit(&mut self) -> Result<Promise> {
        self.transition_call(State::Committing, "commit", |me| {
            me.fail_if_broken()?;
            me.become_state(State::Committing, None)?;
            Ok(me.end(true))
        })
    }

    pub fn abort(&mut self) -> Result<Promise> {
        self.transition_call(State::Aborting, "abort", |me| {
            if me.state != State::AbortableError {
                me.fail_if_broken()?;
            }
            me.become_state(State::Aborting, None)?;
            // Nothing more is sent, so there is no need to add these.
            me.new.clear();
            Ok(me.end(false))
        })
    }

    fn end(&mut self, commit: bool) -> Promise {
        self.enqueue_partitions();
        let (by, v2) = (self.identity, self.v2);
        // The transaction ends with the version that it has begun with.
        self.see_version(false);
        let ended = self.enqueue(Request::End { by, commit, v2 });
        match self.bump_required {
            true => self.enqueue(Request::InitProducerId { current: by }),
            false => ended,
        }
    }

    pub fn send_offsets(
        &mut self,
        offsets: Offsets,
        group: GroupMetadata,
        metadata: &crate::metadata::Metadata,
    ) -> Result<Promise> {
        self.check_transactional()?;
        self.check_no_transition("send_offsets")?;
        self.fail_if_broken()?;
        if self.state != State::InTransaction {
            let e = format!(
                "offsets need a transaction, but the state is {:?}",
                self.state
            );
            return Err(Error::State(e));
        }
        let by = self.identity;
        if self.v2 {
            self.started = true;
            let request = self.commit_offsets(group, offsets, Some(metadata));
            return Ok(self.enqueue(request));
        }
        Ok(self.enqueue(Request::AddOffsets { by, group, offsets }))
    }

    /// Has to be called before the first batch goes to a partition in a transaction, and does nothing after that.
    pub fn add_partition(&mut self, partition: &TopicPartition) -> Result<()> {
        self.fail_if_broken()?;
        self.check_no_transition("send")?;
        if !self.is_transactional() {
            return Ok(());
        }
        if !self.identity.is_valid() || self.state != State::InTransaction {
            let e = format!(
                "records need a transaction, but the state is {:?}",
                self.state
            );
            return Err(Error::State(e));
        }
        if self.v2 {
            self.added.insert(partition.clone());
            self.started = true;
        } else if !self.added.contains(partition) && !self.pending.contains(partition) {
            self.new.insert(partition.clone());
        }
        Ok(())
    }

    fn transition_call(
        &mut self,
        to: State,
        name: &'static str,
        f: impl FnOnce(&mut Self) -> Result<Promise>,
    ) -> Result<Promise> {
        self.check_transactional()?;
        if let Some(t) = self.unseen_transition() {
            if t.to == to {
                return Ok(t.result.clone());
            }
            return Err(another_call(name, t.name));
        }
        let result = f(self)?;
        self.transition = Some(Transition {
            result: result.clone(),
            to,
            name,
        });
        Ok(result)
    }

    fn unseen_transition(&mut self) -> Option<&Transition> {
        self.transition.take_if(|t| t.result.is_seen());
        self.transition.as_ref()
    }

    fn check_no_transition(&mut self, name: &str) -> Result<()> {
        match self.unseen_transition() {
            Some(t) => Err(another_call(name, t.name)),
            None => Ok(()),
        }
    }

    fn check_transactional(&self) -> Result<()> {
        match self.id {
            Some(_) => Ok(()),
            None => Err(Error::State("this producer has no transactional.id".into())),
        }
    }

    /// The error for everything that is tried after an error.
    pub fn fail_if_broken(&self) -> Result<()> {
        match &self.last_error {
            Some(e) if self.has_error() => Err(match e {
                e if e.is_fenced() => e.clone(),
                e @ Error::State(_) => e.clone(),
                e => Error::Earlier(Box::new(e.clone())),
            }),
            _ => Ok(()),
        }
    }

    // The state.

    fn become_state(&mut self, next: State, error: Option<Error>) -> Result<()> {
        if !self.state.can_become(next) {
            let e = Error::State(format!("cannot go from {:?} to {next:?}", self.state));
            if self.in_background {
                self.state = State::FatalError;
                self.last_error = Some(e.clone());
            }
            return Err(e);
        }
        tracing::debug!(id = self.id, "{:?} -> {next:?} {error:?}", self.state);
        self.state = next;
        self.last_error = error;
        Ok(())
    }

    pub fn has_error(&self) -> bool {
        matches!(self.state, State::AbortableError | State::FatalError)
    }

    pub fn has_fatal_error(&self) -> bool {
        self.state == State::FatalError
    }

    pub fn is_ending(&self) -> bool {
        matches!(self.state, State::Committing | State::Aborting)
    }

    /// There is a transaction that has not come to its end.
    pub fn is_ongoing(&self) -> bool {
        self.state == State::InTransaction
            || self.is_ending()
            || self.state == State::AbortableError
    }

    pub fn has_calls(&self) -> bool {
        !self.calls.is_empty()
    }

    pub fn in_flight(&self) -> Option<&Call> {
        self.in_flight.as_ref()
    }

    /// The error can be cured with an abort.
    pub fn abortable_error(&mut self, e: Error) -> Result<()> {
        // It is being aborted already.
        if self.state == State::Aborting {
            return Ok(());
        }
        self.become_state(State::AbortableError, Some(e))
    }

    pub fn fatal_error(&mut self, e: Error) {
        let _ = self.become_state(State::FatalError, Some(e.clone()));
        // Their transactions have ended, even if there is no new epoch.
        let calls = self.calls.iter().chain(&self.in_flight);
        calls.for_each(|c| c.after.iter().for_each(Promise::done));
        if let Some(t) = &self.transition {
            t.result.fail(e);
        }
    }

    /// We need a new epoch, and have to ask for it. With version 2 there is one after each transaction anyway.
    pub fn has_to_ask_for_epoch(&self) -> bool {
        self.can_bump && !self.v2
    }

    /// A retry can succeed while the first copy is still on its way (K-16).
    pub fn request_lost(&mut self) {
        self.lost_request |= self.is_transactional() && self.has_to_ask_for_epoch();
    }

    /// We do not know what has become of some batches.
    pub fn lost_batches(&mut self) {
        if self.has_fatal_error() {
            return;
        }
        let why =
            "it is not known whether some records were written, and they cannot be sent again";
        if self.can_bump || self.v2 {
            self.bump_required |= self.has_to_ask_for_epoch();
            if !self.has_error() {
                let _ = self.abortable_error(Error::State(format!("{why}: abort the transaction")));
            }
        } else {
            self.fatal_error(Error::State(why.into()));
        }
    }

    /// After an error that concerns more than a single batch.
    pub fn failed(&mut self, e: Error) {
        let fatal = matches!(e, Error::UnsupportedVersion(_))
            || matches!(
                e.code(),
                Some(
                    E::ClusterAuthorizationFailed
                        | E::TransactionalIdAuthorizationFailed
                        | E::ProducerFenced
                        | E::UnsupportedVersion
                        | E::InvalidProducerIdMapping
                )
            );
        if fatal {
            self.fatal_error(e);
        } else if self.is_transactional() {
            // All attempts are over, so the application must not take it for something that it can just try again.
            let e = match e.is_retriable() || e.code() == Some(E::InvalidTxnState) {
                true => Error::Abortable(Box::new(e)),
                false => e,
            };
            self.bump_required |= self.has_to_ask_for_epoch() && !self.is_ending();
            let _ = self.abortable_error(e);
        }
    }

    /// Without the permission, one can only start again from the beginning.
    pub fn uninitialize(&mut self, e: Error) {
        let _ = self.become_state(State::Uninitialized, None);
        if let Some(t) = &self.transition {
            t.result.fail(e);
        }
        self.last_error = None;
    }

    /// What the brokers say about `transaction.version`. Counts from the next transaction on.
    pub fn set_v2(&mut self, v2: bool) {
        self.latest_v2 = v2;
    }

    pub fn see_version(&mut self, starting: bool) {
        // The new version needs an epoch that no old request has.
        self.bump_required |= !starting && !self.v2 && self.latest_v2;
        self.v2 = self.latest_v2;
    }

    // Partitions.

    pub fn may_send_to(&self, partition: &TopicPartition) -> bool {
        !self.has_fatal_error() && (!self.is_transactional() || self.added.contains(partition))
    }

    #[cfg(test)]
    pub fn contains(&self, partition: &TopicPartition) -> bool {
        self.added.contains(partition)
    }

    #[cfg(test)]
    pub fn is_adding(&self, partition: &TopicPartition) -> bool {
        self.new.contains(partition) || self.pending.contains(partition)
    }

    #[cfg(test)]
    pub fn has_partitions_to_add(&self) -> bool {
        !self.new.is_empty() || !self.pending.is_empty()
    }

    #[cfg(test)]
    pub fn has_offsets_to_commit(&self) -> bool {
        !self.offsets.is_empty()
    }

    fn enqueue_partitions(&mut self) {
        if self.new.is_empty() {
            return;
        }
        self.pending.append(&mut self.new);
        let partitions = self.pending.iter().cloned().collect();
        let by = self.identity;
        self.enqueue(Request::AddPartitions { by, partitions });
    }

    fn commit_offsets(
        &mut self,
        group: GroupMetadata,
        offsets: Offsets,
        metadata: Option<&crate::metadata::Metadata>,
    ) -> Request {
        self.offsets.extend(offsets);
        let ids = self
            .offsets
            .keys()
            .filter_map(|(name, _)| Some((name.clone(), metadata?.topic_id(name)?)))
            .collect();
        Request::CommitOffsets {
            by: self.identity,
            group,
            offsets: self.offsets.clone(),
            ids,
            v2: self.v2,
        }
    }

    // Epochs of an idempotent producer.

    /// Without transactions, a producer can take the next epoch itself. That is allowed because its ID is only its own.
    pub fn bump_epoch(&mut self, parts: &mut Parts) {
        if self.is_transactional() {
            return;
        }
        // Without an ID, a new one is on its way, and that is as good as a new epoch.
        if std::mem::take(&mut self.bump_required) && self.identity.is_valid() {
            if self.identity.epoch == i16::MAX {
                self.identity = Identity::NONE;
                let _ = self.become_state(State::Uninitialized, None);
            } else {
                self.identity.epoch += 1;
                self.renumber(parts);
            }
        }
        if self.state != State::Initializing && !self.identity.is_valid() && !self.has_error() {
            let _ = self.become_state(State::Initializing, None);
            let current = Identity::NONE;
            self.enqueue(Request::InitProducerId { current });
        }
    }

    /// Numbers those partitions from 0 on that need it, now that there is a new epoch or ID.
    fn renumber(&self, parts: &mut Parts) {
        for part in parts.values_mut().filter(|p| p.renumber) {
            part.start_again(self.identity);
            part.unresolved = None;
            part.renumber = false;
        }
    }

    // Requests.

    fn enqueue(&mut self, request: Request) -> Promise {
        let result = Promise::default();
        self.push(Call {
            request,
            result: result.clone(),
            after: None,
            is_retry: false,
            backoff: self.backoff,
        });
        result
    }

    fn push(&mut self, call: Call) {
        let after = |c: &Call| c.request.priority() <= call.request.priority();
        let at = self.calls.partition_point(after);
        self.calls.insert(at, call);
    }

    fn retry(&mut self, mut call: Call) {
        call.is_retry = true;
        self.push(call);
    }

    pub fn coordinator(&self, kind: Coordinator) -> Option<i32> {
        match kind {
            Coordinator::Group => self.group_coordinator,
            Coordinator::Transaction => self.coordinator,
        }
    }

    fn needs(&self, request: &Request) -> Option<(Coordinator, String)> {
        match request {
            Request::FindCoordinator(..) => None,
            Request::CommitOffsets { group, .. } => {
                Some((Coordinator::Group, group.group_id.clone()))
            }
            _ => Some((Coordinator::Transaction, self.id.clone()?)),
        }
    }

    pub fn target(&self, request: &Request) -> Target {
        match self.needs(request) {
            None => Target::Anybody,
            Some((kind, _)) => match self.coordinator(kind) {
                Some(broker) => Target::Broker(broker),
                None => Target::Unknown,
            },
        }
    }

    fn find_coordinator(&mut self, kind: Coordinator, key: String) {
        match kind {
            Coordinator::Group => self.group_coordinator = None,
            Coordinator::Transaction => self.coordinator = None,
        }
        self.enqueue(Request::FindCoordinator(kind, key));
    }

    /// A connection to the coordinator is there, and says whether it can give out new epochs.
    pub fn coordinator_is_ready(&mut self, can_bump: bool) {
        self.can_bump = can_bump;
    }

    /// The next request, if one can be sent. `incomplete` says whether there are batches without a result.
    pub fn next(&mut self, incomplete: bool) -> Option<&Call> {
        if self.in_flight.is_some() {
            return None;
        }
        self.enqueue_partitions();
        loop {
            // All records come before the end of their transaction.
            if self.calls.first()?.request.is_end() && incomplete {
                return None;
            }
            let call = self.calls.remove(0);
            if let Some(e) = self.last_error.clone().filter(|_| self.has_error()) {
                // Whoever wants to abort needs the coordinator as well.
                let harmless = matches!(call.request, Request::FindCoordinator(..));
                if self.has_fatal_error() || !harmless {
                    call.finish(Err(e));
                    continue;
                }
            }
            // A retry with a deleted topic's ID must not keep EndTxn from aborting.
            if self.state == State::Aborting
                && matches!(call.request, Request::CommitOffsets { v2: true, .. })
            {
                self.offsets.clear();
                call.finish(Err(Error::Aborted));
                continue;
            }
            if call.request.is_end() && !self.started {
                // The coordinator does not know of it, so there is nothing to end.
                let _ = self.reset(call);
            } else if self.target(&call.request) == Target::Unknown {
                let (kind, key) = self.needs(&call.request)?;
                self.push(call);
                self.find_coordinator(kind, key);
            } else {
                self.in_flight = Some(call);
                return self.in_flight.as_ref();
            }
        }
    }

    /// The permission is missing, so all that wait hear of it.
    pub fn fail_calls(&mut self, e: &Error) {
        for call in std::mem::take(&mut self.calls) {
            call.finish(Err(e.clone()));
        }
        let _ = self.abortable_error(e.clone());
    }

    /// The producer is closed, and nobody waits for the end of the transaction.
    pub fn close(&mut self) {
        let e = Error::State("the producer was closed by force".into());
        let calls = std::mem::take(&mut self.calls);
        for call in self.in_flight.take().into_iter().chain(calls) {
            call.finish(Err(e.clone()));
        }
        self.fatal_error(e);
    }

    // Answers.

    fn fatal(&mut self, call: Call, e: Error) {
        call.finish(Err(e.clone()));
        self.fatal_error(e);
    }

    fn abortable(&mut self, call: Call, e: Error) -> Result<()> {
        let result = self.abortable_error(e.clone());
        call.finish(Err(e));
        result
    }

    fn abortable_if_possible(&mut self, call: Call, e: Error) -> Result<()> {
        if self.can_bump || self.v2 {
            self.bump_required |= self.has_to_ask_for_epoch();
            return self.abortable(call, e);
        }
        self.fatal(call, e);
        Ok(())
    }

    /// The answer to the request that is on its way. An error is a mistake of ours, and leaves the fatal state.
    pub fn answer(&mut self, answer: Answer, parts: &mut Parts) -> Result<()> {
        let Some(mut call) = self.in_flight.take() else {
            return Ok(());
        };
        let request = call.request.clone();
        let answer = match answer {
            Answer::NotSent => {
                self.moved(call);
                return Ok(());
            }
            Answer::Lost => {
                // A copy can still arrive, and must not count for the next transaction (K-16).
                let late = matches!(
                    request,
                    Request::AddPartitions { .. }
                        | Request::AddOffsets { .. }
                        | Request::CommitOffsets { .. }
                        | Request::End { .. }
                );
                if late {
                    self.request_lost();
                }
                self.moved(call);
                return Ok(());
            }
            Answer::Unsupported(e) => {
                self.fatal(call, e);
                return Ok(());
            }
            answer => answer,
        };
        // What all requests have in common.
        let code = match &answer {
            Answer::Coordinator { code, .. }
            | Answer::ProducerId { code, .. }
            | Answer::Code(code)
            | Answer::Ended { code, .. } => *code,
            _ => 0,
        };
        let context = context(&request);
        let error = check(context, code).err().map(|e| match &request {
            Request::FindCoordinator(Coordinator::Group, group) => about_group(e, group),
            Request::AddOffsets { group, .. } => about_group(e, &group.group_id),
            _ => e,
        });
        let code = error.as_ref().and_then(Error::code);
        match (request, answer, error) {
            (Request::FindCoordinator(kind, _), Answer::Coordinator { broker, .. }, error) => {
                match (code, error) {
                    (_, None) => {
                        match kind {
                            Coordinator::Group => self.group_coordinator = Some(broker),
                            Coordinator::Transaction => self.coordinator = Some(broker),
                        }
                        call.finish(Ok(()));
                    }
                    (_, Some(e)) if e.is_retriable() => self.retry(call),
                    (Some(E::GroupAuthorizationFailed | E::TransactionAbortable), Some(e)) => {
                        self.abortable(call, e)?
                    }
                    (_, Some(e)) => self.fatal(call, e),
                }
            }
            (Request::InitProducerId { current }, Answer::ProducerId { new, .. }, None) => {
                self.identity = new;
                self.become_state(State::Ready, None)?;
                if current.is_valid() {
                    parts.values_mut().for_each(|p| p.forget());
                    self.bump_required = false;
                } else {
                    self.renumber(parts);
                    self.see_version(true);
                }
                call.finish(Ok(()));
            }
            (Request::InitProducerId { .. }, _, Some(e)) => match code {
                Some(E::NotCoordinator | E::CoordinatorNotAvailable) => self.moved(call),
                _ if e.is_retriable() => self.retry(call),
                Some(
                    E::TransactionalIdAuthorizationFailed
                    | E::ClusterAuthorizationFailed
                    | E::TransactionAbortable,
                ) => self.abortable(call, e)?,
                _ => self.fatal(call, fenced(e)),
            },
            (Request::AddPartitions { partitions, .. }, Answer::Partitions(codes), _) => {
                self.partitions_answer(call, &partitions, codes)?
            }
            (Request::AddOffsets { group, offsets, .. }, Answer::Code(_), None) => {
                self.started = true;
                // The result is there after the next request.
                call.request = self.commit_offsets(group, offsets, None);
                call.is_retry = false;
                self.push(call);
            }
            (Request::AddOffsets { .. }, _, Some(e)) => match code {
                Some(E::NotCoordinator | E::CoordinatorNotAvailable) => self.moved(call),
                _ if e.is_retriable() => self.retry(call),
                Some(E::UnknownProducerId) => self.abortable_if_possible(call, e)?,
                Some(E::GroupAuthorizationFailed | E::TransactionAbortable) => {
                    self.abortable(call, e)?
                }
                _ => self.fatal(call, fenced(e)),
            },
            (Request::CommitOffsets { .. }, Answer::Partitions(codes), _) => {
                self.offsets_answer(call, codes)?
            }
            (Request::End { .. }, Answer::Ended { next, .. }, None) => {
                if let Some(next) = next.filter(|n| n.is_valid()) {
                    self.identity = next;
                    parts.values_mut().for_each(|p| p.forget());
                }
                self.reset(call)?;
            }
            (Request::End { commit, .. }, _, Some(e)) => match code {
                Some(E::NotCoordinator | E::CoordinatorNotAvailable) => self.moved(call),
                _ if e.is_retriable() => self.retry(call),
                Some(E::UnknownProducerId) => self.abortable_if_possible(call, e)?,
                Some(E::TransactionAbortable) if commit => self.abortable(call, e)?,
                // An abort that needs an abort would go on forever.
                Some(E::TransactionAbortable) => self.fatal(call, Error::Earlier(Box::new(e))),
                _ => self.fatal(call, fenced(e)),
            },
            (request, answer, _) => {
                let e = Error::protocol(format!("{answer:?} is no answer to {request:?}"));
                self.fatal(call, e);
            }
        }
        Ok(())
    }

    /// The coordinator is another one now, or cannot be reached.
    fn moved(&mut self, call: Call) {
        if let Some((kind, key)) = self.needs(&call.request) {
            self.find_coordinator(kind, key);
        }
        self.retry(call);
    }

    fn partitions_answer(
        &mut self,
        mut call: Call,
        asked: &[TopicPartition],
        codes: Vec<(TopicPartition, i16)>,
    ) -> Result<()> {
        call.backoff = self.backoff;
        let (mut denied, mut failed) = (BTreeSet::new(), None);
        let missing = asked.iter().find(|p| !codes.iter().any(|(q, _)| q == *p));
        if let Some((topic, partition)) = missing {
            let e = format!("AddPartitionsToTxn: no answer for {topic}-{partition}");
            failed = Some(Error::protocol(e));
        }
        for ((topic, partition), code) in &codes {
            let Err(e) = check("AddPartitionsToTxn", *code) else {
                continue;
            };
            match e.code() {
                Some(E::CoordinatorNotAvailable | E::NotCoordinator) => {
                    self.moved(call);
                    return Ok(());
                }
                Some(E::ConcurrentTransactions) => {
                    if self.added.is_empty() {
                        call.backoff = self.backoff.min(SHORT_BACKOFF);
                    }
                    self.retry(call);
                    return Ok(());
                }
                _ if e.is_retriable() => {
                    self.retry(call);
                    return Ok(());
                }
                Some(
                    E::InvalidProducerEpoch
                    | E::ProducerFenced
                    | E::TransactionalIdAuthorizationFailed
                    | E::InvalidTxnState
                    | E::InvalidProducerIdMapping,
                ) => {
                    self.fatal(call, fenced(e));
                    return Ok(());
                }
                Some(E::UnknownProducerId) => return self.abortable_if_possible(call, e),
                Some(E::TransactionAbortable) => return self.abortable(call, e),
                Some(E::TopicAuthorizationFailed) => {
                    denied.insert(&**topic);
                }
                // It would have been possible without one of the others.
                Some(E::OperationNotAttempted) if failed.is_some() => {}
                _ => failed = Some(about(&e, format!("{topic}-{partition}"))),
            }
        }
        if !denied.is_empty() {
            let e = Error::broker("AddPartitionsToTxn", E::TopicAuthorizationFailed);
            let topics: Vec<_> = denied.into_iter().collect();
            failed = Some(about(&e, topics.join(", ")));
        }
        // If something is wrong, their batches are aborted, and those of the others can still be sent.
        for (partition, _) in &codes {
            self.pending.remove(partition);
        }
        if let Some(e) = failed {
            return self.abortable(call, e);
        }
        self.added.extend(codes.into_iter().map(|(p, _)| p));
        self.started = true;
        call.finish(Ok(()));
        Ok(())
    }

    fn offsets_answer(&mut self, call: Call, codes: Vec<(TopicPartition, i16)>) -> Result<()> {
        let mut moved = false;
        for (partition, code) in codes {
            let Err(e) = check("TxnOffsetCommit", code) else {
                self.offsets.remove(&partition);
                continue;
            };
            match e.code() {
                Some(E::CoordinatorNotAvailable | E::NotCoordinator | E::RequestTimedOut) => {
                    moved = true
                }
                // For example because the coordinator is still loading.
                _ if e.is_retriable() => {}
                Some(
                    E::GroupAuthorizationFailed
                    | E::FencedInstanceId
                    | E::TransactionAbortable
                    | E::UnknownMemberId
                    | E::GroupIdNotFound
                    | E::StaleMemberEpoch
                    | E::IllegalGeneration,
                ) => {
                    self.offsets.clear();
                    let e = match &call.request {
                        Request::CommitOffsets { group, .. } => about_group(e, &group.group_id),
                        _ => e,
                    };
                    return self.abortable(call, e);
                }
                _ => {
                    self.offsets.clear();
                    self.fatal(call, fenced(e));
                    return Ok(());
                }
            }
        }
        if self.offsets.is_empty() {
            call.finish(Ok(()));
        } else if moved {
            self.moved(call);
        } else {
            self.retry(call);
        }
        Ok(())
    }

    /// After the end of a transaction, which `call` was for.
    fn reset(&mut self, mut call: Call) -> Result<()> {
        let bump = std::mem::take(&mut self.bump_required) | std::mem::take(&mut self.lost_request);
        self.started = false;
        self.new.clear();
        self.pending.clear();
        self.added.clear();
        // After an abort, some can be left. They must not get into the next transaction.
        self.offsets.clear();
        let next = match bump {
            true => State::Initializing,
            false => State::Ready,
        };
        self.become_state(next, None)?;
        // If a request got lost, nobody has asked for the new epoch yet. The transaction has ended, whatever becomes
        // of that, but the next one cannot begin before.
        let asked = |c: &Call| matches!(c.request, Request::InitProducerId { .. });
        if bump && !self.calls.iter().any(asked) {
            let result = Promise::default();
            let after = std::mem::replace(&mut call.result, result.clone());
            self.push(Call {
                request: Request::InitProducerId {
                    current: self.identity,
                },
                result,
                after: Some(after),
                is_retry: false,
                backoff: self.backoff,
            });
        }
        call.finish(Ok(()));
        Ok(())
    }
}

fn another_call(name: &str, before: &str) -> Error {
    Error::State(format!(
        "{name} is not possible, because nobody has got the result of {before} yet: call it again"
    ))
}

/// Old coordinators have another name for it.
fn fenced(e: Error) -> Error {
    match e {
        Error::Broker {
            context,
            error: E::InvalidProducerEpoch,
            ..
        } => Error::broker(context, E::ProducerFenced),
        e => e,
    }
}

/// Says which group it is that we have no permission for.
fn about_group(e: Error, group: &str) -> Error {
    match e.code() {
        Some(E::GroupAuthorizationFailed) => about(&e, group.into()),
        _ => e,
    }
}

fn about(e: &Error, what: String) -> Error {
    match e {
        Error::Broker { context, error, .. } => Error::Broker {
            context,
            error: *error,
            message: Some(what.into()),
        },
        e => e.clone(),
    }
}

fn context(request: &Request) -> &'static str {
    match request {
        Request::FindCoordinator(..) => "FindCoordinator",
        Request::InitProducerId { .. } => "InitProducerId",
        Request::AddPartitions { .. } => "AddPartitionsToTxn",
        Request::AddOffsets { .. } => "AddOffsetsToTxn",
        Request::CommitOffsets { .. } => "TxnOffsetCommit",
        Request::End { .. } => "EndTxn",
    }
}
