//! The transaction coordinator.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;

use kafka_protocol::error::ResponseError as E;
use kafka_protocol::messages::add_partitions_to_txn_response::{
    AddPartitionsToTxnPartitionResult, AddPartitionsToTxnTopicResult,
};
use kafka_protocol::messages::txn_offset_commit_response::{
    TxnOffsetCommitResponsePartition, TxnOffsetCommitResponseTopic,
};
use kafka_protocol::messages::{
    AddOffsetsToTxnRequest, AddOffsetsToTxnResponse, AddPartitionsToTxnRequest,
    AddPartitionsToTxnResponse, InitProducerIdRequest, InitProducerIdResponse,
    TxnOffsetCommitRequest, TxnOffsetCommitResponse,
};
use tokio::time::Instant;
use uuid::Uuid;

use super::{Cluster, Era, State, code};

// The last signed short is reserved for the marker that fences an active producer.
const LAST_CLIENT_EPOCH: i16 = i16::MAX - 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    Empty,
    Ongoing,
    /// It is decided whether it is committed, and the markers are on their way.
    Ending(bool),
    Done(bool),
}

#[derive(Clone, Copy)]
struct CompletedV2 {
    prior: (i64, i16),
    next: (i64, i16),
}

pub struct Txn {
    pub producer_id: i64,
    pub epoch: i16,
    /// The previous epoch that InitProducerId can use to recover the current one.
    before: Option<(i64, i16)>,
    completed_v2: Option<CompletedV2>,
    pub phase: Phase,
    pub partitions: BTreeMap<(String, i32), uuid::Uuid>,
    pub groups: BTreeSet<String>,
    pub since: Instant,
    pub timeout: Duration,
}

impl Txn {
    pub fn is_settled(&self) -> bool {
        matches!(self.phase, Phase::Empty | Phase::Done(_))
    }

    fn abort_and_fence(&mut self, remember_previous: bool) {
        self.before = remember_previous.then_some((self.producer_id, self.epoch));
        self.epoch = self.epoch.saturating_add(1);
        self.phase = Phase::Ending(false);
    }
}

impl State {
    /// The transaction of a producer that is still the newest one.
    fn txn(&mut self, id: &str, producer_id: i64, epoch: i16) -> Result<&mut Txn, E> {
        if id.is_empty() {
            return Err(E::InvalidRequest);
        }
        let txn = self.txns.get_mut(id).ok_or(E::InvalidProducerIdMapping)?;
        txn.validate_identity((producer_id, epoch))?;
        Ok(txn)
    }

    fn begin(&mut self, id: &str, producer_id: i64, epoch: i16) -> Result<&mut Txn, E> {
        let txn = self.txn(id, producer_id, epoch)?;
        match txn.phase {
            Phase::Ending(_) => return Err(E::ConcurrentTransactions),
            Phase::Ongoing => {}
            Phase::Empty | Phase::Done(_) => {
                txn.phase = Phase::Ongoing;
                txn.completed_v2 = None;
                if txn.before.is_some_and(|old| old.0 != txn.producer_id) {
                    txn.before = None;
                }
                txn.since = Instant::now();
                txn.partitions.clear();
                txn.groups.clear();
            }
        }
        Ok(txn)
    }

    fn check_redpanda_identity(&self, id: &str, producer: (i64, i16)) -> Result<(), E> {
        let txn = self.txns.get(id).ok_or(E::InvalidProducerIdMapping)?;
        if txn.producer_id != producer.0 || producer.1 > txn.epoch {
            return Err(E::InvalidProducerIdMapping);
        }
        if producer.1 < txn.epoch {
            return Err(E::InvalidProducerEpoch);
        }
        Ok(())
    }

    fn partition_id(&self, topic: &str, partition: i32) -> Option<Uuid> {
        self.partition_view(topic, partition)?;
        self.topic_id(topic)
    }

    pub fn add_group(&mut self, id: &str, producer: (i64, i16), group: &str) -> Result<(), E> {
        let txn = self.begin(id, producer.0, producer.1)?;
        txn.groups.insert(group.to_string());
        Ok(())
    }

    pub(super) fn add_partition_v2(
        &mut self,
        id: &str,
        producer: (i64, i16),
        partition: &(String, i32),
    ) -> Result<(), E> {
        let topic_id = self
            .partition_id(&partition.0, partition.1)
            .ok_or(E::UnknownTopicOrPartition)?;
        let txn = self
            .begin(id, producer.0, producer.1)
            .map_err(|e| verification_error(e, true))?;
        txn.partitions.insert(partition.clone(), topic_id);
        Ok(())
    }

    /// Check the current identity before verifying group or partition enrollment.
    fn verify_identity(&self, id: &str, producer: (i64, i16)) -> Result<&Txn, E> {
        if id.is_empty() {
            return Err(E::InvalidRequest);
        }
        let txn = self.txns.get(id).ok_or(E::InvalidProducerIdMapping)?;
        txn.validate_identity(producer)?;
        if matches!(txn.phase, Phase::Ending(_)) {
            return Err(E::ConcurrentTransactions);
        }
        Ok(txn)
    }

    fn verify_group(&self, id: &str, producer: (i64, i16), group: &str) -> Result<(), E> {
        let txn = self.verify_identity(id, producer)?;
        if txn.phase != Phase::Ongoing || !txn.groups.contains(group) {
            return Err(E::TransactionAbortable);
        }
        Ok(())
    }

    /// Whether a batch belongs to a transaction that is open.
    pub fn verify(
        &self,
        id: &str,
        producer: (i64, i16),
        partition: &(String, i32),
        version: i16,
    ) -> Result<(), E> {
        let result = (|| {
            let txn = self.verify_identity(id, producer)?;
            let topic_id = self
                .partition_id(&partition.0, partition.1)
                .ok_or(E::UnknownTopicOrPartition)?;
            if txn.phase != Phase::Ongoing || txn.partitions.get(partition) != Some(&topic_id) {
                return Err(E::TransactionAbortable);
            }
            Ok(())
        })();
        result.map_err(|e| match e {
            E::ConcurrentTransactions if version < 12 => E::NotEnoughReplicas,
            e => verification_error(e, version >= 11),
        })
    }
}

impl Txn {
    fn validate_identity(&self, producer: (i64, i16)) -> Result<(), E> {
        if self.producer_id != producer.0 {
            return Err(E::InvalidProducerIdMapping);
        }
        if self.epoch != producer.1 {
            return Err(E::ProducerFenced);
        }
        Ok(())
    }
}

pub(super) fn wire_fenced(error: E, version: i16, first_fenced: i16) -> E {
    if version < first_fenced && error == E::ProducerFenced {
        E::InvalidProducerEpoch
    } else {
        error
    }
}

fn verification_error(error: E, supports_abortable: bool) -> E {
    match error {
        E::ProducerFenced => E::InvalidProducerEpoch,
        E::TransactionAbortable if !supports_abortable => E::InvalidTxnState,
        e => e,
    }
}

impl Cluster {
    pub(super) fn handle_init_producer_id(
        self: &Arc<Self>,
        broker: i32,
        version: i16,
        req: InitProducerIdRequest,
    ) -> InitProducerIdResponse {
        let redpanda = self.redpanda.load(Relaxed);
        let result = (|| {
            let known = if redpanda && req.transactional_id.is_none() {
                None
            } else {
                match (req.producer_id.0, req.producer_epoch) {
                    (-1, -1) => None,
                    (-1, _) | (_, -1) => return Err(E::InvalidRequest),
                    identity => Some(identity),
                }
            };
            let Some(id) = req.transactional_id else {
                let mut state = self.state();
                let pid = state.next_producer_id;
                state.next_producer_id += 1;
                return Ok((pid, 0));
            };
            if id.0.is_empty() {
                return Err(E::InvalidRequest);
            }
            if !(1..=900_000).contains(&req.transaction_timeout_ms) {
                return Err(E::InvalidTransactionTimeout);
            }
            if self.state().txn_broker(&id.0) != broker {
                return Err(E::NotCoordinator);
            }
            self.init_producer(
                &id.0,
                known,
                Duration::from_millis(req.transaction_timeout_ms as u64),
            )
        })();
        let answer = InitProducerIdResponse::default();
        match result {
            Ok((pid, epoch)) => answer
                .with_producer_id(pid.into())
                .with_producer_epoch(epoch),
            Err(e) => answer
                .with_error_code(wire_fenced(e, version, 4).code())
                .with_producer_epoch(if redpanda { 0 } else { -1 }),
        }
    }

    pub(super) fn handle_add_partitions(
        &self,
        broker: i32,
        version: i16,
        req: AddPartitionsToTxnRequest,
    ) -> AddPartitionsToTxnResponse {
        let id = req.v3_and_below_transactional_id.0;
        let producer = (
            req.v3_and_below_producer_id.0,
            req.v3_and_below_producer_epoch,
        );
        let mut state = self.state();
        let mut missing = false;
        let mut partitions = BTreeMap::new();
        for topic in &req.v3_and_below_topics {
            for &partition in &topic.partitions {
                if let Some(topic_id) = state.partition_id(&topic.name, partition) {
                    partitions.insert((topic.name.0.to_string(), partition), topic_id);
                } else {
                    missing = true;
                }
            }
        }
        let result = if missing {
            Err(E::OperationNotAttempted)
        } else if state.txn_broker(&id) != broker {
            Err(E::NotCoordinator)
        } else {
            (|| {
                if self.redpanda.load(Relaxed) {
                    state.check_redpanda_identity(&id, producer)?;
                }
                state
                    .begin(&id, producer.0, producer.1)
                    .map(|txn| txn.partitions.extend(partitions))
            })()
        };
        let result = result.map_err(|e| wire_fenced(e, version, 2));
        let topics = req
            .v3_and_below_topics
            .into_iter()
            .map(|t| {
                let parts = t
                    .partitions
                    .into_iter()
                    .map(|p| {
                        let result = if missing && state.partition_view(&t.name, p).is_none() {
                            Err(E::UnknownTopicOrPartition)
                        } else {
                            result
                        };
                        AddPartitionsToTxnPartitionResult::default()
                            .with_partition_index(p)
                            .with_partition_error_code(code(result))
                    })
                    .collect();
                AddPartitionsToTxnTopicResult::default()
                    .with_name(t.name)
                    .with_results_by_partition(parts)
            })
            .collect();
        AddPartitionsToTxnResponse::default().with_results_by_topic_v3_and_below(topics)
    }

    pub(super) fn handle_add_offsets(
        &self,
        broker: i32,
        version: i16,
        req: AddOffsetsToTxnRequest,
    ) -> AddOffsetsToTxnResponse {
        let id = req.transactional_id.0;
        let producer = (req.producer_id.0, req.producer_epoch);
        let mut state = self.state();
        let redpanda = self.redpanda.load(Relaxed);
        let result = (|| {
            if state.txn_broker(&id) != broker {
                return Err(E::NotCoordinator);
            }
            if redpanda {
                state.check_redpanda_identity(&id, producer)?;
                if let Some(group) = state.groups.get(req.group_id.0.as_str()) {
                    group.may_enlist_redpanda_txn()?;
                }
            }
            state.add_group(&id, producer, &req.group_id.0)?;
            if redpanda {
                state
                    .group(&req.group_id.0)
                    .enlist_redpanda_producer(producer);
            }
            Ok(())
        })();
        AddOffsetsToTxnResponse::default()
            .with_error_code(code(result.map_err(|e| wire_fenced(e, version, 2))))
    }

    pub(super) fn handle_txn_offset_commit(
        &self,
        broker: i32,
        version: i16,
        req: TxnOffsetCommitRequest,
    ) -> TxnOffsetCommitResponse {
        let redpanda = self.redpanda.load(Relaxed);
        let name = req.group_id.0.to_string();
        let producer = (req.producer_id.0, req.producer_epoch);
        let mut state = self.state();
        let any_valid = req.topics.iter().any(|t| {
            t.partitions
                .iter()
                .any(|p| state.partition_view(&t.name, p.partition_index).is_some())
        });
        let checked = (|| {
            if !any_valid {
                return Err(E::UnknownTopicOrPartition);
            }
            if name.is_empty() {
                return Err(E::InvalidGroupId);
            }
            if state.group_broker(&name) != broker {
                return Err(E::NotCoordinator);
            }
            let generation = req.generation_id_or_member_epoch;
            if redpanda {
                let group = state.groups.get(&name);
                match group.filter(|group| group.known()) {
                    Some(group) => group.validate_txn_commit(
                        &req.member_id,
                        req.group_instance_id.as_deref(),
                        generation,
                        version,
                    )?,
                    None if generation >= 0 => return Err(E::UnknownMemberId),
                    None => {}
                }
                return group
                    .ok_or(E::InvalidProducerEpoch)?
                    .verify_redpanda_producer(producer);
            }
            let verification = if version >= 5 {
                state.add_group(&req.transactional_id, producer, &name)
            } else if matches!(self.era, Era::Kafka3_9 | Era::Kafka4_1) {
                state.verify_group(&req.transactional_id, producer, &name)
            } else {
                Ok(())
            };
            verification.map_err(|e| verification_error(e, version >= 4))?;
            match state.groups.get(&name).filter(|group| group.known()) {
                Some(group) => {
                    let result = group.validate_txn_commit(
                        &req.member_id,
                        req.group_instance_id.as_deref(),
                        generation,
                        version,
                    );
                    if matches!(result, Err(E::IllegalGeneration | E::StaleMemberEpoch))
                        && generation >= 0
                        && let Some(current) = group
                            .member_generation(&req.member_id, req.group_instance_id.as_deref())
                            .filter(|current| *current > generation)
                        && let Some(watcher) = &self.watcher
                        && req.topics.iter().all(|t| {
                            t.partitions
                                .iter()
                                .all(|p| state.partition_view(&t.name, p.partition_index).is_some())
                        })
                    {
                        watcher.stale_transaction_offsets(&req, current);
                    }
                    result
                }
                None if generation >= 0 => {
                    Err(if matches!(self.era, Era::Kafka2_1 | Era::Kafka2_8) {
                        E::UnknownMemberId
                    } else {
                        E::IllegalGeneration
                    })
                }
                None => Ok(()),
            }
        })();
        let State {
            topics,
            groups,
            catalog,
            ..
        } = &mut *state;
        let mut group = checked.map(|()| {
            let group = groups.entry(name.clone()).or_default();
            if self.uses_group_snapshots() {
                catalog.register(&name, group, false);
            }
            group
        });
        let topics = req
            .topics
            .into_iter()
            .map(|t| {
                let known = topics.get(t.name.0.as_str());
                let parts = t
                    .partitions
                    .into_iter()
                    .map(|p| {
                        let result = if !usize::try_from(p.partition_index)
                            .ok()
                            .is_some_and(|p| known.is_some_and(|t| p < t.partitions.len()))
                        {
                            Err(E::UnknownTopicOrPartition)
                        } else {
                            group.as_deref_mut().map_err(|e| *e).and_then(|group| {
                                self.check_offset_metadata(p.committed_metadata.as_deref(), true)?;
                                let of = (t.name.0.to_string(), p.partition_index);
                                let metadata = p
                                    .committed_metadata
                                    .map_or_else(String::new, |s| s.to_string());
                                group.txn_commit(
                                    producer,
                                    of,
                                    (p.committed_offset, metadata),
                                    p.committed_leader_epoch,
                                )?;
                                catalog.publish(&name);
                                Ok(())
                            })
                        };
                        TxnOffsetCommitResponsePartition::default()
                            .with_partition_index(p.partition_index)
                            .with_error_code(code(result))
                    })
                    .collect();
                TxnOffsetCommitResponseTopic::default()
                    .with_name(t.name)
                    .with_partitions(parts)
            })
            .collect();
        TxnOffsetCommitResponse::default().with_topics(topics)
    }

    /// `known` is what the producer has, if it wants to go on with a new epoch.
    pub fn init_producer(
        self: &Arc<Self>,
        id: &str,
        known: Option<(i64, i16)>,
        timeout: Duration,
    ) -> Result<(i64, i16), E> {
        let redpanda = self.redpanda.load(Relaxed);
        let v2 = self.transaction_v2.load(Relaxed) && !redpanda;
        let mut state = self.state();
        let next_id = state.next_producer_id;
        let Some(txn) = state.txns.get_mut(id) else {
            state.next_producer_id += 1;
            let txn = Txn {
                producer_id: next_id,
                epoch: 0,
                before: None,
                completed_v2: None,
                phase: Phase::Empty,
                partitions: BTreeMap::new(),
                groups: BTreeSet::new(),
                since: Instant::now(),
                timeout,
            };
            state.txns.insert(id.to_string(), txn);
            return Ok((next_id, 0));
        };
        let current = (txn.producer_id, txn.epoch);
        let recovered = known.is_some() && known == txn.before;
        let previous_id = known.is_some_and(|(pid, _)| pid != current.0);
        if previous_id && !recovered {
            return Err(E::ProducerFenced);
        }
        match txn.phase {
            Phase::Ending(_) => Err(E::ConcurrentTransactions),
            Phase::Ongoing => {
                txn.abort_and_fence(v2);
                drop(state);
                self.log(format_args!("txn {id}: aborted by a new producer"));
                tokio::spawn(self.clone().write_markers(id.to_string()));
                Err(E::ConcurrentTransactions)
            }
            Phase::Empty | Phase::Done(_) => {
                let rotate = txn.epoch >= LAST_CLIENT_EPOCH;
                if rotate {
                    if known.is_some_and(|identity| identity != current) {
                        // Kafka fails a mismatched expected epoch at exhaustion rather than allocating.
                        return Err(if redpanda {
                            E::ProducerFenced
                        } else {
                            E::UnknownServerError
                        });
                    }
                    (txn.producer_id, txn.epoch) = (next_id, 0);
                    txn.before = known;
                } else if recovered {
                    if previous_id {
                        // A replay of the rotation publishes metadata with the new producer ID.
                        txn.before = None;
                    } else if !v2 {
                        return Ok(current);
                    }
                } else {
                    if known.is_some_and(|identity| identity != current) {
                        return Err(E::ProducerFenced);
                    }
                    txn.before = known;
                    txn.epoch = txn.epoch.checked_add(1).ok_or(E::InvalidProducerEpoch)?;
                }
                // A V2 recovery starts a new empty transaction even without another bump.
                txn.completed_v2 = None;
                txn.phase = Phase::Empty;
                txn.partitions.clear();
                txn.groups.clear();
                txn.timeout = timeout;
                let next = (txn.producer_id, txn.epoch);
                if rotate {
                    state.next_producer_id += 1;
                }
                Ok(next)
            }
        }
    }

    pub fn end_txn(
        self: &Arc<Self>,
        id: &str,
        producer: (i64, i16),
        commit: bool,
    ) -> Result<(), E> {
        let redpanda = self.redpanda.load(Relaxed);
        let mut state = self.state();
        if redpanda {
            state.check_redpanda_identity(id, producer)?;
        }
        let txn = state.txn(id, producer.0, producer.1)?;
        match txn.phase {
            Phase::Ongoing => txn.phase = Phase::Ending(commit),
            Phase::Empty if redpanda => txn.phase = Phase::Ending(commit),
            Phase::Ending(same) if same == commit && redpanda => return Ok(()),
            Phase::Ending(same) if same == commit => return Err(E::ConcurrentTransactions),
            Phase::Done(same) if same == commit => return Ok(()),
            _ => return Err(E::InvalidTxnState),
        }
        self.archive_decision(&mut state, id, commit);
        drop(state);
        let what = if commit { "commit" } else { "abort" };
        self.log(format_args!("txn {id}: {what}"));
        tokio::spawn(self.clone().write_markers(id.to_string()));
        Ok(())
    }

    pub(super) fn end_txn_v2(
        self: &Arc<Self>,
        id: &str,
        producer: (i64, i16),
        commit: bool,
    ) -> Result<(i64, i16), E> {
        if id.is_empty() {
            return Err(E::InvalidRequest);
        }
        let mut state = self.state();
        let txn = state.txns.get(id).ok_or(E::InvalidProducerIdMapping)?;
        // Kafka prepares completion before replying with the next identity. Until the markers
        // are written it returns CONCURRENT_TRANSACTIONS even for that new identity.
        if matches!(txn.phase, Phase::Ending(_)) {
            return Err(E::ConcurrentTransactions);
        }
        // Kafka recognizes a retry from the coordinator state and epoch, not the API
        // that made the decision. It may have been a legacy end or an internal abort.
        let previous_epoch =
            txn.producer_id == producer.0 && producer.1.checked_add(1) == Some(txn.epoch);
        let rotated = txn
            .completed_v2
            .is_some_and(|done| done.prior == producer && done.next.0 != producer.0);
        if (previous_epoch || rotated)
            && let Phase::Done(decision) = txn.phase
        {
            if decision != commit {
                return Err(E::InvalidTxnState);
            }
            return Ok((txn.producer_id, txn.epoch));
        }
        txn.validate_identity(producer)?;
        if commit && txn.is_settled() {
            return Err(E::InvalidTxnState);
        }
        // Archive the writer's rows with their original epoch, before it changes for the markers.
        let marker_epoch = producer.1.checked_add(1).ok_or(E::InvalidProducerEpoch)?;
        self.archive_decision(&mut state, id, commit);
        let next = if marker_epoch == i16::MAX {
            let new_pid = state.next_producer_id;
            state.next_producer_id += 1;
            (new_pid, 0)
        } else {
            (producer.0, marker_epoch)
        };
        let txn = state.txns.get_mut(id).expect("the transaction was checked");
        if !matches!(txn.phase, Phase::Ongoing) {
            // An empty abort fences the old epoch but does not touch the previous transaction.
            txn.partitions.clear();
            txn.groups.clear();
        }
        txn.phase = Phase::Ending(commit);
        txn.before = Some(producer);
        txn.epoch = marker_epoch;
        txn.completed_v2 = Some(CompletedV2 {
            prior: producer,
            next,
        });
        drop(state);
        self.log(format_args!("txn {id}: v2 end, next {next:?}"));
        tokio::spawn(self.clone().write_markers(id.to_string()));
        Ok(next)
    }

    fn archive_decision(&self, state: &mut State, id: &str, commit: bool) {
        if commit && state.decided.is_some() && id.starts_with("app-") {
            match state.decided(&state.txns[id]) {
                Ok(rows) => {
                    if let Some(archive) = &mut state.decided {
                        archive.extend(rows);
                    }
                }
                Err(e) => self
                    .sim
                    .fail(format!("txn {id}: cannot archive checkpoint: {e:#}")),
            }
        }
    }

    /// Tells all partitions and groups how the transaction has ended, in any order.
    async fn write_markers(self: Arc<Self>, id: String) {
        enum To {
            Partition((String, i32, uuid::Uuid)),
            Group(String),
        }
        let (producer_id, epoch, writer, commit, mut targets) = {
            let state = self.state();
            let txn = &state.txns[&id];
            let Phase::Ending(commit) = txn.phase else {
                unreachable!("only this function ends it")
            };
            let partitions = txn
                .partitions
                .iter()
                .map(|((name, p), id)| To::Partition((name.clone(), *p, *id)));
            let targets: Vec<_> = partitions
                .chain(txn.groups.iter().cloned().map(To::Group))
                .collect();
            // V2 increments the epoch for the markers. The checkpoint was staged by the writer.
            let writer = txn
                .completed_v2
                .map_or((txn.producer_id, txn.epoch), |c| c.prior);
            (txn.producer_id, txn.epoch, writer, commit, targets)
        };
        self.sim.dice().shuffle(&mut targets);
        let overwrite_newer = self.redpanda.load(Relaxed);
        for to in targets {
            tokio::time::sleep(self.sim.delay(Duration::from_millis(2))).await;
            let now = self.sim.now_ms();
            let mut state = self.state();
            match to {
                To::Partition((t, p, topic_id)) => {
                    if state.topic_id(&t) == Some(topic_id)
                        && let Some(partition) = state.partition(&t, p)
                    {
                        partition.mark(producer_id, epoch, commit, now);
                    }
                }
                To::Group(g) => {
                    let group = state.group(&g);
                    if commit && let Some(watcher) = &self.watcher {
                        let pending = group.pending_offsets(producer_id, overwrite_newer);
                        let moved: Vec<_> = pending
                            .map(|(of, after)| super::Moved {
                                of,
                                before: group.offsets.get(of).map(|offset| &offset.value),
                                after,
                            })
                            .collect();
                        let wrong = watcher.commits(writer, &g, &moved);
                        wrong.into_iter().for_each(|w| self.sim.fail(w));
                    }
                    group.end_txn(producer_id, epoch, commit, overwrite_newer);
                    state.catalog.publish(&g);
                }
            }
            drop(state);
            self.touch();
        }
        tokio::time::sleep(self.sim.delay(Duration::from_millis(1))).await;
        let mut state = self.state();
        let txn = state.txns.get_mut(&id).expect("never removed");
        if let Some(done) = txn.completed_v2 {
            (txn.producer_id, txn.epoch) = done.next;
        }
        txn.partitions.clear();
        txn.groups.clear();
        txn.phase = Phase::Done(commit);
        drop(state);
        self.log(format_args!("txn {id}: done"));
    }

    /// Aborts transactions that take too long.
    pub fn expire_txns(self: &Arc<Self>) {
        let v2 = self.transaction_v2.load(Relaxed) && !self.redpanda.load(Relaxed);
        let mut expired = Vec::new();
        for (id, txn) in &mut self.state().txns {
            if txn.phase == Phase::Ongoing && txn.since.elapsed() > txn.timeout {
                txn.abort_and_fence(v2);
                expired.push(id.clone());
            }
        }
        for id in expired {
            self.log(format_args!("txn {id}: timeout"));
            tokio::spawn(self.clone().write_markers(id));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::text;
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn redpanda_marker_replays_pending_offsets_after_commit_and_delete() {
        use kafka_protocol::messages::OffsetDeleteRequest;
        use kafka_protocol::messages::offset_delete_request::{
            OffsetDeleteRequestPartition, OffsetDeleteRequestTopic,
        };

        for redpanda in [false, true] {
            let cluster = Cluster::start(crate::Sim::new(1));
            cluster.set_redpanda_mode(redpanda);
            cluster.create_topic("known", 2);
            let producer = cluster
                .init_producer("tx", None, Duration::from_secs(60))
                .unwrap();
            {
                let mut state = cluster.state();
                state.add_group("tx", producer, "group").unwrap();
                let group = state.group("group");
                for partition in 0..2 {
                    group
                        .txn_commit(
                            producer,
                            ("known".into(), partition),
                            (4, String::new()),
                            -1,
                        )
                        .unwrap();
                    group.commit_offset(("known".into(), partition), (10, String::new()), -1);
                }
            }
            let broker = cluster.state().group_broker("group");
            let deleted = cluster.offset_delete(
                broker,
                OffsetDeleteRequest::default()
                    .with_group_id(text("group").into())
                    .with_topics(vec![
                        OffsetDeleteRequestTopic::default()
                            .with_name(text("known").into())
                            .with_partitions(vec![
                                OffsetDeleteRequestPartition::default().with_partition_index(1),
                            ]),
                    ]),
            );
            assert_eq!(deleted.topics[0].partitions[0].error_code, 0);
            cluster.end_txn("tx", producer, true).unwrap();
            tokio::time::timeout(Duration::from_secs(1), async {
                while !cluster.is_settled() {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .unwrap();
            let state = cluster.state();
            let offsets = &state.groups["group"].offsets;
            let first = offsets
                .get(&("known".into(), 0))
                .map(|offset| offset.value.0);
            let second = offsets
                .get(&("known".into(), 1))
                .map(|offset| offset.value.0);
            assert_eq!(
                (first, second),
                if redpanda {
                    (Some(4), Some(4))
                } else {
                    (Some(10), None)
                }
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn redpanda_explicit_operations_distinguish_stale_and_future_epochs() {
        let cluster = Cluster::start(crate::Sim::new(1));
        cluster.set_redpanda_mode(true);
        let broker = cluster.state().txn_broker("tx");
        let reply = cluster.handle_init_producer_id(broker, 3, init_request((-1, -1), 60_000));
        let producer = (reply.producer_id.0, reply.producer_epoch);
        let malformed = init_request((producer.0, -1), 0);
        let named = cluster.handle_init_producer_id(broker, 3, malformed.clone());
        assert_eq!(
            (named.error_code, named.producer_epoch),
            (E::InvalidRequest.code(), 0)
        );
        let anonymous =
            cluster.handle_init_producer_id(broker, 3, malformed.with_transactional_id(None));
        assert_eq!(anonymous.error_code, 0);

        for (epoch, expected) in [
            (producer.1 - 1, E::InvalidProducerEpoch),
            (producer.1 + 1, E::InvalidProducerIdMapping),
        ] {
            let offsets = AddOffsetsToTxnRequest::default()
                .with_transactional_id(text("tx").into())
                .with_group_id(text("group").into())
                .with_producer_id(producer.0.into())
                .with_producer_epoch(epoch);
            let answer = cluster.handle_add_offsets(broker, 0, offsets);
            assert_eq!(answer.error_code, expected.code());
            assert_eq!(
                cluster.end_txn("tx", (producer.0, epoch), true),
                Err(expected)
            );
        }
        assert_eq!(cluster.end_txn("tx", producer, true), Ok(()));
        assert_eq!(cluster.end_txn("tx", producer, true), Ok(()));
        assert_eq!(
            cluster.end_txn("tx", producer, false),
            Err(E::InvalidTxnState)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn redpanda_stages_offsets_only_for_open_group_and_producer() {
        use kafka_protocol::messages::txn_offset_commit_request::{
            TxnOffsetCommitRequestPartition, TxnOffsetCommitRequestTopic,
        };

        let cluster = Cluster::start(crate::Sim::new(2));
        cluster.set_redpanda_mode(true);
        cluster.create_topic("known", 1);
        let (pid, epoch) = cluster
            .init_producer("tx", None, Duration::from_secs(60))
            .unwrap();
        let ask = |id, group, pid: i64, generation| {
            let request = TxnOffsetCommitRequest::default()
                .with_transactional_id(text(id).into())
                .with_group_id(text(group).into())
                .with_producer_id(pid.into())
                .with_producer_epoch(epoch)
                .with_generation_id_or_member_epoch(generation)
                .with_topics(vec![
                    TxnOffsetCommitRequestTopic::default()
                        .with_name(text("known").into())
                        .with_partitions(vec![
                            TxnOffsetCommitRequestPartition::default()
                                .with_partition_index(0)
                                .with_committed_offset(13),
                        ]),
                ]);
            let broker = cluster.state().group_broker(group);
            cluster.handle_txn_offset_commit(broker, 3, request).topics[0].partitions[0].error_code
        };
        assert_eq!(ask("tx", "group", pid, -1), E::InvalidProducerEpoch.code());
        assert_eq!(ask("tx", "group", pid + 1, 0), E::UnknownMemberId.code());
        let coordinator = cluster.state().txn_broker("tx");
        let enlist = AddOffsetsToTxnRequest::default()
            .with_transactional_id(text("tx").into())
            .with_group_id(text("group").into())
            .with_producer_id(pid.into())
            .with_producer_epoch(epoch);
        assert_eq!(
            cluster
                .handle_add_offsets(coordinator, 1, enlist)
                .error_code,
            0
        );
        assert_eq!(ask("unrelated", "group", pid, -1), 0);
        assert_eq!(
            ask("tx", "elsewhere", pid, -1),
            E::InvalidProducerEpoch.code()
        );
        assert_eq!(cluster.end_txn("tx", (pid, epoch), true), Ok(()));
        assert_eq!(ask("tx", "group", pid, -1), 0);
        tokio::time::timeout(Duration::from_secs(1), async {
            while !cluster.is_settled() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(ask("tx", "group", pid, -1), E::InvalidProducerEpoch.code());
    }

    #[tokio::test(start_paused = true)]
    async fn legacy_transaction_verification_differs_by_era() {
        use kafka_protocol::messages::txn_offset_commit_request::{
            TxnOffsetCommitRequestPartition, TxnOffsetCommitRequestTopic,
        };
        for (era, error) in [
            (Era::Kafka2_8, 0),
            (Era::Kafka3_9, E::InvalidProducerIdMapping.code()),
        ] {
            let cluster = Cluster::start_in(crate::Sim::new(1), era);
            cluster.create_topic("known", 1);
            let broker = cluster.state().group_broker("group");
            let req = TxnOffsetCommitRequest::default()
                .with_group_id(text("group").into())
                .with_transactional_id(text("never-initialized").into())
                .with_producer_id(987.into())
                .with_topics(vec![
                    TxnOffsetCommitRequestTopic::default()
                        .with_name(text("known").into())
                        .with_partitions(vec![TxnOffsetCommitRequestPartition::default()]),
                ]);
            let reply = cluster.handle_txn_offset_commit(broker, 3, req);
            assert_eq!(reply.topics[0].partitions[0].error_code, error);
        }
    }

    fn init_request(known: (i64, i16), timeout: i32) -> InitProducerIdRequest {
        InitProducerIdRequest::default()
            .with_transactional_id(Some(text("tx").into()))
            .with_producer_id(known.0.into())
            .with_producer_epoch(known.1)
            .with_transaction_timeout_ms(timeout)
    }

    #[tokio::test(start_paused = true)]
    async fn init_validation_precedes_fencing_and_allocation() {
        let cluster = Cluster::start(crate::Sim::new(1));
        let broker = cluster.state().txn_broker("tx");
        let init = cluster.handle_init_producer_id(broker, 5, init_request((-1, -1), 900_000));
        assert_eq!(init.error_code, 0);
        let pid = init.producer_id.0;
        for (request, expected) in [
            (init_request((pid, -1), 0), E::InvalidRequest),
            (init_request((-1, 0), 60_000), E::InvalidRequest),
            (init_request((pid, 1), 0), E::InvalidTransactionTimeout),
            (init_request((pid, 0), -1), E::InvalidTransactionTimeout),
            (
                init_request((pid, 0), 900_001),
                E::InvalidTransactionTimeout,
            ),
            (
                init_request((pid, -1), 60_000).with_transactional_id(None),
                E::InvalidRequest,
            ),
        ] {
            let answer = cluster.handle_init_producer_id(broker, 5, request);
            assert_eq!(answer.error_code, expected.code());
            assert_eq!((answer.producer_id.0, answer.producer_epoch), (-1, -1));
        }
        assert_eq!(cluster.state().next_producer_id, pid + 1);
        assert_eq!(cluster.state().txns["tx"].epoch, 0);
        for (version, expected) in [(3, E::InvalidProducerEpoch), (4, E::ProducerFenced)] {
            assert_eq!(
                cluster
                    .handle_init_producer_id(broker, version, init_request((pid, 1), 60_000))
                    .error_code,
                expected.code()
            );
        }
        let idempotent = cluster.handle_init_producer_id(
            broker,
            5,
            init_request((-1, -1), 0).with_transactional_id(None),
        );
        assert_eq!(idempotent.error_code, 0);
        assert_eq!(
            (idempotent.producer_id.0, idempotent.producer_epoch),
            (pid + 1, 0)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn init_rotates_before_the_reserved_epoch() {
        for expected in [false, true] {
            let cluster = Cluster::start(crate::Sim::new(1));
            let broker = cluster.state().txn_broker("tx");
            let init = |id| cluster.handle_init_producer_id(broker, 5, init_request(id, 60_000));
            let first = init((-1, -1));
            let prior = (first.producer_id.0, LAST_CLIENT_EPOCH);
            cluster.state().txns.get_mut("tx").unwrap().epoch = prior.1;
            let wrong = init((prior.0, prior.1 - 1));
            assert_eq!(wrong.error_code, E::UnknownServerError.code());
            assert_eq!(cluster.state().next_producer_id, prior.0 + 1);
            let result = init(if expected { prior } else { (-1, -1) });
            assert_eq!(
                (
                    result.error_code,
                    result.producer_id.0,
                    result.producer_epoch
                ),
                (0, prior.0 + 1, 0)
            );
            let repeat = init(prior);
            if expected {
                assert_eq!(
                    (
                        repeat.error_code,
                        repeat.producer_id.0,
                        repeat.producer_epoch
                    ),
                    (0, prior.0 + 1, 0)
                );
            } else {
                assert_eq!(repeat.error_code, E::ProducerFenced.code());
            }
            assert_eq!(init(prior).error_code, E::ProducerFenced.code());
            assert_eq!(cluster.state().next_producer_id, prior.0 + 2);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn init_after_fencing_the_last_epoch() {
        for explicit in [false, true] {
            let cluster = Cluster::start(crate::Sim::new(1));
            cluster.set_transaction_v2(true);
            let broker = cluster.state().txn_broker("tx");
            let init = |id| cluster.handle_init_producer_id(broker, 5, init_request(id, 60_000));
            let first = init((-1, -1));
            let prior = (first.producer_id.0, LAST_CLIENT_EPOCH);
            cluster.state().txns.get_mut("tx").unwrap().epoch = prior.1;
            if explicit {
                assert_eq!(cluster.end_txn_v2("tx", prior, false), Ok((prior.0 + 1, 0)));
            } else {
                cluster.state().begin("tx", prior.0, prior.1).unwrap();
                assert_eq!(init(prior).error_code, E::ConcurrentTransactions.code());
            }
            let settled = tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let result = init(prior);
                    if result.error_code != E::ConcurrentTransactions.code() {
                        return result;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap();
            if explicit {
                assert_eq!(
                    (
                        settled.error_code,
                        settled.producer_id.0,
                        settled.producer_epoch
                    ),
                    (0, prior.0 + 1, 0)
                );
                assert_eq!(init(prior).error_code, E::ProducerFenced.code());
            } else {
                assert_eq!(settled.error_code, E::UnknownServerError.code());
                assert_eq!(cluster.state().txns["tx"].epoch, i16::MAX);
                let recycled = init((-1, -1));
                assert_eq!(
                    (
                        recycled.error_code,
                        recycled.producer_id.0,
                        recycled.producer_epoch
                    ),
                    (0, prior.0 + 1, 0)
                );
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_invalid_partition_prevents_any_enlistment() {
        use kafka_protocol::messages::add_partitions_to_txn_request::AddPartitionsToTxnTopic;

        let cluster = Cluster::start(crate::Sim::new(2));
        cluster.create_topic("known", 1);
        let broker = cluster.state().txn_broker("tx");
        let pid = cluster
            .init_producer("tx", None, Duration::from_secs(60))
            .unwrap()
            .0;
        let request = |pid, epoch, partitions| {
            AddPartitionsToTxnRequest::default()
                .with_v3_and_below_transactional_id(text("tx").into())
                .with_v3_and_below_producer_id(kafka_protocol::messages::ProducerId(pid))
                .with_v3_and_below_producer_epoch(epoch)
                .with_v3_and_below_topics(vec![
                    AddPartitionsToTxnTopic::default()
                        .with_name(text("known").into())
                        .with_partitions(partitions),
                ])
        };
        for pid in [pid, pid + 1] {
            let answer = cluster.handle_add_partitions(broker, 3, request(pid, 0, vec![7, 0]));
            let parts = &answer.results_by_topic_v3_and_below[0].results_by_partition;
            assert_eq!(
                parts[0].partition_error_code,
                E::UnknownTopicOrPartition.code()
            );
            assert_eq!(
                parts[1].partition_error_code,
                E::OperationNotAttempted.code()
            );
            assert_eq!(cluster.state().txns["tx"].phase, Phase::Empty);
        }
        for (version, expected) in [(1, E::InvalidProducerEpoch), (2, E::ProducerFenced)] {
            let answer = cluster.handle_add_partitions(broker, version, request(pid, 1, vec![0]));
            let result = &answer.results_by_topic_v3_and_below[0].results_by_partition[0];
            assert_eq!(result.partition_error_code, expected.code());
        }
        cluster.handle_add_partitions(broker, 3, request(pid, 0, vec![]));
        assert_eq!(cluster.state().txns["tx"].phase, Phase::Ongoing);
        assert!(cluster.state().txns["tx"].partitions.is_empty());
        let answer = cluster.handle_add_partitions(broker, 3, request(pid, 0, vec![0]));
        assert_eq!(
            answer.results_by_topic_v3_and_below[0].results_by_partition[0].partition_error_code,
            0
        );
        assert_eq!(cluster.state().txns["tx"].phase, Phase::Ongoing);
    }

    #[tokio::test(start_paused = true)]
    async fn txn_offset_commit_verifies_before_staging_or_checking_membership() {
        use kafka_protocol::messages::txn_offset_commit_request::{
            TxnOffsetCommitRequestPartition, TxnOffsetCommitRequestTopic,
        };

        let cluster = Cluster::start(crate::Sim::new(3));
        cluster.create_topic("known", 1);
        let broker = cluster.state().group_broker("group");
        let request = |pid, epoch, generation, partition| {
            TxnOffsetCommitRequest::default()
                .with_transactional_id(text("tx").into())
                .with_group_id(text("group").into())
                .with_producer_id(kafka_protocol::messages::ProducerId(pid))
                .with_producer_epoch(epoch)
                .with_generation_id_or_member_epoch(generation)
                .with_topics(vec![
                    TxnOffsetCommitRequestTopic::default()
                        .with_name(text("known").into())
                        .with_partitions(vec![
                            TxnOffsetCommitRequestPartition::default()
                                .with_partition_index(partition)
                                .with_committed_offset(13),
                        ]),
                ])
        };
        let ask = |version, request| {
            cluster
                .handle_txn_offset_commit(broker, version, request)
                .topics[0]
                .partitions[0]
                .error_code
        };

        assert_eq!(
            ask(3, request(99, 0, 0, 0)),
            E::InvalidProducerIdMapping.code()
        );
        assert_eq!(
            ask(4, request(99, -1, 0, 7)),
            E::UnknownTopicOrPartition.code()
        );
        let (pid, epoch) = cluster
            .init_producer("tx", None, Duration::from_secs(60))
            .unwrap();
        assert_eq!(
            ask(4, request(pid, epoch + 1, 0, 0)),
            E::InvalidProducerEpoch.code()
        );
        assert_eq!(ask(3, request(pid, epoch, 0, 0)), E::InvalidTxnState.code());
        assert_eq!(
            ask(4, request(pid, epoch, 0, 0)),
            E::TransactionAbortable.code()
        );
        assert_eq!(
            ask(5, request(pid, epoch, -1, 7)),
            E::UnknownTopicOrPartition.code()
        );
        assert_eq!(cluster.state().txns["tx"].phase, Phase::Empty);
        assert_eq!(
            ask(5, request(pid, epoch, 0, 0)),
            E::IllegalGeneration.code()
        );
        let of = ("known".into(), 0);
        {
            let state = cluster.state();
            assert!(state.txns["tx"].groups.contains("group"));
            assert!(
                !state
                    .groups
                    .get("group")
                    .is_some_and(|group| group.is_pending(&of))
            );
        }
        assert_eq!(ask(4, request(pid, epoch, -1, 0)), 0);
        assert!(cluster.state().groups["group"].is_pending(&of));
    }

    #[tokio::test(start_paused = true)]
    async fn transaction_v2_end_requires_the_mapped_producer() {
        let cluster = Cluster::start(crate::Sim::new(4));
        let (pid, epoch) = cluster
            .init_producer("tx", None, Duration::from_secs(60))
            .unwrap();
        assert_eq!(
            cluster.end_txn_v2("tx", (pid + 1, epoch), false),
            Err(E::InvalidProducerIdMapping)
        );
        assert_eq!(
            cluster.end_txn_v2("tx", (pid, epoch - 1), false),
            Err(E::ProducerFenced)
        );
        assert_eq!(
            cluster.end_txn("tx", (pid, epoch), false),
            Err(E::InvalidTxnState)
        );
        let next = cluster.end_txn_v2("tx", (pid, epoch), false).unwrap();
        // Pending completion takes precedence over the identity and the proposed decision.
        for by in [next, (pid, epoch), (pid + 1, epoch)] {
            for commit in [false, true] {
                assert_eq!(
                    cluster.end_txn_v2("tx", by, commit),
                    Err(E::ConcurrentTransactions)
                );
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn produce_rechecks_pending_markers() {
        use kafka_client::compression::KafkaCompression;
        use kafka_client::records::{BatchBuilder, Stamp};
        use kafka_protocol::messages::ProduceRequest;
        use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};

        let sim = crate::Sim::new(1);
        sim.calm();
        let cluster = Cluster::start_in(sim, Era::Kafka4_1);
        cluster.set_transaction_v2(true);
        cluster.create_topic("t", 1);
        let (pid, epoch) = cluster
            .init_producer("tx", None, Duration::from_secs(60))
            .unwrap();
        let request = |producer_epoch| {
            let mut batch = BatchBuilder::default();
            batch.push(0, None, Some(b"value"));
            let bytes = batch
                .finish(
                    KafkaCompression::None,
                    Stamp {
                        producer_id: pid,
                        producer_epoch,
                        base_sequence: 0,
                        transactional: true,
                    },
                )
                .unwrap();
            ProduceRequest::default()
                .with_transactional_id(Some(text("tx").into()))
                .with_acks(-1)
                .with_topic_data(vec![
                    TopicProduceData::default()
                        .with_name(text("t").into())
                        .with_partition_data(vec![
                            PartitionProduceData::default().with_records(Some(bytes)),
                        ]),
                ])
        };
        let send = async |epoch| {
            let reply = cluster.produce(0, 12, request(epoch)).await;
            reply.responses[0].partition_responses[0].error_code
        };
        // Hold the coordinator in completion without scheduling any markers.
        cluster.state().txns.get_mut("tx").unwrap().phase = Phase::Ending(true);
        let start = Instant::now();
        assert_eq!(send(epoch + 1).await, E::InvalidProducerEpoch.code());
        assert_eq!(start.elapsed(), Duration::ZERO);
        assert_eq!(send(epoch).await, E::ConcurrentTransactions.code());
        assert_eq!(start.elapsed(), Duration::from_millis(100));
        assert_eq!(cluster.state().partition_view("t", 0).unwrap().end, 0);

        cluster.state().txns.get_mut("tx").unwrap().phase = Phase::Empty;
        assert_eq!(send(epoch).await, 0);
        let (_, next) = cluster.end_txn_v2("tx", (pid, epoch), true).unwrap();
        let start = Instant::now();
        assert_eq!(send(next).await, 0);
        assert_eq!(start.elapsed(), Duration::from_millis(20));
        // One batch, its marker, and the next batch exactly once.
        assert_eq!(cluster.state().partition_view("t", 0).unwrap().end, 3);
    }

    #[tokio::test(start_paused = true)]
    async fn v2_rollover_marks_the_old_producer() {
        let cluster = Cluster::start(crate::Sim::new(1));
        cluster.create_topic("rollover", 1);
        let (pid, _) = cluster
            .init_producer("tx", None, Duration::from_secs(60))
            .unwrap();
        let before = (pid, i16::MAX - 1);
        {
            let mut state = cluster.state();
            state.txns.get_mut("tx").unwrap().epoch = before.1;
            state
                .add_partition_v2("tx", before, &("rollover".into(), 0))
                .unwrap();
        }
        let after = cluster.end_txn_v2("tx", before, true).unwrap();
        assert_ne!(after.0, before.0);
        assert_eq!(after.1, 0);
        assert_eq!(
            cluster.end_txn_v2("tx", after, false),
            Err(E::ConcurrentTransactions)
        );
        tokio::time::timeout(Duration::from_secs(1), async {
            while !cluster.is_settled() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(cluster.end_txn_v2("tx", before, true), Ok(after));
        let state = cluster.state();
        let partition = state.partition_view("rollover", 0).unwrap();
        let marker = super::super::log::Header::read(&partition.batches[0].data).unwrap();
        assert_eq!((marker.producer_id, marker.epoch), (pid, i16::MAX));
        assert_eq!(
            (state.txns["tx"].producer_id, state.txns["tx"].epoch),
            after
        );
    }
}
