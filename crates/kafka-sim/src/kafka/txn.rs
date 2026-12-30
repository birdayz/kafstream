//! The transaction coordinator.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use kafka_protocol::error::ResponseError as E;
use tokio::time::Instant;

use super::{Cluster, State};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    Empty,
    Ongoing,
    /// It is decided whether it is committed, and the markers are on their way.
    Ending(bool),
    Done(bool),
}

pub struct Txn {
    pub producer_id: i64,
    pub epoch: i16,
    /// The one before, if its producer has asked for a new one itself.
    pub before: Option<i16>,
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
}

impl State {
    /// The transaction of a producer that is still the newest one.
    fn txn(&mut self, id: &str, producer_id: i64, epoch: i16) -> Result<&mut Txn, E> {
        let txn = self.txns.get_mut(id).ok_or(E::InvalidProducerIdMapping)?;
        if txn.producer_id != producer_id {
            return Err(E::InvalidProducerIdMapping);
        }
        if txn.epoch != epoch {
            return Err(E::ProducerFenced);
        }
        Ok(txn)
    }

    fn begin(&mut self, id: &str, producer_id: i64, epoch: i16) -> Result<&mut Txn, E> {
        let txn = self.txn(id, producer_id, epoch)?;
        match txn.phase {
            Phase::Ending(_) => return Err(E::ConcurrentTransactions),
            Phase::Ongoing => {}
            Phase::Empty | Phase::Done(_) => {
                txn.phase = Phase::Ongoing;
                txn.since = Instant::now();
                txn.partitions.clear();
                txn.groups.clear();
            }
        }
        Ok(txn)
    }

    pub fn add_partition(
        &mut self,
        id: &str,
        producer: (i64, i16),
        partition: (String, i32),
    ) -> Result<(), E> {
        if self.partition(&partition.0, partition.1).is_none() {
            return Err(E::UnknownTopicOrPartition);
        }
        let topic_id = self
            .topic_id(&partition.0)
            .ok_or(E::UnknownTopicOrPartition)?;
        let txn = self.begin(id, producer.0, producer.1)?;
        txn.partitions.insert(partition, topic_id);
        Ok(())
    }

    pub fn add_group(&mut self, id: &str, producer: (i64, i16), group: &str) -> Result<(), E> {
        let txn = self.begin(id, producer.0, producer.1)?;
        txn.groups.insert(group.to_string());
        Ok(())
    }

    /// Whether a batch belongs to a transaction that is open.
    pub fn verify(
        &self,
        id: &str,
        producer: (i64, i16),
        partition: &(String, i32),
    ) -> Result<(), E> {
        let txn = self.txns.get(id).ok_or(E::InvalidTxnState)?;
        if (txn.producer_id, txn.epoch) != producer {
            return Err(E::InvalidProducerEpoch);
        }
        let topic_id = self
            .topic_id(&partition.0)
            .ok_or(E::UnknownTopicOrPartition)?;
        match txn.phase == Phase::Ongoing && txn.partitions.get(partition) == Some(&topic_id) {
            true => Ok(()),
            false => Err(E::InvalidTxnState),
        }
    }
}

impl Cluster {
    /// `known` is what the producer has, if it wants to go on with a new epoch.
    pub fn init_producer(
        self: &Arc<Self>,
        id: &str,
        known: Option<(i64, i16)>,
        timeout: Duration,
    ) -> Result<(i64, i16), E> {
        let mut state = self.state();
        let next_id = state.next_producer_id;
        let Some(txn) = state.txns.get_mut(id) else {
            state.next_producer_id += 1;
            let txn = Txn {
                producer_id: next_id,
                epoch: 0,
                before: None,
                phase: Phase::Empty,
                partitions: BTreeMap::new(),
                groups: BTreeSet::new(),
                since: Instant::now(),
                timeout,
            };
            state.txns.insert(id.to_string(), txn);
            return Ok((next_id, 0));
        };
        if known.is_some_and(|(id, _)| id != txn.producer_id) {
            return Err(E::ProducerFenced);
        }
        match txn.phase {
            Phase::Ending(_) => Err(E::ConcurrentTransactions),
            Phase::Ongoing => {
                txn.epoch += 1;
                txn.before = None;
                txn.phase = Phase::Ending(false);
                drop(state);
                self.log(format_args!("txn {id}: aborted by a new producer"));
                tokio::spawn(self.clone().write_markers(id.to_string()));
                Err(E::ConcurrentTransactions)
            }
            Phase::Empty | Phase::Done(_) => {
                let known = known.map(|(_, epoch)| epoch);
                if known.is_some() && known == txn.before {
                    // It has not got the answer.
                    return Ok((txn.producer_id, txn.epoch));
                }
                if known.is_some_and(|epoch| epoch != txn.epoch) {
                    return Err(E::ProducerFenced);
                }
                txn.before = known;
                txn.epoch += 1;
                txn.phase = Phase::Empty;
                txn.timeout = timeout;
                Ok((txn.producer_id, txn.epoch))
            }
        }
    }

    pub fn end_txn(
        self: &Arc<Self>,
        id: &str,
        producer: (i64, i16),
        commit: bool,
    ) -> Result<(), E> {
        let mut state = self.state();
        let txn = state.txn(id, producer.0, producer.1)?;
        match txn.phase {
            Phase::Ongoing => txn.phase = Phase::Ending(commit),
            Phase::Ending(same) if same == commit => return Err(E::ConcurrentTransactions),
            Phase::Done(same) if same == commit => return Ok(()),
            _ => return Err(E::InvalidTxnState),
        }
        if commit && state.decided.is_some() && id.starts_with("app-") {
            match state.decided(&state.txns[id]) {
                Ok(rows) => state
                    .decided
                    .as_mut()
                    .expect("keeping decisions")
                    .extend(rows),
                Err(e) => self
                    .sim
                    .fail(format!("txn {id}: cannot archive checkpoint: {e:#}")),
            }
        }
        drop(state);
        let what = if commit { "commit" } else { "abort" };
        self.log(format_args!("txn {id}: {what}"));
        tokio::spawn(self.clone().write_markers(id.to_string()));
        Ok(())
    }

    /// Tells all partitions and groups how the transaction has ended, in any order.
    async fn write_markers(self: Arc<Self>, id: String) {
        enum To {
            Partition((String, i32, uuid::Uuid)),
            Group(String),
        }
        let (producer_id, epoch, commit, mut targets) = {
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
            (txn.producer_id, txn.epoch, commit, targets)
        };
        self.sim.dice().shuffle(&mut targets);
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
                        let pending = group.pending_offsets(producer_id);
                        let moved: Vec<_> = pending
                            .map(|(of, after)| super::Moved {
                                of,
                                before: group.offsets.get(of),
                                after,
                            })
                            .collect();
                        let wrong = watcher.commits((producer_id, epoch), &g, &moved);
                        wrong.into_iter().for_each(|w| self.sim.fail(w));
                    }
                    group.end_txn(producer_id, epoch, commit);
                }
            }
            drop(state);
            self.touch();
        }
        tokio::time::sleep(self.sim.delay(Duration::from_millis(1))).await;
        let mut state = self.state();
        let txn = state.txns.get_mut(&id).expect("never removed");
        txn.phase = Phase::Done(commit);
        drop(state);
        self.log(format_args!("txn {id}: done"));
    }

    /// Aborts transactions that take too long.
    pub fn expire_txns(self: &Arc<Self>) {
        let mut expired = Vec::new();
        for (id, txn) in &mut self.state().txns {
            if txn.phase == Phase::Ongoing && txn.since.elapsed() > txn.timeout {
                txn.epoch += 1;
                txn.before = None;
                txn.phase = Phase::Ending(false);
                expired.push(id.clone());
            }
        }
        for id in expired {
            self.log(format_args!("txn {id}: timeout"));
            tokio::spawn(self.clone().write_markers(id));
        }
    }
}
