//! Idempotent and transactional producer.
//!
//! If a batch is not acknowledged, the same bytes are sent again, after all other requests with batches of that
//! partition have ended. Its sequence number tells the broker whether it has it already (K-8 in `docs/spec`, proven in
//! `Resend.lean`). Any other error is final: the producer has to be created again, which aborts the transaction, and the
//! caller continues from its last committed offsets.

use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::time::Duration;

use bytes::Bytes;
use futures::future::{BoxFuture, FutureExt};
use futures::stream::{FuturesUnordered, StreamExt};
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::add_partitions_to_txn_request::AddPartitionsToTxnTopic;
use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
use kafka_protocol::messages::txn_offset_commit_request::{
    TxnOffsetCommitRequestPartition, TxnOffsetCommitRequestTopic,
};
use kafka_protocol::messages::{
    AddOffsetsToTxnRequest, AddPartitionsToTxnRequest, EndTxnRequest, GroupId,
    InitProducerIdRequest, ProduceRequest, ProduceResponse, ProducerId, TransactionalId,
    TxnOffsetCommitRequest,
};

use crate::client::{Client, Coordinator, Lane, answer, request, retry, str_bytes, topic_name};
use crate::compression::KafkaCompression;
use crate::error::check;
use crate::records::{BatchBuilder, Stamp};
use crate::{Error, Result};

/// Requests that may be waiting for an answer before `send` waits.
const MAX_INFLIGHT: usize = 8;
/// Batches of a partition that may be without an answer. A broker recognizes the last 5 of a producer when they come
/// again. With more, it could refuse one that it has.
const MAX_UNANSWERED: usize = 5;
const PRODUCE_TIMEOUT: Duration = Duration::from_secs(30);
/// After that, somebody else should try, and the transaction may be over anyway.
const GIVE_UP: Duration = Duration::from_secs(30);

pub type Topic = Arc<str>;
type Key = (Topic, i32);

pub struct OffsetCommit<'a> {
    pub topic: &'a str,
    pub partition: i32,
    /// Next offset to read.
    pub offset: i64,
    pub metadata: &'a str,
}

/// Bugs that the simulation has to find (V-20).
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProducerBug {
    /// A batch without an answer counts as written.
    LostIsWritten,
    /// More batches are on their way than a broker recognizes.
    TooMany,
    /// Copies of old requests can have an effect on the next transaction.
    SameEpoch,
}

struct Batch {
    sequence: i32,
    data: Bytes,
    acknowledged: bool,
}

/// The batches of a partition from the first one that is not acknowledged.
#[derive(Default)]
struct Part {
    next_sequence: i32,
    batches: VecDeque<Batch>,
    /// How many of them were sent.
    sent: usize,
    /// How many requests with them have no answer yet.
    waiting: usize,
    /// One of them has to be sent again. Until then, nothing new is sent.
    failed: bool,
    resending: bool,
}

impl Part {
    fn acknowledge(&mut self, sequence: i32) {
        for b in &mut self.batches {
            b.acknowledged |= b.sequence == sequence;
        }
        while self.batches.front().is_some_and(|b| b.acknowledged) {
            self.batches.pop_front();
            self.sent -= 1;
        }
    }
}

enum Answer {
    /// For each batch of a request.
    First(Vec<(Key, i32, Result<()>)>),
    /// All of these are written now, or it is hopeless.
    Again(Key, Vec<i32>, Result<()>),
}

/// Sends batches that somebody else has made. It knows how many each partition may have without an answer, what has to be
/// sent again, and which transaction is open.
pub struct BatchProducer {
    client: Client,
    lane: Lane,
    txn_id: Option<String>,
    producer_id: i64,
    epoch: i16,
    codec: KafkaCompression,
    timeout: Duration,
    /// Whether a copy of a request of this transaction may still reach a coordinator.
    lost: AtomicBool,
    parts: BTreeMap<Key, Part>,
    /// Partitions with batches that were not sent yet.
    unsent: BTreeSet<Key>,
    /// Partitions the coordinator knows to be part of the open transaction.
    in_txn: HashSet<Key>,
    txn_open: bool,
    inflight: FuturesUnordered<BoxFuture<'static, Answer>>,
    /// A batch is lost for good, so this must not commit any more. With the error of the broker, if there was one.
    broken: Option<Option<ResponseError>>,
    bug: Option<ProducerBug>,
}

/// Its old name.
pub use BatchProducer as Producer;

impl BatchProducer {
    #[doc(hidden)]
    pub fn with_bug(mut self, bug: Option<ProducerBug>) -> Self {
        self.bug = bug;
        self
    }

    /// Associates simulation observations with the coordinator's decision, even on a lost reply.
    #[doc(hidden)]
    pub fn identity(&self) -> (i64, i16) {
        (self.producer_id, self.epoch)
    }

    pub async fn idempotent(client: Client, codec: KafkaCompression) -> Result<Self> {
        let req = InitProducerIdRequest::default()
            // The default is an empty ID, not none.
            .with_transactional_id(None)
            .with_transaction_timeout_ms(60_000)
            .with_producer_id(ProducerId(-1))
            .with_producer_epoch(-1);
        let resp = retry(|| async {
            let resp = request(&*client.any_conn().await?, &req, 4).await?;
            check("InitProducerId", resp.error_code)?;
            Ok(resp)
        })
        .await?;
        Ok(Self::new(
            client,
            None,
            resp.producer_id.0,
            resp.producer_epoch,
            codec,
        ))
    }

    /// Takes over a transactional ID. This aborts a transaction that is still open under this ID and
    /// fences the producer that opened it.
    pub async fn transactional(
        client: Client,
        txn_id: &str,
        timeout: Duration,
        codec: KafkaCompression,
    ) -> Result<Self> {
        let req = InitProducerIdRequest::default()
            .with_transactional_id(Some(TransactionalId(str_bytes(txn_id))))
            .with_transaction_timeout_ms(timeout.as_millis() as i32)
            .with_producer_id(ProducerId(-1))
            .with_producer_epoch(-1);
        let coordinator = (Coordinator::Transaction, txn_id);
        let resp = client
            .coordinator_request(coordinator, "InitProducerId", &req, 4, |r| r.error_code)
            .await?;
        let id = Some(txn_id.to_string());
        let (producer_id, epoch) = (resp.producer_id.0, resp.producer_epoch);
        let new = Self::new(client, id, producer_id, epoch, codec);
        Ok(BatchProducer { timeout, ..new })
    }

    /// Ends an empty transaction with this group. After that, no offsets are pending that came from others with this
    /// ID, and none can come any more (K-16).
    pub async fn clear_offsets(&mut self, group: &str) -> Result<()> {
        self.add_offsets(group).await?;
        self.abort().await
    }

    /// Gets a new epoch, so that nothing that was sent before has any effect (K-16). Fails if there is another owner.
    async fn renew(&mut self, txn_id: &str) -> Result<()> {
        let req = InitProducerIdRequest::default()
            .with_transactional_id(Some(TransactionalId(str_bytes(txn_id))))
            .with_transaction_timeout_ms(self.timeout.as_millis() as i32)
            .with_producer_id(ProducerId(self.producer_id))
            .with_producer_epoch(self.epoch);
        let coordinator = (Coordinator::Transaction, txn_id);
        let resp = (self.client)
            .coordinator_request(coordinator, "InitProducerId", &req, 4, |r| r.error_code)
            .await?;
        (self.producer_id, self.epoch) = (resp.producer_id.0, resp.producer_epoch);
        // Sequence numbers begin again.
        self.parts.clear();
        self.lost = AtomicBool::new(false);
        Ok(())
    }

    fn new(
        client: Client,
        txn_id: Option<String>,
        producer_id: i64,
        epoch: i16,
        codec: KafkaCompression,
    ) -> Self {
        BatchProducer {
            lane: client.producer_lane(),
            client,
            txn_id,
            producer_id,
            epoch,
            codec,
            timeout: Duration::ZERO,
            lost: AtomicBool::new(false),
            parts: BTreeMap::new(),
            unsent: BTreeSet::new(),
            in_txn: HashSet::new(),
            txn_open: false,
            inflight: FuturesUnordered::new(),
            broken: None,
            bug: None,
        }
    }

    /// Sends one batch per partition and empties the builders. Returns once the requests are on
    /// their way; [`flush`](Self::flush) waits for the acknowledgements.
    pub async fn send(
        &mut self,
        batches: impl IntoIterator<Item = (&Topic, i32, &mut BatchBuilder)>,
    ) -> Result<()> {
        self.check()?;
        let mut new = Vec::new();
        for (topic, partition, builder) in batches {
            if builder.is_empty() {
                continue;
            }
            let key = (topic.clone(), partition);
            let part = self.parts.entry(key.clone()).or_default();
            let sequence = part.next_sequence;
            let stamp = Stamp {
                producer_id: self.producer_id,
                producer_epoch: self.epoch,
                base_sequence: sequence,
                transactional: self.txn_id.is_some(),
            };
            // Sequence numbers wrap to 0 after i32::MAX.
            part.next_sequence =
                ((i64::from(sequence) + i64::from(builder.count())) & 0x7fff_ffff) as i32;
            let data = builder.finish(self.codec, stamp);
            new.push((key, sequence, data));
        }
        let result = self.send_batches(new).await;
        self.remember(result)
    }

    async fn send_batches(&mut self, new: Vec<(Key, i32, Result<Bytes>)>) -> Result<()> {
        if new.is_empty() {
            return Ok(());
        }
        self.add_partitions(new.iter().map(|((t, p), ..)| (t, *p)))
            .await?;
        let most = match self.bug {
            Some(ProducerBug::TooMany) => usize::MAX,
            _ => MAX_UNANSWERED,
        };
        for (key, sequence, data) in new {
            while self.parts[&key].batches.len() >= most {
                self.dispatch().await?;
                self.step().await?;
            }
            let part = self.parts.get_mut(&key).expect("it has a number");
            part.batches.push_back(Batch {
                sequence,
                data: data?,
                acknowledged: false,
            });
            self.unsent.insert(key);
        }
        self.dispatch().await
    }

    /// Sends what is new, except where something has to be sent again first.
    async fn dispatch(&mut self) -> Result<()> {
        while !self.unsent.is_empty() {
            let mut by_leader: BTreeMap<i32, Vec<Key>> = BTreeMap::new();
            for key in std::mem::take(&mut self.unsent) {
                match self.client.leader(&key.0, key.1).await {
                    Ok(leader) => by_leader.entry(leader).or_default().push(key),
                    Err(e) => self.failed(&key, e)?,
                }
            }
            for (leader, keys) in by_leader {
                while self.inflight.len() >= MAX_INFLIGHT {
                    self.step().await?;
                }
                // Sent here and not in the future, so that batches of a partition stay in order.
                let conn = self.client.conn(leader, self.lane).await;
                let mut batches = Vec::new();
                for key in keys {
                    let part = self.parts.get_mut(&key).expect("it has a batch");
                    if part.failed || part.resending {
                        continue;
                    }
                    let Some(b) = part.batches.get(part.sent) else {
                        continue;
                    };
                    batches.push((key.clone(), b.sequence, b.data.clone()));
                    part.sent += 1;
                    part.waiting += 1;
                    if part.sent < part.batches.len() {
                        self.unsent.insert(key);
                    }
                }
                if batches.is_empty() {
                    continue;
                }
                let req = produce_request(self.txn_id.as_deref(), &batches);
                let batches: Vec<_> = batches.into_iter().map(|(k, s, _)| (k, s)).collect();
                let sent = conn.and_then(|conn| {
                    let reply = conn.send(&req, 9)?;
                    Ok((conn, reply))
                });
                self.inflight.push(Box::pin(async move {
                    let resp = async {
                        let (conn, reply) = sent?;
                        answer(&conn, reply, PRODUCE_TIMEOUT).await
                    };
                    Answer::First(results(batches, resp.await))
                }));
            }
        }
        Ok(())
    }

    /// Waits for an answer, if there is a request. Nothing is lost if the caller stops waiting.
    pub async fn step(&mut self) -> Result<()> {
        let result = match self.inflight.next().await {
            Some(answer) => self.settle(answer),
            None => Ok(()),
        };
        self.remember(result)
    }

    fn settle(&mut self, answer: Answer) -> Result<()> {
        match answer {
            Answer::First(results) => {
                for (key, sequence, result) in results {
                    let part = self.parts.get_mut(&key).expect("it was sent");
                    part.waiting -= 1;
                    let lost = matches!(result, Err(Error::Closed | Error::Timeout(_)));
                    match result {
                        Err(_) if lost && self.bug == Some(ProducerBug::LostIsWritten) => {
                            part.acknowledge(sequence)
                        }
                        Err(e) => self.failed(&key, e)?,
                        Ok(()) => part.acknowledge(sequence),
                    }
                    self.resend(&key);
                }
            }
            Answer::Again(key, sequences, result) => {
                let part = self.parts.get_mut(&key).expect("it was sent");
                part.resending = false;
                result?;
                sequences.into_iter().for_each(|s| part.acknowledge(s));
                if part.sent < part.batches.len() {
                    // These have waited for the others.
                    part.failed = true;
                    self.resend(&key);
                }
            }
        }
        Ok(())
    }

    /// Something is wrong with a batch, or with the way to its leader.
    fn failed(&mut self, key: &Key, e: Error) -> Result<()> {
        // The leader may be another one now (K-10).
        self.client.forget_leaders(&key.0);
        // An earlier batch has failed, or was overtaken on another connection.
        let gap = e.code() == Some(ResponseError::OutOfOrderSequenceNumber);
        if !gap && !can_resend(&e) {
            return Err(e);
        }
        tracing::debug!("{}/{}: sends again after: {e}", key.0, key.1);
        self.parts.get_mut(key).expect("it has a batch").failed = true;
        self.resend(key);
        Ok(())
    }

    /// Sends everything again that is not acknowledged, once nothing else of this partition is on its way.
    fn resend(&mut self, key: &Key) {
        let part = self.parts.get_mut(key).expect("it has a batch");
        if !part.failed || part.waiting > 0 || part.resending {
            return;
        }
        part.failed = false;
        part.resending = true;
        part.sent = part.batches.len();
        self.unsent.remove(key);
        let left = part.batches.iter().filter(|b| !b.acknowledged);
        let left: Vec<_> = left
            .map(|b| (key.clone(), b.sequence, b.data.clone()))
            .collect();
        let (client, lane) = (self.client.clone(), self.lane);
        let (txn_id, key) = (self.txn_id.clone(), key.clone());
        self.inflight.push(Box::pin(async move {
            let sequences = left.iter().map(|b| b.1).collect();
            let result = send_again(client, lane, txn_id, left).await;
            Answer::Again(key, sequences, result)
        }));
    }

    fn check(&self) -> Result<()> {
        match self.broken {
            None => Ok(()),
            Some(Some(error)) => Err(Error::Broker {
                context: "an earlier request",
                error,
            }),
            Some(None) => Err(Error::Closed),
        }
    }

    fn remember(&mut self, result: Result<()>) -> Result<()> {
        if let Err(e) = &result
            && self.broken.is_none()
        {
            self.broken = Some(e.code());
        }
        result
    }

    /// Whether [`step`](Self::step) has something to wait for.
    pub fn is_waiting(&self) -> bool {
        !self.inflight.is_empty()
    }

    /// How many requests are still on their way. Does not wait.
    pub fn in_flight(&mut self) -> Result<usize> {
        while let Some(Some(answer)) = self.inflight.next().now_or_never() {
            let result = self.settle(answer);
            self.remember(result)?;
        }
        self.check()?;
        Ok(self.inflight.len())
    }

    /// Waits until all batches are acknowledged.
    pub async fn flush(&mut self) -> Result<()> {
        self.check()?;
        let result = self.dispatch().await;
        self.remember(result)?;
        while self.is_waiting() {
            self.step().await?;
        }
        debug_assert!(self.parts.values().all(|p| p.batches.is_empty()));
        Ok(())
    }

    /// The coordinator has to know a partition before the first batch of a transaction goes there.
    async fn add_partitions(&mut self, parts: impl Iterator<Item = (&Topic, i32)>) -> Result<()> {
        let Some(txn_id) = &self.txn_id else {
            return Ok(());
        };
        let mut topics: BTreeMap<Topic, Vec<i32>> = BTreeMap::new();
        for (t, p) in parts {
            if self.in_txn.insert((t.clone(), p)) {
                topics.entry(t.clone()).or_default().push(p);
            }
        }
        if topics.is_empty() {
            return Ok(());
        }
        let topics = topics
            .into_iter()
            .map(|(t, ps)| {
                AddPartitionsToTxnTopic::default()
                    .with_name(topic_name(&t))
                    .with_partitions(ps)
            })
            .collect();
        let req = AddPartitionsToTxnRequest::default()
            .with_v3_and_below_transactional_id(TransactionalId(str_bytes(txn_id)))
            .with_v3_and_below_producer_id(ProducerId(self.producer_id))
            .with_v3_and_below_producer_epoch(self.epoch)
            .with_v3_and_below_topics(topics);
        self.txn_open = true;
        let coordinator = (Coordinator::Transaction, txn_id.as_str(), self.lane);
        self.client
            .coordinator_request_once(
                coordinator,
                "AddPartitionsToTxn",
                &req,
                3,
                |r| {
                    r.results_by_topic_v3_and_below
                        .iter()
                        .flat_map(|t| &t.results_by_partition)
                        .map(|p| p.partition_error_code)
                        .find(|c| *c != 0)
                        .unwrap_or(0)
                },
                &self.lost,
            )
            .await?;
        Ok(())
    }

    /// Commits the transaction together with the input offsets.
    pub async fn commit(&mut self, group: &str, offsets: &[OffsetCommit<'_>]) -> Result<()> {
        self.flush().await?;
        self.stage_offsets(group, offsets).await?;
        if self.txn_open {
            let txn_id = self.txn_id.clone().expect("transactional producer");
            self.end_txn(&txn_id, true).await?;
        }
        Ok(())
    }

    pub async fn abort(&mut self) -> Result<()> {
        // Nothing may arrive after the abort. A copy of a batch that is acknowledged is recognized.
        self.flush().await?;
        match self.txn_id.clone() {
            Some(txn_id) if self.txn_open => self.end_txn(&txn_id, false).await,
            _ => Ok(()),
        }
    }

    /// For conformance tests: stop after TxnOffsetCommit, before EndTxn.
    #[doc(hidden)]
    pub async fn stage_offsets(&mut self, group: &str, offsets: &[OffsetCommit<'_>]) -> Result<()> {
        if offsets.is_empty() {
            return Ok(());
        }
        self.add_offsets(group).await?;
        self.send_offsets(group, offsets).await
    }

    async fn add_offsets(&mut self, group: &str) -> Result<()> {
        let txn_id =
            (self.txn_id.as_deref()).ok_or_else(|| Error::protocol("not transactional"))?;
        self.txn_open = true;
        let req = AddOffsetsToTxnRequest::default()
            .with_transactional_id(TransactionalId(str_bytes(txn_id)))
            .with_producer_id(ProducerId(self.producer_id))
            .with_producer_epoch(self.epoch)
            .with_group_id(GroupId(str_bytes(group)));
        let coordinator = (Coordinator::Transaction, txn_id, self.lane);
        self.client
            .coordinator_request_once(
                coordinator,
                "AddOffsetsToTxn",
                &req,
                3,
                |r| r.error_code,
                &self.lost,
            )
            .await?;
        Ok(())
    }

    /// For conformance tests: as if this request came late, when its transaction is over.
    #[doc(hidden)]
    pub async fn send_offsets(&mut self, group: &str, offsets: &[OffsetCommit<'_>]) -> Result<()> {
        let txn_id = self.txn_id.as_deref().unwrap_or_default();
        let mut topics: BTreeMap<&str, Vec<TxnOffsetCommitRequestPartition>> = BTreeMap::new();
        for o in offsets {
            topics.entry(o.topic).or_default().push(
                TxnOffsetCommitRequestPartition::default()
                    .with_partition_index(o.partition)
                    .with_committed_offset(o.offset)
                    .with_committed_metadata(Some(str_bytes(o.metadata))),
            );
        }
        let topics = topics
            .into_iter()
            .map(|(t, ps)| {
                TxnOffsetCommitRequestTopic::default()
                    .with_name(topic_name(t))
                    .with_partitions(ps)
            })
            .collect();
        // No group generation: the transactional ID already fences old owners.
        let req = TxnOffsetCommitRequest::default()
            .with_transactional_id(TransactionalId(str_bytes(txn_id)))
            .with_group_id(GroupId(str_bytes(group)))
            .with_producer_id(ProducerId(self.producer_id))
            .with_producer_epoch(self.epoch)
            .with_generation_id_or_member_epoch(-1)
            .with_topics(topics);
        self.client
            .coordinator_request_once(
                (Coordinator::Group, group, self.lane),
                "TxnOffsetCommit",
                &req,
                3,
                |r| {
                    r.topics
                        .iter()
                        .flat_map(|t| &t.partitions)
                        .map(|p| p.error_code)
                        .find(|c| *c != 0)
                        .unwrap_or(0)
                },
                &self.lost,
            )
            .await?;
        Ok(())
    }

    async fn end_txn(&mut self, txn_id: &str, commit: bool) -> Result<()> {
        let req = EndTxnRequest::default()
            .with_transactional_id(TransactionalId(str_bytes(txn_id)))
            .with_producer_id(ProducerId(self.producer_id))
            .with_producer_epoch(self.epoch)
            .with_committed(commit);
        let coordinator = (Coordinator::Transaction, txn_id, self.lane);
        self.client
            .coordinator_request_once(coordinator, "EndTxn", &req, 3, |r| r.error_code, &self.lost)
            .await?;
        self.in_txn.clear();
        self.txn_open = false;
        // Otherwise a copy could end the next transaction, or bring old offsets into it.
        if self.lost.load(Relaxed) && self.bug != Some(ProducerBug::SameEpoch) {
            self.renew(txn_id).await?;
        }
        Ok(())
    }
}

fn produce_request(txn_id: Option<&str>, batches: &[(Key, i32, Bytes)]) -> ProduceRequest {
    let mut topics: BTreeMap<&Topic, Vec<PartitionProduceData>> = BTreeMap::new();
    for ((topic, partition), _, data) in batches {
        topics.entry(topic).or_default().push(
            PartitionProduceData::default()
                .with_index(*partition)
                .with_records(Some(data.clone())),
        );
    }
    let topics = topics.into_iter().map(|(t, parts)| {
        TopicProduceData::default()
            .with_name(topic_name(t))
            .with_partition_data(parts)
    });
    ProduceRequest::default()
        .with_transactional_id(txn_id.map(|id| TransactionalId(str_bytes(id))))
        .with_acks(-1)
        .with_timeout_ms(PRODUCE_TIMEOUT.as_millis() as i32)
        .with_topic_data(topics.collect())
}

/// What the answer says about each batch.
fn results(batches: Vec<(Key, i32)>, resp: Result<ProduceResponse>) -> Vec<(Key, i32, Result<()>)> {
    let code = |resp: &ProduceResponse, (topic, partition): &Key| {
        let t = resp.responses.iter().find(|t| **t.name == **topic)?;
        let mut parts = t.partition_responses.iter();
        Some(parts.find(|p| p.index == *partition)?.error_code)
    };
    let result = |key: &Key| match &resp {
        Ok(resp) => match code(resp, key) {
            // The broker has it, and only does not know where.
            Some(c) if c == ResponseError::DuplicateSequenceNumber.code() => Ok(()),
            Some(c) => check("Produce", c),
            None => Err(Error::protocol("no answer for a batch")),
        },
        Err(Error::Timeout(what)) => Err(Error::Timeout(what)),
        Err(Error::Broker { context, error }) => Err(Error::Broker {
            context,
            error: *error,
        }),
        Err(e) if e.is_retriable() => Err(Error::Closed),
        Err(e) => Err(Error::protocol(e)),
    };
    let each = batches.into_iter().map(|(key, sequence)| {
        let result = result(&key);
        (key, sequence, result)
    });
    each.collect()
}

fn can_resend(e: &Error) -> bool {
    e.is_retriable() && !e.is_fenced()
}

/// Sends batches of one partition until all of them are acknowledged. Nothing else of this partition is on its way,
/// except for requests on connections that are lost: whatever arrives twice is recognized.
async fn send_again(
    client: Client,
    lane: Lane,
    txn_id: Option<String>,
    mut left: Vec<(Key, i32, Bytes)>,
) -> Result<()> {
    let give_up = tokio::time::Instant::now() + GIVE_UP;
    let mut backoff = Duration::from_millis(5);
    let Some(((topic, partition), ..)) = left.first().cloned() else {
        return Ok(());
    };
    loop {
        let conn = async {
            let leader = client.leader(&topic, partition).await?;
            client.conn(leader, lane).await
        };
        // The first one counts: those behind it only fail because of that.
        let mut error = None;
        match conn.await {
            Err(e) => error = Some(e),
            Ok(conn) => {
                let send = |b: &(Key, i32, Bytes)| {
                    conn.send(
                        &produce_request(txn_id.as_deref(), std::slice::from_ref(b)),
                        9,
                    )
                };
                let replies: Vec<_> = left.iter().map(send).collect();
                let mut missing = Vec::new();
                for (batch, reply) in left.into_iter().zip(replies) {
                    let resp = async { answer(&conn, reply?, PRODUCE_TIMEOUT).await };
                    let id = vec![(batch.0.clone(), batch.1)];
                    let (_, _, result) = results(id, resp.await).remove(0);
                    if let Err(e) = result {
                        missing.push(batch);
                        error.get_or_insert(e);
                    }
                }
                left = missing;
            }
        }
        let Some(e) = error else {
            return Ok(());
        };
        client.forget_leaders(&topic);
        if !can_resend(&e) || tokio::time::Instant::now() >= give_up {
            return Err(e);
        }
        tracing::debug!("{topic}/{partition}: sends again in {backoff:?}: {e}");
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_millis(500));
    }
}
