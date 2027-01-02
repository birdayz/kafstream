//! Idempotent and transactional producer.
//!
//! If a batch is not acknowledged, the same bytes are sent again, after all other requests with batches of that
//! partition have ended. Its sequence number tells the broker whether it has it already (K-8 in `docs/spec`, proven in
//! `Resend.lean`). Any other error is final: the producer has to be created again, which aborts the transaction, and the
//! caller continues from its last committed offsets.

use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};
use std::ops::RangeInclusive;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use bytes::Bytes;
use futures::future::{BoxFuture, FutureExt};
use futures::stream::{FuturesUnordered, StreamExt};
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::add_partitions_to_txn_request::AddPartitionsToTxnTopic;
use kafka_protocol::messages::txn_offset_commit_request::{
    TxnOffsetCommitRequestPartition, TxnOffsetCommitRequestTopic,
};
use kafka_protocol::messages::{
    AddOffsetsToTxnRequest, AddPartitionsToTxnRequest, AddPartitionsToTxnResponse, EndTxnRequest,
    GroupId, InitProducerIdRequest, ProduceRequest, ProduceResponse, ProducerId, TransactionalId,
    TxnOffsetCommitRequest, TxnOffsetCommitResponse,
};
use kafka_protocol::protocol::Request;
use tokio::time::Instant;
use uuid::Uuid;

use crate::client::{
    Client, Coordinator, Lane, ProducerLane, request, retry, str_bytes, topic_name,
};
use crate::compression::KafkaCompression;
use crate::conn::{Conn, Reply};
use crate::error::check;
use crate::pace::Pace;
use crate::produce_body::ProduceBody;
use crate::records::{BatchBuilder, Stamp};
use crate::{Error, Result};

/// Requests that may be waiting for an answer before `send` waits.
const MAX_INFLIGHT: usize = 8;
/// Last stable InitProducerId in Kafka 4.4. Version 6 is for two-phase commit.
const INIT_PRODUCER_MAX: i16 = 5;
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

#[derive(Clone)]
struct Batch {
    sequence: i32,
    deadline: Option<Instant>,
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
    first_acknowledged: bool,
    /// One of them has to be sent again. Until then, nothing new is sent.
    failed: bool,
    resending: bool,
}

impl Part {
    fn can_dispatch(&self, most: usize, v2: bool) -> bool {
        let most = if v2 || self.first_acknowledged {
            most
        } else {
            1
        };
        !self.failed && !self.resending && self.sent < most
    }

    fn acknowledge(&mut self, sequence: i32) {
        self.first_acknowledged = true;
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
    txn_id: Option<String>,
    producer_id: i64,
    epoch: i16,
    codec: KafkaCompression,
    timeout: Duration,
    /// Whether a copy of a request of this transaction may still reach a broker.
    lost: bool,
    parts: BTreeMap<Key, Part>,
    /// Partitions with batches that were not sent yet.
    unsent: BTreeSet<Key>,
    /// Partitions the coordinator knows to be part of the open transaction.
    in_txn: HashSet<Key>,
    txn_open: bool,
    /// Transactions of Kafka 4 (K-25): a batch adds its partition to the transaction, and each transaction has an epoch of
    /// its own.
    v2: bool,
    pace: Pace,
    inflight: FuturesUnordered<BoxFuture<'static, (Answer, bool)>>,
    /// The first failure that makes another write or commit unsafe.
    broken: Option<Box<Error>>,
    bug: Option<ProducerBug>,
    lane: ProducerLane,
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
            let resp = request(&*client.any_conn().await?, &req, INIT_PRODUCER_MAX).await?;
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
            .coordinator_request(
                coordinator,
                "InitProducerId",
                &req,
                INIT_PRODUCER_MAX,
                |r| r.error_code,
            )
            .await?;
        let id = Some(txn_id.to_string());
        let (producer_id, epoch) = (resp.producer_id.0, resp.producer_epoch);
        // We have just talked to brokers, so the client knows this.
        let v2 = client.feature("transaction.version") >= Some(2);
        let new = Self::new(client, id, producer_id, epoch, codec);
        Ok(BatchProducer { timeout, v2, ..new })
    }

    /// Ends an empty transaction with this group. After that, no offsets are pending that came from others with this
    /// ID, and none can come any more (K-16).
    pub async fn clear_offsets(&mut self, group: &str) -> Result<()> {
        // The group asks the coordinator before it takes offsets. So all that were taken belonged to a transaction that the
        // coordinator knew, and that one ended before we got our epoch.
        if self.v2 {
            return Ok(());
        }
        self.add_offsets(group).await?;
        self.abort().await
    }

    /// Gets a new epoch, so that nothing that was sent before has any effect (K-16). Fails if there is another owner.
    async fn renew(&mut self) -> Result<()> {
        let req = InitProducerIdRequest::default()
            .with_transactional_id(Some(self.transactional_id()))
            .with_transaction_timeout_ms(self.timeout.as_millis() as i32)
            .with_producer_id(ProducerId(self.producer_id))
            .with_producer_epoch(self.epoch);
        let resp = self
            .ask(
                None,
                "InitProducerId",
                &req,
                0..=INIT_PRODUCER_MAX,
                |_, r| r.error_code,
            )
            .await?;
        self.next_epoch(resp.producer_id.0, resp.producer_epoch);
        Ok(())
    }

    fn next_epoch(&mut self, producer_id: i64, epoch: i16) {
        (self.producer_id, self.epoch) = (producer_id, epoch);
        // Sequence numbers begin again.
        self.parts.clear();
        self.lost = false;
    }

    /// Before anything of a transaction is sent, copies of older requests must not have an effect any more (K-16).
    async fn renew_if_needed(&mut self) -> Result<()> {
        let needed = !self.txn_open && self.lost && !self.v2;
        if needed && self.bug != Some(ProducerBug::SameEpoch) {
            self.renew().await?;
        }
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
            lost: false,
            parts: BTreeMap::new(),
            unsent: BTreeSet::new(),
            in_txn: HashSet::new(),
            txn_open: false,
            v2: false,
            pace: Pace::default(),
            inflight: FuturesUnordered::new(),
            broken: None,
            bug: None,
        }
    }

    /// Like [`send`](Self::send), but every write of these batches must precede `deadline` (L-4).
    /// Acknowledgements may arrive later. For idempotent producers without a transaction only.
    pub async fn send_until(
        &mut self,
        batches: impl IntoIterator<Item = (&Topic, i32, &mut BatchBuilder)>,
        deadline: Instant,
    ) -> Result<()> {
        self.check()?;
        if self.txn_id.is_some() {
            return Err(Error::protocol(
                "a write deadline needs a nontransactional producer",
            ));
        }
        self.remember(check_deadline(Some(deadline)))?;
        self.send_batches(batches, Some(deadline)).await
    }

    /// After [`flush`](Self::flush), permanently stop this idempotent producer before handing over (L-5).
    pub fn seal(&mut self) -> Result<()> {
        self.check()?;
        if self.txn_id.is_some()
            || self.is_waiting()
            || self.parts.values().any(|p| !p.batches.is_empty())
        {
            return Err(Error::protocol(
                "only a flushed idempotent producer can be sealed",
            ));
        }
        self.broken = Some(Box::new(Error::Closed));
        Ok(())
    }

    /// Sends one batch per partition and empties the builders. Returns once the requests are on
    /// their way; [`flush`](Self::flush) waits for the acknowledgements.
    pub async fn send(
        &mut self,
        batches: impl IntoIterator<Item = (&Topic, i32, &mut BatchBuilder)>,
    ) -> Result<()> {
        self.send_batches(batches, None).await
    }

    async fn send_batches(
        &mut self,
        batches: impl IntoIterator<Item = (&Topic, i32, &mut BatchBuilder)>,
        deadline: Option<Instant>,
    ) -> Result<()> {
        self.check()?;
        let result = self.renew_if_needed().await;
        self.remember(result)?;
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
            let data = self.remember(data)?;
            // From here on, nothing gets lost if the caller stops waiting: whoever comes next sends it.
            part_of(&mut self.parts, &key).batches.push_back(Batch {
                sequence,
                deadline,
                data,
                acknowledged: false,
            });
            self.unsent.insert(key.clone());
            new.push(key);
        }
        let result = self.make_room(&new).await;
        self.remember(result)
    }

    /// Waits until everything of these partitions has been sent.
    async fn make_room(&mut self, parts: &[Key]) -> Result<()> {
        self.dispatch().await?;
        for key in parts {
            while self.parts[key].sent < self.parts[key].batches.len() {
                self.next_answer().await?;
                self.dispatch().await?;
            }
        }
        Ok(())
    }

    fn produce_versions(&self) -> RangeInclusive<i16> {
        let oldest = if self.v2 {
            12
        } else {
            self.codec.oldest_produce()
        };
        let newest = if self.txn_id.is_some() && !self.v2 {
            11
        } else {
            13
        };
        oldest..=newest
    }

    /// Sends what is new, except where something has to be sent again first.
    async fn dispatch(&mut self) -> Result<()> {
        let most = match self.bug {
            Some(ProducerBug::TooMany) => usize::MAX,
            _ => MAX_UNANSWERED,
        };
        while !self.unsent.is_empty() {
            self.add_partitions().await?;
            if let Some(at) = self.pace.not_before() {
                tokio::time::sleep_until(at).await;
            }
            let mut by_leader: BTreeMap<i32, Vec<Key>> = BTreeMap::new();
            for key in self.unsent.clone() {
                let part = &self.parts[&key];
                let is_blocked = !part.can_dispatch(most, self.v2);
                if is_blocked || part.sent == part.batches.len() {
                    // The answers that it waits for bring it back.
                    self.unsent.remove(&key);
                    continue;
                }
                check_deadline(part.batches[part.sent].deadline)?;
                match self.client.leader(&key.0, key.1).await {
                    Ok(leader) => by_leader.entry(leader).or_default().push(key),
                    Err(e) => {
                        // It is sent in the same way as those that have failed.
                        part_of(&mut self.parts, &key).sent += 1;
                        self.failed(&key, e)?;
                    }
                }
            }
            for (leader, keys) in by_leader {
                while self.inflight.len() >= MAX_INFLIGHT {
                    self.next_answer().await?;
                }
                // Sent here and not in the future, so that batches of a partition stay in order.
                let conn = self.client.conn(leader, self.lane.lane()).await;
                let mut batches = Vec::new();
                for key in keys {
                    let part = part_of(&mut self.parts, &key);
                    if !part.can_dispatch(most, self.v2) {
                        continue;
                    }
                    let Some(b) = part.batches.get(part.sent) else {
                        continue;
                    };
                    check_deadline(b.deadline)?;
                    batches.push((key.clone(), b.clone()));
                    part.sent += 1;
                    part.waiting += 1;
                    if part.sent == part.batches.len() {
                        self.unsent.remove(&key);
                    }
                }
                if batches.is_empty() {
                    continue;
                }
                let sent = conn.and_then(|conn| {
                    send_produce(
                        &self.client,
                        &conn,
                        self.txn_id.as_deref(),
                        self.produce_versions(),
                        &batches,
                    )
                });
                let batches: Vec<_> = batches.into_iter().map(|(k, b)| (k, b.sequence)).collect();
                self.pace.sent(Instant::now());
                self.inflight.push(Box::pin(async move {
                    let mut lost = false;
                    let resp = receive(sent, &mut lost).await;
                    (Answer::First(results(batches, resp)), lost)
                }));
            }
        }
        Ok(())
    }

    /// Waits for an answer, if there is a request. Nothing is lost if the caller stops waiting.
    pub async fn step(&mut self) -> Result<()> {
        self.check()?;
        let result = async {
            self.dispatch().await?;
            self.next_answer().await
        };
        let result = result.await;
        self.remember(result)
    }

    async fn next_answer(&mut self) -> Result<()> {
        match self.inflight.next().await {
            Some(answer) => self.settle(answer),
            None => Ok(()),
        }
    }

    fn settle(&mut self, (answer, lost): (Answer, bool)) -> Result<()> {
        self.lost |= lost && self.txn_id.is_some() && !self.v2;
        match answer {
            Answer::First(results) => {
                self.pace.answered(Instant::now());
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
                    self.look_again(key);
                }
            }
            Answer::Again(key, sequences, result) => {
                let part = self.parts.get_mut(&key).expect("it was sent");
                part.resending = false;
                result?;
                sequences.into_iter().for_each(|s| part.acknowledge(s));
                self.look_again(key);
            }
        }
        Ok(())
    }

    /// There may be room for batches that have waited.
    fn look_again(&mut self, key: Key) {
        if self.parts[&key].sent < self.parts[&key].batches.len() {
            self.unsent.insert(key);
        }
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
        let left = part.batches.iter().take(part.sent);
        let left = left.filter(|b| !b.acknowledged);
        let left: Vec<_> = left.map(|b| (key.clone(), b.clone())).collect();
        let (client, lane) = (self.client.clone(), self.lane.lane());
        let versions = self.produce_versions();
        let (txn_id, key) = (self.txn_id.clone(), key.clone());
        self.inflight.push(Box::pin(async move {
            let sequences = left.iter().map(|(_, b)| b.sequence).collect();
            let mut lost = false;
            let result = send_again(client, lane, txn_id, versions, left, &mut lost).await;
            (Answer::Again(key, sequences, result), lost)
        }));
    }

    fn check(&self) -> Result<()> {
        match self.broken.as_deref() {
            None => Ok(()),
            Some(error) => Err(error.clone()),
        }
    }

    fn remember<T>(&mut self, result: Result<T>) -> Result<T> {
        if let Err(e) = &result
            && self.broken.is_none()
        {
            self.broken = Some(Box::new(e.clone()));
        }
        result
    }

    /// Whether [`step`](Self::step) has something to wait for.
    pub fn is_waiting(&self) -> bool {
        !self.inflight.is_empty() || !self.unsent.is_empty()
    }

    /// How many requests are still on their way. Does not wait.
    pub fn in_flight(&mut self) -> Result<usize> {
        self.check()?;
        while let Some(Some(answer)) = self.inflight.next().now_or_never() {
            let result = self.settle(answer);
            self.remember(result)?;
        }
        Ok(self.inflight.len())
    }

    /// Waits until all batches are acknowledged.
    pub async fn flush(&mut self) -> Result<()> {
        self.check()?;
        while self.is_waiting() {
            self.step().await?;
        }
        debug_assert!(self.parts.values().all(|p| p.batches.is_empty()));
        Ok(())
    }

    /// The coordinator has to know a partition before the first batch of a transaction goes there.
    async fn add_partitions(&mut self) -> Result<()> {
        if self.txn_id.is_none() || self.unsent.is_empty() {
            return Ok(());
        }
        self.txn_open = true;
        if self.v2 {
            return Ok(());
        }
        let is_new = |key: &&Key| !self.in_txn.contains(key);
        let new: Vec<Key> = self.unsent.iter().filter(is_new).cloned().collect();
        let mut topics: BTreeMap<&Topic, Vec<i32>> = BTreeMap::new();
        for (t, p) in &new {
            topics.entry(t).or_default().push(*p);
        }
        if topics.is_empty() {
            return Ok(());
        }
        let topics = topics
            .into_iter()
            .map(|(t, ps)| {
                AddPartitionsToTxnTopic::default()
                    .with_name(topic_name(t))
                    .with_partitions(ps)
            })
            .collect();
        let req = AddPartitionsToTxnRequest::default()
            .with_v3_and_below_transactional_id(self.transactional_id())
            .with_v3_and_below_producer_id(ProducerId(self.producer_id))
            .with_v3_and_below_producer_epoch(self.epoch)
            .with_v3_and_below_topics(topics);
        let code = |_, r: &AddPartitionsToTxnResponse| {
            let topics = r.results_by_topic_v3_and_below.iter();
            let mut codes = topics
                .flat_map(|t| &t.results_by_partition)
                .map(|p| p.partition_error_code);
            codes.find(|c| *c != 0).unwrap_or(0)
        };
        self.ask(None, "AddPartitionsToTxn", &req, 0..=3, code)
            .await?;
        // Only now, because nobody may have waited for the answer.
        self.in_txn.extend(new);
        Ok(())
    }

    fn transactional_id(&self) -> TransactionalId {
        TransactionalId(str_bytes(self.txn_id.as_deref().unwrap_or_default()))
    }

    /// Asks the coordinator of the transaction, or that of a group.
    async fn ask<R: Request<Response: 'static>>(
        &mut self,
        group: Option<&str>,
        context: &'static str,
        req: &R,
        versions: RangeInclusive<i16>,
        code: impl Fn(i16, &R::Response) -> i16,
    ) -> Result<R::Response> {
        // If the caller stops waiting, the request may still be on its way as well.
        let lost = AtomicBool::new(std::mem::replace(&mut self.lost, true));
        let (kind, key) = match (group, &self.txn_id) {
            (Some(group), _) => (Coordinator::Group, group),
            (None, Some(id)) => (Coordinator::Transaction, id.as_str()),
            (None, None) => return Err(Error::protocol("not transactional")),
        };
        let (client, of) = (&self.client, (kind, key, self.lane.lane()));
        let result = client.coordinator_request_in(of, context, req, versions, code, &lost);
        let result = result.await;
        self.lost = lost.into_inner();
        result
    }

    /// Commits the transaction together with the input offsets.
    pub async fn commit(&mut self, group: &str, offsets: &[OffsetCommit<'_>]) -> Result<()> {
        self.flush().await?;
        self.stage_offsets(group, offsets).await?;
        self.end_txn(true).await
    }

    pub async fn abort(&mut self) -> Result<()> {
        // Finish the retries before ending the transaction. An old copy can still arrive later (K-16).
        self.flush().await?;
        self.end_txn(false).await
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
        self.check()?;
        if self.txn_id.is_none() {
            return Err(Error::protocol("not transactional"));
        }
        self.renew_if_needed().await?;
        self.txn_open = true;
        // The request with the offsets does this as well.
        if self.v2 {
            return Ok(());
        }
        let req = AddOffsetsToTxnRequest::default()
            .with_transactional_id(self.transactional_id())
            .with_producer_id(ProducerId(self.producer_id))
            .with_producer_epoch(self.epoch)
            .with_group_id(GroupId(str_bytes(group)));
        self.ask(None, "AddOffsetsToTxn", &req, 0..=3, |_, r| r.error_code)
            .await?;
        Ok(())
    }

    /// For conformance tests: as if this request came late, when its transaction is over.
    #[doc(hidden)]
    pub async fn send_offsets(&mut self, group: &str, offsets: &[OffsetCommit<'_>]) -> Result<()> {
        let mut topics: BTreeMap<&str, Vec<TxnOffsetCommitRequestPartition>> = BTreeMap::new();
        for o in offsets {
            topics.entry(o.topic).or_default().push(
                TxnOffsetCommitRequestPartition::default()
                    .with_partition_index(o.partition)
                    .with_committed_offset(o.offset)
                    .with_committed_metadata(Some(str_bytes(o.metadata))),
            );
        }
        // Snapshot names and IDs together. The codec writes only the field for the
        // negotiated version, which can change when a coordinator moves.
        let mut metadata = self.client.metadata();
        if self.v2 {
            let missing: Vec<_> = topics
                .keys()
                .copied()
                .filter(|t| !metadata.topics.contains_key(*t))
                .collect();
            if !missing.is_empty() {
                metadata = retry(|| self.client.update_metadata(&missing)).await?;
            }
        }
        let mut ids = BTreeSet::new();
        let topics: Vec<_> = topics
            .into_iter()
            .map(|(t, ps)| {
                let id = metadata.topic_id(t).unwrap_or_default();
                if !id.is_nil() {
                    ids.insert(id);
                }
                TxnOffsetCommitRequestTopic::default()
                    .with_name(topic_name(t))
                    .with_topic_id(id)
                    .with_partitions(ps)
            })
            .collect();
        // V2 skipped AddOffsetsToTxn. Only v5 and newer enroll the group here.
        let versions = if !self.v2 {
            0..=4
        } else if ids.len() == topics.len() {
            5..=6
        } else {
            5..=5
        };
        // No group generation: the transactional ID already fences old owners.
        let req = TxnOffsetCommitRequest::default()
            .with_transactional_id(self.transactional_id())
            .with_group_id(GroupId(str_bytes(group)))
            .with_producer_id(ProducerId(self.producer_id))
            .with_producer_epoch(self.epoch)
            .with_generation_id_or_member_epoch(-1)
            .with_topics(topics);
        let code = |version, r: &TxnOffsetCommitResponse| {
            let mut codes = r
                .topics
                .iter()
                .flat_map(|t| &t.partitions)
                .map(|p| p.error_code);
            if let Some(error) = codes.find(|c| *c != 0) {
                return error;
            }
            if version >= 6 {
                // No success for an unrelated ID or a partial reply.
                let acknowledged: BTreeSet<_> = r
                    .topics
                    .iter()
                    .flat_map(|t| t.partitions.iter().map(|p| (t.topic_id, p.partition_index)))
                    .collect();
                for t in &req.topics {
                    for p in &t.partitions {
                        if !acknowledged.contains(&(t.topic_id, p.partition_index)) {
                            return ResponseError::UnknownTopicId.code();
                        }
                    }
                }
            }
            0
        };
        self.ask(Some(group), "TxnOffsetCommit", &req, versions, code)
            .await?;
        Ok(())
    }

    async fn end_txn(&mut self, commit: bool) -> Result<()> {
        if !self.txn_open {
            return Ok(());
        }
        let req = EndTxnRequest::default()
            .with_transactional_id(self.transactional_id())
            .with_producer_id(ProducerId(self.producer_id))
            .with_producer_epoch(self.epoch)
            .with_committed(commit);
        // Only v5 returns the next identity. Never switch modes on a coordinator retry.
        let versions = if self.v2 { 5..=5 } else { 0..=4 };
        let resp = self
            .ask(None, "EndTxn", &req, versions, |_, r| r.error_code)
            .await?;
        self.in_txn.clear();
        self.txn_open = false;
        if self.v2 {
            // The next transaction has an epoch of its own, so nothing old can have an effect on it.
            self.next_epoch(resp.producer_id.0, resp.producer_epoch);
            self.pace.ended(Instant::now());
            return Ok(());
        }
        // EndTxn succeeded. Failure to fence a late copy blocks the next transaction, not this one.
        if let Err(e) = self.renew_if_needed().await {
            self.broken = Some(Box::new(e));
        }
        Ok(())
    }
}

fn part_of<'a>(parts: &'a mut BTreeMap<Key, Part>, key: &Key) -> &'a mut Part {
    parts.get_mut(key).expect("it has got a batch before")
}

struct SentProduce {
    reply: Reply<ProduceResponse>,
    // Only v13 needs the mapping from the instant this request went out.
    names: BTreeMap<Uuid, Topic>,
}

fn check_deadline(deadline: Option<Instant>) -> Result<()> {
    if deadline.is_some_and(|at| Instant::now() >= at) {
        return Err(Error::Timeout("a batch write"));
    }
    Ok(())
}

/// Sends these batches in one request. They are not copied for that.
fn send_produce(
    client: &Client,
    conn: &Conn,
    txn_id: Option<&str>,
    versions: RangeInclusive<i16>,
    batches: &[(Key, Batch)],
) -> Result<SentProduce> {
    let deadline = batches.iter().filter_map(|(_, b)| b.deadline).min();
    check_deadline(deadline)?;
    let mut topics: BTreeMap<&Topic, Vec<(i32, &Bytes)>> = BTreeMap::new();
    for ((topic, partition), batch) in batches {
        topics
            .entry(topic)
            .or_default()
            .push((*partition, &batch.data));
    }
    let oldest = *versions.start();
    let mut version = conn.version_in::<ProduceRequest>(versions)?;
    let mut names = BTreeMap::new();
    let metadata = (version == 13).then(|| client.metadata());
    if let Some(metadata) = &metadata {
        for &topic in topics.keys() {
            if let Some(id) = metadata.topic_id(topic)
                && names.insert(id, topic.clone()).is_none()
            {
                continue;
            }
            // No unambiguous ID for every topic. Use names for the whole request.
            names.clear();
            version = conn.version_in::<ProduceRequest>(oldest..=12)?;
            break;
        }
    }
    let mut body = ProduceBody::new(version, txn_id, -1, PRODUCE_TIMEOUT, topics.len());
    for (topic, batches) in topics {
        let id = metadata
            .as_ref()
            .and_then(|m| m.topic_id(topic))
            .unwrap_or_default();
        body.topic(topic, id, batches.len());
        for (partition, data) in batches {
            body.batch(partition, data.clone());
        }
        body.end_topic();
    }
    let reply = conn.start_parts_until::<ProduceRequest>(
        version,
        body.finish(),
        PRODUCE_TIMEOUT,
        deadline,
    )?;
    Ok(SentProduce { reply, names })
}

/// Only a queued request without an answer can leave a copy on its way (K-16).
async fn receive(sent: Result<SentProduce>, lost: &mut bool) -> Result<ProduceResponse> {
    let SentProduce { reply, names } = sent?;
    let response = reply.recv().await;
    *lost |= response.is_err();
    let mut response = response?;
    if !names.is_empty() {
        response.responses.retain_mut(|t| {
            let Some(name) = names.get(&t.topic_id) else {
                return false;
            };
            t.name = topic_name(name);
            true
        });
    }
    Ok(response)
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
        Err(e @ (Error::Broker { .. } | Error::UnsupportedVersion(_))) => Err(e.clone()),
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
    versions: RangeInclusive<i16>,
    mut left: Vec<(Key, Batch)>,
    lost: &mut bool,
) -> Result<()> {
    let give_up = Instant::now() + GIVE_UP;
    let mut backoff = Duration::from_millis(5);
    let Some(((topic, partition), ..)) = left.first().cloned() else {
        return Ok(());
    };
    loop {
        check_deadline(left.iter().filter_map(|(_, b)| b.deadline).min())?;
        let conn = async {
            let leader = client.leader(&topic, partition).await?;
            client.conn(leader, lane).await
        };
        // The first one counts: those behind it only fail because of that.
        let mut error = None;
        match conn.await {
            Err(e) => error = Some(e),
            Ok(conn) => {
                let send = |b: &(Key, Batch)| {
                    send_produce(
                        &client,
                        &conn,
                        txn_id.as_deref(),
                        versions.clone(),
                        std::slice::from_ref(b),
                    )
                };
                let replies: Vec<_> = left.iter().map(send).collect();
                let mut missing = Vec::new();
                for (batch, reply) in left.into_iter().zip(replies) {
                    let resp = receive(reply, lost).await;
                    let id = vec![(batch.0.clone(), batch.1.sequence)];
                    let (_, _, result) = results(id, resp).remove(0);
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
        if !can_resend(&e) || Instant::now() >= give_up {
            return Err(e);
        }
        tracing::debug!("{topic}/{partition}: sends again in {backoff:?}: {e}");
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_millis(500));
    }
}
