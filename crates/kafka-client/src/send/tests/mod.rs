//! The tests of the Java client for its producer, on our state machine. They come from Apache Kafka, see
//! `tests/java/NOTICE-kafka`.
//!
//! Nothing here has a network or a clock: a [`World`] answers the requests in the way that a test says.

mod accumulator;
mod batch;
mod config;
mod idempotence;
mod memory;
mod outcome;
mod partitioner;
mod records;
mod sender;
mod sender_transactions;
mod transactions;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;

use bytes::BytesMut;
use futures::FutureExt;
use kafka_protocol::error::ResponseError as E;
use kafka_protocol::messages::produce_response::{PartitionProduceResponse, TopicProduceResponse};
use kafka_protocol::messages::{ProduceRequest, ProduceResponse};
use kafka_protocol::protocol::Decodable;
use tokio::time::Instant;
use uuid::Uuid;

use super::GroupMetadata;
use super::batch::Row;
use super::config::ProducerConfig;
use super::outcome::{Promise, RecordMetadata, Sent};
use super::queues::{Memory, NOBODY, Queues, Refusal};
use super::sender::{Reply, Sender, Step};
use super::sequences::Part;
use super::transactions::{
    Answer, Identity, Request, State, TopicPartition, TransactionOffset, Transactions,
};
use crate::client::Coordinator;
use crate::records::{Batch as Records, HeadersRef, batches};
use crate::{Error, Result};

/// The broker that leads all partitions, if a test does not say something else.
const BROKER: i32 = 0;
const TOPIC: &str = "test";

fn tp(partition: i32) -> TopicPartition {
    (TOPIC.into(), partition)
}

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

/// A batch as a broker gets it.
#[derive(Debug, Clone)]
struct Arrived {
    partition: TopicPartition,
    by: Identity,
    sequence: i32,
    size: usize,
    records: Records,
}

/// A request with batches that has no answer yet.
#[derive(Debug, Clone)]
struct Wire {
    id: u64,
    broker: i32,
    transactional_id: Option<String>,
    acks: i16,
    batches: Vec<Arrived>,
}

impl Wire {
    fn batch(&self, partition: &TopicPartition) -> Option<&Arrived> {
        self.batches.iter().find(|b| b.partition == *partition)
    }
}

type Matches<T> = Box<dyn Fn(&T) -> bool>;

/// What a broker answers for a partition.
fn written(offset: i64) -> PartitionProduceResponse {
    PartitionProduceResponse::default()
        .with_base_offset(offset)
        .with_log_append_time_ms(-1)
        .with_log_start_offset(10)
}

fn refused(e: E) -> PartitionProduceResponse {
    written(-1).with_error_code(e.code())
}

/// Who a request to a coordinator is from.
fn author(request: &Request) -> Option<Identity> {
    match request {
        Request::FindCoordinator(..) => None,
        Request::InitProducerId { current } => Some(*current).filter(|by| by.is_valid()),
        Request::AddPartitions { by, .. }
        | Request::AddOffsets { by, .. }
        | Request::CommitOffsets { by, .. }
        | Request::End { by, .. } => Some(*by),
    }
}

/// 0, or that of the error.
fn code(e: impl Into<Option<E>>) -> i16 {
    e.into().map_or(0, |e| e.code())
}

fn response(answers: &[(TopicPartition, PartitionProduceResponse)]) -> ProduceResponse {
    let mut topics: BTreeMap<Arc<str>, Vec<PartitionProduceResponse>> = BTreeMap::new();
    for ((topic, partition), r) in answers {
        let r = r.clone().with_index(*partition);
        topics.entry(topic.clone()).or_default().push(r);
    }
    let topics = topics.into_iter().map(|(name, partitions)| {
        TopicProduceResponse::default()
            .with_name(crate::client::topic_name(&name))
            .with_partition_responses(partitions)
    });
    ProduceResponse::default().with_responses(topics.collect())
}

struct World {
    now: Instant,
    queues: Arc<Queues>,
    sender: Sender,
    /// Answers that wait for a request to a coordinator (or any other broker) that they fit to.
    calls: VecDeque<(Matches<Request>, Answer)>,
    /// The same for requests with batches.
    produce: VecDeque<(Matches<Wire>, Reply)>,
    /// Requests with batches that have no answer yet, the oldest one first.
    in_flight: VecDeque<Wire>,
    /// Everything that was asked of a coordinator, with the broker that it went to.
    asked: Vec<Request>,
    /// Brokers that cannot be used before this time.
    away: BTreeMap<i32, Instant>,
    /// Topics for which the sender wants to have new metadata.
    stale: BTreeSet<Arc<str>>,
    /// The last thing that the sender has said.
    step: Step,
    /// Version of the requests with batches.
    version: i16,
    topic_ids: BTreeMap<Arc<str>, Uuid>,
    /// `InitProducerId` has at least version 3, so the coordinator can give out new epochs.
    can_bump: bool,
}

impl World {
    /// With the topic `test`, which has 2 partitions.
    fn new(config: ProducerConfig) -> Self {
        Self::with_backoff(config, Duration::ZERO, Duration::ZERO)
    }

    fn with_backoff(config: ProducerConfig, first: Duration, most: Duration) -> Self {
        // Requests in this world only end when the test supplies an answer.
        let client = crate::ClientConfig {
            request_timeout: Duration::ZERO,
            retry_backoff: first,
            retry_backoff_max: most,
            ..Default::default()
        };
        config.check(&client).expect("the settings fit together");
        let queues = Arc::new(Queues::new(config, &client, 1));
        let world = World {
            now: Instant::now(),
            sender: Sender::new(queues.clone()).unwrap(),
            queues,
            calls: VecDeque::new(),
            produce: VecDeque::new(),
            in_flight: VecDeque::new(),
            asked: Vec::new(),
            away: BTreeMap::new(),
            stale: BTreeSet::new(),
            step: Step::default(),
            version: 12,
            topic_ids: BTreeMap::new(),
            can_bump: true,
        };
        world.set_topic(TOPIC, 2);
        world
    }

    /// All partitions have the leader [`BROKER`].
    fn set_topic(&self, topic: &str, partitions: u32) {
        let t = self.queues.topic_or_new(topic).clone();
        self.queues.set_partitions(&t, partitions);
        for p in 0..partitions {
            self.set_leader(&(topic.into(), p as i32), Some(BROKER), None);
        }
    }

    fn set_leader(&self, (topic, p): &TopicPartition, leader: Option<i32>, epoch: Option<i32>) {
        let topic = self.queues.topic(topic).expect("the topic exists");
        let partition = topic.partitions.get(*p as u32).expect("it exists");
        partition.leader.store(leader.unwrap_or(NOBODY), Relaxed);
        partition
            .leader_epoch
            .store(epoch.unwrap_or(NOBODY), Relaxed);
    }

    fn txn(&mut self) -> &mut Transactions {
        self.sender.txn.as_mut().expect("an idempotent producer")
    }

    /// What the sender knows about a partition. It has to have got a record before.
    fn part(&self, (topic, p): &TopicPartition) -> &Part {
        let mut parts = self.sender.parts.values();
        let is_it = |part: &&Part| part.partition.topic == *topic && part.partition.index == *p;
        parts.find(is_it).expect("it has got a record")
    }

    /// How many batches of a partition wait to be sent, also those that are sent again.
    fn waiting(&self, (topic, p): &TopicPartition) -> usize {
        let topic = self.queues.topic(topic).expect("the topic exists");
        topic
            .partitions
            .get(*p as u32)
            .unwrap()
            .waiting
            .load(Relaxed) as usize
    }

    /// An established producer immediately after its sequence numbers wrapped. Tests of
    /// pipelining start here so that they can use small sequence numbers again.
    fn established(&mut self, p: u32) {
        let owner = self.txn().identity;
        let topic = self.queues.topic(TOPIC).unwrap();
        let partition = topic.partitions.get(p).unwrap();
        let mut part = Part::new(partition.clone());
        part.start_again(owner);
        part.acknowledge(i32::MAX, None);
        assert!(self.sender.parts.insert(partition.id, part).is_none());
    }

    // Records.

    fn try_append(
        &self,
        topic: &str,
        partition: Option<u32>,
        timestamp: i64,
        key: Option<&[u8]>,
        value: Option<&[u8]>,
    ) -> Result<Sent, Refusal> {
        let topic = self.queues.topic_or_new(topic).clone();
        let row = Row {
            timestamp,
            key,
            value,
            headers: HeadersRef::default(),
        };
        let now = self.now;
        let sent = (self.queues).append(&topic, partition, &row, || now, &mut None);
        sent.map_err(|refusal| *refusal)
    }

    /// Adds a record with a key and a value.
    fn append(&self, tp: &TopicPartition) -> Sent {
        self.append_with(tp, b"key", b"value")
    }

    fn append_with(&self, (topic, p): &TopicPartition, key: &[u8], value: &[u8]) -> Sent {
        let sent = self.try_append(topic, Some(*p as u32), 0, Some(key), Some(value));
        sent.expect("it can be added")
    }

    /// The error of a record that is not even added.
    fn refusal(&self, (topic, p): &TopicPartition) -> Error {
        match self.try_append(topic, Some(*p as u32), 0, None, Some(b"value")) {
            Err(Refusal::Error(e)) => e,
            Err(Refusal::Memory(_)) => panic!("there is enough memory"),
            Err(Refusal::Ended) => super::transaction_ended(),
            Ok(_) => panic!("it is added"),
        }
    }

    // Time.

    fn sleep(&mut self, d: Duration) {
        self.now += d;
    }

    /// The broker takes nothing for so long.
    fn away(&mut self, broker: i32, d: Duration) {
        self.away.insert(broker, self.now + d);
    }

    // Answers.

    /// The next request to a coordinator that fits gets this answer.
    fn prepare(&mut self, matches: impl Fn(&Request) -> bool + 'static, answer: Answer) {
        self.calls.push_back((Box::new(matches), answer));
    }

    /// The answer to the request that is on its way right now.
    fn answer(&mut self, answer: Answer) {
        assert!(self.txn().in_flight().is_some(), "nobody has asked");
        self.sender.answer(answer, self.now);
    }

    fn prepare_coordinator(&mut self, kind: Coordinator, e: impl Into<Option<E>>) {
        let code = code(e);
        let broker = if code == 0 { BROKER } else { -1 };
        self.prepare(
            move |r| matches!(r, Request::FindCoordinator(k, _) if *k == kind),
            Answer::Coordinator { code, broker },
        );
    }

    fn prepare_producer_id(&mut self, e: impl Into<Option<E>>, id: i64, epoch: i16) {
        let answer = Answer::ProducerId {
            code: code(e),
            new: Identity { id, epoch },
        };
        self.prepare(|r| matches!(r, Request::InitProducerId { .. }), answer);
    }

    /// For a request that adds exactly these partitions.
    fn prepare_add_partitions(&mut self, answers: &[(TopicPartition, Option<E>)]) {
        let codes: Vec<_> = answers.iter().map(|(p, e)| (p.clone(), code(*e))).collect();
        let of: BTreeSet<_> = answers.iter().map(|(p, _)| p.clone()).collect();
        self.prepare(
            move |r| match r {
                Request::AddPartitions { partitions, .. } => {
                    partitions.iter().cloned().collect::<BTreeSet<_>>() == of
                }
                _ => false,
            },
            Answer::Partitions(codes),
        );
    }

    fn prepare_add_offsets(&mut self, e: impl Into<Option<E>>) {
        let answer = Answer::Code(code(e));
        self.prepare(|r| matches!(r, Request::AddOffsets { .. }), answer);
    }

    fn prepare_commit_offsets(&mut self, answers: &[(TopicPartition, Option<E>)]) {
        let codes = answers.iter().map(|(p, e)| (p.clone(), code(*e))).collect();
        self.prepare(
            |r| matches!(r, Request::CommitOffsets { .. }),
            Answer::Partitions(codes),
        );
    }

    /// `next` is what a broker with version 2 of transactions says.
    fn prepare_end(&mut self, is_commit: bool, e: impl Into<Option<E>>, next: Option<Identity>) {
        let answer = Answer::Ended {
            code: code(e),
            next,
        };
        self.prepare(
            move |r| matches!(r, Request::End { commit, .. } if *commit == is_commit),
            answer,
        );
    }

    /// The next request with a batch for this partition gets this answer for it, and success for all others.
    fn prepare_produce(&mut self, tp: &TopicPartition, answer: PartitionProduceResponse) {
        let reply = Reply::Answer(response(&[(tp.clone(), answer)]));
        let tp = tp.clone();
        self.produce
            .push_back((Box::new(move |w| w.batch(&tp).is_some()), reply));
    }

    /// The oldest request with batches gets an answer now.
    fn respond(&mut self, answers: &[(TopicPartition, PartitionProduceResponse)]) {
        self.reply(Reply::Answer(response(answers)));
    }

    fn reply(&mut self, reply: Reply) {
        self.reply_to(0, reply);
    }

    /// Answers one of the requests with batches. 0 is the oldest one.
    fn reply_to(&mut self, i: usize, reply: Reply) {
        let wire = self.in_flight.remove(i).expect("a request is on its way");
        self.sender.reply(wire.id, reply, self.now);
    }

    /// All connections to a broker break.
    fn disconnect(&mut self, broker: i32) {
        let all = self.in_flight.drain(..);
        let (lost, rest): (VecDeque<Wire>, _) = all.partition(|w| w.broker == broker);
        self.in_flight = rest;
        for wire in lost {
            let reply = Reply::Lost(Error::Closed);
            self.sender.reply(wire.id, reply, self.now);
        }
    }

    // Steps.

    /// Sends what is ready, and answers what there are answers for.
    fn run_once(&mut self) {
        let (now, away) = (self.now, self.away.clone());
        let mut is_usable = |broker: i32| match away.get(&broker) {
            Some(at) if *at > now => Err(Some(*at)),
            _ => Ok(()),
        };
        let mut step = self.sender.poll(now, &mut is_usable);
        self.stale.append(&mut step.stale.clone());
        for request in std::mem::take(&mut step.produce) {
            let ids = &self.topic_ids;
            let id = |topic: &str| ids.get(topic).copied().unwrap_or_default();
            let body = self.sender.body(request, self.version, id);
            let wire = self.read(request.id, request.broker, body.concat());
            let fits = |(matches, _): &(Matches<Wire>, Reply)| matches(&wire);
            match self.produce.iter().position(fits) {
                Some(i) => {
                    let (_, reply) = self.produce.remove(i).expect("it is there");
                    self.sender.reply(wire.id, reply, now);
                }
                None => self.in_flight.push_back(wire),
            }
        }
        self.step = step;
        let can_bump = self.can_bump;
        self.sender
            .txn
            .iter_mut()
            .for_each(|t| t.coordinator_is_ready(can_bump));
        if let Some(call) = self.sender.next_call() {
            let (request, pause) = (call.request.clone(), call.backoff);
            if call.is_retry {
                self.now += pause;
            }
            if let Some(by) = author(&request) {
                assert_eq!(by, self.txn().identity, "{request:?}");
            }
            self.asked.push(request.clone());
            if let Some(i) = self.calls.iter().position(|(matches, _)| matches(&request)) {
                let (_, answer) = self.calls.remove(i).expect("it is there");
                self.sender.answer(answer, self.now);
            }
        }
    }

    fn run_until(&mut self, mut done: impl FnMut(&mut Self) -> bool) {
        for _ in 0..1000 {
            if done(self) {
                return;
            }
            self.run_once();
        }
        panic!("it does not happen");
    }

    /// Runs until the call has a result, and returns that.
    fn finish(&mut self, call: &Promise) -> Result<()> {
        self.run_until(|_| call.get().is_some());
        call.take().expect("it is there")
    }

    /// Reads a request with the decoder of somebody else.
    fn read(&self, id: u64, broker: i32, body: Vec<u8>) -> Wire {
        let mut body = BytesMut::from(&body[..]).freeze();
        let request = ProduceRequest::decode(&mut body, self.version).unwrap();
        assert!(body.is_empty(), "{} bytes too many", body.len());
        let mut all = Vec::new();
        for t in request.topic_data {
            let by_id = self.topic_ids.iter().find(|(_, id)| **id == t.topic_id);
            let topic: Arc<str> = match by_id {
                Some((name, _)) if self.version >= 13 => name.clone(),
                _ => t.name.as_str().into(),
            };
            for p in t.partition_data {
                let data = p.records.expect("there are records");
                let sequence = i32::from_be_bytes(data[53..57].try_into().unwrap());
                let size = data.len();
                let mut batches = batches(data).unwrap();
                assert_eq!(batches.len(), 1, "a broker takes only one batch");
                let records = batches.remove(0);
                all.push(Arrived {
                    size,
                    partition: (topic.clone(), p.index),
                    by: Identity {
                        id: records.producer_id,
                        epoch: records.producer_epoch,
                    },
                    sequence,
                    records,
                });
            }
        }
        Wire {
            id,
            broker,
            transactional_id: request.transactional_id.map(|id| id.to_string()),
            acks: request.acks,
            batches: all,
        }
    }
}

/// The result of a record, if there is one.
fn result(sent: &mut Sent) -> Option<Result<RecordMetadata>> {
    sent.now_or_never()
}

/// The error of a record that has failed.
fn error(sent: &mut Sent) -> Error {
    result(sent)
        .expect("it has a result")
        .expect_err("it has failed")
}

fn offset(sent: &mut Sent) -> Option<i64> {
    result(sent)
        .expect("it has a result")
        .expect("it is written")
        .offset
}
