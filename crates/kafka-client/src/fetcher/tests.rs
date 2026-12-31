//! Most of these come from Apache Kafka 4.1.1 (`LICENSE-kafka` and `NOTICE-kafka` in `tests/java`), others are ours. They need no
//! network: the plan says what it would ask, and gets an answer.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use kafka_protocol::error::ResponseError as E;
use kafka_protocol::messages::fetch_response::{
    AbortedTransaction, FetchableTopicResponse, LeaderIdAndEpoch, NodeEndpoint, PartitionData,
};
use kafka_protocol::messages::offset_for_leader_epoch_response::{
    EpochEndOffset, OffsetForLeaderTopicResult,
};
use kafka_protocol::messages::{FetchRequest, FetchResponse, OffsetForLeaderEpochResponse};
use parking_lot::Mutex;
use tokio::time::Instant;
use uuid::Uuid;

use super::plan::{Check, Cluster, Hints, Known, Leader, NEWEST, Plan, Reader, SLOTS, Todo};
use super::session::{Asked, Refused, Session};
use super::{FetchConfig, Fetched, IsolationLevel, Key, Position};
use crate::compression::KafkaCompression;
use crate::records::{BatchBuilder, Stamp};
use crate::{Error, Result};

#[derive(Default, Clone)]
struct Fake {
    parts: BTreeMap<Key, Known>,
    online: BTreeSet<i32>,
}

impl Cluster for Mutex<Fake> {
    fn partition(&self, topic: &str, partition: i32) -> Option<Known> {
        self.lock().parts.get(&(topic.into(), partition)).copied()
    }

    fn is_online(&self, broker: i32, _: &str, _: i32) -> bool {
        self.lock().online.contains(&broker)
    }
}

fn key(p: i32) -> Key {
    ("t".into(), p)
}

fn id(n: u128) -> Uuid {
    Uuid::from_u128(n)
}

const T: u128 = 7;
const EPOCH: i32 = 3;

/// A request that is on its way.
#[derive(Clone)]
struct Sent {
    broker: i32,
    slot: usize,
    version: i16,
    req: FetchRequest,
}

impl Sent {
    /// Partition and offset.
    fn asks(&self) -> Vec<(i32, i64)> {
        let parts = self.req.topics.iter().flat_map(|t| &t.partitions);
        parts.map(|p| (p.partition, p.fetch_offset)).collect()
    }

    fn forgets(&self) -> Vec<(Uuid, i32)> {
        let of = |t: &kafka_protocol::messages::fetch_request::ForgottenTopic| {
            let id = t.topic_id;
            t.partitions
                .iter()
                .map(move |p| (id, *p))
                .collect::<Vec<_>>()
        };
        self.req.forgotten_topics_data.iter().flat_map(of).collect()
    }

    fn is_long(&self) -> bool {
        self.req.session_epoch >= 0
    }
}

struct World {
    plan: Plan,
    cluster: Fake,
    now: Instant,
    version: i16,
}

fn config() -> FetchConfig {
    FetchConfig::default()
}

impl World {
    /// Partitions 0 to 3 of a topic, and the first of `brokers` leads all of them if there is only one.
    fn new(config: FetchConfig, brokers: i32) -> Self {
        let part = |p: i32| {
            let leader = Leader {
                broker: Some(p % brokers),
                epoch: Some(EPOCH),
            };
            let topic_id = id(T);
            (key(p), Known { leader, topic_id })
        };
        let cluster = Fake {
            parts: (0..4).map(part).collect(),
            online: (0..brokers.max(2)).collect(),
        };
        let backoff = Duration::from_millis(100);
        let age = Duration::from_secs(300);
        World {
            plan: Plan::new(config, backoff, age, Arc::new(Mutex::new(cluster.clone()))),
            cluster,
            now: Instant::now(),
            version: NEWEST,
        }
    }

    fn one() -> Self {
        World::new(config(), 1)
    }

    fn assign(&mut self, p: i32, offset: i64) {
        self.seek(p, offset.into());
    }

    fn seek(&mut self, p: i32, position: Position) {
        let paused = self.plan.is_paused(&key(p));
        self.plan.assign(key(p), position, Reader::Queue, paused);
    }

    fn learn(&mut self, f: impl FnOnce(&mut Fake)) {
        f(&mut self.cluster);
        let cluster = Arc::new(Mutex::new(self.cluster.clone()));
        self.plan.learn(cluster);
    }

    fn leader(&mut self, p: i32, broker: i32, epoch: i32) {
        self.learn(|c| {
            let known = c.parts.get_mut(&key(p)).unwrap();
            known.leader = Leader {
                broker: Some(broker),
                epoch: Some(epoch),
            };
            c.online.insert(broker);
        });
    }

    fn todo(&mut self) -> Todo {
        self.plan.todo(self.now)
    }

    /// All requests that start now.
    fn send(&mut self) -> Vec<Sent> {
        let todo = self.todo();
        self.requests(&todo)
    }

    fn requests(&mut self, todo: &Todo) -> Vec<Sent> {
        let mut sent = Vec::new();
        for &(broker, slot) in &todo.fetches {
            if let Some((req, version)) = self.plan.request(broker, slot, self.version) {
                sent.push(Sent {
                    broker,
                    slot,
                    version,
                    req,
                });
            }
        }
        sent
    }

    fn send_one(&mut self) -> Sent {
        let mut sent = self.send();
        assert_eq!(sent.len(), 1, "{:?}", asks(&sent));
        sent.remove(0)
    }

    fn respond(&mut self, sent: &Sent, session: i32, parts: Vec<PartitionData>) -> Hints {
        let topic = FetchableTopicResponse::default()
            .with_topic(crate::client::topic_name("t"))
            .with_topic_id(match sent.version {
                13.. => sent.req.topics.first().map_or(id(T), |t| t.topic_id),
                _ => Uuid::nil(),
            })
            .with_partitions(parts);
        let topics = match topic.partitions.is_empty() {
            true => vec![],
            false => vec![topic],
        };
        let resp = FetchResponse::default()
            .with_session_id(session)
            .with_responses(topics);
        self.answer(sent, Ok(resp))
    }

    fn answer(&mut self, sent: &Sent, result: Result<FetchResponse>) -> Hints {
        self.plan.answer(sent.broker, sent.slot, result, self.now)
    }

    fn take(&mut self) -> Option<(i32, Result<Fetched>)> {
        let ((_, p), item) = self.plan.take_any(self.now)?;
        Some((p, item))
    }

    /// The next chunk, which has to be there and to be good.
    fn chunk(&mut self) -> (i32, Fetched) {
        let (p, item) = self.take().expect("there is a chunk");
        (p, item.unwrap())
    }

    fn error(&mut self) -> (i32, Error) {
        let (p, item) = self.take().expect("there is an error");
        (p, item.unwrap_err())
    }

    fn later(&mut self, ms: u64) {
        self.now += Duration::from_millis(ms);
    }

    /// Checks that are due, all together.
    fn checks(&mut self) -> Vec<Check> {
        self.todo().checks.into_values().flatten().collect()
    }

    /// Everything is read up to this offset, and there is a session that waits for more.
    fn idle(&mut self, parts: &[(i32, i64)], session: i32) -> Sent {
        for (p, offset) in parts {
            self.assign(*p, *offset);
        }
        for sent in self.send() {
            let nothing = sent.asks().into_iter().map(|(p, at)| empty(p, at));
            self.respond(&sent, 0, nothing.collect());
        }
        let long = self.send_one();
        assert!(long.is_long());
        let nothing = long.asks().into_iter().map(|(p, at)| empty(p, at));
        self.respond(&long, session, nothing.collect());
        self.send_one()
    }
}

fn asks(sent: &[Sent]) -> Vec<(i32, Vec<(i32, i64)>)> {
    sent.iter().map(|s| (s.broker, s.asks())).collect()
}

/// A real fetch queue with a single broker. Consumer tests decide when its reply arrives.
pub(crate) struct ManualFetch {
    fetcher: super::Fetcher,
    sent: Option<Sent>,
}

impl ManualFetch {
    pub(crate) fn new() -> (Self, super::Queue) {
        let shared = super::Shared {
            plan: Mutex::new(World::one().plan),
            wake: Default::default(),
            closed: Default::default(),
        };
        let fetcher = super::Fetcher {
            handle: Arc::new(super::Handle(Arc::new(shared))),
        };
        let queue = fetcher.queue();
        (
            Self {
                fetcher,
                sent: None,
            },
            queue,
        )
    }

    pub(crate) fn send(&mut self) -> Vec<(i32, i64)> {
        assert!(self.sent.is_none());
        self.sent = self.fetcher.handle.with(|plan| {
            let now = Instant::now();
            let mut todo = plan.todo(now);
            // Resuming at a known epoch first asks whether the records are still there.
            if !todo.checks.is_empty() {
                assert!(todo.fetches.is_empty());
                for checks in todo.checks.into_values() {
                    let offsets = checks.iter().map(|c| end(c.key.1, EPOCH, 100)).collect();
                    plan.checked(checks, ends(offsets), now);
                }
                todo = plan.todo(now);
            }
            let mut fetches = todo.fetches.into_iter();
            let (broker, slot) = fetches.next()?;
            assert!(fetches.next().is_none());
            let (req, version) = plan.request(broker, slot, NEWEST)?;
            Some(Sent {
                broker,
                slot,
                version,
                req,
            })
        });
        self.sent.as_ref().map(Sent::asks).unwrap_or_default()
    }

    pub(crate) fn reply(&mut self, count: Result<usize, E>) {
        let sent = self.sent.take().expect("a fetch in flight");
        let parts = sent.asks().into_iter().map(|(p, start)| match count {
            Ok(n) => data(p, 100, batch(start, n, EPOCH)),
            Err(e) => empty(p, 100).with_error_code(e.code()),
        });
        let topic = FetchableTopicResponse::default()
            .with_topic_id(id(T))
            .with_partitions(parts.collect());
        let reply = FetchResponse::default().with_responses(vec![topic]);
        self.fetcher
            .handle
            .with(|plan| plan.answer(sent.broker, sent.slot, Ok(reply), Instant::now()));
    }
}

/// `count` records from `offset` on, written by a leader of this epoch.
fn batch(offset: i64, count: usize, epoch: i32) -> Bytes {
    transaction(offset, count, epoch, Stamp::NONE)
}

fn transaction(offset: i64, count: usize, epoch: i32, stamp: Stamp) -> Bytes {
    let mut b = BatchBuilder::default();
    for i in 0..count {
        let value = format!("{}", offset + i as i64);
        b.push(0, Some(b"key"), Some(value.as_bytes()));
    }
    at(
        b.finish(KafkaCompression::None, stamp).unwrap(),
        offset,
        epoch,
    )
}

fn at(data: Bytes, offset: i64, epoch: i32) -> Bytes {
    let mut data = BytesMut::from(&data[..]);
    data[..8].copy_from_slice(&offset.to_be_bytes());
    data[12..16].copy_from_slice(&epoch.to_be_bytes());
    data.freeze()
}

fn by(producer_id: i64) -> Stamp {
    Stamp {
        producer_id,
        producer_epoch: 0,
        base_sequence: 0,
        transactional: true,
    }
}

/// The end of a transaction.
fn marker(offset: i64, producer_id: i64, commits: bool) -> Bytes {
    let mut b = BatchBuilder::default();
    b.push(0, Some(&[0, 0, 0, u8::from(commits)]), Some(&[0; 6]));
    let data = b.finish(KafkaCompression::None, by(producer_id)).unwrap();
    let mut data = BytesMut::from(&at(data, offset, 0)[..]);
    data[22] |= 0x20;
    let crc = crc32c::crc32c(&data[21..]);
    data[17..21].copy_from_slice(&crc.to_be_bytes());
    data.freeze()
}

fn data(p: i32, high_watermark: i64, records: impl Into<Bytes>) -> PartitionData {
    PartitionData::default()
        .with_partition_index(p)
        .with_high_watermark(high_watermark)
        .with_last_stable_offset(high_watermark)
        .with_log_start_offset(0)
        .with_records(Some(records.into()))
}

fn empty(p: i32, high_watermark: i64) -> PartitionData {
    data(p, high_watermark, Bytes::new())
}

fn failed(p: i32, error: E) -> PartitionData {
    PartitionData::default()
        .with_partition_index(p)
        .with_error_code(error.code())
        .with_high_watermark(-1)
}

/// Offsets of the records that a reader sees.
fn offsets(chunk: &Fetched) -> Vec<i64> {
    let mut buf = Vec::new();
    let mut seen = Vec::new();
    for b in chunk.batches().unwrap() {
        for r in b.records(&mut buf).unwrap() {
            seen.push(r.unwrap().offset);
        }
    }
    seen.retain(|o| *o >= chunk.start.offset);
    seen
}

fn position(offset: i64, epoch: i32) -> Position {
    Position {
        offset,
        epoch: Some(epoch),
    }
}

fn code(e: &Error) -> E {
    e.code().unwrap_or_else(|| panic!("{e}"))
}

// What is asked and what comes of it.

/// Java: FetchRequestManagerTest.testFetchNormal, FetcherTest.testFetchNormal, FetchCollectorTest.testFetchNormal
#[test]
fn records_come_out_and_the_position_moves_on() {
    let mut w = World::one();
    w.assign(0, 0);
    let sent = w.send_one();
    assert_eq!(sent.asks(), [(0, 0)]);
    assert!(w.take().is_none());
    w.respond(&sent, 0, vec![data(0, 100, batch(1, 3, 1))]);
    let (p, chunk) = w.chunk();
    assert_eq!((p, offsets(&chunk)), (0, vec![1, 2, 3]));
    assert_eq!(chunk.next.offset, 4);
    assert_eq!(w.send_one().asks(), [(0, 4)]);
}

/// Java: FetchRequestManagerTest.testFetchWithTopicId, FetcherTest.testFetchWithTopicId, FetchRequestManagerTest.testEpochSetInFetchRequest, FetcherTest.testEpochSetInFetchRequest
#[test]
fn a_request_has_the_id_of_the_topic_and_the_epoch_of_the_leader() {
    let mut w = World::one();
    w.assign(0, 10);
    let sent = w.send_one();
    assert_eq!(sent.version, NEWEST);
    let topic = &sent.req.topics[0];
    assert_eq!(topic.topic_id, id(T));
    assert_eq!(topic.partitions[0].current_leader_epoch, EPOCH);
    assert_eq!(topic.partitions[0].partition_max_bytes, 1 << 20);
    assert_eq!(topic.partitions[0].log_start_offset, -1);
    w.respond(&sent, 0, vec![data(0, 100, batch(10, 3, 1))]);
    assert_eq!(offsets(&w.chunk().1), [10, 11, 12]);
}

/// Java: FetchRequestManagerTest.testFetchWithNoTopicId, FetcherTest.testFetchWithNoTopicId
#[test]
fn without_an_id_the_name_is_used() {
    let mut w = World::one();
    w.learn(|c| c.parts.get_mut(&key(0)).unwrap().topic_id = Uuid::nil());
    w.assign(0, 0);
    let sent = w.send_one();
    assert_eq!(sent.version, 12);
    assert_eq!(sent.req.topics[0].topic.0.as_str(), "t");
    w.respond(&sent, 0, vec![data(0, 100, batch(0, 3, 1))]);
    assert_eq!(offsets(&w.chunk().1), [0, 1, 2]);
}

/// Java: FetchRequestManagerTest.testFetchForgetTopicIdWhenUnassigned, FetcherTest.testFetchForgetTopicIdWhenUnassigned
#[test]
fn what_is_not_read_any_more_is_forgotten() {
    let mut w = World::one();
    w.learn(|c| {
        let known = c.parts[&key(0)];
        let topic_id = id(99);
        c.parts
            .insert(("bar".into(), 0), Known { topic_id, ..known });
    });
    let long = w.idle(&[(0, 5)], 1);
    assert_eq!((long.asks(), long.forgets()), (vec![], vec![]));
    w.plan.remove(&key(0), None);
    let bar: Key = ("bar".into(), 0);
    w.plan.assign(bar, 7.into(), Reader::Queue, false);
    // It is known what there is, so that the session gets it.
    let probe = w.send_one();
    w.respond(&probe, 0, vec![empty(0, 7)]);
    let short = w.send_one();
    assert!(!short.is_long());
    w.respond(&long, 1, vec![]);
    let long = w.send_one();
    assert_eq!((long.req.session_id, long.req.session_epoch), (1, 2));
    assert_eq!(long.req.topics[0].topic_id, id(99));
    assert_eq!(
        (long.asks(), long.forgets()),
        (vec![(0, 7)], vec![(id(T), 0)])
    );
}

/// Java: FetchRequestManagerTest.testFetchForgetTopicIdWhenReplaced, FetcherTest.testFetchForgetTopicIdWhenReplaced
#[test]
fn a_topic_that_was_created_again_replaces_the_old_one() {
    let mut w = World::one();
    let long = w.idle(&[(0, 5)], 1);
    w.learn(|c| c.parts.get_mut(&key(0)).unwrap().topic_id = id(8));
    w.respond(&long, 1, vec![]);
    let sent = w.send();
    let long = sent.iter().find(|s| s.is_long()).unwrap();
    assert_eq!(long.req.topics[0].topic_id, id(8));
    assert_eq!(
        (long.asks(), long.forgets()),
        (vec![(0, 5)], vec![(id(T), 0)])
    );
}

/// Java: FetchRequestManagerTest.testFetchTopicIdUpgradeDowngrade, FetcherTest.testFetchTopicIdUpgradeDowngrade
#[test]
fn topics_can_get_ids_and_lose_them() {
    let mut w = World::one();
    let set = |w: &mut World, n| {
        w.learn(|c| c.parts.get_mut(&key(0)).unwrap().topic_id = id(n));
    };
    set(&mut w, 0);
    let mut long = w.idle(&[(0, 5)], 1);
    assert_eq!(long.version, 12);
    for (n, version) in [(T, NEWEST), (0, 12)] {
        set(&mut w, n);
        let nothing = match long.req.session_epoch {
            0 => vec![empty(0, 5)],
            _ => vec![],
        };
        w.respond(&long, 1, nothing);
        long = w.send_one();
        assert_eq!(long.version, version);
        assert_eq!(long.asks(), [(0, 5)]);
        // The broker does not mix them in a session, and says so. Then there is a new one.
        let error = E::FetchSessionTopicIdError.code();
        let resp = FetchResponse::default().with_error_code(error);
        w.answer(&long, Ok(resp));
        long = w.send_one();
        assert_eq!((long.version, long.req.session_epoch), (version, 0));
        assert_eq!((long.asks(), long.forgets()), (vec![(0, 5)], vec![]));
    }
}

/// Java: KafkaConsumerTest.fetchResponseWithUnexpectedPartitionIsIgnored
#[test]
fn an_unexpected_partition_invalidates_the_whole_fetch() {
    for version in [11, NEWEST] {
        let mut w = World::one();
        w.version = version;
        w.assign(0, 0);
        let sent = w.send_one();
        assert_eq!(sent.asks(), [(0, 0)]);
        let good = data(0, 1, batch(0, 1, EPOCH));
        let extra = data(1, 10, batch(0, 10, EPOCH));
        w.respond(&sent, 0, vec![good.clone(), extra]);
        assert!(w.take().is_none());
        w.later(100);
        let retry = w.send_one();
        assert_eq!(retry.asks(), [(0, 0)]);
        w.respond(&retry, 0, vec![good]);
        assert_eq!(offsets(&w.chunk().1), [0]);
        assert!(w.take().is_none());
    }
}

/// Java: FetchRequestManagerTest.testConsumingViaIncrementalFetchRequests, FetcherTest.testConsumingViaIncrementalFetchRequests, FetcherTest.testFetcherSessionEpochUpdate
#[test]
fn a_session_only_hears_what_is_new() {
    let mut w = World::one();
    let mut long = w.idle(&[(0, 0), (1, 1)], 123);
    let mut epoch = 1;
    for offset in 0..5 {
        for has_records in [false, true] {
            assert_eq!(long.req.session_id, 123);
            assert_eq!(long.req.session_epoch, epoch);
            epoch += 1;
            if !has_records {
                w.respond(&long, 123, vec![]);
                assert!(w.take().is_none());
                long = w.send_one();
                assert_eq!(long.asks(), []);
                continue;
            }
            w.respond(&long, 123, vec![data(0, offset + 1, batch(offset, 1, 1))]);
            assert_eq!(offsets(&w.chunk().1), [offset]);
            long = w.send_one();
            assert_eq!(long.asks(), [(0, offset + 1)]);
        }
    }
}

/// Java: FetchRequestManagerTest.testFetcherCloseClosesFetchSessionsInBroker, FetcherTest.testFetcherCloseClosesFetchSessionsInBroker
#[test]
fn sessions_are_closed_at_the_end() {
    let mut w = World::one();
    w.assign(1, 0);
    assert_eq!(w.plan.close(), []);
    w.idle(&[(0, 5)], 123);
    let closing = w.plan.close();
    let [(0, req)] = &closing[..] else {
        panic!("{closing:?}")
    };
    assert_eq!((req.session_id, req.session_epoch), (123, -1));
    assert_eq!(req.topics, []);
}

/// Java: FetchRequestManagerTest.testFetchNonContinuousRecords, FetcherTest.testFetchNonContinuousRecords, FetchRequestManagerTest.testUpdatePositionOnEmptyBatch, FetcherTest.testUpdatePositionOnEmptyBatch, FetchRequestManagerTest.testUpdatePositionWithLastRecordMissingFromBatch, FetcherTest.testUpdatePositionWithLastRecordMissingFromBatch
#[test]
fn compaction_leaves_gaps() {
    let mut w = World::one();
    w.assign(0, 0);
    let sent = w.send_one();
    // Batches keep their last offset, even if they have lost the last record, or all of them.
    let mut records = BytesMut::new();
    for (offset, count, last) in [(15, 1, 0), (20, 2, 5), (30, 0, 2)] {
        let mut b = BytesMut::from(&batch(offset, count.max(1), 1)[..]);
        if count == 0 {
            b.truncate(61);
            b[8..12].copy_from_slice(&49i32.to_be_bytes());
            b[57..61].copy_from_slice(&0i32.to_be_bytes());
        }
        b[23..27].copy_from_slice(&i32::to_be_bytes(last));
        let crc = crc32c::crc32c(&b[21..]);
        b[17..21].copy_from_slice(&crc.to_be_bytes());
        records.extend_from_slice(&b);
    }
    w.respond(&sent, 0, vec![data(0, 100, records)]);
    let (_, chunk) = w.chunk();
    assert_eq!(offsets(&chunk), [15, 20, 21]);
    assert_eq!(chunk.next.offset, 33);
    assert_eq!(w.send_one().asks(), [(0, 33)]);
}

/// Java: FetchRequestManagerTest.testFetchRequestInternalError, FetcherTest.testFetchRequestInternalError
#[test]
fn half_a_batch_is_an_error() {
    let mut w = World::one();
    w.assign(0, 0);
    let sent = w.send_one();
    w.respond(&sent, 0, vec![data(0, 100, vec![0; 11])]);
    let (_, e) = w.error();
    assert!(e.to_string().contains("failed to make progress"), "{e}");
    // Nobody can go on here, except by going somewhere else.
    assert_eq!(asks(&w.send()), []);
    w.assign(0, 20);
    assert_eq!(w.send_one().asks(), [(0, 20)]);
}

/// A broker that sends the same again and again must not make us read it forever.
#[test]
fn records_from_before_the_position_are_an_error() {
    let mut w = World::one();
    w.assign(0, 10);
    let sent = w.send_one();
    w.respond(&sent, 0, vec![data(0, 100, batch(5, 5, 1))]);
    assert!(matches!(w.error().1, Error::Protocol(_)));
}

/// Java: FetchCollectorTest.testFetchWithCorruptMessage
#[test]
fn a_wrong_checksum_is_an_error_unless_nobody_looks() {
    for check_crcs in [true, false] {
        let config = FetchConfig {
            check_crcs,
            ..config()
        };
        let mut w = World::new(config, 1);
        w.assign(0, 0);
        let sent = w.send_one();
        let mut records = BytesMut::from(&batch(0, 1, 1)[..]);
        records[17] ^= 1;
        w.respond(&sent, 0, vec![data(0, 100, records)]);
        assert_eq!(w.chunk().1.batches().is_ok(), !check_crcs);
    }
}

/// Java: FetchRequestManagerTest.testLeaderEpochInConsumerRecord, FetcherTest.testLeaderEpochInConsumerRecord, FetchRequestManagerTest.testMissingLeaderEpochInRecords, FetcherTest.testMissingLeaderEpochInRecords, FetchRequestManagerTest.testSubscriptionPositionUpdatedWithEpoch, FetcherTest.testSubscriptionPositionUpdatedWithEpoch
#[test]
fn the_epoch_of_each_batch_is_known() {
    let mut w = World::one();
    w.assign(0, 0);
    let sent = w.send_one();
    let mut records = BytesMut::new();
    for (n, epoch) in [(0, 1), (1, 2), (2, 15), (3, -1)] {
        records.extend_from_slice(&batch(n * 2, 2, epoch));
    }
    w.respond(&sent, 0, vec![data(0, 100, records)]);
    let (_, chunk) = w.chunk();
    let epochs = chunk.batches().unwrap();
    let epochs: Vec<_> = epochs.iter().map(|b| b.leader_epoch).collect();
    assert_eq!(epochs, [Some(1), Some(2), Some(15), None]);
    assert_eq!(chunk.next, Position::from(8));
    let sent = w.send_one();
    w.respond(&sent, 0, vec![data(0, 100, batch(8, 1, 16))]);
    assert_eq!(w.chunk().1.next, position(9, 16));
}

/// Java: FetchRequestManagerTest.testHeaders, FetcherTest.testHeaders
#[test]
fn headers_come_along() {
    let mut w = World::one();
    w.assign(0, 1);
    let sent = w.send_one();
    let mut b = BatchBuilder::default();
    for headers in [&[][..], &["headerValue"], &["headerValue", "headerValue2"]] {
        let mut all = crate::records::Headers::new();
        for value in headers {
            all.append("headerKey", value);
        }
        b.push_with(0, Some(b"key"), Some(b"value"), all.as_ref());
    }
    let records = b.finish(KafkaCompression::None, Stamp::NONE).unwrap();
    w.respond(&sent, 0, vec![data(0, 100, at(records, 1, 1))]);
    let (_, chunk) = w.chunk();
    let mut buf = Vec::new();
    let batches = chunk.batches().unwrap();
    let last = batches[0].records(&mut buf).unwrap().map(|r| {
        let last = r.unwrap().headers.last("headerKey").flatten();
        last.map(|v| String::from_utf8(v.to_vec()).unwrap())
    });
    let last: Vec<_> = last.collect();
    let want = [
        None,
        Some("headerValue".into()),
        Some("headerValue2".into()),
    ];
    assert_eq!(last, want);
}

/// Java: FetchRequestTest.testForgottenTopics, FetchRequestTest.testToReplaceWithDifferentVersions
#[test]
fn an_old_broker_is_not_told_that_a_topic_was_replaced() {
    for version in [12, 13] {
        let mut w = World::one();
        w.version = version;
        let long = w.idle(&[(0, 5), (1, 5)], 1);
        assert_eq!(long.version, version);
        w.learn(|c| c.parts.get_mut(&key(0)).unwrap().topic_id = id(8));
        w.plan.remove(&key(1), None);
        w.respond(&long, 1, vec![]);
        let long = w.send_one();
        assert_eq!(long.asks(), [(0, 5)]);
        let forgets = match version {
            12 => vec![(Uuid::nil(), 1)],
            _ => vec![(id(T), 1), (id(T), 0)],
        };
        assert_eq!(long.forgets(), forgets);
        let name = long.req.forgotten_topics_data[0].topic.0.as_str();
        assert_eq!(name, if version == 12 { "t" } else { "" });
    }
}

// Transactions.

fn read_transactions(
    isolation_level: IsolationLevel,
    records: &[Bytes],
    aborted: &[(i64, i64)],
) -> Fetched {
    let mut w = World::new(
        FetchConfig {
            isolation_level,
            ..config()
        },
        1,
    );
    w.assign(0, 0);
    let sent = w.send_one();
    assert_eq!(sent.req.isolation_level, isolation_level as i8);
    let aborted = aborted.iter().map(|(id, first)| {
        AbortedTransaction::default()
            .with_producer_id((*id).into())
            .with_first_offset(*first)
    });
    let data = data(0, 100, records.concat()).with_aborted_transactions(Some(aborted.collect()));
    w.respond(&sent, 0, vec![data]);
    w.chunk().1
}

/// Java: FetchRequestManagerTest.testSkippingAbortedTransactions, FetcherTest.testSkippingAbortedTransactions, FetchRequestManagerTest.testConsumerPositionUpdatedWhenSkippingAbortedTransactions, FetcherTest.testConsumerPositionUpdatedWhenSkippingAbortedTransactions, FetchCollectorTest.testReadCommittedWithAbortedTransaction
#[test]
fn a_chunk_without_committed_records_still_moves_the_position() {
    let records = [transaction(0, 2, 0, by(1)), marker(2, 1, false)];
    let chunk = read_transactions(IsolationLevel::ReadCommitted, &records, &[(1, 0)]);
    assert!(offsets(&chunk).is_empty());
    assert_eq!(chunk.next.offset, 3);
}

/// Java: FetchRequestManagerTest.testReturnCommittedTransactions, FetcherTest.testReturnCommittedTransactions, FetchRequestManagerTest.testFetcherIgnoresControlRecords, FetcherTest.testFetcherIgnoresControlRecords
#[test]
fn committed_records_come_without_the_marker() {
    let records = [transaction(0, 2, 0, by(1)), marker(2, 1, true)];
    for level in [
        IsolationLevel::ReadCommitted,
        IsolationLevel::ReadUncommitted,
    ] {
        let chunk = read_transactions(level, &records, &[]);
        assert_eq!(offsets(&chunk), [0, 1]);
        assert_eq!(chunk.next.offset, 3);
    }
}

/// Java: FetchRequestManagerTest.testReadCommittedWithCommittedAndAbortedTransactions, FetcherTest.testReadCommittedWithCommittedAndAbortedTransactions
#[test]
fn transactions_can_overlap() {
    let records = [
        transaction(0, 2, 0, by(1)),
        transaction(2, 1, 0, by(2)),
        marker(3, 1, true),
        transaction(4, 1, 0, by(2)),
        marker(5, 2, false),
        transaction(6, 1, 0, by(1)),
        transaction(7, 1, 0, by(2)),
        transaction(8, 1, 0, by(1)),
        marker(9, 1, false),
        marker(10, 2, true),
    ];
    let aborted = [(2, 2), (1, 6)];
    let chunk = read_transactions(IsolationLevel::ReadCommitted, &records, &aborted);
    assert_eq!(offsets(&chunk), [0, 1, 7]);
}

/// Java: FetchRequestManagerTest.testMultipleAbortMarkers, FetcherTest.testMultipleAbortMarkers
#[test]
fn a_second_abort_marker_does_nothing() {
    let records = [
        transaction(0, 2, 0, by(1)),
        marker(2, 1, false),
        marker(3, 1, false),
        transaction(4, 2, 0, by(1)),
        marker(6, 1, true),
    ];
    let chunk = read_transactions(IsolationLevel::ReadCommitted, &records, &[(1, 0)]);
    assert_eq!(offsets(&chunk), [4, 5]);
}

/// Java: FetchRequestManagerTest.testReadCommittedAbortMarkerWithNoData, FetcherTest.testReadCommittedAbortMarkerWithNoData, FetchRequestManagerTest.testReadCommittedWithCompactedTopic, FetcherTest.testReadCommittedWithCompactedTopic
#[test]
fn compaction_can_leave_only_the_marker() {
    let records = [
        marker(5, 1, false),
        transaction(6, 3, 0, by(1)),
        marker(9, 1, true),
    ];
    let chunk = read_transactions(IsolationLevel::ReadCommitted, &records, &[(1, 0)]);
    assert_eq!(offsets(&chunk), [6, 7, 8]);
}

/// Java: FetchRequestManagerTest.testReturnAbortedTransactionsInUncommittedMode, FetcherTest.testReturnAbortedTransactionsInUncommittedMode
#[test]
fn without_read_committed_aborted_records_come_as_well() {
    let records = [transaction(0, 2, 0, by(1)), marker(2, 1, false)];
    let chunk = read_transactions(IsolationLevel::ReadUncommitted, &records, &[(1, 0)]);
    assert_eq!(offsets(&chunk), [0, 1]);
}

// Errors.

/// Java: FetchRequestManagerTest.testHandleFetchResponseError, FetcherTest.testHandleFetchResponseError, FetchRequestManagerTest.testFetchError, FetcherTest.testFetchError, FetchCollectorTest.testFetchWithMetadataRefreshErrors, FetchCollectorTest.testFetchWithUnknownLeaderEpoch, FetchCollectorTest.testFetchWithUnknownServerError, FetchCollectorTest.testErrorInInitialize
#[test]
fn errors_that_pass_are_tried_again() {
    let errors = [
        (E::NotLeaderOrFollower, true),
        (E::ReplicaNotAvailable, true),
        (E::KafkaStorageError, true),
        (E::OffsetNotAvailable, true),
        (E::UnknownTopicOrPartition, true),
        (E::UnknownTopicId, true),
        (E::InconsistentTopicId, true),
        (E::FencedLeaderEpoch, true),
        (E::UnknownLeaderEpoch, false),
        (E::UnknownServerError, false),
    ];
    for (error, refresh) in errors {
        let mut w = World::one();
        w.assign(0, 0);
        let sent = w.send_one();
        w.respond(&sent, 0, vec![failed(0, error)]);
        assert!(w.take().is_none());
        let todo = w.todo();
        assert_eq!(todo.refresh.contains("t"), refresh, "{error:?}");
        // Not again and again.
        assert_eq!(todo.fetches, []);
        assert_eq!(todo.wake_at, Some(w.now + Duration::from_millis(100)));
        w.later(100);
        assert_eq!(w.send_one().asks(), [(0, 0)]);
    }
}

/// Java: FetchRequestManagerTest.testFetchSessionIdError
#[test]
fn a_session_that_the_broker_does_not_know_begins_again() {
    let errors = [
        (E::FetchSessionIdNotFound, 0, false),
        (E::InvalidFetchSessionEpoch, 123, false),
        (E::FetchSessionTopicIdError, 123, true),
    ];
    for (error, session, refresh) in errors {
        let mut w = World::one();
        let long = w.idle(&[(0, 5), (1, 6)], 123);
        let resp = FetchResponse::default().with_error_code(error.code());
        w.answer(&long, Ok(resp));
        assert!(w.take().is_none());
        let todo = w.todo();
        assert_eq!(todo.refresh.contains("t"), refresh);
        let [long] = &w.requests(&todo)[..] else {
            panic!("one request")
        };
        assert_eq!((long.req.session_id, long.req.session_epoch), (session, 0));
        assert_eq!(long.asks(), [(0, 5), (1, 6)]);
    }
}

/// Java: FetchRequestManagerTest.testCorruptMessageError, FetcherTest.testCorruptMessageError, FetchCollectorTest.testFetchWithTopicAuthorizationFailed, FetchCollectorTest.testFetchWithOtherErrors
#[test]
fn other_errors_come_out_each_time() {
    for error in [
        E::TopicAuthorizationFailed,
        E::CorruptMessage,
        E::InvalidRequest,
    ] {
        let mut w = World::one();
        w.assign(0, 0);
        for _ in 0..3 {
            let sent = w.send_one();
            w.respond(&sent, 0, vec![failed(0, error)]);
            // Nobody has taken it yet.
            assert_eq!(asks(&w.send()), []);
            assert_eq!(code(&w.error().1), error);
            assert_eq!(asks(&w.send()), []);
            w.later(100);
        }
        let sent = w.send_one();
        w.respond(&sent, 0, vec![data(0, 100, batch(0, 1, 1))]);
        assert_eq!(offsets(&w.chunk().1), [0]);
    }
}

/// Java: FetchRequestManagerTest.testFetchOffsetOutOfRange, FetcherTest.testFetchOffsetOutOfRange, FetchRequestManagerTest.testFetchOffsetOutOfRangeException, FetcherTest.testFetchOffsetOutOfRangeException, FetchCollectorTest.testFetchWithOffsetOutOfRange
#[test]
fn the_reader_decides_what_to_do_when_the_offset_is_out_of_range() {
    let mut w = World::one();
    w.assign(0, 5);
    let sent = w.send_one();
    w.respond(&sent, 0, vec![failed(0, E::OffsetOutOfRange)]);
    let (p, e) = w.error();
    assert!(matches!(e, Error::OffsetOutOfRange { offset: 5 }) && p == 0);
    w.later(10_000);
    assert_eq!(asks(&w.send()), []);
    w.assign(0, 7);
    assert_eq!(w.send_one().asks(), [(0, 7)]);
}

/// Java: FetchRequestManagerTest.testStaleOutOfRangeError, FetcherTest.testStaleOutOfRangeError, FetchRequestManagerTest.testFetchedRecordsAfterSeek, FetcherTest.testFetchedRecordsAfterSeek, FetchRequestManagerTest.testSeekBeforeException, FetcherTest.testSeekBeforeException, FetchCollectorTest.testCollectFetchInitializationOffsetOutOfRangeErrorWithNullPosition
#[test]
fn an_error_from_before_a_seek_does_not_count() {
    // It is on its way.
    let mut w = World::one();
    w.assign(0, 0);
    let sent = w.send_one();
    w.assign(0, 1);
    w.respond(&sent, 0, vec![failed(0, E::OffsetOutOfRange)]);
    assert!(w.take().is_none());
    assert_eq!(w.send_one().asks(), [(0, 1)]);
    // It is here, and nobody has seen it.
    let mut w = World::one();
    w.assign(0, 0);
    let sent = w.send_one();
    w.respond(&sent, 0, vec![failed(0, E::OffsetOutOfRange)]);
    w.assign(0, 2);
    assert!(w.take().is_none());
    assert_eq!(w.send_one().asks(), [(0, 2)]);
    // The partition is gone.
    let mut w = World::one();
    w.assign(0, 0);
    let sent = w.send_one();
    w.plan.remove(&key(0), None);
    w.respond(&sent, 0, vec![failed(0, E::OffsetOutOfRange)]);
    assert!(w.take().is_none());
}

/// Java: FetchRequestManagerTest.testFetchPositionAfterException, FetcherTest.testFetchPositionAfterException, FetchRequestManagerTest.testCompletedFetchRemoval, FetcherTest.testCompletedFetchRemoval
#[test]
fn an_error_of_one_partition_takes_nothing_from_the_others() {
    let mut w = World::one();
    (0..4).for_each(|p| w.assign(p, 1));
    let sent = w.send_one();
    w.respond(
        &sent,
        0,
        vec![
            data(1, 100, batch(1, 3, 1)),
            failed(0, E::OffsetOutOfRange),
            data(2, 100, batch(4, 2, 1)),
            data(3, 100, vec![0; 20]),
        ],
    );
    let (p, chunk) = w.chunk();
    assert_eq!((p, offsets(&chunk)), (1, vec![1, 2, 3]));
    let (p, e) = w.error();
    assert!(matches!(e, Error::OffsetOutOfRange { offset: 1 }) && p == 0);
    let (p, chunk) = w.chunk();
    assert_eq!((p, offsets(&chunk)), (2, vec![4, 5]));
    assert!(matches!(w.error(), (3, Error::Protocol(_))));
    let next: BTreeSet<_> = w.send().iter().flat_map(Sent::asks).collect();
    assert_eq!(next, BTreeSet::from([(1, 4), (2, 6)]));
}

/// Java: FetchRequestManagerTest.testFetchDisconnected, FetcherTest.testFetchDisconnected, FetchRequestManagerTest.testFetchSkipsBlackedOutNodes, FetcherTest.testFetchSkipsBlackedOutNodes
#[test]
fn after_a_lost_connection_the_same_is_asked_again() {
    let mut w = World::one();
    w.assign(0, 0);
    let sent = w.send_one();
    w.answer(&sent, Err(Error::Closed));
    assert!(w.take().is_none());
    let todo = w.todo();
    assert!(todo.refresh.contains("t") && todo.fetches.is_empty());
    let mut waits = Vec::new();
    for _ in 0..5 {
        let at = w.todo().wake_at.unwrap();
        waits.push((at - w.now).as_millis());
        w.now = at;
        let sent = w.send_one();
        assert_eq!(sent.asks(), [(0, 0)]);
        w.answer(&sent, Err(Error::Closed));
    }
    assert_eq!(waits, [100, 200, 400, 800, 800]);
}

/// Java: FetchRequestManagerTest.testWhenFetchResponseReturnsALeaderShipChangeErrorButNoNewLeaderInformation, FetcherTest.testWhenFetchResponseReturnsALeaderShipChangeErrorButNoNewLeaderInformation, FetchRequestManagerTest.testWhenFetchResponseReturnsALeaderShipChangeErrorAndNewLeaderInformation, FetcherTest.testWhenFetchResponseReturnsALeaderShipChangeErrorAndNewLeaderInformation
#[test]
fn an_answer_can_name_the_new_leader() {
    for error in [E::NotLeaderOrFollower, E::FencedLeaderEpoch] {
        for named in [false, true] {
            let mut w = World::one();
            w.assign(0, 0);
            w.assign(1, 0);
            // Both are read from a follower.
            let sent = w.send_one();
            let near = |p| empty(p, 100).with_preferred_read_replica(1.into());
            w.respond(&sent, 0, vec![near(0), near(1)]);
            let sent = w.send();
            assert!(sent.iter().all(|s| s.broker == 1));
            let ok = |w: &mut World, s: &Sent, bad: Option<PartitionData>| {
                let good = |(p, at)| data(p, 100, batch(at, 2, EPOCH));
                let of = s.asks().into_iter().map(|(p, at)| match (&bad, p) {
                    (Some(bad), 0) => bad.clone(),
                    _ => good((p, at)),
                });
                w.respond(s, 0, of.collect())
            };
            let mut bad = failed(0, error);
            if named {
                bad = bad.with_current_leader(
                    LeaderIdAndEpoch::default()
                        .with_leader_id(999.into())
                        .with_leader_epoch(EPOCH + 100),
                );
            }
            let mut hints = Vec::new();
            for s in &sent {
                hints.extend(ok(&mut w, s, Some(bad.clone())).leaders);
            }
            assert_eq!(w.chunk().0, 1);
            assert!(w.take().is_none());
            assert!(w.plan.todo(w.now).refresh.contains("t"));
            // The other one stays with the follower.
            w.later(100);
            if named {
                assert_eq!(hints, [("t".into(), 0, 999, EPOCH + 100)]);
                w.leader(0, 999, EPOCH + 100);
            } else {
                assert_eq!(hints, []);
            }
            let leader = if named { 999 } else { 0 };
            let next: BTreeSet<_> = asks(&w.send()).into_iter().collect();
            assert!(next.contains(&(leader, vec![(0, 0)])), "{next:?}");
        }
    }
}

/// What a named leader is called comes with it.
#[test]
fn the_address_of_a_new_leader_comes_with_the_answer() {
    let mut w = World::one();
    w.assign(0, 0);
    let sent = w.send_one();
    let leader = LeaderIdAndEpoch::default()
        .with_leader_id(5.into())
        .with_leader_epoch(9);
    let node = NodeEndpoint::default().with_node_id(5.into());
    let topic = FetchableTopicResponse::default()
        .with_topic_id(id(T))
        .with_partitions(vec![
            failed(0, E::NotLeaderOrFollower).with_current_leader(leader),
        ]);
    let resp = FetchResponse::default()
        .with_responses(vec![topic])
        .with_node_endpoints(vec![node.clone()]);
    assert_eq!(w.answer(&sent, Ok(resp)).nodes, [node]);
}

// Followers.

fn near(w: &mut World, broker: i32) -> Sent {
    w.assign(0, 0);
    let sent = w.send_one();
    assert_eq!(sent.broker, 0);
    let moved = empty(0, 100).with_preferred_read_replica(broker.into());
    w.respond(&sent, 0, vec![moved]);
    assert!(w.take().is_none());
    w.send_one()
}

/// Java: FetchRequestManagerTest.testPreferredReadReplica, FetcherTest.testPreferredReadReplica, FetchCollectorTest.testFetchWithReadReplica
#[test]
fn the_leader_can_send_us_to_a_follower() {
    let rack = FetchConfig {
        client_rack: "here".into(),
        ..config()
    };
    let mut w = World::new(rack, 1);
    let sent = near(&mut w, 1);
    assert_eq!((sent.broker, sent.asks()), (1, vec![(0, 0)]));
    assert_eq!(sent.req.rack_id.as_str(), "here");
    w.respond(&sent, 0, vec![data(0, 100, batch(0, 3, 1))]);
    assert_eq!(offsets(&w.chunk().1), [0, 1, 2]);
    assert_eq!(w.send_one().broker, 1);
    // Nobody knows broker 9.
    let mut w = World::one();
    w.assign(0, 0);
    let sent = w.send_one();
    let moved = empty(0, 100).with_preferred_read_replica(9.into());
    w.respond(&sent, 0, vec![moved]);
    assert!(w.todo().refresh.contains("t"));
    w.later(100);
    assert_eq!(w.send_one().broker, 0);
}

/// Java: SubscriptionStateTest.testPreferredReadReplicaLease
#[test]
fn from_time_to_time_the_leader_is_asked_again() {
    let mut w = World::one();
    let mut sent = near(&mut w, 1);
    for (at, ms) in [(0, 299_999), (1, 1), (2, 1)] {
        assert_eq!(sent.broker, 1);
        w.later(ms);
        w.respond(&sent, 0, vec![data(0, 100, batch(at, 1, 1))]);
        assert_eq!(offsets(&w.chunk().1), [at]);
        sent = w.send_one();
    }
    assert_eq!(sent.broker, 0);
    // It says the same again.
    let moved = empty(0, 100).with_preferred_read_replica(1.into());
    w.respond(&sent, 0, vec![moved]);
    assert_eq!(w.send_one().broker, 1);
}

/// Java: FetchRequestManagerTest.testFetchDisconnectedShouldClearPreferredReadReplica, FetcherTest.testFetchDisconnectedShouldClearPreferredReadReplica, FetchRequestManagerTest.testFetchErrorShouldClearPreferredReadReplica, FetcherTest.testFetchErrorShouldClearPreferredReadReplica, FetchRequestManagerTest.testPreferredReadReplicaOffsetError, FetcherTest.testPreferredReadReplicaOffsetError, FetchCollectorTest.testFetchWithOffsetOutOfRangeWithPreferredReadReplica
#[test]
fn after_an_error_of_a_follower_the_leader_is_asked() {
    let results = [
        Err(Error::Closed),
        Ok(E::NotLeaderOrFollower),
        Ok(E::OffsetOutOfRange),
    ];
    for result in results {
        let mut w = World::one();
        let sent = near(&mut w, 1);
        match result {
            Err(e) => drop(w.answer(&sent, Err(e))),
            Ok(e) => drop(w.respond(&sent, 0, vec![failed(0, e)])),
        }
        assert!(w.take().is_none());
        w.later(100);
        let sent = w.send_one();
        assert_eq!((sent.broker, sent.asks()), (0, vec![(0, 0)]));
    }
}

/// Java: FetchRequestManagerTest.testFetchDisconnectedShouldNotClearPreferredReadReplicaIfUnassigned, FetcherTest.testFetchDisconnectedShouldNotClearPreferredReadReplicaIfUnassigned
#[test]
fn an_error_for_a_partition_that_is_gone_does_nothing() {
    let mut w = World::one();
    let sent = near(&mut w, 1);
    w.plan.remove(&key(0), None);
    w.answer(&sent, Err(Error::Closed));
    w.later(1000);
    assert_eq!(asks(&w.send()), []);
}

// Pausing and taking away.

/// Java: FetchRequestManagerTest.testFetchOnPausedPartition, FetcherTest.testFetchOnPausedPartition, FetchRequestManagerTest.testInFlightFetchOnPausedPartition, FetcherTest.testInFlightFetchOnPausedPartition, FetchRequestManagerTest.testFetchOnCompletedFetchesForPausedAndResumedPartitions, FetcherTest.testFetchOnCompletedFetchesForPausedAndResumedPartitions, FetchCollectorTest.testFetchingPausedPartitionsYieldsNoRecords
#[test]
fn a_paused_partition_keeps_what_it_has() {
    let mut w = World::one();
    w.assign(0, 0);
    w.plan.pause(&key(0), true);
    assert_eq!(asks(&w.send()), []);
    w.plan.pause(&key(0), false);
    let sent = w.send_one();
    w.plan.pause(&key(0), true);
    w.respond(&sent, 0, vec![data(0, 100, batch(0, 3, 1))]);
    assert!(w.take().is_none());
    assert_eq!(asks(&w.send()), []);
    w.plan.pause(&key(0), false);
    assert_eq!(offsets(&w.chunk().1), [0, 1, 2]);
    assert!(w.take().is_none());
}

/// Java: FetchRequestManagerTest.testFetchOnCompletedFetchesForSomePausedPartitions, FetcherTest.testFetchOnCompletedFetchesForSomePausedPartitions, FetchRequestManagerTest.testFetchOnCompletedFetchesForAllPausedPartitions, FetcherTest.testFetchOnCompletedFetchesForAllPausedPartitions, FetchRequestManagerTest.testFetchRequestWithBufferedPartitionPaused
#[test]
fn others_go_on_while_one_is_paused() {
    let mut w = World::one();
    w.assign(0, 1);
    w.assign(1, 1);
    let sent = w.send_one();
    let both = |p| data(p, 100, batch(1, 3, 1));
    w.respond(&sent, 0, vec![both(0), both(1)]);
    w.plan.pause(&key(0), true);
    assert_eq!(w.chunk().0, 1);
    assert!(w.take().is_none());
    assert_eq!(w.send_one().asks(), [(1, 4)]);
    w.plan.pause(&key(1), true);
    assert!(w.take().is_none());
}

/// Java: FetchRequestManagerTest.testFetchDiscardedAfterPausedPartitionResumedAndSeekedToNewOffset, FetcherTest.testFetchDiscardedAfterPausedPartitionResumedAndSoughtToNewOffset
#[test]
fn a_seek_drops_what_is_on_its_way() {
    let mut w = World::one();
    w.assign(0, 0);
    let sent = w.send_one();
    w.plan.pause(&key(0), true);
    w.assign(0, 3);
    assert_eq!(asks(&w.send()), []);
    w.plan.pause(&key(0), false);
    w.respond(&sent, 0, vec![data(0, 100, batch(0, 3, 1))]);
    assert!(w.take().is_none());
    assert_eq!(w.send_one().asks(), [(0, 3)]);
}

/// Java: FetchRequestManagerTest.testFetchDuringEagerRebalance, FetcherTest.testFetchDuringEagerRebalance, FetchRequestManagerTest.testFetchDuringCooperativeRebalance, FetcherTest.testFetchDuringCooperativeRebalance, FetchRequestManagerTest.testClearBufferedDataForTopicPartitions, FetcherTest.testClearBufferedDataForTopicPartitions, FetchRequestManagerTest.testFetchRequestWithBufferedPartitionNotAssigned, FetchCollectorTest.testCollectFetchInitializationWithNullPosition, FetchCollectorTest.testNoResultsIfInitializing
#[test]
fn what_is_taken_away_is_gone_and_the_rest_stays() {
    let mut w = World::one();
    w.assign(0, 1);
    w.assign(1, 1);
    let sent = w.send_one();
    let of = |p, at| data(p, 100, batch(at, 3, 1));
    w.respond(&sent, 0, vec![of(0, 1), of(1, 1)]);
    let sent = w.send();
    w.plan.remove(&key(0), None);
    for s in &sent {
        let data = s.asks().into_iter().map(|(p, at)| of(p, at));
        w.respond(s, 0, data.collect());
    }
    let (p, chunk) = w.chunk();
    assert_eq!((p, offsets(&chunk)), (1, vec![1, 2, 3]));
    let (p, chunk) = w.chunk();
    assert_eq!((p, offsets(&chunk)), (1, vec![4, 5, 6]));
    assert!(w.take().is_none());
    assert_eq!(w.send_one().asks(), [(1, 7)]);
}

/// Java: FetchCollectorTest.testCollectFetchInitializationWithUpdateHighWatermarkOnNotAssignedPartition, FetchCollectorTest.testCollectFetchInitializationWithUpdateLastStableOffsetOnNotAssignedPartition, FetchCollectorTest.testCollectFetchInitializationWithUpdateLogStartOffsetOnNotAssignedPartition, FetchCollectorTest.testCollectFetchInitializationWithUpdatePreferredReplicaOnNotAssignedPartition
#[test]
fn an_answer_for_a_partition_that_is_gone_does_nothing() {
    let mut w = World::one();
    w.assign(0, 0);
    let sent = w.send_one();
    w.plan.remove(&key(0), None);
    let stale = data(0, 100, batch(0, 3, 1))
        .with_last_stable_offset(90)
        .with_log_start_offset(0);
    w.respond(&sent, 0, vec![stale]);
    assert!(w.take().is_none());
    assert_eq!(asks(&w.send()), []);
    w.assign(0, 0);
    let sent = w.send_one();
    w.plan.remove(&key(0), None);
    let moved = empty(0, 100).with_preferred_read_replica(1.into());
    w.respond(&sent, 0, vec![moved]);
    w.assign(0, 0);
    assert_eq!(w.send_one().broker, 0);
}

// A chunk leaves the queue when it is handed to the reader, not when it has been processed.
#[test]
fn taking_a_chunk_opens_room_before_processing_it() {
    for buffered in [1, 2, 4, 8] {
        let mut w = World::new(
            FetchConfig {
                buffered,
                ..config()
            },
            1,
        );
        w.assign(0, 0);
        for at in 0..buffered as i64 {
            let sent = w.send_one();
            assert_eq!(sent.asks(), [(0, at)]);
            w.respond(&sent, 0, vec![data(0, 100, batch(at, 1, 1))]);
        }
        assert_eq!(asks(&w.send()), []);
        let (_, first) = w.chunk();
        let sent = w.send_one();
        assert_eq!(sent.asks(), [(0, buffered as i64)]);
        w.respond(&sent, 0, vec![data(0, 100, batch(buffered as i64, 1, 1))]);
        assert_eq!(offsets(&first), [0]);
        for at in 1..=buffered as i64 {
            assert_eq!(offsets(&w.chunk().1), [at]);
        }
        assert!(w.take().is_none());
    }
}

/// Java: FetchRequestManagerTest.testFetchAfterPartitionWithFetchedRecordsIsUnassigned, FetcherTest.testFetchAfterPartitionWithFetchedRecordsIsUnassigned
#[test]
fn another_partition_takes_the_place_of_one_with_records() {
    let mut w = World::one();
    w.assign(0, 1);
    let sent = w.send_one();
    w.respond(&sent, 0, vec![data(0, 100, batch(1, 2, 1))]);
    let sent = w.send_one();
    w.respond(&sent, 0, vec![data(0, 100, batch(3, 1, 1))]);
    assert_eq!(offsets(&w.chunk().1), [1, 2]);
    w.plan.remove(&key(0), None);
    w.assign(1, 4);
    let sent = w.send_one();
    assert_eq!(sent.asks(), [(1, 4)]);
    w.respond(&sent, 0, vec![data(1, 100, batch(4, 2, 1))]);
    let (p, chunk) = w.chunk();
    assert_eq!((p, offsets(&chunk)), (1, vec![4, 5]));
    assert!(w.take().is_none());
}

// New leaders (KIP-320).

fn end(p: i32, epoch: i32, offset: i64) -> EpochEndOffset {
    EpochEndOffset::default()
        .with_partition(p)
        .with_leader_epoch(epoch)
        .with_end_offset(offset)
}

fn ends(ends: Vec<EpochEndOffset>) -> Result<Option<OffsetForLeaderEpochResponse>> {
    let topic = OffsetForLeaderTopicResult::default()
        .with_topic(crate::client::topic_name("t"))
        .with_partitions(ends);
    Ok(Some(
        OffsetForLeaderEpochResponse::default().with_topics(vec![topic]),
    ))
}

/// Java: SubscriptionStateTest.testSeekUnvalidatedWithOffsetEpoch, SubscriptionStateTest.testMaybeCompleteValidation, SubscriptionStateTest.testCompleteValidationShouldClearAwaitingValidation, SubscriptionStateTest.testSeekValidatedShouldClearAwaitingValidation, OffsetsRequestManagerTest.testValidatePositionsSuccess, OffsetForLeaderEpochClientTest.testOkResponse
#[test]
fn a_position_with_an_epoch_is_checked_first() {
    let mut w = World::one();
    w.seek(0, position(10, 2));
    let todo = w.todo();
    assert_eq!(todo.fetches, []);
    let checks = todo.checks[&0].clone();
    let req = super::plan::check_request(&checks);
    assert_eq!(req.replica_id.0, -1);
    let asked = &req.topics[0].partitions[0];
    assert_eq!((asked.leader_epoch, asked.current_leader_epoch), (2, EPOCH));
    // Only once.
    assert!(w.checks().is_empty());
    w.plan.checked(checks, ends(vec![end(0, 2, 15)]), w.now);
    assert_eq!(w.send_one().asks(), [(0, 10)]);
}

/// Java: SubscriptionStateTest.testSeekUnvalidatedWithNoOffsetEpoch, SubscriptionStateTest.testSeekUnvalidatedWithNoEpochClearsAwaitingValidation
#[test]
fn without_an_epoch_there_is_nothing_to_check() {
    let mut w = World::one();
    w.seek(0, position(0, 2));
    w.seek(0, 0.into());
    assert!(w.checks().is_empty());
    w.leader(0, 0, EPOCH + 1);
    assert!(w.checks().is_empty());
}

/// Java: OffsetFetcherTest.testOffsetValidationSkippedForOldResponse
#[test]
fn a_leader_without_an_epoch_cannot_be_asked() {
    let mut w = World::one();
    w.seek(0, position(20, 1));
    assert_eq!(w.checks().len(), 1);
    w.learn(|c| c.parts.get_mut(&key(0)).unwrap().leader.epoch = None);
    let sent = w.send_one();
    assert_eq!(sent.asks(), [(0, 20)]);
    assert_eq!(sent.req.topics[0].partitions[0].current_leader_epoch, -1);
}

/// Java: SubscriptionStateTest.testMaybeValidatePositionForCurrentLeader, OffsetFetcherTest.testOffsetValidationSkippedForOldBroker
#[test]
fn an_old_broker_does_not_have_to_know() {
    let mut w = World::one();
    w.seek(0, position(10, 2));
    let checks = w.checks();
    w.plan.checked(checks, Ok(None), w.now);
    assert_eq!(w.send_one().asks(), [(0, 10)]);
}

/// Java: OffsetFetcherTest.testOffsetValidationRequestGrouping
#[test]
fn each_leader_is_asked_for_its_partitions() {
    let mut w = World::new(config(), 3);
    (0..4).for_each(|p| w.seek(p, position(0, 2)));
    let checks = w.todo().checks;
    let of = |b: i32| checks[&b].iter().map(|c| c.key.1).collect::<Vec<_>>();
    assert_eq!((of(0), of(1), of(2)), (vec![0, 3], vec![1], vec![2]));
}

/// Java: SubscriptionStateTest.testMaybeCompleteValidationAfterPositionChange, OffsetFetcherTest.testOffsetValidationHandlesSeekWithInflightOffsetForLeaderRequest, OffsetFetcherTest.testOffsetValidationFencing
#[test]
fn an_answer_about_another_position_or_leader_does_not_count() {
    let mut w = World::one();
    w.seek(0, position(0, 1));
    let old = w.checks();
    w.seek(0, position(5, 1));
    w.plan.checked(old, ends(vec![end(0, 0, 0)]), w.now);
    let old = w.checks();
    assert_eq!(old[0].position, position(5, 1));
    w.leader(0, 0, EPOCH + 1);
    w.plan.checked(old, ends(vec![end(0, 1, 100)]), w.now);
    assert_eq!(asks(&w.send()), []);
    w.leader(0, 0, EPOCH + 2);
    let checks = w.checks();
    assert_eq!(checks[0].leader.epoch, Some(EPOCH + 2));
    w.plan.checked(checks, ends(vec![end(0, 1, 100)]), w.now);
    assert_eq!(w.send_one().asks(), [(0, 5)]);
}

/// Java: SubscriptionStateTest.testTruncationDetectionWithoutResetPolicy, SubscriptionStateTest.testTruncationDetectionUnknownDivergentOffsetWithoutResetPolicy, OffsetFetcherTest.testOffsetValidationresetPositionForUndefinedEpochWithUndefinedResetPolicy, OffsetFetcherTest.testOffsetValidationresetPositionForUndefinedOffsetWithUndefinedResetPolicy, OffsetFetcherTest.testOffsetValidationTriggerLogTruncationForBadOffsetWithUndefinedResetPolicy, FetcherTest.testTruncationDetected
#[test]
fn the_reader_hears_that_records_are_lost() {
    for (answer, want) in [
        (end(0, 1, 1), Some(position(1, 1))),
        (end(0, -1, 0), None),
        (end(0, 2, -1), None),
    ] {
        let mut w = World::one();
        w.seek(0, position(5, 1));
        let checks = w.checks();
        w.plan.checked(checks, ends(vec![answer]), w.now);
        let (_, e) = w.error();
        let Error::LogTruncated {
            offset: 5,
            diverged,
        } = e
        else {
            panic!("{e}")
        };
        assert_eq!(diverged, want);
        w.later(10_000);
        assert_eq!(asks(&w.send()), []);
    }
}

/// Java: OffsetsRequestManagerTest.testValidatePositionsFailureWithUnrecoverableAuthException, OffsetForLeaderEpochClientTest.testRetriableError, OffsetForLeaderEpochClientTest.testUnauthorizedTopic, OffsetForLeaderEpochClientTest.testUnexpectedEmptyResponse
#[test]
fn a_check_that_fails_is_tried_again() {
    let mut w = World::one();
    w.seek(0, position(5, 1));
    let fenced = end(0, -1, -1).with_error_code(E::FencedLeaderEpoch.code());
    for result in [Err(Error::Closed), ends(vec![fenced]), ends(vec![])] {
        let checks = w.checks();
        w.plan.checked(checks, result, w.now);
        let todo = w.todo();
        assert!(todo.checks.is_empty() && todo.refresh.contains("t"));
        w.later(100);
    }
    // The reader hears about this one, each time.
    for _ in 0..2 {
        let checks = w.checks();
        assert_eq!(checks.len(), 1);
        let e = E::TopicAuthorizationFailed;
        let no = end(0, -1, -1).with_error_code(e.code());
        w.plan.checked(checks, ends(vec![no]), w.now);
        assert_eq!(code(&w.error().1), e);
        assert!(w.checks().is_empty());
        w.later(100);
    }
}

/// While a new leader is asked, nothing comes out, because it may be what is lost.
#[test]
fn chunks_wait_until_the_new_leader_has_confirmed_them() {
    for lost in [false, true] {
        let mut w = World::one();
        w.assign(0, 0);
        let sent = w.send_one();
        w.respond(&sent, 0, vec![data(0, 100, batch(0, 3, 1))]);
        let first = w.chunk().1;
        assert_eq!(first.next, position(3, 1));
        let sent = w.send_one();
        w.respond(&sent, 0, vec![data(0, 100, batch(3, 3, 2))]);
        w.leader(0, 1, EPOCH + 1);
        assert!(w.take().is_none());
        let checks = w.checks();
        assert_eq!(checks[0].position, position(6, 2));
        if !lost {
            w.plan.checked(checks, ends(vec![end(0, 2, 6)]), w.now);
            assert_eq!(offsets(&w.chunk().1), [3, 4, 5]);
            continue;
        }
        // What the reader has taken is there, but not what it would get next.
        w.plan.checked(checks, ends(vec![end(0, 1, 4)]), w.now);
        assert!(w.take().is_none());
        let checks = w.checks();
        assert_eq!(checks[0].position, position(3, 1));
        w.plan.checked(checks, ends(vec![end(0, 1, 4)]), w.now);
        assert!(w.take().is_none());
        assert_eq!(asks(&w.send()), [(1, vec![(0, 3)])]);
    }
}

/// Redpanda says that the offset is out of range when it has lost the end of the log.
#[test]
fn out_of_range_can_be_a_truncation() {
    for lost in [false, true] {
        let mut w = World::one();
        w.assign(0, 0);
        let sent = w.send_one();
        w.respond(&sent, 0, vec![data(0, 100, batch(0, 3, 1))]);
        w.chunk();
        let sent = w.send_one();
        w.respond(&sent, 0, vec![failed(0, E::OffsetOutOfRange)]);
        assert!(w.take().is_none());
        let checks = w.checks();
        assert_eq!(checks[0].position, position(3, 1));
        let end = end(0, 1, if lost { 2 } else { 3 });
        w.plan.checked(checks, ends(vec![end]), w.now);
        match w.error().1 {
            Error::LogTruncated {
                offset: 3,
                diverged,
            } if lost => {
                assert_eq!(diverged, Some(position(2, 1)));
            }
            Error::OffsetOutOfRange { offset: 3 } if !lost => {}
            e => panic!("{e}"),
        }
    }
}

/// Java: OffsetsRequestManagerTest.testValidatePositionsMissingLeader
#[test]
fn without_a_leader_nobody_can_be_asked() {
    let mut w = World::one();
    let known = w.cluster.parts[&key(0)];
    w.learn(|c| c.parts.clear());
    w.seek(0, position(5, 1));
    let todo = w.todo();
    assert!(todo.checks.is_empty() && todo.fetches.is_empty());
    assert!(todo.refresh.contains("t"));
    // The next answer does not have it either.
    w.learn(|_| {});
    assert!(w.todo().refresh.contains("t"));
    w.learn(|c| {
        c.parts.insert(key(0), known);
    });
    assert_eq!(w.checks()[0].position, position(5, 1));
}

/// As long as nobody has been elected, the old leader is asked.
#[test]
fn an_election_changes_nothing_yet() {
    let mut w = World::one();
    w.assign(0, 0);
    w.learn(|c| c.parts.get_mut(&key(0)).unwrap().leader.broker = None);
    assert_eq!(w.send_one().broker, 0);
    // Nobody knows this one yet.
    let mut w = World::one();
    w.plan
        .assign(("new".into(), 0), 0.into(), Reader::Queue, false);
    let todo = w.todo();
    assert!(todo.fetches.is_empty() && todo.refresh.contains("new"));
    w.learn(|c| {
        let known = c.parts[&key(0)];
        c.parts.insert(("new".into(), 0), known);
    });
    assert_eq!(w.send_one().asks(), [(0, 0)]);
}

// Which requests are on their way at the same time.

/// Two requests per second and broker, no matter how many partitions there are.
#[test]
fn idle_partitions_need_one_request_per_wait() {
    let mut w = World::one();
    w.learn(|c| {
        let known = c.parts[&key(0)];
        c.parts.extend((0..10_000).map(|p| (key(p), known)));
    });
    let parts: Vec<_> = (0..10_000).map(|p| (p, 5)).collect();
    let mut long = w.idle(&parts, 1);
    for _ in 0..10 {
        assert_eq!((long.asks(), long.forgets()), (vec![], vec![]));
        assert_eq!(long.req.max_wait_ms, 500);
        w.later(250);
        assert_eq!(asks(&w.send()), []);
        w.later(250);
        w.respond(&long, 1, vec![]);
        long = w.send_one();
    }
}

/// Its reader was slow, so it was not in the request that waits. When it has room again, it does not have to wait for that.
#[test]
fn a_partition_with_room_never_waits_for_the_others() {
    let config = FetchConfig {
        buffered: 1,
        ..config()
    };
    let mut w = World::new(config, 1);
    let mut long = w.idle(&[(0, 0), (1, 0), (2, 0), (3, 0)], 1);
    // They all get a record, and their readers do not take them.
    let one = |p| data(p, 1, batch(0, 1, 1));
    w.respond(&long, 1, vec![one(0), one(1), one(2)]);
    long = w.send_one();
    assert_eq!(long.asks(), []);
    assert_eq!(long.forgets().len(), 3);
    // Then they do, one after the other.
    let mut short = Vec::new();
    for wait in [63, 8] {
        let (p, _) = w.chunk();
        let sent = w.send_one();
        assert_eq!((sent.asks(), sent.req.max_wait_ms), (vec![(p, 1)], wait));
        short.push(sent);
    }
    // The last one waits for one of them, because the last place is for records that are there.
    w.chunk();
    assert_eq!(asks(&w.send()), []);
    // Nothing happens. All come together in the end, and nobody asks more than needed until then.
    let mut ends: Vec<_> = short
        .into_iter()
        .map(|s| (w.now + Duration::from_millis(s.req.max_wait_ms as u64), s))
        .collect();
    ends.push((w.now + Duration::from_millis(400), long));
    let mut count = 0;
    loop {
        ends.sort_by_key(|(at, _)| *at);
        let (at, sent) = ends.remove(0);
        w.now = at;
        let is_long = sent.is_long();
        let nothing = sent.asks().into_iter().map(|(p, at)| empty(p, at));
        match is_long {
            true => w.respond(&sent, 1, vec![]),
            false => w.respond(&sent, 0, nothing.collect()),
        };
        for s in w.send() {
            if count == 0 {
                assert_eq!(s.asks(), [(1, 1), (2, 1)]);
            }
            count += 1;
            let wait = Duration::from_millis(s.req.max_wait_ms as u64);
            ends.push((w.now + wait, s));
        }
        if is_long {
            break;
        }
    }
    assert!(count < 16, "{count} requests");
    // Those that are still on their way have nothing that the session does not have.
    while ends.len() > 1 {
        ends.sort_by_key(|(at, _)| *at);
        let (at, sent) = ends.remove(0);
        w.now = at;
        let nothing = sent.asks().into_iter().map(|(p, at)| empty(p, at));
        w.respond(&sent, 0, nothing.collect());
        assert_eq!(asks(&w.send()), []);
    }
    assert!(ends[0].1.is_long());
}

/// In two requests, the same records come twice.
#[test]
fn records_that_come_twice_count_once() {
    let config = FetchConfig {
        buffered: 1,
        ..config()
    };
    let mut w = World::new(config, 1);
    let long = w.idle(&[(0, 0), (1, 0)], 1);
    w.respond(&long, 1, vec![data(0, 1, batch(0, 1, 1))]);
    let long = w.send_one();
    w.chunk();
    let short = w.send_one();
    w.respond(&long, 1, vec![]);
    let long = w.send_one();
    assert_eq!(long.asks(), [(0, 1)]);
    let more = || vec![data(0, 2, batch(1, 1, 1))];
    w.respond(&long, 1, more());
    w.respond(&short, 0, more());
    assert_eq!(offsets(&w.chunk().1), [1]);
    assert!(w.take().is_none());
}

/// All connections are busy as long as there is more to read, and never with one that has no room.
#[test]
fn records_that_are_there_are_read_in_parallel() {
    let mut w = World::one();
    (0..4).for_each(|p| w.assign(p, 0));
    let sent = w.send_one();
    let of = |s: &Sent| {
        let parts = s.asks().into_iter();
        let data = parts.map(|(p, at)| data(p, 1000, batch(at, 1, 1)));
        data.collect::<Vec<_>>()
    };
    let answer = of(&sent);
    w.respond(&sent, 0, answer);
    let sent = w.send();
    assert_eq!(sent.len(), 4);
    assert!(sent.iter().all(|s| s.req.max_wait_ms == 0));
    for s in &sent {
        let answer = of(s);
        w.respond(s, 0, answer);
    }
    // Two chunks for each.
    assert_eq!(asks(&w.send()), []);
    let order: Vec<_> = (0..4).map(|_| w.chunk().0).collect();
    assert_eq!(order, [0, 1, 2, 3]);
    assert_eq!(w.send().len(), 4);
}

/// No more than one full answer from each broker is on its way, however many partitions are far behind.
#[test]
fn many_partitions_share_the_connections() {
    let mut w = World::one();
    w.learn(|c| {
        let known = c.parts[&key(0)];
        c.parts.extend((0..1000).map(|p| (key(p), known)));
    });
    (0..1000).for_each(|p| w.assign(p, 0));
    let sent = w.send_one();
    let nothing = sent.asks().into_iter().map(|(p, _)| empty(p, 9));
    let first = nothing.map(|p| match p.partition_index {
        0 => data(0, 9, batch(0, 1, 1)),
        _ => p,
    });
    let first = first.collect();
    w.respond(&sent, 0, first);
    let sent = w.send();
    let count: usize = sent.iter().map(|s| s.asks().len()).sum();
    assert_eq!(count, 50);
    assert!(sent.len() <= SLOTS);
}

/// If an answer is full, those that got nothing go first the next time.
#[test]
fn nobody_is_forgotten_when_answers_are_full() {
    let config = FetchConfig {
        fetch_max_bytes: 2 << 20,
        ..config()
    };
    let mut w = World::new(config, 1);
    w.learn(|c| {
        let known = c.parts[&key(0)];
        c.parts.extend((0..100).map(|p| (key(p), known)));
    });
    (0..100).for_each(|p| w.assign(p, 0));
    let mut seen = BTreeMap::<i32, usize>::new();
    let mut sent = w.send();
    for _ in 0..100 {
        let s = sent.remove(0);
        // There is only room for the first one.
        let parts = s.asks().into_iter().enumerate();
        let parts = parts.map(|(i, (p, at))| match i {
            0 => data(p, 1000, batch(at, 1, 1)),
            _ => empty(p, 1000),
        });
        let parts = parts.collect();
        w.respond(&s, 0, parts);
        while let Some((p, chunk)) = w.take() {
            chunk.unwrap();
            *seen.entry(p).or_default() += 1;
        }
        sent.extend(w.send());
    }
    assert_eq!((seen.len(), seen.values().max()), (100, Some(&1)));
}

/// A queue does not take more than about one answer in advance, but what is paused does not count.
#[test]
fn a_slow_reader_does_not_fill_the_memory() {
    let config = FetchConfig {
        fetch_max_bytes: 200,
        max_partition_fetch_bytes: 100,
        ..config()
    };
    let mut w = World::new(config, 1);
    (0..4).for_each(|p| w.assign(p, 0));
    let sent = w.send_one();
    let some = |(p, at)| data(p, 1000, batch(at, 5, 1));
    let answer = sent.asks().into_iter().map(some).collect();
    w.respond(&sent, 0, answer);
    assert_eq!(asks(&w.send()), []);
    (0..3).for_each(|p| w.plan.pause(&key(p), true));
    assert_eq!(w.send_one().asks(), [(3, 5)]);
    w.plan.pause(&key(0), false);
    w.chunk();
    w.chunk();
    assert_eq!(asks(&w.send()), [(0, vec![(0, 5)])]);
}

/// The broker says that there is more, and sends nothing: that must not end in a request after the other.
#[test]
fn an_empty_answer_is_not_asked_again_right_away() {
    let mut w = World::one();
    w.assign(0, 5);
    let sent = w.send_one();
    w.respond(&sent, 0, vec![empty(0, 100)]);
    let sent = w.send_one();
    assert_eq!(sent.req.max_wait_ms, 500);
    w.respond(&sent, 0, vec![empty(0, 100)]);
    let sent = w.send_one();
    w.respond(&sent, 0, vec![empty(0, 100)]);
    assert_eq!(w.send_one().req.max_wait_ms, 500);
}

/// A stream can find out that it is at the end without waiting.
#[test]
fn the_end_is_known() {
    let mut w = World::one();
    let reader = || Reader::Stream(Arc::default());
    let id = w.plan.assign(key(0), 0.into(), reader(), false);
    assert!(!w.plan.is_at_end(&key(0), id, 0));
    let sent = w.send_one();
    assert_eq!(sent.req.max_wait_ms, 0);
    w.respond(&sent, 0, vec![data(0, 3, batch(0, 3, 1))]);
    assert!(!w.plan.is_at_end(&key(0), id, 3));
    let chunk = w.plan.take(&key(0), id, w.now).unwrap().unwrap().unwrap();
    assert_eq!(chunk.next_offset, 3);
    assert!(w.plan.is_at_end(&key(0), id, 3));
    let before = w.plan.empty_answers(&key(0), id);
    let long = w.send_one();
    w.respond(&long, 1, vec![empty(0, 3)]);
    let long = w.send_one();
    w.respond(&long, 1, vec![]);
    assert_eq!(w.plan.empty_answers(&key(0), id), before + 2);
    // The next one takes its place.
    let new = w.plan.assign(key(0), 1.into(), reader(), false);
    assert!(w.plan.take(&key(0), id, w.now).is_none());
    w.plan.remove(&key(0), Some(id));
    assert!(w.plan.take(&key(0), new, w.now).is_some());
}

/// New limits do not lead to a new request.
#[test]
fn limits_can_change() {
    let mut w = World::one();
    let long = w.idle(&[(0, 5), (1, 5)], 1);
    w.plan.limit(1000, 5000);
    assert_eq!(asks(&w.send()), []);
    w.respond(&long, 1, vec![]);
    let long = w.send_one();
    assert_eq!(long.req.max_bytes, 5000);
    let parts = &long.req.topics[0].partitions;
    let limits: Vec<_> = parts.iter().map(|p| p.partition_max_bytes).collect();
    assert_eq!(limits, [1000, 1000]);
}

// Sessions.

fn asked(topic: u128, offset: i64) -> Asked {
    Asked {
        topic_id: id(topic),
        offset,
        leader_epoch: None,
        max_bytes: 200,
    }
}

fn heard(s: &mut Session, session: i32, keys: &[Key]) -> Result<(), Refused> {
    s.answer(0, session, false, &keys.iter().collect(), None)
}

fn foo(p: i32) -> Key {
    ("foo".into(), p)
}

fn bar(p: i32) -> Key {
    ("bar".into(), p)
}

/// Java: FetchSessionHandlerTest.testSessionless
#[test]
fn a_broker_does_not_have_to_have_sessions() {
    for topic in [0, 1] {
        let mut s = Session::default();
        s.set(foo(0), asked(topic, 0));
        s.set(foo(1), asked(topic, 10));
        let d = s.request();
        assert_eq!((d.session_id, d.epoch, d.has_ids), (0, 0, topic > 0));
        assert_eq!(d.send.len(), 2);
        heard(&mut s, 0, &[foo(0), foo(1)]).unwrap();
        s.remove(&foo(1));
        let d = s.request();
        assert_eq!((d.session_id, d.epoch), (0, 0));
        assert_eq!(d.send, [(foo(0), asked(topic, 0))]);
        assert_eq!(d.forget, []);
    }
}

/// Java: FetchSessionHandlerTest.testIncrementals
#[test]
fn a_session_gets_only_changes() {
    for topic in [0, 1] {
        let mut s = Session::default();
        s.set(foo(0), asked(topic, 0));
        s.set(foo(1), asked(topic, 10));
        s.request();
        heard(&mut s, 123, &[foo(0), foo(1)]).unwrap();
        let other = topic * 2;
        s.set(foo(0), asked(topic, 0));
        s.set(foo(1), asked(topic, 11));
        s.set(bar(0), asked(other, 20));
        let d = s.request();
        assert_eq!((d.session_id, d.epoch), (123, 1));
        assert_eq!(
            d.send,
            [(bar(0), asked(other, 20)), (foo(1), asked(topic, 11))]
        );
        heard(&mut s, 123, &[foo(1)]).unwrap();
        let e = E::InvalidFetchSessionEpoch;
        let answer = s.answer(e.code(), 0, false, &BTreeSet::new(), None);
        assert_eq!(answer, Err(Refused::Session(e)));
        // The old one is closed, and there is a new one.
        let d = s.request();
        assert_eq!((d.session_id, d.epoch, d.send.len()), (123, 0, 3));
    }
}

/// Java: FetchSessionHandlerTest.testIncrementalPartitionRemoval, FetchSessionHandlerTest.testIdUsageWithAllForgottenPartitions
#[test]
fn a_session_forgets() {
    for topic in [0, 1] {
        let mut s = Session::default();
        for k in [foo(0), foo(1), bar(0)] {
            s.set(k, asked(topic, 0));
        }
        s.request();
        heard(&mut s, 123, &[foo(0), foo(1), bar(0)]).unwrap();
        s.remove(&foo(0));
        s.remove(&bar(0));
        let d = s.request();
        assert_eq!((d.epoch, d.has_ids), (1, topic > 0));
        assert_eq!(d.forget, [(bar(0), id(topic)), (foo(0), id(topic))]);
        assert_eq!((d.send, d.replaced), (vec![], vec![]));
        // A session that is not there any more is not remembered either.
        let e = E::FetchSessionIdNotFound;
        let answer = s.answer(e.code(), 0, false, &BTreeSet::new(), None);
        assert_eq!(answer, Err(Refused::Session(e)));
        let d = s.request();
        assert_eq!((d.session_id, d.epoch), (0, 0));
        assert_eq!(d.send, [(foo(1), asked(topic, 0))]);
    }
}

/// The broker takes out what is forgotten after it has put in what is new, so nothing can be both.
#[test]
fn a_partition_that_comes_back_is_not_forgotten() {
    let mut s = Session::default();
    s.set(foo(0), asked(1, 0));
    s.request();
    heard(&mut s, 123, &[foo(0)]).unwrap();
    s.remove(&foo(0));
    s.set(foo(0), asked(1, 5));
    let d = s.request();
    assert_eq!(d.send, [(foo(0), asked(1, 5))]);
    assert_eq!((d.forget, d.replaced), (vec![], vec![]));
    heard(&mut s, 123, &[]).unwrap();
    // Unless it is another one by now.
    s.remove(&foo(0));
    s.set(foo(0), asked(2, 5));
    let d = s.request();
    assert_eq!(d.replaced, [(foo(0), id(1))]);
}

/// Java: FetchSessionHandlerTest.testTopicIdReplaced
#[test]
fn a_session_replaces_a_topic() {
    for (old, new) in [(1, 2), (0, 1), (1, 0), (0, 0)] {
        let mut s = Session::default();
        s.set(foo(0), asked(old, 0));
        s.request();
        heard(&mut s, 123, &[foo(0)]).unwrap();
        s.set(foo(0), asked(new, 0));
        let d = s.request();
        let both = old > 0 && new > 0;
        let replaced: &[_] = if both { &[(foo(0), id(old))] } else { &[] };
        assert_eq!(d.replaced, replaced);
        assert_eq!(d.forget, []);
        assert_eq!(d.send.len(), usize::from(old != new));
        assert_eq!(d.has_ids, new > 0);
        assert_eq!((d.session_id, d.epoch), (123, 1));
    }
}

/// Java: FetchSessionHandlerTest.testSessionEpochWhenMixedUsageOfTopicIDs, FetchSessionHandlerTest.testIdUsageRevokedOnIdDowngrade, FetchSessionHandlerTest.testTopicIdUsageGrantedOnIdUpgrade, FetchSessionHandlerTest.testOkToAddNewIdAfterTopicRemovedFromSession
#[test]
fn ids_are_used_if_all_have_one() {
    let mut s = Session::default();
    s.set(foo(0), asked(1, 0));
    assert!(s.request().has_ids);
    heard(&mut s, 123, &[foo(0)]).unwrap();
    s.set(bar(0), asked(0, 0));
    let d = s.request();
    // The broker refuses this, and then a new session begins.
    assert_eq!((d.session_id, d.epoch, d.has_ids), (123, 1, false));
    heard(&mut s, 123, &[]).unwrap();
    // It has to be forgotten by its name.
    s.remove(&bar(0));
    assert!(!s.request().has_ids);
    heard(&mut s, 123, &[]).unwrap();
    s.set(bar(1), asked(2, 0));
    let d = s.request();
    assert_eq!((d.epoch, d.has_ids), (3, true));
}

/// Java: FetchSessionHandlerTest.testVerifyFullFetchResponsePartitions, FetchSessionHandlerTest.testVerifyFullFetchResponsePartitionsWithTopicIds, FetchSessionHandlerTest.testTopLevelErrorResetsMetadata
#[test]
fn an_answer_has_to_fit() {
    let new = || {
        let mut s = Session::default();
        s.set(foo(0), asked(1, 0));
        s.set(foo(1), asked(1, 0));
        s.request();
        s
    };
    let is_refused = |r: Result<(), Refused>| matches!(r, Err(Refused::Partitions(_)));
    assert!(is_refused(heard(&mut new(), 1, &[foo(0)])));
    assert!(is_refused(heard(&mut new(), 1, &[foo(0), foo(1), bar(0)])));
    assert!(is_refused(heard(&mut new(), 1, &[foo(0), bar(0)])));
    let both = [foo(0), foo(1)];
    let keys = both.iter().collect();
    let strange = Some("who is that".into());
    assert!(is_refused(new().answer(0, 1, false, &keys, strange)));
    let throttled = new().answer(0, 0, true, &BTreeSet::new(), None);
    assert_eq!(throttled, Err(Refused::Throttled));
    let mut s = new();
    heard(&mut s, 5, &both).unwrap();
    s.request();
    // Now it is enough to say what has changed, but not about others.
    assert_eq!(heard(&mut s, 5, &[]), Ok(()));
    assert!(is_refused(heard(&mut s, 5, &[bar(0)])));
    let d = s.request();
    assert_eq!((d.session_id, d.epoch), (5, 0));
    let answer = s.answer(
        E::UnknownServerError.code(),
        0,
        false,
        &BTreeSet::new(),
        None,
    );
    assert_eq!(answer, Err(Refused::Error(E::UnknownServerError)));
    assert_eq!(s.request().epoch, 0);
    s.failed();
    assert_eq!(s.request().session_id, 5);
}
