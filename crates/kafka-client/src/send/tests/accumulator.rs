//! `RecordAccumulatorTest`, and `CompressionRatioEstimatorTest`

use super::super::batch::{Batch, HEADER};
use super::super::outcome::{Done, Outcome};
use super::super::partitioner::Dice;
use super::*;
use crate::compression::KafkaCompression;
use crate::records::{record_size, varint_len};

const KEY: &[u8] = b"key";
const VALUE: &[u8] = b"value";

/// The longest time that settings allow.
const EVER: Duration = Duration::from_millis(i32::MAX as u64);

fn config(batch_size: usize, buffer_memory: usize, linger: Duration) -> ProducerConfig {
    ProducerConfig {
        batch_size,
        buffer_memory,
        linger,
        delivery_timeout: Some(ms(3200).max(linger)),
        enable_idempotence: Some(false),
        ..Default::default()
    }
}

/// The partitions 0 and 1 are at broker 0, and partition 2 is at broker 1.
fn world(config: ProducerConfig) -> World {
    with_backoff(config, ms(100), ms(1000))
}

fn with_backoff(config: ProducerConfig, first: Duration, most: Duration) -> World {
    let w = World::with_backoff(config, first, most);
    w.set_topic(TOPIC, 3);
    w.set_leader(&tp(2), Some(1), None);
    w
}

/// So many records with [`KEY`] and [`VALUE`] have this size together, or a bit less.
fn appends_that_fit(size: usize) -> usize {
    let mut left = size;
    let mut n = 0;
    loop {
        let len = record_size(0, n, Some(KEY), Some(VALUE), HeadersRef::default());
        match left.checked_sub(varint_len(len as i64) + len) {
            Some(rest) => left = rest,
            None => return n as usize,
        }
        n += 1;
    }
}

/// The broker and the partitions of each request that is sent now.
fn send(w: &mut World) -> Vec<(i32, Vec<i32>)> {
    let before = w.in_flight.len();
    w.run_once();
    let new = w.in_flight.iter().skip(before);
    let partitions = |r: &Wire| r.batches.iter().map(|b| b.partition.1).collect();
    new.map(|r| (r.broker, partitions(r))).collect()
}

/// Answers the oldest request that has a batch of this partition.
fn answer(w: &mut World, partition: i32, answer: PartitionProduceResponse) {
    let has_it = |r: &Wire| r.batch(&tp(partition)).is_some();
    let i = w.in_flight.iter().position(has_it).expect("it was sent");
    let wire = w.in_flight.remove(i).expect("it is there");
    let all = wire.batches.iter();
    let all: Vec<_> = all.map(|b| (b.partition.clone(), answer.clone())).collect();
    w.in_flight.push_front(wire);
    w.respond(&all);
}

/// All requests succeed.
fn accept_all(w: &mut World) {
    while let Some(wire) = w.in_flight.front() {
        let partition = wire.batches[0].partition.1;
        answer(w, partition, written(0));
    }
}

/// Offset, timestamp, key and value of each record.
type Rows = Vec<(i64, i64, Option<Vec<u8>>, Option<Vec<u8>>)>;

fn rows(batch: &Arrived) -> Rows {
    let mut buf = Vec::new();
    let all = batch.records.records(&mut buf).unwrap().map(|r| {
        let r = r.unwrap();
        let own = |b: Option<&[u8]>| b.map(<[u8]>::to_vec);
        (r.offset, r.timestamp, own(r.key), own(r.value))
    });
    all.collect()
}

fn is_expired(sent: &mut Sent) -> bool {
    matches!(result(sent), Some(Err(Error::Expired(_))))
}

/// Expects such a compression from now on.
fn expect_ratio(queues: &Queues, ratio: f32) {
    let topic = queues.topic(TOPIC).unwrap();
    queues.reset_ratio(TOPIC, 1.0);
    while queues.ratio(topic).unwrap() > ratio {
        queues.learn_ratio(TOPIC, ratio);
    }
}

fn random_bytes(dice: &Dice, size: usize) -> Vec<u8> {
    (0..size).map(|_| dice.roll() as u8).collect()
}

/// Java: RecordAccumulatorTest.testDrainBatches
#[test]
fn partitions_get_their_turn_when_a_request_is_full() {
    // Each record fills a batch, and each batch fills a request.
    let size = VALUE.len() + HEADER;
    let one_per_request = ProducerConfig {
        max_request_size: size,
        max_in_flight_requests_per_connection: 1,
        ..config(size, 1 << 20, ms(10))
    };
    let world = |config| {
        let w = World::new(config);
        w.set_topic(TOPIC, 4);
        w.set_leader(&tp(2), Some(1), None);
        w.set_leader(&tp(3), Some(1), None);
        w
    };
    let append = |w: &mut World, all: &[i32]| {
        all.iter().for_each(|p| drop(w.append(&tp(*p))));
        w.sleep(ms(10));
    };

    let mut w = world(one_per_request.clone());
    append(&mut w, &[0, 1, 2, 3]);
    assert_eq!(send(&mut w), [(0, vec![0]), (1, vec![2])]);
    accept_all(&mut w);
    append(&mut w, &[0, 2]);
    assert_eq!(send(&mut w), [(0, vec![1]), (1, vec![3])]);
    accept_all(&mut w);
    assert_eq!(send(&mut w), [(0, vec![0]), (1, vec![2])]);
    accept_all(&mut w);

    // Partition 3 has to wait for an answer of the broker that was its leader before.
    w.set_leader(&tp(3), Some(2), None);
    append(&mut w, &[3]);
    assert_eq!(send(&mut w), [(2, vec![3])]);
    w.set_leader(&tp(3), Some(1), None);
    append(&mut w, &[1, 2, 3]);
    assert_eq!(send(&mut w), [(0, vec![1]), (1, vec![2])]);
    accept_all(&mut w);
    append(&mut w, &[0, 1, 2]);
    assert_eq!(send(&mut w), [(0, vec![0]), (1, vec![3])]);

    // With room for all.
    let mut w = world(ProducerConfig {
        max_request_size: i32::MAX as usize,
        ..one_per_request
    });
    append(&mut w, &[0, 1, 2, 3]);
    assert_eq!(send(&mut w), [(0, vec![0, 1]), (1, vec![2, 3])]);
}

/// Java: RecordAccumulatorTest.testFull
#[test]
fn a_batch_is_sent_when_the_next_record_does_not_fit() {
    let mut w = world(config(1025 + HEADER, 10 * 1025, ms(10)));
    let appends = appends_that_fit(1025);
    for _ in 0..appends {
        drop(w.append(&tp(0)));
        assert_eq!(w.waiting(&tp(0)), 1);
        assert_eq!(send(&mut w), []);
    }
    drop(w.append(&tp(0)));
    assert_eq!(w.waiting(&tp(0)), 2);
    assert_eq!(send(&mut w), [(0, vec![0])]);
    let all = rows(&w.in_flight[0].batches[0]);
    assert_eq!(all.len(), appends);
    for (i, (offset, _, key, value)) in all.into_iter().enumerate() {
        assert_eq!(offset, i as i64);
        assert_eq!((key.as_deref(), value.as_deref()), (Some(KEY), Some(VALUE)));
    }
    assert_eq!(w.waiting(&tp(0)), 1);
}

/// Java: RecordAccumulatorTest.testAppendLargeNonCompressed, RecordAccumulatorTest.testAppendLargeCompressed
#[test]
fn a_record_can_be_larger_than_a_batch() {
    for compression in [KafkaCompression::None, KafkaCompression::Gzip] {
        let mut w = world(ProducerConfig {
            compression,
            ..config(512 + HEADER, 10 * 1024, Duration::ZERO)
        });
        let value = [0; 2 * 512];
        drop(w.append_with(&tp(0), KEY, &value));
        assert_eq!(w.waiting(&tp(0)), 1);
        assert_eq!(send(&mut w), [(0, vec![0])]);
        let batch = &w.in_flight[0].batches[0];
        assert_eq!(batch.records.base_offset, 0);
        let expected = (0, 0, Some(KEY.to_vec()), Some(value.to_vec()));
        assert_eq!(rows(batch), [expected]);
    }
}

/// Java: RecordAccumulatorTest.testLinger
#[test]
fn a_batch_waits_for_more_records_only_for_some_time() {
    let mut w = world(config(1024 + HEADER, 10 * 1024, ms(10)));
    drop(w.append(&tp(0)));
    assert_eq!(send(&mut w), []);
    w.sleep(ms(9));
    assert_eq!(send(&mut w), []);
    w.sleep(ms(1));
    assert_eq!(send(&mut w), [(0, vec![0])]);
    let expected = (0, 0, Some(KEY.to_vec()), Some(VALUE.to_vec()));
    assert_eq!(rows(&w.in_flight[0].batches[0]), [expected]);
}

/// Java: RecordAccumulatorTest.testPartialDrain
#[test]
fn a_request_has_only_as_many_batches_as_fit() {
    let mut w = world(ProducerConfig {
        max_request_size: 1024,
        ..config(1024 + HEADER, 10 * 1024, ms(10))
    });
    for p in [0, 1] {
        for _ in 0..=appends_that_fit(1024) {
            drop(w.append(&tp(p)));
        }
    }
    assert_eq!(send(&mut w), [(0, vec![0]), (0, vec![1])]);
}

/// `RecordAccumulator.append`: waits for memory if there is none.
async fn append(queues: &Queues, partition: u32, row: &Row<'_>, now: Instant) -> Sent {
    let topic = queues.topic(TOPIC).unwrap();
    let mut grant = None;
    loop {
        match queues.append(topic, Some(partition), row, || now, &mut grant) {
            Ok(sent) => return sent,
            Err(refusal) => match *refusal {
                Refusal::Memory(size) => {
                    let wake = || queues.wake.notify_one();
                    grant = Some(Memory::get(&queues.memory, size, wake).await.unwrap());
                }
                Refusal::Error(e) => panic!("{e}"),
                Refusal::Ended => panic!("the producer is open"),
            },
        }
    }
}

/// Java: RecordAccumulatorTest.testStressfulSituation
#[tokio::test]
async fn many_tasks_with_little_memory() {
    const TASKS: usize = 5;
    const RECORDS: u32 = 10_000;
    let mut w = world(config(1024 + HEADER, 10 * 1024, Duration::ZERO));
    let (queues, now) = (w.queues.clone(), w.now);
    let tasks = (0..TASKS).map(|_| async {
        let row = Row {
            timestamp: 0,
            key: Some(KEY),
            value: Some(VALUE),
            headers: HeadersRef::default(),
        };
        for i in 0..RECORDS {
            drop(append(&queues, i % 2, &row, now).await);
            if queues.dice.roll().is_multiple_of(100) {
                tokio::task::yield_now().await;
            }
        }
    });
    let sender = async {
        let mut read = 0;
        for _ in 0..1_000_000 {
            w.run_once();
            let arrived = w.in_flight.iter().flat_map(|r| &r.batches);
            read += arrived.map(|b| rows(b).len()).sum::<usize>();
            accept_all(&mut w);
            if read >= TASKS * RECORDS as usize {
                return read;
            }
            tokio::task::yield_now().await;
        }
        panic!("only {read} have arrived");
    };
    let (_, read) = futures::join!(futures::future::join_all(tasks), sender);
    assert_eq!(read, TASKS * RECORDS as usize);
    assert!(!w.sender.has_incomplete());
    assert_eq!(queues.memory.free(), queues.memory.total());
}

/// Java: RecordAccumulatorTest.testNextReadyCheckDelay
#[test]
fn the_sender_knows_when_the_next_batch_has_waited_enough() {
    let mut w = world(config(1025 + HEADER, 10 * 1025, ms(10)));
    let appends = appends_that_fit(1025);
    let fill = |w: &World, p: i32, n: usize| (0..n).for_each(|_| drop(w.append(&tp(p))));
    fill(&w, 0, appends);
    assert_eq!(send(&mut w), []);
    assert_eq!(w.step.next, Some(w.now + ms(10)));
    w.sleep(ms(5));
    fill(&w, 2, appends);
    assert_eq!(send(&mut w), []);
    assert_eq!(w.step.next, Some(w.now + ms(5)));
    // Now something for broker 0 is ready.
    fill(&w, 1, appends + 1);
    let sent = send(&mut w);
    assert!(!sent.is_empty() && sent.iter().all(|(broker, _)| *broker == 0));
    assert!(w.step.next.unwrap() <= w.now + ms(10));
}

/// Not in Java's tests, but `drainBatchesForOneNode` does it: less requests, and nobody waits longer.
#[test]
fn a_request_takes_along_what_waits_for_the_same_broker() {
    let mut w = world(config(1024, 1 << 20, ms(10)));
    drop(w.append(&tp(0)));
    w.sleep(ms(5));
    let _ = (w.append(&tp(1)), w.append(&tp(2)));
    assert_eq!(send(&mut w), []);
    w.sleep(ms(5));
    assert_eq!(send(&mut w), [(0, vec![0, 1])]);
    w.sleep(ms(5));
    assert_eq!(send(&mut w), [(1, vec![2])]);
}

/// Java: RecordAccumulatorTest.testRetryBackoff
#[test]
fn a_retry_does_not_hold_up_other_partitions() {
    let (linger, backoff) = (EVER / 16, EVER / 8);
    let mut w = with_backoff(
        ProducerConfig {
            delivery_timeout: Some(EVER),
            ..config(1024 + HEADER, 10 * 1024, linger)
        },
        backoff,
        10 * backoff,
    );
    drop(w.append(&tp(0)));
    w.sleep(linger + ms(1));
    assert_eq!(send(&mut w), [(0, vec![0])]);
    answer(&mut w, 0, refused(E::RequestTimedOut));
    let failed = w.now;
    drop(w.append(&tp(1)));
    w.sleep(linger + ms(1));
    assert_eq!(send(&mut w), [(0, vec![1])]);
    w.now = failed + backoff.mul_f64(1.2) + ms(1);
    assert_eq!(send(&mut w), [(0, vec![0])]);
}

/// The broker refuses the batch of partition 0, and it is sent again after this time, give or take a fifth.
fn fails_and_waits(w: &mut World, pause: Duration, broker: i32) {
    answer(w, 0, refused(E::RequestTimedOut));
    let failed = w.now;
    w.now = failed + pause.mul_f64(0.8) - ms(1);
    assert_eq!(send(w), []);
    w.now = failed + pause.mul_f64(1.2).min(ms(1000)) + ms(1);
    assert_eq!(send(w), [(broker, vec![0])]);
}

fn with_retries() -> World {
    let mut w = world(ProducerConfig {
        delivery_timeout: Some(EVER),
        ..config(1024 + HEADER, 10 * 1024, EVER / 16)
    });
    drop(w.append(&tp(0)));
    w.sleep(EVER / 16 + ms(1));
    assert_eq!(send(&mut w), [(0, vec![0])]);
    w
}

/// Java: RecordAccumulatorTest.testExponentialRetryBackoff
#[test]
fn pauses_between_retries_grow() {
    let mut w = with_retries();
    for pause in [100, 200, 400, 800] {
        fails_and_waits(&mut w, ms(pause), 0);
    }
    // And from here on not any more.
    for _ in 0..40 {
        fails_and_waits(&mut w, ms(1000), 0);
    }
}

/// Java: RecordAccumulatorTest.testExponentialRetryBackoffLeaderChange
#[test]
fn a_new_leader_without_an_epoch_does_not_end_the_pause() {
    let mut w = with_retries();
    fails_and_waits(&mut w, ms(100), 0);
    fails_and_waits(&mut w, ms(200), 0);
    w.set_leader(&tp(0), Some(1), None);
    fails_and_waits(&mut w, ms(400), 1);
    fails_and_waits(&mut w, ms(800), 1);
}

/// Java: RecordAccumulatorTest.testFlush
#[test]
fn a_flush_sends_everything_at_once() {
    let mut w = world(ProducerConfig {
        delivery_timeout: None,
        ..config(4 * 1024 + HEADER, 64 * 1024, EVER)
    });
    for i in 0..100 {
        drop(w.append(&tp(i % 3)));
        assert_eq!(send(&mut w), []);
        assert!(w.sender.has_incomplete());
    }
    w.queues.flushing.fetch_add(1, Relaxed);
    let all = w.sender.incomplete();
    assert_eq!(all.len(), 3);
    assert_eq!(send(&mut w), [(0, vec![0, 1]), (1, vec![2])]);
    assert!(w.sender.has_incomplete());
    let mut flush = Box::pin(futures::future::join_all(
        all.into_iter().map(Outcome::finished),
    ));
    assert!((&mut flush).now_or_never().is_none());
    accept_all(&mut w);
    assert!(flush.now_or_never().is_some());
    assert!(!w.sender.has_incomplete());
    assert_eq!(w.waiting(&tp(0)) + w.waiting(&tp(1)) + w.waiting(&tp(2)), 0);
}

/// Java: RecordAccumulatorTest.testAbortIncompleteBatches
#[test]
fn closing_by_force_fails_all_records() {
    let mut w = world(ProducerConfig {
        delivery_timeout: None,
        ..config(128 + HEADER, 64 * 1024, EVER)
    });
    let mut all: Vec<_> = (0..100).map(|i| w.append(&tp(i % 3))).collect();
    assert!(!send(&mut w).is_empty());
    let batches = w.in_flight.iter().flat_map(|r| &r.batches);
    let sent: usize = batches.map(|b| b.records.count).sum();
    assert!(sent > 0 && sent < all.len());
    assert!((0..3).any(|p| w.waiting(&tp(p)) > 0));
    assert!(!all.iter().any(Sent::is_done));
    w.sender.close_by_force();
    for sent in &mut all {
        assert_eq!(error(sent).to_string(), "the producer was closed by force");
    }
    assert!(!w.sender.has_incomplete());
    assert!((0..3).all(|p| w.waiting(&tp(p)) == 0));
    assert_eq!(w.queues.memory.free(), w.queues.memory.total());
}

/// A producer in a transaction.
fn in_transaction(config: ProducerConfig) -> World {
    let mut w = world(ProducerConfig {
        transactional_id: Some("id".into()),
        enable_idempotence: None,
        ..config
    });
    w.txn().set_v2(true);
    let init = w.sender.initialize().unwrap();
    w.prepare_coordinator(Coordinator::Transaction, None);
    w.prepare_producer_id(None, 12345, 5);
    w.finish(&init).unwrap();
    w.sender.begin().unwrap();
    w
}

/// Java: RecordAccumulatorTest.testAbortUnsentBatches
#[test]
fn an_abort_fails_only_what_was_not_sent() {
    let mut w = in_transaction(ProducerConfig {
        delivery_timeout: None,
        ..config(128 + HEADER, 64 * 1024, EVER)
    });
    let mut all: Vec<_> = (0..100).map(|i| w.append(&tp(i % 3))).collect();
    assert!(!send(&mut w).is_empty());
    let batches = w.in_flight.iter().flat_map(|r| &r.batches);
    let sent: usize = batches.map(|b| b.records.count).sum();
    assert!((0..3).any(|p| w.waiting(&tp(p)) > 0));
    let _ = w.sender.abort().unwrap();
    assert_eq!(send(&mut w), []);
    let failed = all.iter_mut().filter_map(result);
    let failed = failed.map(|r| assert!(matches!(r, Err(Error::Aborted))));
    let failed = failed.count();
    assert!(sent > 0 && failed > 0);
    assert_eq!(sent + failed, all.len());
    assert!((0..3).all(|p| w.waiting(&tp(p)) == 0));
    assert!(w.sender.has_incomplete());
}

/// Java: RecordAccumulatorTest.testExpiredBatchSingle, RecordAccumulatorTest.testExpiredBatchSingleMaxValue
#[test]
fn a_batch_that_is_never_sent_expires() {
    for timeout in [ms(3200), EVER] {
        // Without and with another batch of the partition on its way, which this one has to wait for.
        for has_to_wait in [false, true] {
            let mut w = world(ProducerConfig {
                delivery_timeout: Some(timeout),
                max_in_flight_requests_per_connection: 1,
                ..config(1025 + HEADER, 10 * 1025, ms(300))
            });
            let other = has_to_wait.then(|| {
                let other = w.append(&tp(0));
                w.queues.flushing.store(1, Relaxed);
                assert_eq!(send(&mut w), [(0, vec![0])]);
                w.queues.flushing.store(0, Relaxed);
                other
            });
            let mut sent = w.append(&tp(0));
            assert_eq!(send(&mut w), []);
            w.sleep(ms(300));
            if !has_to_wait {
                w.away(BROKER, 2 * timeout);
            }
            assert_eq!(send(&mut w), []);
            w.sleep(timeout - ms(300) - ms(1));
            assert_eq!(send(&mut w), []);
            assert!(!sent.is_done());
            w.sleep(ms(1));
            assert_eq!(send(&mut w), []);
            assert!(is_expired(&mut sent));
            assert!(other.is_none_or(|mut other| is_expired(&mut other)));
            assert_eq!(w.queues.memory.free(), w.queues.memory.total());
        }
    }
}

/// Java: RecordAccumulatorTest.testExpiredBatches
#[test]
fn batches_expire_after_the_time_for_all_attempts() {
    let linger = ms(30);
    let request_timeout = ms(60);
    let mut w = world(config(1025 + HEADER, 10 * 1025, linger));
    // The broker cannot be reached, so not even a full batch gets out.
    w.away(BROKER, ms(3300));
    let appends = appends_that_fit(1025) + 1;
    let mut all: Vec<_> = (0..appends).map(|_| w.append(&tp(0))).collect();
    assert_eq!(w.waiting(&tp(0)), 2);
    assert_eq!(send(&mut w), []);
    assert!(!all.iter().any(Sent::is_done));
    w.sleep(ms(3201));
    assert_eq!(send(&mut w), []);
    assert!(all.iter_mut().all(is_expired));
    assert_eq!(w.waiting(&tp(0)), 0);
    w.sleep(ms(100));

    // One that is sent again gets the rest of its time.
    let mut sent = w.append(&tp(0));
    w.sleep(linger);
    assert_eq!(send(&mut w), [(0, vec![0])]);
    w.sleep(ms(1000));
    answer(&mut w, 0, refused(E::RequestTimedOut));
    w.away(BROKER, ms(161));
    w.sleep(request_timeout + ms(100));
    assert_eq!(send(&mut w), []);
    w.sleep(ms(1));
    assert_eq!(send(&mut w), [(0, vec![0])]);
    assert!(!sent.is_done());
    answer(&mut w, 0, written(0));
    assert_eq!(offset(&mut sent), Some(0));

    // The broker wants a pause that is shorter than that time.
    let sent = w.append(&tp(0));
    w.away(BROKER, linger + request_timeout + ms(101));
    w.sleep(linger);
    assert_eq!(send(&mut w), []);
    w.sleep(request_timeout + ms(1));
    assert_eq!(send(&mut w), []);
    w.sleep(ms(100));
    assert_eq!(send(&mut w), [(0, vec![0])]);
    assert!(!sent.is_done());
}

/// Java: RecordAccumulatorTest.testMutedPartitions
#[test]
fn with_one_request_at_a_time_a_partition_waits_for_its_answer() {
    let mut w = world(ProducerConfig {
        max_in_flight_requests_per_connection: 1,
        ..config(1025 + HEADER, 10 * 1025, ms(10))
    });
    drop(w.append(&tp(0)));
    w.sleep(ms(10));
    assert_eq!(send(&mut w), [(0, vec![0])]);
    // Another broker could take something, but it could be faster than the old one.
    w.set_leader(&tp(0), Some(1), None);
    for _ in 0..appends_that_fit(1025) {
        drop(w.append(&tp(0)));
    }
    w.sleep(ms(2000));
    assert_eq!(send(&mut w), []);
    answer(&mut w, 0, written(0));
    assert_eq!(send(&mut w), [(1, vec![0])]);
}

/// Java: RecordAccumulatorTest.testRecordsDrainedWhenTransactionCompleting
#[test]
fn the_end_of_a_transaction_does_not_wait_for_more_records() {
    let mut w = in_transaction(config(1025, 10 * 1025, ms(10)));
    let _ = (w.append(&tp(0)), w.append(&tp(0)));
    assert_eq!(send(&mut w), []);
    assert_eq!(w.waiting(&tp(0)), 1);
    let _ = w.sender.commit().unwrap();
    assert_eq!(send(&mut w), [(0, vec![0])]);
    assert_eq!(rows(&w.in_flight[0].batches[0]).len(), 2);
}

/// Java: RecordAccumulatorTest.testSplitAndReenqueue
#[test]
fn the_records_of_a_split_batch_get_their_offsets() {
    let mut w = world(ProducerConfig {
        compression: KafkaCompression::Gzip,
        ..config(1024, 10 * 1024, ms(10))
    });
    // So both fit into a batch.
    expect_ratio(&w.queues, 0.0);
    let value = [0; 1024];
    let append = |w: &World| {
        let sent = w.try_append(TOPIC, Some(0), 7, None, Some(&value));
        sent.expect("there is memory")
    };
    let (mut first, mut second) = (append(&w), append(&w));
    assert_eq!(w.waiting(&tp(0)), 1);
    w.sleep(ms(10));
    assert_eq!(send(&mut w), [(0, vec![0])]);
    answer(&mut w, 0, refused(E::MessageTooLarge));
    assert_eq!(w.waiting(&tp(0)), 2);
    assert_eq!(send(&mut w), [(0, vec![0]), (0, vec![0])]);
    answer(&mut w, 0, written(0));
    assert_eq!((offset(&mut first), second.is_done()), (Some(0), false));
    answer(&mut w, 0, written(1));
    assert_eq!(offset(&mut second), Some(1));
}

/// Java: RecordAccumulatorTest.testHasRoomForAllowsOversizedFirstRecordButRejectsSubsequentRecords
#[test]
fn there_is_always_room_for_the_first_record() {
    let outcome = Outcome::new(TOPIC.into(), 0);
    let mut batch = Batch::new(outcome, Instant::now(), 0, 1024, None, None);
    let row = |value| Row {
        timestamp: 0,
        key: Some(KEY),
        value: Some(value),
        headers: HeadersRef::default(),
    };
    assert!(batch.push(&row(&[0; 4 * 1024])).is_some());
    assert_eq!(batch.count, 1);
    assert!(batch.push(&row(&[0; 4 * 1024])).is_none());
    assert!(batch.push(&row(&[0; 100])).is_none());
    assert_eq!(batch.count, 1);
}

/// Java: RecordAccumulatorTest.testSplitBatchOffAccumulator
#[test]
fn split_batches_take_no_memory_from_others() {
    let mut w = world(ProducerConfig {
        compression: KafkaCompression::Gzip,
        ..config(1024, 3 * 1024, Duration::ZERO)
    });
    // The records are worse than expected.
    expect_ratio(&w.queues, 0.1);
    for _ in 0..20 {
        let value = random_bytes(&w.queues.dice, 100);
        let sent = w.try_append(TOPIC, Some(0), 0, None, Some(&value));
        drop(sent.expect("there is memory"));
    }
    assert_eq!(send(&mut w), [(0, vec![0])]);
    answer(&mut w, 0, refused(E::MessageTooLarge));
    let split = w.waiting(&tp(0));
    assert!(split > 1);
    assert_eq!(send(&mut w), vec![(0, vec![0]); split]);
    assert_eq!(w.waiting(&tp(0)), 0);
    assert_eq!(w.queues.memory.free(), 3 * 1024);
}

/// Java: RecordAccumulatorTest.testSplitFrequency
#[test]
fn few_batches_are_too_large_when_their_content_varies() {
    const SIZE: usize = 1024;
    let mut w = world(ProducerConfig {
        compression: KafkaCompression::Gzip,
        ..config(SIZE, 3 * 1024, ms(10))
    });
    let dice = Dice::new(1);
    // The broker does not take batches that are larger than intended.
    let look = |w: &mut World| {
        let (mut split, mut all) = (0, 0);
        loop {
            w.run_once();
            let Some(wire) = w.in_flight.front() else {
                return (split, all);
            };
            all += 1;
            let is_large = wire.batches[0].size > SIZE + HEADER;
            split += i32::from(is_large);
            let reply = match is_large {
                true => refused(E::MessageTooLarge),
                false => written(0),
            };
            answer(w, 0, reply);
        }
    };
    for percent in 1..100 {
        w.queues.reset_ratio(TOPIC, 1.0);
        let (mut split, mut all) = (0, 0);
        for _ in 0..1000 {
            let value = match dice.roll() % 100 < percent {
                // This gets about 0.6 times as large.
                true => (0..25)
                    .flat_map(|_| ((dice.roll() % 1000) as i32).to_be_bytes())
                    .collect(),
                false => random_bytes(&dice, 100),
            };
            let sent = w.try_append(TOPIC, Some(0), 0, None, Some(&value));
            drop(sent.expect("there is memory"));
            let more = look(&mut w);
            (split, all) = (split + more.0, all + more.1);
        }
        w.sleep(ms(10));
        let more = look(&mut w);
        (split, all) = (split + more.0, all + more.1);
        assert!(
            split * 10 < all,
            "{split} of {all} batches were too large with {percent} %"
        );
        // Not in Java: they are also not a lot smaller than they could be.
        assert!(
            all < 200,
            "{all} batches for 100 kB in batches of 1 kB with {percent} %"
        );
    }
}

/// Java: RecordAccumulatorTest.testSoonToExpireBatchesArePickedUpForExpiry
#[test]
fn a_batch_is_sent_even_if_it_expires_soon() {
    let mut w = world(config(1025 + HEADER, 10 * 1025, ms(500)));
    drop(w.append(&tp(0)));
    assert_eq!(send(&mut w), []);
    w.sleep(ms(501));
    assert_eq!(send(&mut w), [(0, vec![0])]);
    drop(w.append(&tp(1)));
    w.sleep(ms(2000));
    assert_eq!(send(&mut w), [(0, vec![1])]);
}

/// Java sends a batch that is too old if it comes by before it is looked at, and we do not.
/// Java: RecordAccumulatorTest.testExpiredBatchesRetry
#[test]
fn a_batch_that_waits_for_a_retry_expires() {
    for has_to_wait in [false, true] {
        let mut w = world(ProducerConfig {
            delivery_timeout: Some(ms(4500)),
            ..config(1025 + HEADER, 10 * 1025, ms(3000))
        });
        let mut sent = w.append(&tp(0));
        w.sleep(ms(3000));
        assert_eq!(send(&mut w), [(0, vec![0])]);
        w.sleep(ms(1000));
        answer(&mut w, 0, refused(E::RequestTimedOut));
        if has_to_wait {
            w.away(BROKER, ms(1000));
        }
        w.sleep(ms(500));
        assert_eq!(send(&mut w), []);
        assert!(is_expired(&mut sent));
    }
}

/// Java: RecordAccumulatorTest.testReadyAndDrainWhenABatchIsBeingRetried
#[test]
fn a_newer_leader_ends_the_pause() {
    let mut w = World::with_backoff(
        ProducerConfig {
            delivery_timeout: Some(EVER),
            ..config(10, 10 * 1024, ms(10))
        },
        ms(100),
        ms(1000),
    );
    let new_epoch = |w: &World, epoch| w.set_leader(&tp(0), Some(BROKER), Some(epoch));
    let seen = |w: &World| {
        let batch = &w.part(&tp(0)).sent[0];
        (batch.leader_epoch, batch.leader_since)
    };
    new_epoch(&w, 100);
    drop(w.append(&tp(0)));
    w.sleep(ms(11));
    assert_eq!(send(&mut w), [(0, vec![0])]);
    assert_eq!(seen(&w), (Some(100), 0));
    let fail = |w: &mut World| answer(w, 0, refused(E::RequestTimedOut));
    fail(&mut w);
    // Too early.
    w.sleep(ms(1));
    assert_eq!(send(&mut w), []);
    // Still, but there is a new leader.
    w.sleep(ms(1));
    new_epoch(&w, 101);
    assert_eq!(send(&mut w), [(0, vec![0])]);
    assert_eq!(seen(&w), (Some(101), 1));
    fail(&mut w);
    // Late enough for the same leader.
    w.sleep(ms(2000));
    assert_eq!(send(&mut w), [(0, vec![0])]);
    assert_eq!(seen(&w), (Some(101), 1));
    fail(&mut w);
    // Late enough, and there is a new leader.
    w.sleep(ms(2000));
    new_epoch(&w, 102);
    assert_eq!(send(&mut w), [(0, vec![0])]);
    assert_eq!(seen(&w), (Some(102), 3));
}

/// Java: RecordAccumulatorTest.testDrainWithANodeThatDoesntHostAnyPartitions
#[test]
fn a_broker_without_partitions_gets_nothing() {
    let mut w = world(config(10, 10 * 1024, Duration::ZERO));
    drop(w.append(&tp(2)));
    assert_eq!(send(&mut w), [(1, vec![2])]);
    answer(&mut w, 2, written(0));
    w.set_leader(&tp(2), Some(0), None);
    drop(w.append(&tp(2)));
    assert_eq!(send(&mut w), [(0, vec![2])]);
    answer(&mut w, 2, written(1));
    assert_eq!(send(&mut w), []);
}

/// Java: RecordAccumulatorTest.testProduceRequestResultAwaitAllDependents
#[test]
fn a_flush_waits_for_all_parts_of_a_split_batch() {
    let new = || Outcome::new(TOPIC.into(), 0);
    let done = || Done::Written {
        base: Some(0),
        time: None,
    };
    let (whole, first, second) = (new(), new(), new());
    whole.finish(Done::Split(vec![(0, first.clone()), (1, second.clone())]));
    let mut all = Box::pin(whole.finished());
    assert!((&mut all).now_or_never().is_none());
    first.finish(done());
    assert!((&mut all).now_or_never().is_none());
    second.finish(done());
    assert!(all.now_or_never().is_some());
}

/// Java: CompressionRatioEstimatorTest.testUpdateEstimation
#[test]
fn a_worse_ratio_is_learned_faster_than_a_better_one() {
    let w = World::new(ProducerConfig {
        compression: KafkaCompression::Zstd,
        ..config(1024, 10 * 1024, ms(10))
    });
    let topic = w.queues.topic(TOPIC).unwrap();
    let cases = [
        (0.8, 0.84, 0.85),
        (0.6, 0.7, 0.7),
        (0.6, 0.4, 0.595),
        (0.004, 0.001, 0.001),
    ];
    for (before, seen, after) in cases {
        expect_ratio(&w.queues, before);
        w.queues.learn_ratio(TOPIC, seen);
        let ratio = w.queues.ratio(topic).unwrap();
        assert!(ratio >= seen);
        assert!((ratio - after).abs() < 1e-6, "{ratio} instead of {after}");
    }
}

/// Not in Java's tests, but its `MemoryRecordsBuilder` counts only the records. With the header, small batches would look
/// as if they got larger by the compression, and the next ones would be sent almost empty.
#[test]
fn small_batches_say_nothing_bad_about_the_compression() {
    let mut w = world(ProducerConfig {
        compression: KafkaCompression::Lz4,
        ..config(16 * 1024, 1 << 20, Duration::ZERO)
    });
    for _ in 0..300 {
        drop(w.append_with(&tp(0), KEY, &[0; 200]));
        assert_eq!(send(&mut w), [(0, vec![0])]);
        accept_all(&mut w);
    }
    let topic = w.queues.topic(TOPIC).unwrap();
    let ratio = w.queues.ratio(topic).unwrap();
    assert!(ratio < 0.3, "{ratio}");
}

/// Not in Java's tests, but `splitAndReenqueue` does it.
#[test]
fn a_batch_that_was_too_large_and_got_larger_by_compression_makes_us_careful() {
    let mut w = world(ProducerConfig {
        compression: KafkaCompression::Gzip,
        ..config(200, 1 << 20, Duration::ZERO)
    });
    expect_ratio(&w.queues, 0.1);
    for _ in 0..2 {
        let value = random_bytes(&w.queues.dice, 20);
        let sent = w.try_append(TOPIC, Some(0), 0, None, Some(&value));
        drop(sent.expect("there is memory"));
    }
    assert_eq!(send(&mut w), [(0, vec![0])]);
    let batch = &w.in_flight[0].batches[0];
    let raw = 2 * (1 + record_size(0, 0, None, Some(&[0; 20]), HeadersRef::default()));
    let ratio = (batch.size - HEADER) as f32 / raw as f32;
    assert!(ratio > 1.0);
    answer(&mut w, 0, refused(E::MessageTooLarge));
    let topic = w.queues.topic(TOPIC).unwrap();
    assert_eq!(w.queues.ratio(topic), Some(ratio));
}

/// Not in Java's tests, but `batchReady` does it.
#[test]
fn everything_is_sent_when_somebody_waits_for_memory() {
    let mut w = world(config(1024, 1024, ms(3000)));
    let mut sent = w.append(&tp(0));
    assert_eq!(send(&mut w), []);
    let refused = w.try_append(TOPIC, Some(1), 0, None, Some(VALUE));
    let Err(Refusal::Memory(size)) = refused else {
        panic!("there is no memory for a second batch");
    };
    let memory = w.queues.memory.clone();
    let mut wait = Box::pin(Memory::get(&memory, size, || ()));
    assert!((&mut wait).now_or_never().is_none());
    assert_eq!(send(&mut w), [(0, vec![0])]);
    answer(&mut w, 0, written(0));
    assert_eq!(offset(&mut sent), Some(0));
    assert!(wait.now_or_never().is_some());
}
