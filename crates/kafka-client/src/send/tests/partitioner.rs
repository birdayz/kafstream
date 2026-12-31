//! `BuiltInPartitionerTest`, and what `RecordAccumulatorTest` has about it
//!
//! Java's tests replace the random numbers. Here they follow from a seed, and a topic with many partitions makes sure that
//! the next one is another one.

use super::super::batch::HEADER;
use super::super::partitioner::{Load, pick};
use super::*;

const MANY: u32 = 1000;

fn config(batch_size: usize, linger: Duration) -> ProducerConfig {
    ProducerConfig {
        batch_size,
        linger,
        request_timeout: Duration::ZERO,
        delivery_timeout: Some(ms(3200)),
        enable_idempotence: Some(false),
        ..Default::default()
    }
}

/// Adds a record without a key, and says where it went.
fn append(w: &World, topic: &str, size: usize) -> i32 {
    let sent = w.try_append(topic, None, 0, None, Some(&vec![0; size]));
    sent.expect("it can be added").partition()
}

fn accept_all(w: &mut World) {
    while let Some(wire) = w.in_flight.front() {
        let all = wire.batches.iter();
        let all: Vec<_> = all.map(|b| (b.partition.clone(), written(0))).collect();
        w.respond(&all);
    }
}

/// Java: BuiltInPartitionerTest.testStickyPartitioning
#[test]
fn a_partition_stays_until_it_has_got_a_batch() {
    let record = 12;
    let w = World::new(config(HEADER + 3 * record, ms(10)));
    w.set_topic("many", MANY);
    let chosen: Vec<_> = (0..12).map(|_| append(&w, "many", 5)).collect();
    for (i, three) in chosen.chunks(3).enumerate() {
        assert_eq!(three, [three[0]; 3]);
        assert!(i == 0 || chosen[3 * i - 1] != three[0]);
    }
    // Switching also works with a single partition.
    let w = World::new(config(1, ms(10)));
    w.set_topic("one", 1);
    for _ in 0..10 {
        assert_eq!(append(&w, "one", 30), 0);
    }
    assert_eq!(w.waiting(&("one".into(), 0)), 10);
}

/// Java: BuiltInPartitionerTest.unavailablePartitionsTest
#[test]
fn partitions_without_a_leader_are_avoided() {
    for partitioner_adaptive_partitioning in [false, true] {
        let w = World::new(ProducerConfig {
            partitioner_adaptive_partitioning,
            ..config(1, ms(10))
        });
        w.set_topic("a", 3);
        w.set_leader(&("a".into(), 1), None, None);
        let chosen: BTreeSet<_> = (0..100).map(|_| append(&w, "a", 5)).collect();
        assert_eq!(chosen, [0, 2].into());

        w.set_topic("b", 2);
        w.set_leader(&("b".into(), 0), None, None);
        assert!((0..100).all(|_| append(&w, "b", 5) == 1));

        // It is better than nothing.
        w.set_topic("c", 1);
        w.set_leader(&("c".into(), 0), None, None);
        assert!((0..2).all(|_| append(&w, "c", 5) == 0));
        w.set_topic("d", 3);
        (0..3).for_each(|p| w.set_leader(&("d".into(), p), None, None));
        let chosen: BTreeSet<_> = (0..100).map(|_| append(&w, "d", 5)).collect();
        assert_eq!(chosen, [0, 1, 2].into());
    }
}

/// Java: BuiltInPartitionerTest.adaptivePartitionsTest
#[test]
fn a_partition_is_chosen_the_more_often_the_shorter_its_queue_is() {
    let waiting = [5, 0, 3, 0, 1];
    let load = waiting.iter().enumerate().map(|(i, waiting)| Load {
        partition: i as u32,
        available: true,
        waiting: *waiting,
        slow: false,
    });
    let weights = waiting.map(|n| 6 - n);
    let mut chosen = [0; 5];
    for dice in 0..2 * weights.iter().sum::<u32>() {
        chosen[pick(dice, load.clone(), true) as usize] += 1;
    }
    assert_eq!(chosen, weights.map(|n| 2 * n));
    let mut chosen = [0; 5];
    for dice in 0..50 {
        chosen[pick(dice, load.clone(), false) as usize] += 1;
    }
    assert_eq!(chosen, [10; 5]);
}

/// Java refuses 0 there, and never gets it because `KafkaProducer` takes 1 instead.
/// Java: BuiltInPartitionerTest.testStickyBatchSizeMoreThatZero
#[test]
fn without_a_batch_size_each_record_is_a_batch() {
    let w = World::new(config(0, ms(10)));
    assert_eq!(w.queues.sticky_size(), 1);
    w.set_topic(TOPIC, MANY);
    let chosen: Vec<_> = (0..10).map(|_| append(&w, TOPIC, 0)).collect();
    assert!(chosen.windows(2).all(|two| two[0] != two[1]));
    let before = w.waiting(&tp(0));
    let _ = [30, 30].map(|n| w.append_with(&tp(0), b"key", &vec![0; n]));
    assert_eq!(w.waiting(&tp(0)), before + 2);
}

/// Java: RecordAccumulatorTest.testUniformBuiltInPartitioner
#[test]
fn a_partition_changes_when_its_batch_is_complete() {
    let w = World::new(ProducerConfig {
        partitioner_adaptive_partitioning: false,
        ..config(1024, Duration::ZERO)
    });
    w.set_topic(TOPIC, MANY);
    let first = append(&w, TOPIC, 5);
    // It has got enough with this one, but its last batch has room.
    assert_eq!(append(&w, TOPIC, 1024), first);
    // Now the last batch is complete, so this and all others go somewhere else.
    let mut last = first;
    for _ in 0..10 {
        let next = append(&w, TOPIC, 1024);
        assert_ne!(next, last);
        last = next;
    }
}

/// The partitions 0 and 1 are at broker 0, and partition 2 is at broker 1.
fn world(config: ProducerConfig) -> World {
    let w = World::new(config);
    w.set_topic(TOPIC, 3);
    w.set_leader(&tp(2), Some(1), None);
    w
}

/// Each record is a batch.
const LARGE: usize = 128;

fn with_slow_brokers() -> World {
    world(ProducerConfig {
        partitioner_availability_timeout: ms(100),
        ..config(LARGE, Duration::ZERO)
    })
}

fn add_one_to_each(w: &World) {
    for p in 0..3 {
        let sent = w.try_append(TOPIC, Some(p), 0, None, Some(&[0; LARGE]));
        drop(sent.expect("it can be added"));
    }
}

/// Broker 0 takes nothing for so long that it counts as slow. Broker 1 does.
fn slow_down(w: &mut World) {
    w.away(0, ms(100_000));
    add_one_to_each(w);
    w.run_once();
    accept_all(w);
    w.sleep(ms(200));
    for _ in 0..2 {
        w.run_once();
    }
    // The partition only changes after a record.
    append(w, TOPIC, LARGE);
    append(w, TOPIC, LARGE);
}

fn chosen(w: &World) -> BTreeSet<i32> {
    (0..30).map(|_| append(w, TOPIC, LARGE)).collect()
}

/// Java: RecordAccumulatorTest.testAdaptiveBuiltInPartitioner
#[test]
fn short_queues_and_fast_brokers_are_preferred() {
    let waiting = [1, 7, 2];
    let weights = waiting.map(|n| 8 - n);
    let mut chosen = [0; 3];
    for seed in 0..1400 {
        let w = world(config(LARGE, Duration::ZERO));
        for _ in 0..seed {
            w.queues.dice.roll();
        }
        for (p, n) in waiting.iter().enumerate() {
            for _ in 0..*n {
                let sent = w.try_append(TOPIC, Some(p as u32), 0, None, Some(&[0; LARGE]));
                drop(sent.expect("it can be added"));
            }
            assert_eq!(w.waiting(&tp(p as i32)), *n);
        }
        chosen[append(&w, TOPIC, LARGE) as usize] += 1;
    }
    for (n, weight) in chosen.into_iter().zip(weights) {
        assert!(n > 80 * weight && n < 120 * weight, "{chosen:?}");
    }

    let mut w = with_slow_brokers();
    slow_down(&mut w);
    assert_eq!(self::chosen(&w), [2].into());
}

/// Not in Java's tests, but it only looks at brokers that something waits for.
#[test]
fn a_slow_broker_gets_another_chance() {
    // It takes something again.
    let mut w = with_slow_brokers();
    slow_down(&mut w);
    w.away.clear();
    w.run_once();
    w.run_once();
    append(&w, TOPIC, LARGE);
    assert_eq!(chosen(&w), [0, 1, 2].into());

    // Everything that waits for it is too old, so nobody asks it any more.
    let mut w = with_slow_brokers();
    slow_down(&mut w);
    w.sleep(ms(3200));
    w.run_once();
    accept_all(&mut w);
    w.run_once();
    append(&w, TOPIC, LARGE);
    assert_eq!(chosen(&w), [0, 1, 2].into());

    // Another broker is the leader of one of its partitions now.
    let mut w = with_slow_brokers();
    slow_down(&mut w);
    w.set_leader(&tp(0), Some(1), None);
    w.run_once();
    append(&w, TOPIC, LARGE);
    assert_eq!(chosen(&w), [0, 2].into());
}

/// Java: RecordAccumulatorTest.testBuiltInPartitionerFractionalBatches
#[test]
fn no_small_batches_stay_behind() {
    const SIZE: usize = 512;
    let mut w = world(config(SIZE, ms(10)));
    for _ in 0..10 {
        // About two thirds of a batch.
        for _ in 0..SIZE * 2 / 3 / 32 {
            append(&w, TOPIC, 32);
        }
        w.sleep(ms(10));
        w.run_once();
        assert_eq!(w.in_flight.len(), 1);
        let [batch] = &w.in_flight[0].batches[..] else {
            panic!("more than one batch");
        };
        assert!(batch.size > SIZE / 2 && batch.size < SIZE);
        accept_all(&mut w);
    }
}
