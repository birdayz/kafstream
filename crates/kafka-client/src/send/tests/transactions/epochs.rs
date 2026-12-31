//! Sequence numbers, and when a producer needs a new epoch or a new ID.

use super::*;
use crate::send::sequences::Part;

const BOTH: [bool; 2] = [false, true];
/// The last epoch that a producer ID can have.
const LAST_EPOCH: Identity = Identity {
    epoch: i16::MAX,
    ..PRODUCER
};
const NEXT_ID: Identity = Identity {
    id: PRODUCER.id + 1,
    epoch: 0,
};

/// Sends a batch with one record, and leaves it without an answer.
fn send(w: &mut World, tp: &TopicPartition) -> Sent {
    let sent = w.append(tp);
    let before = w.in_flight.len();
    w.run_once();
    assert_eq!(w.in_flight.len(), before + 1);
    sent
}

/// This request gets its answer before the older ones.
fn respond_to(w: &mut World, i: usize, tp: &TopicPartition, answer: PartitionProduceResponse) {
    let wire = w.in_flight.remove(i).expect("it is on its way");
    assert!(wire.batch(tp).is_some());
    w.in_flight.push_front(wire);
    w.respond(&[(tp.clone(), answer)]);
}

/// Epoch and number of all batches that were sent.
fn stamps(w: &World, tp: &TopicPartition) -> Vec<(i16, i32)> {
    let sent = w.part(tp).sent.iter().filter_map(|b| b.stamp);
    sent.map(|s| (s.by.epoch, s.sequence)).collect()
}

fn next_sequence(w: &World, tp: &TopicPartition) -> i32 {
    w.part(tp).next_sequence
}

fn part_mut<'a>(w: &'a mut World, tp: &TopicPartition) -> &'a mut Part {
    let id = w.part(tp).partition.id;
    w.sender.parts.get_mut(&id).unwrap()
}

fn new_part() -> Part {
    let w = World::new(config(false));
    let partition = w.queues.topic(TOPIC).unwrap().partitions.get(0).unwrap();
    Part::new(partition.clone())
}

/// Java: TransactionManagerTest.testDefaultSequenceNumber,
/// Java: TransactionManagerTest.testSequenceNumberOverflow
#[test]
fn numbers_count_records_and_go_around() {
    let mut part = new_part();
    assert_eq!(part.next_sequence, 0);
    assert_eq!(part.stamp(PRODUCER, 3, false).sequence, 0);
    assert_eq!(part.next_sequence, 3);

    let mut part = new_part();
    part.stamp(PRODUCER, i32::MAX as u32, false);
    assert_eq!(part.next_sequence, i32::MAX);
    assert_eq!(part.stamp(PRODUCER, 100, false).sequence, i32::MAX);
    assert_eq!(part.next_sequence, 99);
    part.stamp(PRODUCER, i32::MAX as u32, false);
    assert_eq!(part.next_sequence, 98);
}

#[test]
fn a_refused_batch_leaves_no_gap_even_when_numbers_go_around() {
    let mut part = new_part();
    let before = i32::MAX as u32 - 1;
    part.stamp(PRODUCER, before, true);
    let failed = part.stamp(PRODUCER, 5, true);
    assert_eq!((failed.sequence, part.next_sequence), (i32::MAX - 1, 3));
    part.close_gap(failed, 5);
    assert_eq!(part.next_sequence, i32::MAX - 1);
}

/// Java: TransactionManagerTest.testBumpEpochAndResetSequenceNumbersAfterUnknownProducerId
#[test]
fn a_broker_that_has_forgotten_us_gets_a_new_epoch() {
    for v2 in BOTH {
        let mut w = idempotent(v2, PRODUCER);
        w.established(0);
        let mut sent: Vec<_> = (0..5).map(|_| send(&mut w, &tp(0))).collect();
        assert_eq!(next_sequence(&w, &tp(0)), 5);
        w.respond(&[(tp(0), written(500).with_log_start_offset(0))]);
        assert_eq!(offset(&mut sent[0]), Some(500));
        let forgotten = refused(E::UnknownProducerId).with_log_start_offset(500);
        w.respond(&[(tp(0), forgotten)]);
        assert!(!sent[1].is_done(), "it is sent again");
        w.run_until(|w| w.txn().identity == NEXT_EPOCH);
        assert_eq!(stamps(&w, &tp(0)), [(2, 0), (2, 1), (2, 2), (2, 3)]);
    }
}

/// Java: TransactionManagerTest.testBatchFailureAfterProducerReset
#[test]
fn after_the_last_epoch_there_is_a_new_id() {
    for v2 in BOTH {
        let mut w = idempotent(v2, LAST_EPOCH);
        for p in [tp(0), tp(1)] {
            drop(send(&mut w, &p));
            w.respond(&[(p, written(0))]);
        }
        let mut sent = [send(&mut w, &tp(0)), send(&mut w, &tp(1))];
        assert_eq!(next_sequence(&w, &tp(0)), 2);
        assert_eq!(next_sequence(&w, &tp(1)), 2);
        let forgotten = refused(E::UnknownProducerId).with_log_start_offset(400);
        w.respond(&[(tp(0), forgotten)]);
        w.respond(&[(tp(1), refused(E::NotLeaderOrFollower))]);
        w.run_once();
        assert!(!w.txn().identity.is_valid());
        w.run_once();
        assert!(w.in_flight.is_empty(), "without an ID, nothing is sent");
        assert_eq!((w.waiting(&tp(0)), w.waiting(&tp(1))), (1, 1));

        w.answer(Answer::ProducerId {
            code: 0,
            new: NEXT_ID,
        });
        w.run_until(|w| !w.in_flight.is_empty());
        // Only the numbers of the partition with the error start again.
        assert_eq!(next_sequence(&w, &tp(0)), 1);
        assert_eq!(next_sequence(&w, &tp(1)), 2);
        let wire = &w.in_flight[0];
        let stamp = |p| wire.batch(&p).map(|b| (b.by, b.sequence));
        assert_eq!(stamp(tp(0)), Some((NEXT_ID, 0)));
        assert_eq!(stamp(tp(1)), Some((LAST_EPOCH, 1)));
        w.respond(&[(tp(0), written(500)), (tp(1), written(1))]);
        assert_eq!(sent.each_mut().map(offset), [Some(500), Some(1)]);
    }
}

/// Java: TransactionManagerTest.testBatchCompletedAfterProducerReset
#[test]
fn batches_with_the_old_id_can_still_succeed() {
    for v2 in BOTH {
        let mut w = idempotent(v2, LAST_EPOCH);
        w.established(0);
        drop(send(&mut w, &tp(0)));
        drop(send(&mut w, &tp(1)));
        drop(send(&mut w, &tp(0)));
        assert_eq!(next_sequence(&w, &tp(0)), 2);
        respond_to(&mut w, 1, &tp(1), refused(E::OutOfOrderSequenceNumber));
        w.prepare_producer_id(None, NEXT_ID.id, NEXT_ID.epoch);
        w.run_until(|w| w.txn().identity == NEXT_ID);

        respond_to(&mut w, 0, &tp(0), written(500));
        assert_eq!(next_sequence(&w, &tp(0)), 2);
        assert_eq!(w.part(&tp(0)).last_acked, Some(0));
        assert_eq!(stamps(&w, &tp(0)), [(LAST_EPOCH.epoch, 1)]);
        respond_to(&mut w, 0, &tp(0), written(501));
        // The next one is the first one of the new ID.
        drop(send(&mut w, &tp(0)));
        let batch = w.in_flight.back().unwrap().batch(&tp(0)).unwrap();
        assert_eq!((batch.by, batch.sequence), (NEXT_ID, 0));
        assert_eq!(w.part(&tp(0)).last_acked, None);
    }
}

/// Java: TransactionManagerTest.testDuplicateSequenceAfterProducerReset
#[test]
fn a_batch_that_we_gave_up_on_blocks_only_its_epoch() {
    for v2 in BOTH {
        let config = ProducerConfig {
            max_in_flight_requests_per_connection: 5,
            request_timeout: ms(10_000),
            delivery_timeout: Some(ms(15_000)),
            ..config(false)
        };
        let mut w = idempotent_with(config, v2, PRODUCER);
        let mut first = send(&mut w, &tp(0));
        assert_eq!(next_sequence(&w, &tp(0)), 1);
        w.sleep(ms(10_000));
        w.disconnect(BROKER); // the request has timed out
        assert!(w.in_flight.is_empty());
        assert_eq!(stamps(&w, &tp(0)), [(1, 0)]);
        w.run_once(); // again
        assert_eq!(w.in_flight.len(), 1);
        assert_eq!(stamps(&w, &tp(0)), [(1, 0)]);
        assert_eq!(next_sequence(&w, &tp(0)), 1);

        w.sleep(ms(5000));
        w.run_once();
        assert!(matches!(error(&mut first), Error::Expired(_)));
        assert!(w.txn().in_flight().is_none());
        assert_eq!(w.in_flight.len(), 1);
        w.run_once();
        assert_eq!(w.txn().identity, NEXT_EPOCH);
        assert_eq!(next_sequence(&w, &tp(0)), 0);

        let second = send(&mut w, &tp(0));
        assert_eq!(stamps(&w, &tp(0)), [(2, 0)]);
        assert_eq!(next_sequence(&w, &tp(0)), 1);
        w.sleep(ms(5000));
        w.disconnect(BROKER); // both have timed out
        assert_eq!(stamps(&w, &tp(0)), [(2, 0)]);
        assert_eq!(w.waiting(&tp(0)), 1);
        assert!(!second.is_done());
    }
}

/// Java: TransactionManagerTest.testProducerIdReset
#[test]
fn a_new_id_counts_only_for_partitions_that_need_it() {
    for v2 in BOTH {
        let mut w = idempotent(v2, LAST_EPOCH);
        for _ in 0..3 {
            drop((w.append(&tp(0)), w.append(&tp(1))));
        }
        w.run_once();
        w.respond(&[(tp(0), written(0)), (tp(1), written(0))]);
        assert_eq!(next_sequence(&w, &tp(0)), 3);
        assert_eq!(next_sequence(&w, &tp(1)), 3);
        w.txn().bump_required = true;
        part_mut(&mut w, &tp(0)).renumber = true;
        w.prepare_producer_id(None, NEXT_ID.id, NEXT_ID.epoch);
        w.run_until(|w| w.txn().identity == NEXT_ID);
        w.run_once();
        assert_eq!(next_sequence(&w, &tp(0)), 0);
        assert_eq!(next_sequence(&w, &tp(1)), 3);
    }
}

/// Java: TransactionManagerTest.testBumpEpochAfterTimeoutWithoutPendingInflightRequests
#[test]
fn a_new_epoch_is_only_there_if_something_is_unclear() {
    for v2 in BOTH {
        let mut w = idempotent(v2, PRODUCER);
        w.run_once();
        assert_eq!(w.txn().identity, PRODUCER);
        drop(send(&mut w, &tp(0)));
        assert_eq!(next_sequence(&w, &tp(0)), 1);
        w.respond(&[(tp(0), written(500))]);
        assert_eq!(w.part(&tp(0)).last_acked, Some(0));
        // All that is unclear was written.
        part_mut(&mut w, &tp(0)).mark_unresolved(0);
        w.run_once();
        assert_eq!(w.txn().identity, PRODUCER);
        assert_eq!(w.part(&tp(0)).unresolved, None);

        let sent = send(&mut w, &tp(0));
        assert_eq!(next_sequence(&w, &tp(0)), 2);
        w.sleep(ms(3000));
        w.run_once();
        assert!(sent.is_done());
        assert_eq!(w.part(&tp(0)).unresolved, Some(2));
        w.run_until(|w| w.txn().identity == NEXT_EPOCH);
        assert_eq!(w.part(&tp(0)).unresolved, None);
    }
}

/// Three batches, each one second after the last, and no answers. The first one is given up.
fn three_batches(v2: bool) -> (World, [Sent; 3]) {
    let mut w = idempotent(v2, PRODUCER);
    w.established(0);
    let sent = [(); 3].map(|()| {
        let sent = send(&mut w, &tp(0));
        w.sleep(ms(1000));
        sent
    });
    assert_eq!(next_sequence(&w, &tp(0)), 3);
    w.run_once();
    assert_eq!(sent.each_ref().map(Sent::is_done), [true, false, false]);
    w.run_once();
    assert_eq!(w.txn().identity, PRODUCER);
    assert!(w.part(&tp(0)).unresolved.is_some());
    (w, sent)
}

/// Java: TransactionManagerTest.testNoProducerIdResetAfterLastInFlightBatchSucceeds
#[test]
fn a_later_success_says_that_all_before_were_written() {
    for v2 in BOTH {
        let (mut w, sent) = three_batches(v2);
        w.sleep(ms(1000));
        w.run_once();
        assert_eq!(sent.each_ref().map(Sent::is_done), [true, true, false]);
        w.run_once();
        assert_eq!(w.txn().identity, PRODUCER);
        assert!(w.part(&tp(0)).unresolved.is_some());
        respond_to(&mut w, 2, &tp(0), written(500));
        w.run_once();
        assert_eq!(w.txn().identity, PRODUCER);
        assert_eq!(w.part(&tp(0)).unresolved, None);
        assert_eq!(next_sequence(&w, &tp(0)), 3);
    }
}

/// Java: TransactionManagerTest.testEpochBumpAfterLastInFlightBatchFailsIdempotentProducer
#[test]
fn an_unclear_end_needs_a_new_epoch() {
    for v2 in BOTH {
        let (mut w, sent) = three_batches(v2);
        respond_to(&mut w, 1, &tp(0), written(500));
        w.run_once();
        assert_eq!(w.txn().identity, PRODUCER);
        assert!(w.part(&tp(0)).unresolved.is_some());
        w.sleep(ms(2000));
        w.run_until(|w| w.txn().identity == NEXT_EPOCH);
        assert!(sent.iter().all(Sent::is_done));
        assert_eq!(w.part(&tp(0)).unresolved, None);
        assert_eq!(next_sequence(&w, &tp(0)), 0);
    }
}

/// Java: TransactionManagerTest.testMaybeResolveSequencesTransactionalProducer
#[test]
fn an_unclear_end_is_abortable_if_there_can_be_a_new_epoch() {
    for (v2, can_bump) in [(false, true), (true, true), (true, false), (false, false)] {
        let mut w = World::new(config(true));
        w.can_bump = can_bump;
        w.txn().set_v2(v2);
        let mut w = initialize(w);
        w.sender.begin().unwrap();
        if !v2 {
            add(&mut w, &tp(0));
        }
        let sent = send(&mut w, &tp(0));
        assert_eq!(next_sequence(&w, &tp(0)), 1);
        w.sleep(ms(3000));
        w.run_once();
        assert!(sent.is_done());
        assert_eq!(w.part(&tp(0)).unresolved, Some(1));
        w.run_once();
        let state = match v2 || can_bump {
            true => State::AbortableError,
            false => State::FatalError,
        };
        assert_eq!(w.txn().state, state);
    }
}

/// Java: TransactionManagerTest.testEpochUpdateAfterBumpFromEndTxnResponseInV2,
/// Java: TransactionManagerTest.testProducerIdAndEpochUpdateAfterOverflowFromEndTxnResponseInV2
#[test]
fn with_version_2_the_end_says_who_we_are_next() {
    for (is_commit, next) in [(false, NEXT_EPOCH), (true, NEXT_ID)] {
        let mut w = initialized(true);
        w.sender.begin().unwrap();
        write(&mut w, &tp(0), 0);
        let end = match is_commit {
            true => w.sender.commit().unwrap(),
            false => w.sender.abort().unwrap(),
        };
        w.prepare_end(is_commit, None, Some(next));
        w.finish(&end).unwrap();
        assert_eq!(w.txn().identity, next);
        w.sender.begin().unwrap();
        drop(send(&mut w, &tp(0)));
        let batch = &w.in_flight[0].batches[0];
        assert_eq!((batch.by, batch.sequence), (next, 0));
    }
}

/// Java: TransactionManagerTest.testNoFailedBatchHandlingWhenTxnManagerIsInFatalError
#[test]
fn after_a_fatal_error_there_is_no_new_epoch() {
    for v2 in BOTH {
        let mut w = idempotent(v2, PRODUCER);
        drop(send(&mut w, &tp(0)));
        w.respond(&[(tp(0), refused(E::OutOfOrderSequenceNumber))]);
        w.run_until(|w| w.txn().identity == NEXT_EPOCH);
        w.txn().fatal_error(broken());
        w.respond(&[(tp(0), refused(E::TopicAuthorizationFailed))]);
        assert!(!w.txn().bump_required);
        w.run_once();
        assert_eq!(w.txn().identity, NEXT_EPOCH);
    }
}

/// Java: TransactionManagerTest.testInvalidProducerEpochFromProduce
#[test]
fn a_broker_that_refuses_the_epoch_can_be_cured() {
    let mut w = initialized(false);
    w.sender.begin().unwrap();
    add(&mut w, &tp(0));
    refuse(&mut w, &tp(0), E::InvalidProducerEpoch);
    assert_eq!(w.txn().state, State::AbortableError);
    let asked = w.asked.len();
    let abort = w.sender.abort().unwrap();
    w.prepare_end(false, None, None);
    w.prepare_producer_id(None, NEXT_EPOCH.id, NEXT_EPOCH.epoch);
    w.finish(&abort).unwrap();
    let asked = &w.asked[asked..];
    assert!(asked.len() == 2 && is_end(&asked[0]) && is_init(&asked[1]));
}

/// Java: TransactionManagerTest.testAbortTransactionAndReuseSequenceNumberOnError,
/// Java: TransactionManagerTest.testAbortTransactionAndResetSequenceNumberOnUnknownProducerId
#[test]
fn without_new_epochs_only_a_forgotten_partition_starts_again() {
    // The number of the refused batch is free again, or the broker has forgotten all numbers.
    for (e, next) in [(E::TopicAuthorizationFailed, 2), (E::UnknownProducerId, 0)] {
        let mut w = initialized_by_old_broker();
        w.sender.begin().unwrap();
        add(&mut w, &tp(1));
        write(&mut w, &tp(1), 0);
        add(&mut w, &tp(0));
        write(&mut w, &tp(0), 0);
        write(&mut w, &tp(0), 1);
        refuse(&mut w, &tp(0), e);
        assert_eq!(w.txn().state, State::AbortableError);
        let abort = w.sender.abort().unwrap();
        w.prepare_end(false, None, None);
        w.finish(&abort).unwrap();
        assert_eq!(w.txn().state, State::Ready);
        w.sender.begin().unwrap();
        add(&mut w, &tp(0));
        assert_eq!(next_sequence(&w, &tp(0)), next);
        assert_eq!(next_sequence(&w, &tp(1)), 1);
        drop(send(&mut w, &tp(0)));
        assert_eq!(stamps(&w, &tp(0)), [(1, next)]);
    }
}

/// Java: TransactionManagerTest.testBumpTransactionalEpochOnAbortableError,
/// Java: TransactionManagerTest.testBumpTransactionalEpochOnUnknownProducerIdError,
/// Java: TransactionManagerTest.testBumpTransactionalEpochOnTimeout
#[test]
fn after_an_error_the_next_transaction_has_a_new_epoch() {
    for e in [
        Some(E::TopicAuthorizationFailed),
        Some(E::UnknownProducerId),
        None,
    ] {
        let mut w = initialized(false);
        w.sender.begin().unwrap();
        add(&mut w, &tp(0));
        write(&mut w, &tp(0), 0);
        write(&mut w, &tp(0), 1);
        match e {
            Some(e) => refuse(&mut w, &tp(0), e),
            None => {
                let sent = send(&mut w, &tp(0));
                w.sleep(ms(10_000));
                w.disconnect(BROKER);
                w.away(BROKER, ms(100));
                w.run_until(|_| sent.is_done());
            }
        }
        assert_eq!(w.txn().state, State::AbortableError);
        let abort = w.sender.abort().unwrap();
        if e.is_none() {
            // The connection to the coordinator is gone as well.
            w.run_until(|w| w.txn().in_flight().is_some());
            w.answer(Answer::NotSent);
            w.sleep(ms(110));
            w.prepare_coordinator(Coordinator::Transaction, None);
        }
        w.prepare_end(false, None, None);
        w.prepare_producer_id(None, NEXT_EPOCH.id, NEXT_EPOCH.epoch);
        w.finish(&abort).unwrap();
        assert_eq!(w.txn().state, State::Ready);
        assert_eq!(w.txn().identity, NEXT_EPOCH);
        w.sender.begin().unwrap();
        add(&mut w, &tp(0));
        assert_eq!(next_sequence(&w, &tp(0)), 0);
    }
}

/// Java: TransactionManagerTest.testBumpTransactionalEpochOnRecoverableAddPartitionRequestError,
/// Java: TransactionManagerTest.testBumpTransactionalEpochOnRecoverableAddOffsetsRequestError
#[test]
fn a_coordinator_that_has_forgotten_us_gives_a_new_epoch() {
    for has_records in [false, true] {
        let mut w = initialized(false);
        w.sender.begin().unwrap();
        if has_records {
            add(&mut w, &tp(0));
            write(&mut w, &tp(0), 0);
            send_offsets(&mut w, &[tp(0)]);
            assert!(!w.txn().has_offsets_to_commit());
            w.prepare_add_offsets(E::UnknownProducerId);
        } else {
            w.txn().add_partition(&tp(0)).unwrap();
            w.prepare_add_partitions(&[(tp(0), Some(E::UnknownProducerId))]);
        }
        w.run_until(|w| w.txn().state == State::AbortableError);
        let abort = w.sender.abort().unwrap();
        if has_records {
            w.prepare_end(false, None, None);
        }
        w.prepare_producer_id(None, NEXT_EPOCH.id, NEXT_EPOCH.epoch);
        w.finish(&abort).unwrap();
        assert_eq!(w.txn().identity, NEXT_EPOCH);
        assert_eq!(w.txn().state, State::Ready);
    }
}

/// Java: TransactionManagerTest.testHealthyPartitionRetriesDuringEpochBump,
/// Java: TransactionManagerTest.testFailedInflightBatchAfterEpochBump
#[test]
fn a_healthy_partition_ends_its_old_epoch_first() {
    for v2 in BOTH {
        let mut w = idempotent(v2, PRODUCER);
        w.established(0);
        w.established(1);
        for p in [0, 0, 0, 1, 1] {
            drop(send(&mut w, &tp(p)));
        }
        assert_eq!(next_sequence(&w, &tp(0)), 3);
        assert_eq!(next_sequence(&w, &tp(1)), 2);
        respond_to(&mut w, 0, &tp(0), written(500));
        respond_to(&mut w, 2, &tp(1), written(500));
        let forgotten = refused(E::UnknownProducerId).with_log_start_offset(500);
        respond_to(&mut w, 0, &tp(0), forgotten);
        w.run_until(|w| w.txn().identity == NEXT_EPOCH);
        assert_eq!(stamps(&w, &tp(0)), [(2, 0), (2, 1)]);
        assert!(w.part(&tp(0)).sent[1].renumbered);
        assert_eq!(stamps(&w, &tp(1)), [(1, 1)]);
        assert!(!w.part(&tp(1)).sent[0].renumbered);

        // A new batch waits for the old one, even if that has to be sent again.
        let last = w.append(&tp(1));
        w.run_once();
        assert_eq!(w.waiting(&tp(1)), 1);
        let at = |w: &World| w.in_flight.iter().position(|r| r.batch(&tp(1)).is_some());
        let i = at(&w).unwrap();
        respond_to(&mut w, i, &tp(1), refused(E::NotLeaderOrFollower));
        assert_eq!(w.waiting(&tp(1)), 2);
        w.run_once();
        assert_eq!(w.waiting(&tp(1)), 1);
        assert_eq!(stamps(&w, &tp(1)), [(1, 1)]);
        let i = at(&w).unwrap();
        respond_to(&mut w, i, &tp(1), written(501));
        assert!(w.part(&tp(1)).sent.is_empty());

        // The first batch of the new epoch.
        w.run_until(|w| at(w).is_some());
        assert_eq!(w.waiting(&tp(1)), 0);
        assert_eq!(stamps(&w, &tp(1)), [(2, 0)]);
        assert_eq!(next_sequence(&w, &tp(1)), 1);
        let i = at(&w).unwrap();
        respond_to(&mut w, i, &tp(1), written(502));
        assert!(last.is_done());
        assert!(w.part(&tp(1)).sent.is_empty());
        assert_eq!(next_sequence(&w, &tp(1)), 1);
    }
}

/// Java: TransactionManagerTest.testNeedToTriggerEpochBumpFromClientDuringCoordinatorDisconnect
#[test]
fn what_the_coordinator_can_do_is_known_without_a_connection() {
    let mut w = initialized(false);
    assert!(w.txn().has_to_ask_for_epoch());
    w.sender.begin().unwrap();
    w.txn().add_partition(&tp(0)).unwrap();
    w.run_until(|w| w.txn().in_flight().is_some());
    w.answer(Answer::Lost);
    assert_eq!(w.txn().coordinator(Coordinator::Transaction), None);
    assert!(w.txn().has_to_ask_for_epoch());
}
