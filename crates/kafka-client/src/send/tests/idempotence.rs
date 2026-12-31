//! `SenderTest`: a producer that numbers its batches, without transactions.

use super::sender::config;
use super::*;
use crate::compression::KafkaCompression;
use crate::send::compress::Compress;

const ID: i64 = 343_434;

fn world(c: ProducerConfig) -> World {
    World::new(ProducerConfig {
        enable_idempotence: Some(true),
        ..c
    })
}

/// A producer that has got its ID and this epoch.
fn with_epoch(epoch: i16, c: ProducerConfig) -> World {
    let mut w = world(c);
    w.prepare_producer_id(None, ID, epoch);
    w.run_once();
    assert_eq!(w.txn().identity, Identity { id: ID, epoch });
    w
}

fn idempotent() -> World {
    with_epoch(0, config())
}

/// Epoch and number of the batches of a partition that have no answer yet, the oldest request first.
fn sent(w: &World, tp: &TopicPartition) -> Vec<(i16, i32)> {
    let all = w.in_flight.iter().filter_map(|r| r.batch(tp));
    all.map(|b| (b.by.epoch, b.sequence)).collect()
}

/// The numbers of those that wait to be sent again, in the order in which they are sent.
fn to_send_again(w: &World, tp: &TopicPartition) -> Vec<i32> {
    let waiting = w.part(tp).sent.iter().filter(|b| !b.in_flight);
    waiting.map(|b| b.stamp.unwrap().sequence).collect()
}

/// The next number of a partition, and the last one that is acknowledged.
pub(super) fn numbers(w: &World, tp: &TopicPartition) -> (i32, Option<i32>) {
    let part = w.part(tp);
    (part.next_sequence, part.last_acked)
}

/// Answers the oldest request, which has to have a batch with this number.
pub(super) fn answer(
    w: &mut World,
    tp: &TopicPartition,
    sequence: i32,
    r: PartitionProduceResponse,
) {
    let batch = w.in_flight[0].batch(tp).expect("it has the partition");
    assert_eq!(batch.sequence, sequence);
    w.respond(&[(tp.clone(), r)]);
}

/// Adds a record and sends it.
fn send(w: &mut World, tp: &TopicPartition) -> Sent {
    let sent = w.append(tp);
    w.run_once();
    sent
}

fn unknown_producer(log_start: i64) -> PartitionProduceResponse {
    refused(E::UnknownProducerId).with_log_start_offset(log_start)
}

// The ID.

/// Java: SenderTest.testInitProducerIdRequest
#[test]
fn the_producer_gets_an_id() {
    let mut w = idempotent();
    assert_eq!(w.txn().identity, Identity { id: ID, epoch: 0 });
    let current = Identity::NONE;
    assert_eq!(w.asked, [Request::InitProducerId { current }]);
}

/// Java: SenderTest.testClusterAuthorizationExceptionInInitProducerIdRequest
#[test]
fn without_permission_for_an_id_it_can_be_tried_again() {
    let mut w = world(config());
    let mut early = w.append(&tp(0));
    w.prepare_producer_id(E::ClusterAuthorizationFailed, -1, -1);
    w.run_once();
    let denied = Some(E::ClusterAuthorizationFailed);
    assert!(w.txn().has_error() && !w.txn().has_fatal_error());
    assert_eq!(w.txn().last_error.as_ref().unwrap().code(), denied);
    assert_eq!(w.txn().identity, Identity::NONE);
    assert_eq!(w.refusal(&tp(0)).code(), denied);
    w.run_once();
    assert_eq!(error(&mut early).code(), denied);

    w.prepare_producer_id(None, ID, 0);
    w.run_once();
    assert!(!w.txn().has_error());
    assert_eq!(w.txn().identity, Identity { id: ID, epoch: 0 });
    let mut sent = send(&mut w, &tp(0));
    answer(&mut w, &tp(0), 0, written(0));
    assert_eq!(offset(&mut sent), Some(0));
}

/// Java: SenderTest.testSenderShouldRetryWithBackoffOnRetriableError
#[test]
fn there_is_a_pause_before_the_id_is_asked_for_again() {
    let backoff = ms(50);
    let mut w = World::with_backoff(
        ProducerConfig {
            enable_idempotence: Some(true),
            ..config()
        },
        backoff,
        backoff,
    );
    let start = w.now;
    for i in 0..2 {
        w.prepare_producer_id(E::CoordinatorLoadInProgress, -1, -1);
        w.run_once();
        assert_eq!(w.now - start, backoff * i);
    }
    w.prepare_producer_id(None, ID, 0);
    w.run_once();
    assert_eq!(w.now - start, backoff * 2);
    assert!(w.txn().identity.is_valid());
}

/// Java: SenderTest.testRetryWhenProducerIdChanges
#[test]
fn a_lost_batch_keeps_its_number() {
    let mut w = with_epoch(i16::MAX, config());
    let record = send(&mut w, &tp(0));
    assert_eq!(sent(&w, &tp(0)), [(i16::MAX, 0)]);
    w.disconnect(BROKER);
    assert_eq!(w.in_flight.len(), 0);
    w.run_once();
    assert_eq!(sent(&w, &tp(0)), [(i16::MAX, 0)]);
    assert!(!record.is_done());
    assert_eq!(numbers(&w, &tp(0)), (1, None));
}

/// Java: SenderTest.testResetOfProducerStateShouldAllowQueuedBatchesToDrain
#[test]
fn after_the_last_epoch_there_is_a_new_id() {
    let mut w = with_epoch(i16::MAX, config());
    let (mut first, mut second) = (w.append(&tp(0)), w.append(&tp(1)));
    w.run_once();
    assert_eq!(w.in_flight.len(), 1);
    w.respond(&[
        (tp(1), refused(E::NotLeaderOrFollower)),
        (tp(0), refused(E::OutOfOrderSequenceNumber)),
    ]);
    // Until the new ID is there, nothing is sent.
    w.run_once();
    assert_eq!(w.txn().identity, Identity::NONE);
    assert_eq!(w.in_flight.len(), 0);
    let new = Identity {
        id: ID + 1,
        epoch: 0,
    };
    w.answer(Answer::ProducerId { code: 0, new });
    w.run_once();
    assert_eq!(w.txn().identity, new);
    assert_eq!(w.in_flight.len(), 1);
    let old = Identity {
        id: ID,
        epoch: i16::MAX,
    };
    // The other one may have been written before, so it cannot get new numbers.
    for (tp, by) in [(tp(0), new), (tp(1), old)] {
        let batch = w.in_flight[0].batch(&tp).unwrap();
        assert_eq!((batch.by, batch.sequence), (by, 0));
    }
    assert!(!first.is_done() && !second.is_done());
    w.respond(&[(tp(0), written(3)), (tp(1), written(10))]);
    assert_eq!(offset(&mut first), Some(3));
    assert_eq!(offset(&mut second), Some(10));
    assert_eq!(numbers(&w, &tp(1)).0, 1);
}

/// The producer needs a new ID, and has two batches that were sent before.
fn needs_a_new_id() -> (World, [Sent; 2]) {
    let mut w = with_epoch(i16::MAX, config());
    let all = [w.append(&tp(0)), w.append(&tp(1))];
    w.run_once();
    w.respond(&[
        (tp(1), refused(E::NotLeaderOrFollower)),
        (tp(0), refused(E::OutOfOrderSequenceNumber)),
    ]);
    (w, all)
}

/// Java: SenderTest.testCloseWithProducerIdReset
#[test]
fn everything_is_sent_before_the_end_even_if_that_needs_a_new_id() {
    let (mut w, mut all) = needs_a_new_id();
    w.sender.close();
    w.prepare_producer_id(None, ID + 1, 1);
    w.run_until(|w| w.waiting(&tp(0)) + w.waiting(&tp(1)) == 0);
    assert!(!w.sender.is_finished());
    w.respond(&[(tp(0), written(0)), (tp(1), written(0))]);
    assert!(all.iter_mut().all(|sent| offset(sent) == Some(0)));
    assert!(w.sender.is_finished());
}

/// Java: SenderTest.testForceCloseWithProducerIdReset
#[test]
fn nothing_waits_for_a_new_id_if_the_producer_is_closed_by_force() {
    let (mut w, mut all) = needs_a_new_id();
    w.run_once();
    w.sender.close_by_force();
    w.run_once();
    assert!(w.sender.is_finished());
    assert!(!w.sender.has_incomplete());
    for sent in &mut all {
        assert!(matches!(error(sent), Error::State(_)));
    }
}

/// Java: SenderTest.testBatchesDrainedWithOldProducerIdShouldSucceedOnSubsequentRetry
#[test]
fn a_batch_keeps_its_epoch_until_it_is_written() {
    let mut w = idempotent();
    let (mut first, mut second) = (w.append(&tp(0)), w.append(&tp(1)));
    w.run_once();
    w.respond(&[
        (tp(1), refused(E::NotLeaderOrFollower)),
        (tp(0), refused(E::OutOfOrderSequenceNumber)),
    ]);
    assert!(!first.is_done());
    w.run_once();
    assert_eq!(w.txn().identity.epoch, 1);
    assert_eq!(sent(&w, &tp(0)), [(1, 0)]);
    assert_eq!(sent(&w, &tp(1)), [(0, 0)]);
    w.respond(&[
        (tp(0), written(0)),
        (tp(1), refused(E::NotLeaderOrFollower)),
    ]);
    assert_eq!(offset(&mut first), Some(0));
    assert!(!second.is_done());
    w.run_once();
    assert_eq!(sent(&w, &tp(1)), [(0, 0)]);
    answer(&mut w, &tp(1), 0, written(0));
    assert_eq!(offset(&mut second), Some(0));
    // This only changes with the next batch.
    assert_eq!(numbers(&w, &tp(1)).0, 1);
    assert_eq!(w.part(&tp(1)).owner.epoch, 0);
}

// Errors that are the end.

/// Java: SenderTest.testClusterAuthorizationExceptionInProduceRequest
/// Java: SenderTest.testUnsupportedVersionInProduceRequest
#[test]
fn some_errors_are_the_end_of_the_producer() {
    let denied = Reply::Answer(response(&[(tp(0), refused(E::ClusterAuthorizationFailed))]));
    let unsupported = Reply::Unsupported(Error::UnsupportedVersion("Produce".into()));
    for reply in [denied, unsupported] {
        let is_denied = matches!(reply, Reply::Answer(_));
        let is_it = |e: &Error| match e {
            Error::Earlier(e) if is_denied => e.code() == Some(E::ClusterAuthorizationFailed),
            Error::Earlier(e) => matches!(**e, Error::UnsupportedVersion(_)),
            _ => false,
        };
        let mut w = idempotent();
        let mut sent = send(&mut w, &tp(0));
        w.reply(reply);
        assert!(is_it(&Error::Earlier(Box::new(error(&mut sent)))));
        assert!(w.txn().has_fatal_error());
        assert!(is_it(&w.refusal(&tp(0))));
        w.run_once();
        assert!(is_it(&w.refusal(&tp(0))));
    }
}

/// Java: SenderTest.testCancelInFlightRequestAfterFatalError
#[test]
fn after_a_fatal_error_nothing_waits_for_an_answer() {
    let mut w = idempotent();
    let mut first = send(&mut w, &tp(0));
    let mut second = send(&mut w, &tp(1));
    assert_eq!(w.in_flight.len(), 2);
    let denied = Some(E::ClusterAuthorizationFailed);
    w.respond(&[(tp(0), refused(E::ClusterAuthorizationFailed))]);
    assert!(w.txn().has_fatal_error());
    assert_eq!(error(&mut first).code(), denied);
    w.run_once();
    assert_eq!(error(&mut second).code(), denied);
    // The answer comes nevertheless.
    w.respond(&[(tp(1), written(0))]);
    w.run_once();
}

/// Java: SenderTest.testUnsupportedForMessageFormatInProduceRequest
#[test]
fn other_errors_are_only_for_the_batch() {
    let mut w = idempotent();
    let mut sent = send(&mut w, &tp(0));
    w.respond(&[(tp(0), refused(E::UnsupportedForMessageFormat))]);
    assert_eq!(
        error(&mut sent).code(),
        Some(E::UnsupportedForMessageFormat)
    );
    assert!(!w.txn().has_error());
}

// Numbers.

/// Java: SenderTest.testSequenceNumberIncrement
#[test]
fn a_batch_has_id_epoch_and_number() {
    let mut w = idempotent();
    let record = send(&mut w, &tp(0));
    let batch = w.in_flight[0].batch(&tp(0)).unwrap();
    let by = Identity { id: ID, epoch: 0 };
    assert_eq!((batch.by, batch.sequence), (by, 0));
    w.respond(&[(tp(0), written(0))]);
    assert!(record.is_done());
    assert_eq!(numbers(&w, &tp(0)), (1, Some(0)));
}

/// Java: SenderTest.testIdempotenceWithMultipleInflights
#[test]
fn several_batches_can_be_on_their_way() {
    let mut w = idempotent();
    w.established(0);
    let mut first = send(&mut w, &tp(0));
    let mut second = send(&mut w, &tp(0));
    assert_eq!(w.in_flight.len(), 2);
    assert_eq!(numbers(&w, &tp(0)), (2, Some(i32::MAX)));
    assert_eq!(sent(&w, &tp(0)), [(0, 0), (0, 1)]);
    answer(&mut w, &tp(0), 0, written(0));
    assert_eq!(numbers(&w, &tp(0)), (2, Some(0)));
    assert_eq!((offset(&mut first), second.is_done()), (Some(0), false));
    answer(&mut w, &tp(0), 1, written(1));
    assert_eq!(numbers(&w, &tp(0)), (2, Some(1)));
    assert_eq!(offset(&mut second), Some(1));
}

/// Java: SenderTest.testIdempotenceWithMultipleInflightsRetriedInOrder
#[test]
fn batches_are_sent_again_one_after_the_other() {
    let mut w = idempotent();
    w.established(0);
    let mut all: Vec<_> = (0..3).map(|_| send(&mut w, &tp(0))).collect();
    assert_eq!(sent(&w, &tp(0)), [(0, 0), (0, 1), (0, 2)]);
    assert_eq!(numbers(&w, &tp(0)), (3, Some(i32::MAX)));

    answer(&mut w, &tp(0), 0, refused(E::LeaderNotAvailable));
    // This one has to wait until the first three are written.
    all.push(w.append(&tp(0)));
    assert_eq!(w.in_flight.len(), 2);
    answer(&mut w, &tp(0), 1, refused(E::OutOfOrderSequenceNumber));
    w.run_once();
    answer(&mut w, &tp(0), 2, refused(E::OutOfOrderSequenceNumber));
    assert_eq!(sent(&w, &tp(0)), [(0, 0)]);
    w.run_once();
    assert_eq!(sent(&w, &tp(0)), [(0, 0)]);
    assert_eq!(numbers(&w, &tp(0)), (3, Some(i32::MAX)));

    answer(&mut w, &tp(0), 0, written(0));
    assert_eq!(numbers(&w, &tp(0)), (3, Some(0)));
    assert_eq!(offset(&mut all[0]), Some(0));
    assert_eq!(w.in_flight.len(), 0);
    w.run_once();
    assert_eq!(sent(&w, &tp(0)), [(0, 1)]);
    answer(&mut w, &tp(0), 1, written(1));
    assert_eq!(numbers(&w, &tp(0)), (3, Some(1)));
    assert_eq!(offset(&mut all[1]), Some(1));

    // Nothing is left that has to be sent again, so the last one can go as well.
    w.run_once();
    assert_eq!(sent(&w, &tp(0)), [(0, 2), (0, 3)]);
    answer(&mut w, &tp(0), 2, written(2));
    assert_eq!(numbers(&w, &tp(0)), (4, Some(2)));
    assert_eq!(offset(&mut all[2]), Some(2));
    answer(&mut w, &tp(0), 3, written(3));
    assert_eq!(numbers(&w, &tp(0)), (4, Some(3)));
    assert_eq!(offset(&mut all[3]), Some(3));
}

/// Java: SenderTest.testIdempotenceWithMultipleInflightsWhereFirstFailsFatallyAndSequenceOfFutureBatchesIsAdjusted
#[test]
fn after_a_batch_that_cannot_be_written_the_others_get_new_numbers() {
    let mut w = idempotent();
    w.established(0);
    let mut first = send(&mut w, &tp(0));
    let mut second = send(&mut w, &tp(0));
    assert_eq!(sent(&w, &tp(0)), [(0, 0), (0, 1)]);
    answer(&mut w, &tp(0), 0, refused(E::MessageTooLarge));
    assert_eq!(error(&mut first).code(), Some(E::MessageTooLarge));
    assert_eq!(w.in_flight.len(), 1);
    assert_eq!(w.part(&tp(0)).last_acked, Some(i32::MAX));
    answer(&mut w, &tp(0), 1, refused(E::OutOfOrderSequenceNumber));
    assert_eq!(w.in_flight.len(), 0);
    w.run_once();
    assert_eq!(sent(&w, &tp(0)), [(1, 0)]);
    assert_eq!(numbers(&w, &tp(0)), (1, None));
    answer(&mut w, &tp(0), 0, written(0));
    assert_eq!(numbers(&w, &tp(0)), (1, Some(0)));
    assert_eq!(offset(&mut second), Some(0));
}

/// Java: SenderTest.testCorrectHandlingOfOutOfOrderResponses
#[test]
fn answers_can_come_in_another_order() {
    let mut w = idempotent();
    w.established(0);
    let mut first = send(&mut w, &tp(0));
    let mut second = send(&mut w, &tp(0));
    assert_eq!(numbers(&w, &tp(0)), (2, Some(i32::MAX)));
    let later = response(&[(tp(0), refused(E::OutOfOrderSequenceNumber))]);
    w.reply_to(1, Reply::Answer(later));
    assert_eq!(to_send_again(&w, &tp(0)), [1]);
    assert_eq!(sent(&w, &tp(0)), [(0, 0)]);
    answer(&mut w, &tp(0), 0, refused(E::NotLeaderOrFollower));
    assert_eq!(to_send_again(&w, &tp(0)), [0, 1]);
    assert_eq!(w.in_flight.len(), 0);
    assert!(!first.is_done() && !second.is_done());
    for _ in 0..2 {
        w.run_once();
        assert_eq!(sent(&w, &tp(0)), [(0, 0)]);
    }
    assert_eq!(numbers(&w, &tp(0)), (2, Some(i32::MAX)));
    answer(&mut w, &tp(0), 0, written(0));
    assert_eq!(numbers(&w, &tp(0)), (2, Some(0)));
    assert_eq!(offset(&mut first), Some(0));
    w.run_once();
    assert_eq!(sent(&w, &tp(0)), [(0, 1)]);
    answer(&mut w, &tp(0), 1, written(1));
    assert_eq!(numbers(&w, &tp(0)), (2, Some(1)));
    assert_eq!(offset(&mut second), Some(1));
}

/// Java: SenderTest.testCorrectHandlingOfOutOfOrderResponsesWhenSecondSucceeds
#[test]
fn a_later_batch_can_be_written_first() {
    let mut w = idempotent();
    w.established(0);
    let mut first = send(&mut w, &tp(0));
    let mut second = send(&mut w, &tp(0));
    w.reply_to(1, Reply::Answer(response(&[(tp(0), written(1))])));
    assert_eq!((offset(&mut second), first.is_done()), (Some(1), false));
    assert_eq!(w.waiting(&tp(0)), 0);
    assert_eq!(numbers(&w, &tp(0)), (2, Some(1)));
    answer(&mut w, &tp(0), 0, refused(E::RequestTimedOut));
    assert_eq!(to_send_again(&w, &tp(0)), [0]);
    assert_eq!(numbers(&w, &tp(0)), (2, Some(1)));
    w.run_once();
    assert_eq!(sent(&w, &tp(0)), [(0, 0)]);
    answer(&mut w, &tp(0), 0, written(0));
    assert_eq!((w.waiting(&tp(0)), w.in_flight.len()), (0, 0));
    assert_eq!(numbers(&w, &tp(0)), (2, Some(1)));
    assert_eq!(offset(&mut first), Some(0));
}

#[test]
fn a_refused_batch_must_not_be_written_after_a_later_one() {
    let mut w = idempotent();
    w.established(0);
    let mut first = send(&mut w, &tp(0));
    let mut second = send(&mut w, &tp(0));
    w.reply_to(1, Reply::Answer(response(&[(tp(0), written(0))])));
    assert_eq!(offset(&mut second), Some(0));
    answer(&mut w, &tp(0), 0, refused(E::OutOfOrderSequenceNumber));
    assert_eq!(error(&mut first).code(), Some(E::OutOfOrderSequenceNumber));
    let mut next = send(&mut w, &tp(0));
    assert_eq!(sent(&w, &tp(0)), [(0, 2)]);
    answer(&mut w, &tp(0), 2, written(1));
    assert_eq!(offset(&mut next), Some(1));
}

/// Java: SenderTest.testCorrectHandlingOfDuplicateSequenceError
#[test]
fn a_batch_that_the_broker_has_already_is_written() {
    let mut w = idempotent();
    w.established(0);
    let mut first = send(&mut w, &tp(0));
    let _second = send(&mut w, &tp(0));
    assert_eq!(numbers(&w, &tp(0)), (2, Some(i32::MAX)));
    w.reply_to(1, Reply::Answer(response(&[(tp(0), written(1000))])));
    let acked = |w: &World| (w.part(&tp(0)).last_acked, w.part(&tp(0)).last_offset);
    assert_eq!(acked(&w), (Some(1), Some(1000)));
    answer(&mut w, &tp(0), 0, refused(E::DuplicateSequenceNumber));
    assert_eq!(acked(&w), (Some(1), Some(1000)));
    assert_eq!(w.in_flight.len(), 0);
    // But where it is, nobody knows.
    assert_eq!(offset(&mut first), None);
}

// Epochs.

/// Java: SenderTest.testBumpEpochWhenOutOfOrderSequenceReceived
#[test]
fn a_gap_needs_a_new_epoch() {
    let mut w = idempotent();
    let record = send(&mut w, &tp(0));
    answer(&mut w, &tp(0), 0, refused(E::OutOfOrderSequenceNumber));
    w.run_once();
    assert!(!record.is_done());
    assert_eq!(sent(&w, &tp(0)), [(1, 0)]);
    assert_eq!(w.txn().identity.epoch, 1);
}

/// Java: SenderTest.testEpochBumpOnOutOfOrderSequenceForNextBatch
#[test]
fn a_gap_after_the_last_acknowledged_batch_needs_a_new_epoch() {
    let mut w = idempotent();
    let mut first = w.append(&tp(0));
    let _same_batch = send(&mut w, &tp(0));
    assert_eq!(w.in_flight.len(), 1);
    assert_eq!(numbers(&w, &tp(0)), (2, None));
    answer(&mut w, &tp(0), 0, written(0));
    let second = send(&mut w, &tp(0));
    assert_eq!(numbers(&w, &tp(0)), (3, Some(1)));
    assert_eq!((offset(&mut first), second.is_done()), (Some(0), false));
    answer(&mut w, &tp(0), 2, refused(E::OutOfOrderSequenceNumber));
    w.run_once();
    assert_eq!(w.txn().identity.epoch, 1);
    assert_eq!(numbers(&w, &tp(0)), (1, None));
    assert_eq!(sent(&w, &tp(0)), [(1, 0)]);
}

#[test]
fn an_answer_for_old_numbers_needs_no_second_epoch() {
    let mut w = idempotent();
    w.established(0);
    let _first = send(&mut w, &tp(0));
    let second = send(&mut w, &tp(0));
    answer(&mut w, &tp(0), 0, refused(E::MessageTooLarge));
    // The second one gets a new number while it is still on its way.
    w.run_once();
    assert_eq!(numbers(&w, &tp(0)), (1, None));
    assert_eq!(sent(&w, &tp(0)), [(0, 1)]);
    answer(&mut w, &tp(0), 1, refused(E::OutOfOrderSequenceNumber));
    w.run_once();
    assert_eq!(sent(&w, &tp(0)), [(1, 0)]);
    assert!(!second.is_done());
}

#[test]
fn the_new_epoch_begins_after_the_last_batch_of_the_old_one() {
    let mut w = idempotent();
    let _gap = send(&mut w, &tp(0));
    let _old = send(&mut w, &tp(1));
    answer(&mut w, &tp(0), 0, refused(E::OutOfOrderSequenceNumber));
    let _new = send(&mut w, &tp(1));
    assert_eq!(w.txn().identity.epoch, 1);
    assert_eq!(sent(&w, &tp(1)), [(0, 0)]);
    answer(&mut w, &tp(1), 0, written(0));
    w.run_once();
    assert_eq!(sent(&w, &tp(1)), [(1, 0)]);
}

/// The epoch of a partition, its next number, and the last one that is acknowledged.
fn state(w: &World, tp: &TopicPartition) -> (i16, i32, Option<i32>) {
    let part = w.part(tp);
    assert_eq!(part.owner.id, ID);
    (part.owner.epoch, part.next_sequence, part.last_acked)
}

/// The oldest request has to have this epoch and number.
fn answer_epoch(
    w: &mut World,
    tp: &TopicPartition,
    (epoch, sequence): (i16, i32),
    r: PartitionProduceResponse,
) {
    assert_eq!(w.in_flight[0].batch(tp).unwrap().by.epoch, epoch);
    answer(w, tp, sequence, r);
}

/// Java: SenderTest.testEpochBumpOnOutOfOrderSequenceForNextBatchWhenThereIsNoBatchInFlight
#[test]
fn other_partitions_get_the_new_epoch_with_their_next_batch() {
    let mut w = idempotent();
    for i in [0, 1] {
        let _first = send(&mut w, &tp(i));
        assert_eq!(state(&w, &tp(i)), (0, 1, None));
        answer_epoch(&mut w, &tp(i), (0, 0), written(0));
        assert_eq!(state(&w, &tp(i)), (0, 1, Some(0)));
    }
    let _second = send(&mut w, &tp(0));
    assert_eq!(state(&w, &tp(0)), (0, 2, Some(0)));
    answer_epoch(&mut w, &tp(0), (0, 1), refused(E::OutOfOrderSequenceNumber));
    w.run_once();
    assert_eq!(w.txn().identity.epoch, 1);
    assert_eq!(state(&w, &tp(0)), (1, 1, None));
    assert_eq!(state(&w, &tp(1)), (0, 1, Some(0)));
    answer_epoch(&mut w, &tp(0), (1, 0), written(1));
    assert_eq!(state(&w, &tp(0)), (1, 1, Some(0)));

    let _second = send(&mut w, &tp(1));
    assert_eq!(state(&w, &tp(1)), (1, 1, None));
    answer_epoch(&mut w, &tp(1), (1, 0), written(1));
    assert_eq!(state(&w, &tp(1)), (1, 1, Some(0)));
}

/// Java: SenderTest.testEpochBumpOnOutOfOrderSequenceForNextBatchWhenBatchInFlightFails
#[test]
fn a_partition_gets_the_new_epoch_after_a_batch_that_has_failed() {
    let mut w = with_epoch(
        0,
        ProducerConfig {
            retries: 1,
            ..config()
        },
    );
    for i in [0, 1] {
        let _first = send(&mut w, &tp(i));
        answer_epoch(&mut w, &tp(i), (0, 0), written(0));
        assert_eq!(state(&w, &tp(i)), (0, 1, Some(0)));
    }
    let _second = [send(&mut w, &tp(0)), send(&mut w, &tp(1))];
    assert_eq!(state(&w, &tp(0)), (0, 2, Some(0)));
    assert_eq!(state(&w, &tp(1)), (0, 2, Some(0)));
    answer_epoch(&mut w, &tp(0), (0, 1), refused(E::OutOfOrderSequenceNumber));
    w.run_once();
    assert_eq!(w.txn().identity.epoch, 1);
    assert_eq!(state(&w, &tp(0)), (1, 1, None));
    // It still has a batch with the old one.
    assert_eq!(state(&w, &tp(1)), (0, 2, Some(0)));
    answer_epoch(&mut w, &tp(1), (0, 1), refused(E::NotLeaderOrFollower));
    w.run_once();
    assert_eq!(state(&w, &tp(1)), (0, 2, Some(0)));
    answer_epoch(&mut w, &tp(0), (1, 0), written(1));
    assert_eq!(state(&w, &tp(0)), (1, 1, Some(0)));
    // This was the last attempt.
    answer_epoch(&mut w, &tp(1), (0, 1), refused(E::NotLeaderOrFollower));
    assert_eq!(w.part(&tp(1)).sent.len(), 0);
    assert_eq!(state(&w, &tp(1)), (0, 2, Some(0)));

    let _third = send(&mut w, &tp(1));
    assert_eq!(state(&w, &tp(1)), (1, 1, None));
    answer_epoch(&mut w, &tp(1), (1, 0), written(0));
    assert_eq!(state(&w, &tp(1)), (1, 1, Some(0)));
    let _third = send(&mut w, &tp(0));
    assert_eq!(state(&w, &tp(0)), (1, 2, Some(0)));
    answer_epoch(&mut w, &tp(0), (1, 1), written(0));
    assert_eq!(state(&w, &tp(0)), (1, 2, Some(1)));
}

// The broker has forgotten us.

/// Java: SenderTest.testIdempotentUnknownProducerHandlingWhenRetentionLimitReached
#[test]
fn if_all_records_are_deleted_the_numbers_start_again() {
    let mut w = idempotent();
    let mut first = send(&mut w, &tp(0));
    answer(&mut w, &tp(0), 0, written(1000));
    assert_eq!(offset(&mut first), Some(1000));
    assert_eq!(numbers(&w, &tp(0)), (1, Some(0)));
    assert_eq!(w.part(&tp(0)).last_offset, Some(1000));

    let _same_batch = w.append(&tp(0));
    let mut second = send(&mut w, &tp(0));
    assert_eq!(numbers(&w, &tp(0)), (3, Some(0)));
    answer(&mut w, &tp(0), 1, unknown_producer(1010));
    w.run_once();
    assert_eq!(numbers(&w, &tp(0)), (2, None));
    assert!(!second.is_done());
    assert_eq!(sent(&w, &tp(0)), [(1, 0)]);
    answer(&mut w, &tp(0), 0, written(1011));
    assert_eq!(numbers(&w, &tp(0)), (2, Some(1)));
    assert_eq!(offset(&mut second), Some(1012));
    assert_eq!(w.part(&tp(0)).last_offset, Some(1012));
}

/// Java: SenderTest.testUnknownProducerErrorShouldBeRetriedWhenLogStartOffsetIsUnknown
#[test]
fn if_the_start_of_the_log_is_not_known_the_numbers_stay() {
    let mut w = idempotent();
    let _first = send(&mut w, &tp(0));
    answer(&mut w, &tp(0), 0, written(1000));
    let mut second = send(&mut w, &tp(0));
    assert_eq!(numbers(&w, &tp(0)), (2, Some(0)));
    answer(&mut w, &tp(0), 1, unknown_producer(-1));
    assert_eq!(numbers(&w, &tp(0)), (2, Some(0)));
    assert!(!second.is_done());
    assert_eq!(w.in_flight.len(), 0);
    w.run_once();
    assert_eq!(sent(&w, &tp(0)), [(0, 1)]);
    answer(&mut w, &tp(0), 1, written(1011));
    assert_eq!(numbers(&w, &tp(0)), (2, Some(1)));
    assert_eq!(offset(&mut second), Some(1011));
    assert_eq!(w.part(&tp(0)).last_offset, Some(1011));
}

/// Java: SenderTest.testUnknownProducerErrorShouldBeRetriedForFutureBatchesWhenFirstFails
#[test]
fn an_error_for_old_numbers_does_not_count() {
    let mut w = idempotent();
    let _first = send(&mut w, &tp(0));
    answer(&mut w, &tp(0), 0, written(1000));
    let mut second = send(&mut w, &tp(0));
    let mut third = send(&mut w, &tp(0));
    assert_eq!(numbers(&w, &tp(0)), (3, Some(0)));
    assert_eq!(w.in_flight.len(), 2);
    answer(&mut w, &tp(0), 1, unknown_producer(1010));
    w.run_once();
    assert_eq!(numbers(&w, &tp(0)), (2, None));
    assert_eq!(sent(&w, &tp(0)), [(0, 2), (1, 0)]);
    // The third batch has a new number now, and this is for the old one.
    answer(&mut w, &tp(0), 2, unknown_producer(1010));
    assert!(!second.is_done() && !third.is_done());
    w.run_once();
    assert_eq!(numbers(&w, &tp(0)), (2, None));
    assert_eq!(sent(&w, &tp(0)), [(1, 0)]);
    answer(&mut w, &tp(0), 0, written(1011));
    assert_eq!((offset(&mut second), third.is_done()), (Some(1011), false));
    assert_eq!(numbers(&w, &tp(0)), (2, Some(0)));
    assert_eq!(w.part(&tp(0)).last_offset, Some(1011));
    w.run_once();
    assert_eq!(sent(&w, &tp(0)), [(1, 1)]);
    answer(&mut w, &tp(0), 1, written(1012));
    assert_eq!(offset(&mut third), Some(1012));
    assert_eq!(w.part(&tp(0)).last_offset, Some(1012));
}

/// Java: SenderTest.testShouldRaiseOutOfOrderSequenceExceptionToUserIfLogWasNotTruncated
#[test]
fn if_the_broker_has_forgotten_us_without_a_reason_there_is_a_new_epoch() {
    let mut w = idempotent();
    let _first = send(&mut w, &tp(0));
    answer(&mut w, &tp(0), 0, written(1000));
    let second = send(&mut w, &tp(0));
    assert_eq!(numbers(&w, &tp(0)), (2, Some(0)));
    answer(&mut w, &tp(0), 1, unknown_producer(10));
    w.run_once();
    assert_eq!(w.txn().identity.epoch, 1);
    assert_eq!(w.part(&tp(0)).last_acked, None);
    assert!(!second.is_done());
}

// Batches that expire.

fn is_expired(sent: &mut Sent) -> bool {
    matches!(error(sent), Error::Expired(_))
}

/// Java: SenderTest.testExpiryOfUnsentBatchesShouldNotCauseUnresolvedSequences
#[test]
fn a_batch_that_was_never_sent_leaves_no_doubt() {
    let mut w = idempotent();
    let mut record = w.append(&tp(0));
    w.sleep(ms(10_000));
    w.away(BROKER, ms(10));
    w.run_once();
    assert!(is_expired(&mut record));
    assert_eq!(w.part(&tp(0)).unresolved, None);
    assert!(w.step.next.is_some_and(|at| at <= w.now));
}

/// The first of two batches has expired, and the second one waits to be sent again.
fn first_has_expired(e: E) -> (World, Sent) {
    let mut w = idempotent();
    w.established(0);
    let mut first = send(&mut w, &tp(0));
    // So the second one does not expire at the same time.
    w.sleep(ms(1000));
    let second = send(&mut w, &tp(0));
    assert_eq!(w.in_flight.len(), 2);
    answer(&mut w, &tp(0), 0, refused(e));
    assert_eq!(w.part(&tp(0)).in_flight(), 1);
    w.sleep(ms(600));
    w.disconnect(BROKER);
    w.away(BROKER, ms(10));
    w.run_once();
    assert!(is_expired(&mut first));
    assert_eq!(w.part(&tp(0)).unresolved, Some(1));
    assert_eq!(w.in_flight.len(), 0);
    (w, second)
}

/// Java: SenderTest.testExpiryOfFirstBatchShouldNotCauseUnresolvedSequencesIfFutureBatchesSucceed
#[test]
fn if_a_later_batch_is_written_so_are_those_before() {
    let (mut w, mut second) = first_has_expired(E::RequestTimedOut);
    // This one has to wait until it is clear what has become of the first one.
    let third = w.append(&tp(0));
    w.sleep(ms(20));
    assert!(!second.is_done());
    w.run_once();
    assert_eq!(sent(&w, &tp(0)), [(0, 1)]);
    answer(&mut w, &tp(0), 1, written(1));
    assert_eq!(offset(&mut second), Some(1));
    assert_eq!((w.waiting(&tp(0)), w.in_flight.len()), (1, 0));
    assert_eq!(w.part(&tp(0)).unresolved, Some(1));
    w.run_once();
    assert_eq!(w.part(&tp(0)).unresolved, None);
    assert_eq!(sent(&w, &tp(0)), [(0, 2)]);
    assert!(!third.is_done());
}

/// Java: SenderTest.testExpiryOfFirstBatchShouldCauseEpochBumpIfFutureBatchesFail
#[test]
fn if_later_batches_are_refused_there_is_a_new_epoch() {
    let (mut w, second) = first_has_expired(E::NotLeaderOrFollower);
    let _third = w.append(&tp(0));
    w.sleep(ms(20));
    assert!(!second.is_done());
    w.run_once();
    assert_eq!(sent(&w, &tp(0)), [(0, 1)]);
    answer(&mut w, &tp(0), 1, refused(E::OutOfOrderSequenceNumber));
    assert_eq!((w.waiting(&tp(0)), w.in_flight.len()), (2, 0));
    w.run_once();
    assert_eq!(w.txn().identity.epoch, 1);
    assert_eq!(w.part(&tp(0)).unresolved, None);
    assert_eq!(sent(&w, &tp(0)), [(1, 0)]);
    answer(&mut w, &tp(0), 0, written(1));
    w.run_once();
    assert_eq!(sent(&w, &tp(0)), [(1, 1)]);
}

/// Java: SenderTest.testExpiryOfAllSentBatchesShouldCauseUnresolvedSequences
#[test]
fn if_all_batches_have_expired_there_is_a_new_epoch() {
    let mut w = idempotent();
    let mut record = send(&mut w, &tp(0));
    answer(&mut w, &tp(0), 0, refused(E::NotLeaderOrFollower));
    assert_eq!(numbers(&w, &tp(0)).0, 1);
    w.sleep(ms(15_000));
    w.away(BROKER, ms(10));
    w.run_once();
    assert!(is_expired(&mut record));
    assert_eq!(w.part(&tp(0)).unresolved, Some(1));
    assert_eq!((w.waiting(&tp(0)), w.in_flight.len()), (0, 0));
    assert_eq!(w.txn().identity, Identity { id: ID, epoch: 0 });
    // Others wait for this, so it happens at once.
    assert!(w.step.next.is_some_and(|at| at <= w.now));
    w.run_once();
    assert_eq!(w.txn().identity.epoch, 1);
    assert_eq!(w.part(&tp(0)).unresolved, None);
}

#[test]
fn a_lost_batch_that_is_too_old_may_have_been_written() {
    let mut w = idempotent();
    w.established(0);
    let mut first = send(&mut w, &tp(0));
    w.sleep(ms(1000));
    let mut second = send(&mut w, &tp(0));
    w.sleep(ms(500));
    // The connection breaks before we have noticed that the first one has expired.
    w.disconnect(BROKER);
    assert!(matches!(error(&mut first), Error::Closed));
    assert_eq!(w.part(&tp(0)).unresolved, Some(1));
    // The broker may have both, so the second one has to keep its number.
    w.run_once();
    assert_eq!(sent(&w, &tp(0)), [(0, 1)]);
    answer(&mut w, &tp(0), 1, written(1));
    assert_eq!(offset(&mut second), Some(1));
    let _third = send(&mut w, &tp(0));
    assert_eq!(sent(&w, &tp(0)), [(0, 2)]);
}

#[test]
fn numbers_go_on_with_0_after_the_last_one() {
    let mut w = idempotent();
    let _first = send(&mut w, &tp(0));
    answer(&mut w, &tp(0), 0, written(0));
    let part = w.sender.parts.values_mut().next().unwrap();
    (part.next_sequence, part.last_acked) = (i32::MAX, Some(i32::MAX - 1));
    let _same_batch = w.append(&tp(0));
    let _second = send(&mut w, &tp(0));
    let _third = send(&mut w, &tp(0));
    assert_eq!(sent(&w, &tp(0)), [(0, i32::MAX), (0, 1)]);
    answer(&mut w, &tp(0), i32::MAX, written(1));
    assert_eq!(numbers(&w, &tp(0)), (2, Some(0)));
    answer(&mut w, &tp(0), 1, written(3));
    assert_eq!(numbers(&w, &tp(0)), (2, Some(1)));
}

// Batches that are too large.

pub(super) fn with_gzip(c: ProducerConfig) -> ProducerConfig {
    ProducerConfig {
        compression: KafkaCompression::Gzip,
        max_in_flight_requests_per_connection: 1,
        delivery_timeout: Some(ms(3000)),
        retries: 1,
        ..c
    }
}

/// The broker refuses a batch with two records, and takes them in two batches.
pub(super) fn split_and_send(w: &mut World) {
    let topic = w.queues.topic(TOPIC).unwrap().clone();
    // We expect that batches become a lot smaller.
    while w.queues.ratio(&topic).unwrap() > 0.2 {
        w.queues.learn_ratio(TOPIC, 0.2);
    }
    let by = w.txn().identity;
    let transactional = w.txn().is_transactional();
    let is_right = |w: &World, sequence: i32, count: usize| {
        assert_eq!(w.in_flight.len(), 1);
        let batch = w.in_flight[0].batch(&tp(1)).unwrap();
        assert_eq!((batch.by, batch.sequence), (by, sequence));
        assert_eq!(batch.records.is_transactional(), transactional);
        assert_eq!((batch.records.base_offset, batch.records.count), (0, count));
    };
    let value = vec![0; w.queues.config.batch_size / 2];
    let mut first = w.append_with(&tp(1), b"key1", &value);
    let mut second = w.append_with(&tp(1), b"key2", &value);
    w.run_once();
    is_right(w, 0, 2);
    assert_eq!(numbers(w, &tp(1)), (2, None));

    w.respond(&[(tp(1), refused(E::MessageTooLarge))]);
    assert_eq!(numbers(w, &tp(1)), (2, None));
    assert_eq!(w.waiting(&tp(1)), 2);
    let ratio = w.queues.ratio(&topic).unwrap();
    assert!((ratio - 1.0).abs() <= 0.01, "{ratio}");
    w.run_once();
    is_right(w, 0, 1);
    assert_eq!(numbers(w, &tp(1)), (2, None));
    assert!(!first.is_done() && !second.is_done());
    w.respond(&[(tp(1), written(0))]);
    assert_eq!((offset(&mut first), second.is_done()), (Some(0), false));
    assert_eq!(numbers(w, &tp(1)), (2, Some(0)));
    w.run_once();
    is_right(w, 1, 1);
    w.respond(&[(tp(1), written(1))]);
    assert_eq!(offset(&mut second), Some(1));
    assert_eq!(numbers(w, &tp(1)), (2, Some(1)));
    assert_eq!(w.waiting(&tp(1)), 0);
    assert!(!w.sender.has_incomplete());
}

/// Java: SenderTest.testIdempotentSplitBatchAndSend
#[test]
fn a_batch_that_is_too_large_is_split() {
    split_and_send(&mut with_epoch(0, with_gzip(config())));
}

/// `batch.size` is larger than what the broker takes. Java splits it into the same batch until it expires.
#[test]
fn a_batch_is_split_until_the_broker_takes_it() {
    let mut w = idempotent();
    let mut all: Vec<_> = (0..5).map(|_| w.append(&tp(0))).collect();
    let mut offset_of_next = 0;
    let mut requests = 0;
    while !all.iter().all(Sent::is_done) {
        w.run_once();
        requests += 1;
        let batch = w.in_flight[0].batch(&tp(0)).unwrap();
        let (count, sequence) = (batch.records.count, batch.sequence);
        if count > 1 {
            answer(&mut w, &tp(0), sequence, refused(E::MessageTooLarge));
        } else {
            assert_eq!(i64::from(sequence), offset_of_next);
            answer(&mut w, &tp(0), sequence, written(offset_of_next));
            offset_of_next += 1;
        }
    }
    assert!(requests <= 9, "{requests}");
    for (i, sent) in all.iter_mut().enumerate() {
        assert_eq!(offset(sent), Some(i as i64));
    }
}

#[test]
fn after_a_batch_that_cannot_be_compressed_the_others_go_on() {
    let mut w = with_epoch(0, with_gzip(config()));
    // It has no room for its work.
    let works = std::mem::replace(&mut w.sender.compress, Compress::Lz4(Vec::new()));
    let mut bad = w.append(&tp(0));
    w.run_once();
    assert!(matches!(error(&mut bad), Error::Protocol(_)));
    assert_eq!(w.in_flight.len(), 0);
    w.sender.compress = works;
    // Others may wait for the new epoch.
    assert!(w.step.next.is_some_and(|at| at <= w.now));
    w.run_once();
    let _good = send(&mut w, &tp(0));
    assert_eq!(sent(&w, &tp(0)), [(1, 0)]);
}
