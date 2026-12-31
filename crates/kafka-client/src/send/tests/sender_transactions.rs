//! `SenderTest`: transactions.

use super::idempotence::{answer, numbers, split_and_send, with_gzip};
use super::sender::config;
use super::*;

const ID: &str = "txnId";
const PRODUCER: Identity = Identity {
    id: 123_456,
    epoch: 0,
};

fn transactional(c: ProducerConfig) -> ProducerConfig {
    ProducerConfig {
        enable_idempotence: None,
        transactional_id: Some(ID.into()),
        ..c
    }
}

/// A producer that has got its ID.
fn initialized(c: ProducerConfig, can_bump: bool) -> World {
    let mut w = World::new(transactional(c));
    w.can_bump = can_bump;
    let init = w.sender.initialize().unwrap();
    w.prepare_coordinator(Coordinator::Transaction, None);
    w.prepare_producer_id(None, PRODUCER.id, PRODUCER.epoch);
    w.finish(&init).unwrap();
    assert_eq!(w.txn().identity, PRODUCER);
    w
}

/// Begins a transaction with this partition.
fn begin(w: &mut World, tp: &TopicPartition) {
    w.sender.begin().unwrap();
    w.txn().add_partition(tp).unwrap();
    w.prepare_add_partitions(&[(tp.clone(), None)]);
    w.run_until(|w| w.txn().contains(tp));
    assert!(w.txn().in_flight().is_none());
}

fn in_transaction(can_bump: bool) -> World {
    let mut w = initialized(config(), can_bump);
    begin(&mut w, &tp(0));
    w
}

fn send(w: &mut World) -> Sent {
    let sent = w.append(&tp(0));
    w.run_once();
    sent
}

/// The transaction ends with an abort, and the next one can begin.
fn abort_and_begin_again(w: &mut World) {
    let abort = w.sender.abort().unwrap();
    w.run_once();
    w.answer(Answer::Ended {
        code: 0,
        next: None,
    });
    // The producer needs a new epoch first.
    assert_eq!(w.txn().state, State::Initializing);
    w.prepare_producer_id(None, PRODUCER.id, PRODUCER.epoch);
    w.run_once();
    assert_eq!(w.txn().state, State::Ready);
    abort.take().unwrap().unwrap();
    w.sender.begin().unwrap();
}

/// Java: SenderTest.testNodeNotReady
#[test]
fn a_broker_that_cannot_be_reached_is_tried_again() {
    let mut w = World::new(transactional(config()));
    let init = w.sender.initialize().unwrap();
    // Nobody can be reached.
    w.run_once();
    w.answer(Answer::NotSent);
    w.prepare_coordinator(Coordinator::Transaction, None);
    w.run_once();
    assert!(w.txn().coordinator(Coordinator::Transaction).is_some());
    // Now the coordinator cannot be reached, so it may be another one.
    w.run_once();
    w.answer(Answer::NotSent);
    assert!(w.txn().coordinator(Coordinator::Transaction).is_none());
    w.prepare_coordinator(Coordinator::Transaction, None);
    w.prepare_producer_id(None, PRODUCER.id, PRODUCER.epoch);
    w.finish(&init).unwrap();
    assert_eq!(w.txn().identity, PRODUCER);
    let find = Request::FindCoordinator(Coordinator::Transaction, ID.into());
    let current = Identity::NONE;
    let init = Request::InitProducerId { current };
    let asked = [find.clone(), find.clone(), init.clone(), find, init];
    assert_eq!(w.asked, asked);
}

/// Java: SenderTest.testUnresolvedSequencesAreNotFatal
#[test]
fn a_batch_that_may_be_written_can_be_aborted() {
    let mut w = in_transaction(true);
    w.established(0);
    let mut first = send(&mut w);
    w.sleep(ms(1000));
    let _second = send(&mut w);
    assert_eq!(w.in_flight.len(), 2);
    answer(&mut w, &tp(0), 0, refused(E::NotLeaderOrFollower));
    w.sleep(ms(1000));
    w.disconnect(BROKER);
    w.away(BROKER, ms(10));
    w.run_once();
    assert!(matches!(error(&mut first), Error::Expired(_)));
    assert!(w.part(&tp(0)).unresolved.is_some());
    w.run_once();
    assert_eq!(w.txn().state, State::AbortableError);
}

/// Java: SenderTest.testTransactionalUnknownProducerHandlingWhenRetentionLimitReached
#[test]
fn if_all_records_are_deleted_the_numbers_start_again_in_the_same_epoch() {
    let mut w = in_transaction(false);
    let unknown = |w: &World| (w.part(&tp(0)).last_offset, w.in_flight.len());
    let mut first = send(&mut w);
    assert_eq!(numbers(&w, &tp(0)), (1, None));
    answer(&mut w, &tp(0), 0, written(1000));
    assert_eq!(offset(&mut first), Some(1000));
    assert_eq!(numbers(&w, &tp(0)), (1, Some(0)));
    assert_eq!(unknown(&w), (Some(1000), 0));

    let _same_batch = w.append(&tp(0));
    let mut second = send(&mut w);
    assert_eq!(numbers(&w, &tp(0)), (3, Some(0)));
    let forgotten = refused(E::UnknownProducerId).with_log_start_offset(1010);
    answer(&mut w, &tp(0), 1, forgotten);
    assert_eq!(numbers(&w, &tp(0)), (2, None));
    assert!(!second.is_done());
    assert_eq!(w.in_flight.len(), 0);
    w.run_once();
    assert_eq!(w.in_flight[0].batches[0].by, PRODUCER);
    answer(&mut w, &tp(0), 0, written(1011));
    assert_eq!(numbers(&w, &tp(0)), (2, Some(1)));
    assert_eq!(offset(&mut second), Some(1012));
    assert_eq!(unknown(&w), (Some(1012), 0));
}

/// Java: SenderTest.testTransactionalSplitBatchAndSend
#[test]
fn a_batch_that_is_too_large_is_split() {
    let mut w = initialized(with_gzip(config()), false);
    begin(&mut w, &tp(1));
    split_and_send(&mut w);
}

/// Java: SenderTest.testTooLargeBatchesAreSafelyRemoved
#[test]
fn a_batch_that_was_split_is_forgotten() {
    let mut w = in_transaction(false);
    let mut all = [w.append(&tp(0)), w.append(&tp(0))];
    w.run_once();
    assert_eq!(w.part(&tp(0)).in_flight(), 1);
    answer(&mut w, &tp(0), 0, refused(E::MessageTooLarge));
    for i in 0..2 {
        w.run_once();
        answer(&mut w, &tp(0), i, written(i.into()));
    }
    assert_eq!(all.each_mut().map(offset), [Some(0), Some(1)]);
    assert_eq!(w.part(&tp(0)).sent.len(), 0);
    // The first batch cannot expire any more.
    w.sleep(ms(2000));
    w.run_once();
    assert_eq!(w.txn().state, State::InTransaction);
}

// The end of a transaction.

/// Java: SenderTest.testRecordsFlushedImmediatelyOnTransactionCompletion
#[test]
fn a_commit_does_not_wait_for_more_records() {
    let linger = ms(50);
    let c = ProducerConfig {
        linger,
        request_timeout: ms(1000),
        ..config()
    };
    let mut w = initialized(c, false);
    begin(&mut w, &tp(0));
    let _records = [w.append(&tp(0)), w.append(&tp(0))];
    w.run_once();
    assert_eq!(w.in_flight.len(), 0);
    let commit = w.sender.commit().unwrap();
    w.run_until(|w| !w.in_flight.is_empty());
    assert!(w.txn().in_flight().is_none());
    w.respond(&[(tp(0), written(1))]);
    w.run_until(|w| w.txn().in_flight().is_some());
    let end = Answer::Ended {
        code: 0,
        next: None,
    };
    w.answer(end);
    w.run_until(|w| w.txn().state == State::Ready);
    commit.take().unwrap().unwrap();

    // The next transaction waits for more records again.
    begin(&mut w, &tp(0));
    let _records = [w.append(&tp(0)), w.append(&tp(0))];
    w.sleep(linger - ms(1));
    w.run_once();
    assert_eq!((w.in_flight.len(), w.waiting(&tp(0))), (0, 1));
    w.sleep(ms(1));
    w.run_once();
    assert_eq!((w.in_flight.len(), w.waiting(&tp(0))), (1, 0));
}

/// Java: SenderTest.testAwaitPendingRecordsBeforeCommittingTransaction
#[test]
fn all_records_come_before_the_end_of_the_transaction() {
    let mut w = in_transaction(false);
    let _first = w.append(&tp(0));
    w.run_until(|w| w.in_flight.len() == 1);
    assert_eq!((w.waiting(&tp(0)), w.part(&tp(0)).in_flight()), (0, 1));
    let _second = w.append(&tp(0));
    let _commit = w.sender.commit().unwrap();
    w.run_once();
    assert!(w.txn().is_ending());
    assert!(w.txn().in_flight().is_none());
    assert_eq!((w.waiting(&tp(0)), w.part(&tp(0)).in_flight()), (1, 1));
    w.respond(&[(tp(0), written(0))]);
    w.run_until(|w| w.in_flight.len() == 1);
    assert!(w.txn().in_flight().is_none());
    assert_eq!((w.waiting(&tp(0)), w.part(&tp(0)).in_flight()), (0, 1));
    w.respond(&[(tp(0), written(1))]);
    w.run_until(|w| w.txn().in_flight().is_some());
    let is_end = |r: &Request| matches!(r, Request::End { commit: true, .. });
    assert!(is_end(w.asked.last().unwrap()));
    w.answer(Answer::Ended {
        code: 0,
        next: None,
    });
    w.run_until(|w| w.txn().state == State::Ready);
}

/// Java: SenderTest.testTransactionAbortedExceptionOnAbortWithoutError
#[test]
fn an_abort_is_the_end_of_records_that_are_not_sent() {
    let mut w = in_transaction(false);
    let mut sent = w.append(&tp(0));
    let _abort = w.sender.abort().unwrap();
    w.run_once();
    assert!(matches!(error(&mut sent), Error::Aborted));
    assert_eq!(w.in_flight.len(), 0);
}

// The end of the producer.

/// Closes the producer and runs until it is done.
fn close(w: &mut World) {
    w.sender.close();
    w.run_until(|w| w.sender.is_finished());
}

/// Java: SenderTest.testTransactionalRequestsSentOnShutdown
#[test]
fn a_commit_is_finished_before_the_producer_is_closed() {
    let mut w = in_transaction(false);
    let commit = w.sender.commit().unwrap();
    w.prepare_end(true, None, None);
    close(&mut w);
    commit.take().unwrap().unwrap();
    assert!(matches!(
        w.asked.last(),
        Some(Request::End { commit: true, .. })
    ));
}

/// Java: SenderTest.testIncompleteTransactionAbortOnShutdown
#[test]
fn an_open_transaction_is_aborted_when_the_producer_is_closed() {
    let mut w = in_transaction(false);
    w.prepare_end(false, None, None);
    close(&mut w);
    assert!(matches!(
        w.asked.last(),
        Some(Request::End { commit: false, .. })
    ));
    assert_eq!(w.txn().state, State::Ready);
}

/// Java: SenderTest.testForceShutdownWithIncompleteTransaction
#[test]
fn a_commit_fails_if_the_producer_is_closed_by_force() {
    let mut w = in_transaction(false);
    let commit = w.sender.commit().unwrap();
    w.sender.close_by_force();
    assert!(w.sender.is_finished());
    assert!(matches!(commit.take(), Some(Err(Error::State(_)))));
}

/// Java: SenderTest.testSenderShouldCloseWhenTransactionManagerInErrorState
#[test]
fn a_producer_that_cannot_abort_is_closed_nevertheless() {
    let mut w = in_transaction(false);
    let _commit = w.sender.commit().unwrap();
    w.prepare_end(true, E::TransactionAbortable, None);
    w.run_until(|w| w.txn().state == State::AbortableError);
    // Nobody has looked at the result of the commit, so an abort is not possible.
    assert!(w.sender.abort().is_err());
    w.sender.close();
    assert!(w.txn().is_ongoing());
    assert!(w.sender.is_finished());
}

// Errors that an abort cures.

/// Java: SenderTest.testTransactionShouldTransitionToAbortableForSenderAPI
#[test]
fn after_the_last_attempt_the_transaction_has_to_be_aborted() {
    for e in [E::CoordinatorLoadInProgress, E::InvalidTxnState] {
        let retries = 1;
        let mut w = initialized(
            ProducerConfig {
                retries,
                ..config()
            },
            false,
        );
        begin(&mut w, &tp(0));
        let mut first = send(&mut w);
        // Its partition is not part of the transaction yet.
        let mut waits = w.append(&tp(1));
        answer(&mut w, &tp(0), 0, refused(e));
        w.run_once();
        if e.is_retriable() {
            assert_eq!(w.txn().state, State::InTransaction);
            answer(&mut w, &tp(0), 0, refused(e));
        }
        assert_eq!(error(&mut first).code(), Some(e));
        assert_eq!(w.txn().state, State::AbortableError);
        w.run_once();
        assert!(matches!(error(&mut waits), Error::Abortable(_)));
        assert_eq!(w.in_flight.len(), 0);
        // It is the reason for everything that fails from now on.
        let is_it =
            |e: &Error| matches!(e, Error::Earlier(e) if matches!(**e, Error::Abortable(_)));
        assert!(is_it(&w.refusal(&tp(0))));
        assert!(w.sender.commit().is_err_and(|e| is_it(&e)));
    }
}

/// Java: SenderTest.testInvalidTxnStateIsAnAbortableError
/// Java: SenderTest.testTransactionAbortableExceptionIsAnAbortableError
#[test]
fn after_an_abort_the_next_transaction_can_begin() {
    for e in [E::InvalidTxnState, E::TransactionAbortable] {
        let mut w = in_transaction(true);
        let mut sent = send(&mut w);
        answer(&mut w, &tp(0), 0, refused(e));
        assert_eq!(error(&mut sent).code(), Some(e));
        assert_eq!(w.txn().state, State::AbortableError);
        abort_and_begin_again(&mut w);
    }
}

/// Java: SenderTest.testReceiveFailedBatchTwiceWithTransactions
#[test]
fn an_error_for_a_batch_that_has_expired_changes_nothing() {
    let mut w = in_transaction(true);
    let mut sent = send(&mut w);
    w.sleep(ms(2000));
    w.away(BROKER, ms(10));
    w.run_once();
    assert!(matches!(error(&mut sent), Error::Expired(_)));
    w.sleep(ms(20));
    answer(&mut w, &tp(0), 0, refused(E::InvalidTxnState));
    w.run_once();
    assert_eq!(w.txn().state, State::AbortableError);
    abort_and_begin_again(&mut w);
}

/// Java: SenderTest.testAbortableErrorIsConvertedToFatalErrorDuringAbort
#[test]
fn an_abort_that_needs_an_abort_is_the_end() {
    let mut w = in_transaction(false);
    let _sent = send(&mut w);
    answer(&mut w, &tp(0), 0, written(0));
    let commit = w.sender.commit().unwrap();
    w.prepare_end(true, E::TransactionAbortable, None);
    w.run_once();
    let e = commit.take().unwrap().unwrap_err();
    assert_eq!(w.txn().state, State::AbortableError);
    assert!(matches!(
        e,
        Error::Broker {
            error: E::TransactionAbortable,
            ..
        }
    ));
    let abort = w.sender.abort().unwrap();
    w.prepare_end(false, E::TransactionAbortable, None);
    w.run_once();
    // It must not look as if another abort could help.
    let e = abort.take().unwrap().unwrap_err();
    assert_eq!(w.txn().state, State::FatalError);
    assert!(matches!(e, Error::Earlier(_)));
}
