//! The end of a transaction, and errors that keep it from being committed.

use super::*;

/// A transaction with a partition that is added, and with a record for it that is not sent yet.
fn with_record() -> (World, Sent) {
    let mut w = initialized(false);
    let sent = begin_with_record(&mut w);
    (w, sent)
}

fn begin_with_record(w: &mut World) -> Sent {
    w.sender.begin().unwrap();
    let sent = w.append(&tp(0));
    assert!(!w.txn().contains(&tp(0)) && !w.txn().may_send_to(&tp(0)));
    w.prepare_add_partitions(&[(tp(0), None)]);
    w.run_until(|w| w.txn().contains(&tp(0)));
    assert!(w.txn().may_send_to(&tp(0)));
    assert!(!sent.is_done());
    assert_eq!(w.waiting(&tp(0)), 1);
    sent
}

/// After a retry, a refusal is not proof that the sequence is free (K-8).
#[test]
fn a_refused_retry_without_epoch_support_stops_the_producer() {
    let mut w = initialized_by_old_broker();
    let mut sent = begin_with_record(&mut w);
    let commit = w.sender.commit().unwrap();
    w.prepare_produce(&tp(0), refused(E::NotEnoughReplicasAfterAppend));
    w.prepare_produce(&tp(0), refused(E::RecordListTooLarge));
    w.run_until(|_| sent.is_done());
    assert_eq!(error(&mut sent).code(), Some(E::RecordListTooLarge));
    assert!(w.finish(&commit).is_err());
    // The next sender step resolves the missing sequence once no requests remain.
    w.run_once();
    assert_eq!(w.txn().state, State::FatalError);
    assert!(w.sender.begin().is_err());
}

#[test]
fn a_retried_produce_can_still_arrive_after_the_marker() {
    for commit in [true, false] {
        let (mut w, mut sent) = with_record();
        w.run_until(|w| !w.in_flight.is_empty());
        w.disconnect(BROKER);
        w.prepare_produce(&tp(0), written(0));
        w.run_until(|_| sent.is_done());
        assert_eq!(offset(&mut sent), Some(0));
        let end = if commit {
            w.sender.commit()
        } else {
            w.sender.abort()
        }
        .unwrap();
        w.prepare_end(commit, None, None);
        w.prepare_producer_id(None, NEXT_EPOCH.id, NEXT_EPOCH.epoch);
        w.finish(&end).unwrap();
        assert_eq!(w.txn().identity, NEXT_EPOCH);
        one_more_transaction(&mut w);
    }
}

#[test]
fn a_late_produce_cannot_undo_a_successful_commit() {
    let (mut w, sent) = with_record();
    w.run_until(|w| !w.in_flight.is_empty());
    w.disconnect(BROKER);
    let end = w.sender.commit().unwrap();
    w.prepare_produce(&tp(0), written(0));
    w.prepare_end(true, None, None);
    w.prepare_producer_id(E::ProducerFenced, -1, -1);
    w.finish(&end).unwrap();
    assert!(sent.is_done());
    assert_eq!(
        w.sender.begin().unwrap_err().code(),
        Some(E::ProducerFenced)
    );
}

#[test]
fn a_produce_that_was_not_sent_needs_no_new_epoch() {
    let (mut w, sent) = with_record();
    w.run_until(|w| !w.in_flight.is_empty());
    let request = w.in_flight.pop_front().unwrap();
    w.sender
        .reply(request.id, Reply::NotSent(Error::Closed), w.now);
    w.prepare_produce(&tp(0), written(0));
    let end = w.sender.commit().unwrap();
    w.prepare_end(true, None, None);
    w.finish(&end).unwrap();
    assert!(sent.is_done());
    assert_eq!(w.txn().identity, PRODUCER);
}

/// A whole transaction, to see that the producer can go on.
fn one_more_transaction(w: &mut World) {
    let mut sent = begin_with_record(w);
    let commit = w.sender.commit().unwrap();
    w.prepare_produce(&tp(0), written(0));
    w.run_until(|_| sent.is_done());
    assert!(result(&mut sent).unwrap().is_ok());
    w.answer(Answer::Ended {
        code: 0,
        next: None,
    });
    run_until_ready(w);
    assert!(commit.take().unwrap().is_ok());
}

fn is_expired(e: &Error) -> bool {
    matches!(e, Error::Expired(_))
}

/// Java: TransactionManagerTest.testHasOngoingTransactionSuccessfulAbort,
/// Java: TransactionManagerTest.testHasOngoingTransactionSuccessfulCommit,
/// Java: TransactionManagerTest.testHasOngoingTransactionAbortableError,
/// Java: TransactionManagerTest.testHasOngoingTransactionFatalError
#[test]
fn a_transaction_goes_on_until_its_end_or_a_fatal_error() {
    for (is_commit, has_error) in [(false, false), (true, false), (false, true)] {
        let w = World::new(config(true));
        assert!(!w.sender.txn.as_ref().unwrap().is_ongoing());
        let mut w = initialize(w);
        assert!(!w.txn().is_ongoing());
        w.sender.begin().unwrap();
        assert!(w.txn().is_ongoing());
        add(&mut w, &foo(0));
        assert!(w.txn().is_ongoing());
        if has_error {
            w.txn().abortable_error(broken()).unwrap();
            assert!(w.txn().is_ongoing());
        }
        match is_commit {
            true => w.sender.commit().unwrap(),
            false => w.sender.abort().unwrap(),
        };
        assert!(w.txn().is_ongoing());
        w.prepare_end(is_commit, None, None);
        w.run_until(|w| !w.txn().is_ongoing());
    }
    let mut w = initialized(false);
    w.sender.begin().unwrap();
    add(&mut w, &foo(0));
    w.txn().fatal_error(broken());
    assert!(!w.txn().is_ongoing());
}

/// Java: TransactionManagerTest.testEndTxnNotSentIfIncompleteBatches
#[test]
fn a_transaction_ends_after_its_batches() {
    let mut w = initialized(false);
    w.sender.begin().unwrap();
    add(&mut w, &tp(0));
    w.sender.commit().unwrap();
    assert!(w.txn().next(true).is_none());
    assert!(w.txn().next(false).unwrap().request.is_end());
}

/// Java: TransactionManagerTest.testCommitTransactionWithUnsentProduceRequest,
/// Java: TransactionManagerTest.testCommitTransactionWithInFlightProduceRequest
#[test]
fn a_commit_waits_for_the_answers() {
    for is_sent in [false, true] {
        let (mut w, mut sent) = with_record();
        if is_sent {
            w.run_until(|w| w.waiting(&tp(0)) == 0);
        }
        w.sender.commit().unwrap();
        w.run_until(|w| w.waiting(&tp(0)) == 0);
        for _ in 0..4 {
            assert!(w.sender.has_incomplete());
            assert!(w.txn().in_flight().is_none());
            assert!(!sent.is_done());
            w.run_once();
        }
        assert_eq!(w.in_flight.len(), 1);
        w.respond(&[(tp(0), written(0))]);
        assert_eq!(offset(&mut sent), Some(0));
        assert!(!w.sender.has_incomplete());
        assert!(w.txn().in_flight().is_none());
        w.run_until(|w| w.txn().in_flight().is_some());
        assert!(w.asked.last().is_some_and(is_end));
        w.answer(Answer::Ended {
            code: 0,
            next: None,
        });
        run_until_ready(&mut w);
        assert!(w.txn().in_flight().is_none());
    }
}

/// Java: TransactionManagerTest.testFlushPendingPartitionsOnCommit
#[test]
fn a_commit_adds_partitions_and_sends_batches_first() {
    let mut w = initialized(false);
    w.sender.begin().unwrap();
    let sent = w.append(&tp(0));
    let commit = w.sender.commit().unwrap();
    assert!(!w.txn().contains(&tp(0)));
    w.prepare_add_partitions(&[(tp(0), None)]);
    w.run_until(|w| w.txn().contains(&tp(0)));
    assert!(!sent.is_done() && commit.get().is_none());
    w.prepare_produce(&tp(0), written(0));
    w.run_until(|_| sent.is_done());
    assert!(commit.get().is_none());
    assert!(w.txn().is_ongoing() && w.txn().is_ending());
    w.answer(Answer::Ended {
        code: 0,
        next: None,
    });
    w.finish(&commit).unwrap();
    assert!(!w.txn().is_ongoing());
}

/// Java: TransactionManagerTest.testSenderShutdownWithPendingTransactions
#[test]
fn a_producer_is_closed_after_the_end_of_its_transaction() {
    let mut w = initialized(false);
    let mut sent = begin_with_record(&mut w);
    w.prepare_produce(&tp(0), written(0));
    w.run_until(|w| w.produce.is_empty());
    w.sender.close();
    w.run_once();
    // A call of the application is refused now, but this one was there just before.
    assert!(is_state_error(w.sender.commit()));
    let commit = w.txn().commit().unwrap();
    assert!(!w.sender.is_finished());
    w.prepare_end(true, None, None);
    w.finish(&commit).unwrap();
    assert_eq!(offset(&mut sent), Some(0));
    assert!(w.sender.is_finished());
}

/// Java: TransactionManagerTest.testCancelUnsentAddPartitionsAndProduceOnAbort
#[test]
fn an_abort_sends_nothing_that_was_not_sent() {
    let mut w = initialized(false);
    let asked = w.asked.len();
    w.sender.begin().unwrap();
    w.txn().add_partition(&tp(0)).unwrap();
    let mut sent = w.append(&tp(0));
    let abort = w.sender.abort().unwrap();
    w.finish(&abort).unwrap();
    assert_eq!(w.txn().state, State::Ready);
    assert!(matches!(error(&mut sent), Error::Aborted));
    assert_eq!(w.asked.len(), asked);
    assert!(w.in_flight.is_empty());
}

/// Java: TransactionManagerTest.testAbortResendsAddPartitionErrorIfRetried
#[test]
fn an_abort_waits_for_a_partition_that_the_coordinator_may_have() {
    let mut w = initialized(false);
    w.sender.begin().unwrap();
    let mut sent = w.append(&tp(0));
    w.prepare_add_partitions(&[(tp(0), Some(E::UnknownTopicOrPartition))]);
    w.run_until(|w| w.calls.is_empty());
    assert!(!sent.is_done());
    let abort = w.sender.abort().unwrap();
    w.prepare_add_partitions(&[(tp(0), None)]);
    w.prepare_end(false, None, None);
    w.finish(&abort).unwrap();
    assert!(w.calls.is_empty());
    assert_eq!(w.txn().state, State::Ready);
    assert!(matches!(error(&mut sent), Error::Aborted));
}

/// Java: TransactionManagerTest.testAbortResendsProduceRequestIfRetried
#[test]
fn an_abort_waits_for_a_batch_that_the_broker_may_have() {
    let (mut w, mut sent) = with_record();
    w.prepare_produce(&tp(0), refused(E::RequestTimedOut));
    w.run_until(|w| w.produce.is_empty());
    assert!(!sent.is_done());
    let abort = w.sender.abort().unwrap();
    w.prepare_produce(&tp(0), written(0));
    w.prepare_end(false, None, None);
    w.finish(&abort).unwrap();
    assert_eq!(w.txn().state, State::Ready);
    let at = result(&mut sent).unwrap().unwrap();
    assert_eq!((&*at.topic, at.offset), (TOPIC, Some(0)));
}

/// Java: TransactionManagerTest.shouldNotSendAbortTxnRequestWhenOnlyAddPartitionsRequestFailed,
/// Java: TransactionManagerTest.shouldNotSendAbortTxnRequestWhenOnlyAddOffsetsRequestFailed
#[test]
fn a_transaction_that_the_coordinator_does_not_know_needs_no_end() {
    let mut w = initialized(false);
    w.sender.begin().unwrap();
    w.txn().add_partition(&tp(0)).unwrap();
    w.prepare_add_partitions(&[(tp(0), Some(E::TopicAuthorizationFailed))]);
    w.run_until(|w| w.calls.is_empty());
    let abort = w.sender.abort().unwrap();
    assert!(abort.get().is_none());
    w.finish(&abort).unwrap();
    assert!(!w.asked.iter().any(is_end));

    w.sender.begin().unwrap();
    let result = send_offsets(&mut w, &[tp(1)]);
    let abort = w.sender.abort().unwrap();
    w.prepare_add_offsets(E::GroupAuthorizationFailed);
    w.finish(&abort).unwrap();
    assert_eq!(w.txn().state, State::Ready);
    assert!(result.take().unwrap().is_err());
    assert!(!w.asked.iter().any(is_end));
}

/// Java: TransactionManagerTest.shouldFailAbortIfAddOffsetsFailsWithFatalError
#[test]
fn a_fatal_error_stops_an_abort() {
    let mut w = initialized(false);
    w.sender.begin().unwrap();
    send_offsets(&mut w, &[tp(1)]);
    let abort = w.sender.abort().unwrap();
    w.prepare_add_offsets(E::UnknownServerError);
    assert!(w.finish(&abort).is_err());
    assert!(w.txn().has_fatal_error());
}

/// Java: TransactionManagerTest.testRetryAbortTransactionAfterTimeout,
/// Java: TransactionManagerTest.testRetryCommitTransactionAfterTimeout
#[test]
fn the_end_can_be_waited_for_again() {
    for is_commit in [false, true] {
        let (mut w, sent) = with_record();
        let end = |w: &mut World, is_commit| match is_commit {
            true => w.sender.commit(),
            false => w.sender.abort(),
        };
        let result = end(&mut w, is_commit).unwrap();
        // Nobody waits any longer.
        assert!(result.take().is_none());
        w.prepare_produce(&tp(0), written(0));
        w.prepare_end(is_commit, None, None);
        run_until_ready(&mut w);
        assert!(sent.is_done());
        assert!(result.get().unwrap().is_ok() && !result.is_seen());
        assert!(is_state_error(w.sender.initialize()));
        assert!(is_state_error(w.sender.begin()));
        assert!(is_state_error(end(&mut w, !is_commit)));
        assert!(is_state_error(w.txn().add_partition(&tp(0))));
        let asked = w.asked.len();
        let again = end(&mut w, is_commit).unwrap();
        assert!(again.take().unwrap().is_ok());
        assert!(result.is_seen(), "both are the same");
        w.sender.begin().unwrap();
        assert!(w.txn().is_ongoing());
        w.run_once();
        assert_eq!(w.asked.len(), asked);
    }
}

/// Java: TransactionManagerTest.testRetryInitTransactionsAfterTimeout
#[test]
fn the_first_id_can_be_waited_for_again() {
    let mut w = World::new(config(true));
    let result = w.sender.initialize().unwrap();
    w.prepare_coordinator(Coordinator::Transaction, None);
    w.run_until(|w| w.txn().coordinator(Coordinator::Transaction).is_some());
    assert!(result.take().is_none());
    w.prepare_producer_id(None, PRODUCER.id, PRODUCER.epoch);
    w.run_until(|w| w.txn().identity.is_valid());
    assert!(result.get().unwrap().is_ok() && !result.is_seen());
    assert!(is_state_error(w.sender.begin()));
    assert!(is_state_error(w.sender.abort()));
    assert!(is_state_error(w.sender.commit()));
    assert!(is_state_error(w.txn().add_partition(&tp(0))));
    let again = w.sender.initialize().unwrap();
    assert!(again.take().unwrap().is_ok());
    assert!(result.is_seen(), "both are the same");
    assert!(is_state_error(w.sender.initialize()));
    w.sender.begin().unwrap();
    assert!(w.txn().is_ongoing());
}

/// Java: TransactionManagerTest.testRetryAbortTransaction,
/// Java: TransactionManagerTest.testRetryCommitTransaction,
/// Java: TransactionManagerTest.testRetryAbortTransactionAfterCommitTimeout,
/// Java: TransactionManagerTest.testRetryCommitTransactionAfterAbortTimeout
#[test]
fn the_end_is_sent_again_if_there_is_no_answer() {
    for is_commit in [false, true] {
        let mut w = initialized(false);
        w.sender.begin().unwrap();
        add(&mut w, &tp(0));
        write(&mut w, &tp(0), 0);
        let end = |w: &mut World, is_commit| match is_commit {
            true => w.sender.commit(),
            false => w.sender.abort(),
        };
        let result = end(&mut w, is_commit).unwrap();
        w.prepare(is_end, Answer::Lost);
        w.run_until(|w| w.calls.is_empty());
        assert!(result.take().is_none());
        w.prepare_coordinator(Coordinator::Transaction, None);
        w.run_until(|w| w.calls.is_empty());
        assert!(is_state_error(end(&mut w, !is_commit)));
        let again = end(&mut w, is_commit).unwrap();
        w.prepare_end(is_commit, None, None);
        // Java goes on with the old epoch, but then the lost request could end the next transaction (K-16).
        w.prepare_producer_id(None, NEXT_EPOCH.id, NEXT_EPOCH.epoch);
        w.finish(&again).unwrap();
        assert!(result.is_seen(), "both are the same");
        assert!(!w.txn().is_ongoing());
        assert_eq!(w.txn().identity, NEXT_EPOCH);
        assert_eq!(w.asked.iter().filter(|r| is_end(r)).count(), 2);
    }
}

/// The new epoch after a lost answer is not a part of the transaction (K-16).
#[test]
fn a_commit_has_succeeded_even_if_there_is_no_new_epoch() {
    // The last one: the coordinator is another one now, and nobody tells us which one.
    for (e, has_coordinator) in [
        (E::ProducerFenced, true),
        (E::TransactionAbortable, true),
        (E::TransactionalIdAuthorizationFailed, false),
    ] {
        let mut w = initialized(false);
        w.sender.begin().unwrap();
        add(&mut w, &tp(0));
        let commit = w.sender.commit().unwrap();
        w.prepare(is_end, Answer::Lost);
        w.prepare_coordinator(Coordinator::Transaction, None);
        w.prepare_end(true, None, None);
        if has_coordinator {
            w.prepare_producer_id(e, -1, -1);
        } else {
            w.prepare_producer_id(E::NotCoordinator, -1, -1);
            w.prepare_coordinator(Coordinator::Transaction, e);
        }
        w.finish(&commit).unwrap();
        assert!(w.calls.is_empty());
        assert_eq!(w.sender.begin().unwrap_err().code(), Some(e));
    }
}

/// Java: TransactionManagerTest.testInvalidProducerEpochConvertToProducerFencedInEndTxn
#[test]
fn an_old_epoch_ends_no_transaction() {
    for e in [E::ProducerFenced, E::InvalidProducerEpoch] {
        let (mut w, mut sent) = with_record();
        let commit = w.sender.commit().unwrap();
        w.prepare_produce(&tp(0), written(0));
        w.prepare_end(true, e, None);
        let e = w.finish(&commit).unwrap_err();
        assert_eq!(e.code(), Some(E::ProducerFenced));
        assert_eq!(offset(&mut sent), Some(0));
        assert_fenced(&mut w);
    }
}

/// Java: TransactionManagerTest.testTransactionAbortableExceptionInEndTxn
#[test]
fn a_refused_commit_can_be_aborted_but_not_a_refused_abort() {
    let e = E::TransactionAbortable;
    let (mut w, mut sent) = with_record();
    let commit = w.sender.commit().unwrap();
    w.prepare_produce(&tp(0), written(0));
    w.prepare_end(true, e, None);
    assert_eq!(w.finish(&commit).unwrap_err().code(), Some(e));
    assert_eq!(offset(&mut sent), Some(0));
    let abort = assert_abortable(&mut w, e);
    // One more abort would not help either.
    w.prepare_end(false, e, None);
    assert_eq!(w.finish(&abort).unwrap_err().code(), Some(e));
    assert_fatal(&mut w, e);
}

/// Java: TransactionManagerTest.testFatalErrorWhenProduceResponseWithInvalidPidMapping
#[test]
fn a_forgotten_producer_id_is_fatal() {
    let mut w = initialized(true);
    w.sender.begin().unwrap();
    refuse(&mut w, &tp(0), E::InvalidProducerIdMapping);
    assert!(w.txn().has_fatal_error());
}

/// Java: TransactionManagerTest.testCommitWithTopicAuthorizationFailureInAddPartitionsInFlight
#[test]
fn a_commit_fails_if_a_partition_cannot_be_added() {
    let (foo, bar) = (foo(0), (Arc::from("bar"), 0));
    let mut w = initialized(false);
    w.set_topic("foo", 1);
    w.set_topic("bar", 1);
    w.sender.begin().unwrap();
    let mut sent = [w.append(&foo), w.append(&bar)];
    let commit = w.sender.commit().unwrap();
    w.run_once();
    assert!(!w.txn().has_error());
    assert!(commit.get().is_none());
    assert!(sent.iter().all(|s| !s.is_done()));
    let Some(Request::AddPartitions { partitions, .. }) = w.asked.last() else {
        panic!("both are added");
    };
    assert_eq!(*partitions, [bar.clone(), foo.clone()]);
    let denied = E::TopicAuthorizationFailed;
    w.answer(Answer::Partitions(vec![
        (foo, denied.code()),
        (bar, E::OperationNotAttempted.code()),
    ]));
    assert!(w.txn().has_error());
    w.run_once();
    let failed = commit.take().unwrap().unwrap_err();
    assert_eq!(failed.code(), Some(denied));
    for sent in &mut sent {
        assert_eq!(error(sent).code(), Some(denied));
    }
}

/// Java: TransactionManagerTest.testRecoveryFromAbortableErrorTransactionNotStarted
#[test]
fn it_goes_on_after_a_transaction_that_never_began() {
    let mut w = initialized(false);
    w.set_topic("foo", 1);
    w.sender.begin().unwrap();
    let mut sent = w.append(&foo(0));
    w.prepare_add_partitions(&[(foo(0), Some(E::TopicAuthorizationFailed))]);
    w.run_until(|w| w.calls.is_empty());
    assert_eq!(w.txn().state, State::AbortableError);
    let abort = w.sender.abort().unwrap();
    w.run_until(|_| sent.is_done());
    error(&mut sent);
    run_until_ready(&mut w);
    assert!(abort.take().unwrap().is_ok());
    one_more_transaction(&mut w);
}

/// Java: TransactionManagerTest.testRecoveryFromAbortableErrorTransactionStarted
#[test]
fn it_goes_on_after_a_transaction_with_an_error() {
    let mut w = initialized(false);
    w.set_topic("foo", 1);
    w.sender.begin().unwrap();
    add(&mut w, &tp(0));
    let mut sent = [w.append(&foo(0)), w.append(&foo(0))];
    w.prepare_add_partitions(&[(foo(0), Some(E::TopicAuthorizationFailed))]);
    w.run_until(|w| w.txn().state == State::AbortableError);
    assert!(w.txn().contains(&tp(0)) && !w.txn().contains(&foo(0)));
    assert!(sent.iter().all(|s| !s.is_done()));
    w.prepare_end(false, None, None);
    let abort = w.sender.abort().unwrap();
    run_until_ready(&mut w);
    for sent in &mut sent {
        error(sent);
    }
    assert!(abort.take().unwrap().is_ok());
    one_more_transaction(&mut w);
}

/// Java: TransactionManagerTest.testRecoveryFromAbortableErrorProduceRequestInRetry
#[test]
fn it_goes_on_after_a_batch_that_was_sent_again() {
    let (mut w, mut sent) = with_record();
    w.set_topic("foo", 1);
    w.prepare_produce(&tp(0), refused(E::RequestTimedOut));
    w.run_until(|w| w.produce.is_empty());
    assert!(!sent.is_done());
    assert!(w.sender.has_incomplete());
    let mut denied = w.append(&foo(0));
    w.prepare_add_partitions(&[(foo(0), Some(E::TopicAuthorizationFailed))]);
    w.run_until(|w| w.txn().state == State::AbortableError);
    assert!(w.txn().contains(&tp(0)) && !w.txn().contains(&foo(0)));
    assert!(!sent.is_done());
    // Java sends it only now, because it does not send batches while it asks the coordinator.
    w.run_until(|w| !w.in_flight.is_empty());
    w.respond(&[(tp(0), written(0))]);
    assert_eq!(offset(&mut sent), Some(0));
    w.run_until(|_| denied.is_done());
    assert_eq!(error(&mut denied).code(), Some(E::TopicAuthorizationFailed));
    w.prepare_end(false, None, None);
    let abort = w.sender.abort().unwrap();
    run_until_ready(&mut w);
    assert!(abort.take().unwrap().is_ok());
    one_more_transaction(&mut w);
}

/// Java: TransactionManagerTest.testDisallowCommitOnProduceFailure,
/// Java: TransactionManagerTest.testAllowAbortOnProduceFailure
#[test]
fn a_lost_record_means_no_commit_but_an_abort() {
    for is_commit in [false, true] {
        let (mut w, mut sent) = with_record();
        let commit = is_commit.then(|| w.sender.commit().unwrap());
        w.prepare_produce(&tp(0), refused(E::OutOfOrderSequenceNumber));
        w.run_until(|_| sent.is_done());
        assert_eq!(error(&mut sent).code(), Some(E::OutOfOrderSequenceNumber));
        if let Some(commit) = commit {
            assert!(w.finish(&commit).is_err());
        }
        assert_eq!(w.txn().state, State::AbortableError);
        assert!(!w.asked.iter().any(is_end));
        let abort = w.sender.abort().unwrap();
        w.prepare_end(false, None, None);
        w.prepare_producer_id(None, NEXT_EPOCH.id, NEXT_EPOCH.epoch);
        w.finish(&abort).unwrap();
        assert_eq!(w.txn().state, State::Ready);
        // As in Java, an error during the commit needs no new epoch, because the number of the batch is free again.
        let by = if is_commit { PRODUCER } else { NEXT_EPOCH };
        assert_eq!(w.txn().identity, by);
    }
}

/// Java: TransactionManagerTest.testAbortableErrorWhileAbortInProgress
#[test]
fn an_error_during_an_abort_changes_nothing() {
    let (mut w, sent) = with_record();
    w.run_until(|w| w.waiting(&tp(0)) == 0);
    let abort = w.sender.abort().unwrap();
    assert_eq!(w.txn().state, State::Aborting);
    w.run_once();
    assert!(!sent.is_done());
    w.respond(&[(tp(0), refused(E::OutOfOrderSequenceNumber))]);
    assert!(sent.is_done());
    assert_eq!(w.txn().state, State::Aborting);
    w.prepare_end(false, None, None);
    w.finish(&abort).unwrap();
    assert_eq!(w.txn().state, State::Ready);
}

/// Java: TransactionManagerTest.testTransitionToAbortableErrorOnBatchExpiry,
/// Java: TransactionManagerTest.testTransitionToAbortableErrorOnMultipleBatchExpiry
#[test]
fn records_that_are_too_old_need_an_abort() {
    for partitions in [vec![tp(0)], vec![tp(0), tp(1)]] {
        let mut w = initialized(false);
        w.sender.begin().unwrap();
        let mut sent: Vec<_> = partitions.iter().map(|p| w.append(p)).collect();
        let codes: Vec<_> = partitions.iter().map(|p| (p.clone(), None)).collect();
        w.prepare_add_partitions(&codes);
        w.run_until(|w| partitions.iter().all(|p| w.txn().contains(p)));
        assert!(partitions.iter().all(|p| w.txn().may_send_to(p)));
        assert!(sent.iter().all(|s| !s.is_done()));
        w.sleep(ms(10_000));
        w.away(BROKER, ms(100));
        w.run_until(|_| sent.iter().all(Sent::is_done));
        assert!(w.in_flight.is_empty());
        for sent in &mut sent {
            assert!(is_expired(&error(sent)));
        }
        assert_eq!(w.txn().state, State::AbortableError);
    }
}

/// Java: TransactionManagerTest.testDropCommitOnBatchExpiry
#[test]
fn nothing_is_committed_if_a_record_is_too_old() {
    let (mut w, mut sent) = with_record();
    let commit = w.sender.commit().unwrap();
    w.sleep(ms(10_000));
    w.run_until(|_| sent.is_done());
    assert!(is_expired(&error(&mut sent)));
    let e = w.finish(&commit).unwrap_err();
    assert!(matches!(e, Error::Abortable(e) if is_expired(&e)));
    assert_eq!(w.txn().state, State::AbortableError);
    assert!(w.txn().is_ongoing() && !w.txn().is_ending());
    assert!(w.txn().contains(&tp(0)));
    assert!(!w.asked.iter().any(is_end));
    let abort = w.sender.abort().unwrap();
    w.prepare_end(false, None, None);
    w.finish(&abort).unwrap();
    assert!(!w.txn().is_ongoing());
    assert!(!w.txn().contains(&tp(0)));
}

/// Java: TransactionManagerTest.testTransitionToFatalErrorWhenRetriedBatchIsExpired
#[test]
fn without_new_epochs_a_batch_with_an_unknown_end_is_fatal() {
    let mut w = initialized_by_old_broker();
    let mut sent = begin_with_record(&mut w);
    w.prepare_produce(&tp(0), refused(E::NotLeaderOrFollower));
    w.run_until(|w| w.produce.is_empty());
    assert!(!sent.is_done());
    let commit = w.sender.commit().unwrap();
    w.sleep(ms(10_000));
    w.away(BROKER, ms(100));
    w.run_until(|_| sent.is_done());
    assert!(is_expired(&error(&mut sent)));
    assert!(w.finish(&commit).is_err());
    w.run_until(|w| w.txn().has_fatal_error());
    assert!(!w.txn().is_ongoing());
    assert!(!w.asked.iter().any(is_end));
}

#[test]
fn a_new_queue_cannot_be_published_after_the_commit_scan() {
    use std::cell::RefCell;

    for v2 in [false, true] {
        let mut w = initialized(v2);
        w.sender.begin().unwrap();
        let queues = w.queues.clone();
        let topic = queues.topic(TOPIC).unwrap();
        let row = Row {
            timestamp: 0,
            key: None,
            value: None,
            headers: HeadersRef::default(),
        };
        let sender = RefCell::new(&mut w.sender);
        let ended = RefCell::new(None);
        let now = || {
            // The append has already passed the gate and locked this partition, but its
            // queue is still empty and the sender does not know about it.
            *ended.borrow_mut() = Some(sender.borrow_mut().commit().unwrap());
            w.now
        };
        let appended = queues.append(topic, Some(1), &row, now, &mut None);
        assert!(
            matches!(appended, Err(e) if matches!(*e, Refusal::Ended)),
            "V2={v2}: the commit already scanned the queues"
        );
        let commit = ended.into_inner().unwrap();
        w.finish(&commit).unwrap();
        assert_eq!(w.waiting(&tp(1)), 0);
        assert!(w.in_flight.is_empty());
    }
}
