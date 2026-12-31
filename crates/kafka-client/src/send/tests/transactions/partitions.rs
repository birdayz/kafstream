//! How partitions get into a transaction, and what may be sent to them.

use super::*;

/// Java: TransactionManagerTest.testFailIfNotReadyForSendNoProducerId,
/// Java: TransactionManagerTest.testFailIfNotReadyForSendNoOngoingTransaction,
/// Java: TransactionManagerTest.testFailIfNotReadyForSendAfterAbortableError,
/// Java: TransactionManagerTest.testFailIfNotReadyForSendAfterFatalError,
/// Java: TransactionManagerTest.testNotReadyForSendBeforeInitTransactions,
/// Java: TransactionManagerTest.testNotReadyForSendBeforeBeginTransaction,
/// Java: TransactionManagerTest.testNotReadyForSendAfterAbortableError,
/// Java: TransactionManagerTest.testNotReadyForSendAfterFatalError
#[test]
fn records_need_an_open_transaction() {
    let append = |w: &World| match w.try_append(TOPIC, Some(0), 0, None, None) {
        Ok(_) => Ok(()),
        Err(Refusal::Error(e)) => Err(e),
        Err(Refusal::Memory(_)) => panic!("there is memory"),
        Err(Refusal::Ended) => Err(crate::send::transaction_ended()),
    };
    let mut w = World::new(config(true));
    assert!(is_state_error(w.txn().add_partition(&tp(0))));
    assert!(is_state_error(append(&w)));
    let mut w = initialize(w);
    assert!(is_state_error(w.txn().add_partition(&tp(0))));
    assert!(is_state_error(append(&w)));
    w.sender.begin().unwrap();
    append(&w).unwrap();
    w.txn().add_partition(&tp(0)).unwrap();
    w.txn().abortable_error(broken()).unwrap();
    w.run_once();
    let is_earlier = |r: Result<()>| matches!(r, Err(Error::Earlier(_)));
    assert!(is_earlier(w.txn().add_partition(&tp(0))));
    assert!(is_earlier(append(&w)));

    let mut w = initialized(false);
    w.txn().fatal_error(broken());
    w.run_once();
    assert!(is_earlier(w.txn().add_partition(&tp(0))));
    assert!(is_earlier(append(&w)));
}

/// Java: TransactionManagerTest.testFailIfNotReadyForSendIdempotentProducer,
/// Java: TransactionManagerTest.testFailIfNotReadyForSendIdempotentProducerFatalError
#[test]
fn without_transactions_only_a_fatal_error_stops_records() {
    for v2 in [false, true] {
        let mut w = World::new(config(false));
        w.txn().set_v2(v2);
        w.txn().add_partition(&tp(0)).unwrap();
        w.txn().fatal_error(broken());
        let e = w.txn().add_partition(&tp(0)).unwrap_err();
        assert!(matches!(e, Error::Earlier(_)));
    }
}

/// Java: TransactionManagerTest.testMaybeAddPartitionToTransaction
#[test]
fn the_coordinator_hears_once_of_a_partition() {
    let mut w = initialized(false);
    w.sender.begin().unwrap();
    w.txn().add_partition(&foo(0)).unwrap();
    let is_waiting = |w: &mut World| {
        let txn = w.txn();
        txn.has_partitions_to_add() && !txn.contains(&foo(0)) && txn.is_adding(&foo(0))
    };
    assert!(is_waiting(&mut w));
    w.run_once();
    assert!(is_waiting(&mut w));
    w.answer(Answer::Partitions(vec![(foo(0), 0)]));
    let is_added = |w: &mut World| {
        let txn = w.txn();
        !txn.has_partitions_to_add() && txn.contains(&foo(0)) && !txn.is_adding(&foo(0))
    };
    assert!(is_added(&mut w));
    w.txn().add_partition(&foo(0)).unwrap();
    assert!(is_added(&mut w));
    assert!(w.txn().next(true).is_none());
}

/// Java: TransactionManagerTest.testMaybeAddPartitionToTransactionInTransactionV2
#[test]
fn with_version_2_a_partition_is_there_at_once() {
    let mut w = initialized(true);
    w.sender.begin().unwrap();
    for _ in 0..2 {
        w.txn().add_partition(&foo(0)).unwrap();
        assert!(!w.txn().has_partitions_to_add());
        assert!(w.txn().contains(&foo(0)) && !w.txn().is_adding(&foo(0)));
    }
}

/// Java: TransactionManagerTest.testAddPartitionToTransactionOverridesRetryBackoffForConcurrentTransactions,
/// Java: TransactionManagerTest.testAddPartitionToTransactionRetainsRetryBackoffForRegularRetriableError,
/// Java: TransactionManagerTest.testAddPartitionToTransactionRetainsRetryBackoffWhenPartitionsAlreadyAdded
#[test]
fn only_the_first_partition_of_a_transaction_comes_back_quickly() {
    // The error, whether there was another partition before, and the pause.
    for (e, is_second, pause) in [
        (E::ConcurrentTransactions, false, 20),
        (E::ConcurrentTransactions, true, 100),
        (E::CoordinatorLoadInProgress, false, 100),
        (E::CoordinatorNotAvailable, false, 100),
    ] {
        let mut w = initialize(World::new(ProducerConfig {
            retry_backoff: ms(100),
            ..config(true)
        }));
        w.sender.begin().unwrap();
        if is_second {
            add(&mut w, &foo(0));
        }
        w.txn().add_partition(&foo(1)).unwrap();
        assert!(w.txn().has_partitions_to_add());
        assert!(!w.txn().contains(&foo(1)) && w.txn().is_adding(&foo(1)));
        w.prepare_add_partitions(&[(foo(1), Some(e))]);
        w.run_until(|w| w.calls.is_empty());
        let call = w.txn().next(false).expect("it is asked again");
        assert_eq!(call.backoff, ms(pause), "{e:?}");
        assert!(call.is_retry || matches!(call.request, Request::FindCoordinator(..)));
    }
}

/// Java: TransactionManagerTest.testIsSendToPartitionAllowedWithPendingPartitionAfterAbortableError,
/// Java: TransactionManagerTest.testIsSendToPartitionAllowedWithInFlightPartitionAddAfterAbortableError,
/// Java: TransactionManagerTest.testIsSendToPartitionAllowedWithPendingPartitionAfterFatalError,
/// Java: TransactionManagerTest.testIsSendToPartitionAllowedWithInFlightPartitionAddAfterFatalError,
/// Java: TransactionManagerTest.testIsSendToPartitionAllowedWithAddedPartitionAfterAbortableError,
/// Java: TransactionManagerTest.testIsSendToPartitionAllowedWithAddedPartitionAfterFatalError,
/// Java: TransactionManagerTest.testIsSendToPartitionAllowedWithPartitionNotAdded
#[test]
fn batches_go_only_to_partitions_that_were_added() {
    let pending = |w: &mut World| w.txn().add_partition(&tp(0)).unwrap();
    let in_flight = |w: &mut World| {
        w.txn().add_partition(&tp(0)).unwrap();
        w.run_until(|w| w.txn().in_flight().is_some());
    };
    let added = |w: &mut World| add(w, &tp(0));
    let begun = || {
        let mut w = initialized(false);
        w.sender.begin().unwrap();
        w
    };
    assert!(!begun().txn().may_send_to(&tp(0)));
    let all: [fn(&mut World); 3] = [pending, in_flight, added];
    for (prepare, is_added) in all.into_iter().zip([false, false, true]) {
        let mut w = begun();
        prepare(&mut w);
        assert_eq!(w.txn().may_send_to(&tp(0)), is_added);
        w.txn().abortable_error(broken()).unwrap();
        assert_eq!(w.txn().may_send_to(&tp(0)), is_added);
        assert_eq!(w.txn().state, State::AbortableError);

        let mut w = begun();
        prepare(&mut w);
        w.txn().fatal_error(broken());
        assert!(!w.txn().may_send_to(&tp(0)));
        assert!(w.txn().has_fatal_error());
    }
}

/// Java: TransactionManagerTest.testNoDrainWhenPartitionsPending,
/// Java: TransactionManagerTest.testRaiseErrorWhenNoPartitionsPendingOnDrain
#[test]
fn a_batch_waits_until_its_partition_is_added() {
    let mut w = initialized(false);
    w.set_leader(&tp(1), Some(1), None);
    w.sender.begin().unwrap();
    let sent = [w.append(&tp(0)), w.append(&tp(1))];
    for _ in 0..4 {
        w.run_once();
        assert!(!w.txn().may_send_to(&tp(0)) && !w.txn().may_send_to(&tp(1)));
        assert!(w.in_flight.is_empty());
        assert_eq!((w.waiting(&tp(0)), w.waiting(&tp(1))), (1, 1));
    }
    assert!(!w.txn().has_error());
    w.answer(Answer::Partitions(vec![(tp(0), 0), (tp(1), 0)]));
    w.run_once();
    assert_eq!((w.waiting(&tp(0)), w.waiting(&tp(1))), (0, 0));
    let brokers: Vec<_> = w.in_flight.iter().map(|r| r.broker).collect();
    assert_eq!(brokers, [0, 1]);
    assert!(sent.iter().all(|s| !s.is_done()));
}

/// Java: TransactionManagerTest.testMultipleAddPartitionsPerForOneProduce
#[test]
fn partitions_can_be_added_one_after_the_other() {
    let mut w = initialized(false);
    w.sender.begin().unwrap();
    let mut first = w.append(&tp(0));
    w.prepare_add_partitions(&[(tp(0), None)]);
    w.run_until(|w| w.txn().contains(&tp(0)));
    w.txn().add_partition(&tp(1)).unwrap();
    let mut second = w.append(&tp(0));
    assert!(!w.txn().contains(&tp(1)));
    assert!(!first.is_done() && !second.is_done());
    // Java does not send the batch before it has the answer for the second partition.
    w.prepare_add_partitions(&[(tp(1), None)]);
    w.run_until(|w| w.txn().contains(&tp(1)));
    w.run_until(|w| !w.in_flight.is_empty());
    w.respond(&[(tp(0), written(0))]);
    // Both are in one batch.
    assert_eq!(
        (offset(&mut first), offset(&mut second)),
        (Some(0), Some(1))
    );
}

/// Java: TransactionManagerTest.testHandlingOfUnknownTopicPartitionErrorOnAddPartitions
#[test]
fn a_partition_that_nobody_knows_yet_is_added_later() {
    let mut w = initialized(false);
    w.sender.begin().unwrap();
    let mut sent = w.append(&tp(0));
    w.prepare_add_partitions(&[(tp(0), Some(E::UnknownTopicOrPartition))]);
    w.run_until(|w| w.calls.is_empty());
    assert!(!w.txn().contains(&tp(0)));
    w.prepare_add_partitions(&[(tp(0), None)]);
    w.prepare_produce(&tp(0), written(0));
    w.run_until(|w| w.txn().contains(&tp(0)));
    w.run_until(|_| sent.is_done());
    assert_eq!(offset(&mut sent), Some(0));
}

/// Java: TransactionManagerTest.testTransactionalIdAuthorizationFailureInAddPartitions,
/// Java: TransactionManagerTest.testInvalidTxnStateInAddPartitions,
/// Java: TransactionManagerTest.testTransactionAbortableExceptionInAddPartitions
#[test]
fn an_error_of_a_partition_is_abortable_or_fatal() {
    for (e, is_fatal) in [
        (E::TransactionalIdAuthorizationFailed, true),
        (E::InvalidTxnState, true),
        (E::InvalidProducerIdMapping, true),
        (E::TransactionAbortable, false),
        (E::InvalidTopicException, false),
    ] {
        let mut w = initialized(false);
        w.sender.begin().unwrap();
        w.txn().add_partition(&foo(0)).unwrap();
        w.prepare_add_partitions(&[(foo(0), Some(e))]);
        w.run_until(|w| w.txn().has_error());
        assert_eq!(w.txn().last_error.as_ref().unwrap().code(), Some(e));
        match is_fatal {
            true => assert_fatal(&mut w, e),
            false => drop(assert_abortable(&mut w, e)),
        }
    }
}

/// Java: TransactionManagerTest.testProducerFencedInAddPartitionToTxn,
/// Java: TransactionManagerTest.testInvalidProducerEpochConvertToProducerFencedInAddPartitionToTxn
#[test]
fn an_old_epoch_adds_no_partitions() {
    for e in [E::ProducerFenced, E::InvalidProducerEpoch] {
        let mut w = initialized(false);
        w.sender.begin().unwrap();
        let mut sent = w.append(&tp(0));
        w.prepare_add_partitions(&[(tp(0), Some(e))]);
        w.run_until(|_| sent.is_done());
        assert!(w.txn().has_error());
        assert_eq!(error(&mut sent).code(), Some(E::ProducerFenced));
        assert_fenced(&mut w);
    }
}

/// Java: TransactionManagerTest.testTopicAuthorizationFailureInAddPartitions,
/// Java: TransactionManagerTest.shouldNotAddPartitionsToTransactionWhenTopicAuthorizationFailed
#[test]
fn without_permission_for_a_topic_nothing_is_added() {
    let (foo, bar) = (foo(0), (Arc::from("bar"), 0));
    let mut w = initialized(false);
    w.set_topic("foo", 1);
    w.set_topic("bar", 1);
    w.sender.begin().unwrap();
    let mut sent = [w.append(&foo), w.append(&bar)];
    w.prepare_add_partitions(&[
        (bar.clone(), Some(E::OperationNotAttempted)),
        (foo.clone(), Some(E::TopicAuthorizationFailed)),
    ]);
    w.run_until(|w| w.txn().has_error());
    for p in [&foo, &bar] {
        assert!(!w.txn().is_adding(p) && !w.txn().contains(p));
    }
    assert!(!w.txn().has_partitions_to_add());
    let e = w.txn().last_error.clone().unwrap().to_string();
    assert!(e.contains("foo") && !e.contains("bar"), "{e}");
    assert_abortable(&mut w, E::TopicAuthorizationFailed);
    w.run_once();
    for sent in &mut sent {
        assert!(matches!(error(sent), Error::Aborted));
    }
}

#[test]
fn the_error_names_all_topics_without_permission() {
    let mut w = initialized(false);
    w.sender.begin().unwrap();
    let of = |topic: &str, p| (Arc::from(topic), p);
    let denied = Some(E::TopicAuthorizationFailed);
    let all = [
        (of("bar", 0), denied),
        (of("bar", 1), denied),
        (of("foo", 0), denied),
    ];
    for (p, _) in &all {
        w.txn().add_partition(p).unwrap();
    }
    w.prepare_add_partitions(&all);
    w.run_until(|w| w.txn().has_error());
    let e = w.txn().last_error.clone().unwrap().to_string();
    assert!(e.contains("bar, foo"), "{e}");
}

/// Java: TransactionManagerTest.resendFailedProduceRequestAfterAbortableError,
/// Java: TransactionManagerTest.testAllowDrainInAbortableErrorState
#[test]
fn a_batch_that_was_sent_is_sent_again_after_an_error() {
    let mut w = initialized(false);
    w.sender.begin().unwrap();
    let mut sent = w.append(&tp(1));
    w.prepare_add_partitions(&[(tp(1), None)]);
    w.prepare_produce(&tp(1), refused(E::NotLeaderOrFollower));
    w.run_until(|w| w.calls.is_empty() && w.produce.is_empty());
    assert!(!sent.is_done());
    w.txn().add_partition(&tp(0)).unwrap();
    let code = E::TopicAuthorizationFailed.code();
    w.txn().next(true).expect("it adds the partition");
    w.answer(Answer::Partitions(vec![(tp(0), code)]));
    assert_eq!(w.txn().state, State::AbortableError);
    assert!(w.txn().may_send_to(&tp(1)));
    assert_eq!(w.waiting(&tp(1)), 1);
    w.prepare_produce(&tp(1), written(0));
    w.run_until(|_| sent.is_done());
    assert_eq!(offset(&mut sent), Some(0));
    assert_eq!(w.txn().state, State::AbortableError);
}
