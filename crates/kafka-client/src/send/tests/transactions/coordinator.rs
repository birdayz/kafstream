//! The coordinator, and the first producer ID.

use super::*;

/// A producer that has just been told to get its ID.
fn starting() -> (World, Promise) {
    let mut w = World::new(config(true));
    let init = w.sender.initialize().unwrap();
    (w, init)
}

fn find_coordinator(w: &mut World) {
    w.prepare_coordinator(Coordinator::Transaction, None);
    w.run_until(|w| w.txn().coordinator(Coordinator::Transaction).is_some());
    let broker = w.txn().coordinator(Coordinator::Transaction);
    assert_eq!(broker, Some(BROKER));
    let find = Request::FindCoordinator(Coordinator::Transaction, ID.into());
    assert!(w.asked.contains(&find));
}

/// Java: TransactionManagerTest.testDisconnectAndRetry
#[test]
fn the_coordinator_is_asked_for_again_without_an_answer() {
    let (mut w, _) = starting();
    w.prepare(|r| matches!(r, Request::FindCoordinator(..)), Answer::Lost);
    w.run_until(|w| w.calls.is_empty());
    assert_eq!(w.txn().coordinator(Coordinator::Transaction), None);
    find_coordinator(&mut w);
}

/// Java: TransactionManagerTest.testInitializeTransactionsTwiceRaisesError
#[test]
fn a_producer_is_initialized_only_once() {
    let mut w = initialized(false);
    assert!(is_state_error(w.sender.initialize()));
    assert_eq!(w.txn().state, State::Ready);
    w.sender.begin().unwrap();
}

/// Java: TransactionManagerTest.testUnsupportedFindCoordinator,
/// Java: TransactionManagerTest.testUnsupportedInitTransactions
#[test]
fn a_broker_without_transactions_is_a_fatal_error() {
    let too_old = || Answer::Unsupported(Error::UnsupportedVersion("too old".into()));
    let is_unsupported = |e: Option<Error>| matches!(e, Some(Error::UnsupportedVersion(_)));
    for has_coordinator in [false, true] {
        let (mut w, init) = starting();
        if has_coordinator {
            find_coordinator(&mut w);
            assert!(!w.txn().has_error());
            w.prepare(is_init, too_old());
        } else {
            let find = Request::FindCoordinator(Coordinator::Transaction, ID.into());
            w.prepare(move |r| *r == find, too_old());
        }
        w.run_until(|w| w.txn().has_fatal_error());
        assert!(is_unsupported(w.txn().last_error.clone()));
        assert!(is_unsupported(w.finish(&init).err()));
    }
}

/// Java: TransactionManagerTest.testLookupCoordinatorOnDisconnectAfterSend,
/// Java: TransactionManagerTest.testLookupCoordinatorOnDisconnectBeforeSend,
/// Java: TransactionManagerTest.testLookupCoordinatorOnNotCoordinatorError
#[test]
fn another_coordinator_is_looked_for_when_the_old_one_is_gone() {
    let lost = |w: &mut World| w.prepare(is_init, Answer::Lost);
    let not_sent = |w: &mut World| {
        w.run_until(|w| w.txn().in_flight().is_some());
        w.answer(Answer::NotSent);
    };
    let refused = |w: &mut World| w.prepare_producer_id(E::NotCoordinator, -1, -1);
    for goes_away in [lost, not_sent, refused] {
        let (mut w, init) = starting();
        find_coordinator(&mut w);
        goes_away(&mut w);
        w.run_until(|w| w.txn().coordinator(Coordinator::Transaction).is_none());
        assert!(init.get().is_none());
        assert!(!w.txn().identity.is_valid());
        find_coordinator(&mut w);
        assert!(init.get().is_none());
        w.prepare_producer_id(None, PRODUCER.id, PRODUCER.epoch);
        w.finish(&init).unwrap();
        assert_eq!(w.txn().identity, PRODUCER);
    }
}

/// Java: TransactionManagerTest.testTransactionalIdAuthorizationFailureInFindCoordinator
#[test]
fn without_permission_there_is_no_coordinator() {
    let e = E::TransactionalIdAuthorizationFailed;
    let (mut w, init) = starting();
    w.prepare_coordinator(Coordinator::Transaction, e);
    w.run_until(|w| w.txn().has_error());
    assert_eq!(w.txn().last_error.as_ref().unwrap().code(), Some(e));
    assert_eq!(w.finish(&init).unwrap_err().code(), Some(e));
    assert_fatal(&mut w, e);
}

/// Java: TransactionManagerTest.testTransactionalIdAuthorizationFailureInInitProducerId,
/// Java: TransactionManagerTest.testTransactionAbortableExceptionInInitProducerId
#[test]
fn some_errors_of_the_first_id_are_not_fatal() {
    for e in [
        E::TransactionalIdAuthorizationFailed,
        E::TransactionAbortable,
    ] {
        let (mut w, init) = starting();
        find_coordinator(&mut w);
        w.prepare_producer_id(e, PRODUCER.id, -1);
        w.run_until(|w| w.txn().has_error());
        assert_eq!(init.take().unwrap().unwrap_err().code(), Some(e));
        assert_abortable(&mut w, e);
    }
}

/// Java: TransactionManagerTest.testProducerFencedExceptionInInitProducerId,
/// Java: TransactionManagerTest.testInvalidProducerEpochConvertToProducerFencedInInitProducerId
#[test]
fn an_old_epoch_gets_no_new_one() {
    for e in [E::ProducerFenced, E::InvalidProducerEpoch] {
        let (mut w, init) = starting();
        find_coordinator(&mut w);
        w.prepare_producer_id(e, PRODUCER.id, PRODUCER.epoch);
        w.run_until(|w| w.txn().has_error());
        let e = init.take().unwrap().unwrap_err();
        assert_eq!(e.code(), Some(E::ProducerFenced));
        assert_fenced(&mut w);
    }
}

/// Java: TransactionManagerTest.testRetriableErrors,
/// Java: TransactionManagerTest.testCoordinatorNotAvailable
#[test]
fn passing_errors_are_tried_again() {
    for e in [
        E::UnknownTopicOrPartition,
        E::RequestTimedOut,
        E::CoordinatorLoadInProgress,
        E::ConcurrentTransactions,
        E::CoordinatorNotAvailable,
    ] {
        let (mut w, init) = starting();
        w.prepare_coordinator(Coordinator::Transaction, e);
        find_coordinator(&mut w);
        // After some errors, it could be another coordinator each time.
        let again = |w: &mut World| {
            if e == E::CoordinatorNotAvailable {
                w.prepare_coordinator(Coordinator::Transaction, None);
            }
        };
        w.prepare_producer_id(e, -1, -1);
        again(&mut w);
        w.prepare_producer_id(None, PRODUCER.id, PRODUCER.epoch);
        w.finish(&init).unwrap();
        assert_eq!(w.txn().identity, PRODUCER);

        w.sender.begin().unwrap();
        w.txn().add_partition(&tp(0)).unwrap();
        w.prepare_add_partitions(&[(tp(0), Some(e))]);
        again(&mut w);
        w.prepare_add_partitions(&[(tp(0), None)]);
        w.run_until(|w| w.txn().contains(&tp(0)));

        let commit = w.sender.commit().unwrap();
        w.prepare_end(true, e, None);
        again(&mut w);
        w.prepare_end(true, None, None);
        w.finish(&commit).unwrap();
        assert!(w.calls.is_empty(), "each error was seen");
    }
}

/// Java: TransactionManagerTest.testFindCoordinatorAllowedInAbortableErrorState
#[test]
fn the_coordinator_is_looked_for_even_after_an_error() {
    let mut w = initialized(false);
    w.sender.begin().unwrap();
    let sent = w.append(&tp(0));
    assert!(!sent.is_done());
    w.run_until(|w| w.txn().in_flight().is_some());
    w.txn().abortable_error(broken()).unwrap();
    let code = E::NotCoordinator.code();
    w.answer(Answer::Partitions(vec![(tp(0), code)]));
    assert_eq!(w.txn().coordinator(Coordinator::Transaction), None);
    find_coordinator(&mut w);
    assert_eq!(w.txn().state, State::AbortableError);
}

/// Java: TransactionManagerTest.testForegroundInvalidStateTransitionIsRecoverable
#[test]
fn a_call_at_the_wrong_time_does_no_harm() {
    let mut w = World::new(config(true));
    assert!(is_state_error(w.sender.abort()));
    assert!(is_state_error(w.sender.commit()));
    assert!(is_state_error(w.sender.begin()));
    assert_eq!(w.txn().state, State::Uninitialized);
    let mut w = initialize(w);
    w.sender.begin().unwrap();
    assert!(is_state_error(w.sender.begin()));
    assert_eq!(w.txn().state, State::InTransaction);
    add(&mut w, &tp(1));
    let commit = w.sender.commit().unwrap();
    assert!(w.txn().is_ongoing());
    w.prepare_end(true, None, None);
    w.finish(&commit).unwrap();
    assert!(!w.txn().is_ongoing());
}

/// Java: TransactionManagerTest.testBackgroundInvalidStateTransitionIsFatal
#[test]
fn a_mistake_of_the_producer_itself_is_fatal() {
    let mut w = initialized(false);
    w.txn().in_background = true;
    // There is no transaction that could be aborted because of this.
    w.txn().failed(broken());
    assert_eq!(w.txn().state, State::FatalError);
    let group = GroupMetadata::new("fake-group-id");
    assert!(is_state_error(w.sender.begin()));
    assert!(is_state_error(w.sender.abort()));
    assert!(is_state_error(w.sender.commit()));
    assert!(is_state_error(w.txn().add_partition(&tp(0))));
    assert!(is_state_error(w.sender.initialize()));
    assert!(is_state_error(w.txn().send_offsets(
        Offsets::new(),
        group,
        &Default::default()
    )));
}
