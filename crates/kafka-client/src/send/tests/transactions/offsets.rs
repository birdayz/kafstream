//! The offsets of a group as part of a transaction.

use super::*;

fn member() -> GroupMetadata {
    GroupMetadata {
        generation_id: 5,
        member_id: "member".into(),
        group_instance_id: Some("instance".into()),
        ..GroupMetadata::new(GROUP)
    }
}

/// A transaction with the offsets of these partitions. The coordinator of the transaction knows of them already.
fn with_offsets(partitions: &[TopicPartition]) -> (World, Promise) {
    let mut w = initialized(false);
    w.sender.begin().unwrap();
    let result = w
        .txn()
        .send_offsets(offsets(partitions), member(), &Default::default())
        .unwrap();
    w.prepare_add_offsets(None);
    w.run_until(|w| w.calls.is_empty());
    assert!(
        result.get().is_none(),
        "it is only done after the second request"
    );
    assert!(w.txn().coordinator(Coordinator::Group).is_none());
    (w, result)
}

/// Java: TransactionManagerTest.testUnsupportedForMessageFormatInTxnOffsetCommit,
/// Java: TransactionManagerTest.testFencedInstanceIdInTxnOffsetCommitByGroupMetadata,
/// Java: TransactionManagerTest.testUnknownMemberIdInTxnOffsetCommitByGroupMetadata,
/// Java: TransactionManagerTest.testIllegalGenerationInTxnOffsetCommitByGroupMetadata,
/// Java: TransactionManagerTest.testGroupMetadataMismatchErrorInTxnOffsetCommit,
/// Java: TransactionManagerTest.testGroupAuthorizationFailureInTxnOffsetCommit,
/// Java: TransactionManagerTest.testTransactionalIdAuthorizationFailureInTxnOffsetCommit,
/// Java: TransactionManagerTest.testTransactionAbortableExceptionInTxnOffsetCommit,
/// Java: TransactionManagerTest.testHandlingOfProducerFencedErrorOnTxnOffsetCommit,
/// Java: TransactionManagerTest.testHandlingOfTransactionalIdAuthorizationFailedErrorOnTxnOffsetCommit,
/// Java: TransactionManagerTest.testHandlingOfInvalidProducerEpochErrorOnTxnOffsetCommit,
/// Java: TransactionManagerTest.testHandlingOfUnsupportedForMessageFormatErrorOnTxnOffsetCommit
#[test]
fn an_error_of_an_offset_is_abortable_or_fatal() {
    for (e, is_fatal) in [
        (E::UnsupportedForMessageFormat, true),
        (E::TransactionalIdAuthorizationFailed, true),
        (E::ProducerFenced, true),
        (E::InvalidProducerEpoch, true),
        (E::UnknownServerError, true),
        (E::FencedInstanceId, false),
        (E::UnknownMemberId, false),
        (E::IllegalGeneration, false),
        (E::GroupIdNotFound, false),
        (E::StaleMemberEpoch, false),
        (E::GroupAuthorizationFailed, false),
        (E::TransactionAbortable, false),
    ] {
        for others in [vec![], vec![(tp(0), None)]] {
            let mut codes = others;
            codes.push((tp(1), Some(e)));
            let partitions: Vec<_> = codes.iter().map(|(p, _)| p.clone()).collect();
            let (mut w, result) = with_offsets(&partitions);
            w.prepare_coordinator(Coordinator::Group, None);
            w.prepare_commit_offsets(&codes);
            w.run_until(|w| w.txn().has_error());
            let expected = Request::CommitOffsets {
                by: PRODUCER,
                group: member(),
                offsets: offsets(&partitions),
                ids: Default::default(),
                v2: false,
            };
            assert_eq!(w.asked.last(), Some(&expected));
            let e = match e {
                E::InvalidProducerEpoch => E::ProducerFenced,
                e => e,
            };
            let last = w.txn().last_error.clone().unwrap();
            let failed = result.take().unwrap().unwrap_err();
            assert_eq!((last.code(), failed.code()), (Some(e), Some(e)));
            assert!(e != E::GroupAuthorizationFailed || failed.to_string().contains(GROUP));
            assert!(!w.txn().has_offsets_to_commit());
            match is_fatal {
                true => assert_fatal(&mut w, e),
                false => drop(assert_abortable(&mut w, e)),
            }
        }
    }
}

/// Java: TransactionManagerTest.testHandlingOfUnknownTopicPartitionErrorOnTxnOffsetCommit,
/// Java: TransactionManagerTest.testHandlingOfCoordinatorLoadingErrorOnTxnOffsetCommit,
/// Java: TransactionManagerTest.testHandlingOfNetworkExceptionOnTxnOffsetCommit,
/// Java: TransactionManagerTest.testSendOffsetsWithGroupMetadata
#[test]
fn an_offset_with_a_passing_error_is_committed_later() {
    for e in [
        E::UnknownTopicOrPartition,
        E::CoordinatorLoadInProgress,
        E::NetworkException,
    ] {
        let (mut w, result) = with_offsets(&[tp(0), tp(1)]);
        w.prepare_coordinator(Coordinator::Group, None);
        w.prepare_commit_offsets(&[(tp(0), None), (tp(1), Some(e))]);
        w.run_until(|w| w.txn().coordinator(Coordinator::Group).is_some());
        assert!(w.txn().has_offsets_to_commit());
        w.run_until(|w| w.calls.is_empty());
        assert!(w.txn().has_offsets_to_commit());
        assert!(result.get().is_none());
        assert!(w.txn().coordinator(Coordinator::Group).is_some());
        w.prepare_commit_offsets(&[(tp(0), None), (tp(1), None)]);
        w.finish(&result).unwrap();
        assert!(!w.txn().has_offsets_to_commit());
        // The group is checked by its generation and its member.
        let commits = w.asked.iter().filter_map(|r| match r {
            Request::CommitOffsets { group, .. } => Some(group.clone()),
            _ => None,
        });
        assert_eq!(commits.collect::<Vec<_>>(), [member(), member()]);
    }
}

/// The coordinator of a group can move as well.
#[test]
fn another_group_coordinator_is_looked_for() {
    for e in [
        E::NotCoordinator,
        E::CoordinatorNotAvailable,
        E::RequestTimedOut,
    ] {
        let (mut w, result) = with_offsets(&[tp(0), tp(1)]);
        w.prepare_coordinator(Coordinator::Group, None);
        w.prepare_commit_offsets(&[(tp(0), Some(e)), (tp(1), Some(e))]);
        w.run_until(|w| w.calls.is_empty());
        assert!(w.txn().coordinator(Coordinator::Group).is_none());
        w.prepare_coordinator(Coordinator::Group, None);
        w.prepare_commit_offsets(&[(tp(0), None), (tp(1), None)]);
        w.finish(&result).unwrap();
        assert!(w.calls.is_empty());
    }
}

/// Java: TransactionManagerTest.testGroupAuthorizationFailureInFindCoordinator,
/// Java: TransactionManagerTest.testTransactionAbortableExceptionInFindCoordinator
#[test]
fn without_a_group_coordinator_the_transaction_has_to_be_aborted() {
    for e in [E::GroupAuthorizationFailed, E::TransactionAbortable] {
        let (mut w, result) = with_offsets(&[foo(0)]);
        w.prepare_coordinator(Coordinator::Group, e);
        w.run_until(|w| w.txn().has_error());
        assert_eq!(w.txn().last_error.as_ref().unwrap().code(), Some(e));
        let failed = w.finish(&result).unwrap_err();
        assert_eq!(failed.code(), Some(e));
        assert!(e != E::GroupAuthorizationFailed || failed.to_string().contains(GROUP));
        assert_abortable(&mut w, e);
    }
}

/// Java: TransactionManagerTest.testTransactionalIdAuthorizationFailureInAddOffsetsToTxn,
/// Java: TransactionManagerTest.testInvalidTxnStateFailureInAddOffsetsToTxn,
/// Java: TransactionManagerTest.testTransactionAbortableExceptionInAddOffsetsToTxn
#[test]
fn an_error_of_a_group_is_abortable_or_fatal() {
    for (e, is_fatal) in [
        (E::TransactionalIdAuthorizationFailed, true),
        (E::InvalidTxnState, true),
        (E::InvalidProducerIdMapping, true),
        (E::UnknownServerError, true),
        (E::TransactionAbortable, false),
        (E::GroupAuthorizationFailed, false),
    ] {
        let mut w = initialized(false);
        w.sender.begin().unwrap();
        let result = send_offsets(&mut w, &[foo(0)]);
        w.prepare_add_offsets(e);
        w.run_until(|w| w.txn().has_error());
        assert_eq!(w.txn().last_error.as_ref().unwrap().code(), Some(e));
        let failed = result.take().unwrap().unwrap_err();
        assert_eq!(failed.code(), Some(e));
        assert!(e != E::GroupAuthorizationFailed || failed.to_string().contains(GROUP));
        match is_fatal {
            true => assert_fatal(&mut w, e),
            false => drop(assert_abortable(&mut w, e)),
        }
    }
}

/// Java: TransactionManagerTest.testProducerFencedInAddOffSetsToTxn,
/// Java: TransactionManagerTest.testInvalidProducerEpochConvertToProducerFencedInAddOffSetsToTxn
#[test]
fn an_old_epoch_means_that_there_is_another_producer() {
    for e in [E::ProducerFenced, E::InvalidProducerEpoch] {
        let mut w = initialized(false);
        w.sender.begin().unwrap();
        let result = send_offsets(&mut w, &[]);
        let mut sent = w.append(&tp(0));
        w.prepare_add_offsets(e);
        w.run_until(|_| sent.is_done());
        assert!(w.txn().has_error());
        assert_eq!(error(&mut sent).code(), Some(E::ProducerFenced));
        let failed = result.take().unwrap().unwrap_err();
        assert_eq!(failed.code(), Some(E::ProducerFenced));
        assert_fenced(&mut w);
    }
}

#[test]
fn abort_stops_offset_retries() {
    let mut w = initialized(true);
    w.sender.begin().unwrap();
    let result = send_offsets(&mut w, &[tp(0)]);
    w.prepare_coordinator(Coordinator::Group, None);
    w.prepare_commit_offsets(&[(tp(0), Some(E::UnknownTopicId))]);
    w.run_until(|w| w.calls.is_empty());
    assert!(result.get().is_none());
    let abort = w.sender.abort().unwrap();
    w.prepare_end(false, None, Some(NEXT_EPOCH));
    w.finish(&abort).unwrap();
    assert!(matches!(result.take(), Some(Err(Error::Aborted))));
    w.sender.begin().unwrap();
    assert!(!w.txn().has_offsets_to_commit());
}

/// Otherwise they would be committed although their records were aborted.
#[test]
fn offsets_of_an_aborted_transaction_do_not_get_into_the_next_one() {
    for v2 in [false, true] {
        let mut w = initialized(v2);
        w.sender.begin().unwrap();
        let result = send_offsets(&mut w, &[tp(0)]);
        if !v2 {
            w.prepare_add_offsets(None);
        }
        w.prepare_coordinator(Coordinator::Group, None);
        w.prepare_commit_offsets(&[(tp(0), Some(E::CoordinatorLoadInProgress))]);
        w.run_until(|w| w.calls.is_empty());
        w.txn().abortable_error(broken()).unwrap();
        assert!(w.finish(&result).is_err());
        let abort = w.sender.abort().unwrap();
        w.prepare_end(false, None, v2.then_some(NEXT_EPOCH));
        w.finish(&abort).unwrap();

        w.sender.begin().unwrap();
        let result = send_offsets(&mut w, &[tp(1)]);
        if !v2 {
            w.prepare_add_offsets(None);
        }
        w.prepare_commit_offsets(&[(tp(1), None)]);
        w.finish(&result).unwrap();
        let Some(Request::CommitOffsets { offsets: sent, .. }) = w.asked.last() else {
            panic!("the last request has the offsets");
        };
        assert_eq!(*sent, offsets(&[tp(1)]));
    }
}
