//! `ConsumerCoordinatorTest`: committing, and what a group has committed.

use super::*;
use crate::consumer::classic::{Member, Step};

fn auto() -> ConsumerConfig {
    ConsumerConfig {
        enable_auto_commit: Some(true),
        ..config()
    }
}

fn expect_commit(rig: &mut Rig, tp: TopicPartition, offset: i64, error: Option<ResponseError>) {
    let answer = commit_response(&tp, error);
    let check = move |order: &Order| {
        let Order::Commit(commit) = order else {
            unreachable!()
        };
        assert_eq!(commit.group_id.0.as_str(), GROUP);
        assert_eq!(commit.topics[0].name.0.as_str(), tp.0);
        let partition = &commit.topics[0].partitions[0];
        assert_eq!(partition.partition_index, tp.1);
        assert_eq!(partition.committed_offset, offset);
    };
    rig.check("Commit", check, answer);
}

/// A member with a position of 100 in `test1`.
fn member(config: ConsumerConfig, protocol: RebalanceProtocol) -> Rig {
    let mut rig = Rig::subscribed(config, protocol);
    rig.follow(&[t1p()]);
    rig.seek(&t1p(), 100);
    rig
}

/// With partitions that it has chosen itself.
fn alone(config: ConsumerConfig) -> Rig {
    let mut rig = Rig::new(config, RebalanceProtocol::Eager);
    rig.assign(&[t1p()]);
    rig.seek(&t1p(), 100);
    rig
}

/// Java: ConsumerCoordinatorTest.testAutoCommitAsyncWithUserAssignedType
/// Java: ConsumerCoordinatorTest.testAutoCommitManualAssignment
/// Java: ConsumerCoordinatorTest.testAutoCommitManualAssignmentCoordinatorUnknown
/// Java: ConsumerCoordinatorTest.testAutoCommitAfterCoordinatorBackToService
#[test]
fn auto_commit_works_without_a_group_assignment() {
    let mut rig = alone(auto());
    rig.poll().unwrap();
    assert!(rig.sent.is_empty());
    rig.jump(AUTO_COMMIT);
    expect_commit(&mut rig, t1p(), 100, None);
    rig.poll().unwrap();
    assert_eq!(rig.sent, ["FindCoordinator", "Commit"]);
    assert!(rig.core.commits.is_empty());
    assert_eq!(rig.position(&t1p()), Some(100));
}

/// Java: ConsumerCoordinatorTest.testAutoCommitDynamicAssignment, ConsumerCoordinatorTest.testAutoCommitAwaitsInterval
/// Java: ConsumerCoordinatorTest.testAutoCommitDynamicAssignmentRebalance
#[test]
fn auto_commit_happens_once_in_an_interval() {
    for protocol in BOTH {
        let mut rig = member(auto(), protocol);
        rig.jump(AUTO_COMMIT / 2);
        rig.poll().unwrap();
        assert_eq!(rig.in_flight("Commit"), 0);
        rig.jump(AUTO_COMMIT / 2);
        rig.poll().unwrap();
        assert_eq!(rig.in_flight("Commit"), 1);
        rig.jump(AUTO_COMMIT / 2);
        rig.poll().unwrap();
        assert_eq!(rig.in_flight("Commit"), 1);
        rig.respond("Commit", commit_response(&t1p(), None));
        rig.seek(&t1p(), 200);
        rig.poll().unwrap();
        assert_eq!(rig.in_flight("Commit"), 0);
        rig.jump(AUTO_COMMIT / 2);
        expect_commit(&mut rig, t1p(), 200, None);
        rig.poll().unwrap();
        assert!(rig.script.is_empty());
    }
}

/// What the application has got last is not processed yet.
#[test]
fn nothing_is_committed_behind_the_back_of_the_application() {
    let mut rig = member(auto(), RebalanceProtocol::Eager);
    rig.core.polling = false;
    rig.sleep(HEARTBEAT - BACKOFF);
    assert!(!rig.sent.contains(&"Commit"));
    // And when it comes back, it is.
    rig.poll().unwrap();
    assert_eq!(rig.in_flight("Commit"), 1);
}

/// Java: ConsumerCoordinatorTest.testAutoCommitRetryBackoff
#[test]
fn auto_commit_tries_again_soon() {
    let mut rig = member(auto(), RebalanceProtocol::Eager);
    rig.jump(AUTO_COMMIT);
    expect_commit(&mut rig, t1p(), 100, Some(ResponseError::NotCoordinator));
    rig.poll().unwrap();
    assert!(rig.script.is_empty());
    // By then we may be further.
    rig.seek(&t1p(), 200);
    rig.jump(BACKOFF / 2);
    rig.poll().unwrap();
    assert_eq!(rig.in_flight("Commit"), 0);
    rig.jump(BACKOFF / 2);
    expect_commit(&mut rig, t1p(), 200, None);
    rig.poll().unwrap();
    assert!(rig.script.is_empty());
}

/// Java: ConsumerCoordinatorTest.testCommitAsyncWithUserAssignedType, ConsumerCoordinatorTest.testCommitOffsetOnly
/// Java: ConsumerCoordinatorTest.testCommitOffsetMetadataAsync, ConsumerCoordinatorTest.testCommitOffsetAsyncWithDefaultCallback
/// Java: ConsumerCoordinatorTest.testCommitOffsetMetadataSync, ConsumerCoordinatorTest.testCommitAfterLeaveGroup
#[test]
fn commits_without_a_group_assignment_are_from_nobody() {
    let mut rig = Rig::subscribed(config(), RebalanceProtocol::Eager);
    rig.follow(&[t2p()].map(|_| t1p()));
    rig.core.drop_partitions();
    rig.core.leave(LeaveGroup::Default, "unsubscribed");
    rig.core.subscriptions.unsubscribe();
    rig.assign(&[t1p()]);
    let offsets = BTreeMap::from([(
        t1p(),
        OffsetAndMetadata {
            offset: 100,
            leader_epoch: Some(7),
            metadata: "hello".into(),
        },
    )]);
    for wait in [true, false] {
        let check = |order: &Order| {
            let Order::Commit(commit) = order else {
                unreachable!()
            };
            assert_eq!(commit.member_id.as_str(), "");
            assert_eq!(commit.generation_id_or_member_epoch, -1);
            let partition = &commit.topics[0].partitions[0];
            assert_eq!(partition.committed_leader_epoch, 7);
            assert_eq!(
                partition.committed_metadata.as_ref().unwrap().as_str(),
                "hello"
            );
        };
        rig.check("Commit", check, commit_response(&t1p(), None));
        let mut rx = match wait {
            true => rig.commit_sync(offsets.clone()),
            false => rig.commit_async(offsets.clone()),
        };
        rx.try_recv().unwrap().unwrap();
        assert!(rig.core.commits.is_empty());
    }
}

/// Java: ConsumerCoordinatorTest.testCommitOffsetShouldNotSetInstanceIdIfMemberIdIsUnknown
#[test]
fn an_instance_id_is_only_for_members() {
    let with_id = ConsumerConfig {
        group_instance_id: Some("instance".into()),
        ..config()
    };
    let instance = |rig: &mut Rig| {
        let _rx = rig.commit_async(offset(t1p(), 100));
        match rig.waiting.pop().map(|j| j.order) {
            Some(Order::Commit(commit)) => commit.group_instance_id.map(|i| i.to_string()),
            order => panic!("{order:?}"),
        }
    };
    assert_eq!(instance(&mut alone(with_id.clone())), None);
    let mut rig = member(with_id, RebalanceProtocol::Eager);
    assert_eq!(instance(&mut rig).as_deref(), Some("instance"));
}

/// Java: ConsumerCoordinatorTest.testCommitOffsetAsyncFailedWithDefaultCallback
/// Java: ConsumerCoordinatorTest.testCommitOffsetAsyncCoordinatorNotAvailable
/// Java: ConsumerCoordinatorTest.testCommitOffsetAsyncNotCoordinator, ConsumerCoordinatorTest.testCommitOffsetAsyncDisconnected
#[test]
fn a_commit_in_the_background_is_not_tried_again() {
    let answers: [Outcome; 3] = [
        commit_response(&t1p(), Some(ResponseError::CoordinatorNotAvailable)).into(),
        commit_response(&t1p(), Some(ResponseError::NotCoordinator)).into(),
        disconnected().into(),
    ];
    for answer in answers {
        let mut rig = alone(config());
        rig.prepare("Commit", answer);
        let error = rig.commit_async(offset(t1p(), 100)).try_recv().unwrap();
        // So that the application knows that it may do that.
        assert!(error.unwrap_err().is_retriable());
        assert!(!rig.core.is_coordinator_known());
        assert!(rig.core.commits.is_empty());
    }
}

/// Java: ConsumerCoordinatorTest.testCommitOffsetSyncNotCoordinator
/// Java: ConsumerCoordinatorTest.testCommitOffsetSyncCoordinatorNotAvailable
/// Java: ConsumerCoordinatorTest.testCommitOffsetSyncCoordinatorDisconnected
/// Java: ConsumerCoordinatorTest.testRetryCommitUnknownTopicOrPartition
#[test]
fn a_commit_that_somebody_waits_for_is_tried_again() {
    let answers: [Outcome; 5] = [
        commit_response(&t1p(), Some(ResponseError::NotCoordinator)).into(),
        commit_response(&t1p(), Some(ResponseError::CoordinatorNotAvailable)).into(),
        commit_response(&t1p(), Some(ResponseError::CoordinatorLoadInProgress)).into(),
        commit_response(&t1p(), Some(ResponseError::UnknownTopicOrPartition)).into(),
        disconnected().into(),
    ];
    for answer in answers {
        let mut rig = alone(config());
        rig.prepare("Commit", answer);
        expect_commit(&mut rig, t1p(), 100, None);
        rig.commit_for(offset(t1p(), 100), LONG).unwrap().unwrap();
        assert!(rig.script.is_empty());
    }
}

#[test]
fn unexpected_commit_errors_are_final() {
    for group_protocol in [GroupProtocol::Classic, GroupProtocol::Consumer] {
        for error in [
            ResponseError::NetworkException,
            ResponseError::NotLeaderOrFollower,
        ] {
            let mut rig = alone(ConsumerConfig {
                group_protocol,
                enable_auto_commit: Some(false),
                ..ConsumerConfig::group(GROUP)
            });
            rig.prepare("Commit", commit_response(&t1p(), Some(error)));
            let result = rig.commit_for(offset(t1p(), 100), BACKOFF * 2).unwrap();
            let failure = result.unwrap_err();
            assert!(!failure.is_retriable(), "{failure}");
            assert!(failure.to_string().contains(&format!("{error:?}")));
            assert!(rig.core.commits.is_empty());
            assert_eq!(rig.sent, ["FindCoordinator", "Commit"]);
        }
    }
}

/// Java: ConsumerCoordinatorTest.testCommitOffsetSyncWithoutFutureGetsCompleted
/// Java: CommitRequestManagerTest.testOffsetCommitSyncFailedWithRetriableThrowsTimeoutWhenRetryTimeExpires
#[test]
fn whoever_stops_waiting_for_a_commit_stops_it() {
    let mut rig = alone(config());
    let loading = Some(ResponseError::CoordinatorLoadInProgress);
    rig.prepare("Commit", commit_response(&t1p(), loading));
    assert!(rig.commit_for(offset(t1p(), 100), Duration::ZERO).is_none());
    rig.sleep(LONG);
    let commits = rig.sent.iter().filter(|s| **s == "Commit");
    assert_eq!(commits.count(), 1);
    assert!(rig.core.commits.is_empty());
}

/// Java: ConsumerCoordinatorTest.testCommitOffsetMetadataTooLarge
/// Java: ConsumerCoordinatorTest.testCommitOffsetSyncCallbackWithNonRetriableException
/// Java: ConsumerCoordinatorTest.testCommitOffsetRequestSyncWithFencedInstanceIdException
#[test]
fn errors_of_a_commit_that_stay_are_for_the_application() {
    for error in [
        ResponseError::OffsetMetadataTooLarge,
        ResponseError::InvalidCommitOffsetSize,
        ResponseError::UnknownServerError,
        ResponseError::GroupAuthorizationFailed,
        ResponseError::FencedInstanceId,
    ] {
        let mut rig = alone(config());
        rig.prepare("Commit", commit_response(&t1p(), Some(error)));
        let result = rig.commit_for(offset(t1p(), 100), LONG).unwrap();
        assert_eq!(result.unwrap_err().code(), Some(error));
    }
    let mut rig = alone(config());
    let denied = Some(ResponseError::TopicAuthorizationFailed);
    rig.prepare("Commit", commit_response(&t1p(), denied));
    let result = rig.commit_for(offset(t1p(), 100), LONG).unwrap();
    let denied = ConsumerError::TopicAuthorization(vec!["test1".into()]);
    assert!(matches!(result, Err(Error::Consumer(e)) if e == denied));
    // This one does not even get that far.
    let result = rig.commit_for(offset(t1p(), -1), LONG).unwrap();
    assert!(matches!(
        result,
        Err(Error::Consumer(ConsumerError::State(_)))
    ));
}

/// Java: ConsumerCoordinatorTest.testAsyncCommitCallbacksInvokedPriorToSyncCommitCompletion
/// Java: ConsumerCoordinatorTest.testEnsureCompletingAsyncCommitsWhenSyncCommitWithoutOffsets
/// Java: AsyncKafkaConsumerTest.testCommitSyncAwaitsCommitAsyncCompletionWithEmptyOffsets
/// Java: AsyncKafkaConsumerTest.testCommitSyncAwaitsCommitAsyncCompletionWithNonEmptyOffsets
#[test]
fn commits_end_in_their_order() {
    let mut rig = alone(config());
    let mut first = rig.commit_async(offset(t1p(), 0));
    let mut second = rig.commit_sync(offset(t1p(), 1));
    // Waits for all of them.
    let mut nothing = rig.commit_sync(Offsets::new());
    assert!(nothing.try_recv().is_err());
    let offsets: Vec<i64> = rig
        .waiting
        .iter()
        .filter_map(|j| match &j.order {
            Order::Commit(c) => Some(c.topics[0].partitions[0].committed_offset),
            _ => None,
        })
        .collect();
    assert_eq!(offsets, [0, 1]);
    rig.respond("Commit", commit_response(&t1p(), None));
    first.try_recv().unwrap().unwrap();
    assert!(second.try_recv().is_err());
    assert!(nothing.try_recv().is_err());
    rig.respond("Commit", commit_response(&t1p(), None));
    second.try_recv().unwrap().unwrap();
    nothing.try_recv().unwrap().unwrap();
}

/// Java: ConsumerCoordinatorTest.testManyInFlightAsyncCommitsWithCoordinatorDisconnect
/// Java: ConsumerCoordinatorTest.testCoordinatorDisconnectAfterNotCoordinatorError
/// Java: ConsumerCoordinatorTest.testCoordinatorDisconnectAfterCoordinatorNotAvailableError
#[test]
fn all_commits_on_a_broken_connection_fail() {
    let mut rig = alone(config());
    let mut all: Vec<_> = (0..1000)
        .map(|n| rig.commit_async(offset(t1p(), n)))
        .collect();
    assert_eq!(rig.in_flight("Commit"), 1000);
    rig.respond(
        "Commit",
        commit_response(&t1p(), Some(ResponseError::NotCoordinator)),
    );
    assert!(!rig.core.is_coordinator_known());
    for _ in 1..1000 {
        rig.respond("Commit", disconnected());
    }
    for rx in &mut all {
        assert!(rx.try_recv().unwrap().unwrap_err().is_retriable());
    }
    assert!(rig.core.commits.is_empty());
}

/// Java: ConsumerCoordinatorTest.testCommitOffsetIllegalGeneration, ConsumerCoordinatorTest.testCommitOffsetUnknownMemberId
/// Java: ConsumerCoordinatorTest.testCommitOffsetIllegalGenerationShouldResetGenerationId
/// Java: ConsumerCoordinatorTest.testCommitOffsetUnknownMemberShouldResetToNoGeneration
#[test]
fn a_commit_of_somebody_who_is_not_in_the_group() {
    for (error, member_id) in [
        (ResponseError::IllegalGeneration, MEMBER),
        (ResponseError::UnknownMemberId, ""),
    ] {
        let mut rig = member(config(), RebalanceProtocol::Eager);
        expect_commit(&mut rig, t1p(), 100, Some(error));
        let result = rig.commit_for(offset(t1p(), 100), LONG).unwrap();
        let failed = matches!(result, Err(Error::Consumer(ConsumerError::CommitFailed(_))));
        assert!(failed, "{result:?}");
        assert_eq!(rig.generation().id, -1);
        assert_eq!(rig.generation().protocol, None);
        assert_eq!(rig.generation().member, member_id);
        // The next one does not get out at all.
        rig.sent.clear();
        let result = rig.commit_for(offset(t1p(), 100), LONG).unwrap();
        assert!(matches!(
            result,
            Err(Error::Consumer(ConsumerError::CommitFailed(_)))
        ));
        assert!(rig.sent.is_empty());
    }
}

/// Java: ConsumerCoordinatorTest.testCommitOffsetIllegalGenerationWithNewGeneration
/// Java: ConsumerCoordinatorTest.testCommitOffsetIllegalGenerationWithResetGeneration
/// Java: ConsumerCoordinatorTest.testCommitOffsetUnknownMemberWithNewGeneration
/// Java: ConsumerCoordinatorTest.testCommitOffsetUnknownMemberWithResetGeneration
/// Java: ConsumerCoordinatorTest.testCommitOffsetFencedInstanceWithRebalancingGeneration
/// Java: ConsumerCoordinatorTest.testCommitOffsetFencedInstanceWithNewGeneration
#[test]
fn a_commit_of_an_earlier_generation() {
    let newer = Generation {
        id: 2,
        member: "memberId-new".into(),
        protocol: None,
    };
    for error in [
        ResponseError::IllegalGeneration,
        ResponseError::UnknownMemberId,
        ResponseError::FencedInstanceId,
    ] {
        for (generation, state, joining) in [
            (newer.clone(), Member::Preparing, true),
            (Generation::none(), Member::Unjoined, false),
        ] {
            let mut rig = member(config(), RebalanceProtocol::Eager);
            let mut rx = rig.commit_sync(offset(t1p(), 100));
            rig.core.classic.generation = generation.clone();
            rig.core.classic.member = state;
            rig.respond("Commit", commit_response(&t1p(), Some(error)));
            let result = rx.try_recv().unwrap();
            match joining {
                true => assert!(matches!(
                    result,
                    Err(Error::Consumer(ConsumerError::RebalanceInProgress))
                )),
                false => assert!(matches!(
                    result,
                    Err(Error::Consumer(ConsumerError::CommitFailed(_)))
                )),
            }
            assert_eq!(*rig.generation(), generation);
        }
    }
    // It has a new generation, and is not in a rebalance.
    let mut rig = member(config(), RebalanceProtocol::Eager);
    let mut rx = rig.commit_sync(offset(t1p(), 100));
    rig.core.classic.generation = newer.clone();
    rig.respond(
        "Commit",
        commit_response(&t1p(), Some(ResponseError::FencedInstanceId)),
    );
    let result = rx.try_recv().unwrap();
    assert!(matches!(
        result,
        Err(Error::Consumer(ConsumerError::CommitFailed(_)))
    ));
    assert_eq!(*rig.generation(), newer);
}

/// Java: ConsumerCoordinatorTest.testCommitOffsetRebalanceInProgress
#[test]
fn commits_during_a_rebalance() {
    let mut rig = Rig::subscribed(config(), RebalanceProtocol::Eager);
    rig.poll().unwrap();
    let in_progress = |result: Option<Result<()>>| {
        matches!(
            result,
            Some(Err(Error::Consumer(ConsumerError::RebalanceInProgress)))
        )
    };
    assert!(in_progress(rig.commit_for(offset(t1p(), 100), LONG)));
    rig.prepare("Join", follower(1, MEMBER));
    rig.prepare("Sync", sync(&[t1p()]));
    rig.join();
    let before = rig.generation().clone();
    expect_commit(
        &mut rig,
        t1p(),
        100,
        Some(ResponseError::RebalanceInProgress),
    );
    assert!(in_progress(rig.commit_for(offset(t1p(), 100), LONG)));
    // We stay a member and join again.
    assert!(!rig.is_settled());
    assert_eq!(rig.core.classic.stable_generation().unwrap(), before);
}

/// Java: ConsumerCoordinatorTest.testCommitOffsetRequestAsyncWithFencedInstanceIdException
/// Java: ConsumerCoordinatorTest.testCommitOffsetRequestAsyncAlwaysReceiveFencedException
#[test]
fn who_is_fenced_stays_fenced() {
    let mut rig = alone(config());
    let fenced = Some(ResponseError::FencedInstanceId);
    rig.prepare("Commit", commit_response(&t1p(), fenced));
    drop(rig.commit_async(offset(t1p(), 100)));
    for _ in 0..3 {
        assert_eq!(rig.poll().unwrap_err().code(), fenced);
        let result = rig.commit_async(offset(t1p(), 100)).try_recv().unwrap();
        assert_eq!(result.unwrap_err().code(), fenced);
        let result = rig.commit_for(offset(t1p(), 100), LONG).unwrap();
        assert_eq!(result.unwrap_err().code(), fenced);
    }
}

// Commits before a rebalance.

/// The heartbeat has said that the others are joining.
fn rejoining(config: ConsumerConfig) -> Rig {
    let mut rig = member(config, RebalanceProtocol::Eager);
    rig.core
        .classic
        .request_rejoin("group is already rebalancing");
    rig
}

/// Java: ConsumerCoordinatorTest.testJoinPrepareAndCommitCompleted
/// Java: ConsumerCoordinatorTest.testJoinPrepareWithDisableAutoCommit
#[test]
fn auto_commit_happens_before_a_rebalance() {
    let mut rig = rejoining(auto());
    expect_commit(&mut rig, t1p(), 100, None);
    rig.poll().unwrap();
    assert!(rig.script.is_empty());
    assert_eq!(rig.events.last(), Some(&Event::Revoked(vec![t1p()])));
    assert_eq!(rig.in_flight("Join"), 1);

    let mut rig = rejoining(config());
    rig.poll().unwrap();
    assert!(!rig.sent.contains(&"Commit"));
    assert_eq!(rig.in_flight("Join"), 1);
}

/// Java: ConsumerCoordinatorTest.testJoinPrepareAndCommitWithCoordinatorNotAvailable
/// Java: ConsumerCoordinatorTest.testOnJoinPrepareWithOffsetCommitShouldSuccessAfterRetry
#[test]
fn a_rebalance_waits_for_the_commit() {
    for error in [
        ResponseError::CoordinatorNotAvailable,
        ResponseError::UnknownTopicOrPartition,
    ] {
        let mut rig = rejoining(auto());
        rig.prepare("Commit", commit_response(&t1p(), Some(error)));
        rig.poll().unwrap();
        assert!(rig.script.is_empty());
        assert_eq!(rig.told().1, 0);
        assert_eq!(rig.in_flight("Join"), 0);
        // Nothing new comes from there, or it would not be in the commit.
        assert!(!rig.core.subscriptions.is_fetchable(&t1p()));
        expect_commit(&mut rig, t1p(), 100, None);
        rig.jump(BACKOFF * 2);
        rig.poll().unwrap();
        assert_eq!(rig.told().1, 1);
        assert_eq!(rig.in_flight("Join"), 1);
    }
}

/// Java: ConsumerCoordinatorTest.testJoinPrepareAndCommitWithUnknownMemberId
/// Java: ConsumerCoordinatorTest.testOnJoinPrepareWithOffsetCommitShouldKeepJoinAfterNonRetryableException
#[test]
fn a_rebalance_goes_on_when_nothing_can_be_committed() {
    let mut rig = rejoining(auto());
    let unknown = Some(ResponseError::UnknownMemberId);
    rig.prepare("Commit", commit_response(&t1p(), unknown));
    rig.poll().unwrap();
    assert_eq!(rig.in_flight("Join"), 1);
    // We are not in the group any more.
    assert_eq!(rig.told(), (1, 0, 1));
}

/// Java: ConsumerCoordinatorTest.testOnJoinPrepareWithOffsetCommitShouldKeepJoinAfterRebalanceTimeout
#[test]
fn a_rebalance_does_not_wait_for_a_commit_for_ever() {
    let mut rig = rejoining(auto());
    rig.poll().unwrap();
    assert_eq!(rig.in_flight("Commit"), 1);
    assert!(matches!(rig.core.classic.step, Step::Committing { .. }));
    rig.jump(REBALANCE);
    rig.poll().unwrap();
    assert_eq!(rig.in_flight("Join"), 1);
}

// What the group has committed.

/// Java: ConsumerCoordinatorTest.testFetchCommittedOffsets
#[test]
fn the_application_asks_what_is_committed() {
    let mut rig = alone(config());
    let expected = OffsetAndMetadata {
        offset: 500,
        leader_epoch: Some(15),
        metadata: "blahblah".into(),
    };
    rig.prepare(
        "FetchOffsets",
        offsets_response(&t1p(), None, expected.clone()),
    );
    let found = rig.committed(&[t1p()], LONG).unwrap().unwrap();
    assert_eq!(found[&t1p()], Some(expected));
    // Nothing is something else than no answer.
    rig.prepare("FetchOffsets", offsets_response(&t1p(), None, (-1).into()));
    let found = rig.committed(&[t1p()], LONG).unwrap().unwrap();
    assert_eq!(found[&t1p()], None);
}

/// Java: ConsumerCoordinatorTest.testTopicAuthorizationFailedInOffsetFetch
#[test]
fn the_application_may_not_ask_for_all_topics() {
    let mut rig = alone(config());
    let denied = Some(ResponseError::TopicAuthorizationFailed);
    rig.prepare(
        "FetchOffsets",
        offsets_response(&t1p(), denied, (-1).into()),
    );
    let result = rig.committed(&[t1p()], LONG).unwrap();
    let denied = ConsumerError::TopicAuthorization(vec!["test1".into()]);
    assert!(matches!(result, Err(Error::Consumer(e)) if e == denied));
}

/// Java: ConsumerCoordinatorTest.testRefreshOffset, ConsumerCoordinatorTest.testRefreshOffsetWithValidation
#[test]
fn a_position_comes_from_the_group() {
    let mut rig = Rig::new(config(), RebalanceProtocol::Eager);
    rig.assign(&[t1p()]);
    let committed = OffsetAndMetadata {
        leader_epoch: Some(4),
        ..100.into()
    };
    rig.prepare("FetchOffsets", offsets_response(&t1p(), None, committed));
    rig.poll().unwrap();
    assert!(rig.core.subscriptions.initializing().is_empty());
    assert!(rig.core.subscriptions.has_all_positions());
    // With the epoch, the fetcher can tell if that offset is still the same record.
    let position = Position {
        offset: 100,
        epoch: Some(4),
    };
    assert_eq!(
        rig.core.subscriptions.position(&t1p()).unwrap(),
        Some(position)
    );
}

/// Java: ConsumerCoordinatorTest.testRefreshOffsetRetriableErrorCoordinatorLookup
/// Java: ConsumerCoordinatorTest.testRefreshOffsetWithPendingTransactions
#[test]
fn positions_are_asked_for_again() {
    let answers: [(Outcome, bool); 7] = [
        (offsets_error(ResponseError::RequestTimedOut).into(), false),
        (offsets_error(ResponseError::NotCoordinator).into(), true),
        (
            offsets_error(ResponseError::CoordinatorNotAvailable).into(),
            true,
        ),
        (disconnected().into(), true),
        (
            offsets_error(ResponseError::CoordinatorLoadInProgress).into(),
            false,
        ),
        (offsets_error(ResponseError::NetworkException).into(), false),
        (
            offsets_response(
                &t1p(),
                Some(ResponseError::UnstableOffsetCommit),
                (-1).into(),
            )
            .into(),
            false,
        ),
    ];
    for (answer, lookup) in answers {
        let mut rig = Rig::new(config(), RebalanceProtocol::Eager);
        rig.assign(&[t1p()]);
        rig.prepare("FetchOffsets", answer);
        rig.poll().unwrap();
        assert_eq!(rig.position(&t1p()), None);
        rig.prepare("FetchOffsets", offsets_response(&t1p(), None, 100.into()));
        rig.sleep(BACKOFF * 2);
        assert_eq!(rig.position(&t1p()), Some(100));
        let lookups = rig.sent.iter().filter(|s| **s == "FindCoordinator").count();
        assert_eq!(lookups, 1 + lookup as usize);
    }
}

/// Java: ConsumerCoordinatorTest.testRefreshOffsetsGroupNotAuthorized
/// Java: ConsumerCoordinatorTest.testRefreshOffsetUnknownTopicOrPartition
#[test]
fn some_errors_leave_us_without_a_position() {
    let mut rig = Rig::new(config(), RebalanceProtocol::Eager);
    rig.assign(&[t1p()]);
    let denied = ResponseError::GroupAuthorizationFailed;
    rig.prepare("FetchOffsets", offsets_error(denied));
    assert_eq!(rig.poll().unwrap_err().code(), Some(denied));
    let missing = Some(ResponseError::UnknownTopicOrPartition);
    rig.prepare(
        "FetchOffsets",
        offsets_response(&t1p(), missing, 100.into()),
    );
    assert!(!rig.poll().unwrap_err().is_retriable());
}

/// Java: ConsumerCoordinatorTest.testRefreshOffsetWithNoFetchableOffsets
#[test]
fn without_a_committed_offset_the_policy_counts() {
    let mut rig = Rig::new(config(), RebalanceProtocol::Eager);
    rig.assign(&[t1p()]);
    rig.prepare("FetchOffsets", offsets_response(&t1p(), None, (-1).into()));
    rig.poll().unwrap();
    assert_eq!(rig.position(&t1p()), None);
    assert_eq!(rig.in_flight("ListOffsets"), 1);
    let begin = Position {
        offset: 7,
        epoch: None,
    };
    rig.respond("ListOffsets", BTreeMap::from([(t1p(), begin)]));
    assert_eq!(rig.position(&t1p()), Some(7));

    let config = ConsumerConfig {
        auto_offset_reset: OffsetReset::None,
        ..config()
    };
    let mut rig = Rig::new(config, RebalanceProtocol::Eager);
    rig.assign(&[t1p()]);
    for _ in 0..2 {
        rig.prepare("FetchOffsets", offsets_response(&t1p(), None, (-1).into()));
        let error = rig.poll().unwrap_err();
        assert!(matches!(error, Error::Consumer(ConsumerError::NoOffset(p)) if p == [t1p()]));
    }
}

/// Somebody else has had the partition since then, and may have gone on.
#[test]
fn an_offset_from_before_a_rebalance_does_not_count() {
    let mut rig = Rig::subscribed(config(), RebalanceProtocol::Eager);
    rig.follow(&[t1p()]);
    rig.poll().unwrap();
    assert_eq!(rig.in_flight("FetchOffsets"), 1);
    rig.core.classic.request_rejoin("by hand");
    rig.prepare("Join", follower(2, MEMBER));
    rig.prepare("Sync", sync(&[t1p()]));
    rig.join();
    rig.respond("FetchOffsets", offsets_response(&t1p(), None, 100.into()));
    assert_eq!(rig.position(&t1p()), None);
    // It asks again.
    rig.prepare("FetchOffsets", offsets_response(&t1p(), None, 200.into()));
    rig.poll().unwrap();
    assert_eq!(rig.position(&t1p()), Some(200));
}

// Closing.

/// Closes, and says how long it took.
fn close(rig: &mut Rig, timeout: Duration) -> Duration {
    let start = rig.now;
    rig.core.close(LeaveGroup::Default, start + timeout, start);
    rig.serve();
    while !rig.core.is_closed(rig.now) {
        rig.now = rig.core.wake_at(rig.now).expect("it ends some time");
        rig.core.advance(rig.now);
        rig.serve();
    }
    rig.now - start
}

/// Java: ConsumerCoordinatorTest.testCloseDynamicAssignment, ConsumerCoordinatorTest.testCloseManualAssignment
#[test]
fn closing_commits_and_leaves() {
    let second = Duration::from_secs(1);
    let mut rig = member(auto(), RebalanceProtocol::Eager);
    expect_commit(&mut rig, t1p(), 100, None);
    rig.prepare("Leave", LeaveGroupResponse::default());
    assert_eq!(close(&mut rig, second), Duration::ZERO);
    assert!(rig.script.is_empty());

    let mut rig = alone(auto());
    expect_commit(&mut rig, t1p(), 100, None);
    assert_eq!(close(&mut rig, second), Duration::ZERO);
    assert!(!rig.sent.contains(&"Leave"));
}

/// Java: ConsumerCoordinatorTest.testCloseCoordinatorNotKnownManualAssignment
/// Java: ConsumerCoordinatorTest.testCloseCoordinatorNotKnownNoCommits
/// Java: ConsumerCoordinatorTest.testCloseCoordinatorNotKnownWithCommits
/// Java: ConsumerCoordinatorTest.testCloseCoordinatorUnavailableNoCommits
/// Java: ConsumerCoordinatorTest.testCloseTimeoutCoordinatorUnavailableForCommit
/// Java: ConsumerCoordinatorTest.testCloseMaxWaitCoordinatorUnavailableForCommit
/// Java: ConsumerCoordinatorTest.testCloseNoResponseForCommit, ConsumerCoordinatorTest.testCloseNoResponseForLeaveGroup
/// Java: ConsumerCoordinatorTest.testCloseNoWait
#[test]
fn how_long_closing_takes() {
    let second = Duration::from_secs(1);
    let away = || {
        Err(Error::broker(
            "FindCoordinator",
            ResponseError::CoordinatorNotAvailable,
        ))
    };
    for (config, in_group, known, timeout, expected) in [
        // Nobody to commit to, so it waits as long as it may.
        (auto(), false, false, second, second),
        (auto(), true, false, second, second),
        // Nothing to commit, and nobody to say goodbye to.
        (config(), true, false, second, Duration::ZERO),
        // No answer to the commit, or to the goodbye.
        (auto(), true, true, second, second),
        (config(), true, true, second, second),
        (auto(), true, true, Duration::ZERO, Duration::ZERO),
    ] {
        let mut rig = match in_group {
            true => member(config, RebalanceProtocol::Eager),
            false => alone(config),
        };
        if !known {
            rig.lookups = std::iter::repeat_with(away).take(1000).collect();
            rig.core.forget_coordinator();
        }
        assert_eq!(close(&mut rig, timeout), expected);
        // Even then it says goodbye if it can.
        assert_eq!(rig.sent.contains(&"Leave"), in_group && known);
    }
}
