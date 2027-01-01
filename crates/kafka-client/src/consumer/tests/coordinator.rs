//! `ConsumerCoordinatorTest` and `AbstractCoordinatorTest`: joining a group and staying in it.

use kafka_protocol::messages::DescribeGroupsResponse;
use kafka_protocol::messages::describe_groups_response::{DescribedGroup, DescribedGroupMember};

use super::*;
use crate::consumer::classic::{Join, Member, Step};

fn revoked(
    protocol: RebalanceProtocol,
    owned: &[TopicPartition],
    now: &[TopicPartition],
) -> Vec<TopicPartition> {
    let mut all = owned.to_vec();
    if protocol == RebalanceProtocol::Cooperative {
        all.retain(|tp| !now.contains(tp));
    }
    all
}

fn added(
    protocol: RebalanceProtocol,
    owned: &[TopicPartition],
    now: &[TopicPartition],
) -> Vec<TopicPartition> {
    let mut all = now.to_vec();
    if protocol == RebalanceProtocol::Cooperative {
        all.retain(|tp| !owned.contains(tp));
    }
    all
}

/// Java: ConsumerCoordinatorTest.testSelectRebalanceProtocol
#[test]
fn the_highest_protocol_that_all_assignors_have() {
    use RebalanceProtocol::{Cooperative, Eager};
    let build = |a: &[RebalanceProtocol], b: &[RebalanceProtocol]| {
        let (a, mut b) = (Mock::new(a), Mock::new(b));
        b.name = "another";
        let assignors: Vec<Box<dyn PartitionAssignor>> = vec![Box::new(a), Box::new(b)];
        Core::new(config(), TIMES, assignors, 1, Instant::now()).map(|c| c.classic.protocol)
    };
    assert!(build(&[Eager], &[Cooperative]).is_err());
    let both = [Eager, Cooperative];
    assert_eq!(build(&both, &both).unwrap(), Some(Cooperative));
}

/// Java: ConsumerCoordinatorTest.testPerformAssignmentShouldUpdateGroupSubscriptionAfterAssignmentIfNeeded
#[test]
fn the_leader_gets_metadata_of_what_it_assigns() {
    for protocol in BOTH {
        let mut rig = Rig::subscribed(config(), protocol);
        rig.mock.prepare(&[(MEMBER, vec![t1p()])]);
        rig.prepare("Join", leader(1, MEMBER, &[(MEMBER, &["test1"])]));
        rig.poll().unwrap();
        assert_eq!(rig.core.interest(), Some(names(&["test1"])));
        // Nobody has asked for the second one, but the assignor gives it away.
        let mut rig = Rig::subscribed(config(), protocol);
        rig.mock.prepare(&[(MEMBER, vec![t1p(), t2p()])]);
        rig.prepare("Join", leader(1, MEMBER, &[(MEMBER, &["test1"])]));
        rig.poll().unwrap();
        assert_eq!(rig.core.interest(), Some(names(&["test1", "test2"])));
        assert_eq!(rig.sent.iter().filter(|s| **s == "Refresh").count(), 1);
        assert_eq!(rig.in_flight("Sync"), 1);
    }
}

#[test]
fn the_leader_refreshes_a_stale_group_topic_before_assigning() {
    for recovered in [false, true] {
        let mut rig = Rig::new(config(), RebalanceProtocol::Cooperative);
        let mut stale = topics(&[("test1", 1)]);
        stale.0.insert(
            "test2".into(),
            failed_topic(ResponseError::LeaderNotAvailable),
        );
        rig.metadata = VecDeque::from([stale]);
        if recovered {
            rig.metadata
                .push_back(topics(&[("test1", 1), ("test2", 1)]));
        }
        rig.subscribe(&["test1", "test2"]);
        let members: &[(&str, &[&str])] = &[(MEMBER, &["test1", "test2"])];
        rig.prepare("Join", leader(1, MEMBER, members));
        rig.poll().unwrap();
        assert_eq!(rig.sent, ["FindCoordinator", "Join", "Refresh", "Sync"]);
        assert_eq!(rig.core.topics.0["test2"].error.is_none(), recovered);
    }
}

fn two_members_and_one_owns_all(name: &'static str) -> Rig {
    let mut rig = Rig::with(config(), {
        let mut mock = Mock::new(&[RebalanceProtocol::Cooperative]);
        mock.name = name;
        mock
    });
    rig.subscribe(&["test1"]);
    rig.mock
        .prepare(&[(MEMBER, vec![t1p()]), ("consumer2", vec![t2p()])]);
    let subscription = |owned: Vec<TopicPartition>| Subscription {
        topics: vec!["test1".into()],
        owned,
        ..Subscription::default()
    };
    let members = vec![
        (MEMBER, subscription(vec![t1p(), t2p()])),
        ("consumer2", subscription(vec![])),
    ];
    let response = leader_of(1, MEMBER, members).with_protocol_name(Some(str_bytes(name)));
    rig.prepare("Join", response);
    rig
}

/// Java: ConsumerCoordinatorTest.testPerformAssignmentShouldValidateCooperativeAssignment
/// Java: ConsumerCoordinatorTest.testPerformAssignmentShouldSkipValidateCooperativeAssignmentForBuiltInCooperativeStickyAssignor
#[test]
fn a_cooperative_assignor_must_not_move_what_is_still_owned() {
    let mut rig = two_members_and_one_owns_all("consumer-mock-assignor");
    let error = rig.poll().unwrap_err();
    assert!(error.to_string().contains("still have"), "{error}");
    let mut rig = two_members_and_one_owns_all("cooperative-sticky");
    rig.poll().unwrap();
    assert_eq!(rig.in_flight("Sync"), 1);
}

/// Java: ConsumerCoordinatorTest.testOnLeaderElectedShouldSkipAssignment
#[test]
fn a_static_leader_that_comes_back_does_not_assign() {
    let mut rig = Rig::subscribed(config(), RebalanceProtocol::Eager);
    let response = leader(1, MEMBER, &[(MEMBER, &["test1"])]).with_skip_assignment(true);
    rig.prepare("Join", response);
    rig.check_sync(|sync| assert!(sync.assignments.is_empty()), sync(&[t1p()]));
    rig.join();
    assert!(rig.core.classic.is_leader);
    assert_eq!(rig.mock.state.lock().2, 0);
}

fn echoed_claim(generation: i32, claimant: &str, old: i32) -> JoinGroupResponse {
    let subscription = Subscription {
        topics: vec!["test1".into()],
        owned: vec![t1p()],
        generation: Some(old),
        ..Subscription::default()
    };
    leader_of(generation, MEMBER, vec![(claimant, subscription)])
}

#[test]
fn a_leader_refreshes_its_own_stale_claim_once() {
    let mut rig = Rig::subscribed(config(), RebalanceProtocol::Cooperative);
    rig.prepare("Join", follower(4, MEMBER));
    rig.prepare("Sync", sync(&[t1p()]));
    rig.join();
    rig.core.classic.request_rejoin("another member joined");
    rig.prepare("Join", follower(5, MEMBER));
    rig.prepare("Sync", sync(&[]));
    rig.mock.prepare(&[(MEMBER, vec![])]);
    rig.check_join(
        |request| {
            let ours = Subscription::decode(request.protocols[0].metadata.clone()).unwrap();
            assert_eq!(ours.generation, Some(5));
            assert!(ours.owned.is_empty());
        },
        echoed_claim(6, MEMBER, 4),
    );
    rig.poll().unwrap();
    assert_eq!(rig.in_flight("Sync"), 1);
    assert_eq!(rig.in_flight("Join"), 0);
    rig.respond("Sync", sync(&[]));
    rig.poll().unwrap();
    assert_eq!(rig.in_flight("Join"), 1);
    assert!(rig.core.subscriptions.assigned().is_empty());
    rig.prepare("Sync", sync(&[]));
    rig.respond("Join", echoed_claim(7, MEMBER, 4));
    rig.join();
    assert_eq!(rig.in_flight("Join"), 0);
}

#[test]
fn only_an_old_claim_of_the_assigning_cooperative_leader_needs_a_refresh() {
    for (protocol, response) in [
        (RebalanceProtocol::Cooperative, echoed_claim(6, MEMBER, 5)),
        (RebalanceProtocol::Cooperative, echoed_claim(6, "other", 4)),
        (
            RebalanceProtocol::Cooperative,
            echoed_claim(6, MEMBER, 4).with_skip_assignment(true),
        ),
        (RebalanceProtocol::Eager, echoed_claim(6, MEMBER, 4)),
    ] {
        let mut rig = Rig::subscribed(config(), protocol);
        rig.prepare("Join", follower(5, MEMBER));
        rig.prepare("Sync", sync(&[]));
        rig.join();
        rig.core.classic.request_rejoin("a new round");
        rig.prepare("Join", response);
        rig.prepare("Sync", sync(&[]));
        rig.poll().unwrap();
        assert!(rig.is_settled());
        assert_eq!(rig.in_flight("Join"), 0);
    }
}

/// Java: ConsumerCoordinatorTest.testNormalHeartbeat
#[test]
fn heartbeats_go_on_while_the_application_is_busy() {
    let mut rig = Rig::subscribed(config(), RebalanceProtocol::Eager);
    rig.follow(&[t1p()]);
    for _ in 0..3 {
        rig.prepare("Heartbeat", HeartbeatResponse::default());
    }
    rig.sleep(HEARTBEAT * 3);
    assert!(rig.script.is_empty());
    assert_eq!(rig.core.classic.member, Member::Stable);
}

/// Java: ConsumerCoordinatorTest.testGroupDescribeUnauthorized
/// Java: AbstractCoordinatorTest.testAuthenticationErrorInEnsureCoordinatorReady
/// Java: ConsumerCoordinatorTest.testAuthenticationFailureInEnsureActiveGroup
#[test]
fn an_error_of_the_lookup_that_stays_is_for_the_application() {
    let denied = Error::broker("FindCoordinator", ResponseError::GroupAuthorizationFailed);
    for error in [denied, Error::Login("who are you".into())] {
        let mut rig = Rig::subscribed(config(), RebalanceProtocol::Eager);
        rig.lookups.push_back(Err(error.clone()));
        let seen = rig.poll().unwrap_err();
        assert_eq!(seen.to_string(), error.to_string());
        // Later it works, and we join.
        rig.follow(&[t1p()]);
    }
}

/// Java: ConsumerCoordinatorTest.testGroupReadUnauthorized, ConsumerCoordinatorTest.testJoinGroupInvalidGroupId
/// Java: ConsumerCoordinatorTest.testInvalidSessionTimeout, AbstractCoordinatorTest.testGroupMaxSizeExceptionIsFatal
/// Java: AbstractCoordinatorTest.testJoinGroupRequestWithFencedInstanceIdException
#[test]
fn errors_of_a_join_that_stay_are_for_the_application() {
    for error in [
        ResponseError::GroupAuthorizationFailed,
        ResponseError::InvalidGroupId,
        ResponseError::InvalidSessionTimeout,
        ResponseError::GroupMaxSizeReached,
        ResponseError::FencedInstanceId,
        ResponseError::InconsistentGroupProtocol,
    ] {
        let mut rig = Rig::subscribed(config(), RebalanceProtocol::Eager);
        rig.prepare("Join", join_error(error));
        let seen = rig.poll().unwrap_err();
        assert_eq!(seen.code(), Some(error));
        assert!(!seen.is_retriable(), "{seen}");
        // It does not try on its own.
        assert_eq!(rig.in_flight("Join"), 0);
    }
}

/// Java: ConsumerCoordinatorTest.testCoordinatorNotAvailableWithUserAssignedType
/// Java: ConsumerCoordinatorTest.testNoCoordinatorDiscoveryIfPositionsKnown
/// Java: ConsumerCoordinatorTest.testNoCoordinatorDiscoveryIfPartitionAwaitingReset
#[test]
fn nobody_looks_for_a_coordinator_that_is_not_needed() {
    let mut rig = Rig::new(config(), RebalanceProtocol::Eager);
    rig.assign(&[t1p()]);
    rig.seek(&t1p(), 500);
    rig.poll().unwrap();
    assert!(rig.sent.is_empty(), "{:?}", rig.sent);
    assert_eq!(rig.position(&t1p()), Some(500));

    let subscriptions = &mut rig.core.subscriptions;
    subscriptions
        .request_reset(&t1p(), OffsetReset::Earliest)
        .unwrap();
    rig.poll().unwrap();
    assert_eq!(rig.sent, ["ListOffsets"]);
    assert!(rig.core.subscriptions.initializing().is_empty());
    assert!(!rig.core.subscriptions.has_all_positions());
}

/// Java: ConsumerCoordinatorTest.testCoordinatorNotAvailable, ConsumerCoordinatorTest.testNotCoordinator
/// Java: ConsumerCoordinatorTest.testCoordinatorDisconnect
#[test]
fn after_these_answers_to_a_heartbeat_the_coordinator_is_looked_up_again() {
    let answers: [Outcome; 3] = [
        heartbeat_error(ResponseError::CoordinatorNotAvailable).into(),
        heartbeat_error(ResponseError::NotCoordinator).into(),
        disconnected().into(),
    ];
    for answer in answers {
        let mut rig = Rig::subscribed(config(), RebalanceProtocol::Eager);
        rig.follow(&[t1p()]);
        rig.sent.clear();
        rig.prepare("Heartbeat", answer);
        rig.prepare("Heartbeat", HeartbeatResponse::default());
        rig.sleep(HEARTBEAT);
        assert_eq!(rig.sent, ["Heartbeat", "FindCoordinator"]);
        // The next one does not wait for the whole interval.
        rig.sleep(BACKOFF * 2);
        assert_eq!(rig.sent, ["Heartbeat", "FindCoordinator", "Heartbeat"]);
        assert_eq!(rig.core.classic.member, Member::Stable);
    }
}

/// Java: ConsumerCoordinatorTest.testIllegalGeneration, ConsumerCoordinatorTest.testUnknownMemberId
#[test]
fn who_is_not_in_the_group_any_more_has_lost_everything() {
    for (error, member) in [
        (ResponseError::IllegalGeneration, MEMBER),
        (ResponseError::UnknownMemberId, ""),
    ] {
        for protocol in BOTH {
            let mut rig = Rig::subscribed(config(), protocol);
            rig.follow(&[t1p()]);
            rig.prepare("Heartbeat", heartbeat_error(error));
            rig.sleep(HEARTBEAT);
            assert!(!rig.is_settled());
            assert_eq!(rig.generation().id, -1);
            assert_eq!(rig.generation().member, member);
            // Until it asks again, the application does not know.
            assert_eq!(rig.assigned(), set([t1p()]));
            rig.check_join(
                move |join| assert_eq!(join.member_id.as_str(), member),
                follower(2, MEMBER),
            );
            rig.prepare("Sync", sync(&[t1p()]));
            rig.join();
            assert_eq!(
                rig.events,
                [
                    Event::Assigned(vec![t1p()]),
                    Event::Lost(vec![t1p()]),
                    Event::Assigned(vec![t1p()])
                ]
            );
        }
    }
}

/// Java: ConsumerCoordinatorTest.testUnsubscribeWithInvalidGeneration
/// Java: KafkaConsumerTest.testUnsubscribeShouldTriggerPartitionsLostWithNoGeneration
#[test]
fn what_was_lost_before_is_not_revoked_at_the_end() {
    let mut rig = Rig::subscribed(config(), RebalanceProtocol::Eager);
    rig.follow(&[t1p()]);
    rig.prepare("Heartbeat", heartbeat_error(ResponseError::UnknownMemberId));
    rig.sleep(HEARTBEAT);
    assert_eq!(rig.core.drop_partitions(), Some(Event::Lost(vec![t1p()])));
}

#[test]
fn a_member_revokes_everything_at_the_end() {
    let mut rig = Rig::subscribed(config(), RebalanceProtocol::Eager);
    rig.follow(&[t1p()]);
    let event = rig.core.drop_partitions();
    assert_eq!(event, Some(Event::Revoked(vec![t1p()])));
    assert_eq!(rig.core.drop_partitions(), None);
}

/// Java: ConsumerCoordinatorTest.testNormalJoinGroupLeader
#[test]
fn a_leader_joins() {
    for protocol in BOTH {
        let mut rig = Rig::subscribed(config(), protocol);
        rig.mock.prepare(&[(MEMBER, vec![t1p()])]);
        rig.prepare("Join", leader(1, MEMBER, &[(MEMBER, &["test1"])]));
        rig.check_sync(
            |sync| {
                assert_eq!(sync.member_id.as_str(), MEMBER);
                assert_eq!(sync.generation_id, 1);
                assert_eq!(sync.assignments[0].member_id.as_str(), MEMBER);
            },
            sync(&[t1p()]),
        );
        rig.join();
        assert_eq!(rig.assigned(), set([t1p()]));
        assert_eq!(rig.core.interest(), Some(names(&["test1"])));
        assert_eq!(rig.events, [Event::Assigned(vec![t1p()])]);
    }
}

/// Java: ConsumerCoordinatorTest.testNormalJoinGroupFollower
#[test]
fn a_follower_joins() {
    for protocol in BOTH {
        let mut rig = Rig::subscribed(config(), protocol);
        rig.check_join(
            |join| {
                assert_eq!(join.group_id.0.as_str(), GROUP);
                assert_eq!(join.protocol_type.as_str(), "consumer");
                assert_eq!(join.session_timeout_ms, SESSION.as_millis() as i32);
                assert_eq!(join.rebalance_timeout_ms, REBALANCE.as_millis() as i32);
                assert_eq!(join.protocols[0].name.as_str(), "consumer-mock-assignor");
                let subscription = Subscription::decode(join.protocols[0].metadata.clone());
                assert_eq!(subscription.unwrap().topics, ["test1"]);
            },
            follower(1, MEMBER),
        );
        rig.check_sync(
            |sync| {
                assert_eq!(sync.member_id.as_str(), MEMBER);
                assert_eq!(sync.generation_id, 1);
                assert!(sync.assignments.is_empty());
            },
            sync(&[t1p()]),
        );
        rig.join();
        assert_eq!(rig.assigned(), set([t1p()]));
        assert_eq!(rig.events, [Event::Assigned(vec![t1p()])]);
    }
}

/// Java: ConsumerCoordinatorTest.testOutdatedCoordinatorAssignment
#[test]
fn an_assignment_for_an_older_subscription_is_not_taken() {
    for protocol in BOTH {
        let mut rig = Rig::new(config(), protocol);
        rig.subscribe(&["test2"]);
        rig.prepare("Join", follower(1, MEMBER));
        rig.poll().unwrap();
        assert_eq!(rig.in_flight("Sync"), 1);
        rig.core.subscriptions.subscribe(names(&["test1"])).unwrap();
        rig.prepare("Join", follower(2, MEMBER));
        rig.prepare("Sync", sync(&[t1p()]));
        let first = rig.waiting.remove(0);
        let answer = Answer::Sync(sync(&[t2p()]));
        rig.core.answer(first.id, rig.now, Ok(answer));
        rig.join();
        assert_eq!(rig.assigned(), set([t1p()]));
        let eager = protocol == RebalanceProtocol::Eager;
        assert_eq!(rig.told(), (1, eager as usize, 0));
    }
}

/// Java: ConsumerCoordinatorTest.testMetadataTopicsDuringSubscriptionChange
#[test]
fn both_subscriptions_count_until_we_have_joined_again() {
    for protocol in BOTH {
        let mut rig = Rig::subscribed(config(), protocol);
        rig.mock.prepare(&[(MEMBER, vec![t1p()])]);
        rig.prepare("Join", leader(1, MEMBER, &[(MEMBER, &["test1"])]));
        rig.prepare("Sync", sync(&[t1p()]));
        rig.join();
        rig.core.subscriptions.subscribe(names(&["test2"])).unwrap();
        assert_eq!(rig.core.interest(), Some(names(&["test1", "test2"])));
        rig.prepare("Join", follower(2, MEMBER));
        rig.prepare("Sync", sync(&[t2p()]));
        rig.join();
        assert_eq!(rig.assigned(), set([t2p()]));
        assert_eq!(rig.core.interest(), Some(names(&["test2"])));
    }
}

/// Java: ConsumerCoordinatorTest.testPatternJoinGroupLeader
#[test]
fn a_leader_with_a_pattern_joins_with_the_topics_of_now() {
    for protocol in BOTH {
        let mut rig = Rig::new(config(), protocol);
        rig.subscribe_pattern("test.*");
        rig.core.on_topics(topics(&[("test1", 1)]));
        rig.mock.prepare(&[(MEMBER, vec![t1p(), t2p()])]);
        rig.prepare("Join", leader(1, MEMBER, &[(MEMBER, &["test1", "test2"])]));
        rig.prepare("Sync", sync(&[t1p(), t2p()]));
        rig.join();
        assert_eq!(rig.assigned(), set([t1p(), t2p()]));
        let subscription = rig.core.subscriptions.subscription();
        assert_eq!(subscription, names(&["test1", "test2"]));
        assert_eq!(rig.events, [Event::Assigned(vec![t1p(), t2p()])]);
    }
}

/// Java: ConsumerCoordinatorTest.testPatternJoinGroupFollower
/// Java: ConsumerCoordinatorTest.testForceMetadataRefreshForPatternSubscriptionDuringRebalance
/// Java: ConsumerCoordinatorTest.testForceMetadataDeleteForPatternSubscriptionDuringRebalance
#[test]
fn a_pattern_gets_new_metadata_before_each_join() {
    for protocol in BOTH {
        for (before, after) in [
            (vec!["test1"], vec!["test1", "test2"]),
            (vec!["test1", "test2"], vec!["test1"]),
        ] {
            let cluster =
                |names: &[&str]| topics(&names.iter().map(|n| (*n, 1)).collect::<Vec<_>>());
            let mut rig = Rig::new(config(), protocol);
            rig.subscribe_pattern("test.*");
            rig.core.on_topics(cluster(&before));
            assert_eq!(rig.core.subscriptions.subscription(), names(&before));
            rig.metadata = VecDeque::from([cluster(&after)]);
            let expected: Vec<String> = after.iter().map(ToString::to_string).collect();
            rig.check_join(
                move |join| {
                    let subscription = Subscription::decode(join.protocols[0].metadata.clone());
                    assert_eq!(subscription.unwrap().topics, expected);
                },
                follower(1, MEMBER),
            );
            rig.prepare("Sync", sync(&[t1p()]));
            rig.join();
            assert_eq!(rig.core.subscriptions.subscription(), names(&after));
            // The same again is no reason to join.
            rig.core.on_topics(cluster(&after));
            assert!(rig.is_settled());
        }
    }
}

/// The leader knows a topic that matches the pattern before we do.
#[test]
fn a_pattern_takes_what_the_leader_knows() {
    let mut rig = Rig::new(config(), RebalanceProtocol::Eager);
    rig.metadata = VecDeque::from([topics(&[("test1", 1)])]);
    rig.subscribe_pattern("test.*");
    rig.follow(&[t1p(), t2p()]);
    let subscription = rig.core.subscriptions.subscription();
    assert_eq!(subscription, names(&["test1", "test2"]));
    assert_eq!(rig.assigned(), set([t1p(), t2p()]));
}

/// Java: ConsumerCoordinatorTest.testMetadataRefreshDuringRebalance
#[test]
fn topics_that_come_and_go_during_a_rebalance() {
    for protocol in BOTH {
        let one = topics(&[("test1", 1)]);
        let two = topics(&[("test1", 1), ("test2", 1)]);
        let mut rig = Rig::new(config(), protocol);
        rig.subscribe_pattern(".*");
        rig.metadata = VecDeque::from([one.clone()]);
        rig.mock.prepare(&[(MEMBER, vec![t1p()])]);
        rig.prepare("Join", leader(1, MEMBER, &[(MEMBER, &["test1"])]));
        rig.poll().unwrap();
        assert_eq!(rig.in_flight("Sync"), 1);
        // The second topic appears while the group is about to be ready.
        rig.update_metadata(two);
        rig.respond("Sync", sync(&[t1p()]));
        rig.mock.prepare(&[(MEMBER, vec![t1p(), t2p()])]);
        rig.check_join(
            |join| {
                let subscription = Subscription::decode(join.protocols[0].metadata.clone());
                assert_eq!(subscription.unwrap().topics, ["test1", "test2"]);
                let reason = join.reason.as_ref().unwrap();
                assert_eq!(reason.as_str(), "cached metadata has changed");
            },
            leader(2, MEMBER, &[(MEMBER, &["test1", "test2"])]),
        );
        rig.prepare("Sync", sync(&[t1p(), t2p()]));
        rig.join();
        assert_eq!(rig.assigned(), set([t1p(), t2p()]));
        // And it goes away.
        rig.update_metadata(one);
        rig.mock.prepare(&[(MEMBER, vec![t1p()])]);
        rig.prepare("Join", leader(3, MEMBER, &[(MEMBER, &["test1"])]));
        rig.prepare("Sync", sync(&[t1p()]));
        rig.join();
        assert_eq!(rig.assigned(), set([t1p()]));
        assert_eq!(rig.told().2, 0);
        let revoked: Vec<_> = rig
            .events
            .iter()
            .filter(|e| matches!(e, Event::Revoked(_)))
            .collect();
        let all = Event::Revoked(vec![t1p(), t2p()]);
        match protocol {
            RebalanceProtocol::Eager => assert_eq!(revoked, [&Event::Revoked(vec![t1p()]), &all]),
            RebalanceProtocol::Cooperative => assert_eq!(revoked, [&Event::Revoked(vec![t2p()])]),
        }
    }
}

/// Java: ConsumerCoordinatorTest.testLeaveGroupOnClose, ConsumerCoordinatorTest.testMaybeLeaveGroup
/// Java: AbstractCoordinatorTest.testLeaveGroupSentWithGroupInstanceIdUnSet
/// Java: AbstractCoordinatorTest.testLeaveGroupSentWithGroupInstanceIdUnSetAndDifferentGroupMembershipOperation
/// Java: AbstractCoordinatorTest.testHandleNormalLeaveGroupResponseAndTruncatedLeaveReason
#[test]
fn who_says_goodbye() {
    for (instance, how, says) in [
        (None, LeaveGroup::Default, true),
        (None, LeaveGroup::Always, true),
        (None, LeaveGroup::Never, false),
        (Some("static"), LeaveGroup::Default, false),
        (Some("static"), LeaveGroup::Always, true),
        (Some("static"), LeaveGroup::Never, false),
    ] {
        let config = ConsumerConfig {
            group_instance_id: instance.map(Into::into),
            ..config()
        };
        let mut rig = Rig::subscribed(config, RebalanceProtocol::Eager);
        rig.follow(&[t1p()]);
        rig.core.leave(how, &"because ".repeat(40));
        rig.serve();
        assert_eq!(rig.in_flight("Leave"), says as usize);
        if let Some(Order::Leave(leave)) = rig.waiting.first().map(|j| &j.order) {
            assert_eq!(leave.group_id.0.as_str(), GROUP);
            assert_eq!(leave.members.len(), 1);
            assert_eq!(leave.members[0].member_id.as_str(), MEMBER);
            let reason = leave.members[0].reason.as_ref().unwrap();
            assert_eq!(reason.as_str(), &"because ".repeat(40)[..255]);
        }
        assert_eq!(*rig.generation(), Generation::none());
        assert!(!rig.is_settled());
    }
}

/// Java: ConsumerCoordinatorTest.testPendingMemberShouldLeaveGroup
#[test]
fn a_member_that_only_has_an_id_leaves_as_well() {
    let mut rig = Rig::subscribed(config(), RebalanceProtocol::Eager);
    rig.prepare("Join", join_error(ResponseError::MemberIdRequired));
    rig.poll().unwrap();
    // It has joined again with the ID, but there is no answer yet.
    assert_eq!(rig.in_flight("Join"), 1);
    rig.core.leave(LeaveGroup::Default, "pending member leaves");
    rig.serve();
    let leave = rig.waiting.iter().find_map(|j| match &j.order {
        Order::Leave(leave) => Some(leave.members[0].member_id.to_string()),
        _ => None,
    });
    assert_eq!(leave.as_deref(), Some(MEMBER));
}

/// Java: ConsumerCoordinatorTest.testUnexpectedErrorOnSyncGroup
/// Java: AbstractCoordinatorTest.testSyncGroupRequestWithFencedInstanceIdException
#[test]
fn errors_of_a_sync_that_stay_are_for_the_application() {
    for error in [
        ResponseError::UnknownServerError,
        ResponseError::FencedInstanceId,
        ResponseError::GroupAuthorizationFailed,
    ] {
        let mut rig = Rig::subscribed(config(), RebalanceProtocol::Eager);
        rig.prepare("Join", follower(1, MEMBER));
        rig.prepare("Sync", sync_error(error));
        assert_eq!(rig.poll().unwrap_err().code(), Some(error));
    }
}

/// Java: ConsumerCoordinatorTest.testUnknownMemberIdOnSyncGroup
/// Java: ConsumerCoordinatorTest.testRebalanceInProgressOnSyncGroup, ConsumerCoordinatorTest.testIllegalGenerationOnSyncGroup
#[test]
fn after_these_answers_to_a_sync_we_join_again_at_once() {
    for (error, member) in [
        (ResponseError::UnknownMemberId, ""),
        (ResponseError::RebalanceInProgress, MEMBER),
        (ResponseError::IllegalGeneration, MEMBER),
    ] {
        let mut rig = Rig::subscribed(config(), RebalanceProtocol::Eager);
        rig.prepare("Join", follower(1, MEMBER));
        rig.prepare("Sync", sync_error(error));
        rig.check_join(
            move |join| assert_eq!(join.member_id.as_str(), member),
            follower(2, MEMBER),
        );
        rig.prepare("Sync", sync(&[t1p()]));
        rig.poll().unwrap();
        assert!(rig.is_settled());
        assert_eq!(rig.assigned(), set([t1p()]));
    }
}

/// Java: ConsumerCoordinatorTest.testMetadataChangeTriggersRebalance
#[test]
fn the_leader_starts_a_rebalance_when_a_topic_grows() {
    for protocol in BOTH {
        let mut rig = Rig::subscribed(config(), protocol);
        rig.mock.prepare(&[(MEMBER, vec![t1p()])]);
        rig.prepare("Join", leader(1, MEMBER, &[(MEMBER, &["test1"])]));
        rig.prepare("Sync", sync(&[t1p()]));
        rig.join();
        // Not our topic.
        rig.update_metadata(topics(&[("test1", 1), ("test2", 7)]));
        assert!(rig.is_settled());
        rig.update_metadata(topics(&[("test1", 2)]));
        assert!(!rig.is_settled());
    }
}

#[test]
fn a_follower_leaves_that_to_the_leader() {
    let mut rig = Rig::subscribed(config(), RebalanceProtocol::Eager);
    rig.follow(&[t1p()]);
    rig.update_metadata(topics(&[("test1", 2)]));
    assert!(rig.is_settled());
}

/// Java: ConsumerCoordinatorTest.testStaticLeaderRejoinsGroupAndCanTriggersRebalance
/// Java: ConsumerCoordinatorTest.testStaticLeaderRejoinsGroupAndCanDetectMetadataChangesForOtherMembers
#[test]
fn a_static_leader_that_comes_back_sees_all_topics_of_the_group() {
    let mut rig = Rig::subscribed(config(), RebalanceProtocol::Eager);
    let members: &[(&str, &[&str])] = &[(MEMBER, &["test1"]), ("consumer2", &["test2"])];
    rig.prepare(
        "Join",
        leader(1, MEMBER, members).with_skip_assignment(true),
    );
    rig.prepare("Sync", sync(&[t1p()]));
    rig.join();
    assert_eq!(rig.core.interest(), Some(names(&["test1", "test2"])));
    rig.update_metadata(topics(&[("test1", 1), ("test2", 2)]));
    assert!(!rig.is_settled());
}

/// Java: ConsumerCoordinatorTest.testUpdateMetadataDuringRebalance
#[test]
fn metadata_that_changes_during_a_rebalance_starts_another() {
    for protocol in BOTH {
        let mut rig = Rig::new(config(), protocol);
        rig.metadata = VecDeque::from([topics(&[("test1", 1)])]);
        rig.subscribe(&["test1", "test2"]);
        let members: &[(&str, &[&str])] = &[(MEMBER, &["test1", "test2"])];
        rig.mock.prepare(&[(MEMBER, vec![t1p()])]);
        rig.prepare("Join", leader(1, MEMBER, members));
        rig.poll().unwrap();
        rig.update_metadata(topics(&[("test1", 1), ("test2", 1)]));
        rig.respond("Sync", sync(&[t1p()]));
        rig.prepare("Join", leader(2, MEMBER, members));
        rig.prepare("Sync", sync(&[t1p(), t2p()]));
        rig.join();
        assert_eq!(rig.assigned(), set([t1p(), t2p()]));
        assert_eq!(rig.generation().id, 2);
    }
}

/// Java: ConsumerCoordinatorTest.testSubscriptionChangeWithAuthorizationFailure
#[test]
fn topics_that_we_may_not_read_are_an_error_until_we_do_without_them() {
    let mut rig = Rig::new(config(), RebalanceProtocol::Eager);
    let mut cluster = topics(&[("test1", 1)]);
    let denied = failed_topic(ResponseError::TopicAuthorizationFailed);
    cluster.0.insert("test2".into(), denied);
    rig.metadata = VecDeque::from([cluster]);
    rig.subscribe(&["test1", "test2"]);
    let error = rig.poll().unwrap_err();
    let denied = ConsumerError::TopicAuthorization(vec!["test2".into()]);
    assert!(matches!(error, Error::Consumer(e) if e == denied));
    rig.prepare("Join", join_error(ResponseError::GroupAuthorizationFailed));
    assert!(rig.poll().is_err());
    rig.metadata = VecDeque::from([topics(&[("test1", 1)])]);
    rig.subscribe(&["test1"]);
    rig.mock.prepare(&[(MEMBER, vec![t1p()])]);
    rig.prepare("Join", leader(1, MEMBER, &[(MEMBER, &["test1"])]));
    rig.prepare("Sync", sync(&[t1p()]));
    rig.join();
    assert_eq!(rig.core.interest(), Some(names(&["test1"])));
}

/// Java: ConsumerCoordinatorTest.testRebalanceAfterTopicUnavailableWithSubscribe
/// Java: ConsumerCoordinatorTest.testRebalanceAfterTopicUnavailableWithPatternSubscribe
/// Java: ConsumerCoordinatorTest.testRebalanceAfterNotMatchingTopicUnavailableWithPatternSubscribe
#[test]
fn a_topic_that_appears_later_starts_a_rebalance() {
    for (pattern, other) in [(false, false), (true, false), (true, true)] {
        let mut rig = Rig::new(config(), RebalanceProtocol::Eager);
        let missing = failed_topic(ResponseError::UnknownTopicOrPartition);
        let mut cluster = Topics::default();
        if !pattern {
            cluster.0.insert("test1".into(), missing.clone());
        }
        rig.metadata = VecDeque::from([cluster]);
        match pattern {
            true => rig.subscribe_pattern("test.*"),
            false => rig.subscribe(&["test1"]),
        }
        rig.mock.prepare(&[(MEMBER, vec![])]);
        let subscribed: &[&str] = if pattern { &[] } else { &["test1"] };
        rig.prepare("Join", leader(1, MEMBER, &[(MEMBER, subscribed)]));
        rig.prepare("Sync", sync(&[]));
        rig.join();
        assert_eq!(rig.events, [Event::Assigned(vec![])]);
        let mut cluster = topics(&[("test1", 1)]);
        if other {
            cluster.0.insert("notmatching".into(), missing);
        }
        rig.update_metadata(cluster);
        rig.mock.prepare(&[(MEMBER, vec![t1p()])]);
        rig.prepare("Join", leader(2, MEMBER, &[(MEMBER, &["test1"])]));
        rig.prepare("Sync", sync(&[t1p()]));
        rig.join();
        assert_eq!(rig.assigned(), set([t1p()]));
    }
}

/// Java: ConsumerCoordinatorTest.testExcludeInternalTopicsConfigOption
/// Java: ConsumerCoordinatorTest.testIncludeInternalTopicsConfigOption
#[test]
fn patterns_and_internal_topics() {
    for exclude in [true, false] {
        let config = ConsumerConfig {
            exclude_internal_topics: exclude,
            ..config()
        };
        let mut rig = Rig::new(config, RebalanceProtocol::Eager);
        rig.subscribe_pattern(".*");
        let mut cluster = topics(&[("__consumer_offsets", 1)]);
        cluster.0.get_mut("__consumer_offsets").unwrap().internal = true;
        rig.core.on_topics(cluster);
        let found = rig.core.subscriptions.subscription();
        assert_eq!(found.is_empty(), exclude);
    }
}

/// Java: ConsumerCoordinatorTest.testRejoinGroup
#[test]
fn another_topic_is_a_reason_to_join_again() {
    for protocol in BOTH {
        let mut rig = Rig::subscribed(config(), protocol);
        rig.follow(&[t1p()]);
        rig.subscribe(&["test1", "other"]);
        rig.check_join(
            |join| {
                let reason = join.reason.as_ref().unwrap();
                assert_eq!(reason.as_str(), "subscription has changed");
            },
            follower(2, MEMBER),
        );
        rig.prepare("Sync", sync(&[t1p()]));
        rig.join();
        let again = Event::Assigned(added(protocol, &[t1p()], &[t1p()]));
        assert_eq!(rig.events.last(), Some(&again));
        assert_eq!(
            rig.told(),
            (2, (protocol == RebalanceProtocol::Eager) as usize, 0)
        );
    }
}

/// Java: ConsumerCoordinatorTest.testDisconnectInJoin, AbstractCoordinatorTest.testRetainMemberIdAfterJoinGroupDisconnect
/// Java: AbstractCoordinatorTest.testRetainMemberIdAfterSyncGroupDisconnect
/// Java: KafkaConsumerTest.testShouldAttemptToRejoinGroupAfterSyncGroupFailed
#[test]
fn a_member_keeps_its_id_when_the_connection_breaks() {
    for in_join in [true, false] {
        let mut rig = Rig::subscribed(config(), RebalanceProtocol::Eager);
        rig.follow(&[t1p()]);
        rig.core.classic.request_rejoin("by hand");
        let same = |join: &JoinGroupRequest| assert_eq!(join.member_id.as_str(), MEMBER);
        if in_join {
            rig.check_join(same, disconnected());
        } else {
            rig.check_join(same, follower(10, MEMBER));
            rig.prepare("Sync", disconnected());
        }
        rig.check_join(same, follower(11, MEMBER));
        rig.prepare("Sync", sync(&[t1p()]));
        rig.sent.clear();
        rig.join();
        assert_eq!(rig.generation().id, 11);
        assert!(rig.sent.contains(&"FindCoordinator"));
    }
}

/// Java: ConsumerCoordinatorTest.testGetGroupMetadata, ConsumerCoordinatorTest.shouldUpdateConsumerGroupMetadataBeforeCallbacks
#[test]
fn the_application_sees_the_new_generation_with_the_event() {
    let mut rig = Rig::subscribed(config(), RebalanceProtocol::Cooperative);
    assert_eq!(rig.core.classic.known_generation, Generation::none());
    rig.follow(&[t1p()]);
    assert_eq!(rig.core.classic.known_generation.id, 1);
    assert_eq!(rig.core.classic.known_generation.member, MEMBER);
    rig.core.classic.request_rejoin("by hand");
    rig.prepare("Join", follower(2, MEMBER));
    rig.prepare("Sync", sync(&[]));
    rig.core.begin_poll(rig.now).unwrap();
    rig.serve();
    let event = rig.core.take_event().unwrap().unwrap();
    assert_eq!(event, Event::Revoked(vec![t1p()]));
    assert_eq!(rig.core.classic.known_generation.id, 2);
    // The partition is still ours, until the application comes back.
    assert_eq!(rig.assigned(), set([t1p()]));
}

/// Java: ConsumerCoordinatorTest.testPrepareJoinAndRejoinAfterFailedRebalance
#[test]
fn an_answer_after_we_have_left_is_not_for_us() {
    for protocol in BOTH {
        let mut rig = Rig::subscribed(config(), protocol);
        rig.follow(&[t1p()]);
        rig.core.classic.request_rejoin("by hand");
        rig.prepare("Join", follower(42, "consumer-42"));
        rig.poll().unwrap();
        assert_eq!(rig.in_flight("Sync"), 1);
        assert_eq!(rig.generation().id, 42);
        rig.core.leave(LeaveGroup::Default, "clear generation data");
        assert_eq!(*rig.generation(), Generation::none());
        rig.respond("Sync", sync(&[t1p()]));
        rig.prepare("Join", follower(43, "consumer-43"));
        rig.prepare("Sync", sync(&[t1p()]));
        rig.join();
        assert_eq!(rig.generation().id, 43);
        let lost = (protocol == RebalanceProtocol::Cooperative) as usize;
        assert_eq!(rig.told().2, lost);
    }
}

/// Java: ConsumerCoordinatorTest.shouldLoseAllOwnedPartitionsBeforeRejoiningAfterDroppingOutOfTheGroup
/// Java: ConsumerCoordinatorTest.shouldLoseAllOwnedPartitionsBeforeRejoiningAfterResettingGenerationId
#[test]
fn who_drops_out_during_a_rebalance_has_lost_everything() {
    for protocol in BOTH {
        for (error, member) in [
            (ResponseError::UnknownMemberId, ""),
            (ResponseError::IllegalGeneration, "consumer-42"),
        ] {
            let mut rig = Rig::subscribed(config(), protocol);
            rig.follow(&[t1p()]);
            rig.core.classic.request_rejoin("by hand");
            rig.prepare("Join", follower(42, "consumer-42"));
            rig.prepare("Sync", sync_error(error));
            rig.poll().unwrap();
            assert_eq!(rig.generation().id, -1);
            assert_eq!(rig.generation().member, member);
            assert_eq!(rig.generation().protocol, None);
            let lost = (protocol == RebalanceProtocol::Cooperative) as usize;
            assert_eq!(rig.told().2, lost);
            assert!(rig.assigned().is_empty());
        }
    }
}

/// Java: ConsumerCoordinatorTest.testSubscriptionRackId
#[test]
fn the_leader_hears_the_racks() {
    let config = ConsumerConfig {
        client_rack: Some("rack-a".into()),
        ..config()
    };
    let mut rig = Rig::subscribed(config, RebalanceProtocol::Eager);
    rig.mock.prepare(&[(MEMBER, vec![t1p()])]);
    let subscription = Subscription {
        topics: vec!["test1".into()],
        rack: Some("rack-a".into()),
        ..Subscription::default()
    };
    rig.check_join(
        |join| {
            let subscription = Subscription::decode(join.protocols[0].metadata.clone());
            assert_eq!(subscription.unwrap().rack.as_deref(), Some("rack-a"));
        },
        leader_of(1, MEMBER, vec![(MEMBER, subscription)]),
    );
    rig.prepare("Sync", sync(&[t1p()]));
    rig.join();
    assert_eq!(rig.mock.state.lock().1, set([Some("rack-a".to_string())]));
}

fn with_racks(partitions: &[&[&str]]) -> Topics {
    let racks = partitions
        .iter()
        .map(|p| p.iter().map(ToString::to_string).collect());
    let topic = Topic {
        partitions: racks.collect(),
        ..Topic::default()
    };
    Topics(BTreeMap::from([("test1".to_string(), topic)]))
}

fn rebalance_after(before: Topics, after: Topics, rack: Option<&str>, expected: bool) {
    for protocol in BOTH {
        let config = ConsumerConfig {
            client_rack: rack.map(Into::into),
            ..config()
        };
        let mut rig = Rig::new(config, protocol);
        rig.metadata = VecDeque::from([before.clone()]);
        rig.subscribe(&["test1", "test2"]);
        let all: Vec<TopicPartition> = before
            .0
            .iter()
            .flat_map(|(t, topic)| (0..topic.partitions.len()).map(|p| tp(t, p as i32)))
            .collect();
        let members: &[(&str, &[&str])] = &[(MEMBER, &["test1", "test2"])];
        rig.mock.prepare(&[(MEMBER, all.clone())]);
        rig.prepare("Join", leader(1, MEMBER, members));
        rig.prepare("Sync", sync(&all));
        rig.join();
        rig.update_metadata(after.clone());
        rig.sent.clear();
        rig.poll().unwrap();
        assert_eq!(rig.in_flight("Join"), expected as usize);
        if !expected {
            continue;
        }
        rig.update_metadata(before.clone());
        rig.respond("Join", join_error(ResponseError::NotCoordinator));
        assert!(!rig.is_settled());
        rig.check_join(
            |join| assert_eq!(join.member_id.as_str(), MEMBER),
            leader(2, MEMBER, members),
        );
        rig.prepare("Sync", sync(&all));
        rig.join();
        let given_up = revoked(protocol, &all, &all);
        assert_eq!(rig.told(), (2, !given_up.is_empty() as usize, 0));
        let again = Event::Assigned(added(protocol, &all, &all));
        assert_eq!(rig.events.last(), Some(&again));
    }
}

/// Java: ConsumerCoordinatorTest.testRebalanceWithMetadataChange
#[test]
fn a_rebalance_after_a_topic_is_gone() {
    let both = topics(&[("test1", 1), ("test2", 1)]);
    rebalance_after(both, topics(&[("test1", 1)]), None, true);
}

/// Java: ConsumerCoordinatorTest.testRackAwareConsumerRebalanceWithDifferentRacks
/// Java: ConsumerCoordinatorTest.testNonRackAwareConsumerRebalanceWithDifferentRacks
/// Java: ConsumerCoordinatorTest.testRackAwareConsumerRebalanceWithAdditionalRacks
/// Java: ConsumerCoordinatorTest.testRackAwareConsumerRebalanceWithLessRacks
/// Java: ConsumerCoordinatorTest.testRackAwareConsumerRebalanceWithNewPartitions
/// Java: ConsumerCoordinatorTest.testRackAwareConsumerRebalanceWithNoMetadataChange
/// Java: ConsumerCoordinatorTest.testRackAwareConsumerRebalanceWithNoRackChange
/// Java: ConsumerCoordinatorTest.testRackAwareConsumerRebalanceWithNewReplicasOnSameRacks
#[test]
fn other_racks_matter_only_if_we_have_one() {
    let before: &[&[&str]] = &[&["a", "b"], &["b", "c"], &["c", "a"]];
    let rack = Some("a");
    let changed: &[&[&str]] = &[&["a", "c"], &["b", "c"], &["c", "a"]];
    rebalance_after(with_racks(before), with_racks(changed), rack, true);
    rebalance_after(with_racks(before), with_racks(changed), None, false);
    let more: &[&[&str]] = &[&["a", "b", "c"], &["b", "c"], &["c", "a"]];
    rebalance_after(with_racks(before), with_racks(more), rack, true);
    let fewer: &[&[&str]] = &[&["a"], &["b", "c"], &["c", "a"]];
    rebalance_after(with_racks(before), with_racks(fewer), rack, true);
    let partitions: &[&[&str]] = &[&["a", "b"], &["b", "c"], &["c", "a"], &["a", "b"]];
    rebalance_after(with_racks(before), with_racks(partitions), rack, true);
    rebalance_after(with_racks(before), with_racks(before), rack, false);
    // In another order, and with two replicas in one rack.
    let same: &[&[&str]] = &[&["b", "a"], &["c", "b", "c"], &["a", "c"]];
    rebalance_after(with_racks(before), with_racks(same), rack, false);
}

/// Java: ConsumerCoordinatorTest.testUpdateLastHeartbeatPollWhenCoordinatorUnknown
#[test]
fn the_application_counts_as_there_without_a_coordinator() {
    let mut rig = Rig::subscribed(config(), RebalanceProtocol::Eager);
    rig.follow(&[t1p()]);
    rig.prepare("Heartbeat", heartbeat_error(ResponseError::NotCoordinator));
    let away = Error::broker("FindCoordinator", ResponseError::CoordinatorNotAvailable);
    rig.lookups.push_back(Err(away));
    rig.sleep(HEARTBEAT);
    assert!(!rig.core.is_coordinator_known());
    rig.poll().unwrap();
    assert!(
        !rig.core
            .classic
            .heartbeat
            .poll_expired(rig.now + REBALANCE - BACKOFF / 100)
    );
    assert!(rig.core.classic.heartbeat.poll_expired(rig.now + REBALANCE));
}

/// Java: ConsumerCoordinatorTest.testWakeupDuringJoin, AbstractCoordinatorTest.testWakeupAfterJoinGroupSent
/// Java: AbstractCoordinatorTest.testWakeupAfterJoinGroupSentExternalCompletion
/// Java: AbstractCoordinatorTest.testWakeupAfterJoinGroupReceived
/// Java: AbstractCoordinatorTest.testWakeupAfterJoinGroupReceivedExternalCompletion
/// Java: AbstractCoordinatorTest.testWakeupAfterSyncGroupSentExternalCompletion
/// Java: AbstractCoordinatorTest.testWakeupAfterSyncGroupReceived
/// Java: AbstractCoordinatorTest.testWakeupAfterSyncGroupReceivedExternalCompletion
/// Java: AbstractCoordinatorTest.testTimeoutAndRetryJoinGroupIfNeeded
#[test]
fn a_join_goes_on_when_the_application_stops_waiting() {
    // Wherever that is: there is only ever one join, and what comes is not lost.
    for joined in [false, true] {
        for synced in [false, true] {
            let mut rig = Rig::subscribed(config(), RebalanceProtocol::Eager);
            rig.poll().unwrap();
            if joined {
                rig.respond("Join", follower(1, MEMBER));
            }
            if joined && synced {
                rig.respond("Sync", sync(&[t1p()]));
            }
            rig.jump(BACKOFF);
            rig.prepare("Join", follower(1, MEMBER));
            rig.prepare("Sync", sync(&[t1p()]));
            if joined {
                rig.script.pop_front();
            }
            if joined && synced {
                rig.script.pop_front();
            }
            rig.join();
            assert!(rig.script.is_empty());
            assert_eq!(rig.told(), (1, 0, 0));
            let count = |kind| rig.sent.iter().filter(|s| **s == kind).count();
            assert_eq!((count("Join"), count("Sync")), (1, 1));
            // And then come heartbeats.
            rig.prepare("Heartbeat", HeartbeatResponse::default());
            rig.sleep(HEARTBEAT);
            assert!(rig.script.is_empty());
        }
    }
}

// From here on: AbstractCoordinatorTest.

/// Java: AbstractCoordinatorTest.testCoordinatorDiscoveryExponentialBackoff
/// Java: AbstractCoordinatorTest.testBackoffAndRetryUponRetriableError, AbstractCoordinatorTest.testReturnUponRetriableErrorAndExpiredTimer
/// Java: CoordinatorRequestManagerTest.testBackoffAfterRetriableFailure
/// Java: CoordinatorRequestManagerTest.testSuccessfulResponse, CoordinatorRequestManagerTest.testNetworkTimeout
#[test]
fn lookups_wait_longer_each_time() {
    let mut rig = Rig::subscribed(config(), RebalanceProtocol::Eager);
    for _ in 0..4 {
        let away = Error::broker("FindCoordinator", ResponseError::CoordinatorNotAvailable);
        rig.lookups.push_back(Err(away));
    }
    let start = rig.now;
    rig.follow(&[t1p()]);
    let all: f64 = (rig.now - start).as_secs_f64() / BACKOFF.as_secs_f64();
    assert!((15.0 * 0.8..=15.0 * 1.2).contains(&all), "{all}");
}

/// Java: AbstractCoordinatorTest.testJoinGroupRequestTimeout
/// Java: AbstractCoordinatorTest.testJoinGroupRequestTimeoutLowerBoundedByDefaultRequestTimeout
/// Java: AbstractCoordinatorTest.testJoinGroupRequestMaxTimeout
#[test]
fn how_long_an_answer_to_a_join_may_take() {
    let millis = Duration::from_millis;
    for (rebalance, expected) in [
        (millis(60_000), millis(65_000)),
        (millis(20_000), millis(30_000)),
        (Duration::MAX, Duration::MAX),
    ] {
        let config = ConsumerConfig {
            max_poll_interval: rebalance.min(Duration::from_secs(1 << 40)),
            ..config()
        };
        let mut rig = Rig::subscribed(config, RebalanceProtocol::Eager);
        rig.poll().unwrap();
        let Some(Order::Join(join, timeout)) = rig.waiting.first().map(|j| &j.order) else {
            panic!("{:?}", rig.sent)
        };
        match rebalance {
            Duration::MAX => {
                assert_eq!(join.rebalance_timeout_ms, i32::MAX);
                assert!(*timeout > Duration::from_secs(1 << 40));
            }
            _ => assert_eq!(*timeout, expected),
        }
    }
}

/// Java: AbstractCoordinatorTest.testJoinGroupRequestWithMemberIdRequired
/// Java: AbstractCoordinatorTest.testJoinGroupRequestWithGroupInstanceIdNotFound
#[test]
fn the_broker_gives_an_id_first() {
    let mut rig = Rig::subscribed(config(), RebalanceProtocol::Eager);
    rig.check_join(
        |join| assert_eq!(join.member_id.as_str(), ""),
        join_error(ResponseError::MemberIdRequired),
    );
    // It has forgotten it already.
    rig.check_join(
        |join| {
            assert_eq!(join.member_id.as_str(), MEMBER);
            let reason = join.reason.as_ref().unwrap().as_str();
            assert_eq!(reason, "need to re-join with the given member-id: consumer");
        },
        join_error(ResponseError::UnknownMemberId),
    );
    rig.check_join(
        |join| assert_eq!(join.member_id.as_str(), ""),
        follower(1, MEMBER),
    );
    rig.prepare("Sync", sync(&[t1p()]));
    // All of that without waiting.
    rig.poll().unwrap();
    assert!(rig.is_settled());
}

/// Java: AbstractCoordinatorTest.testJoinGroupRequestWithRebalanceInProgress
#[test]
fn a_rebalance_that_goes_on_is_joined_at_once() {
    let mut rig = Rig::subscribed(config(), RebalanceProtocol::Eager);
    rig.prepare("Join", join_error(ResponseError::RebalanceInProgress));
    rig.prepare("Join", follower(1, MEMBER));
    rig.prepare("Sync", sync(&[t1p()]));
    rig.poll().unwrap();
    assert!(rig.is_settled());
}

/// Java: AbstractCoordinatorTest.testJoinGroupProtocolTypeAndName
/// Java: AbstractCoordinatorTest.testNoGenerationWillNotTriggerProtocolNameCheck
#[test]
fn a_group_of_something_else_is_an_error() {
    let run = |join: Option<&str>, sync_type: Option<&str>, sync_name: Option<&str>| {
        let mut rig = Rig::subscribed(config(), RebalanceProtocol::Eager);
        rig.prepare(
            "Join",
            follower(1, MEMBER).with_protocol_type(join.map(str_bytes)),
        );
        let answer = sync(&[t1p()])
            .with_protocol_type(sync_type.map(str_bytes))
            .with_protocol_name(sync_name.map(str_bytes));
        rig.prepare("Sync", answer);
        rig.poll().map_err(|e| e.code())
    };
    let right = Some("consumer");
    assert_eq!(run(None, None, None), Ok(()));
    assert_eq!(run(right, right, Some("consumer-mock-assignor")), Ok(()));
    let inconsistent = Err(Some(ResponseError::InconsistentGroupProtocol));
    assert_eq!(run(Some("wrong"), None, None), inconsistent);
    assert_eq!(
        run(right, Some("wrong"), Some("consumer-mock-assignor")),
        inconsistent
    );
    assert_eq!(run(right, right, Some("wrong")), inconsistent);
}

/// Java: AbstractCoordinatorTest.testRejoinReason
#[test]
fn the_group_hears_why_we_join() {
    let mut rig = Rig::subscribed(config(), RebalanceProtocol::Eager);
    let because = |reason: String| {
        move |join: &JoinGroupRequest| assert_eq!(join.reason.as_ref().unwrap().as_str(), reason)
    };
    rig.check_join(because(String::new()), follower(1, MEMBER));
    rig.prepare("Sync", sync(&[t1p()]));
    rig.join();
    assert_eq!(rig.core.classic.rejoin_reason, "");
    rig.core.classic.request_rejoin("Manual test trigger");
    rig.check_join(
        because("Manual test trigger".into()),
        join_error(ResponseError::GroupMaxSizeReached),
    );
    assert!(rig.poll().is_err());
    rig.check_join(
        because("rebalance failed due to GroupMaxSizeReached".into()),
        follower(2, MEMBER),
    );
    rig.prepare("Sync", sync(&[t1p()]));
    rig.join();
    let long = "ä".repeat(271);
    rig.core.classic.request_rejoin(long.clone());
    rig.check_join(because("ä".repeat(255)), follower(3, MEMBER));
    rig.prepare("Sync", sync(&[t1p()]));
    rig.join();
    assert_eq!(rig.core.classic.rejoin_reason, "");
}

/// Java: AbstractCoordinatorTest.testJoinGroupUnknownMemberResponseWithOldGeneration
/// Java: AbstractCoordinatorTest.testSyncGroupUnknownMemberResponseWithOldGeneration
/// Java: AbstractCoordinatorTest.testSyncGroupIllegalGenerationResponseWithOldGeneration
#[test]
fn an_error_for_our_former_self_changes_nothing() {
    let newer = Generation {
        id: 9,
        member: "newer".into(),
        protocol: None,
    };
    let mut rig = Rig::subscribed(config(), RebalanceProtocol::Eager);
    rig.poll().unwrap();
    rig.core.classic.generation = newer.clone();
    rig.core.polling = false;
    rig.respond("Join", join_error(ResponseError::UnknownMemberId));
    assert_eq!(*rig.generation(), newer);
    for error in [
        ResponseError::UnknownMemberId,
        ResponseError::IllegalGeneration,
    ] {
        let mut rig = Rig::subscribed(config(), RebalanceProtocol::Eager);
        rig.prepare("Join", follower(1, MEMBER));
        rig.poll().unwrap();
        rig.core.classic.generation = newer.clone();
        rig.core.polling = false;
        rig.respond("Sync", sync_error(error));
        assert_eq!(*rig.generation(), newer);
    }
}

/// Java: AbstractCoordinatorTest.testHeartbeatUnknownMemberResponseWithOldGeneration
/// Java: AbstractCoordinatorTest.testHeartbeatIllegalGenerationResponseWithOldGeneration
/// Java: AbstractCoordinatorTest.testHeartbeatInstanceFencedResponseWithOldGeneration
#[test]
fn an_answer_to_an_older_heartbeat_changes_nothing() {
    for error in [
        ResponseError::UnknownMemberId,
        ResponseError::IllegalGeneration,
        ResponseError::FencedInstanceId,
    ] {
        let mut rig = Rig::subscribed(config(), RebalanceProtocol::Eager);
        rig.follow(&[t1p()]);
        rig.sleep(HEARTBEAT);
        assert_eq!(rig.in_flight("Heartbeat"), 1);
        rig.core.classic.generation.id += 1;
        rig.respond("Heartbeat", heartbeat_error(error));
        assert_eq!(rig.generation().id, 2);
        assert_eq!(rig.core.classic.member, Member::Stable);
        rig.poll().unwrap();
    }
}

/// Java: AbstractCoordinatorTest.testHeartbeatRequestWithFencedInstanceIdException
#[test]
fn the_application_hears_that_another_member_has_its_instance_id() {
    let config = ConsumerConfig {
        group_instance_id: Some("instance".into()),
        ..config()
    };
    let mut rig = Rig::subscribed(config, RebalanceProtocol::Eager);
    rig.follow(&[t1p()]);
    rig.prepare(
        "Heartbeat",
        heartbeat_error(ResponseError::FencedInstanceId),
    );
    rig.sleep(HEARTBEAT * 3);
    // No more heartbeats until then.
    assert_eq!(rig.sent.iter().filter(|s| **s == "Heartbeat").count(), 1);
    let error = rig.poll().unwrap_err();
    assert_eq!(error.code(), Some(ResponseError::FencedInstanceId));
    assert!(!error.is_retriable());
}

fn leader_waiting_for_metadata() -> (Rig, u64) {
    let mut rig = Rig::subscribed(config(), RebalanceProtocol::Cooperative);
    rig.poll().unwrap();
    let join = rig.waiting.pop().unwrap();
    assert!(matches!(join.order, Order::Join(..)));
    let members: &[(&str, &[&str])] = &[(MEMBER, &["test1"]), ("other", &["test2"])];
    let reply = leader(1, MEMBER, members);
    rig.core.answer(join.id, rig.now, Ok(Answer::Join(reply)));
    let refresh = rig.core.jobs(|_| Some(0)).pop().unwrap();
    assert!(matches!(refresh.order, Order::Refresh));
    (rig, refresh.id)
}

#[test]
fn a_leader_finishes_assigning_before_its_heartbeat() {
    let (mut rig, refresh) = leader_waiting_for_metadata();
    rig.sleep(HEARTBEAT);
    assert_eq!(rig.in_flight("Heartbeat"), 0);
    let metadata = Answer::Topics(rig.metadata[0].clone());
    rig.core.answer(refresh, rig.now, Ok(metadata));
    rig.serve();
    assert!(rig.sent.ends_with(&["Sync", "Heartbeat"]), "{:?}", rig.sent);
}

#[test]
fn a_reset_during_assignment_does_not_wait_for_an_unsent_sync() {
    let (mut rig, refresh) = leader_waiting_for_metadata();
    rig.core.unsubscribe(rig.now);
    rig.core.subscribe(names(&["test1"])).unwrap();
    let metadata = Answer::Topics(rig.metadata[0].clone());
    rig.core.answer(refresh, rig.now, Ok(metadata));
    rig.poll().unwrap();
    assert_eq!(rig.in_flight("Sync"), 0);
    assert_eq!(rig.in_flight("Join"), 1);
}

#[test]
fn a_reset_waits_for_the_outstanding_join_or_sync() {
    for outstanding in ["Join", "Sync"] {
        let mut rig = Rig::subscribed(config(), RebalanceProtocol::Eager);
        if outstanding == "Sync" {
            rig.prepare("Join", follower(1, MEMBER));
        }
        rig.poll().unwrap();
        assert_eq!(rig.in_flight(outstanding), 1);
        rig.core.unsubscribe(rig.now);
        rig.core.subscribe(names(&["test1"])).unwrap();
        rig.poll().unwrap();
        assert_eq!(rig.sent.iter().filter(|s| **s == "Join").count(), 1);
        if outstanding == "Sync" {
            rig.respond("Sync", sync(&[t1p()]));
        } else {
            rig.respond("Join", follower(1, MEMBER));
        }
        rig.poll_for(LONG).unwrap();
        assert_eq!(rig.in_flight("Sync"), 0);
        assert_eq!(rig.in_flight("Join"), 1);
        assert!(rig.core.subscriptions.assigned().is_empty());
    }
}

/// Java: AbstractCoordinatorTest.testHeartbeatSentWhenCompletingRebalance
/// Java: AbstractCoordinatorTest.testHeartbeatRebalanceInProgressResponseDuringRebalancing
#[test]
fn heartbeats_begin_before_the_assignment_is_there() {
    let mut rig = Rig::subscribed(config(), RebalanceProtocol::Eager);
    rig.prepare("Join", follower(1, MEMBER));
    rig.poll().unwrap();
    assert_eq!(rig.core.classic.member, Member::Completing);
    rig.prepare(
        "Heartbeat",
        heartbeat_error(ResponseError::RebalanceInProgress),
    );
    rig.sleep(HEARTBEAT);
    assert!(rig.script.is_empty());
    // We are at it already.
    assert_eq!(rig.core.classic.member, Member::Completing);
    rig.respond("Sync", sync(&[t1p()]));
    assert!(!rig.core.classic.rejoin_needed);
    // Now it is news.
    rig.poll().unwrap();
    rig.prepare(
        "Heartbeat",
        heartbeat_error(ResponseError::RebalanceInProgress),
    );
    rig.sleep(HEARTBEAT);
    assert!(rig.core.classic.rejoin_needed);
    assert_eq!(
        rig.core.classic.rejoin_reason,
        "group is already rebalancing"
    );
    assert_eq!(rig.core.classic.member, Member::Stable);
}

/// `max.poll.interval.ms`
#[test]
fn an_application_that_does_not_come_back_loses_its_place() {
    for instance in [None, Some("instance".to_string())] {
        let is_static = instance.is_some();
        let config = ConsumerConfig {
            group_instance_id: instance,
            ..config()
        };
        let mut rig = Rig::subscribed(config, RebalanceProtocol::Eager);
        rig.follow(&[t1p()]);
        for _ in 0..REBALANCE.as_secs() / HEARTBEAT.as_secs() {
            rig.prepare("Heartbeat", HeartbeatResponse::default());
        }
        rig.sleep(REBALANCE - BACKOFF);
        assert_eq!(rig.core.classic.member, Member::Stable);
        rig.sleep(BACKOFF);
        assert_eq!(rig.core.classic.member, Member::Unjoined);
        // The coordinator will notice that a static member is gone.
        assert_eq!(rig.in_flight("Leave"), !is_static as usize);
        rig.script.clear();
        rig.prepare("Join", follower(2, MEMBER));
        rig.prepare("Sync", sync(&[t1p()]));
        rig.join();
        assert_eq!(rig.told(), (2, 0, 1));
    }
}

/// The broker still has the static member, but the client has lost its position (seed 312155).
#[test]
fn static_poll_expiry_rewinds_without_a_generation_change() {
    let mut rig = Rig::subscribed(
        ConsumerConfig {
            group_instance_id: Some("instance".into()),
            ..config()
        },
        RebalanceProtocol::Eager,
    );
    let part = t1p();
    rig.follow(std::slice::from_ref(&part));
    rig.respond("FetchOffsets", offsets_response(&part, None, 56.into()));
    let generation = rig.generation().id;
    for (next, member) in [(94, "second"), (191, "third")] {
        assert_eq!(rig.position(&part), Some(56));
        rig.core
            .subscriptions
            .advance(
                &part,
                Position {
                    offset: next,
                    epoch: None,
                },
            )
            .unwrap();
        assert_eq!(rig.position(&part), Some(next));
        for _ in 0..REBALANCE.as_secs() / HEARTBEAT.as_secs() {
            rig.prepare("Heartbeat", HeartbeatResponse::default());
        }
        rig.sleep(REBALANCE);
        assert_eq!(rig.core.classic.member, Member::Unjoined);
        rig.script.clear();
        rig.prepare("Join", follower(generation, member));
        rig.prepare("Sync", sync(std::slice::from_ref(&part)));
        rig.join();
        assert_eq!(rig.generation().member, member);
        assert_eq!(rig.generation().id, generation);
        assert_eq!(rig.position(&part), None);
        rig.respond("FetchOffsets", offsets_response(&part, None, 56.into()));
    }
    assert_eq!(rig.position(&part), Some(56));
    assert_eq!(rig.told(), (3, 0, 2));
    assert!(!rig.sent.contains(&"Leave"));
    assert!(!rig.sent.contains(&"Commit"));
}

/// Who waits for records is there, however long that takes.
#[test]
fn waiting_is_not_being_away() {
    let mut rig = Rig::subscribed(config(), RebalanceProtocol::Eager);
    rig.follow(&[t1p()]);
    rig.core.in_poll = true;
    for _ in 0..100 {
        rig.prepare("Heartbeat", HeartbeatResponse::default());
    }
    rig.sleep(REBALANCE * 3);
    assert_eq!(rig.core.classic.member, Member::Stable);
}

/// Without answers, somebody else may be the coordinator by now.
#[test]
fn a_silent_coordinator_is_looked_up_again() {
    let mut rig = Rig::subscribed(config(), RebalanceProtocol::Eager);
    rig.follow(&[t1p()]);
    rig.sent.clear();
    rig.sleep(SESSION);
    assert!(rig.sent.contains(&"FindCoordinator"), "{:?}", rig.sent);
    assert_eq!(rig.core.classic.member, Member::Stable);
}

/// Java: ConsumerCoordinatorTest.testWakeupFromAssignmentCallback, AbstractCoordinatorTest.testWakeupInOnJoinComplete
#[test]
fn an_event_is_there_until_the_application_has_seen_it() {
    let mut rig = Rig::subscribed(config(), RebalanceProtocol::Eager);
    rig.prepare("Join", follower(1, MEMBER));
    rig.prepare("Sync", sync(&[t1p()]));
    for _ in 0..3 {
        // It asks, and stops waiting before it has got it.
        rig.core.begin_poll(rig.now).unwrap();
        rig.serve();
        assert!(rig.core.callback.is_some());
        assert!(!rig.core.subscriptions.is_fetchable(&t1p()));
    }
    rig.poll().unwrap();
    assert_eq!(rig.events, [Event::Assigned(vec![t1p()])]);
    assert_eq!(
        (rig.core.classic.step, rig.core.classic.join.clone()),
        (Step::Idle, Join::None)
    );
}

// K-27: a static member that has come back looks for partitions that nobody is going to ask for. Java does not, and
// leaves them without an owner after a restart between the two rebalances of a cooperative handoff.

fn described(
    state: &str,
    members: &[(&[TopicPartition], &[TopicPartition])],
) -> DescribeGroupsResponse {
    let members = members.iter().map(|(assigned, claimed)| {
        let subscription = Subscription {
            owned: claimed.to_vec(),
            generation: Some(1),
            ..Subscription::default()
        };
        DescribedGroupMember::default()
            .with_member_assignment(assignment(assigned))
            .with_member_metadata(subscription.encode().unwrap())
    });
    let group = DescribedGroup::default()
        .with_group_state(str_bytes(state))
        .with_members(members.collect());
    DescribeGroupsResponse::default().with_groups(vec![group])
}

/// A member that has just come back and has been given the first of the two partitions of `test1`.
fn back(instance: Option<&str>) -> Rig {
    let config = ConsumerConfig {
        group_instance_id: instance.map(Into::into),
        ..config()
    };
    let mut rig = Rig::subscribed(config, RebalanceProtocol::Cooperative);
    rig.metadata = VecDeque::from([topics(&[("test1", 2)])]);
    rig.follow(&[t1p()]);
    rig.core.on_topics(topics(&[("test1", 2)]));
    rig
}

#[test]
fn forgotten_partitions_are_asked_for() {
    let (first, second) = (t1p(), tp("test1", 1));
    let (first, second) = (std::slice::from_ref(&first), std::slice::from_ref(&second));
    // What the others have and claim, and whether we join again.
    for (state, others, joins) in [
        // Nobody has the second one, and nobody says that it is theirs.
        ("Stable", (&[][..], &[][..]), true),
        // Somebody has it.
        ("Stable", (second, &[][..]), false),
        // Somebody gives it up and is going to join again.
        ("Stable", (&[][..], second), false),
        // Another rebalance is on its way anyway.
        ("PreparingRebalance", (&[][..], &[][..]), false),
    ] {
        let mut rig = back(Some("instance"));
        assert_eq!(rig.in_flight("DescribeGroup"), 1);
        rig.respond(
            "DescribeGroup",
            Outcome::from(described(state, &[(first, first), others])),
        );
        rig.poll().unwrap();
        assert_eq!(
            rig.in_flight("Join"),
            usize::from(joins),
            "{state} {others:?}"
        );
        // Once is enough, also after the join that follows.
        if joins {
            rig.respond("Join", follower(2, MEMBER));
            rig.prepare("Sync", sync(&[t1p()]));
            rig.poll().unwrap();
            assert!(rig.script.is_empty());
        }
        assert_eq!(rig.in_flight("DescribeGroup"), 0);
    }
}

#[test]
fn only_a_static_member_looks_for_forgotten_partitions() {
    let rig = back(None);
    assert!(!rig.sent.contains(&"DescribeGroup"), "{:?}", rig.sent);
}

#[test]
fn looking_for_forgotten_partitions_is_tried_again() {
    let mut rig = back(Some("instance"));
    // The broker says why in the group of its answer.
    let refused = |error: ResponseError| {
        let mut answer = described("", &[]);
        answer.groups[0].error_code = error.code();
        Outcome::from(answer)
    };
    for error in [
        ResponseError::CoordinatorLoadInProgress,
        ResponseError::NotCoordinator,
    ] {
        rig.sent.clear();
        rig.respond("DescribeGroup", refused(error));
        assert_eq!(rig.in_flight("DescribeGroup"), 0, "{error:?}");
        // Nothing else is due that soon, so only this wakes the consumer up in time.
        let wake = rig.core.wake_at(rig.now).unwrap();
        assert!(wake <= rig.now + TIMES.retry_backoff_max);
        rig.sleep(TIMES.retry_backoff_max);
        rig.poll().unwrap();
        assert_eq!(rig.in_flight("DescribeGroup"), 1, "{error:?}");
        // A coordinator that has moved is looked up before we ask again.
        let moved = error == ResponseError::NotCoordinator;
        assert_eq!(
            rig.sent.contains(&"FindCoordinator"),
            moved,
            "{:?}",
            rig.sent
        );
    }
    // A broker that does not let us look leaves us as Java is, and the application hears nothing of it.
    rig.respond(
        "DescribeGroup",
        refused(ResponseError::GroupAuthorizationFailed),
    );
    rig.sleep(TIMES.retry_backoff_max);
    rig.poll().unwrap();
    assert_eq!(rig.in_flight("DescribeGroup"), 0);
    assert_eq!(rig.in_flight("Join"), 0);
}

#[test]
fn forgotten_partitions_are_only_known_with_the_metadata() {
    let mut rig = back(Some("instance"));
    rig.core.on_topics(topics(&[]));
    let mine = [t1p()];
    rig.respond(
        "DescribeGroup",
        Outcome::from(described("Stable", &[(&mine, &mine)])),
    );
    rig.poll().unwrap();
    assert_eq!(rig.in_flight("Join"), 0);
    rig.core.on_topics(topics(&[("test1", 2)]));
    rig.poll().unwrap();
    assert_eq!(rig.in_flight("Join"), 1);
}

#[test]
fn an_answer_about_an_earlier_generation_is_asked_again() {
    let mut rig = back(Some("instance"));
    // Another rebalance comes while we ask.
    rig.core.classic.request_rejoin("why not");
    rig.prepare("Join", follower(2, MEMBER));
    rig.prepare("Sync", sync(&[t1p()]));
    rig.poll().unwrap();
    assert!(rig.script.is_empty());
    rig.respond(
        "DescribeGroup",
        Outcome::from(described("Stable", &[(&[], &[])])),
    );
    rig.poll().unwrap();
    assert_eq!(rig.in_flight("Join"), 0);
    assert_eq!(rig.in_flight("DescribeGroup"), 1);
}

#[test]
fn a_topic_that_cannot_be_seen_does_not_hide_the_others() {
    let config = ConsumerConfig {
        group_instance_id: Some("instance".into()),
        ..config()
    };
    let mut rig = Rig::new(config, RebalanceProtocol::Cooperative);
    rig.subscribe(&["test1", "test2"]);
    rig.metadata = VecDeque::from([topics(&[("test1", 2)])]);
    rig.follow(&[t1p()]);
    rig.core.on_topics(topics(&[("test1", 2)]));
    rig.poll().unwrap();
    assert_eq!(rig.in_flight("Join"), 0);
    rig.respond(
        "DescribeGroup",
        Outcome::from(described("Stable", &[(&[t1p()], &[t1p()])])),
    );
    rig.poll().unwrap();
    assert_eq!(rig.in_flight("Join"), 1);
}

#[test]
fn what_was_taken_in_an_earlier_generation_is_not_used() {
    let mut rig = back(Some("instance"));
    rig.core.on_topics(topics(&[]));
    rig.respond(
        "DescribeGroup",
        Outcome::from(described("Stable", &[(&[t1p()], &[t1p()])])),
    );
    rig.core.classic.request_rejoin("why not");
    rig.prepare("Join", follower(2, MEMBER));
    rig.prepare("Sync", sync(&[t1p()]));
    rig.poll().unwrap();
    assert!(rig.script.is_empty());
    rig.core.on_topics(topics(&[("test1", 2)]));
    rig.poll().unwrap();
    assert_eq!(rig.in_flight("Join"), 0);
    assert_eq!(rig.in_flight("DescribeGroup"), 1);
}

#[test]
fn what_members_say_may_be_missing_or_unreadable() {
    // The leader has left one out: it has no assignment at all, and the others still count.
    let mine = [t1p()];
    let mut group = described("Stable", &[(&mine, &mine), (&[], &[])]);
    group.groups[0].members[1].member_assignment = Bytes::new();
    let mut rig = back(Some("instance"));
    rig.respond("DescribeGroup", Outcome::from(group.clone()));
    rig.poll().unwrap();
    assert_eq!(rig.in_flight("Join"), 1);
    // Of another kind of assignor: we stay as Java is.
    group.groups[0].members[1].member_assignment = Bytes::from_static(b"x");
    let mut rig = back(Some("instance"));
    rig.respond("DescribeGroup", Outcome::from(group));
    rig.poll().unwrap();
    assert_eq!(rig.in_flight("Join"), 0);
    assert_eq!(rig.in_flight("DescribeGroup"), 0);
}

#[test]
fn a_topic_with_an_error_has_not_been_seen() {
    let config = ConsumerConfig {
        group_instance_id: Some("instance".into()),
        ..config()
    };
    let mut rig = Rig::new(config, RebalanceProtocol::Cooperative);
    rig.subscribe(&["test1", "test2"]);
    rig.follow(&[t1p()]);
    let mut failed = topics(&[("test1", 1)]);
    failed.0.insert(
        "test2".into(),
        failed_topic(ResponseError::UnknownTopicOrPartition),
    );
    rig.core.on_topics(failed);
    let mine = [t1p()];
    rig.respond(
        "DescribeGroup",
        Outcome::from(described("Stable", &[(&mine, &mine)])),
    );
    rig.poll().unwrap();
    assert_eq!(rig.in_flight("Join"), 0);
    // It is there after all, and nobody has any of it.
    rig.core.on_topics(topics(&[("test1", 1), ("test2", 1)]));
    rig.poll().unwrap();
    assert_eq!(rig.in_flight("Join"), 1);
}
