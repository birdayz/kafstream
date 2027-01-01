//! `ConsumerMembershipManagerTest`, `ConsumerHeartbeatRequestManagerTest` and what `CommitRequestManagerTest` says about
//! members: groups for which the broker assigns.

use kafka_protocol::messages::consumer_group_heartbeat_response::{
    Assignment as Target, TopicPartitions,
};
use kafka_protocol::messages::{ConsumerGroupHeartbeatRequest, ConsumerGroupHeartbeatResponse};
use uuid::Uuid;

use super::*;
use crate::consumer::modern::{Member, Step};

const BEAT: Duration = Duration::from_secs(1);

fn id(n: u128) -> Uuid {
    Uuid::from_u128(n)
}

/// `test1` has the ID 1, and so on, with two partitions each.
fn cluster(numbers: &[u128]) -> Topics {
    let topics = numbers.iter().map(|n| {
        let topic = Topic {
            id: id(*n),
            partitions: vec![Vec::new(); 2],
            ..Topic::default()
        };
        (format!("test{n}"), topic)
    });
    Topics(topics.collect())
}

fn modern(auto_commit: bool) -> ConsumerConfig {
    ConsumerConfig {
        group_protocol: GroupProtocol::Consumer,
        max_poll_interval: REBALANCE,
        auto_commit_interval: AUTO_COMMIT,
        enable_auto_commit: Some(auto_commit),
        auto_offset_reset: OffsetReset::Earliest,
        ..ConsumerConfig::group(GROUP)
    }
}

fn rig(config: ConsumerConfig) -> Rig {
    let mut rig = Rig::new(config, RebalanceProtocol::Eager);
    rig.metadata = VecDeque::from([cluster(&[1, 2])]);
    subscribe(&mut rig, &["test1", "test2"]);
    rig
}

fn subscribe(rig: &mut Rig, topics: &[&str]) {
    rig.subscribe(topics);
    rig.core.modern.subscription_updated = true;
}

fn beat(epoch: i32) -> ConsumerGroupHeartbeatResponse {
    ConsumerGroupHeartbeatResponse::default()
        .with_member_epoch(epoch)
        .with_heartbeat_interval_ms(BEAT.as_millis() as i32)
}

/// These partitions of topics with these numbers.
fn target(epoch: i32, partitions: &[(u128, &[i32])]) -> ConsumerGroupHeartbeatResponse {
    let topics = partitions.iter().map(|(topic, partitions)| {
        TopicPartitions::default()
            .with_topic_id(id(*topic))
            .with_partitions(partitions.to_vec())
    });
    let target = Target::default().with_topic_partitions(topics.collect());
    beat(epoch).with_assignment(Some(target))
}

fn beat_error(error: ResponseError) -> ConsumerGroupHeartbeatResponse {
    beat(0).with_error_code(error.code())
}

fn check(
    rig: &mut Rig,
    check: impl FnOnce(&ConsumerGroupHeartbeatRequest) + 'static,
    answer: impl Into<Outcome>,
) {
    let check = |order: &Order| match order {
        Order::ModernHeartbeat(request) => check(request),
        _ => unreachable!(),
    };
    rig.check("ModernHeartbeat", check, answer);
}

fn prepare(rig: &mut Rig, answer: impl Into<Outcome>) {
    check(rig, |_| {}, answer);
}

/// What a heartbeat says about partitions, if it says something.
fn owned(request: &ConsumerGroupHeartbeatRequest) -> Option<Vec<(Uuid, Vec<i32>)>> {
    let topics = request.topic_partitions.as_ref()?;
    let topics = topics.iter().map(|t| (t.topic_id, t.partitions.clone()));
    Some(topics.collect())
}

/// A member with both partitions of `test1`, with everything said.
fn joined(config: ConsumerConfig) -> Rig {
    let mut rig = rig(config);
    prepare(&mut rig, target(1, &[(1, &[0, 1])]));
    prepare(&mut rig, beat(1));
    rig.poll().unwrap();
    assert!(rig.script.is_empty());
    assert_eq!(rig.core.modern.member, Member::Stable);
    assert_eq!(rig.assigned(), set([tp("test1", 0), tp("test1", 1)]));
    assert_eq!(rig.told(), (1, 0, 0));
    rig.events.clear();
    rig.sent.clear();
    rig
}

/// The application has got something that it has not processed yet.
fn busy(rig: &mut Rig) {
    rig.core.polling = false;
}

/// The next heartbeat comes in time, and the application asks again.
fn next(rig: &mut Rig, answer: impl Into<Outcome>) {
    prepare(rig, answer);
    rig.jump(BEAT);
    rig.poll().unwrap();
}

/// Java: AsyncKafkaConsumerTest.testGroupMetadataAfterCreationWithGroupIdIsNotNull
/// Java: AsyncKafkaConsumerTest.testGroupMetadataAfterCreationWithGroupIdIsNotNullAndGroupInstanceIdSet
/// Java: AsyncKafkaConsumerTest.testGroupMetadataUpdate
#[test]
fn group_metadata_changes_with_the_member_epoch() {
    for instance in [None, Some("instance".to_string())] {
        let mut rig = rig(ConsumerConfig {
            group_instance_id: instance.clone(),
            ..modern(false)
        });
        let before = rig.core.group_metadata().unwrap();
        assert_eq!(before.group_id, GROUP);
        assert_eq!(before.group_instance_id, instance);
        assert_eq!(before.generation, -1);
        assert!(before.member_id.is_empty());
        prepare(&mut rig, beat(42));
        rig.poll().unwrap();
        let joined = rig.core.group_metadata().unwrap();
        assert_eq!(joined.generation, 42);
        assert_eq!(joined.member_id, rig.core.modern.id);
        assert!(!joined.member_id.is_empty());
        assert_eq!(joined.group_id, before.group_id);
        assert_eq!(joined.group_instance_id, before.group_instance_id);
        rig.core.unsubscribe(rig.now);
        assert_eq!(rig.core.group_metadata().unwrap(), before);
    }
}

/// Java: AsyncKafkaConsumerTest.testRefreshCommittedOffsetsNotCalledIfNoGroupId
/// Java: AsyncKafkaConsumerTest.testRefreshCommittedOffsetsShouldNotResetIfFailedWithTimeout
#[test]
fn a_timeout_is_not_an_empty_commit() {
    let mut alone = Rig::new(
        ConsumerConfig {
            group_id: None,
            ..modern(false)
        },
        RebalanceProtocol::Eager,
    );
    alone.assign(&[t1p()]);
    alone.poll().unwrap();
    assert_eq!(alone.sent, ["ListOffsets"]);

    let mut member = Rig::new(modern(false), RebalanceProtocol::Eager);
    member.assign(&[t1p()]);
    member.prepare("FetchOffsets", Error::Timeout("committed offsets"));
    member.poll().unwrap();
    assert_eq!(member.position(&t1p()), None);
    assert_eq!(member.core.subscriptions.initializing(), set([t1p()]));
    member.prepare("FetchOffsets", offsets_response(&t1p(), None, 50.into()));
    member.sleep(2 * BACKOFF);
    member.poll().unwrap();
    assert_eq!(member.position(&t1p()), Some(50));
    assert!(!member.sent.contains(&"ListOffsets"));
}

/// Java: ConsumerHeartbeatRequestManagerTest.testFirstHeartbeatIncludesRequiredInfoToJoinGroupAndGetAssignments
/// Java: ConsumerHeartbeatRequestManagerTest.testHeartbeatOnStartup
/// Java: ConsumerHeartbeatRequestManagerTest.testHeartbeatState
/// Java: ConsumerHeartbeatRequestManagerTest.testValidateConsumerGroupHeartbeatRequest
/// Java: ConsumerHeartbeatRequestManagerTest.testValidateConsumerGroupHeartbeatRequestAssignmentSentWhenLocalEpochChanges
/// Java: ConsumerHeartbeatRequestManagerTest.testRackIdInHeartbeatLifecycle
/// Java: ConsumerMembershipManagerTest.testMembershipManagerServerAssignor
/// Java: ConsumerMembershipManagerTest.testMembershipManagerRackId
#[test]
fn only_changes_are_said_twice() {
    let mut rig = rig(ConsumerConfig {
        group_instance_id: Some("instance".into()),
        group_remote_assignor: Some("uniform".into()),
        client_rack: Some("rack-a".into()),
        ..modern(false)
    });
    check(
        &mut rig,
        |beat| {
            assert_eq!(beat.group_id.0.as_str(), GROUP);
            assert_eq!(beat.member_epoch, 0);
            assert!(Uuid::parse_str(beat.member_id.as_str()).is_ok());
            assert_eq!(beat.instance_id.as_ref().unwrap().as_str(), "instance");
            assert_eq!(beat.rack_id.as_ref().unwrap().as_str(), "rack-a");
            assert_eq!(beat.server_assignor.as_ref().unwrap().as_str(), "uniform");
            assert_eq!(beat.rebalance_timeout_ms, REBALANCE.as_millis() as i32);
            assert_eq!(beat.subscribed_topic_names.as_ref().unwrap().len(), 2);
            assert_eq!(beat.subscribed_topic_regex, None);
            assert_eq!(owned(beat), Some(vec![]));
        },
        target(1, &[(1, &[0])]),
    );
    let nothing_new = |beat: &ConsumerGroupHeartbeatRequest| {
        assert_eq!(beat.member_epoch, 1);
        assert_eq!(beat.instance_id.as_ref().unwrap().as_str(), "instance");
        assert_eq!(beat.rack_id, None);
        assert_eq!(beat.server_assignor, None);
        assert_eq!(beat.rebalance_timeout_ms, -1);
        assert_eq!(beat.subscribed_topic_names, None);
    };
    check(
        &mut rig,
        move |beat| {
            nothing_new(beat);
            assert_eq!(owned(beat), Some(vec![(id(1), vec![0])]));
        },
        beat(1),
    );
    rig.poll().unwrap();
    check(
        &mut rig,
        move |beat| {
            nothing_new(beat);
            assert_eq!(owned(beat), None);
        },
        beat(1),
    );
    rig.sleep(BEAT);
    // After an error, the broker may have forgotten all of it.
    prepare(
        &mut rig,
        beat_error(ResponseError::CoordinatorLoadInProgress),
    );
    check(
        &mut rig,
        |beat| {
            assert_eq!(beat.subscribed_topic_names.as_ref().unwrap().len(), 2);
            assert_eq!(beat.rebalance_timeout_ms, REBALANCE.as_millis() as i32);
            assert_eq!(owned(beat), Some(vec![(id(1), vec![0])]));
        },
        beat(1),
    );
    rig.sleep(BEAT + BACKOFF * 2);
    // Another topic is news with the next one.
    subscribe(&mut rig, &["test1"]);
    check(
        &mut rig,
        |beat| assert_eq!(beat.subscribed_topic_names.as_ref().unwrap().len(), 1),
        beat(1),
    );
    rig.sleep(BEAT);
    assert!(rig.script.is_empty());
}

/// Java: ConsumerHeartbeatRequestManagerTest.testRegexInJoiningHeartbeat
/// Java: ConsumerHeartbeatRequestManagerTest.testRegexInHeartbeatLifecycle
#[test]
fn the_broker_matches_a_pattern() {
    let mut rig = Rig::new(modern(false), RebalanceProtocol::Eager);
    let subscriptions = &mut rig.core.subscriptions;
    subscriptions
        .subscribe_remote_pattern("t.*".into())
        .unwrap();
    rig.core.modern.subscription_updated = true;
    let regex = |beat: &ConsumerGroupHeartbeatRequest| {
        let regex = beat.subscribed_topic_regex.as_ref();
        regex.map(|r| r.to_string())
    };
    check(
        &mut rig,
        move |beat| assert_eq!(regex(beat).as_deref(), Some("t.*")),
        target(1, &[]),
    );
    prepare(&mut rig, beat(1));
    rig.poll().unwrap();
    // We do not know these topics.
    check(
        &mut rig,
        move |beat| assert_eq!(regex(beat), None),
        target(1, &[(9, &[0])]),
    );
    let names = BTreeMap::from([(id(9), "tea".to_string())]);
    // What we can do so far is nothing, and the broker hears that as well.
    prepare(&mut rig, beat(1));
    rig.prepare("Resolve", names);
    prepare(&mut rig, beat(1));
    rig.jump(BEAT);
    rig.poll().unwrap();
    assert_eq!(rig.assigned(), set([tp("tea", 0)]));
    assert_eq!(rig.core.interest(), Some(names_of(&["tea"])));
    // Another one, and then none.
    let subscriptions = &mut rig.core.subscriptions;
    subscriptions
        .subscribe_remote_pattern("te.*".into())
        .unwrap();
    check(
        &mut rig,
        move |beat| assert_eq!(regex(beat).as_deref(), Some("te.*")),
        beat(1),
    );
    rig.sleep(BEAT);
    assert!(rig.script.is_empty());
    rig.core.unsubscribe(rig.now);
    rig.serve();
    let Order::ModernHeartbeat(goodbye) = &rig.waiting.last().unwrap().order else {
        panic!()
    };
    assert_eq!(goodbye.member_epoch, -1);
    assert_eq!(regex(goodbye).as_deref(), Some(""));
    assert_eq!(goodbye.subscribed_topic_names, None);
    assert_eq!(owned(goodbye), Some(Vec::new()));
}

fn names_of(all: &[&str]) -> BTreeSet<String> {
    super::names(all)
}

/// Java: HeartbeatRequestStateTest.testUpdateHeartbeatIntervalMs
/// Java: ConsumerHeartbeatRequestManagerTest.testSuccessfulHeartbeatTiming
/// Java: ConsumerHeartbeatRequestManagerTest.testTimerNotDue, ConsumerHeartbeatRequestManagerTest.testHeartbeatOutsideInterval
/// Java: ConsumerHeartbeatRequestManagerTest.testHeartbeatNotSentIfAnotherOneInFlight
#[test]
fn the_broker_says_how_often() {
    let mut rig = joined(modern(false));
    rig.sleep(BEAT - BACKOFF);
    assert!(rig.sent.is_empty());
    rig.sleep(BACKOFF);
    assert_eq!(rig.in_flight("ModernHeartbeat"), 1);
    rig.sleep(BEAT * 5);
    assert_eq!(rig.in_flight("ModernHeartbeat"), 1);
    let slower = beat(1).with_heartbeat_interval_ms(5000);
    rig.respond("ModernHeartbeat", slower);
    rig.sleep(BEAT * 5 - BACKOFF);
    assert_eq!(rig.in_flight("ModernHeartbeat"), 0);
    rig.sleep(BACKOFF);
    assert_eq!(rig.in_flight("ModernHeartbeat"), 1);
}

/// Java: HeartbeatRequestStateTest.testCanSendRequestAndTimeToNextHeartbeatMs
/// Java: HeartbeatRequestStateTest.testResetTimer
/// Java: HeartbeatRequestStateTest.testUpdateHeartbeatIntervalMsWithSameInterval
#[test]
fn a_slow_reply_does_not_restart_the_interval() {
    let mut rig = joined(modern(false));
    // Equal minimum and maximum give an exact backoff even in the Java manager.
    rig.core.times.retry_backoff_max = BACKOFF;
    let tick = Duration::from_millis(1);
    rig.sleep(BEAT);
    for delay in [3 * BACKOFF, BEAT + 2 * BACKOFF] {
        let sent = rig.now;
        rig.sleep(delay);
        assert_eq!(rig.in_flight("ModernHeartbeat"), 1);
        rig.respond("ModernHeartbeat", beat(1));
        let due = (sent + BEAT).max(rig.now + BACKOFF);
        assert_eq!(rig.core.wake_at(rig.now), Some(due));
        rig.sleep(due - rig.now - tick);
        assert_eq!(rig.in_flight("ModernHeartbeat"), 0);
        rig.sleep(tick);
        assert_eq!(rig.in_flight("ModernHeartbeat"), 1);
    }
}

/// Java: HeartbeatRequestStateTest.testOnFailedAttempt
#[test]
fn a_failure_cancels_the_interval_but_not_the_retry_delay() {
    let mut rig = joined(modern(false));
    rig.core.times.retry_backoff_max = BACKOFF;
    rig.sleep(BEAT);
    rig.respond(
        "ModernHeartbeat",
        beat_error(ResponseError::CoordinatorLoadInProgress),
    );
    assert_eq!(rig.core.wake_at(rig.now), Some(rig.now + BACKOFF));
    rig.sleep(BACKOFF);
    assert_eq!(rig.sent, ["ModernHeartbeat", "ModernHeartbeat"]);
}

/// Java: ConsumerHeartbeatRequestManagerTest.testNetworkTimeout, ConsumerHeartbeatRequestManagerTest.testDisconnect
/// Java: ConsumerHeartbeatRequestManagerTest.testNoCoordinator
/// Java: ConsumerHeartbeatRequestManagerTest.testConsumerAcksReconciledAssignmentAfterAckLost
#[test]
fn a_lost_heartbeat_is_said_again() {
    let mut rig = rig(modern(false));
    prepare(&mut rig, target(1, &[(1, &[0])]));
    prepare(&mut rig, disconnected());
    rig.poll().unwrap();
    let lookup_count = |rig: &Rig| rig.sent.iter().filter(|s| **s == "FindCoordinator").count();
    assert_eq!(lookup_count(&rig), 1);
    check(
        &mut rig,
        |beat| assert_eq!(owned(beat), Some(vec![(id(1), vec![0])])),
        beat(1),
    );
    rig.sleep(BEAT);
    assert_eq!(lookup_count(&rig), 2);
    assert!(rig.script.is_empty());
    assert_eq!(rig.core.modern.member, Member::Stable);
}

#[test]
fn a_partial_assignment_can_resolve_before_the_reply() {
    let mut rig = rig(modern(false));
    prepare(&mut rig, target(1, &[(1, &[0]), (3, &[0])]));
    rig.poll().unwrap();
    assert_eq!(rig.in_flight("ModernHeartbeat"), 1);
    assert_eq!(rig.assigned(), set([tp("test1", 0)]));
    let names = BTreeMap::from([(id(3), "test3".to_string())]);
    rig.respond("Resolve", names);
    rig.poll().unwrap();
    assert_eq!(rig.assigned(), set([tp("test1", 0), tp("test3", 0)]));
    rig.respond("ModernHeartbeat", target(2, &[(1, &[0])]));
    rig.poll().unwrap();
    assert_eq!(rig.assigned(), set([tp("test1", 0)]));
    assert_eq!(rig.core.group_metadata().unwrap().generation, 2);
}

#[test]
fn a_disconnected_heartbeat_gets_one_full_retry() {
    let mut rig = rig(modern(false));
    prepare(&mut rig, target(3, &[]));
    prepare(&mut rig, disconnected());
    rig.poll().unwrap();
    check(
        &mut rig,
        |beat| {
            assert_eq!(beat.rebalance_timeout_ms, REBALANCE.as_millis() as i32);
            assert!(beat.subscribed_topic_names.is_some());
            assert_eq!(owned(beat), Some(vec![]));
        },
        target(3, &[]),
    );
    rig.sleep(2 * BACKOFF);
    // The failed request reaches the broker after the retry. Its answer is lost.
    let delta = |beat: &ConsumerGroupHeartbeatRequest| {
        assert_eq!(beat.rebalance_timeout_ms, -1);
        assert_eq!(beat.subscribed_topic_names, None);
        assert_eq!(owned(beat), None);
    };
    check(&mut rig, delta, beat(8));
    check(&mut rig, delta, beat(8));
    rig.sleep(2 * BEAT);
    assert!(rig.script.is_empty());
    assert!(rig.assigned().is_empty());
    assert_eq!(rig.core.modern.member, Member::Stable);
}

/// Java: ConsumerHeartbeatRequestManagerTest.testHeartbeatResponseOnErrorHandling
/// Java: ConsumerHeartbeatRequestManagerTest.testFailureOnFatalException
/// Java: ConsumerHeartbeatRequestManagerTest.testUnsupportedVersionFromBroker
/// Java: ConsumerHeartbeatRequestManagerTest.testUnsupportedVersionFromClient
/// Java: ConsumerHeartbeatRequestManagerTest.testHeartbeatResponseErrorNotifiedToGroupManagerAfterErrorPropagated
/// Java: ConsumerMembershipManagerTest.testTransitionToFatal
/// Java: ConsumerMembershipManagerTest.testTransitionToFailedWhenTryingToJoin
/// Java: ConsumerMembershipManagerTest.testFatalFailureWhenStateIsStable
#[test]
fn some_errors_end_the_membership() {
    let errors = [
        ResponseError::GroupAuthorizationFailed,
        ResponseError::InvalidRequest,
        ResponseError::GroupMaxSizeReached,
        ResponseError::UnsupportedAssignor,
        ResponseError::UnsupportedVersion,
        ResponseError::UnreleasedInstanceId,
        ResponseError::FencedInstanceId,
        ResponseError::InvalidRegularExpression,
        ResponseError::UnknownServerError,
        // A broker response is not a local timeout.
        ResponseError::RequestTimedOut,
        ResponseError::NetworkException,
    ];
    let answers = errors.map(|e| Outcome::from(beat_error(e)));
    let old = Error::UnsupportedVersion("ConsumerGroupHeartbeat".into());
    for answer in answers.into_iter().chain([old.into()]) {
        let mut rig = joined(modern(false));
        prepare(&mut rig, answer);
        rig.sleep(BEAT);
        assert_eq!(rig.core.modern.member, Member::Fatal);
        rig.sent.clear();
        // First what is lost, and then why. That does not change any more.
        for _ in 0..2 {
            assert!(rig.poll().is_err());
            assert_eq!(rig.told(), (0, 0, 1));
        }
        rig.sleep(REBALANCE);
        assert!(rig.sent.is_empty());
        assert!(rig.assigned().is_empty());
    }
}

/// Java: ConsumerMembershipManagerTest.testFatalFailureWhenStateIsUnjoined
#[test]
fn a_fatal_join_has_nothing_to_lose() {
    let mut rig = rig(modern(false));
    rig.poll().unwrap();
    assert_eq!(rig.core.modern.member, Member::Joining);
    let id = rig.core.modern.id.clone();
    rig.respond(
        "ModernHeartbeat",
        beat_error(ResponseError::GroupAuthorizationFailed),
    );
    assert!(rig.poll().is_err());
    assert_eq!(rig.core.modern.member, Member::Fatal);
    assert_eq!(rig.core.modern.id, id);
    assert_eq!(rig.core.modern.epoch, 0);
    assert!(rig.events.is_empty());
}

#[test]
fn some_errors_do_not() {
    for error in [
        ResponseError::NotCoordinator,
        ResponseError::CoordinatorNotAvailable,
        ResponseError::CoordinatorLoadInProgress,
        ResponseError::TopicAuthorizationFailed,
    ] {
        let mut rig = joined(modern(false));
        rig.core.times.retry_backoff_max = BACKOFF;
        prepare(&mut rig, beat_error(error));
        prepare(&mut rig, beat(1));
        rig.sleep(BEAT + BACKOFF);
        assert!(rig.script.is_empty(), "{error:?}");
        assert_eq!(rig.core.modern.member, Member::Stable);
        let lookup = matches!(
            error,
            ResponseError::NotCoordinator | ResponseError::CoordinatorNotAvailable
        );
        assert_eq!(rig.sent.contains(&"FindCoordinator"), lookup);
        // The application sees this one, and can go on.
        let seen = error == ResponseError::TopicAuthorizationFailed;
        assert_eq!(rig.poll().is_err(), seen);
        rig.poll().unwrap();
    }
}

/// Java: CoordinatorRequestManagerTest.testMarkCoordinatorUnknown
#[test]
fn rediscovery_waits_after_a_successful_lookup() {
    let mut rig = rig(modern(false));
    rig.poll().unwrap();
    for _ in 0..3 {
        rig.sent.clear();
        rig.respond("ModernHeartbeat", beat_error(ResponseError::NotCoordinator));
        assert!(!rig.core.is_coordinator_known());
        assert!(rig.sent.is_empty(), "{:?}", rig.sent);
        // The real backoff has 20% jitter about the minimum.
        let wait = rig.core.wake_at(rig.now).unwrap() - rig.now;
        assert!((BACKOFF * 4 / 5..=BACKOFF * 6 / 5).contains(&wait));
        let tick = Duration::from_millis(1);
        rig.sleep(wait - tick);
        assert!(rig.sent.is_empty(), "{:?}", rig.sent);
        rig.sleep(tick);
        assert_eq!(rig.sent, ["FindCoordinator", "ModernHeartbeat"]);
        assert!(rig.core.is_coordinator_known());
    }

    // Losing an older coordinator does not start a new backoff.
    rig.sleep(BACKOFF * 2);
    rig.sent.clear();
    rig.respond("ModernHeartbeat", beat_error(ResponseError::NotCoordinator));
    assert_eq!(rig.sent, ["FindCoordinator", "ModernHeartbeat"]);

    // A joining member retries as soon as the coordinator is known, even after a load error.
    rig.sent.clear();
    rig.respond(
        "ModernHeartbeat",
        beat_error(ResponseError::CoordinatorLoadInProgress),
    );
    assert_eq!(rig.sent, ["ModernHeartbeat"]);
}

#[test]
fn the_consumer_uses_poll_interval_jitter() {
    let mut rig = joined(modern(false));
    let mut waits = BTreeSet::new();
    rig.sleep(BEAT);
    // The seeded draws cover both ends. Ordinary 20% jitter would never extend this interval.
    let delay = 3 * BACKOFF;
    for _ in 0..16 {
        rig.sleep(delay);
        rig.respond("ModernHeartbeat", beat(1));
        let wait = rig.core.wake_at(rig.now).unwrap() - rig.now;
        waits.insert(wait);
        rig.sleep(wait);
        assert_eq!(rig.in_flight("ModernHeartbeat"), 1);
    }
    assert_eq!(waits, set([BEAT - delay, TIMES.retry_backoff_max]));
}

#[test]
fn a_failed_heartbeat_uses_poll_interval_jitter() {
    let mut rig = joined(modern(false));
    let mut waits = BTreeSet::new();
    rig.sleep(BEAT);
    for _ in 0..16 {
        rig.respond(
            "ModernHeartbeat",
            beat_error(ResponseError::CoordinatorLoadInProgress),
        );
        let wait = if rig.in_flight("ModernHeartbeat") == 0 {
            rig.core.wake_at(rig.now).unwrap() - rig.now
        } else {
            Duration::ZERO
        };
        waits.insert(wait);
        rig.sleep(wait);
        assert_eq!(rig.in_flight("ModernHeartbeat"), 1);
    }
    assert_eq!(waits, set([Duration::ZERO, TIMES.retry_backoff_max]));
}

#[test]
fn wrong_coordinators_do_not_raise_the_heartbeat_backoff() {
    // A jitter factor of one puts the first delay in [0, 2 * BACKOFF).
    let mut rig = joined(ConsumerConfig {
        max_poll_interval: Duration::from_millis(1),
        ..modern(false)
    });
    rig.core.in_poll = true;
    rig.sleep(BEAT);
    for _ in 0..8 {
        for _ in 0..3 {
            rig.respond("ModernHeartbeat", beat_error(ResponseError::NotCoordinator));
            rig.sleep(2 * BACKOFF);
            assert_eq!(rig.in_flight("ModernHeartbeat"), 1);
        }
        assert_eq!(rig.core.modern.member, Member::Stable);
        rig.respond(
            "ModernHeartbeat",
            beat_error(ResponseError::CoordinatorLoadInProgress),
        );
        if rig.in_flight("ModernHeartbeat") == 0 {
            let wait = rig.core.wake_at(rig.now).unwrap() - rig.now;
            assert!(wait < 2 * BACKOFF, "{wait:?}");
            rig.sleep(wait);
        }
        assert_eq!(rig.in_flight("ModernHeartbeat"), 1);
    }
}

#[test]
fn joining_does_not_wait_for_backoff() {
    let mut rig = rig(modern(false));
    rig.core.times.retry_backoff_max = BACKOFF;
    prepare(
        &mut rig,
        beat_error(ResponseError::CoordinatorLoadInProgress),
    );
    // An epoch without an assignment still leaves the member joining.
    prepare(&mut rig, beat(1));
    check(
        &mut rig,
        |beat| assert_eq!(beat.member_epoch, 1),
        target(1, &[]),
    );
    rig.poll().unwrap();
    assert!(rig.script.is_empty());
    assert_eq!(rig.core.modern.member, Member::Stable);
    // The acknowledgment also bypasses the success backoff, but it is the only one in flight.
    assert_eq!(rig.in_flight("ModernHeartbeat"), 1);
    assert_eq!(
        rig.sent.iter().filter(|s| **s == "ModernHeartbeat").count(),
        4
    );
}

/// Java: ConsumerMembershipManagerTest.testMemberJoiningTransitionsToStableWhenReceivingEmptyAssignment
/// Java: ConsumerMembershipManagerTest.testMemberJoiningCallsRebalanceListenerWhenReceivingEmptyAssignment
#[test]
fn nothing_is_an_assignment_as_well() {
    let mut rig = rig(modern(false));
    prepare(&mut rig, target(1, &[]));
    prepare(&mut rig, beat(1));
    rig.poll().unwrap();
    assert_eq!(rig.events, [Event::Assigned(vec![])]);
    assert_eq!(rig.core.modern.member, Member::Stable);
    assert!(rig.script.is_empty());
}

/// Java: ConsumerMembershipManagerTest.testReconcileNewPartitionsAssignedWhenNoPartitionOwned
/// Java: ConsumerMembershipManagerTest.testReconcileNewPartitionsAssignedWhenOtherPartitionsOwned
/// Java: ConsumerMembershipManagerTest.testReconcileNewPartitionsAssignedAndRevoked
/// Java: ConsumerMembershipManagerTest.testReconcilePartitionsRevokedNoAutoCommitNoCallbacks
/// Java: ConsumerMembershipManagerTest.testListenerCallbacksBasic
/// Java: ConsumerMembershipManagerTest.testAddedPartitionsTemporarilyDisabledAwaitingOnPartitionsAssignedCallback
/// Java: ConsumerMembershipManagerTest.testTransitionToReconcilingIfEmptyAssignmentReceived
#[test]
fn from_one_assignment_to_the_next() {
    let mut rig = joined(modern(false));
    rig.seek(&tp("test1", 0), 5);
    rig.seek(&tp("test1", 1), 5);
    prepare(&mut rig, target(2, &[(1, &[1]), (2, &[0])]));
    rig.sleep(BEAT);
    // The application does not ask, so everything stays as it is.
    assert_eq!(rig.core.modern.member, Member::Reconciling);
    assert_eq!(rig.assigned(), set([tp("test1", 0), tp("test1", 1)]));

    rig.core.begin_poll(rig.now).unwrap();
    let event = rig.core.take_event().unwrap().unwrap();
    assert_eq!(event, Event::Revoked(vec![tp("test1", 0)]));
    // It can still commit it, but gets nothing new from it. The other one goes on.
    assert!(rig.assigned().contains(&tp("test1", 0)));
    assert!(!rig.core.subscriptions.is_fetchable(&tp("test1", 0)));
    assert!(rig.core.subscriptions.is_fetchable(&tp("test1", 1)));
    assert_eq!(rig.in_flight("ModernHeartbeat"), 0);

    rig.core.begin_poll(rig.now).unwrap();
    let event = rig.core.take_event().unwrap().unwrap();
    assert_eq!(event, Event::Assigned(vec![tp("test2", 0)]));
    assert_eq!(rig.assigned(), set([tp("test1", 1), tp("test2", 0)]));
    rig.seek(&tp("test2", 0), 7);
    assert!(!rig.core.subscriptions.is_fetchable(&tp("test2", 0)));
    rig.serve();
    assert_eq!(rig.in_flight("ModernHeartbeat"), 0);

    // Only now the broker hears of it, and at once.
    check(
        &mut rig,
        |beat| {
            assert_eq!(beat.member_epoch, 2);
            let expected = vec![(id(1), vec![1]), (id(2), vec![0])];
            assert_eq!(owned(beat), Some(expected));
        },
        beat(2),
    );
    rig.poll().unwrap();
    assert!(rig.script.is_empty());
    assert!(rig.core.subscriptions.is_fetchable(&tp("test2", 0)));
    assert_eq!(rig.core.modern.member, Member::Stable);

    // And then nothing at all.
    next(&mut rig, target(3, &[]));
    let all = vec![tp("test1", 1), tp("test2", 0)];
    assert_eq!(rig.events, [Event::Revoked(all), Event::Assigned(vec![])]);
    assert!(rig.assigned().is_empty());
}

/// Java: ConsumerMembershipManagerTest.testReconciliationSkippedWhenSameAssignmentReceived
#[test]
fn the_same_assignment_again() {
    let mut rig = joined(modern(false));
    next(&mut rig, target(1, &[(1, &[0, 1])]));
    assert!(rig.events.is_empty());
    assert_eq!(rig.core.modern.member, Member::Stable);
    assert_eq!(rig.in_flight("ModernHeartbeat"), 0);
}

/// The broker has changed its mind twice. That it is the same in the end has to be acknowledged.
#[test]
fn there_and_back() {
    let mut rig = joined(modern(false));
    busy(&mut rig);
    prepare(&mut rig, target(2, &[(1, &[0])]));
    rig.sleep(BEAT);
    prepare(&mut rig, target(3, &[(1, &[0, 1])]));
    rig.sleep(BEAT);
    check(
        &mut rig,
        |beat| assert_eq!(owned(beat), Some(vec![(id(1), vec![0, 1])])),
        beat(3),
    );
    rig.poll().unwrap();
    assert!(rig.script.is_empty());
    assert!(rig.events.is_empty());
}

/// Java: ConsumerMembershipManagerTest.testDelayedReconciliationResultAppliedWhenTargetChangedWithNewAssignment
#[test]
fn the_target_changes_on_the_way() {
    let mut rig = joined(modern(false));
    prepare(&mut rig, target(2, &[(1, &[0])]));
    rig.sleep(BEAT);
    rig.core.begin_poll(rig.now).unwrap();
    let event = rig.core.take_event().unwrap().unwrap();
    assert_eq!(event, Event::Revoked(vec![tp("test1", 1)]));
    // While the application gives it up, there is something newer. First the old one is finished.
    prepare(&mut rig, target(3, &[(1, &[0]), (2, &[1])]));
    rig.sleep(BEAT);
    check(
        &mut rig,
        |beat| assert_eq!(owned(beat), Some(vec![(id(1), vec![0])])),
        beat(3),
    );
    check(
        &mut rig,
        |beat| assert_eq!(owned(beat), Some(vec![(id(1), vec![0]), (id(2), vec![1])])),
        beat(3),
    );
    rig.poll().unwrap();
    assert!(rig.script.is_empty());
    let expected = [
        Event::Assigned(vec![]),
        Event::Assigned(vec![tp("test2", 1)]),
    ];
    assert_eq!(rig.events, expected);
    assert_eq!(rig.core.modern.member, Member::Stable);
}

/// Java: ConsumerMembershipManagerTest.testDelayedReconciliationResultAppliedWhenTargetChangedWithMetadataUpdate
#[test]
fn a_name_arriving_during_revocation_is_used_after_the_ack() {
    let mut rig = joined(modern(true));
    rig.seek(&tp("test1", 0), 5);
    next(&mut rig, target(2, &[(3, &[1, 2])]));
    assert_eq!(rig.in_flight("Commit"), 1);
    rig.respond("Resolve", BTreeMap::from([(id(3), "test3".to_string())]));
    rig.poll().unwrap();
    assert!(rig.events.is_empty());
    assert_eq!(rig.assigned(), set([tp("test1", 0), tp("test1", 1)]));
    check(
        &mut rig,
        |beat| assert_eq!(owned(beat), Some(vec![])),
        beat(2),
    );
    check(
        &mut rig,
        |beat| assert_eq!(owned(beat), Some(vec![(id(3), vec![1, 2])])),
        beat(2),
    );
    rig.respond("Commit", commit_response(&tp("test1", 0), None));
    rig.poll().unwrap();
    assert!(rig.script.is_empty());
    assert_eq!(
        rig.events,
        [
            Event::Revoked(vec![tp("test1", 0), tp("test1", 1)]),
            Event::Assigned(vec![]),
            Event::Assigned(vec![tp("test3", 1), tp("test3", 2)]),
        ]
    );
    assert_eq!(rig.core.modern.member, Member::Stable);
}

/// Java: ConsumerMembershipManagerTest.testDelayedMetadataUsedToCompleteAssignment
/// Java: ConsumerMembershipManagerTest.testMetadataUpdatesReconcilesUnresolvedAssignments
/// Java: ConsumerMembershipManagerTest.testMetadataUpdatesRequestsAnotherUpdateIfNeeded
/// Java: ConsumerMembershipManagerTest.testUnresolvedTargetAssignmentIsReconciledWhenMetadataReceived
/// Java: ConsumerMembershipManagerTest.testMemberKeepsUnresolvedAssignmentWaitingForMetadataUntilResolved
/// Java: ConsumerMembershipManagerTest.testReconcilingWhenReceivingAssignmentFoundInMetadata
#[test]
fn topics_that_the_broker_knows_before_we_do() {
    let mut rig = joined(modern(false));
    busy(&mut rig);
    prepare(&mut rig, target(2, &[(1, &[0, 1]), (3, &[0]), (4, &[0])]));
    rig.sleep(BEAT);
    // One of them can be found.
    let names = |all: &[(u128, &str)]| -> BTreeMap<Uuid, String> {
        all.iter()
            .map(|(n, name)| (id(*n), name.to_string()))
            .collect()
    };
    // The broker hears first that we have got this far.
    prepare(&mut rig, beat(2));
    rig.prepare("Resolve", names(&[(3, "test3")]));
    check(
        &mut rig,
        |beat| {
            assert_eq!(
                owned(beat),
                Some(vec![(id(1), vec![0, 1]), (id(3), vec![0])])
            )
        },
        beat(2),
    );
    rig.poll().unwrap();
    assert!(rig.script.is_empty());
    assert_eq!(rig.events, [Event::Assigned(vec![tp("test3", 0)])]);
    // We are not where we should be, and go on asking.
    assert_eq!(rig.core.modern.member, Member::Reconciling);
    rig.prepare("Resolve", Error::Closed);
    prepare(&mut rig, beat(2));
    rig.sleep(BEAT);
    rig.prepare("Resolve", names(&[(4, "test4")]));
    prepare(&mut rig, beat(2));
    rig.jump(BACKOFF * 2);
    rig.poll().unwrap();
    assert_eq!(
        rig.events.last(),
        Some(&Event::Assigned(vec![tp("test4", 0)]))
    );
    assert_eq!(rig.core.modern.member, Member::Stable);
}

/// Java: ConsumerMembershipManagerTest.testNewAssignmentReplacesPreviousOneWaitingOnMetadata
/// Java: ConsumerMembershipManagerTest.testNewEmptyAssignmentReplacesPreviousOneWaitingOnMetadata
/// Java: ConsumerMembershipManagerTest.testNewAssignmentNotInMetadataReplacesPreviousOneWaitingOnMetadata
#[test]
fn nobody_waits_for_a_topic_that_is_not_wanted_any_more() {
    let mut rig = joined(modern(false));
    prepare(&mut rig, target(2, &[(1, &[0, 1]), (9, &[0])]));
    rig.sleep(BEAT);
    rig.poll().unwrap();
    assert_eq!(rig.core.modern.member, Member::Reconciling);
    prepare(&mut rig, target(3, &[(1, &[0, 1]), (2, &[0])]));
    rig.sleep(BEAT);
    prepare(&mut rig, beat(3));
    rig.poll().unwrap();
    assert_eq!(rig.core.modern.member, Member::Stable);
    assert_eq!(rig.events, [Event::Assigned(vec![tp("test2", 0)])]);
}

/// Java: ConsumerMembershipManagerTest.testRevokePartitionsUsesTopicNamesLocalCacheWhenMetadataNotAvailable
#[test]
fn names_are_remembered() {
    let mut rig = joined(modern(false));
    rig.core.on_topics(Topics::default());
    next(&mut rig, target(2, &[(1, &[1])]));
    assert_eq!(rig.events[0], Event::Revoked(vec![tp("test1", 0)]));
    assert_eq!(rig.assigned(), set([tp("test1", 1)]));
}

/// Java: ConsumerMembershipManagerTest.testReconcilePartitionsRevokedWithSuccessfulAutoCommitNoCallbacks
/// Java: ConsumerMembershipManagerTest.testReconcilePartitionsRevokedWithFailedAutoCommitCompletesRevocationAnyway
/// Java: CommitRequestManagerTest.testAutoCommitSyncBeforeRevocationRetriesOnRetriableAndStaleEpoch
/// Java: ConsumerMembershipManagerTest.testPollMustCallsMaybeReconcileWithFalse
#[test]
fn auto_commit_happens_before_partitions_go() {
    for (error, again) in [
        (None, false),
        (Some(ResponseError::CoordinatorLoadInProgress), true),
        (Some(ResponseError::StaleMemberEpoch), true),
        (Some(ResponseError::UnknownTopicOrPartition), false),
        (Some(ResponseError::UnknownMemberId), false),
    ] {
        let mut rig = joined(modern(true));
        rig.seek(&tp("test1", 0), 5);
        rig.seek(&tp("test1", 1), 6);
        prepare(&mut rig, target(2, &[(1, &[1])]));
        rig.core.polling = false;
        rig.sleep(BEAT);
        assert!(!rig.sent.contains(&"Commit"));
        let commit = |order: &Order| {
            let Order::Commit(commit) = order else {
                unreachable!()
            };
            assert_eq!(commit.generation_id_or_member_epoch, 2);
            assert_eq!(commit.topics[0].partitions.len(), 2);
        };
        rig.check("Commit", commit, commit_response(&tp("test1", 0), error));
        rig.poll().unwrap();
        if again {
            assert!(rig.events.is_empty());
            rig.prepare("Commit", commit_response(&tp("test1", 0), None));
            rig.jump(BACKOFF * 2);
            rig.poll().unwrap();
        }
        assert!(rig.script.is_empty());
        assert_eq!(
            rig.events[0],
            Event::Revoked(vec![tp("test1", 0)]),
            "{error:?}"
        );
        assert_eq!(rig.assigned(), set([tp("test1", 1)]));
    }
}

/// Java: ConsumerMembershipManagerTest.testFencingWhenStateIsStable
/// Java: ConsumerMembershipManagerTest.testMemberIdAndEpochResetOnFencedMembers
/// Java: ConsumerMembershipManagerTest.testSameAssignmentReconciledAgainWhenFenced
/// Java: ConsumerMembershipManagerTest.testOnPartitionsLostNoError
/// Java: ConsumerHeartbeatRequestManagerTest.testFencedMemberStopHeartbeatUntilItReleasesAssignmentToRejoin
#[test]
fn who_is_thrown_out_joins_again_with_nothing() {
    for error in [
        ResponseError::FencedMemberEpoch,
        ResponseError::UnknownMemberId,
    ] {
        let mut rig = joined(modern(false));
        let id_before = rig.core.modern.id.clone();
        prepare(&mut rig, beat_error(error));
        rig.sleep(BEAT * 3);
        assert_eq!(rig.sent, ["ModernHeartbeat"]);
        assert_eq!(rig.core.modern.member, Member::Fenced);
        assert_eq!(rig.core.modern.epoch, 0);
        check(
            &mut rig,
            move |beat| {
                assert_eq!(beat.member_epoch, 0);
                assert_eq!(beat.member_id.as_str(), id_before);
                assert_eq!(owned(beat), Some(vec![]));
            },
            target(7, &[(1, &[0, 1])]),
        );
        prepare(&mut rig, beat(7));
        rig.poll().unwrap();
        let both = vec![tp("test1", 0), tp("test1", 1)];
        assert_eq!(
            rig.events,
            [Event::Lost(both.clone()), Event::Assigned(both)]
        );
        assert_eq!(rig.core.modern.member, Member::Stable);
        assert_eq!(rig.core.modern.epoch, 7);
    }
}

/// Java: ConsumerMembershipManagerTest.testFencedWhenAssignmentEmpty
#[test]
fn who_has_nothing_joins_again_at_once() {
    let mut rig = rig(modern(false));
    prepare(&mut rig, beat(1));
    rig.poll().unwrap();
    prepare(&mut rig, beat_error(ResponseError::FencedMemberEpoch));
    prepare(&mut rig, beat(2));
    rig.sleep(BEAT);
    assert!(rig.script.is_empty());
    assert!(rig.events.is_empty());
}

/// Java: ConsumerMembershipManagerTest.testFencingWhenStateIsReconciling
/// Java: ConsumerMembershipManagerTest.testDelayedReconciliationResultDiscardedIfMemberNotInReconcilingStateAnymore
/// Java: ConsumerMembershipManagerTest.testDelayedReconciliationResultDiscardedAfterPartitionsRevokedCallbackIfMemberRejoins
/// Java: ConsumerMembershipManagerTest.testDelayedReconciliationResultDiscardedAfterPartitionsAssignedCallbackIfMemberRejoins
#[test]
fn thrown_out_while_the_application_is_busy_with_an_event() {
    for assigned in [false, true] {
        let mut rig = joined(modern(false));
        prepare(&mut rig, target(2, &[(1, &[0]), (2, &[0])]));
        rig.sleep(BEAT);
        for _ in 0..=assigned as usize {
            rig.core.begin_poll(rig.now).unwrap();
            rig.core.take_event().unwrap().unwrap();
        }
        match assigned {
            true => assert!(matches!(rig.core.modern.step, Step::Assigning(_))),
            false => assert!(matches!(rig.core.modern.step, Step::Revoking(_))),
        }
        prepare(&mut rig, beat_error(ResponseError::FencedMemberEpoch));
        rig.sleep(BEAT);
        prepare(&mut rig, target(5, &[(2, &[1])]));
        prepare(&mut rig, beat(5));
        rig.poll().unwrap();
        assert!(rig.script.is_empty());
        let lost = match assigned {
            // The application knows of the first one only, but Java would name both, and so do we: it has had the event.
            true => vec![tp("test1", 0), tp("test2", 0)],
            false => vec![tp("test1", 0), tp("test1", 1)],
        };
        assert_eq!(
            rig.events,
            [Event::Lost(lost), Event::Assigned(vec![tp("test2", 1)])]
        );
        assert_eq!(rig.assigned(), set([tp("test2", 1)]));
        assert_eq!(rig.core.modern.member, Member::Stable);
    }
}

/// Java: ConsumerMembershipManagerTest.testDelayedReconciliationResultDiscardedAfterCommitIfMemberRejoins
#[test]
fn thrown_out_during_the_commit() {
    let mut rig = joined(modern(true));
    rig.seek(&tp("test1", 0), 5);
    prepare(&mut rig, target(2, &[(1, &[1])]));
    rig.sleep(BEAT);
    rig.poll().unwrap();
    assert_eq!(rig.in_flight("Commit"), 1);
    prepare(&mut rig, beat_error(ResponseError::FencedMemberEpoch));
    rig.sleep(BEAT);
    rig.respond("Commit", commit_response(&tp("test1", 0), None));
    prepare(&mut rig, beat(3));
    rig.poll().unwrap();
    let both = vec![tp("test1", 0), tp("test1", 1)];
    assert_eq!(rig.events, [Event::Lost(both)]);
}

/// Java: ConsumerHeartbeatRequestManagerTest.testPollTimerExpiration
/// Java: ConsumerMembershipManagerTest.testStaleMemberDoesNotSendHeartbeatAndAllowsTransitionToJoiningToRecover
/// Java: ConsumerMembershipManagerTest.testStaleMemberRejoinsWhenTimerResetsNoCallbacks
/// Java: ConsumerMembershipManagerTest.testStaleMemberWaitsForCallbackToRejoinWhenTimerReset
/// Java: ConsumerMembershipManagerTest.testTransitionToLeavingWhileStableDueToStaleMember
#[test]
fn an_application_that_does_not_come_back() {
    for instance in [None, Some("instance")] {
        let mut rig = joined(ConsumerConfig {
            group_instance_id: instance.map(Into::into),
            ..modern(false)
        });
        for _ in 1..REBALANCE.as_secs() {
            prepare(&mut rig, beat(1));
        }
        let epoch = if instance.is_some() { -2 } else { -1 };
        check(
            &mut rig,
            move |beat| assert_eq!(beat.member_epoch, epoch),
            beat(epoch),
        );
        rig.sleep(REBALANCE);
        assert!(rig.script.is_empty());
        assert_eq!(rig.core.modern.member, Member::Stale);
        rig.sleep(REBALANCE);
        assert_eq!(rig.in_flight("ModernHeartbeat"), 0);
        check(&mut rig, |beat| assert_eq!(beat.member_epoch, 0), beat(9));
        rig.poll().unwrap();
        assert!(rig.script.is_empty());
        assert_eq!(rig.told(), (0, 0, 1));
        assert_eq!(rig.core.modern.epoch, 9);
    }
}

/// Java: ConsumerMembershipManagerTest.testLeaveGroupEpoch, ConsumerMembershipManagerTest.testLeaveGroupEpochOnClose
/// Java: ConsumerMembershipManagerTest.testLeaveGroupWhenStateIsStable
/// Java: ConsumerMembershipManagerTest.testLeaveGroupWhenMemberOwnsAssignment
/// Java: ConsumerHeartbeatRequestManagerTest.testPollOnLeaving
/// Java: ConsumerHeartbeatRequestManagerTest.testPollOnCloseGeneratesRequestIfNeeded
/// Java: ConsumerHeartbeatRequestManagerTest.testSendingLeaveGroupHeartbeatWhenPreviousOneInFlight
#[test]
fn saying_goodbye() {
    for (instance, how, epoch) in [
        (None, LeaveGroup::Default, Some(-1)),
        (None, LeaveGroup::Always, Some(-1)),
        (None, LeaveGroup::Never, None),
        (Some("instance"), LeaveGroup::Default, Some(-2)),
        (Some("instance"), LeaveGroup::Always, Some(-1)),
        (Some("instance"), LeaveGroup::Never, Some(-2)),
    ] {
        let mut rig = joined(ConsumerConfig {
            group_instance_id: instance.map(Into::into),
            ..modern(false)
        });
        // Only a dynamic REMAIN_IN_GROUP waits for the pending heartbeat.
        rig.sleep(BEAT);
        assert_eq!(rig.in_flight("ModernHeartbeat"), 1);
        rig.core.close(how, rig.now + BEAT, rig.now);
        rig.serve();
        assert_eq!(
            rig.in_flight("ModernHeartbeat"),
            1 + epoch.is_some() as usize
        );
        if let Some(epoch) = epoch {
            let Order::ModernHeartbeat(goodbye) = &rig.waiting.last().unwrap().order else {
                panic!()
            };
            assert_eq!(goodbye.member_epoch, epoch);
            assert_eq!(goodbye.subscribed_topic_names, Some(Vec::new()));
            assert_eq!(owned(goodbye), Some(Vec::new()));
            assert_eq!(goodbye.rebalance_timeout_ms, -1);
            assert!(!rig.core.is_closed(rig.now));
            let goodbye = rig.waiting.pop().unwrap();
            rig.core
                .answer(goodbye.id, rig.now, Outcome::from(beat(epoch)).0);
        }
        if how == LeaveGroup::Never && instance.is_none() {
            assert!(!rig.core.is_closed(rig.now));
            rig.respond("ModernHeartbeat", beat(1));
            let Order::ModernHeartbeat(goodbye) = &rig.waiting.last().unwrap().order else {
                panic!()
            };
            assert_eq!(goodbye.member_epoch, -1);
            rig.respond("ModernHeartbeat", beat(-1));
            assert!(rig.core.is_closed(rig.now));
            continue;
        }
        assert!(rig.core.is_closed(rig.now));
        // The answer to the first one comes later and does nothing.
        rig.respond("ModernHeartbeat", target(8, &[(2, &[0])]));
        assert_eq!(rig.core.modern.member, Member::Unsubscribed);
    }
}

#[test]
fn dynamic_remain_observes_the_close_budget() {
    let mut rig = joined(modern(false));
    rig.core.close(LeaveGroup::Never, rig.now + BEAT, rig.now);
    rig.serve();
    let Order::ModernHeartbeat(goodbye) = &rig.waiting.last().unwrap().order else {
        panic!()
    };
    assert_eq!(goodbye.member_epoch, -1);
    assert!(!rig.core.is_closed(rig.now));
    rig.respond("ModernHeartbeat", beat(-1));
    assert!(rig.core.is_closed(rig.now));

    let mut rig = joined(modern(false));
    rig.sleep(BEAT);
    rig.core.close(LeaveGroup::Never, rig.now + BEAT, rig.now);
    rig.serve();
    assert_eq!(rig.in_flight("ModernHeartbeat"), 1);
    assert!(!rig.core.is_closed(rig.now));
    rig.sleep(BEAT);
    assert!(rig.core.is_closed(rig.now));
    assert_eq!(rig.sent, ["ModernHeartbeat"]);
}

#[test]
fn close_precedes_a_due_heartbeat() {
    let mut rig = joined(modern(false));
    rig.jump(BEAT);
    rig.core.close(LeaveGroup::Never, rig.now + BEAT, rig.now);
    rig.serve();
    assert_eq!(rig.sent, ["ModernHeartbeat"]);
    let Order::ModernHeartbeat(goodbye) = &rig.waiting.last().unwrap().order else {
        panic!()
    };
    assert_eq!(goodbye.member_epoch, -1);
    rig.respond("ModernHeartbeat", beat(-1));
    assert!(rig.core.is_closed(rig.now));
}

#[test]
fn leaving_during_join() {
    let mut rig = rig(ConsumerConfig {
        client_rack: Some("rack-a".into()),
        group_remote_assignor: Some("uniform".into()),
        ..modern(false)
    });
    rig.poll().unwrap();
    assert_eq!(rig.core.modern.member, Member::Joining);
    assert_eq!(rig.in_flight("ModernHeartbeat"), 1);
    rig.core.close(LeaveGroup::Default, rig.now + BEAT, rig.now);
    rig.serve();
    assert_eq!(rig.in_flight("ModernHeartbeat"), 2);
    let Order::ModernHeartbeat(goodbye) = &rig.waiting.last().unwrap().order else {
        panic!()
    };
    assert_eq!(goodbye.member_epoch, -1);
    assert_eq!(goodbye.rack_id, None);
    assert_eq!(goodbye.server_assignor, None);
    assert_eq!(goodbye.rebalance_timeout_ms, -1);
}

/// A new grant of the same partition after a poll timeout is not a continuation (441168).
#[test]
fn poll_expiry_resets_an_uncommitted_partition() {
    let mut rig = rig(modern(false));
    prepare(&mut rig, target(1, &[(1, &[0])]));
    prepare(&mut rig, beat(1));
    rig.poll().unwrap();
    let part = t1p();
    rig.respond("FetchOffsets", offsets_response(&part, None, (-1).into()));
    rig.poll().unwrap();
    let start = Position {
        offset: 5,
        epoch: None,
    };
    rig.respond("ListOffsets", BTreeMap::from([(part.clone(), start)]));
    assert_eq!(rig.position(&part), Some(5));
    rig.core
        .subscriptions
        .advance(
            &part,
            Position {
                offset: 17,
                epoch: None,
            },
        )
        .unwrap();
    busy(&mut rig);
    check(&mut rig, |beat| assert_eq!(beat.member_epoch, -1), beat(-1));
    rig.jump(REBALANCE);
    rig.sleep(Duration::ZERO);
    assert_eq!(rig.core.modern.member, Member::Stale);
    check(
        &mut rig,
        |beat| assert_eq!(beat.member_epoch, 0),
        target(3, &[(1, &[0])]),
    );
    prepare(&mut rig, beat(3));
    rig.poll().unwrap();
    assert_eq!(rig.told(), (2, 0, 1));
    assert_eq!(rig.position(&part), None);
    rig.respond("FetchOffsets", offsets_response(&part, None, (-1).into()));
    rig.check(
        "ListOffsets",
        |order| {
            let Order::Reset(_, asked) = order else {
                panic!("expected reset")
            };
            assert_eq!(*asked, BTreeMap::from([(t1p(), OffsetReset::Earliest)]));
        },
        BTreeMap::from([(part.clone(), start)]),
    );
    rig.poll().unwrap();
    assert!(rig.script.is_empty());
    assert_eq!(rig.position(&part), Some(5));
    assert!(!rig.sent.contains(&"Commit"));
}

#[test]
fn poll_expiry_keeps_the_subscription() {
    let mut rig = joined(modern(false));
    busy(&mut rig);
    rig.jump(REBALANCE);
    rig.sleep(Duration::ZERO);
    let Order::ModernHeartbeat(goodbye) = &rig.waiting.last().unwrap().order else {
        panic!()
    };
    assert_eq!(goodbye.member_epoch, -1);
    assert_eq!(goodbye.subscribed_topic_names, None);
    assert_eq!(owned(goodbye), Some(Vec::new()));
    assert_eq!(rig.assigned().len(), 2);
}

/// Java: ConsumerMembershipManagerTest.testOnSubscriptionUpdatedTransitionsToJoiningOnPollIfNotInGroup
/// Java: ConsumerMembershipManagerTest.testOnSubscriptionUpdatedDoesNotTransitionToJoiningIfInGroup
/// Java: ConsumerMembershipManagerTest.testIgnoreHeartbeatResponseWhenNotInGroup
/// Java: ConsumerHeartbeatRequestManagerTest.testSkippingHeartbeat
#[test]
fn joining_begins_with_the_first_question_for_records() {
    let mut rig = rig(modern(false));
    rig.sleep(BEAT);
    assert!(rig.sent.is_empty());
    prepare(&mut rig, beat(1));
    rig.poll().unwrap();
    assert_eq!(rig.core.modern.epoch, 1);
    subscribe(&mut rig, &["test1"]);
    rig.poll().unwrap();
    assert_eq!(rig.core.modern.epoch, 1);
    // Unsubscribing and subscribing again.
    assert_eq!(rig.core.drop_partitions(), None);
    rig.core.leave(LeaveGroup::Default, "");
    rig.core.subscriptions.unsubscribe();
    assert_eq!(rig.core.modern.member, Member::Unsubscribed);
    subscribe(&mut rig, &["test1"]);
    // No assignment came with epoch 1, so a second join is still outstanding. Its grant is stale.
    check(
        &mut rig,
        |beat| assert_eq!(beat.member_epoch, 1),
        target(2, &[(1, &[0])]),
    );
    check(&mut rig, |beat| assert_eq!(beat.member_epoch, -1), beat(-1));
    check(&mut rig, |beat| assert_eq!(beat.member_epoch, 0), beat(1));
    rig.poll().unwrap();
    assert!(rig.script.is_empty());
    assert!(rig.assigned().is_empty());
    assert_eq!(rig.core.modern.epoch, 1);
}

/// Java: CommitRequestManagerTest.testLastEpochSentOnCommit
/// Java: CommitRequestManagerTest.testCommitSyncFailsWithCommitFailedExceptionIfUnknownMemberId
/// Java: CommitRequestManagerTest.testCommitSyncFailsWithCommitFailedExceptionOnStaleMemberEpoch
#[test]
fn commits_carry_the_epoch() {
    let mut rig = joined(modern(false));
    let member = rig.core.modern.id.clone();
    let commit = move |order: &Order| {
        let Order::Commit(commit) = order else {
            unreachable!()
        };
        assert_eq!(commit.generation_id_or_member_epoch, 1);
        assert_eq!(commit.member_id.as_str(), member);
    };
    rig.check("Commit", commit, commit_response(&t1p(), None));
    rig.commit_for(offset(t1p(), 1), LONG).unwrap().unwrap();
    for error in [
        ResponseError::UnknownMemberId,
        ResponseError::StaleMemberEpoch,
    ] {
        rig.prepare("Commit", commit_response(&t1p(), Some(error)));
        let result = rig.commit_for(offset(t1p(), 1), LONG).unwrap();
        let failed = matches!(result, Err(Error::Consumer(ConsumerError::CommitFailed(_))));
        assert!(failed, "{result:?}");
    }
    // The heartbeats find out what that means.
    assert_eq!(rig.core.modern.member, Member::Stable);
}

/// Java: CommitRequestManagerTest.testSyncOffsetFetchFailsWithStaleEpochAndRetriesWithNewEpoch
/// Java: CommitRequestManagerTest.testSyncOffsetFetchFailsWithStaleEpochAndNotRetriedIfMemberNotInGroupAnymore
#[test]
fn questions_for_offsets_carry_the_epoch() {
    let mut rig = joined(modern(false));
    let with_epoch = |expected: i32| {
        move |order: &Order| {
            let Order::FetchOffsets(request) = order else {
                unreachable!()
            };
            assert_eq!(request.groups[0].member_epoch, expected);
        }
    };
    rig.waiting.clear();
    let stale = offsets_error(ResponseError::StaleMemberEpoch);
    rig.check("FetchOffsets", with_epoch(1), stale.clone());
    let (tx, rx) = oneshot::channel();
    rig.core
        .committed(set([t1p()]), Asker::Application(tx), rig.now);
    rig.serve();
    rig.core.modern.epoch = 2;
    rig.check(
        "FetchOffsets",
        with_epoch(2),
        offsets_response(&t1p(), None, 3.into()),
    );
    let found = rig.wait(rx, LONG).unwrap().unwrap();
    assert_eq!(found[&t1p()], Some(3.into()));
    rig.core.modern.epoch = 0;
    rig.prepare("FetchOffsets", stale);
    let error = rig.committed(&[t1p()], LONG).unwrap().unwrap_err();
    assert_eq!(error.code(), Some(ResponseError::StaleMemberEpoch));
}

/// Java: ConsumerMembershipManagerTest.testFencingWhenStateIsLeaving
/// Java: ConsumerMembershipManagerTest.testFatalFailureWhenStateIsLeaving
/// Java: ConsumerMembershipManagerTest.testHeartbeatFailedResponseWhenLeavingGroupCompletesLeave
/// Java: ConsumerMembershipManagerTest.testHeartbeatSuccessfulResponseWhenLeavingGroupCompletesLeave
/// Java: ConsumerMembershipManagerTest.testIgnoreLeaveResponseWhenNotLeavingGroup
/// Java: ConsumerHeartbeatRequestManagerTest.testPollTimerExpirationShouldNotMarkMemberStaleIfMemberAlreadyLeaving
#[test]
fn whatever_comes_after_a_goodbye() {
    let answers: [Outcome; 4] = [
        beat(-1).into(),
        beat_error(ResponseError::UnknownMemberId).into(),
        beat_error(ResponseError::GroupAuthorizationFailed).into(),
        disconnected().into(),
    ];
    for answer in answers {
        let mut rig = joined(modern(false));
        assert!(matches!(
            rig.core.unsubscribe(rig.now),
            Some(Event::Revoked(_))
        ));
        rig.serve();
        rig.sleep(REBALANCE);
        assert_eq!(rig.in_flight("ModernHeartbeat"), 1);
        rig.respond("ModernHeartbeat", answer);
        assert_eq!(rig.core.modern.member, Member::Unsubscribed);
        assert_eq!(rig.in_flight("ModernHeartbeat"), 0);
        // And it is no error of the next subscription.
        subscribe(&mut rig, &["test1"]);
        prepare(&mut rig, beat(1));
        rig.poll().unwrap();
        assert_eq!(rig.core.modern.epoch, 1);
    }
}

/// Java: ConsumerMembershipManagerTest.testLeaveGroupWhenMemberAlreadyLeft
/// Java: ConsumerMembershipManagerTest.testLeaveGroupWhenMemberAlreadyLeaving
/// Java: ConsumerMembershipManagerTest.testLeaveGroupWhenMemberFenced
/// Java: ConsumerMembershipManagerTest.testLeaveGroupWhenMemberIsStale
/// Java: ConsumerMembershipManagerTest.testFatalFailureWhenMemberAlreadyLeft
#[test]
fn who_is_not_in_the_group_has_nobody_to_say_goodbye_to() {
    // Thrown out.
    let mut rig = joined(modern(false));
    prepare(&mut rig, beat_error(ResponseError::FencedMemberEpoch));
    rig.sleep(BEAT);
    // Too late.
    let mut stale = joined(modern(false));
    for _ in 1..REBALANCE.as_secs() {
        prepare(&mut stale, beat(1));
    }
    prepare(&mut stale, beat(-1));
    stale.sleep(REBALANCE);
    // Left already.
    let mut left = joined(modern(false));
    left.core.unsubscribe(left.now);
    prepare(&mut left, beat(-1));
    left.serve();
    for (mut rig, lost) in [(rig, true), (stale, true), (left, false)] {
        rig.sent.clear();
        let event = rig.core.unsubscribe(rig.now);
        assert_eq!(matches!(event, Some(Event::Lost(_))), lost, "{event:?}");
        rig.sleep(REBALANCE);
        assert!(!rig.sent.contains(&"ModernHeartbeat"));
        assert_eq!(rig.core.modern.member, Member::Unsubscribed);
    }
}

/// Java: ConsumerMembershipManagerTest.testTransitionToLeavingWhileJoiningDueToStaleMember
/// Java: ConsumerMembershipManagerTest.testTransitionToLeavingWhileReconcilingDueToStaleMember
/// Java: ConsumerMembershipManagerTest.testTransitionToLeavingWhileAcknowledgingDueToStaleMember
#[test]
fn an_application_that_goes_away_in_the_middle_of_something() {
    let joining = rig(modern(false));
    let mut reconciling = joined(modern(false));
    busy(&mut reconciling);
    prepare(&mut reconciling, target(2, &[(1, &[0])]));
    reconciling.sleep(BEAT);
    let mut acknowledging = joined(modern(false));
    prepare(&mut acknowledging, target(2, &[(1, &[0])]));
    acknowledging.jump(BEAT);
    acknowledging.poll().unwrap();
    for (mut rig, assigned) in [(joining, 0), (reconciling, 2), (acknowledging, 1)] {
        rig.core.begin_poll(rig.now).unwrap();
        rig.serve();
        busy(&mut rig);
        rig.sent.clear();
        rig.sleep(REBALANCE);
        assert_eq!(rig.core.modern.member, Member::Stale);
        assert_eq!(rig.core.modern.epoch, 0);
        assert_eq!(rig.assigned().len(), assigned);
        let Some(Order::ModernHeartbeat(goodbye)) = rig.waiting.last().map(|j| &j.order) else {
            panic!("{:?}", rig.sent)
        };
        assert_eq!(goodbye.member_epoch, -1);
    }
}

/// Java: ConsumerMembershipManagerTest.testSameAssignmentReconciledAgainWithMissingTopic
#[test]
fn a_topic_that_is_gone_holds_up_nothing() {
    let mut rig = joined(modern(false));
    // One topic that nobody can find.
    next(&mut rig, target(2, &[(1, &[0, 1]), (9, &[0])]));
    prepare(&mut rig, beat_error(ResponseError::FencedMemberEpoch));
    prepare(&mut rig, target(3, &[(1, &[0, 1]), (9, &[0])]));
    prepare(&mut rig, beat(3));
    rig.respond("ModernHeartbeat", beat(2));
    rig.jump(BEAT);
    rig.poll().unwrap();
    assert!(rig.script.is_empty(), "{:?}", rig.sent);
    assert_eq!(rig.assigned(), set([tp("test1", 0), tp("test1", 1)]));
    assert_eq!(rig.core.modern.member, Member::Reconciling);
}

/// Java: CommitRequestManagerTest.testAsyncCommitWhileCoordinatorUnknownIsSentOutWhenCoordinatorDiscovered
/// Java: CommitRequestManagerTest.testPollSkipIfCoordinatorUnknown
/// Java: CommitRequestManagerTest.testCommitAsync
/// Java: CommitRequestManagerTest.testCommitSync
/// Java: CommitRequestManagerTest.testPollEnsureManualCommitSent
/// Java: CommitRequestManagerTest.testCommitAsyncWithEmptyOffsets
/// Java: CommitRequestManagerTest.testCommitSyncWithEmptyOffsets
#[test]
fn commits_wait_for_a_coordinator() {
    let mut rig = joined(modern(false));
    rig.core.forget_coordinator();
    let now = rig.now;
    let (tx, mut first) = oneshot::channel();
    rig.core.commit(offset(t1p(), 1), Committer::Async(tx), now);
    let (tx, mut second) = oneshot::channel();
    rig.core.commit(offset(t1p(), 2), Committer::Sync(tx), now);
    assert!(
        !rig.core
            .jobs(|_| Some(0))
            .iter()
            .any(|j| matches!(j.order, Order::Commit(_)))
    );
    rig.prepare("Commit", commit_response(&t1p(), None));
    rig.prepare("Commit", commit_response(&t1p(), None));
    rig.sleep(BACKOFF * 2);
    first.try_recv().unwrap().unwrap();
    second.try_recv().unwrap().unwrap();
    rig.sent.clear();
    rig.commit_async(Offsets::new())
        .try_recv()
        .unwrap()
        .unwrap();
    rig.commit_for(Offsets::new(), LONG).unwrap().unwrap();
    assert!(rig.sent.is_empty());
}

// Take the requests directly from the core so we can deliver the second reply first.
fn committing() -> Consumer {
    use crate::network::{Network, ReadHalf, Socket, WriteHalf};
    use futures::future::BoxFuture;

    // No real bootstrap traffic when paused time advances to the commit deadline.
    struct Offline;
    impl Network for Offline {
        fn connect<'a>(
            &'a self,
            _: &'a str,
            _: &'a Socket,
        ) -> BoxFuture<'a, std::io::Result<(ReadHalf, WriteHalf)>> {
            Box::pin(std::future::pending())
        }

        fn random(&self) -> [u8; 24] {
            [0; 24]
        }

        fn now_ms(&self) -> i64 {
            0
        }
    }
    let mut config = crate::ClientConfig::new("broker:9092");
    config.network = Arc::new(Offline);
    let client = Client::new(config).unwrap();
    let consumer = Consumer::new(client, modern(false)).unwrap();
    consumer.shared.core.lock().coordinator = crate::consumer::core::Coordinator::Known {
        rediscover_at: None,
    };
    consumer
}

fn commit_job(shared: &Shared, expected: i64) -> u64 {
    let jobs = shared.core.lock().jobs(|_| None);
    let [
        Job {
            id,
            order: Order::Commit(request),
        },
    ] = jobs.as_slice()
    else {
        panic!("expected one OffsetCommit, got {jobs:?}");
    };
    assert_eq!(request.topics[0].partitions[0].committed_offset, expected);
    *id
}

fn finish_commit(shared: &Shared, id: u64, error: Option<ResponseError>) {
    let response = Answer::Commit(commit_response(&t1p(), error));
    shared.core.lock().answer(id, Instant::now(), Ok(response));
}

/// Java: AsyncKafkaConsumerTest.testCommitSyncAwaitsCommitAsyncCompletionWithEmptyOffsets
/// Java: AsyncKafkaConsumerTest.testCommitSyncAwaitsCommitAsyncCompletionWithNonEmptyOffsets
/// Java: AsyncKafkaConsumerTest.testCommitSyncAwaitsCommitAsyncButDoesNotFail
#[tokio::test(start_paused = true)]
async fn sync_waits_for_the_last_async_commit() {
    use futures::{pin_mut, poll};
    for empty in [true, false] {
        for error in [None, Some(ResponseError::TopicAuthorizationFailed)] {
            let mut consumer = committing();
            let shared = consumer.shared.clone();
            let first = consumer.commit_offsets_async(offset(t1p(), 1)).unwrap();
            let older = commit_job(&shared, 1);
            let offsets = if empty {
                Offsets::new()
            } else {
                offset(t1p(), 2)
            };
            let sync = consumer.commit_offsets(offsets);
            pin_mut!(sync);
            assert!(poll!(&mut sync).is_pending());
            if !empty {
                finish_commit(&shared, commit_job(&shared, 2), None);
            }
            assert!(shared.core.lock().jobs(|_| None).is_empty());
            assert!(poll!(&mut sync).is_pending());
            finish_commit(&shared, older, error);
            sync.await.unwrap();
            match error {
                None => first.await.unwrap(),
                Some(_) => assert!(matches!(
                    first.await,
                    Err(Error::Consumer(ConsumerError::TopicAuthorization(_)))
                )),
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn empty_async_replaces_the_wait() {
    use futures::FutureExt;
    let mut consumer = committing();
    let first = consumer.commit_offsets_async(offset(t1p(), 1)).unwrap();
    let older = commit_job(&consumer.shared, 1);
    let result = consumer.commit_offsets(Offsets::new()).await;
    assert!(matches!(result, Err(Error::Timeout(_))));
    assert!(
        consumer
            .commit_offsets(Offsets::new())
            .now_or_never()
            .is_none()
    );
    consumer
        .commit_offsets_async(Offsets::new())
        .unwrap()
        .now_or_never()
        .unwrap()
        .unwrap();
    consumer
        .commit_offsets(Offsets::new())
        .now_or_never()
        .unwrap()
        .unwrap();
    assert!(consumer.shared.core.lock().jobs(|_| None).is_empty());
    finish_commit(&consumer.shared, older, None);
    first.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn dropping_the_async_future_does_not_release_sync() {
    use futures::{pin_mut, poll};
    let mut consumer = committing();
    let shared = consumer.shared.clone();
    let timeout = consumer.api_timeout;
    drop(consumer.commit_offsets_async(offset(t1p(), 1)).unwrap());
    let older = commit_job(&shared, 1);
    let start = Instant::now();
    let sync = consumer.commit_offsets(offset(t1p(), 2));
    pin_mut!(sync);
    assert!(poll!(&mut sync).is_pending());
    finish_commit(&shared, commit_job(&shared, 2), None);
    assert!(matches!(sync.await, Err(Error::Timeout(_))));
    assert_eq!(start.elapsed(), timeout);
    finish_commit(&shared, older, None);
}

#[tokio::test(start_paused = true)]
async fn sync_has_one_deadline() {
    use futures::{pin_mut, poll};
    let mut consumer = committing();
    let shared = consumer.shared.clone();
    let timeout = consumer.api_timeout;
    drop(consumer.commit_offsets_async(offset(t1p(), 1)).unwrap());
    let older = commit_job(&shared, 1);
    let start = Instant::now();
    let sync = consumer.commit_offsets(offset(t1p(), 2));
    pin_mut!(sync);
    assert!(poll!(&mut sync).is_pending());
    let newer = commit_job(&shared, 2);
    tokio::time::advance(timeout / 2).await;
    finish_commit(&shared, older, None);
    assert!(matches!(sync.await, Err(Error::Timeout(_))));
    assert_eq!(start.elapsed(), timeout);
    finish_commit(&shared, newer, None);
}

/// Java: CommitRequestManagerTest.testOffsetCommitSingleFailedAttemptPerRequestWhenPartitionErrors
#[test]
fn one_failed_commit_even_with_many_partition_errors() {
    for error in [
        ResponseError::CoordinatorLoadInProgress,
        ResponseError::RequestTimedOut,
        ResponseError::GroupAuthorizationFailed,
    ] {
        let mut rig = joined(modern(false));
        let offsets = (0..3).map(|p| (tp("test1", p), 5.into())).collect();
        let mut reply = commit_response(&t1p(), Some(error));
        reply.topics[0].partitions = (0..3)
            .map(|p| {
                OffsetCommitResponsePartition::default()
                    .with_partition_index(p)
                    .with_error_code(error.code())
            })
            .collect();
        let mut waiting = rig.commit_sync(offsets);
        rig.respond("Commit", reply.clone());
        if error == ResponseError::GroupAuthorizationFailed {
            assert_eq!(waiting.try_recv().unwrap().unwrap_err().code(), Some(error));
            assert!(rig.core.commits.is_empty());
            continue;
        }
        assert_eq!(rig.core.commits.values().next().unwrap().attempts, 1);
        rig.sleep(2 * BACKOFF);
        assert_eq!(
            rig.sent.contains(&"FindCoordinator"),
            error == ResponseError::RequestTimedOut
        );
        rig.respond("Commit", reply);
        assert_eq!(rig.core.commits.values().next().unwrap().attempts, 2);
        assert!(waiting.try_recv().is_err());
    }
}

/// Java: CommitRequestManagerTest.testSignalClose
#[test]
fn close_still_sends_a_queued_commit() {
    let mut rig = joined(modern(false));
    let (tx, mut waiting) = oneshot::channel();
    rig.core
        .commit(offset(t1p(), 5), Committer::Async(tx), rig.now);
    rig.core.close(LeaveGroup::Default, rig.now + BEAT, rig.now);
    assert!(!rig.core.is_closed(rig.now));
    rig.check(
        "Commit",
        |order| {
            let Order::Commit(commit) = order else {
                unreachable!()
            };
            assert_eq!(commit.topics[0].name.0.as_str(), "test1");
            assert_eq!(commit.topics[0].partitions[0].committed_offset, 5);
        },
        commit_response(&t1p(), None),
    );
    rig.serve();
    waiting.try_recv().unwrap().unwrap();
    assert_eq!(rig.sent, ["Commit", "ModernHeartbeat"]);
    rig.respond("ModernHeartbeat", beat(-1));
    assert!(rig.core.is_closed(rig.now));
}

/// Java: CommitRequestManagerTest.testCommitSyncRetriedAfterExpectedRetriableException
/// Java: CommitRequestManagerTest.testOffsetCommitRequestErroredRequestsNotRetriedForAsyncCommit
/// Java: CommitRequestManagerTest.testOffsetCommitAsyncFailedWithRetriableThrowsRetriableCommitException
/// Java: CommitRequestManagerTest.testCommitAsyncFailsWithRetriableOnCoordinatorDisconnected
/// Java: CommitRequestManagerTest.testEnsureBackoffRetryOnOffsetCommitRequestTimeout
#[test]
fn only_who_waits_tries_again() {
    for error in [
        ResponseError::CoordinatorLoadInProgress,
        ResponseError::CoordinatorNotAvailable,
        ResponseError::NotCoordinator,
        ResponseError::RequestTimedOut,
        ResponseError::UnknownTopicOrPartition,
    ] {
        let mut rig = joined(modern(false));
        rig.prepare("Commit", commit_response(&t1p(), Some(error)));
        let result = rig.commit_async(offset(t1p(), 1)).try_recv().unwrap();
        assert!(result.unwrap_err().is_retriable());
        rig.sleep(BACKOFF * 2);
        rig.prepare("Commit", commit_response(&t1p(), Some(error)));
        rig.prepare("Commit", commit_response(&t1p(), None));
        let mut waiting = rig.commit_sync(offset(t1p(), 1));
        // Not at once.
        assert_eq!(rig.script.len(), 1);
        assert!(waiting.try_recv().is_err());
        rig.sleep(BACKOFF * 2);
        waiting.try_recv().unwrap().unwrap();
    }
    let mut rig = joined(modern(false));
    rig.prepare("Commit", disconnected());
    let result = rig.commit_async(offset(t1p(), 1)).try_recv().unwrap();
    assert!(result.unwrap_err().is_retriable());
}

/// Java: CommitRequestManagerTest.testAutoCommitOnIntervalSkippedIfPreviousOneInFlight
#[test]
fn overdue_auto_commit_waits_only_for_the_reply() {
    let mut rig = joined(modern(true));
    rig.seek(&t1p(), 5);
    prepare(&mut rig, beat(1));
    rig.jump(AUTO_COMMIT);
    rig.poll().unwrap();
    assert_eq!(rig.in_flight("Commit"), 1);

    rig.seek(&t1p(), 6);
    prepare(&mut rig, beat(1));
    rig.jump(AUTO_COMMIT);
    rig.poll().unwrap();
    assert_eq!(rig.in_flight("Commit"), 1);
    rig.sent.clear();
    rig.respond("Commit", commit_response(&t1p(), None));
    rig.poll().unwrap();
    assert_eq!(rig.sent, ["Commit"]);
    assert_eq!(rig.in_flight("Commit"), 1);
    let new = rig.waiting.iter().find_map(|job| match &job.order {
        Order::Commit(commit) => Some(commit.topics[0].partitions[0].committed_offset),
        _ => None,
    });
    assert_eq!(new, Some(6));
}

/// Java: CommitRequestManagerTest.testAsyncAutocommitNotRetriedAfterException
#[test]
fn interval_commit_failure_does_not_move_the_interval() {
    let mut rig = joined(modern(true));
    rig.seek(&t1p(), 5);
    prepare(&mut rig, beat(1));
    rig.jump(AUTO_COMMIT);
    rig.poll().unwrap();
    assert_eq!(rig.in_flight("Commit"), 1);
    rig.respond(
        "Commit",
        commit_response(&t1p(), Some(ResponseError::CoordinatorLoadInProgress)),
    );
    rig.sleep(BACKOFF * 2);
    rig.poll().unwrap();
    assert_eq!(rig.in_flight("Commit"), 0);
    rig.seek(&t1p(), 6);
    prepare(&mut rig, beat(1));
    rig.jump(AUTO_COMMIT - BACKOFF * 2);
    rig.poll().unwrap();
    assert_eq!(rig.in_flight("Commit"), 1);
}

/// Java: CommitRequestManagerTest.testPollEnsureAutocommitSent
/// Java: CommitRequestManagerTest.testAutocommitEnsureOnlyOneInflightRequest
/// Java: CommitRequestManagerTest.testAutoCommitBeforeRevocationNotBlockedByAutoCommitOnIntervalInflightRequest
/// Java: CommitRequestManagerTest.testAutoCommitAsyncFailsWithStaleMemberEpochContinuesToCommitOnTheInterval
/// Java: CommitRequestManagerTest.testAutoCommitEmptyOffsetsDoesNotGenerateRequest
/// Java: CommitRequestManagerTest.testAutoCommitEmptyDoesNotLeaveInflightRequestFlagOn
#[test]
fn auto_commits_of_a_member() {
    let mut rig = joined(modern(true));
    let beats = |rig: &mut Rig, n: usize| {
        for _ in 0..n {
            rig.script.retain(|(kind, ..)| *kind != "ModernHeartbeat");
            prepare(rig, beat(1));
        }
    };
    // There is no position yet.
    rig.jump(AUTO_COMMIT);
    beats(&mut rig, 1);
    rig.poll().unwrap();
    assert_eq!(rig.in_flight("Commit"), 0);
    rig.seek(&tp("test1", 0), 5);
    rig.jump(AUTO_COMMIT);
    beats(&mut rig, 1);
    rig.poll().unwrap();
    assert_eq!(rig.in_flight("Commit"), 1);
    let stale = Some(ResponseError::StaleMemberEpoch);
    rig.respond("Commit", commit_response(&tp("test1", 0), stale));
    rig.poll().unwrap();
    assert_eq!(rig.in_flight("Commit"), 0);
    rig.jump(AUTO_COMMIT);
    beats(&mut rig, 1);
    rig.poll().unwrap();
    assert_eq!(rig.in_flight("Commit"), 1);
    // Something is taken away meanwhile.
    prepare(&mut rig, target(2, &[(1, &[1])]));
    rig.jump(BEAT);
    rig.poll().unwrap();
    assert_eq!(rig.in_flight("Commit"), 2);
}

/// Java: CommitRequestManagerTest.testOffsetFetchRequestEnsureDuplicatedRequestSucceed
#[test]
fn shared_offset_attempts() {
    for inflight in [false, true] {
        for denied in [false, true] {
            let mut rig = Rig::new(modern(false), RebalanceProtocol::Eager);
            rig.assign(&[t1p()]);
            rig.core.committed(set([t1p()]), Asker::Positions, rig.now);
            if inflight {
                rig.sleep(Duration::ZERO);
                assert_eq!(rig.in_flight("FetchOffsets"), 1);
            }
            let (tx, mut second) = oneshot::channel();
            rig.core
                .committed(set([t1p()]), Asker::Application(tx), rig.now);
            rig.sleep(Duration::ZERO);
            assert_eq!(rig.in_flight("FetchOffsets"), 1);
            let error = ResponseError::GroupAuthorizationFailed;
            if denied {
                rig.respond("FetchOffsets", offsets_error(error));
            } else {
                rig.respond("FetchOffsets", offsets_response(&t1p(), None, 41.into()));
            }
            let result = second.try_recv().unwrap();
            if denied {
                assert_eq!(result.unwrap_err().code(), Some(error));
                assert_eq!(rig.core.failures.pop_front().unwrap().code(), Some(error));
            } else {
                assert_eq!(result.unwrap()[&t1p()], Some(41.into()));
                assert_eq!(rig.position(&t1p()), Some(41));
            }
            assert_eq!(rig.in_flight("FetchOffsets"), 0);
            // No cache after completion.
            let (tx, _rx) = oneshot::channel();
            rig.core
                .committed(set([t1p()]), Asker::Application(tx), rig.now);
            rig.serve();
            assert_eq!(rig.in_flight("FetchOffsets"), 1);
        }
    }
}

#[test]
fn a_classic_position_lookup_does_not_take_a_committed_call_with_it() {
    let mut rig = Rig::new(config(), RebalanceProtocol::Eager);
    rig.assign(&[t1p()]);
    rig.core.committed(set([t1p()]), Asker::Positions, rig.now);
    let (tx, mut answer) = oneshot::channel();
    rig.core
        .committed(set([t1p()]), Asker::Application(tx), rig.now);
    rig.sleep(Duration::ZERO);
    assert_eq!(rig.in_flight("FetchOffsets"), 2);
    rig.respond("FetchOffsets", offsets_response(&t1p(), None, 41.into()));
    assert_eq!(rig.position(&t1p()), Some(41));
    assert!(answer.try_recv().is_err());
    rig.respond("FetchOffsets", offsets_response(&t1p(), None, 42.into()));
    assert_eq!(answer.try_recv().unwrap().unwrap()[&t1p()], Some(42.into()));
}

#[test]
fn an_abandoned_application_lookup_cannot_take_a_new_call_with_it() {
    let mut rig = Rig::new(modern(false), RebalanceProtocol::Eager);
    let (tx, first) = oneshot::channel();
    rig.core
        .committed(set([t1p()]), Asker::Application(tx), rig.now);
    drop(first);
    rig.prepare("FetchOffsets", offsets_response(&t1p(), None, 41.into()));
    let offsets = rig.committed(&[t1p()], LONG).unwrap().unwrap();
    assert_eq!(offsets[&t1p()], Some(41.into()));
    assert_eq!(rig.sent, ["FindCoordinator", "FetchOffsets"]);
}

#[test]
fn sharing_does_not_move_a_position() {
    for cancel in [false, true] {
        let mut rig = Rig::new(modern(false), RebalanceProtocol::Eager);
        rig.assign(&[t1p()]);
        rig.poll().unwrap();
        let (tx, mut answer) = oneshot::channel();
        rig.core
            .committed(set([t1p()]), Asker::Application(tx), rig.now);
        let (tx, _other) = oneshot::channel();
        rig.core
            .committed(set([t1p(), t2p()]), Asker::Application(tx), rig.now);
        rig.serve();
        assert_eq!(rig.in_flight("FetchOffsets"), 2);
        if cancel {
            answer.close();
        } else {
            rig.seek(&t1p(), 73);
        }
        rig.respond("FetchOffsets", offsets_response(&t1p(), None, 41.into()));
        if cancel {
            assert_eq!(rig.position(&t1p()), Some(41));
        } else {
            assert_eq!(answer.try_recv().unwrap().unwrap()[&t1p()], Some(41.into()));
            assert_eq!(rig.position(&t1p()), Some(73));
        }
    }
}

/// Java: CommitRequestManagerTest.testSuccessfulOffsetFetch
/// Java: CommitRequestManagerTest.testOffsetFetchMarksCoordinatorUnknownOnRetriableCoordinatorErrors
/// Java: CommitRequestManagerTest.testOffsetFetchMarksCoordinatorUnknownOnCoordinatorDisconnectedAndRetries
/// Java: CommitRequestManagerTest.testOffsetFetchRequestErroredRequests
/// Java: CommitRequestManagerTest.testOffsetFetchRequestPartitionDataError
#[test]
fn questions_for_offsets_and_their_errors() {
    use ResponseError as E;
    for (error, again) in [
        (E::NotCoordinator, true),
        (E::CoordinatorNotAvailable, true),
        (E::CoordinatorLoadInProgress, true),
        (E::RequestTimedOut, true),
        (E::UnknownServerError, false),
        (E::GroupAuthorizationFailed, false),
        (E::InvalidCommitOffsetSize, false),
        (E::UnknownMemberId, false),
    ] {
        let mut rig = joined(modern(false));
        rig.waiting.clear();
        rig.prepare("FetchOffsets", offsets_error(error));
        rig.prepare("FetchOffsets", offsets_response(&t1p(), None, 7.into()));
        let result = rig.committed(&[t1p()], BEAT / 2).unwrap();
        match again {
            true => assert_eq!(result.unwrap()[&t1p()], Some(7.into())),
            false => assert_eq!(result.unwrap_err().code(), Some(error)),
        }
        assert_eq!(rig.script.len(), !again as usize);
        let lookup = matches!(error, E::NotCoordinator | E::CoordinatorNotAvailable);
        assert_eq!(rig.sent.contains(&"FindCoordinator"), lookup, "{error:?}");
    }
    for (error, again) in [
        (E::UnstableOffsetCommit, true),
        (E::UnknownTopicOrPartition, false),
        (E::TopicAuthorizationFailed, false),
        (E::UnknownServerError, false),
    ] {
        let mut rig = joined(modern(false));
        rig.waiting.clear();
        rig.prepare(
            "FetchOffsets",
            offsets_response(&t1p(), Some(error), (-1).into()),
        );
        rig.prepare("FetchOffsets", offsets_response(&t1p(), None, 7.into()));
        let result = rig.committed(&[t1p()], BEAT / 2).unwrap();
        assert_eq!(result.is_ok(), again, "{error:?}");
    }
}

/// Java: CommitRequestManagerTest.testPollWithFatalErrorShouldFailAllUnsentRequests
#[test]
fn without_a_coordinator_for_good_everybody_hears_why() {
    let mut rig = joined(modern(false));
    rig.core.forget_coordinator();
    let denied = Error::broker("FindCoordinator", ResponseError::GroupAuthorizationFailed);
    rig.lookups.push_back(Err(denied));
    let now = rig.now;
    let (tx, mut commit) = oneshot::channel();
    rig.core.commit(offset(t1p(), 1), Committer::Sync(tx), now);
    let (tx, mut question) = oneshot::channel();
    rig.core
        .committed(set([t1p()]), Asker::Application(tx), now);
    rig.sleep(BACKOFF * 2);
    let code = Some(ResponseError::GroupAuthorizationFailed);
    assert_eq!(commit.try_recv().unwrap().unwrap_err().code(), code);
    assert_eq!(question.try_recv().unwrap().unwrap_err().code(), code);
}
