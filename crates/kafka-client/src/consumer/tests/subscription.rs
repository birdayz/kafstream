//! `SubscriptionStateTest`. What it says about leader epochs and preferred replicas belongs to the fetcher.

use regex::Regex;
use tokio::time::Instant;

use super::{names, set, t1p, tp};
use crate::assignor::TopicPartition;
use crate::consumer::subscription::{Kind, Subscriptions};
use crate::consumer::{ConsumerError, IsolationLevel, OffsetReset, Position};

const TOPIC: &str = "test";

fn state() -> Subscriptions {
    Subscriptions::new(OffsetReset::Earliest)
}

fn tp0() -> TopicPartition {
    tp(TOPIC, 0)
}

fn tp1() -> TopicPartition {
    tp(TOPIC, 1)
}

fn at(offset: i64) -> Position {
    Position {
        offset,
        epoch: None,
    }
}

fn pattern(text: &str) -> Regex {
    Regex::new(&format!("^(?:{text})$")).unwrap()
}

fn offset(state: &Subscriptions, tp: &TopicPartition) -> Option<i64> {
    state.position(tp).unwrap().map(|p| p.offset)
}

/// Java: SubscriptionStateTest.partitionAssignment
#[test]
fn partitions_from_the_application() {
    let mut state = state();
    state.assign_from_user(set([tp0()])).unwrap();
    assert_eq!(state.assigned(), set([tp0()]));
    assert!(!state.has_all_positions());
    state.seek(&tp0(), at(1)).unwrap();
    assert!(state.is_fetchable(&tp0()));
    assert_eq!(offset(&state, &tp0()), Some(1));
    state.assign_from_user(set([])).unwrap();
    assert!(state.assigned().is_empty());
    assert!(!state.is_assigned(&tp0()));
    assert!(!state.is_fetchable(&tp0()));
}

/// Java: SubscriptionStateTest.partitionAssignmentChangeOnTopicSubscription
#[test]
fn a_new_subscription_keeps_the_assignment() {
    let mut state = state();
    state.assign_from_user(set([tp0(), tp1()])).unwrap();
    state.unsubscribe();
    assert!(state.assigned().is_empty());
    state.subscribe(names(&["test1"])).unwrap();
    assert!(state.assigned().is_empty());
    assert!(state.matches_subscription(&set([t1p()])));
    state.assign_from_group(set([t1p()]));
    assert_eq!(state.assigned(), set([t1p()]));
    state.subscribe(names(&[TOPIC])).unwrap();
    assert_eq!(state.assigned(), set([t1p()]));
    state.unsubscribe();
    assert!(state.assigned().is_empty());
}

/// Java: SubscriptionStateTest.testIsFetchableOnManualAssignment, SubscriptionStateTest.testIsFetchableOnAutoAssignment
#[test]
fn without_a_position_nothing_can_be_fetched() {
    for by_hand in [true, false] {
        let mut state = state();
        if by_hand {
            state.assign_from_user(set([tp0(), tp1()])).unwrap();
        } else {
            state.subscribe(names(&[TOPIC])).unwrap();
            state.assign_from_group(set([tp0(), tp1()]));
        }
        for tp in [tp0(), tp1()] {
            assert!(!state.is_fetchable(&tp));
            state.seek(&tp, at(1)).unwrap();
            assert!(state.is_fetchable(&tp));
        }
    }
}

/// Java: SubscriptionStateTest.testIsFetchableConsidersExplicitTopicSubscription
#[test]
fn what_nobody_wants_any_more_is_not_fetched() {
    let mut state = state();
    state.subscribe(names(&["test1"])).unwrap();
    state.assign_from_group(set([t1p()]));
    state.seek(&t1p(), at(1)).unwrap();
    assert!(state.is_fetchable(&t1p()));
    assert_eq!(state.targets().count(), 1);
    state.subscribe(names(&[TOPIC])).unwrap();
    assert_eq!(state.assigned(), set([t1p()]));
    assert!(!state.is_fetchable(&t1p()));
    assert_eq!(state.targets().count(), 0);
    state.unsubscribe();
    assert!(!state.is_fetchable(&t1p()));
}

/// Java: SubscriptionStateTest.testGroupSubscribe
#[test]
fn the_topics_of_the_group() {
    let mut state = state();
    state.subscribe(names(&["test1"])).unwrap();
    assert_eq!(state.metadata_topics(), names(&["test1"]));
    assert!(!state.group_subscribe(names(&["test1"])));
    assert_eq!(state.metadata_topics(), names(&["test1"]));
    assert!(state.group_subscribe(names(&[TOPIC, "test1"])));
    assert_eq!(state.metadata_topics(), names(&[TOPIC, "test1"]));
    assert!(!state.group_subscribe(names(&["test1"])));
    assert_eq!(state.metadata_topics(), names(&["test1"]));
    state.subscribe(names(&["another"])).unwrap();
    assert_eq!(state.metadata_topics(), names(&["another", "test1"]));
    assert!(!state.group_subscribe(names(&["another"])));
    assert_eq!(state.metadata_topics(), names(&["another"]));
}

/// Java: SubscriptionStateTest.partitionAssignmentChangeOnPatternSubscription
/// Java: SubscriptionStateTest.patternSubscription, SubscriptionStateTest.unsubscription
#[test]
fn a_pattern_and_its_partitions() {
    let mut state = state();
    state.subscribe_pattern(pattern(".*")).unwrap();
    assert!(state.assigned().is_empty());
    state.subscribe_from_pattern(names(&[TOPIC]));
    assert!(state.assigned().is_empty());
    assert!(state.matches_subscription(&set([tp1()])));
    state.assign_from_group(set([tp1()]));
    assert_eq!(state.assigned(), set([tp1()]));
    assert_eq!(state.subscription(), names(&[TOPIC]));
    // Of a topic that we do not know yet.
    assert!(state.matches_subscription(&set([t1p()])));
    state.assign_from_group(set([t1p()]));
    assert_eq!(state.assigned(), set([t1p()]));
    assert_eq!(state.subscription(), names(&[TOPIC]));
    state.subscribe_pattern(pattern(".*t")).unwrap();
    assert_eq!(state.assigned(), set([t1p()]));
    state.subscribe_from_pattern(names(&[TOPIC, "test1"]));
    assert_eq!(state.subscription().len(), 2);
    state.unsubscribe();
    assert!(state.subscription().is_empty());
    assert!(state.assigned().is_empty());
    state.assign_from_user(set([tp0()])).unwrap();
    assert_eq!(state.assigned(), set([tp0()]));
    state.unsubscribe();
    assert!(state.subscription().is_empty());
    assert!(state.assigned().is_empty());
}

/// Java: SubscriptionStateTest.verifyAssignmentId
#[test]
fn each_assignment_has_a_number() {
    let mut state = state();
    assert_eq!(state.assignment_id(), 0);
    state.assign_from_user(set([tp0(), tp1()])).unwrap();
    assert_eq!(state.assignment_id(), 1);
    state.unsubscribe();
    assert_eq!(state.assignment_id(), 2);
    assert!(state.assigned().is_empty());
    state.subscribe(names(&["test1"])).unwrap();
    state.assign_from_group(set([t1p()]));
    assert_eq!(state.assignment_id(), 3);
}

/// Java: SubscriptionStateTest.partitionReset
#[test]
fn a_reset_and_a_seek() {
    let mut state = state();
    state.assign_from_user(set([tp0()])).unwrap();
    state.seek(&tp0(), at(5)).unwrap();
    state.request_default_reset(&tp0()).unwrap();
    assert!(!state.is_fetchable(&tp0()));
    assert!(state.is_reset_needed(&tp0()).unwrap());
    assert_eq!(offset(&state, &tp0()), None);
    state.seek(&tp0(), at(0)).unwrap();
    assert!(state.is_fetchable(&tp0()));
    assert!(!state.is_reset_needed(&tp0()).unwrap());
}

/// Java: OffsetFetcherTest.testEarlierOffsetResetArrivesLate, OffsetFetcherTest.testChangeResetWithInFlightReset
/// Java: OffsetFetcherTest.testIdempotentResetWithInFlightReset, OffsetFetcherTest.testAssignmentChangeWithInFlightReset
#[test]
fn only_the_reset_that_was_asked_for_last_counts() {
    use OffsetReset::{Earliest, Latest};
    let mut state = state();
    state.assign_from_user(set([tp0()])).unwrap();
    state.request_reset(&tp0(), Latest).unwrap();
    state.request_reset(&tp0(), Earliest).unwrap();
    state.seek_after_reset(&tp0(), at(10), Latest);
    assert!(state.is_reset_needed(&tp0()).unwrap());
    state.request_reset(&tp0(), Earliest).unwrap();
    state.seek_after_reset(&tp0(), at(1), Earliest);
    assert_eq!(offset(&state, &tp0()), Some(1));
    // Too late.
    state.seek_after_reset(&tp0(), at(2), Earliest);
    assert_eq!(offset(&state, &tp0()), Some(1));
    state.assign_from_user(set([tp1()])).unwrap();
    state.seek_after_reset(&tp0(), at(1), Earliest);
    assert_eq!(offset(&state, &tp1()), None);
}

/// Java: SubscriptionStateTest.topicSubscription
#[test]
fn a_topic_and_its_partitions() {
    let mut state = state();
    state.subscribe(names(&[TOPIC])).unwrap();
    assert_eq!(state.subscription().len(), 1);
    assert!(state.has_group_assignment());
    state.assign_from_group(set([tp0()]));
    state.seek(&tp0(), at(1)).unwrap();
    assert_eq!(offset(&state, &tp0()), Some(1));
    state.assign_from_group(set([tp1()]));
    assert!(state.is_assigned(&tp1()));
    assert!(!state.is_assigned(&tp0()));
    assert!(!state.is_fetchable(&tp1()));
}

/// Java: SubscriptionStateTest.partitionPause
#[test]
fn pause_and_resume() {
    let mut state = state();
    state.assign_from_user(set([tp0()])).unwrap();
    state.seek(&tp0(), at(100)).unwrap();
    state.pause(&tp0()).unwrap();
    assert!(!state.is_fetchable(&tp0()));
    assert_eq!(state.paused(), set([tp0()]));
    state.resume(&tp0()).unwrap();
    assert!(state.is_fetchable(&tp0()));
    assert!(state.pause(&tp1()).is_err());
}

/// Java: SubscriptionStateTest.testMarkingPartitionPending
/// Java: OffsetFetcherTest.testFetchingPendingPartitionsBeforeAndAfterSubscriptionReset
#[test]
fn nothing_new_comes_from_what_is_taken_away() {
    let mut state = state();
    state.assign_from_user(set([tp0()])).unwrap();
    state.seek(&tp0(), at(100)).unwrap();
    assert!(state.is_fetchable(&tp0()));
    state.mark_pending_revocation(&set([tp0()]));
    assert!(state.needing_reset(Instant::now()).is_empty());
    assert!(!state.is_fetchable(&tp0()));
    assert!(!state.is_paused(&tp0()));
    assert_eq!(offset(&state, &tp0()), Some(100));
    state.seek(&tp0(), at(100)).unwrap();
    assert_eq!(offset(&state, &tp0()), Some(100));
    state.unsubscribe();
    state.assign_from_user(set([tp0()])).unwrap();
    state.seek(&tp0(), at(100)).unwrap();
    assert!(state.is_fetchable(&tp0()));
}

/// Java: SubscriptionStateTest.testAssignedPartitionsAwaitingCallbackKeepPositionDefinedInCallback
/// Java: SubscriptionStateTest.testAssignedPartitionsAwaitingCallbackInitializePositionsWhenCallbackCompletes
/// Java: SubscriptionStateTest.testAssignedPartitionsAwaitingCallbackDoesNotAffectPreviouslyOwnedPartitions
/// Java: SubscriptionStateTest.testAssignedPartitionsWithTopicIdsForRe2Pattern
#[test]
fn nothing_happens_with_a_partition_before_the_application_knows() {
    for remote in [false, true] {
        let mut state = state();
        match remote {
            true => state.subscribe_remote_pattern("t.*".into()).unwrap(),
            false => drop(state.subscribe(names(&[TOPIC])).unwrap()),
        }
        state.assign_awaiting_callback(set([tp0()]), &set([tp0()]));
        assert_eq!(state.assigned(), set([tp0()]));
        // Not even its position is looked up. Java has it here already, and does it later as well.
        assert!(state.initializing().is_empty());
        state.seek(&tp0(), at(100)).unwrap();
        assert!(!state.is_fetchable(&tp0()));
        state.enable_awaiting_callback(&set([tp0()]));
        assert!(state.initializing().is_empty());
        assert!(state.is_fetchable(&tp0()));
        assert!(state.has_all_positions());
        assert_eq!(offset(&state, &tp0()), Some(100));
        // The next one does not disturb it.
        state.assign_awaiting_callback(set([tp0(), tp1()]), &set([tp1()]));
        assert!(state.is_fetchable(&tp0()));
        assert!(!state.is_fetchable(&tp1()));
        state.enable_awaiting_callback(&set([tp1()]));
        assert_eq!(state.initializing(), set([tp1()]));
        state.seek(&tp1(), at(200)).unwrap();
        assert!(state.is_fetchable(&tp1()));
    }
}

/// Java: SubscriptionStateTest.invalidPositionUpdate, SubscriptionStateTest.cantChangePositionForNonAssignedPartition
#[test]
fn we_cannot_go_on_from_nowhere() {
    let mut state = state();
    assert!(state.advance(&tp0(), at(1)).is_err());
    state.subscribe(names(&[TOPIC])).unwrap();
    state.assign_from_group(set([tp0()]));
    assert!(state.advance(&tp0(), at(0)).is_err());
}

/// Java: SubscriptionStateTest.cantAssignPartitionForUnsubscribedTopics
/// Java: SubscriptionStateTest.cantAssignPartitionForUnmatchedPattern
#[test]
fn partitions_that_nobody_wants() {
    let mut state = state();
    state.subscribe(names(&[TOPIC])).unwrap();
    assert!(!state.matches_subscription(&set([t1p()])));
    state.unsubscribe();
    state.subscribe_pattern(pattern(".*t")).unwrap();
    state.subscribe_from_pattern(names(&[TOPIC]));
    assert!(!state.matches_subscription(&set([t1p()])));
}

/// Java: SubscriptionStateTest.cantSubscribeTopicAndPattern, SubscriptionStateTest.cantSubscribePartitionAndPattern
/// Java: SubscriptionStateTest.cantSubscribePatternAndTopic, SubscriptionStateTest.cantSubscribePatternAndPartition
/// Java: SubscriptionStateTest.testMixedPatternSubscriptionNotAllowed, SubscriptionStateTest.unsubscribeUserAssignment
/// Java: SubscriptionStateTest.unsubscribeUserSubscribe
#[test]
fn only_one_kind_at_a_time() {
    type Way = fn(&mut Subscriptions) -> Result<(), ConsumerError>;
    let ways: [Way; 4] = [
        |s| s.subscribe(names(&[TOPIC])).map(drop),
        |s| s.subscribe_pattern(pattern(".*")),
        |s| s.subscribe_remote_pattern("t.*".into()),
        |s| s.assign_from_user(set([tp0()])).map(drop),
    ];
    for (i, first) in ways.iter().enumerate() {
        for (j, second) in ways.iter().enumerate() {
            let mut state = state();
            first(&mut state).unwrap();
            assert_eq!(second(&mut state).is_ok(), i == j);
            state.unsubscribe();
            second(&mut state).unwrap();
        }
    }
}

/// Java: SubscriptionStateTest.testSubscriptionPattern, SubscriptionStateTest.testSubscribeToRe2JPattern
#[test]
fn a_pattern_for_the_broker() {
    let mut state = state();
    state.subscribe_remote_pattern("t.*".into()).unwrap();
    assert!(matches!(state.kind(), Kind::RemotePattern(p) if p == "t.*"));
    assert!(state.has_group_assignment());
    state.unsubscribe();
    assert!(matches!(state.kind(), Kind::None));
}

/// Java: SubscriptionStateTest.nullPositionLagOnNoPosition, SubscriptionStateTest.testPositionOrNull
/// Java: SubscriptionStateTest.testTryUpdatingHighWatermark, SubscriptionStateTest.testTryUpdatingLogStartOffset
/// Java: SubscriptionStateTest.testTryUpdatingLastStableOffset
#[test]
fn how_far_it_is_to_the_end() {
    use IsolationLevel::{ReadCommitted, ReadUncommitted};
    let mut state = state();
    state.assign_from_user(set([tp0()])).unwrap();
    assert_eq!(state.lag(&tp0(), ReadUncommitted), Ok(None));
    assert!(state.update_ends(&tp0(), Some(10), Some(8), Some(5)));
    assert_eq!(state.lag(&tp0(), ReadUncommitted), Ok(None));
    assert_eq!(state.lag(&tp0(), ReadCommitted), Ok(None));
    state.seek(&tp0(), at(6)).unwrap();
    assert_eq!(state.end_offset(&tp0(), ReadUncommitted), Ok(Some(10)));
    assert_eq!(state.end_offset(&tp0(), ReadCommitted), Ok(Some(8)));
    assert_eq!(state.lag(&tp0(), ReadUncommitted), Ok(Some(4)));
    assert_eq!(state.lag(&tp0(), ReadCommitted), Ok(Some(2)));
    assert_eq!(state.lead(&tp0()), Ok(Some(1)));
    assert!(!state.update_ends(&tp1(), Some(10), None, None));
    assert!(state.position(&tp1()).is_err());
}

/// Java: SubscriptionStateTest.testRequestOffsetResetIfPartitionAssigned
#[test]
fn only_our_partitions_can_be_reset() {
    let mut state = state();
    state.assign_from_user(set([tp0()])).unwrap();
    state.request_default_reset(&tp0()).unwrap();
    assert_eq!(
        state.needing_reset(Instant::now()),
        [(tp0(), OffsetReset::Earliest)]
    );
    assert!(state.request_default_reset(&tp1()).is_err());
    assert!(state.is_reset_needed(&tp1()).is_err());
}
