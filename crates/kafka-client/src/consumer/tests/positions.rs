//! `OffsetFetcherTest`, `OffsetsRequestManagerTest` and others: where reading begins, and what a consumer has to know for that.

use super::*;

#[tokio::test(start_paused = true)]
async fn waiting_for_a_position_does_not_wake_the_driver_again() {
    use futures::{FutureExt, pin_mut, poll};

    let client = Client::new(crate::ClientConfig::new("127.0.0.1:9092")).unwrap();
    let mut consumer = Consumer::new(client, ConsumerConfig::default()).unwrap();
    consumer.assign([("t", 0)]).unwrap();
    let shared = consumer.shared.clone();
    assert!(shared.task.notified().now_or_never().is_some());

    {
        let position = consumer.position("t", 0);
        pin_mut!(position);
        assert!(poll!(&mut position).is_pending());
        assert!(shared.task.notified().now_or_never().is_some());

        // The driver can report an application event unrelated to this position.
        shared.application.notify_one();
        assert!(poll!(&mut position).is_pending());
        assert!(shared.task.notified().now_or_never().is_none());
    }
    assert!(!shared.core.lock().positions_wanted);
}

fn at(offset: i64) -> Position {
    Position::from(offset)
}

fn reads(reset: OffsetReset) -> Rig {
    let config = ConsumerConfig {
        group_id: None,
        auto_offset_reset: reset,
        ..config()
    };
    let mut rig = Rig::new(config, RebalanceProtocol::Eager);
    rig.assign(&[t1p()]);
    rig
}

fn found(offset: i64) -> BTreeMap<TopicPartition, Position> {
    BTreeMap::from([(t1p(), at(offset))])
}

fn asks_for(expected: OffsetReset) -> impl FnOnce(&Order) {
    move |order| {
        let Order::Reset(_, asked) = order else {
            unreachable!()
        };
        assert_eq!(*asked, BTreeMap::from([(t1p(), expected)]));
    }
}

/// Java: OffsetFetcherTest.testUpdateFetchPositionResetToDefaultOffset
/// Java: OffsetFetcherTest.testUpdateFetchPositionResetToLatestOffset
/// Java: OffsetFetcherTest.testUpdateFetchPositionResetToEarliestOffset
/// Java: OffsetFetcherTest.testUpdateFetchPositionResetToDurationOffset
/// Java: OffsetsRequestManagerTest.testResetPositionsSuccess_NoLeaderEpochInResponse
#[test]
fn a_reset_asks_for_what_the_policy_says() {
    for reset in [
        OffsetReset::Latest,
        OffsetReset::Earliest,
        OffsetReset::ByDuration(LONG),
    ] {
        let mut rig = reads(reset);
        rig.check("ListOffsets", asks_for(reset), found(5));
        rig.poll().unwrap();
        assert_eq!(rig.position(&t1p()), Some(5));
        assert!(rig.core.subscriptions.is_fetchable(&t1p()));
        assert!(!rig.core.subscriptions.is_reset_needed(&t1p()).unwrap());
    }
}

/// Java: OffsetFetcherTest.testUpdateFetchPositionNoOpWithPositionSet
/// Java: OffsetsRequestManagerTest.testResetPositionsSendNoRequestIfNoPartitionsNeedingReset
#[test]
fn who_has_a_position_asks_for_nothing() {
    let mut rig = reads(OffsetReset::Latest);
    rig.seek(&t1p(), 5);
    rig.poll().unwrap();
    assert!(rig.sent.is_empty());
}

/// Java: OffsetFetcherTest.testUpdateFetchPositionOfPausedPartitionsRequiringOffsetReset
/// Java: OffsetFetcherTest.testUpdateFetchPositionOfPausedPartitionsWithoutAValidPosition
/// Java: OffsetFetcherTest.testUpdateFetchPositionOfPausedPartitionsWithAValidPosition
#[test]
fn a_paused_partition_gets_a_position_as_well() {
    for has_one in [true, false] {
        let mut rig = reads(OffsetReset::Latest);
        rig.core.subscriptions.pause(&t1p()).unwrap();
        match has_one {
            true => rig.seek(&t1p(), 10),
            false => rig.prepare("ListOffsets", found(10)),
        }
        rig.poll().unwrap();
        assert_eq!(rig.position(&t1p()), Some(10));
        assert!(!rig.core.subscriptions.is_fetchable(&t1p()));
        assert!(rig.core.subscriptions.targets().all(|(_, t)| t.paused));
    }
}

/// Java: OffsetFetcherTest.testUpdateFetchPositionDisconnect
/// Java: OffsetFetcherTest.testFetchOffsetErrors
#[test]
fn a_reset_is_tried_again() {
    let answers: [Outcome; 3] = [
        disconnected().into(),
        Error::broker("ListOffsets", ResponseError::LeaderNotAvailable).into(),
        // There is no answer for this partition yet.
        BTreeMap::<TopicPartition, Position>::new().into(),
    ];
    for answer in answers {
        let mut rig = reads(OffsetReset::Latest);
        rig.prepare("ListOffsets", answer);
        rig.prepare("ListOffsets", found(5));
        rig.poll().unwrap();
        assert_eq!(rig.position(&t1p()), None);
        // Not at once.
        assert_eq!(rig.script.len(), 1);
        rig.jump(BACKOFF);
        rig.poll().unwrap();
        assert_eq!(rig.position(&t1p()), Some(5));
    }
}

#[test]
fn only_the_missing_position_is_asked_for_again() {
    let mut rig = reads(OffsetReset::Earliest);
    rig.assign(&[t1p(), t2p()]);
    rig.prepare("ListOffsets", BTreeMap::from([(t2p(), at(50))]));
    rig.check("ListOffsets", asks_for(OffsetReset::Earliest), found(7));
    rig.poll().unwrap();
    assert_eq!(rig.position(&t1p()), None);
    assert_eq!(rig.position(&t2p()), Some(50));
    assert_eq!(rig.sent, ["ListOffsets"]);
    rig.jump(BACKOFF);
    rig.poll().unwrap();
    assert_eq!(rig.position(&t1p()), Some(7));
    assert_eq!(rig.position(&t2p()), Some(50));
}

/// Java: OffsetFetcherTest.testResetOffsetsAuthorizationFailure
/// Java: OffsetsRequestManagerTest.testResetOffsetsAuthorizationFailure
#[test]
fn the_application_hears_why_there_is_no_position() {
    let mut rig = reads(OffsetReset::Latest);
    let denied = ResponseError::TopicAuthorizationFailed;
    rig.prepare("ListOffsets", Error::broker("ListOffsets", denied));
    assert_eq!(rig.poll().unwrap_err().code(), Some(denied));
    // Until somebody allows it.
    assert_eq!(rig.position(&t1p()), None);
    rig.prepare("ListOffsets", found(5));
    rig.jump(BACKOFF);
    rig.poll().unwrap();
    assert_eq!(rig.position(&t1p()), Some(5));
}

/// Java: OffsetFetcherTest.testSeekWithInFlightReset
/// Java: OffsetsRequestManagerTest.testUpdatePositionsDoesNotApplyOffsetsIfPartitionNotInitializingAnymore
#[test]
fn a_seek_counts_more_than_an_answer_that_comes_later() {
    let mut rig = reads(OffsetReset::Latest);
    rig.poll().unwrap();
    rig.seek(&t1p(), 237);
    rig.respond("ListOffsets", found(5));
    assert_eq!(rig.position(&t1p()), Some(237));

    let mut rig = Rig::new(config(), RebalanceProtocol::Eager);
    rig.assign(&[t1p()]);
    rig.poll().unwrap();
    rig.seek(&t1p(), 237);
    rig.respond("FetchOffsets", offsets_response(&t1p(), None, 5.into()));
    assert_eq!(rig.position(&t1p()), Some(237));
}

/// Java: OffsetsRequestManagerTest.testUpdatePositionsWithCommittedOffsets
/// Java: OffsetsRequestManagerTest.testUpdatePositionsWithCommittedOffsetsReusesRequest
/// Java: OffsetsRequestManagerTest.testUpdatePositionsDoesNotResetPositionBeforeRetrievingOffsetsForNewlyAddedPartition
#[test]
fn each_partition_waits_for_its_own_answer() {
    let mut rig = Rig::new(config(), RebalanceProtocol::Eager);
    rig.assign(&[t1p()]);
    rig.poll().unwrap();
    rig.jump(BACKOFF);
    rig.poll().unwrap();
    // One question for the same thing.
    assert_eq!(rig.in_flight("FetchOffsets"), 1);
    rig.assign(&[t1p(), t2p()]);
    rig.poll().unwrap();
    // This answer says nothing about the second one, so it must not begin anywhere yet.
    rig.respond("FetchOffsets", offsets_response(&t1p(), None, 5.into()));
    assert_eq!(rig.position(&t1p()), Some(5));
    assert_eq!(rig.core.subscriptions.initializing(), set([t2p()]));
    rig.respond("FetchOffsets", offsets_response(&t2p(), None, 7.into()));
    assert_eq!(rig.position(&t2p()), Some(7));
    assert!(!rig.sent.contains(&"ListOffsets"));
}

/// Java: KafkaConsumerTest.testCommitSyncAuthenticationFailure, KafkaConsumerTest.testCommittedAuthenticationFailure
/// Java: KafkaConsumerTest.testPollAuthenticationFailure, AsyncKafkaConsumerTest.testCommittedExceptionThrown
/// Java: CoordinatorRequestManagerTest.testBackoffAfterFatalError
/// Java: CoordinatorRequestManagerTest.testClearFatalErrorWhenReceivingSuccessfulResponse
#[test]
fn who_cannot_log_in_hears_it_with_each_call() {
    let wrong = || Err(Error::Login("wrong password".into()));
    let is_login = |e: &Error| matches!(e, Error::Login(_));
    let mut rig = Rig::subscribed(config(), RebalanceProtocol::Eager);
    for _ in 0..2 {
        rig.lookups.extend([wrong(), wrong(), wrong()]);
        assert!(is_login(&rig.poll_for(LONG).unwrap_err()));
        // The next attempt waits as well.
        let start = rig.now;
        let commit = rig.commit_for(offset(t1p(), 1), LONG).unwrap();
        assert!(is_login(&commit.unwrap_err()));
        let committed = rig.committed(&[t1p()], LONG).unwrap();
        assert!(is_login(&committed.unwrap_err()));
        assert!(rig.now > start);
        rig.lookups.clear();
    }
    let mut alone = Rig::new(config(), RebalanceProtocol::Eager);
    alone.assign(&[t1p()]);
    alone.lookups.push_back(wrong());
    let commit = alone.commit_for(offset(t1p(), 1), LONG).unwrap();
    assert!(is_login(&commit.unwrap_err()));
    // Now it works.
    rig.follow(&[t1p()]);
}

/// Java: ConsumerMetadataTest.testNormalSubscription, ConsumerMetadataTest.testUserAssignment
/// Java: ConsumerMetadataTest.testPatternSubscriptionNoInternalTopics
/// Java: ConsumerMetadataTest.testSubscriptionToBrokerRegexDoesNotRequestAllTopicsMetadata
/// Java: ConsumerMetadataTest.testSubscriptionToBrokerRegexRetainsAssignedTopics
#[test]
fn which_topics_matter() {
    let mut rig = Rig::new(config(), RebalanceProtocol::Eager);
    let subscriptions = &mut rig.core.subscriptions;
    subscriptions.subscribe(names(&["foo", "bar"])).unwrap();
    subscriptions.group_subscribe(names(&["foo", "bar", "baz"]));
    assert_eq!(rig.core.interest(), Some(names(&["foo", "bar", "baz"])));
    rig.core.subscriptions.reset_group_subscription();
    assert_eq!(rig.core.interest(), Some(names(&["foo", "bar"])));
    rig.core.subscriptions.unsubscribe();
    rig.assign(&[tp("foo", 0), tp("foo", 1), tp("bar", 0)]);
    assert_eq!(rig.core.interest(), Some(names(&["foo", "bar"])));
    rig.core.subscriptions.unsubscribe();
    rig.subscribe_pattern("f.*");
    assert_eq!(rig.core.interest(), None);
    rig.core.subscriptions.unsubscribe();
    // The broker finds these, so nobody needs to know all topics.
    let subscriptions = &mut rig.core.subscriptions;
    subscriptions
        .subscribe_remote_pattern("f.*".into())
        .unwrap();
    assert_eq!(rig.core.interest(), Some(names(&[])));
    rig.core
        .subscriptions
        .assign_from_group(set([tp("foo", 0)]));
    assert_eq!(rig.core.interest(), Some(names(&["foo"])));
}

/// Java: KafkaConsumerTest.testSubscriptionOnInvalidTopic
#[test]
fn a_name_that_no_topic_can_have() {
    let mut rig = Rig::new(config(), RebalanceProtocol::Eager);
    let invalid = failed_topic(ResponseError::InvalidTopicException);
    let cluster = Topics(BTreeMap::from([("topic abc".to_string(), invalid)]));
    rig.metadata = VecDeque::from([cluster]);
    rig.subscribe(&["topic abc"]);
    let error = rig.poll().unwrap_err();
    let invalid = ConsumerError::InvalidTopics(vec!["topic abc".into()]);
    assert!(matches!(error, Error::Consumer(e) if e == invalid));
}

/// Java: KafkaConsumerTest.testAssignorNameConflict
/// Java: ConsumerPartitionAssignorTest.shouldThrowKafkaExceptionOnAssignorsWithSameName
#[test]
fn two_assignors_of_the_same_name() {
    let assignor =
        || Box::new(Mock::new(&[RebalanceProtocol::Eager])) as Box<dyn PartitionAssignor>;
    let both = vec![assignor(), assignor()];
    let core = Core::new(config(), TIMES, both, 1, Instant::now());
    assert!(matches!(core, Err(Error::Config(_))));
    // Without any, one can still read by hand.
    let mut core = Core::new(config(), TIMES, Vec::new(), 1, Instant::now()).unwrap();
    assert!(core.check_can_subscribe().is_err());
    core.assign_by_hand(set([t1p()]), Instant::now()).unwrap();
    core.begin_poll(Instant::now()).unwrap();
}

/// Java: AutoOffsetResetStrategyTest.testTimestamp
#[test]
fn what_the_broker_is_asked_for() {
    use crate::consumer::driver::spec;
    use crate::offsets::OffsetSpec;
    assert_eq!(spec(OffsetReset::Earliest, 1000), OffsetSpec::Earliest);
    assert_eq!(spec(OffsetReset::Latest, 1000), OffsetSpec::Latest);
    let ago = |millis| OffsetReset::ByDuration(Duration::from_millis(millis));
    assert_eq!(spec(ago(300), 1000), OffsetSpec::Timestamp(700));
    // That was before there were any.
    assert_eq!(spec(ago(u64::MAX), 1000), OffsetSpec::Timestamp(0));
}
