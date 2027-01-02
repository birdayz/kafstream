//! From Apache Kafka 4.1.1: `AdminApiDriverTest`, `CoordinatorStrategyTest`, `PartitionLeaderStrategyTest`, see
//! `LICENSE-kafka`.

use kafka_protocol::messages::find_coordinator_response::Coordinator as Found;
use kafka_protocol::messages::metadata_response::{
    MetadataResponsePartition, MetadataResponseTopic,
};
use kafka_protocol::messages::{BrokerId, FindCoordinatorResponse, MetadataResponse};

use super::*;

const BACKOFF: Duration = Duration::from_millis(100);

fn driver(keys: &[(&'static str, Route)]) -> (Driver<&'static str, i32>, Instant) {
    let now = Instant::now();
    let deadline = now + Duration::from_secs(60);
    let backoff = |attempts: u32| BACKOFF * (attempts + 1);
    (
        Driver::new(keys.iter().cloned(), now, deadline, backoff),
        now,
    )
}

fn group(id: &str) -> Route {
    Route::Coordinator(Coordinator::Group, id.to_string())
}

fn scopes<K>(due: &[Due<K>]) -> Vec<Scope> {
    due.iter().map(|d| d.scope.clone()).collect()
}

fn done<K, V>(done: Vec<(K, Result<V>)>) -> Reply<K, V> {
    Reply {
        done,
        ..Default::default()
    }
}

fn unmap<K, V>(unmap: Vec<K>) -> Reply<K, V> {
    Reply {
        unmap,
        ..Default::default()
    }
}

fn error(error: ResponseError) -> Error {
    refused("test", error, "")
}

fn broker(id: i32) -> Scope {
    Scope::Node(Node::Broker(id))
}

const COORDINATORS: Scope = Scope::Coordinators(0);

/// Java: PartitionLeaderStrategyIntegrationTest.testRetryLookupForStaleCachedLeader
#[test]
fn departed_cached_leader() {
    let (mut d, now) = driver(&[("a", Route::Leader(("a".into(), 0)))]);
    d.known(|_| Some(1));
    let due = d.poll();
    assert_eq!(scopes(&due), [broker(1)]);
    assert_eq!(due[0].keys, ["a"]);
    d.retry_lookup(&due[0].keys, now);
    d.failed(
        &broker(1),
        &due[0].keys,
        error(ResponseError::LeaderNotAvailable),
        now,
    );
    assert!(!d.is_done());
    let next = d.poll();
    assert_eq!(scopes(&next), [Scope::Leaders]);
    assert_eq!(next[0].keys, ["a"]);
    assert_eq!(next[0].not_before, now);
    d.found(&Scope::Leaders, &["a"], vec![("a", Ok(0))], now);
    let retry = d.poll();
    assert_eq!(scopes(&retry), [broker(0)]);
    assert_eq!(retry[0].not_before, now + BACKOFF);
}

/// Java: AdminApiDriverTest.testRetryLookupIsNoOpForFixedBrokerStrategy
#[test]
fn departed_fixed_broker() {
    let (mut d, now) = driver(&[("a", Route::Broker(1))]);
    let due = d.poll();
    assert_eq!(scopes(&due), [broker(1)]);
    d.retry_lookup(&due[0].keys, now);
    assert_eq!(d.pending["a"].node, Some(Node::Broker(1)));
    d.failed(
        &broker(1),
        &due[0].keys,
        error(ResponseError::LeaderNotAvailable),
        now,
    );
    let retry = d.poll();
    assert_eq!(scopes(&retry), [broker(1)]);
    assert_eq!(retry[0].not_before, now + BACKOFF);
}

/// Java: AdminApiDriverTest.testCoalescedLookup
#[test]
fn keys_of_a_lookup_go_out_together() {
    let (mut d, now) = driver(&[("a", group("a")), ("b", group("b"))]);
    let due = d.poll();
    assert_eq!(scopes(&due), [COORDINATORS]);
    assert_eq!(due[0].keys, ["a", "b"]);
    d.found(
        &COORDINATORS,
        &due[0].keys,
        vec![("a", Ok(1)), ("b", Ok(2))],
        now,
    );
    assert_eq!(scopes(&d.poll()), [broker(1), broker(2)]);
}

/// Java: AdminApiDriverTest.testCoalescedFulfillment
#[test]
fn keys_of_one_broker_share_a_request() {
    let (mut d, now) = driver(&[("a", group("a")), ("b", group("b"))]);
    let due = d.poll();
    d.found(
        &COORDINATORS,
        &due[0].keys,
        vec![("a", Ok(1)), ("b", Ok(1))],
        now,
    );
    let due = d.poll();
    assert_eq!(scopes(&due), [broker(1)]);
    assert_eq!(due[0].keys, ["a", "b"]);
    assert!(d.poll().is_empty(), "one request of a scope at a time");
    d.replied(
        &broker(1),
        &due[0].keys,
        done(vec![("a", Ok(1)), ("b", Ok(2))]),
        now,
    );
    assert!(d.is_done());
}

/// Java: AdminApiDriverTest.testKeyLookupFailure
#[test]
fn a_key_whose_lookup_fails_does_not_hold_up_the_others() {
    let (mut d, now) = driver(&[("a", group("a")), ("b", group("b"))]);
    let due = d.poll();
    let denied = error(ResponseError::GroupAuthorizationFailed);
    let found = vec![("a", Err(denied)), ("b", Ok(1))];
    d.found(&COORDINATORS, &due[0].keys, found, now);
    let due = d.poll();
    assert_eq!(due[0].keys, ["b"]);
    d.replied(&broker(1), &due[0].keys, done(vec![("b", Ok(7))]), now);
    let results = d.into_results();
    let code = results["a"].as_ref().unwrap_err().code();
    assert_eq!(code, Some(ResponseError::GroupAuthorizationFailed));
    assert_eq!(*results["b"].as_ref().unwrap(), 7);
}

/// Java: AdminApiDriverTest.testKeyLookupRetry, AdminApiDriverTest.testLookupRetryBookkeeping
#[test]
fn a_lookup_without_an_answer_for_a_key_is_repeated_at_once() {
    let (mut d, now) = driver(&[("a", group("a"))]);
    for _ in 0..3 {
        let due = d.poll();
        assert_eq!((scopes(&due), due[0].not_before), (vec![COORDINATORS], now));
        d.found(&COORDINATORS, &due[0].keys, Vec::new(), now);
    }
}

/// Java: AdminApiDriverTest.testStaticMapping
#[test]
fn a_key_for_a_known_broker_needs_no_lookup() {
    let (mut d, _) = driver(&[("a", Route::Broker(1)), ("b", Route::Broker(2))]);
    assert_eq!(scopes(&d.poll()), [broker(1), broker(2)]);
}

/// Java: AdminApiDriverTest.testCoalescedStaticAndDynamicFulfillment
#[test]
fn keys_that_were_looked_up_join_those_of_a_known_broker() {
    let (mut d, now) = driver(&[("a", group("a")), ("b", Route::Broker(1))]);
    let due = d.poll();
    assert_eq!(scopes(&due), [COORDINATORS, broker(1)]);
    d.replied(&broker(1), &due[1].keys, Reply::default(), now);
    d.found(&COORDINATORS, &due[0].keys, vec![("a", Ok(1))], now);
    assert_eq!(d.poll()[0].keys, ["a", "b"]);
}

/// Java: AdminApiDriverTest.testFulfillmentFailure
#[test]
fn an_error_that_cannot_pass_fails_the_keys() {
    let (mut d, now) = driver(&[("a", Route::Broker(1))]);
    let due = d.poll();
    let unknown = error(ResponseError::UnknownServerError);
    d.failed(&broker(1), &due[0].keys, unknown, now);
    assert!(d.poll().is_empty());
    let code = d.into_results()["a"].as_ref().unwrap_err().code();
    assert_eq!(code, Some(ResponseError::UnknownServerError));
}

/// Java: AdminApiDriverTest.testFulfillmentRetry, AdminApiDriverTest.testFulfillmentRetryBookkeeping
#[test]
fn each_attempt_waits_longer() {
    let (mut d, mut now) = driver(&[("a", Route::Broker(1))]);
    for attempt in 1..4 {
        let due = d.poll();
        assert_eq!(due[0].keys, ["a"]);
        d.replied(&broker(1), &due[0].keys, Reply::default(), now);
        let due = d.poll();
        assert_eq!(due[0].not_before, now + BACKOFF * attempt);
        d.replied(&broker(1), &[], Reply::default(), now);
        now = due[0].not_before;
    }
}

/// Java: AdminApiDriverTest.testFulfillmentUnmapping
#[test]
fn a_key_whose_coordinator_has_moved_is_looked_up_again() {
    let (mut d, now) = driver(&[("a", group("a"))]);
    let due = d.poll();
    d.found(&COORDINATORS, &due[0].keys, vec![("a", Ok(1))], now);
    let due = d.poll();
    d.replied(&broker(1), &due[0].keys, unmap(vec!["a"]), now);
    let due = d.poll();
    assert_eq!((scopes(&due), due[0].not_before), (vec![COORDINATORS], now));
    d.found(&COORDINATORS, &due[0].keys, vec![("a", Ok(2))], now);
    let due = d.poll();
    assert_eq!(scopes(&due), [broker(2)]);
    assert_eq!(due[0].not_before, now + BACKOFF);
}

/// Java: AdminApiDriverTest.testRecoalescedLookup
#[test]
fn keys_that_come_back_are_looked_up_together() {
    let (mut d, now) = driver(&[("a", group("a")), ("b", group("b"))]);
    let due = d.poll();
    d.found(
        &COORDINATORS,
        &due[0].keys,
        vec![("a", Ok(1)), ("b", Ok(2))],
        now,
    );
    let due = d.poll();
    d.replied(&broker(1), &due[0].keys, unmap(vec!["a"]), now);
    d.replied(&broker(2), &due[1].keys, unmap(vec!["b"]), now);
    let due = d.poll();
    assert_eq!(scopes(&due), [COORDINATORS]);
    assert_eq!(due[0].keys, ["a", "b"]);
}

/// Java: AdminApiDriverTest.testRetryLookupAfterDisconnect
#[test]
fn a_lost_connection_to_a_coordinator_means_looking_it_up_again() {
    let (mut d, now) = driver(&[("a", group("a")), ("b", Route::Broker(1))]);
    let due = d.poll();
    d.found(&COORDINATORS, &due[0].keys, vec![("a", Ok(1))], now);
    d.replied(&broker(1), &due[1].keys, Reply::default(), now);
    let due = d.poll();
    d.failed(&broker(1), &due[0].keys, Error::Closed, now);
    let due = d.poll();
    assert_eq!(scopes(&due), [COORDINATORS, broker(1)]);
    assert_eq!(due[0].keys, ["a"]);
    assert_eq!(due[1].keys, ["b"], "its broker is fixed");
}

/// Java: AdminApiDriverTest.testRetryLookupAndDisableBatchAfterNoBatchedFindCoordinatorsException
#[test]
fn an_old_broker_is_asked_for_one_coordinator_at_a_time() {
    let (mut d, _) = driver(&[("a", group("a")), ("b", group("b"))]);
    d.poll();
    d.unbatch(&COORDINATORS);
    let one = |id: &str| Scope::Coordinator(0, id.to_string());
    assert_eq!(scopes(&d.poll()), [one("a"), one("b")]);
}

/// Java: AdminApiDriverTest.testFulfillmentFailureUnsupportedVersion,
/// Java: AdminApiDriverTest.testFulfillmentRetriableUnsupportedVersion
#[test]
fn an_api_may_give_some_keys_another_try_after_an_unsupported_version() {
    let (mut d, now) = driver(&[("a", Route::Broker(1)), ("b", Route::Broker(1))]);
    let due = d.poll();
    let unsupported = Error::UnsupportedVersion("no".into());
    let reply = Reply {
        done: vec![("a", Err(unsupported))],
        more: true,
        ..Default::default()
    };
    d.replied(&broker(1), &due[0].keys, reply, now);
    let due = d.poll();
    assert_eq!(due[0].keys, ["b"]);
    assert_eq!(due[0].not_before, now);
}

#[test]
fn what_is_left_at_the_deadline_fails_with_the_last_error() {
    let (mut d, now) = driver(&[("a", Route::Broker(1)), ("b", Route::Broker(2))]);
    let due = d.poll();
    d.failed(&broker(1), &due[0].keys, Error::Closed, now);
    d.expire(now + Duration::from_secs(59));
    assert!(!d.is_done());
    d.expire(now + Duration::from_secs(60));
    let results = d.into_results();
    assert!(matches!(results["a"], Err(Error::GaveUp(_))), "{results:?}");
    assert!(
        matches!(results["b"], Err(Error::Timeout(_))),
        "{results:?}"
    );
}

fn keys(ids: &[&'static str]) -> Vec<(&'static str, String)> {
    ids.iter().map(|id| (*id, id.to_string())).collect()
}

/// Java: CoordinatorStrategyTest.testBuildOldLookupRequest, CoordinatorStrategyTest.testBuildLookupRequest
#[test]
fn the_request_for_coordinators_fits_the_version() {
    let old = coordinators_request(&keys(&["a"]), 0, 3);
    assert_eq!((old.key.as_str(), old.key_type), ("a", 0));
    assert!(old.coordinator_keys.is_empty());
    let new = coordinators_request(&keys(&["a", "b"]), 1, 4);
    assert_eq!((new.key.as_str(), new.key_type), ("", 1));
    assert_eq!(new.coordinator_keys, [str_bytes("a"), str_bytes("b")]);
}

fn old_answer(error: i16) -> FindCoordinatorResponse {
    FindCoordinatorResponse::default()
        .with_error_code(error)
        .with_node_id(BrokerId(1))
}

fn new_answer(id: &str, error: i16) -> FindCoordinatorResponse {
    let found = Found::default()
        .with_key(str_bytes(id))
        .with_error_code(error)
        .with_node_id(BrokerId(1));
    FindCoordinatorResponse::default().with_coordinators(vec![found])
}

fn answers(
    response: impl Fn(i16) -> FindCoordinatorResponse,
    version: i16,
    error: i16,
) -> Vec<Result<i32, Option<ResponseError>>> {
    let found = coordinators(&keys(&["a"]), &response(error), version);
    found
        .into_iter()
        .map(|(_, r)| r.map_err(|e| e.code()))
        .collect()
}

/// Java: CoordinatorStrategyTest.testSuccessfulOldCoordinatorLookup,
/// Java: CoordinatorStrategyTest.testSuccessfulCoordinatorLookup, CoordinatorStrategyTest.testRetriableOldCoordinatorLookup,
/// Java: CoordinatorStrategyTest.testRetriableCoordinatorLookup, CoordinatorStrategyTest.testFatalErrorOldLookupResponses,
/// Java: CoordinatorStrategyTest.testFatalErrorLookupResponses
#[test]
fn coordinators_are_found_tried_again_or_given_up() {
    for version in [3, 4] {
        let response = |e| match version {
            3 => old_answer(e),
            _ => new_answer("a", e),
        };
        assert_eq!(answers(response, version, 0), [Ok(1)]);
        for again in [
            ResponseError::CoordinatorLoadInProgress,
            ResponseError::CoordinatorNotAvailable,
        ] {
            assert_eq!(answers(response, version, again.code()), []);
        }
        for fatal in [
            ResponseError::TransactionalIdAuthorizationFailed,
            ResponseError::GroupAuthorizationFailed,
            ResponseError::UnknownServerError,
        ] {
            assert_eq!(answers(response, version, fatal.code()), [Err(Some(fatal))]);
        }
    }
}

fn partition(topic: &str, p: i32) -> (&'static str, TopicPartition) {
    let key = match (topic, p) {
        ("a", 0) => "a0",
        ("a", 1) => "a1",
        ("b", 0) => "b0",
        _ => panic!("not in these tests"),
    };
    (key, (topic.to_string(), p))
}

/// Java: PartitionLeaderStrategyTest.testBuildLookupRequest
#[test]
fn the_request_for_leaders_names_each_topic_once() {
    let partitions = [partition("b", 0), partition("a", 0), partition("a", 1)];
    let request = leaders_request(partitions.map(|(_, p)| p));
    let names: Vec<_> = request
        .topics
        .unwrap()
        .iter()
        .map(|t| t.name.as_ref().unwrap().0.to_string())
        .collect();
    assert_eq!(names, ["a", "b"]);
    assert!(!request.allow_auto_topic_creation);
}

fn metadata(topic_error: i16, partitions: &[(i32, i16, i32)]) -> MetadataResponse {
    let partitions = partitions.iter().map(|&(p, error, leader)| {
        MetadataResponsePartition::default()
            .with_partition_index(p)
            .with_error_code(error)
            .with_leader_id(BrokerId(leader))
    });
    let topic = MetadataResponseTopic::default()
        .with_name(Some(topic_name("a")))
        .with_error_code(topic_error)
        .with_partitions(partitions.collect());
    MetadataResponse::default().with_topics(vec![topic])
}

type Located = Vec<(&'static str, Result<i32, Option<ResponseError>>)>;

fn located(response: MetadataResponse, tolerate: bool) -> Located {
    let found = leaders(&[partition("a", 0)], &response, tolerate);
    found
        .into_iter()
        .map(|(k, r)| (k, r.map_err(|e| e.code())))
        .collect()
}

/// Java: PartitionLeaderStrategyTest.testPartitionSuccessfullyMapped,
/// Java: PartitionLeaderStrategyTest.testIgnoreUnrequestedPartitions, PartitionLeaderStrategyTest.testRetryIfLeaderUnknown
#[test]
fn leaders_of_the_asked_partitions_are_found() {
    let both = metadata(0, &[(0, 0, 5), (1, 0, 6)]);
    assert_eq!(located(both, true), [("a0", Ok(5))]);
    assert_eq!(located(metadata(0, &[(0, 0, -1)]), true), []);
}

/// Java: PartitionLeaderStrategyTest.testRetriablePartitionErrors,
/// Java: PartitionLeaderStrategyTest.testRetriableTopicErrors, PartitionLeaderStrategyTest.testUnexpectedPartitionError,
/// Java: PartitionLeaderStrategyTest.testUnexpectedTopicError, PartitionLeaderStrategyTest.testInvalidTopicError,
/// Java: PartitionLeaderStrategyTest.testTopicAuthorizationFailure
#[test]
fn errors_of_a_lookup_are_tried_again_or_given_up() {
    use ResponseError::*;
    for error in [NotLeaderOrFollower, ReplicaNotAvailable, LeaderNotAvailable] {
        assert_eq!(located(metadata(0, &[(0, error.code(), 5)]), true), []);
    }
    for error in [
        UnknownTopicOrPartition,
        LeaderNotAvailable,
        BrokerNotAvailable,
    ] {
        assert_eq!(located(metadata(error.code(), &[]), true), []);
    }
    let fails = |error: ResponseError| [("a0", Err(Some(error)))];
    for error in [
        InvalidTopicException,
        TopicAuthorizationFailed,
        UnknownServerError,
    ] {
        assert_eq!(located(metadata(error.code(), &[]), true), fails(error));
    }
    let partition_error = metadata(0, &[(0, UnknownServerError.code(), 5)]);
    assert_eq!(located(partition_error, true), fails(UnknownServerError));
    // ListOffsets does not wait for a topic that there is not.
    let unknown = metadata(UnknownTopicOrPartition.code(), &[]);
    assert_eq!(located(unknown, false), fails(UnknownTopicOrPartition));
}
