use std::collections::BTreeMap;
use std::time::Duration;

use kafka_client::admin::{ListOffsetsOptions, ListedOffset, OffsetSpec};
use kafka_client::fetcher::IsolationLevel;
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::list_offsets_response::{
    ListOffsetsPartitionResponse, ListOffsetsTopicResponse,
};
use kafka_protocol::messages::{ListOffsetsRequest, ListOffsetsResponse};

use super::mock::Mock;
use super::{code, outcomes, topic, tp};

fn offsets(partitions: &[(i32, i64, i16)]) -> ListOffsetsResponse {
    let partitions = partitions.iter().map(|&(p, offset, error)| {
        ListOffsetsPartitionResponse::default()
            .with_partition_index(p)
            .with_offset(offset)
            .with_timestamp(1000 + offset)
            .with_leader_epoch(5)
            .with_error_code(error)
    });
    let topic = ListOffsetsTopicResponse::default()
        .with_name(topic("a"))
        .with_partitions(partitions.collect());
    ListOffsetsResponse::default().with_topics(vec![topic])
}

/// The partition and timestamp of everything that is asked for.
fn asked(request: &ListOffsetsRequest) -> Vec<(i32, i64)> {
    let partitions = request.topics.iter().flat_map(|t| &t.partitions);
    partitions
        .map(|p| (p.partition_index, p.timestamp))
        .collect()
}

fn with_leaders(leaders: &[i32]) -> Mock {
    let mock = Mock::new();
    mock.state()
        .topics
        .insert("a".to_string(), leaders.to_vec());
    mock
}

fn latest(partitions: &[i32]) -> Vec<((String, i32), OffsetSpec)> {
    partitions
        .iter()
        .map(|&p| (tp("a", p), OffsetSpec::Latest))
        .collect()
}

#[tokio::test(start_paused = true)]
async fn departed_leader_is_forgotten_before_the_lookup_answers() {
    // Let broker-only refreshes proceed in either order with the stalled topic lookup.
    fn stall_lookup(mock: Mock, reached: tokio::sync::oneshot::Sender<()>) {
        use super::mock::Action;
        use kafka_protocol::messages::MetadataRequest;
        let mut reached = Some(reached);
        mock.clone().act::<MetadataRequest>(move |_, _, request| {
            let reached = reached.take().unwrap();
            if request
                .topics
                .as_ref()
                .is_some_and(|topics| !topics.is_empty())
            {
                reached.send(()).unwrap();
                return Action::Reply(Default::default());
            }
            stall_lookup(mock.clone(), reached);
            Action::Reply(mock.state().metadata(&request))
        });
    }

    let mock = with_leaders(&[1]);
    let client = mock.client();
    let admin =
        kafka_client::admin::Admin::new(client.clone()).with_timeout(Duration::from_secs(1));
    mock.on::<ListOffsetsRequest>(|_, _| offsets(&[(0, 100, 0)]));
    let first = admin.list_offsets(latest(&[0])).await.unwrap();
    assert_eq!(first[&tp("a", 0)].as_ref().unwrap().offset, 100);
    mock.state().brokers.remove(&1);
    assert!(
        !client
            .update_metadata(&[])
            .await
            .unwrap()
            .brokers
            .contains_key(&1)
    );
    let (reached, lookup) = tokio::sync::oneshot::channel();
    stall_lookup(mock.clone(), reached);
    tokio::select! {
        biased;
        sent = lookup => sent.unwrap(),
        result = admin.list_offsets(latest(&[0])) => panic!("expected a pending lookup: {result:?}"),
    }
    mock.done();

    // Broker 1 returns, but it no longer leads the partition. No successful lookup
    // has overwritten the old cache entry yet.
    mock.state().brokers.insert(1);
    mock.state().topics.insert("a".into(), vec![0]);
    assert!(
        client
            .update_metadata(&[])
            .await
            .unwrap()
            .brokers
            .contains_key(&1)
    );
    mock.on::<ListOffsetsRequest>(|broker, _| {
        assert_eq!(broker, 0);
        offsets(&[(0, 200, 0)])
    });
    let recovered = admin.list_offsets(latest(&[0])).await.unwrap();
    assert_eq!(recovered[&tp("a", 0)].as_ref().unwrap().offset, 200);
    mock.done();
}

/// Java: KafkaAdminClientTopicTest.testListOffsetsRetriesLookupWhenCachedLeaderLeavesCluster
#[tokio::test(start_paused = true)]
async fn departed_cached_leader() {
    let mock = with_leaders(&[1]);
    let client = mock.client();
    let admin =
        kafka_client::admin::Admin::new(client.clone()).with_timeout(Duration::from_secs(5));
    for (broker, offset) in [(1, 100), (0, 200), (0, 201)] {
        mock.on::<ListOffsetsRequest>(move |node, request| {
            assert_eq!(node, broker);
            assert_eq!(asked(&request), [(0, -1)]);
            offsets(&[(0, offset, 0)])
        });
    }
    let fetch = async || {
        let results = admin.list_offsets(latest(&[0])).await.unwrap();
        results[&tp("a", 0)].as_ref().unwrap().offset
    };
    assert_eq!(fetch().await, 100);
    assert_eq!(mock.lookups(), 1);
    {
        let mut state = mock.state();
        state.brokers.remove(&1);
        state.topics.insert("a".into(), vec![0]);
    }
    let refreshed = client.update_metadata(&[]).await.unwrap();
    assert!(!refreshed.brokers.contains_key(&1));
    assert_eq!(fetch().await, 200);
    assert_eq!(fetch().await, 201);
    assert_eq!(mock.lookups(), 2);
    assert_eq!(mock.seen::<ListOffsetsRequest>(), [1, 0, 0]);
    mock.done();
}

fn listed_topic(name: &str, offset: i64, timestamp: i64, epoch: i32) -> ListOffsetsTopicResponse {
    let partition = ListOffsetsPartitionResponse::default()
        .with_partition_index(0)
        .with_offset(offset)
        .with_timestamp(timestamp)
        .with_leader_epoch(epoch);
    ListOffsetsTopicResponse::default()
        .with_name(topic(name))
        .with_partitions(vec![partition])
}

/// Java: KafkaAdminClientTopicTest.testListOffsetsNonMaxTimestampDowngradedImmediately
#[tokio::test(start_paused = true)]
async fn listed_offset_epochs() {
    for (max, epoch, expected) in [
        (6, 321, Some(321)),
        (3, -1, None),
        (4, -1, None),
        (4, -2, Some(-2)),
        (11, i32::MIN, Some(i32::MIN)),
        (11, 0, Some(0)),
        (11, i32::MAX, Some(i32::MAX)),
    ] {
        let mock = with_leaders(&[0]);
        mock.versions::<ListOffsetsRequest>(0, max);
        mock.act::<ListOffsetsRequest>(move |broker, version, request| {
            assert_eq!((broker, version), (0, max));
            assert_eq!(asked(&request), [(0, -1)]);
            let reply = listed_topic("a", 123, -1, epoch);
            super::mock::Action::Reply(ListOffsetsResponse::default().with_topics(vec![reply]))
        });
        let results = mock.admin().list_offsets(latest(&[0])).await.unwrap();
        let result = results[&tp("a", 0)].as_ref().unwrap();
        assert_eq!(
            (result.offset, result.timestamp, result.leader_epoch),
            (123, -1, expected)
        );
        assert_eq!(mock.seen::<ListOffsetsRequest>(), [0]);
        mock.done();
    }
}

/// Java: KafkaAdminClientTopicTest.testListOffsetsRetriableErrors
#[tokio::test(start_paused = true)]
async fn only_the_failed_offset_is_requested_again() {
    let mock = Mock::new();
    mock.state().topics.insert("foo".into(), vec![0, 0]);
    mock.state().topics.insert("bar".into(), vec![1]);
    for _ in 0..3 {
        mock.on::<ListOffsetsRequest>(|broker, request| {
            assert_eq!(request.topics.len(), 1);
            let replies = match (broker, asked(&request).as_slice()) {
                (0, [(0, -1), (1, -1)]) => {
                    let mut first = listed_topic("foo", 123, -1, 321);
                    first.partitions[0].error_code = code(ResponseError::LeaderNotAvailable);
                    let mut second = listed_topic("foo", 987, -1, 789);
                    second.partitions[0].partition_index = 1;
                    vec![first, second]
                }
                (1, [(0, -1)]) => vec![listed_topic("bar", 456, -1, 654)],
                (0, [(0, -1)]) => vec![listed_topic("foo", 345, -1, 543)],
                other => panic!("unexpected broker and partitions: {other:?}"),
            };
            ListOffsetsResponse::default().with_topics(replies)
        });
    }
    let cases = [
        (tp("foo", 0), 345, 543),
        (tp("foo", 1), 987, 789),
        (tp("bar", 0), 456, 654),
    ];
    let requested = cases
        .iter()
        .map(|(key, ..)| (key.clone(), OffsetSpec::Latest));
    let results = mock.admin().list_offsets(requested).await.unwrap();
    assert_eq!(results.len(), 3);
    for (key, offset, epoch) in cases {
        let result = results[&key].as_ref().unwrap();
        assert_eq!(
            (result.offset, result.timestamp, result.leader_epoch),
            (offset, -1, Some(epoch))
        );
    }
    assert_eq!(mock.lookups(), 2);
    mock.done();
}

/// Java: KafkaAdminClientTopicTest.testListOffsetsNonRetriableErrors
#[tokio::test(start_paused = true)]
async fn denied_offset_is_not_retried() {
    let mock = Mock::new();
    mock.state().topics.insert("foo".into(), vec![0]);
    let denied = ResponseError::TopicAuthorizationFailed;
    mock.on::<ListOffsetsRequest>(move |_, _| {
        let mut reply = listed_topic("foo", -1, -1, -1);
        reply.partitions[0].error_code = code(denied);
        ListOffsetsResponse::default().with_topics(vec![reply])
    });
    let key = tp("foo", 0);
    let requested = [(key.clone(), OffsetSpec::Latest)];
    let results = mock.admin().list_offsets(requested).await.unwrap();
    assert_eq!(outcomes(&results)[&key], Some(denied));
    assert_eq!(mock.seen::<ListOffsetsRequest>(), [0]);
    mock.done();
}

/// Java: KafkaAdminClientTopicTest.testListOffsetsPartialResponse
#[tokio::test(start_paused = true)]
async fn missing_offset_does_not_discard_its_neighbor() {
    let mock = Mock::new();
    mock.state().topics.insert("foo".into(), vec![0, 0]);
    mock.on::<ListOffsetsRequest>(|_, _| {
        ListOffsetsResponse::default().with_topics(vec![listed_topic("foo", 123, -2, 456)])
    });
    let requested = [0, 1].map(|p| (tp("foo", p), OffsetSpec::Latest));
    let results = mock.admin().list_offsets(requested).await.unwrap();
    let result = results[&tp("foo", 0)].as_ref().unwrap();
    assert_eq!(
        (result.offset, result.timestamp, result.leader_epoch),
        (123, -2, Some(456))
    );
    assert_eq!(
        outcomes(&results)[&tp("foo", 1)],
        Some(ResponseError::UnknownServerError)
    );
    let all: Result<Vec<_>, _> = results.into_values().collect();
    assert!(all.is_err());
    mock.done();
}

/// Java: KafkaAdminClientTopicTest.testListOffsets
#[tokio::test(start_paused = true)]
async fn listed_offsets_by_topic() {
    let mock = Mock::new();
    let cases = [
        ("foo", OffsetSpec::Latest, 123, -1, 321),
        ("bar", OffsetSpec::Earliest, 234, -1, 432),
        ("baz", OffsetSpec::Timestamp(500), 345, 123456789, 543),
        ("qux", OffsetSpec::MaxTimestamp, 456, 234567890, 654),
    ];
    for (name, ..) in cases {
        mock.state().topics.insert(name.into(), vec![0]);
    }
    mock.on::<ListOffsetsRequest>(move |broker, request| {
        assert_eq!(broker, 0);
        assert_eq!(request.topics.len(), 4);
        for (name, timestamp) in [("foo", -1), ("bar", -2), ("baz", 500), ("qux", -3)] {
            let t = request
                .topics
                .iter()
                .find(|t| t.name == topic(name))
                .unwrap();
            assert_eq!(t.partitions.len(), 1);
            assert_eq!(t.partitions[0].partition_index, 0);
            assert_eq!(t.partitions[0].timestamp, timestamp);
        }
        let replies = cases.map(|(name, _, offset, timestamp, epoch)| {
            listed_topic(name, offset, timestamp, epoch)
        });
        ListOffsetsResponse::default().with_topics(replies.to_vec())
    });
    let requested = cases.map(|(name, spec, ..)| (tp(name, 0), spec));
    let results = mock.admin().list_offsets(requested).await.unwrap();
    assert_eq!(results.len(), 4);
    assert!(!results.contains_key(&tp("unknown", 0)));
    for (name, _, offset, timestamp, epoch) in cases {
        let result = results[&tp(name, 0)].as_ref().unwrap();
        assert_eq!(
            (result.offset, result.timestamp, result.leader_epoch),
            (offset, timestamp, Some(epoch))
        );
    }
    mock.done();
}

/// Java: KafkaAdminClientTest.testListOffsets, ListOffsetsHandlerTest.testBuildRequestSimple,
/// Java: ListOffsetsHandlerTest.testHandleSuccessfulResponse
#[tokio::test(start_paused = true)]
async fn each_leader_is_asked_for_its_partitions() {
    let mock = with_leaders(&[1, 2, 1]);
    for _ in 0..2 {
        mock.on::<ListOffsetsRequest>(|broker, request| {
            assert_eq!(request.isolation_level, 0);
            assert_eq!(request.replica_id.0, -1);
            match broker {
                1 => {
                    assert_eq!(asked(&request), [(0, -1), (2, 500)]);
                    offsets(&[(0, 10, 0), (2, 20, 0)])
                }
                _ => {
                    assert_eq!(asked(&request), [(1, -2)]);
                    offsets(&[(1, 0, 0)])
                }
            }
        });
    }
    let partitions = [
        (tp("a", 0), OffsetSpec::Latest),
        (tp("a", 1), OffsetSpec::Earliest),
        (tp("a", 2), OffsetSpec::Timestamp(500)),
    ];
    let results = mock.admin().list_offsets(partitions).await.unwrap();
    let expected = ListedOffset {
        offset: 10,
        timestamp: 1010,
        leader_epoch: Some(5),
    };
    assert_eq!(*results[&tp("a", 0)].as_ref().unwrap(), expected);
    assert_eq!(results[&tp("a", 2)].as_ref().unwrap().offset, 20);
    mock.done();
}

/// Java: ListOffsetsHandlerTest.testBuildRequestMultipleTopicsWithReadCommitted,
/// Java: ListOffsetsHandlerTest.testBuildRequestAllowedVersions,
/// Java: ListOffsetsHandlerTest.testBuildRequestWithDefaultApiTimeoutMs,
/// Java: ListOffsetsHandlerTest.testBuildRequestWithTimeoutMs
#[tokio::test(start_paused = true)]
async fn the_request_carries_isolation_and_time() {
    let mock = with_leaders(&[1]);
    mock.on::<ListOffsetsRequest>(|_, request| {
        assert_eq!(request.isolation_level, 1);
        // As in Java, the time of the whole call, not of one request.
        assert_eq!(request.timeout_ms, 60_000);
        offsets(&[(0, 1, 0)])
    });
    mock.on::<ListOffsetsRequest>(|_, request| {
        assert_eq!(request.timeout_ms, 3_000);
        offsets(&[(0, 1, 0)])
    });
    let admin = mock.admin();
    let options = ListOffsetsOptions {
        isolation_level: IsolationLevel::ReadCommitted,
    };
    let results = admin.list_offsets_with(latest(&[0]), options).await;
    assert!(results.unwrap()[&tp("a", 0)].is_ok());
    let admin = admin.with_timeout(Duration::from_secs(3));
    let results = admin.list_offsets(latest(&[0])).await.unwrap();
    assert!(results[&tp("a", 0)].is_ok());
    mock.done();
}

/// Java: KafkaAdminClientTest.testListOffsetsRetriableErrors,
/// Java: KafkaAdminClientTest.testListOffsetsWithLeaderChange,
/// Java: ListOffsetsHandlerTest.testHandleRetriablePartitionTimeoutResponse,
/// Java: ListOffsetsHandlerTest.testHandleLookupRetriablePartitionInvalidMetadataResponse
#[tokio::test(start_paused = true)]
async fn a_leader_that_is_slow_is_asked_again_and_one_that_has_moved_is_looked_up() {
    let mock = with_leaders(&[1, 1]);
    let state = mock.clone();
    mock.on::<ListOffsetsRequest>(move |_, _| {
        state.state().topics.insert("a".to_string(), vec![2, 1]);
        let moved = code(ResponseError::NotLeaderOrFollower);
        let slow = code(ResponseError::RequestTimedOut);
        offsets(&[(0, -1, moved), (1, -1, slow)])
    });
    for _ in 0..2 {
        mock.on::<ListOffsetsRequest>(|broker, request| {
            let partition = asked(&request)[0].0;
            assert_eq!(broker, if partition == 0 { 2 } else { 1 });
            offsets(&[(partition, 7, 0)])
        });
    }
    let results = mock.admin().list_offsets(latest(&[0, 1])).await.unwrap();
    assert!(results.values().all(Result::is_ok), "{results:?}");
    assert_eq!(mock.lookups(), 2);
    mock.done();
}

#[tokio::test(start_paused = true)]
async fn only_leader_errors_remap_list_offsets() {
    use ResponseError::*;
    for (error, expected) in [
        (UnknownTopicOrPartition, 1),
        (ReplicaNotAvailable, 1),
        (KafkaStorageError, 1),
        (LeaderNotAvailable, 2),
        (NotLeaderOrFollower, 2),
    ] {
        let mock = with_leaders(&[1]);
        let state = mock.clone();
        mock.on::<ListOffsetsRequest>(move |broker, _| {
            assert_eq!(broker, 1);
            state.state().topics.insert("a".to_string(), vec![2]);
            offsets(&[(0, -1, code(error))])
        });
        mock.on::<ListOffsetsRequest>(|broker, _| offsets(&[(0, i64::from(broker), 0)]));
        let results = mock.admin().list_offsets(latest(&[0])).await.unwrap();
        let offset = results[&tp("a", 0)].as_ref().unwrap().offset;
        assert_eq!(offset, expected, "{error:?}");
        assert_eq!(mock.lookups(), expected as usize);
        mock.done();
    }
}

/// Java: KafkaAdminClientTest.testListOffsetsNonRetriableErrors,
/// Java: KafkaAdminClientTest.testListOffsetsPartialResponse,
/// Java: ListOffsetsHandlerTest.testHandleUnexpectedPartitionErrorResponse,
/// Java: ListOffsetsHandlerTest.testHandleResponseSanityCheck
#[tokio::test(start_paused = true)]
async fn a_partition_can_fail_or_be_left_out() {
    let mock = with_leaders(&[1, 1, 1]);
    let denied = ResponseError::TopicAuthorizationFailed;
    mock.on::<ListOffsetsRequest>(move |_, _| offsets(&[(0, 1, 0), (1, -1, code(denied))]));
    let results = mock.admin().list_offsets(latest(&[0, 1, 2])).await;
    let results = outcomes(&results.unwrap());
    let expected = BTreeMap::from([
        (tp("a", 0), None),
        (tp("a", 1), Some(denied)),
        (tp("a", 2), Some(ResponseError::UnknownServerError)),
    ]);
    assert_eq!(results, expected);
    mock.done();
}

/// Java: KafkaAdminClientTopicTest.testListOffsetsMetadataNonRetriableErrors
#[tokio::test(start_paused = true)]
async fn topic_lookup_failure_takes_precedence_over_partition_errors() {
    let unknown = ResponseError::UnknownTopicOrPartition;
    let denied = ResponseError::TopicAuthorizationFailed;
    for (error, partition) in [
        (denied, code(denied)),
        (unknown, 0),
        (unknown, code(unknown)),
        (unknown, code(ResponseError::LeaderNotAvailable)),
    ] {
        let mock = with_leaders(&[0]);
        let client = mock.client();
        client.update_metadata(&[]).await.unwrap();
        mock.lookup_errors(code(error), partition);
        let admin = kafka_client::admin::Admin::new(client);
        let results = admin.list_offsets(latest(&[0])).await.unwrap();
        assert_eq!(outcomes(&results)[&tp("a", 0)], Some(error));
        assert!(mock.seen::<ListOffsetsRequest>().is_empty());
        assert_eq!(mock.lookups(), 0); // No unscripted topic lookup.
        mock.done();
    }
}

/// Java: KafkaAdminClientTopicTest.testListOffsetsMetadataRetriableErrors
#[tokio::test(start_paused = true)]
async fn partition_unknown_after_a_leader_error_retries_the_lookup() {
    let mock = with_leaders(&[0, 1]);
    let client = mock.client();
    client.update_metadata(&[]).await.unwrap();
    let unavailable = code(ResponseError::LeaderNotAvailable);
    mock.lookup_errors(unavailable, unavailable);
    mock.lookup_errors(0, code(ResponseError::UnknownTopicOrPartition));
    for _ in 0..2 {
        mock.on::<ListOffsetsRequest>(|broker, request| {
            assert_eq!(asked(&request), [(broker, -1)]);
            let mut reply = match broker {
                0 => listed_topic("a", 345, -1, 543),
                1 => listed_topic("a", 789, -1, 987),
                _ => panic!("unexpected leader {broker}"),
            };
            reply.partitions[0].partition_index = broker;
            ListOffsetsResponse::default().with_topics(vec![reply])
        });
    }
    let admin = kafka_client::admin::Admin::new(client);
    let results = admin.list_offsets(latest(&[0, 1])).await.unwrap();
    for (p, offset, epoch) in [(0, 345, 543), (1, 789, 987)] {
        let result = results[&tp("a", p)].as_ref().unwrap();
        assert_eq!(
            (result.offset, result.timestamp, result.leader_epoch),
            (offset, -1, Some(epoch))
        );
    }
    assert_eq!(mock.lookups(), 1); // The successful lookup after both scripts.
    mock.done();
}

/// Java: KafkaAdminClientTest.testListOffsetsMetadataRetriableErrors,
/// Java: KafkaAdminClientTest.testListOffsetsMetadataNonRetriableErrors
#[tokio::test(start_paused = true)]
async fn a_topic_that_is_not_there_fails_without_waiting() {
    let mock = Mock::new();
    let start = tokio::time::Instant::now();
    let results = mock.admin().list_offsets(latest(&[0])).await.unwrap();
    let unknown = Some(ResponseError::UnknownTopicOrPartition);
    assert_eq!(outcomes(&results)[&tp("a", 0)], unknown);
    assert!(start.elapsed() < Duration::from_secs(1));
    mock.done();
}

/// Java: KafkaAdminClientTopicTest.testListOffsetsHandlesFulfillmentTimeouts
#[tokio::test(start_paused = true)]
async fn partition_retry_limit() {
    for succeeds in [false, true] {
        let mock = with_leaders(&[0, 0]);
        for attempt in 0..3 {
            mock.on::<ListOffsetsRequest>(move |_, request| {
                if attempt == 0 {
                    assert_eq!(asked(&request), [(0, -1), (1, -1)]);
                } else {
                    assert_eq!(asked(&request), [(0, -1)]);
                }
                let first = if succeeds && attempt == 2 {
                    listed_topic("a", 789, -1, 987)
                } else {
                    let mut failed = listed_topic("a", -1, -1, -1);
                    failed.partitions[0].error_code = code(ResponseError::RequestTimedOut);
                    failed
                };
                let mut second = listed_topic("a", 345, -1, 543);
                second.partitions[0].partition_index = 1;
                ListOffsetsResponse::default().with_topics(vec![first, second])
            });
        }
        let admin = mock.admin().with_partition_retries(2);
        let start = tokio::time::Instant::now();
        let results = admin.list_offsets(latest(&[0, 1])).await.unwrap();
        assert!(start.elapsed() < Duration::from_secs(5));
        let first = &results[&tp("a", 0)];
        if succeeds {
            let result = first.as_ref().unwrap();
            assert_eq!(
                (result.offset, result.timestamp, result.leader_epoch),
                (789, -1, Some(987))
            );
        } else {
            let error = first.as_ref().unwrap_err();
            assert!(matches!(error, kafka_client::Error::Timeout(_)));
            assert_eq!(error.code(), None);
        }
        let result = results[&tp("a", 1)].as_ref().unwrap();
        assert_eq!(
            (result.offset, result.timestamp, result.leader_epoch),
            (345, -1, Some(543))
        );
        assert_eq!(mock.seen::<ListOffsetsRequest>(), [0, 0, 0]);
        mock.done();
    }
}

#[tokio::test(start_paused = true)]
async fn lookup_does_not_reset_a_brokers_retry_count() {
    let mock = with_leaders(&[1]);
    mock.on::<ListOffsetsRequest>(|_, _| offsets(&[(0, -1, code(ResponseError::RequestTimedOut))]));
    mock.on::<ListOffsetsRequest>(|_, _| {
        offsets(&[(0, -1, code(ResponseError::NotLeaderOrFollower))])
    });
    let admin = mock.admin().with_partition_retries(1);
    let results = admin.list_offsets(latest(&[0])).await.unwrap();
    assert!(results[&tp("a", 0)].as_ref().unwrap_err().is_timeout());
    assert_eq!(mock.seen::<ListOffsetsRequest>(), [1, 1]);
    assert_eq!(mock.lookups(), 2);
    mock.done();
}

#[tokio::test(start_paused = true)]
async fn missing_leader_exhausts_lookup() {
    // Broker 4 has no address. A new lookup would exceed the lookup budget.
    let mock = with_leaders(&[4]);
    let admin = mock.admin().with_partition_retries(0);
    let results = admin.list_offsets(latest(&[0])).await.unwrap();
    let error = results[&tp("a", 0)].as_ref().unwrap_err();
    assert!(error.is_timeout());
    assert!(!error.is_disconnect());
    assert_eq!(error.code(), Some(ResponseError::LeaderNotAvailable));
    assert_eq!(mock.lookups(), 1);
    assert!(mock.seen::<ListOffsetsRequest>().is_empty());
    mock.done();
}

#[tokio::test(start_paused = true)]
async fn zero_retries_prevents_a_second_lookup() {
    let mock = with_leaders(&[1]);
    let client = mock.client();
    client.update_metadata(&[]).await.unwrap();
    mock.lookup_errors(code(ResponseError::LeaderNotAvailable), 0);
    let admin = kafka_client::admin::Admin::new(client).with_partition_retries(0);
    let results = admin.list_offsets(latest(&[0])).await.unwrap();
    assert!(results[&tp("a", 0)].as_ref().unwrap_err().is_timeout());
    assert_eq!(mock.lookups(), 0);
    assert!(mock.seen::<ListOffsetsRequest>().is_empty());
    mock.done();
}

/// Java: KafkaAdminClientTest.testListOffsetsHandlesFulfillmentTimeouts
#[tokio::test(start_paused = true)]
async fn a_request_without_an_answer_is_sent_to_the_leader_of_now() {
    let mock = with_leaders(&[1]);
    let state = mock.clone();
    mock.act::<ListOffsetsRequest>(move |_, _, _| {
        state.state().topics.insert("a".to_string(), vec![2]);
        super::mock::Action::Silent
    });
    mock.on::<ListOffsetsRequest>(|broker, _| {
        assert_eq!(broker, 2);
        offsets(&[(0, 3, 0)])
    });
    let results = mock.admin().list_offsets(latest(&[0])).await.unwrap();
    assert_eq!(results[&tp("a", 0)].as_ref().unwrap().offset, 3);
    mock.done();
}

/// Java: KafkaAdminClientTopicTest.testListOffsetsMaxTimestampUnsupportedSingleOffsetSpec
/// Java: KafkaAdminClientTopicTest.testListOffsetsUnsupportedNonMaxTimestamp
#[tokio::test(start_paused = true)]
async fn unsupported_single_offset_is_not_sent() {
    for (max, spec) in [(6, OffsetSpec::MaxTimestamp), (0, OffsetSpec::Latest)] {
        let mock = with_leaders(&[0]);
        mock.versions::<ListOffsetsRequest>(0, max);
        let key = tp("a", 0);
        let requested = [(key.clone(), spec)];
        let results = mock.admin().list_offsets(requested).await.unwrap();
        assert!(matches!(
            results[&key],
            Err(kafka_client::Error::UnsupportedVersion(_))
        ));
        assert!(mock.seen::<ListOffsetsRequest>().is_empty());
        mock.done();
    }
}

/// Java: KafkaAdminClientTopicTest.testListOffsetsMaxTimestampUnsupportedMultipleOffsetSpec
/// Java: KafkaAdminClientTest.testListOffsetsMaxTimestampUnsupportedSingleOffsetSpec,
/// Java: KafkaAdminClientTest.testListOffsetsMaxTimestampUnsupportedMultipleOffsetSpec,
/// Java: KafkaAdminClientTest.testListOffsetsNonMaxTimestampDowngradedImmediately,
/// Java: KafkaAdminClientTest.testListOffsetsUnsupportedNonMaxTimestamp,
/// Java: ListOffsetsHandlerTest.testHandleResponseUnsupportedVersion
#[tokio::test(start_paused = true)]
async fn what_an_old_broker_cannot_say_fails_alone() {
    let mock = with_leaders(&[1, 1]);
    mock.versions::<ListOffsetsRequest>(1, 6);
    mock.act::<ListOffsetsRequest>(|broker, version, request| {
        assert_eq!((broker, version), (1, 6));
        assert_eq!(asked(&request), [(1, -1)]);
        let mut reply = listed_topic("a", 345, -1, 543);
        reply.partitions[0].partition_index = 1;
        super::mock::Action::Reply(ListOffsetsResponse::default().with_topics(vec![reply]))
    });
    let admin = mock.admin();
    let partitions = [
        (tp("a", 0), OffsetSpec::MaxTimestamp),
        (tp("a", 1), OffsetSpec::Latest),
    ];
    let results = admin.list_offsets(partitions).await.unwrap();
    let unsupported = |r: &Result<ListedOffset, kafka_client::Error>| {
        matches!(r, Err(kafka_client::Error::UnsupportedVersion(_)))
    };
    assert!(unsupported(&results[&tp("a", 0)]), "{results:?}");
    let result = results[&tp("a", 1)].as_ref().unwrap();
    assert_eq!(
        (result.offset, result.timestamp, result.leader_epoch),
        (345, -1, Some(543))
    );
    assert_eq!(mock.seen::<ListOffsetsRequest>(), [1]);

    // Without one that asks for the highest timestamp, all fail.
    mock.versions::<ListOffsetsRequest>(0, 0);
    let results = mock.admin().list_offsets(latest(&[0, 1])).await.unwrap();
    assert!(results.values().all(unsupported), "{results:?}");
    mock.done();
}

#[tokio::test(start_paused = true)]
async fn list_offsets_negotiates_the_latest_common_version() {
    use kafka_client::{Consumer, ConsumerConfig};
    for max in [10, 11, 12] {
        let mock = with_leaders(&[1]);
        mock.versions::<ListOffsetsRequest>(1, max);
        for _ in 0..4 {
            mock.act::<ListOffsetsRequest>(move |_, version, request| {
                assert_eq!(version, max.min(11));
                assert_eq!(asked(&request), [(0, -1)]);
                assert!(request.timeout_ms > 0);
                super::mock::Action::Reply(offsets(&[(0, 1, 0)]))
            });
        }
        let results = mock.admin().list_offsets(latest(&[0])).await.unwrap();
        assert_eq!(results[&tp("a", 0)].as_ref().unwrap().offset, 1);
        let client = mock.client();
        assert_eq!(client.list_offset("a", 0, -1, false).await.unwrap(), 1);
        let ends = client.end_offsets(&[("a", 0)]).await.unwrap();
        assert_eq!(ends[&tp("a", 0)], 1);
        let mut consumer = Consumer::new(client, ConsumerConfig::default()).unwrap();
        let ends = consumer.end_offsets(&[tp("a", 0)]).await.unwrap();
        assert_eq!(ends[&tp("a", 0)], 1);
        assert_eq!(mock.seen::<ListOffsetsRequest>().len(), 4);
        mock.done();
    }
}

#[tokio::test(start_paused = true)]
async fn special_timestamps_need_support_on_direct_calls() {
    use kafka_client::offsets::OffsetSpec::Timestamp;
    for (timestamp, max) in [(-3, 6), (-4, 7), (-5, 8), (-6, 10)] {
        let mock = with_leaders(&[1, 1]);
        mock.versions::<ListOffsetsRequest>(1, max);
        let client = mock.client();
        let one = client.list_offset("a", 0, timestamp, false).await;
        assert!(
            matches!(one, Err(kafka_client::Error::UnsupportedVersion(_))),
            "{one:?}"
        );
        let specs = [("a", 0, Timestamp(42)), ("a", 1, Timestamp(timestamp))];
        let both = client
            .offsets(&specs, IsolationLevel::ReadUncommitted, None)
            .await;
        assert!(
            matches!(both, Err(kafka_client::Error::UnsupportedVersion(_))),
            "{both:?}"
        );
        assert!(mock.seen::<ListOffsetsRequest>().is_empty());
        mock.done();
    }
}

#[tokio::test(start_paused = true)]
async fn isolation_needs_version_two() {
    let mock = with_leaders(&[1]);
    mock.versions::<ListOffsetsRequest>(1, 1);
    let client = mock.client();
    let result = client.list_offset("a", 0, -1, true).await;
    assert!(
        matches!(&result, Err(kafka_client::Error::UnsupportedVersion(message)) if message.contains("2 to 11 are needed")),
        "{result:?}"
    );
    assert!(mock.seen::<ListOffsetsRequest>().is_empty());
    mock.on::<ListOffsetsRequest>(|_, request| {
        assert_eq!(request.isolation_level, 0);
        let mut reply = offsets(&[(0, 1, 0)]);
        reply.topics[0].partitions[0].leader_epoch = -1;
        reply
    });
    assert_eq!(client.list_offset("a", 0, -1, false).await.unwrap(), 1);
    mock.done();
}

/// Java: KafkaAdminClientTopicTest.testListOffsetsEarliestLocalSpecMinVersion,
/// Java: KafkaAdminClientTopicTest.testListOffsetsLatestTierSpecSpecMinVersion
/// Java: KafkaAdminClientTopicTest.testListOffsetsEarliestPendingUploadSpecSpecMinVersion
#[tokio::test(start_paused = true)]
async fn tiered_storage_needs_a_broker_that_knows_it() {
    for (spec, oldest, wire) in [
        (OffsetSpec::EarliestLocal, 8, -4),
        (OffsetSpec::LatestTiered, 9, -5),
        (OffsetSpec::EarliestPendingUpload, 11, -6),
        (OffsetSpec::Timestamp(-6), 11, -6),
    ] {
        let mock = with_leaders(&[1]);
        mock.versions::<ListOffsetsRequest>(1, oldest - 1);
        let results = mock.admin().list_offsets([(tp("a", 0), spec)]).await;
        assert!(matches!(
            results.unwrap()[&tp("a", 0)],
            Err(kafka_client::Error::UnsupportedVersion(_))
        ));
        mock.versions::<ListOffsetsRequest>(1, oldest);
        mock.act::<ListOffsetsRequest>(move |_, version, request| {
            assert_eq!(version, oldest);
            assert_eq!(asked(&request), [(0, wire)]);
            super::mock::Action::Reply(offsets(&[(0, -1, 0)]))
        });
        let results = mock.admin().list_offsets([(tp("a", 0), spec)]).await;
        assert_eq!(results.unwrap()[&tp("a", 0)].as_ref().unwrap().offset, -1);
        mock.done();
    }
}

/// Java: KafkaAdminClientTopicTest.testListOffsetsWithLeaderChange
/// Java: KafkaAdminClientTopicTest.testListOffsetsWithMultiplePartitionsLeaderChange
#[tokio::test(start_paused = true)]
async fn moved_partitions_follow_their_new_leaders() {
    for partitions in [vec![0], vec![0, 1]] {
        let split = partitions.len() == 2;
        let mock = with_leaders(&vec![0; partitions.len()]);
        let state = mock.clone();
        mock.on::<ListOffsetsRequest>(move |broker, request| {
            assert_eq!(broker, 0);
            let mut first = listed_topic("a", 345, -1, 543);
            first.partitions[0].error_code = code(ResponseError::NotLeaderOrFollower);
            let mut replies = vec![first];
            if split {
                assert_eq!(asked(&request), [(0, -1), (1, -1)]);
                let mut second = listed_topic("a", 123, -2, 456);
                second.partitions[0].partition_index = 1;
                second.partitions[0].error_code = code(ResponseError::LeaderNotAvailable);
                replies.push(second);
            } else {
                assert_eq!(asked(&request), [(0, -1)]);
            }
            let leaders = if split { vec![1, 2] } else { vec![1] };
            state.state().topics.insert("a".into(), leaders);
            ListOffsetsResponse::default().with_topics(replies)
        });
        for _ in &partitions {
            mock.on::<ListOffsetsRequest>(move |broker, request| {
                assert!(broker == 1 || (split && broker == 2));
                assert_eq!(asked(&request), [(broker - 1, -1)]);
                let mut reply = if split && broker == 1 {
                    listed_topic("a", 345, -1, 543)
                } else {
                    listed_topic("a", 123, -2, 456)
                };
                reply.partitions[0].partition_index = broker - 1;
                ListOffsetsResponse::default().with_topics(vec![reply])
            });
        }
        let requested = latest(&partitions);
        let results = mock.admin().list_offsets(requested).await.unwrap();
        let fields = |p| {
            let result = results[&tp("a", p)].as_ref().unwrap();
            (result.offset, result.timestamp, result.leader_epoch)
        };
        if split {
            assert_eq!(fields(0), (345, -1, Some(543)));
            assert_eq!(fields(1), (123, -2, Some(456)));
        } else {
            assert_eq!(fields(0), (123, -2, Some(456)));
        }
        assert_eq!(mock.lookups(), 2);
        mock.done();
    }
}

/// Java: KafkaAdminClientTest.testListOffsetsWithMultiplePartitionsLeaderChange
#[tokio::test(start_paused = true)]
async fn leaders_that_have_moved_are_looked_up_together() {
    let mock = with_leaders(&[1, 1]);
    let state = mock.clone();
    mock.on::<ListOffsetsRequest>(move |_, _| {
        state.state().topics.insert("a".to_string(), vec![2, 2]);
        let moved = code(ResponseError::NotLeaderOrFollower);
        offsets(&[(0, -1, moved), (1, -1, moved)])
    });
    mock.on::<ListOffsetsRequest>(|broker, request| {
        assert_eq!(broker, 2);
        assert_eq!(asked(&request), [(0, -1), (1, -1)]);
        offsets(&[(0, 5, 0), (1, 6, 0)])
    });
    let results = mock.admin().list_offsets(latest(&[0, 1])).await.unwrap();
    assert!(results.values().all(Result::is_ok), "{results:?}");
    assert_eq!(mock.lookups(), 2);
    mock.done();
}
