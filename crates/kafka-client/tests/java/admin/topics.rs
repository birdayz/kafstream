use std::collections::BTreeMap;
use std::time::Duration;

use kafka_client::Error;
use kafka_client::admin::{
    CreatePartitionsOptions, CreateTopicsOptions, DeleteTopicsOptions, ElectionType, NewPartitions,
    NewTopic, PartitionReassignment,
};
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::alter_partition_reassignments_response::{
    ReassignablePartitionResponse, ReassignableTopicResponse,
};
use kafka_protocol::messages::create_partitions_response::CreatePartitionsTopicResult;
use kafka_protocol::messages::create_topics_response::CreatableTopicResult;
use kafka_protocol::messages::delete_records_response::{
    DeleteRecordsPartitionResult, DeleteRecordsTopicResult,
};
use kafka_protocol::messages::delete_topics_response::DeletableTopicResult;
use kafka_protocol::messages::describe_cluster_response::DescribeClusterBroker;
use kafka_protocol::messages::describe_topic_partitions_response::{
    Cursor, DescribeTopicPartitionsResponsePartition, DescribeTopicPartitionsResponseTopic,
};
use kafka_protocol::messages::elect_leaders_response::{PartitionResult, ReplicaElectionResult};
use kafka_protocol::messages::list_partition_reassignments_response::{
    OngoingPartitionReassignment, OngoingTopicReassignment,
};
use kafka_protocol::messages::{
    AlterPartitionReassignmentsRequest, AlterPartitionReassignmentsResponse, BrokerId,
    CreatePartitionsRequest, CreatePartitionsResponse, CreateTopicsRequest, CreateTopicsResponse,
    DeleteRecordsRequest, DeleteRecordsResponse, DeleteTopicsRequest, DeleteTopicsResponse,
    DescribeClusterRequest, DescribeClusterResponse, DescribeTopicPartitionsRequest,
    DescribeTopicPartitionsResponse, ElectLeadersRequest, ElectLeadersResponse,
    ListPartitionReassignmentsRequest, ListPartitionReassignmentsResponse, MetadataRequest,
};

use super::mock::{Mock, topic_id};
use super::{code, outcomes, str_bytes, topic, tp};

fn created(name: &str, error: i16) -> CreatableTopicResult {
    CreatableTopicResult::default()
        .with_name(topic(name))
        .with_error_code(error)
}

fn create_response(throttle_ms: i32, topics: &[(&str, i16)]) -> CreateTopicsResponse {
    CreateTopicsResponse::default()
        .with_throttle_time_ms(throttle_ms)
        .with_topics(topics.iter().map(|&(t, e)| created(t, e)).collect())
}

fn names(request: &CreateTopicsRequest) -> Vec<&str> {
    request.topics.iter().map(|t| t.name.0.as_str()).collect()
}

fn new_topics(names: &[&str]) -> Vec<NewTopic> {
    names.iter().map(|n| NewTopic::new(*n, 1, 1)).collect()
}

fn assigned(name: &str) -> NewTopic {
    NewTopic::assigned(name, BTreeMap::from([(0, vec![0, 1, 2])]))
}

fn assert_assignment(request: &CreateTopicsRequest, expected: &[&str]) {
    assert_eq!(names(request), expected);
    for t in &request.topics {
        assert_eq!((t.num_partitions, t.replication_factor), (-1, -1));
        assert_eq!(t.assignments.len(), 1);
        assert_eq!(t.assignments[0].partition_index, 0);
        assert_eq!(t.assignments[0].broker_ids, [0, 1, 2].map(BrokerId));
    }
}

const QUOTA: ResponseError = ResponseError::ThrottlingQuotaExceeded;
const EXISTS: ResponseError = ResponseError::TopicAlreadyExists;

/// Java: KafkaAdminClientTopicTest.testCreateTopics
/// Java: KafkaAdminClientTest.testCreateTopics
#[tokio::test(start_paused = true)]
async fn topics_are_created_by_the_controller() {
    let mock = Mock::new();
    mock.state().controller = 2;
    mock.on::<CreateTopicsRequest>(|broker, request| {
        assert_eq!(broker, 2);
        assert_assignment(&request, &["a"]);
        let t = &request.topics[0];
        assert_eq!(t.configs[0].name.as_str(), "cleanup.policy");
        let result = created("a", 0)
            .with_topic_id(topic_id("a"))
            .with_num_partitions(1)
            .with_replication_factor(3);
        CreateTopicsResponse::default().with_topics(vec![result])
    });
    let new = assigned("a").config("cleanup.policy", "compact");
    let admin = mock.admin().with_timeout(Duration::from_secs(10));
    let results = admin.create_topics([new]).await.unwrap();
    let topic = results["a"].as_ref().unwrap();
    assert_eq!(topic.id, topic_id("a"));
    assert_eq!(topic.metadata.as_ref().unwrap().replication_factor, 3);
    mock.done();
}

/// Java: KafkaAdminClientTopicTest.testCreateTopicsPartialResponse
/// Java: KafkaAdminClientTest.testCreateTopicsPartialResponse
#[tokio::test(start_paused = true)]
async fn a_topic_that_the_response_leaves_out_fails() {
    let mock = Mock::new();
    mock.on::<CreateTopicsRequest>(|_, request| {
        assert_assignment(&request, &["a", "b"]);
        create_response(0, &[("a", 0)])
    });
    let admin = mock.admin().with_timeout(Duration::from_secs(10));
    let results = admin.create_topics([assigned("a"), assigned("b")]).await;
    let failed = Some(ResponseError::UnknownServerError);
    let expected = BTreeMap::from([("a".to_string(), None), ("b".to_string(), failed)]);
    assert_eq!(outcomes(&results.unwrap()), expected);
    mock.done();
}

/// Java: KafkaAdminClientTopicTest.testCreateTopicsHandleNotControllerException
/// Java: KafkaAdminClientTest.testCreateTopicsHandleNotControllerException
#[tokio::test(start_paused = true)]
async fn a_new_controller_is_found() {
    let mock = Mock::new();
    let state = mock.clone();
    mock.on::<CreateTopicsRequest>(move |broker, request| {
        assert_assignment(&request, &["a"]);
        assert_eq!(broker, 0);
        state.state().controller = 1;
        create_response(0, &[("a", code(ResponseError::NotController))])
    });
    mock.on::<CreateTopicsRequest>(|broker, request| {
        assert_assignment(&request, &["a"]);
        assert_eq!(broker, 1);
        create_response(0, &[("a", 0)])
    });
    let admin = mock.admin().with_timeout(Duration::from_secs(10));
    let results = admin.create_topics([assigned("a")]).await.unwrap();
    assert!(results["a"].is_ok(), "{results:?}");
    mock.done();
}

/// Java: KafkaAdminClientTopicTest.testCreateTopicsRetryThrottlingExceptionWhenEnabled
/// Java: KafkaAdminClientTest.testCreateTopicsRetryThrottlingExceptionWhenEnabled
#[tokio::test(start_paused = true)]
async fn only_the_topics_that_wait_for_a_quota_are_sent_again() {
    let mock = Mock::new();
    mock.on::<CreateTopicsRequest>(|_, request| {
        assert_eq!(names(&request), ["a", "b", "c"]);
        create_response(1000, &[("a", 0), ("b", code(QUOTA)), ("c", code(EXISTS))])
    });
    mock.on::<CreateTopicsRequest>(|_, request| {
        assert_eq!(names(&request), ["b"]);
        create_response(1000, &[("b", code(QUOTA))])
    });
    mock.on::<CreateTopicsRequest>(|_, request| {
        assert_eq!(names(&request), ["b"]);
        create_response(0, &[("b", 0)])
    });
    let start = tokio::time::Instant::now();
    let results = mock
        .admin()
        .create_topics(new_topics(&["a", "b", "c"]))
        .await;
    let results = outcomes(&results.unwrap());
    assert_eq!(results["a"], None);
    assert_eq!(results["b"], None);
    assert_eq!(results["c"], Some(EXISTS));
    // The broker has asked for a second each time.
    assert!(
        start.elapsed() >= Duration::from_secs(2),
        "{:?}",
        start.elapsed()
    );
    mock.done();
}

fn quota_ms<T>(result: &Result<T, Error>) -> i32 {
    match result {
        Err(Error::ThrottlingQuotaExceeded {
            throttle_time_ms, ..
        }) => *throttle_time_ms,
        _ => panic!("expected a topic quota error"),
    }
}

/// Java: KafkaAdminClientTopicTest.testCreateTopicsDontRetryThrottlingExceptionWhenDisabled
/// Java: KafkaAdminClientTest.testCreateTopicsDontRetryThrottlingExceptionWhenDisabled
#[tokio::test(start_paused = true)]
async fn a_quota_can_be_an_error_right_away() {
    let mock = Mock::new();
    mock.on::<CreateTopicsRequest>(|_, request| {
        assert_eq!(names(&request), ["a", "b", "c"]);
        create_response(1000, &[("a", 0), ("b", code(QUOTA)), ("c", code(EXISTS))])
    });
    let options = CreateTopicsOptions {
        retry_on_quota_violation: false,
        ..Default::default()
    };
    let topics = new_topics(&["a", "b", "c"]);
    let results = mock.admin().create_topics_with(topics, options).await;
    let results = results.unwrap();
    assert_eq!(quota_ms(&results["b"]), 1000);
    let results = outcomes(&results);
    assert_eq!(results["a"], None);
    assert_eq!(results["b"], Some(QUOTA));
    assert_eq!(results["c"], Some(EXISTS));
    mock.done();
}

/// Java: KafkaAdminClientTopicTest.testCreateTopicsRetryThrottlingExceptionWhenEnabledUntilRequestTimeOut
/// Java: KafkaAdminClientTest.testCreateTopicsRetryThrottlingExceptionWhenEnabledUntilRequestTimeOut
#[tokio::test(start_paused = true)]
async fn a_quota_that_never_has_room_is_the_error_at_the_end() {
    let mock = Mock::new();
    mock.on::<CreateTopicsRequest>(|_, request| {
        assert_eq!(names(&request), ["a", "b", "c"]);
        create_response(1000, &[("a", 0), ("b", code(QUOTA)), ("c", code(EXISTS))])
    });
    mock.on::<CreateTopicsRequest>(|_, request| {
        assert_eq!(names(&request), ["b"]);
        create_response(1000, &[("b", code(QUOTA))])
    });
    mock.act::<CreateTopicsRequest>(|_, _, request| {
        assert_eq!(names(&request), ["b"]);
        super::mock::Action::Silent
    });
    let admin = mock.admin().with_timeout(Duration::from_secs(20));
    let results = admin.create_topics(new_topics(&["a", "b", "c"])).await;
    let results = results.unwrap();
    assert_eq!(quota_ms(&results["b"]), 0);
    let results = outcomes(&results);
    assert_eq!(results["a"], None);
    assert_eq!(results["b"], Some(QUOTA));
    assert_eq!(results["c"], Some(EXISTS));
    mock.done();
}

#[tokio::test(start_paused = true)]
async fn quota_time_from_latest_reply() {
    let mock = Mock::new();
    mock.on::<CreateTopicsRequest>(|_, _| create_response(1000, &[("a", code(QUOTA))]));
    let latest = std::sync::Arc::new(parking_lot::Mutex::new(None));
    let sent = latest.clone();
    mock.on::<CreateTopicsRequest>(move |_, _| {
        *sent.lock() = Some(tokio::time::Instant::now());
        let error = created("a", code(QUOTA)).with_error_message(Some(str_bytes("last refusal")));
        CreateTopicsResponse::default()
            .with_throttle_time_ms(5000)
            .with_topics(vec![error])
    });
    let admin = mock.admin().with_timeout(Duration::from_secs(3));
    let results = admin.create_topics(new_topics(&["a"])).await.unwrap();
    let elapsed = latest.lock().unwrap().elapsed().as_millis() as i32;
    assert!((1..5000).contains(&elapsed));
    assert_eq!(quota_ms(&results["a"]), 5000 - elapsed);
    let error = results["a"].as_ref().unwrap_err();
    assert!(error.to_string().contains("last refusal"));
    assert_eq!(error.is_retriable(), QUOTA.is_retriable());
    mock.done();
}

fn deleted(name: &str, error: i16) -> DeletableTopicResult {
    DeletableTopicResult::default()
        .with_name(Some(topic(name)))
        .with_topic_id(topic_id(name))
        .with_error_code(error)
}

fn delete_response(throttle_ms: i32, topics: &[(&str, i16)]) -> DeleteTopicsResponse {
    DeleteTopicsResponse::default()
        .with_throttle_time_ms(throttle_ms)
        .with_responses(topics.iter().map(|&(t, e)| deleted(t, e)).collect())
}

fn expect_delete(request: &DeleteTopicsRequest, by_id: bool, names: &[&str]) {
    assert!(request.topic_names.is_empty());
    assert_eq!(request.topics.len(), names.len());
    for (key, name) in request.topics.iter().zip(names) {
        if by_id {
            assert_eq!(key.name, None);
            assert_eq!(key.topic_id, topic_id(name));
        } else {
            assert_eq!(key.name, Some(topic(name)));
            assert!(key.topic_id.is_nil());
        }
    }
}

fn delete_reply(by_id: bool, delay: i32, topics: &[(&str, i16)]) -> DeleteTopicsResponse {
    let mut reply = delete_response(delay, topics);
    for result in &mut reply.responses {
        if by_id {
            result.name = None;
        } else {
            result.topic_id = Default::default();
        }
    }
    reply
}

/// Java: KafkaAdminClientTopicTest.testDeleteTopics
/// Java: KafkaAdminClientTopicTest.testDeleteTopicsPartialResponse
#[tokio::test(start_paused = true)]
async fn delete_topic_results() {
    for by_id in [false, true] {
        let mock = Mock::new();
        let admin = mock.admin();
        let unknown = if by_id {
            ResponseError::UnknownTopicId
        } else {
            ResponseError::UnknownTopicOrPartition
        };
        for error in [
            None,
            Some(ResponseError::TopicDeletionDisabled),
            Some(unknown),
        ] {
            mock.on::<DeleteTopicsRequest>(move |_, request| {
                expect_delete(&request, by_id, &["a"]);
                delete_reply(by_id, 0, &[("a", error.map_or(0, code))])
            });
            if by_id {
                let results = admin.delete_topics_by_id([topic_id("a")]).await.unwrap();
                assert_eq!(outcomes(&results)[&topic_id("a")], error);
            } else {
                let results = admin.delete_topics(["a"]).await.unwrap();
                assert_eq!(outcomes(&results)["a"], error);
            }
        }
        mock.on::<DeleteTopicsRequest>(move |_, request| {
            expect_delete(&request, by_id, &["a", "b"]);
            delete_reply(by_id, 1000, &[("a", 0)])
        });
        let missing = Some(ResponseError::UnknownServerError);
        if by_id {
            let results = admin.delete_topics_by_id(["a", "b"].map(topic_id)).await;
            let results = outcomes(&results.unwrap());
            assert_eq!(results[&topic_id("a")], None);
            assert_eq!(results[&topic_id("b")], missing);
        } else {
            let results = outcomes(&admin.delete_topics(["a", "b"]).await.unwrap());
            assert_eq!(results["a"], None);
            assert_eq!(results["b"], missing);
        }
        mock.done();
    }
}

/// Java: KafkaAdminClientTopicTest.testDeleteTopicsRetryThrottlingExceptionWhenEnabled
/// Java: KafkaAdminClientTopicTest.testDeleteTopicsDontRetryThrottlingExceptionWhenDisabled
/// Java: KafkaAdminClientTopicTest.testDeleteTopicsRetryThrottlingExceptionWhenEnabledUntilRequestTimeOut
#[tokio::test(start_paused = true)]
async fn delete_topic_quota_retries() {
    for by_id in [false, true] {
        let terminal = if by_id {
            ResponseError::UnknownTopicId
        } else {
            EXISTS
        };
        for (retry, timeout) in [(true, false), (false, false), (true, true)] {
            let mock = Mock::new();
            let names = ["a", "b", "c"];
            mock.on::<DeleteTopicsRequest>(move |_, request| {
                expect_delete(&request, by_id, &names);
                let results = [("a", 0), ("b", code(QUOTA)), ("c", code(terminal))];
                delete_reply(by_id, 1000, &results)
            });
            if retry {
                mock.on::<DeleteTopicsRequest>(move |_, request| {
                    expect_delete(&request, by_id, &["b"]);
                    delete_reply(by_id, 1000, &[("b", code(QUOTA))])
                });
                mock.act::<DeleteTopicsRequest>(move |_, _, request| {
                    expect_delete(&request, by_id, &["b"]);
                    if timeout {
                        super::mock::Action::Silent
                    } else {
                        super::mock::Action::Reply(delete_reply(by_id, 0, &[("b", 0)]))
                    }
                });
            }
            let options = DeleteTopicsOptions {
                retry_on_quota_violation: retry,
            };
            let admin = mock.admin().with_timeout(Duration::from_secs(10));
            let [a, b, c] = if by_id {
                let mut results = admin
                    .delete_topics_by_id_with(names.map(topic_id), options)
                    .await
                    .unwrap();
                names.map(|n| results.remove(&topic_id(n)).unwrap())
            } else {
                let mut results = admin.delete_topics_with(names, options).await.unwrap();
                names.map(|n| results.remove(n).unwrap())
            };
            a.unwrap();
            assert_eq!(c.unwrap_err().code(), Some(terminal));
            if retry && !timeout {
                b.unwrap();
            } else {
                assert_eq!(quota_ms(&b), if retry { 0 } else { 1000 });
                assert_eq!(b.unwrap_err().code(), Some(QUOTA));
            }
            assert_eq!(
                mock.seen::<DeleteTopicsRequest>().len(),
                if retry { 3 } else { 1 }
            );
            mock.done();
        }
    }
}

/// Java: KafkaAdminClientTest.testDeleteTopics, KafkaAdminClientTest.testDeleteTopicsPartialResponse
#[tokio::test(start_paused = true)]
async fn topics_are_deleted_by_name_and_by_id() {
    let mock = Mock::new();
    let denied = ResponseError::TopicDeletionDisabled;
    mock.on::<DeleteTopicsRequest>(move |_, request| {
        assert_eq!(request.topics.len(), 3);
        delete_response(0, &[("a", 0), ("b", code(denied))])
    });
    let admin = mock.admin();
    let results = admin.delete_topics(["a", "b", "c"]).await.unwrap();
    let results = outcomes(&results);
    assert_eq!(results["a"], None);
    assert_eq!(results["b"], Some(denied));
    assert_eq!(results["c"], Some(ResponseError::UnknownServerError));

    mock.on::<DeleteTopicsRequest>(|_, request| {
        let ids: Vec<_> = request.topics.iter().map(|t| t.topic_id).collect();
        assert_eq!(ids, [topic_id("a"), topic_id("b")]);
        delete_response(0, &[("a", 0)])
    });
    let results = admin
        .delete_topics_by_id([topic_id("a"), topic_id("b")])
        .await;
    let results = outcomes(&results.unwrap());
    assert_eq!(results[&topic_id("a")], None);
    assert_eq!(
        results[&topic_id("b")],
        Some(ResponseError::UnknownServerError)
    );
    mock.done();
}

/// Java: KafkaAdminClientTest.testDeleteTopicsRetryThrottlingExceptionWhenEnabled,
/// Java: KafkaAdminClientTest.testDeleteTopicsDontRetryThrottlingExceptionWhenDisabled,
/// Java: KafkaAdminClientTest.testDeleteTopicsRetryThrottlingExceptionWhenEnabledUntilRequestTimeOut
#[tokio::test(start_paused = true)]
async fn deleting_waits_for_quotas_as_creating_does() {
    let mock = Mock::new();
    let first = |_, _: DeleteTopicsRequest| delete_response(1000, &[("a", 0), ("b", code(QUOTA))]);
    mock.on::<DeleteTopicsRequest>(first);
    mock.on::<DeleteTopicsRequest>(|_, request| {
        assert_eq!(request.topics.len(), 1);
        delete_response(0, &[("b", 0)])
    });
    let admin = mock.admin();
    let results = admin.delete_topics(["a", "b"]).await.unwrap();
    assert!(results.values().all(Result::is_ok), "{results:?}");

    mock.on::<DeleteTopicsRequest>(first);
    let options = DeleteTopicsOptions {
        retry_on_quota_violation: false,
    };
    let results = admin.delete_topics_with(["a", "b"], options).await;
    let results = results.unwrap();
    assert_eq!(quota_ms(&results["b"]), 1000);
    assert_eq!(outcomes(&results)["b"], Some(QUOTA));

    mock.on::<DeleteTopicsRequest>(first);
    mock.silent::<DeleteTopicsRequest>();
    let short = admin.with_timeout(Duration::from_secs(20));
    let results = short.delete_topics(["a", "b"]).await.unwrap();
    assert_eq!(outcomes(&results)["b"], Some(QUOTA));
    assert_eq!(quota_ms(&results["b"]), 0);
    mock.done();
}

#[tokio::test(start_paused = true)]
async fn quota_time_by_id() {
    let id = topic_id("a");
    for (retry, delay, expected) in [(false, 1000, 1000), (false, -1, -1), (true, 1000, 0)] {
        let mock = Mock::new();
        mock.on::<DeleteTopicsRequest>(move |_, request| {
            assert_eq!(request.topics[0].topic_id, id);
            let result = deleted("a", code(QUOTA)).with_name(None);
            DeleteTopicsResponse::default()
                .with_throttle_time_ms(delay)
                .with_responses(vec![result])
        });
        if retry {
            mock.silent::<DeleteTopicsRequest>();
        }
        let options = DeleteTopicsOptions {
            retry_on_quota_violation: retry,
        };
        let admin = mock.admin().with_timeout(Duration::from_secs(3));
        let results = admin.delete_topics_by_id_with([id], options).await.unwrap();
        assert_eq!(outcomes(&results)[&id], Some(QUOTA));
        assert_eq!(quota_ms(&results[&id]), expected);
        mock.done();
    }
}

fn partitions_response(throttle_ms: i32, topics: &[(&str, i16)]) -> CreatePartitionsResponse {
    let results = topics.iter().map(|&(t, error)| {
        CreatePartitionsTopicResult::default()
            .with_name(topic(t))
            .with_error_code(error)
    });
    CreatePartitionsResponse::default()
        .with_throttle_time_ms(throttle_ms)
        .with_results(results.collect())
}

fn more(topics: &[&str]) -> Vec<(String, NewPartitions)> {
    let more = |t: &&str| (t.to_string(), NewPartitions::increase_to(3));
    topics.iter().map(more).collect()
}

/// Java: KafkaAdminClientTopicTest.testCreatePartitions
#[tokio::test(start_paused = true)]
async fn partition_assignments_and_errors() {
    let mock = Mock::new();
    let invalid = ResponseError::InvalidTopicException;
    mock.on::<CreatePartitionsRequest>(move |_, request| {
        let [a, b] = request.topics.as_slice() else {
            panic!("expected two topics")
        };
        assert_eq!((&a.name, a.count), (&topic("a"), 3));
        assert!(a.assignments.is_none());
        assert_eq!((&b.name, b.count), (&topic("b"), 3));
        let assignments = b.assignments.as_ref().unwrap();
        assert_eq!(assignments.len(), 2);
        assert_eq!(assignments[0].broker_ids, [BrokerId(2)]);
        assert_eq!(assignments[1].broker_ids, [BrokerId(3)]);
        let mut reply = partitions_response(1000, &[("b", code(invalid)), ("a", 0)]);
        reply.results[0].error_message = Some(str_bytes("some detailed reason"));
        reply
    });
    let explicit = NewPartitions {
        total_count: 3,
        assignments: Some(vec![vec![2], vec![3]]),
    };
    let counts = [("a", NewPartitions::increase_to(3)), ("b", explicit)];
    let results = mock.admin().create_partitions(counts).await.unwrap();
    results["a"].as_ref().unwrap();
    let error = results["b"].as_ref().unwrap_err();
    assert_eq!(error.code(), Some(invalid));
    assert!(
        matches!(error, Error::Broker { message: Some(m), .. } if &**m == "some detailed reason")
    );
    mock.done();
}

/// Java: KafkaAdminClientTopicTest.testCreatePartitionsRetryThrottlingExceptionWhenEnabled
/// Java: KafkaAdminClientTopicTest.testCreatePartitionsDontRetryThrottlingExceptionWhenDisabled
/// Java: KafkaAdminClientTopicTest.testCreatePartitionsRetryThrottlingExceptionWhenEnabledUntilRequestTimeOut
#[tokio::test(start_paused = true)]
async fn partition_quota_retries() {
    use super::mock::Action;
    for (retry, timeout) in [(true, false), (false, false), (true, true)] {
        let mock = Mock::new();
        let attempts = if retry { 3 } else { 1 };
        for attempt in 0..attempts {
            mock.act::<CreatePartitionsRequest>(move |_, _, request| {
                let counts: Vec<_> = request
                    .topics
                    .iter()
                    .map(|t| (t.name.0.as_str(), t.count))
                    .collect();
                if attempt == 0 {
                    assert_eq!(counts, [("a", 1), ("b", 2), ("c", 3)]);
                    return Action::Reply(partitions_response(
                        1000,
                        &[("a", 0), ("b", code(QUOTA)), ("c", code(EXISTS))],
                    ));
                }
                assert_eq!(counts, [("b", 2)]);
                if attempt == 1 {
                    Action::Reply(partitions_response(1000, &[("b", code(QUOTA))]))
                } else if timeout {
                    Action::Silent
                } else {
                    Action::Reply(partitions_response(0, &[("b", 0)]))
                }
            });
        }
        let options = CreatePartitionsOptions {
            retry_on_quota_violation: retry,
            ..Default::default()
        };
        let counts =
            [("a", 1), ("b", 2), ("c", 3)].map(|(name, n)| (name, NewPartitions::increase_to(n)));
        let admin = mock.admin().with_timeout(Duration::from_secs(10));
        let results = admin.create_partitions_with(counts, options).await.unwrap();
        let codes = outcomes(&results);
        assert_eq!(codes["a"], None);
        assert_eq!(codes["c"], Some(EXISTS));
        if retry && !timeout {
            assert_eq!(codes["b"], None);
        } else {
            assert_eq!(codes["b"], Some(QUOTA));
            assert_eq!(quota_ms(&results["b"]), if retry { 0 } else { 1000 });
        }
        assert_eq!(mock.seen::<CreatePartitionsRequest>().len(), attempts);
        mock.done();
    }
}

/// Java: KafkaAdminClientTest.testCreatePartitions,
/// Java: KafkaAdminClientTest.testCreatePartitionsRetryThrottlingExceptionWhenEnabled,
/// Java: KafkaAdminClientTest.testCreatePartitionsDontRetryThrottlingExceptionWhenDisabled,
/// Java: KafkaAdminClientTest.testCreatePartitionsRetryThrottlingExceptionWhenEnabledUntilRequestTimeOut
#[tokio::test(start_paused = true)]
async fn partitions_are_added_and_quotas_are_waited_for() {
    let mock = Mock::new();
    let first = |_, _: CreatePartitionsRequest| {
        let exists = code(ResponseError::InvalidPartitions);
        partitions_response(1000, &[("a", 0), ("b", code(QUOTA)), ("c", exists)])
    };
    mock.on::<CreatePartitionsRequest>(first);
    mock.on::<CreatePartitionsRequest>(|_, request| {
        assert_eq!(request.topics.len(), 1);
        assert_eq!(request.topics[0].count, 3);
        partitions_response(0, &[("b", 0)])
    });
    let admin = mock.admin();
    let results = admin.create_partitions(more(&["a", "b", "c"])).await;
    let results = outcomes(&results.unwrap());
    assert_eq!(results["a"], None);
    assert_eq!(results["b"], None);
    assert_eq!(results["c"], Some(ResponseError::InvalidPartitions));

    mock.on::<CreatePartitionsRequest>(first);
    let options = CreatePartitionsOptions {
        retry_on_quota_violation: false,
        ..Default::default()
    };
    let results = admin
        .create_partitions_with(more(&["a", "b", "c"]), options)
        .await;
    let results = results.unwrap();
    assert_eq!(quota_ms(&results["b"]), 1000);
    assert_eq!(outcomes(&results)["b"], Some(QUOTA));

    mock.on::<CreatePartitionsRequest>(first);
    mock.silent::<CreatePartitionsRequest>();
    let short = admin.with_timeout(Duration::from_secs(20));
    let results = short.create_partitions(more(&["a", "b", "c"])).await;
    let results = results.unwrap();
    assert_eq!(quota_ms(&results["b"]), 0);
    assert_eq!(outcomes(&results)["b"], Some(QUOTA));
    mock.done();
}

/// Java: KafkaAdminClientTopicTest.testInvalidTopicNames
/// Java: KafkaAdminClientTest.testInvalidTopicNames
#[tokio::test(start_paused = true)]
async fn a_topic_without_a_name_is_not_sent() {
    // Java also checks null, which cannot be passed as a Rust string.
    let mock = Mock::new();
    let admin = mock.admin();
    let deleted = admin.delete_topics([""]).await.unwrap();
    let described = admin.describe_topics([""]).await.unwrap();
    let created = admin
        .create_topics([NewTopic::new("", 1, 1)])
        .await
        .unwrap();
    let partitions = admin
        .alter_partition_reassignments([(tp("", 0), None)])
        .await
        .unwrap();
    for error in [
        partitions[&tp("", 0)].as_ref().unwrap_err(),
        deleted[""].as_ref().unwrap_err(),
        described[""].as_ref().unwrap_err(),
        created[""].as_ref().unwrap_err(),
    ] {
        assert_eq!(error.code(), Some(ResponseError::InvalidTopicException));
        let Error::Broker { message, .. } = error else {
            panic!("expected a topic error: {error}");
        };
        assert_eq!(
            message.as_deref(),
            Some("The given topic name '' cannot be represented in a request.")
        );
    }
    assert!(mock.seen::<MetadataRequest>().is_empty());
    assert!(mock.seen::<DescribeClusterRequest>().is_empty());
    assert!(mock.seen::<DescribeTopicPartitionsRequest>().is_empty());
    assert!(mock.seen::<DeleteTopicsRequest>().is_empty());
    assert!(mock.seen::<CreateTopicsRequest>().is_empty());
    assert!(mock.seen::<AlterPartitionReassignmentsRequest>().is_empty());
    mock.done();
}

fn cluster_response() -> DescribeClusterResponse {
    let brokers = (0..3).map(|id| {
        DescribeClusterBroker::default()
            .with_broker_id(BrokerId(id))
            .with_host(str_bytes(&format!("broker{id}")))
            .with_port(9092)
    });
    DescribeClusterResponse::default()
        .with_cluster_id(str_bytes("mock"))
        .with_controller_id(BrokerId(0))
        .with_brokers(brokers.collect())
}

fn described(
    name: &str,
    partitions: &[i32],
    operations: i32,
) -> DescribeTopicPartitionsResponseTopic {
    let partitions = partitions.iter().map(|&p| {
        DescribeTopicPartitionsResponsePartition::default()
            .with_partition_index(p)
            .with_leader_id(BrokerId(1))
            .with_replica_nodes(vec![BrokerId(1), BrokerId(2)])
            .with_isr_nodes(vec![BrokerId(1)])
    });
    DescribeTopicPartitionsResponseTopic::default()
        .with_name(Some(topic(name)))
        .with_topic_id(topic_id(name))
        .with_partitions(partitions.collect())
        .with_topic_authorized_operations(operations)
}

fn page(
    topics: Vec<DescribeTopicPartitionsResponseTopic>,
    next: Option<(&str, i32)>,
) -> DescribeTopicPartitionsResponse {
    let next = next.map(|(t, p)| {
        Cursor::default()
            .with_topic_name(topic(t))
            .with_partition_index(p)
    });
    DescribeTopicPartitionsResponse::default()
        .with_topics(topics)
        .with_next_cursor(next)
}

fn asked(request: &DescribeTopicPartitionsRequest) -> (Vec<&str>, Option<(&str, i32)>) {
    let topics = request.topics.iter().map(|t| t.name.0.as_str()).collect();
    let cursor = request.cursor.as_ref();
    let cursor = cursor.map(|c| (c.topic_name.0.as_str(), c.partition_index));
    (topics, cursor)
}

/// Java: KafkaAdminClientTopicTest.testDescribeTopicsTimeoutWhenNoBrokerResponds
#[tokio::test(start_paused = true)]
async fn describe_topics_silence() {
    for nodes_known in [false, true] {
        let mock = Mock::new();
        let nodes_at = std::sync::Arc::new(parking_lot::Mutex::new(None));
        if nodes_known {
            // Make the first stage spend a retry backoff before the second starts.
            mock.disconnect::<DescribeClusterRequest>();
            let sent = nodes_at.clone();
            mock.on::<DescribeClusterRequest>(move |_, _| {
                *sent.lock() = Some(tokio::time::Instant::now());
                cluster_response()
            });
            // The disconnect also schedules a metadata refresh. Its reply overtakes
            // the silent request on this mock connection, so the client closes it
            // on correlation mismatch and retries on a different broker.
            mock.silent::<DescribeTopicPartitionsRequest>();
            mock.silent::<DescribeTopicPartitionsRequest>();
        } else {
            mock.silent::<DescribeClusterRequest>();
        }
        let request_timeout = Duration::from_secs(30);
        let client = mock.client_with(|config| config.request_timeout = request_timeout);
        let limit = Duration::from_millis(200);
        let admin = kafka_client::admin::Admin::new(client).with_timeout(limit);
        let start = tokio::time::Instant::now();
        let results = admin.describe_topics(["a"]).await.unwrap();
        let elapsed = start.elapsed();
        assert!(results["a"].as_ref().unwrap_err().is_timeout());
        assert!((limit..request_timeout).contains(&elapsed), "{elapsed:?}");
        if nodes_known {
            let nodes_at = nodes_at.lock().unwrap();
            assert!(nodes_at > start);
            assert_eq!(nodes_at.elapsed(), limit);
        } else {
            assert_eq!(elapsed, limit);
        }
        assert_eq!(
            mock.seen::<DescribeClusterRequest>().len(),
            if nodes_known { 2 } else { 1 }
        );
        let attempts = mock.seen::<DescribeTopicPartitionsRequest>();
        if nodes_known {
            assert_eq!(attempts.len(), 2);
            assert_ne!(attempts[0], attempts[1]);
        } else {
            assert!(attempts.is_empty());
        }
        mock.done();
    }
}

/// Java: KafkaAdminClientTopicTest.testDescribeTopicsWithDescribeTopicPartitionsApiBasic
#[tokio::test(start_paused = true)]
async fn first_topic_spans_pages() {
    let mock = Mock::new();
    mock.on::<DescribeClusterRequest>(|_, _| cluster_response());
    mock.on::<DescribeTopicPartitionsRequest>(|_, request| {
        assert_eq!(asked(&request), (vec!["a", "b"], None));
        page(vec![described("a", &[0], i32::MIN)], Some(("a", 1)))
    });
    mock.on::<DescribeTopicPartitionsRequest>(|_, request| {
        assert_eq!(asked(&request), (vec!["a", "b"], Some(("a", 1))));
        page(
            vec![
                described("a", &[1], i32::MIN),
                described("b", &[0], i32::MIN),
            ],
            None,
        )
    });
    let results = mock.admin().describe_topics(["b", "a"]).await.unwrap();
    assert_eq!(results.len(), 2);
    let a = results["a"].as_ref().unwrap();
    let b = results["b"].as_ref().unwrap();
    assert_eq!(a.partitions.len(), 2);
    assert_eq!(a.partitions[0].partition, 0);
    assert_eq!(a.partitions[1].partition, 1);
    assert_eq!(b.partitions.len(), 1);
    assert_eq!(b.partitions[0].partition, 0);
    assert_eq!(b.authorized_operations, None);
    mock.done();
}

/// Java: KafkaAdminClientTopicTest.testDescribeTopicPartitionsApiWithAuthorizedOps
/// Java: KafkaAdminClientTopicTest.testDescribeTopicPartitionsApiWithoutAuthorizedOps
#[tokio::test(start_paused = true)]
async fn topic_operations_are_optional() {
    use kafka_client::admin::{
        AclOperation::{Alter, Describe},
        DescribeTopicsOptions,
    };
    for include in [false, true] {
        let mock = Mock::new();
        mock.on::<DescribeClusterRequest>(|_, _| cluster_response());
        mock.on::<DescribeTopicPartitionsRequest>(|_, request| {
            assert_eq!(asked(&request), (vec!["a"], None));
            page(vec![described("a", &[], (1 << 7) | (1 << 8))], None)
        });
        let options = DescribeTopicsOptions {
            include_authorized_operations: include,
            ..Default::default()
        };
        let results = mock
            .admin()
            .describe_topics_with(["a"], options)
            .await
            .unwrap();
        let a = results["a"].as_ref().unwrap();
        assert_eq!(
            a.authorized_operations,
            include.then(|| [Describe, Alter].into())
        );
        mock.done();
    }
}

/// Java: KafkaAdminClientTopicTest.testDescribeTopicsWithDescribeTopicPartitionsApiEdgeCase
/// Java: KafkaAdminClientTest.testDescribeTopicsWithDescribeTopicPartitionsApiBasic,
/// Java: KafkaAdminClientTest.testDescribeTopicsWithDescribeTopicPartitionsApiEdgeCase
#[tokio::test(start_paused = true)]
async fn a_description_that_needs_several_responses_is_put_together() {
    let mock = Mock::new();
    mock.on::<DescribeClusterRequest>(|_, _| cluster_response());
    mock.on::<DescribeTopicPartitionsRequest>(|_, request| {
        assert_eq!(asked(&request), (vec!["a", "b", "c"], None));
        let none = i32::MIN;
        let topics = vec![described("a", &[0], none), described("b", &[0], none)];
        page(topics, Some(("b", 1)))
    });
    mock.on::<DescribeTopicPartitionsRequest>(|_, request| {
        assert_eq!(asked(&request), (vec!["b", "c"], Some(("b", 1))));
        let none = i32::MIN;
        let topics = vec![described("b", &[1], none), described("c", &[0], none)];
        page(topics, Some(("c", 1)))
    });
    mock.on::<DescribeTopicPartitionsRequest>(|_, request| {
        assert_eq!(asked(&request), (vec!["c"], Some(("c", 1))));
        page(vec![described("c", &[1], i32::MIN)], None)
    });
    let results = mock.admin().describe_topics(["b", "a", "c"]).await.unwrap();
    assert_eq!(results.len(), 3);
    for (name, count) in [("a", 1), ("b", 2), ("c", 2)] {
        let description = results[name].as_ref().unwrap();
        assert_eq!(description.id, topic_id(name));
        assert_eq!(description.partitions.len(), count);
        for (index, partition) in description.partitions.iter().enumerate() {
            assert_eq!(partition.partition, index as i32);
        }
        assert_eq!(description.authorized_operations, None);
    }
    let b = results["b"].as_ref().unwrap();
    assert_eq!(b.partitions[1].partition, 1);
    assert_eq!(&*b.partitions[1].leader.as_ref().unwrap().host, "broker1");
    assert_eq!(b.authorized_operations, None);
    mock.done();
}

/// Java: KafkaAdminClientTopicTest.testDescribeTopicsWithDescribeTopicPartitionsApiErrorHandling
/// Java: KafkaAdminClientTest.testDescribeTopicsWithDescribeTopicPartitionsApiErrorHandling,
/// Java: KafkaAdminClientTest.testDescribeTopicPartitionsApiWithAuthorizedOps,
/// Java: KafkaAdminClientTest.testDescribeTopicPartitionsApiWithoutAuthorizedOps
#[tokio::test(start_paused = true)]
async fn a_topic_can_fail_alone_and_say_who_may_do_what() {
    let mock = Mock::new();
    mock.on::<DescribeClusterRequest>(|_, _| cluster_response());
    mock.on::<DescribeTopicPartitionsRequest>(|_, request| {
        assert_eq!(asked(&request), (vec!["a", "b"], None));
        let denied = code(ResponseError::TopicAuthorizationFailed);
        // Read is the third bit.
        let fine = described("a", &[0], 1 << 3);
        let bad = described("b", &[], i32::MIN).with_error_code(denied);
        page(vec![fine, bad], None)
    });
    let options = kafka_client::admin::DescribeTopicsOptions {
        include_authorized_operations: true,
        ..Default::default()
    };
    let results = mock.admin().describe_topics_with(["b", "a"], options).await;
    let results = results.unwrap();
    assert_eq!(
        outcomes(&results)["b"],
        Some(ResponseError::TopicAuthorizationFailed)
    );
    let operations = results["a"].as_ref().unwrap().authorized_operations.clone();
    let read = kafka_client::admin::AclOperation::Read;
    assert_eq!(operations.unwrap().into_iter().collect::<Vec<_>>(), [read]);
    mock.done();
}

#[tokio::test(start_paused = true)]
async fn an_old_broker_describes_topics_in_its_metadata() {
    let mock = Mock::new();
    mock.without::<DescribeTopicPartitionsRequest>();
    mock.state().topics.insert("a".to_string(), vec![1, 2]);
    mock.on::<DescribeClusterRequest>(|_, _| cluster_response());
    let results = mock.admin().describe_topics(["a", "b"]).await.unwrap();
    assert_eq!(results["a"].as_ref().unwrap().partitions.len(), 2);
    assert_eq!(
        outcomes(&results)["b"],
        Some(ResponseError::UnknownTopicOrPartition)
    );
    mock.done();
}

/// Java: KafkaAdminClientTopicTest.testDescribeTopicsByIds
#[tokio::test(start_paused = true)]
async fn topic_id_diagnostics() {
    fn message(error: &Error) -> &str {
        match error {
            Error::Broker {
                message: Some(m), ..
            } => m,
            _ => panic!("missing error detail: {error}"),
        }
    }

    let mock = Mock::new();
    let admin = mock.admin();
    let nil = uuid::Uuid::nil();
    let describe = admin.describe_topics_by_id([nil]).await.unwrap();
    let delete = admin.delete_topics_by_id([nil]).await.unwrap();
    for (error, label) in [
        (describe[&nil].as_ref().unwrap_err(), "id"),
        (delete[&nil].as_ref().unwrap_err(), "ID"),
    ] {
        assert_eq!(error.code(), Some(ResponseError::InvalidTopicException));
        assert_eq!(
            message(error),
            format!(
                "The given topic {label} 'AAAAAAAAAAAAAAAAAAAAAA' cannot be represented in a request."
            )
        );
    }
    assert!(mock.seen::<MetadataRequest>().is_empty());
    assert!(mock.seen::<DeleteTopicsRequest>().is_empty());

    mock.state().topics.insert("a".into(), vec![0]);
    let id = topic_id("a");
    let results = admin.describe_topics_by_id([id]).await.unwrap();
    assert_eq!(results[&id].as_ref().unwrap().name, "a");

    // Kafka Uuid.toString uses both URL-safe symbols for this bit pattern.
    let missing = uuid::Uuid::from_u128(0xfbef_ffff_0123_4567_89ab_cdef_ffff_ffff);
    let state = mock.clone();
    mock.on::<MetadataRequest>(move |_, request| {
        let topics = request.topics.as_ref().unwrap();
        assert_eq!(topics.len(), 1);
        assert_eq!(topics[0].topic_id, missing);
        assert_eq!(topics[0].name, None);
        let mut reply = state.state().metadata(&request);
        reply.topics.clear();
        reply
    });
    for _ in 0..2 {
        // First the empty response, then the mock's nameless UNKNOWN_TOPIC_ID.
        let results = admin.describe_topics_by_id([missing]).await.unwrap();
        let error = results[&missing].as_ref().unwrap_err();
        assert_eq!(error.code(), Some(ResponseError::UnknownTopicId));
        assert_eq!(message(error), "TopicId --___wEjRWeJq83v_____w not found.");
    }
    mock.done();
}

/// Java: KafkaAdminClientTest.testDescribeTopicsByIds
#[tokio::test(start_paused = true)]
async fn topics_are_described_by_their_ids() {
    let mock = Mock::new();
    mock.state().topics.insert("a".to_string(), vec![1]);
    let admin = mock.admin();
    let ids = [topic_id("a"), topic_id("b"), uuid::Uuid::nil()];
    let results = admin.describe_topics_by_id(ids).await.unwrap();
    assert_eq!(results[&topic_id("a")].as_ref().unwrap().name, "a");
    let results = outcomes(&results);
    assert_eq!(results[&topic_id("b")], Some(ResponseError::UnknownTopicId));
    assert_eq!(
        results[&uuid::Uuid::nil()],
        Some(ResponseError::InvalidTopicException)
    );
    mock.done();
}

fn reassigned(name: &str, partitions: &[(i32, i16)]) -> ReassignableTopicResponse {
    let partitions = partitions.iter().map(|&(p, error)| {
        ReassignablePartitionResponse::default()
            .with_partition_index(p)
            .with_error_code(error)
    });
    ReassignableTopicResponse::default()
        .with_name(topic(name))
        .with_partitions(partitions.collect())
}

fn moves() -> [(kafka_client::TopicPartition, Option<Vec<i32>>); 2] {
    [(tp("a", 0), None), (tp("b", 0), Some(vec![1, 2, 3]))]
}

#[tokio::test(start_paused = true)]
async fn reassignment_reply_counts() {
    let mock = Mock::new();
    let admin = mock.admin();
    for (count, word) in [(1, "less"), (3, "many"), (0, "less")] {
        mock.on::<AlterPartitionReassignmentsRequest>(move |_, _| {
            let topics = ["a", "b", "extra"]
                .into_iter()
                .take(count)
                .map(|name| reassigned(name, &[(0, 0)]));
            AlterPartitionReassignmentsResponse::default().with_responses(topics.collect())
        });
        let results = admin.alter_partition_reassignments(moves()).await.unwrap();
        for (key, _) in moves() {
            let error = results[&key].as_ref().unwrap_err();
            assert_eq!(error.code(), Some(ResponseError::UnknownServerError));
            let expected =
                format!("The server returned too {word} results.Expected 2 but received {count}");
            assert!(matches!(error, Error::Broker {message: Some(m), ..} if **m == expected));
        }
    }
    let invalid = ResponseError::InvalidReplicaAssignment;
    mock.on::<AlterPartitionReassignmentsRequest>(move |_, _| {
        AlterPartitionReassignmentsResponse::default()
            .with_responses(vec![reassigned("a", &[(0, code(invalid))])])
    });
    let results = outcomes(&admin.alter_partition_reassignments(moves()).await.unwrap());
    assert_eq!(results[&tp("a", 0)], Some(invalid));
    assert_eq!(
        results[&tp("b", 0)],
        Some(ResponseError::UnknownServerError)
    );
    mock.on::<AlterPartitionReassignmentsRequest>(|_, _| {
        AlterPartitionReassignmentsResponse::default()
            .with_error_code(code(ResponseError::ClusterAuthorizationFailed))
    });
    let results = outcomes(&admin.alter_partition_reassignments(moves()).await.unwrap());
    assert_eq!(results.len(), 2);
    assert!(
        results
            .values()
            .all(|e| *e == Some(ResponseError::ClusterAuthorizationFailed))
    );
    mock.done();
}

/// Java: KafkaAdminClientTopicTest.testAlterPartitionReassignments
#[tokio::test(start_paused = true)]
async fn reassignment_controller_results() {
    let mock = Mock::new();
    let admin = mock.admin();
    let reply = |error| {
        AlterPartitionReassignmentsResponse::default().with_responses(vec![
            reassigned("a", &[(0, error)]),
            reassigned("b", &[(0, 0)]),
        ])
    };
    for broker in [0, 1] {
        let state = mock.clone();
        mock.on::<AlterPartitionReassignmentsRequest>(move |node, request| {
            assert_eq!(node, broker);
            let [a, b] = request.topics.as_slice() else {
                panic!("expected two topics")
            };
            assert_eq!(a.name, topic("a"));
            assert_eq!(a.partitions[0].replicas, None);
            assert_eq!(b.name, topic("b"));
            assert_eq!(
                b.partitions[0].replicas.as_deref(),
                Some([BrokerId(1), BrokerId(2), BrokerId(3)].as_slice())
            );
            if broker == 0 {
                state.state().controller = 1;
                reply(0).with_error_code(code(ResponseError::NotController))
            } else {
                reply(0)
            }
        });
    }
    let results = admin.alter_partition_reassignments(moves()).await.unwrap();
    assert_eq!(results.len(), 2);
    assert!(results.values().all(Result::is_ok));
    let invalid = ResponseError::InvalidReplicaAssignment;
    mock.on::<AlterPartitionReassignmentsRequest>(move |_, _| reply(code(invalid)));
    let results = outcomes(&admin.alter_partition_reassignments(moves()).await.unwrap());
    assert_eq!(results[&tp("a", 0)], Some(invalid));
    assert_eq!(results[&tp("b", 0)], None);

    let denied = ResponseError::ClusterAuthorizationFailed;
    mock.on::<AlterPartitionReassignmentsRequest>(move |_, _| {
        reply(0)
            .with_error_code(code(denied))
            .with_error_message(Some(str_bytes("custom denial")))
    });
    let results = admin.alter_partition_reassignments(moves()).await.unwrap();
    for (key, _) in moves() {
        let error = results[&key].as_ref().unwrap_err();
        assert_eq!(error.code(), Some(denied));
        assert!(matches!(error, Error::Broker {message: Some(m), ..} if &**m == "custom denial"));
    }
    mock.on::<AlterPartitionReassignmentsRequest>(|_, request| {
        assert_eq!(request.topics.len(), 1);
        assert_eq!(request.topics[0].name, topic("a"));
        AlterPartitionReassignmentsResponse::default()
            .with_responses(vec![reassigned("a", &[(0, 0)])])
    });
    let mixed = [tp("", 0), tp("abc", -1), tp("a", 0)].map(|key| (key, Some(vec![1, 2, 3])));
    let results = outcomes(&admin.alter_partition_reassignments(mixed).await.unwrap());
    assert_eq!(
        results[&tp("", 0)],
        Some(ResponseError::InvalidTopicException)
    );
    assert_eq!(
        results[&tp("abc", -1)],
        Some(ResponseError::InvalidTopicException)
    );
    assert_eq!(results[&tp("a", 0)], None);
    mock.on::<AlterPartitionReassignmentsRequest>(move |_, _| reply(0));
    let results = admin.alter_partition_reassignments(moves()).await.unwrap();
    assert_eq!(results.len(), 2);
    assert!(results.values().all(Result::is_ok));
    mock.done();
}

/// Java: KafkaAdminClientTest.testAlterPartitionReassignments
#[tokio::test(start_paused = true)]
async fn reassignments_have_a_result_for_each_partition() {
    let mock = Mock::new();
    let admin = mock.admin();
    let both = || [(tp("a", 0), Some(vec![1, 2])), (tp("a", 1), None)];
    let results = |errors: [i16; 2]| {
        let partitions = [(0, errors[0]), (1, errors[1])];
        AlterPartitionReassignmentsResponse::default()
            .with_responses(vec![reassigned("a", &partitions)])
    };
    let run = async |response: AlterPartitionReassignmentsResponse| {
        mock.on::<AlterPartitionReassignmentsRequest>(move |_, _| response.clone());
        outcomes(&admin.alter_partition_reassignments(both()).await.unwrap())
    };
    let got = run(results([0, 0])).await;
    assert_eq!([got[&tp("a", 0)], got[&tp("a", 1)]], [None, None]);
    let no = ResponseError::NoReassignmentInProgress;
    let got = run(results([0, code(no)])).await;
    assert_eq!([got[&tp("a", 0)], got[&tp("a", 1)]], [None, Some(no)]);
    // An error of the whole response is that of each partition.
    let denied = ResponseError::ClusterAuthorizationFailed;
    let got = run(results([0, 0]).with_error_code(code(denied))).await;
    assert_eq!([got[&tp("a", 0)], got[&tp("a", 1)]], [Some(denied); 2]);
    let short = AlterPartitionReassignmentsResponse::default()
        .with_responses(vec![reassigned("a", &[(0, 0)])]);
    let got = run(short).await;
    assert_eq!(got[&tp("a", 1)], Some(ResponseError::UnknownServerError));

    let not_controller = code(ResponseError::NotController);
    mock.on::<AlterPartitionReassignmentsRequest>(move |_, _| {
        AlterPartitionReassignmentsResponse::default().with_error_code(not_controller)
    });
    let got = run(results([0, 0])).await;
    assert_eq!([got[&tp("a", 0)], got[&tp("a", 1)]], [None, None]);

    let bad = [(tp("", 0), None), (tp("a", -1), None)];
    let got = admin.alter_partition_reassignments(bad).await.unwrap();
    let invalid = Some(ResponseError::InvalidTopicException);
    assert!(outcomes(&got).values().all(|e| *e == invalid));
    mock.done();
}

/// Java: KafkaAdminClientTopicTest.testListPartitionReassignments
#[tokio::test(start_paused = true)]
async fn list_reassignments_after_controller_move() {
    let mock = Mock::new();
    let state = mock.clone();
    mock.on::<ListPartitionReassignmentsRequest>(move |broker, request| {
        assert_eq!(broker, 0);
        assert_eq!(request.topics, None);
        state.state().controller = 1;
        ListPartitionReassignmentsResponse::default()
            .with_error_code(code(ResponseError::NotController))
    });
    let all = |broker, request: ListPartitionReassignmentsRequest| {
        assert_eq!(broker, 1);
        assert_eq!(request.topics, None);
        let topics = ["b", "a"].map(|name| {
            let partition = OngoingPartitionReassignment::default()
                .with_partition_index(0)
                .with_replicas((1..=6).map(BrokerId).collect())
                .with_removing_replicas((1..=3).map(BrokerId).collect())
                .with_adding_replicas((4..=6).map(BrokerId).collect());
            OngoingTopicReassignment::default()
                .with_name(topic(name))
                .with_partitions(vec![partition])
        });
        ListPartitionReassignmentsResponse::default().with_topics(topics.into())
    };
    mock.on::<ListPartitionReassignmentsRequest>(all);
    let unknown = ResponseError::UnknownTopicOrPartition;
    mock.on::<ListPartitionReassignmentsRequest>(move |broker, request| {
        assert_eq!(broker, 1);
        let topics = request.topics.unwrap();
        assert_eq!(topics.len(), 2);
        for (t, name) in topics.iter().zip(["a", "b"]) {
            assert_eq!(t.name, topic(name));
            assert_eq!(t.partition_indexes, [0]);
        }
        ListPartitionReassignmentsResponse::default().with_error_code(code(unknown))
    });
    mock.on::<ListPartitionReassignmentsRequest>(all);
    let admin = mock.admin();
    let replica_sets = PartitionReassignment {
        replicas: vec![1, 2, 3, 4, 5, 6],
        adding_replicas: vec![4, 5, 6],
        removing_replicas: vec![1, 2, 3],
    };
    let expected = BTreeMap::from([
        (tp("a", 0), replica_sets.clone()),
        (tp("b", 0), replica_sets),
    ]);
    assert_eq!(
        admin.list_partition_reassignments(None).await.unwrap(),
        expected
    );
    let selected = vec![tp("b", 0), tp("a", 0)];
    let error = admin
        .list_partition_reassignments(Some(selected))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Some(unknown));
    assert_eq!(
        admin.list_partition_reassignments(None).await.unwrap(),
        expected
    );
    assert_eq!(
        mock.seen::<ListPartitionReassignmentsRequest>(),
        [0, 1, 1, 1]
    );
    mock.done();
}

#[tokio::test(start_paused = true)]
async fn reassignment_replica_order() {
    let mock = Mock::new();
    mock.on::<ListPartitionReassignmentsRequest>(|_, request| {
        let groups = request.topics.unwrap();
        assert_eq!(groups.len(), 2);
        assert_eq!(groups[0].name, topic("a"));
        assert_eq!(groups[0].partition_indexes, [0, 3]);
        assert_eq!(groups[1].name, topic("b"));
        assert_eq!(groups[1].partition_indexes, [1]);
        let ongoing = OngoingPartitionReassignment::default()
            .with_partition_index(3)
            .with_replicas([5, 1, 4, 3, 6, 2].map(BrokerId).into())
            .with_adding_replicas([5, 4, 6].map(BrokerId).into())
            .with_removing_replicas([1, 3, 2].map(BrokerId).into());
        let a = OngoingTopicReassignment::default()
            .with_name(topic("a"))
            .with_partitions(vec![ongoing]);
        ListPartitionReassignmentsResponse::default().with_topics(vec![a])
    });
    let selected = vec![tp("a", 0), tp("b", 1), tp("a", 3)];
    let results = mock
        .admin()
        .list_partition_reassignments(Some(selected))
        .await
        .unwrap();
    let expected = PartitionReassignment {
        replicas: vec![5, 1, 4, 3, 6, 2],
        adding_replicas: vec![5, 4, 6],
        removing_replicas: vec![1, 3, 2],
    };
    assert_eq!(results, BTreeMap::from([(tp("a", 3), expected)]));
    mock.done();
}

/// Java: KafkaAdminClientTest.testListPartitionReassignments
#[tokio::test(start_paused = true)]
async fn reassignments_are_listed() {
    let mock = Mock::new();
    let denied = ResponseError::UnknownTopicOrPartition;
    let not_controller = code(ResponseError::NotController);
    mock.on::<ListPartitionReassignmentsRequest>(move |_, _| {
        ListPartitionReassignmentsResponse::default().with_error_code(not_controller)
    });
    mock.on::<ListPartitionReassignmentsRequest>(|_, request| {
        assert_eq!(request.topics, None);
        let partition = OngoingPartitionReassignment::default()
            .with_partition_index(1)
            .with_replicas(vec![BrokerId(1), BrokerId(2)])
            .with_adding_replicas(vec![BrokerId(2)]);
        let topic = OngoingTopicReassignment::default()
            .with_name(topic("a"))
            .with_partitions(vec![partition]);
        ListPartitionReassignmentsResponse::default().with_topics(vec![topic])
    });
    let admin = mock.admin();
    let all = admin.list_partition_reassignments(None).await.unwrap();
    let expected = PartitionReassignment {
        replicas: vec![1, 2],
        adding_replicas: vec![2],
        removing_replicas: vec![],
    };
    assert_eq!(all, BTreeMap::from([(tp("a", 1), expected)]));
    mock.on::<ListPartitionReassignmentsRequest>(move |_, _| {
        ListPartitionReassignmentsResponse::default().with_error_code(code(denied))
    });
    let error = admin.list_partition_reassignments(None).await.unwrap_err();
    assert_eq!(error.code(), Some(denied));
    mock.done();
}

/// Java: KafkaAdminClientTopicTest.testElectLeaders
#[tokio::test(start_paused = true)]
async fn election_partition_results_and_timeout() {
    use super::mock::Action;
    for (mode, wire) in [(ElectionType::Preferred, 0), (ElectionType::Unclean, 1)] {
        let mock = Mock::new();
        mock.state().controller = 2;
        let admin = mock.admin();
        let selected = || Some(vec![tp("topic", 0), tp("topic", 2)]);
        let denied = ResponseError::ClusterAuthorizationFailed;
        for (index, error) in [Some(denied), None, None].into_iter().enumerate() {
            mock.act::<ElectLeadersRequest>(move |broker, _, request| {
                assert_eq!(broker, 2);
                assert_eq!(request.election_type, wire);
                let groups = request.topic_partitions.unwrap();
                assert_eq!(groups.len(), 1);
                assert_eq!(groups[0].topic, topic("topic"));
                assert_eq!(groups[0].partitions, [0, 2]);
                if index == 2 {
                    assert!((1..=100).contains(&request.timeout_ms));
                    return Action::Silent;
                }
                let results = [2, 0].map(|id| {
                    PartitionResult::default()
                        .with_partition_id(id)
                        .with_error_code(error.map_or(0, code))
                });
                let result = ReplicaElectionResult::default()
                    .with_topic(topic("topic"))
                    .with_partition_result(results.into());
                Action::Reply(
                    ElectLeadersResponse::default().with_replica_election_results(vec![result]),
                )
            });
        }
        for expected in [Some(denied), None] {
            let results = admin.elect_leaders(mode, selected()).await.unwrap();
            assert_eq!(
                outcomes(&results),
                BTreeMap::from([(tp("topic", 0), expected), (tp("topic", 2), expected)])
            );
        }
        let limit = Duration::from_millis(100);
        let start = tokio::time::Instant::now();
        let error = admin
            .with_timeout(limit)
            .elect_leaders(mode, selected())
            .await
            .unwrap_err();
        assert!(error.is_timeout());
        assert_eq!(start.elapsed(), limit);
        assert_eq!(mock.seen::<ElectLeadersRequest>(), [2, 2, 2]);
        mock.done();
    }
}

/// Java: KafkaAdminClientTest.testElectLeaders
#[tokio::test(start_paused = true)]
async fn leaders_are_elected() {
    let needless = ResponseError::ElectionNotNeeded;
    for election in [ElectionType::Preferred, ElectionType::Unclean] {
        let mock = Mock::new();
        mock.on::<ElectLeadersRequest>(move |_, request| {
            assert_eq!(
                request.election_type,
                i8::from(election == ElectionType::Unclean)
            );
            let partition = |p: i32, error| {
                PartitionResult::default()
                    .with_partition_id(p)
                    .with_error_code(error)
            };
            let result = ReplicaElectionResult::default()
                .with_topic(topic("a"))
                .with_partition_result(vec![partition(0, 0), partition(1, code(needless))]);
            ElectLeadersResponse::default().with_replica_election_results(vec![result])
        });
        let admin = mock.admin();
        let partitions = Some(vec![tp("a", 0), tp("a", 1)]);
        let results = admin.elect_leaders(election, partitions).await.unwrap();
        let results = outcomes(&results);
        assert_eq!(
            [results[&tp("a", 0)], results[&tp("a", 1)]],
            [None, Some(needless)]
        );
        let timeout = ResponseError::RequestTimedOut;
        mock.on::<ElectLeadersRequest>(move |_, _| {
            ElectLeadersResponse::default().with_error_code(code(timeout))
        });
        let error = admin.elect_leaders(election, None).await.unwrap_err();
        assert_eq!(error.code(), Some(timeout));
        mock.done();
    }
}

fn records_response(partitions: &[(i32, i64, i16)]) -> DeleteRecordsResponse {
    let partitions = partitions.iter().map(|&(p, low, error)| {
        DeleteRecordsPartitionResult::default()
            .with_partition_index(p)
            .with_low_watermark(low)
            .with_error_code(error)
    });
    let topic = DeleteRecordsTopicResult::default()
        .with_name(topic("a"))
        .with_partitions(partitions.collect());
    DeleteRecordsResponse::default().with_topics(vec![topic])
}

fn partitions_of(request: &DeleteRecordsRequest) -> Vec<i32> {
    let partitions = request.topics.iter().flat_map(|t| &t.partitions);
    partitions.map(|p| p.partition_index).collect()
}

/// Java: KafkaAdminClientTopicTest.testDeleteRecordsTopicAuthorizationError
#[tokio::test(start_paused = true)]
async fn denied_lookup_prevents_deletion() {
    let mock = Mock::new();
    let client = mock.client();
    client.update_metadata(&[]).await.unwrap();
    let denied = ResponseError::TopicAuthorizationFailed;
    mock.lookup_errors(code(denied), 0);
    let admin = kafka_client::admin::Admin::new(client);
    let results = admin.delete_records([(tp("a", 0), 10)]).await.unwrap();
    assert_eq!(outcomes(&results)[&tp("a", 0)], Some(denied));
    assert!(mock.seen::<DeleteRecordsRequest>().is_empty());
    mock.done();
}

/// Java: KafkaAdminClientTopicTest.testDeleteRecords
#[tokio::test(start_paused = true)]
async fn delete_after_unknown_topic_preserves_partial_results() {
    let mock = Mock::new();
    mock.state().topics.insert("a".into(), vec![0; 4]);
    let client = mock.client();
    client.update_metadata(&[]).await.unwrap();
    for error in [
        ResponseError::LeaderNotAvailable,
        ResponseError::UnknownTopicOrPartition,
    ] {
        mock.lookup_errors(code(error), code(error));
    }
    let range = ResponseError::OffsetOutOfRange;
    let denied = ResponseError::TopicAuthorizationFailed;
    mock.on::<DeleteRecordsRequest>(move |broker, request| {
        assert_eq!(broker, 0);
        assert_eq!(request.topics.len(), 1);
        assert_eq!(request.topics[0].name, topic("a"));
        let requested: Vec<_> = request.topics[0]
            .partitions
            .iter()
            .map(|p| (p.partition_index, p.offset))
            .collect();
        assert_eq!(requested, [(0, 3), (1, 10), (2, 10), (3, 10)]);
        records_response(&[(0, 3, 0), (1, -1, code(range)), (2, -1, code(denied))])
    });
    let admin = kafka_client::admin::Admin::new(client);
    let before = (0..4).map(|p| (tp("a", p), if p == 0 { 3 } else { 10 }));
    let results = admin.delete_records(before).await.unwrap();
    assert_eq!(*results[&tp("a", 0)].as_ref().unwrap(), 3);
    let errors = outcomes(&results);
    assert_eq!(errors[&tp("a", 1)], Some(range));
    assert_eq!(errors[&tp("a", 2)], Some(denied));
    assert_eq!(errors[&tp("a", 3)], Some(ResponseError::UnknownServerError));
    assert_eq!(mock.lookups(), 1); // Successful lookup after the two errors.
    mock.done();
}

#[tokio::test(start_paused = true)]
async fn delete_retry_exhaustion() {
    let mock = Mock::new();
    mock.state().topics.insert("a".into(), vec![1]);
    for _ in 0..2 {
        mock.on::<DeleteRecordsRequest>(|_, _| {
            records_response(&[(0, -1, code(ResponseError::RequestTimedOut))])
        });
    }
    let admin = mock.admin().with_partition_retries(1);
    let results = admin.delete_records([(tp("a", 0), 3)]).await.unwrap();
    assert!(results[&tp("a", 0)].as_ref().unwrap_err().is_timeout());
    assert_eq!(mock.seen::<DeleteRecordsRequest>(), [1, 1]);
    mock.done();
}

#[tokio::test(start_paused = true)]
async fn delete_retry_scopes() {
    let mock = Mock::new();
    mock.state().topics.insert("a".into(), vec![1]);
    mock.on::<DeleteRecordsRequest>(|_, _| {
        records_response(&[(0, -1, code(ResponseError::RequestTimedOut))])
    });
    let state = mock.clone();
    mock.on::<DeleteRecordsRequest>(move |_, _| {
        state.state().topics.insert("a".into(), vec![2]);
        records_response(&[(0, -1, code(ResponseError::NotLeaderOrFollower))])
    });
    mock.on::<DeleteRecordsRequest>(|_, _| records_response(&[(0, 3, 0)]));
    let admin = mock.admin().with_partition_retries(1);
    let results = admin.delete_records([(tp("a", 0), 3)]).await.unwrap();
    assert_eq!(*results[&tp("a", 0)].as_ref().unwrap(), 3);
    assert_eq!(mock.seen::<DeleteRecordsRequest>(), [1, 1, 2]);
    assert_eq!(mock.lookups(), 2);
    mock.done();
}

#[tokio::test(start_paused = true)]
async fn delete_records_remaps_unknown_partitions() {
    let mock = Mock::new();
    mock.state().topics.insert("a".into(), vec![1]);
    let state = mock.clone();
    mock.on::<DeleteRecordsRequest>(move |_, _| {
        state.state().topics.insert("a".into(), vec![2]);
        records_response(&[(0, -1, code(ResponseError::UnknownTopicOrPartition))])
    });
    mock.on::<DeleteRecordsRequest>(|_, _| records_response(&[(0, 3, 0)]));
    let key = tp("a", 0);
    let before = [(key.clone(), 3)];
    let results = mock.admin().delete_records(before).await.unwrap();
    assert_eq!(*results[&key].as_ref().unwrap(), 3);
    assert_eq!(mock.seen::<DeleteRecordsRequest>(), [1, 2]);
    assert_eq!(mock.lookups(), 2);
    mock.done();
}

/// Java: KafkaAdminClientTest.testDeleteRecords,
/// Java: KafkaAdminClientTest.testDeleteRecordsTopicAuthorizationError
/// Java: DeleteRecordsHandlerTest.testBuildRequestSimple,
/// Java: DeleteRecordsHandlerTest.testHandleSuccessfulResponse,
/// Java: DeleteRecordsHandlerTest.testHandlePartitionErrorResponse,
/// Java: DeleteRecordsHandlerTest.testHandleUnexpectedPartitionErrorResponse,
/// Java: DeleteRecordsHandlerTest.testHandleRetriablePartitionTimeoutResponse,
/// Java: DeleteRecordsHandlerTest.testHandleLookupRetriablePartitionInvalidMetadataResponse,
/// Java: DeleteRecordsHandlerTest.testMixedResponse,
#[tokio::test(start_paused = true)]
async fn records_are_deleted_by_the_leaders() {
    let mock = Mock::new();
    mock.state()
        .topics
        .insert("a".to_string(), vec![1, 1, 1, 1, 1]);
    let not_leader = code(ResponseError::NotLeaderOrFollower);
    let out_of_range = ResponseError::OffsetOutOfRange;
    let denied = ResponseError::TopicAuthorizationFailed;
    mock.on::<DeleteRecordsRequest>(move |broker, request| {
        assert_eq!(broker, 1);
        assert_eq!(partitions_of(&request), [0, 1, 2, 3, 4]);
        records_response(&[
            (0, 3, 0),
            (1, -1, code(out_of_range)),
            (2, -1, code(denied)),
            (3, -1, not_leader),
            (4, -1, code(ResponseError::RequestTimedOut)),
        ])
    });
    // One goes again to the same leader, and the other one when its leader is found.
    for _ in 0..2 {
        mock.on::<DeleteRecordsRequest>(|_, request| {
            let partitions = partitions_of(&request);
            assert!(partitions == [3] || partitions == [4], "{partitions:?}");
            records_response(&[(partitions[0], 3, 0)])
        });
    }
    let before = (0..5).map(|p| (tp("a", p), 3));
    let results = mock.admin().delete_records(before).await.unwrap();
    assert_eq!(*results[&tp("a", 0)].as_ref().unwrap(), 3);
    let results = outcomes(&results);
    assert_eq!(results[&tp("a", 1)], Some(out_of_range));
    assert_eq!(results[&tp("a", 2)], Some(denied));
    assert_eq!([results[&tp("a", 3)], results[&tp("a", 4)]], [None, None]);
    // Once at first, and once more for the leader that has moved.
    assert_eq!(mock.lookups(), 2);
    mock.done();
}

/// Java: KafkaAdminClientTopicTest.testDeleteRecordsMultipleSends
#[tokio::test(start_paused = true)]
async fn delete_records_login_failure() {
    use kafka_client::{Login, admin::Admin, client::Lane};
    use kafka_protocol::messages::{
        SaslAuthenticateRequest, SaslAuthenticateResponse, SaslHandshakeRequest,
        SaslHandshakeResponse,
    };

    let mock = Mock::new();
    mock.state().topics.insert("a".into(), vec![0, 1]);
    for (node, refuse) in [(0, false), (1, false), (1, true)] {
        mock.on::<SaslHandshakeRequest>(move |broker, request| {
            assert_eq!(broker, node);
            assert_eq!(request.mechanism.as_str(), "PLAIN");
            SaslHandshakeResponse::default().with_mechanisms(vec![str_bytes("PLAIN")])
        });
        mock.on::<SaslAuthenticateRequest>(move |broker, _| {
            assert_eq!(broker, node);
            let response = SaslAuthenticateResponse::default();
            if refuse {
                response
                    .with_error_code(code(ResponseError::SaslAuthenticationFailed))
                    .with_error_message(Some(str_bytes("leader refused login")))
            } else {
                response
            }
        });
    }
    let client = mock.client_with(|config| {
        config.security.login = Some(Login::plain("test", "test"));
    });
    client.update_metadata(&[]).await.unwrap();
    client.conn(1, Lane::Control).await.unwrap().close();
    mock.on::<DeleteRecordsRequest>(|broker, request| {
        assert_eq!(broker, 0);
        assert_eq!(partitions_of(&request), [0]);
        assert_eq!(request.topics[0].name, topic("a"));
        assert_eq!(request.topics[0].partitions[0].offset, 10);
        records_response(&[(0, 3, 0)])
    });
    let before = [(tp("a", 0), 10), (tp("a", 1), 10)];
    let results = Admin::new(client).delete_records(before).await.unwrap();
    assert_eq!(*results[&tp("a", 0)].as_ref().unwrap(), 3);
    let error = results[&tp("a", 1)].as_ref().unwrap_err();
    assert!(
        matches!(error, Error::Login(m) if m.contains("leader refused login")),
        "{error}"
    );
    assert_eq!(mock.seen::<SaslAuthenticateRequest>(), [0, 1, 1]);
    assert_eq!(mock.seen::<DeleteRecordsRequest>(), [0]);
    mock.done();
}

/// Java: KafkaAdminClientTest.testDeleteRecordsMultipleSends
/// Java: DeleteRecordsHandlerTest.testBuildRequestMultipleLeaders,
#[tokio::test(start_paused = true)]
async fn each_leader_gets_its_partitions_and_can_fail_alone() {
    let mock = Mock::new();
    mock.state().topics.insert("a".to_string(), vec![1, 2]);
    mock.on::<DeleteRecordsRequest>(|_, request| {
        assert_eq!(request.topics.len(), 1);
        records_response(&[(partitions_of(&request)[0], 3, 0)])
    });
    mock.on::<DeleteRecordsRequest>(|_, request| {
        let denied = code(ResponseError::PolicyViolation);
        records_response(&[(partitions_of(&request)[0], -1, denied)])
    });
    let before = [(tp("a", 0), 3), (tp("a", 1), 3)];
    let results = mock.admin().delete_records(before).await.unwrap();
    assert_eq!(mock.seen::<DeleteRecordsRequest>().len(), 2);
    assert_eq!(results.values().filter(|r| r.is_ok()).count(), 1);
    mock.done();
}

#[tokio::test(start_paused = true)]
async fn a_call_ends_when_its_time_is_over() {
    let mock = Mock::new();
    for _ in 0..100 {
        mock.disconnect::<DeleteTopicsRequest>();
    }
    let start = tokio::time::Instant::now();
    let admin = mock.admin().with_timeout(Duration::from_secs(5));
    let results = admin.delete_topics(["a"]).await.unwrap();
    let error = results["a"].as_ref().unwrap_err();
    assert!(matches!(error, Error::GaveUp(_)), "{error}");
    assert_eq!(start.elapsed().as_secs(), 5);
}

/// Java: DeleteRecordsHandlerTest.testHandleResponseSanityCheck
#[tokio::test(start_paused = true)]
async fn a_partition_that_the_leader_leaves_out_fails() {
    let mock = Mock::new();
    mock.state().topics.insert("a".to_string(), vec![1, 1]);
    mock.on::<DeleteRecordsRequest>(|_, _| records_response(&[(0, 3, 0)]));
    let before = [(tp("a", 0), 3), (tp("a", 1), 3)];
    let results = mock.admin().delete_records(before).await.unwrap();
    let results = outcomes(&results);
    assert_eq!(results[&tp("a", 0)], None);
    assert_eq!(
        results[&tp("a", 1)],
        Some(ResponseError::UnknownServerError)
    );
    mock.done();
}
