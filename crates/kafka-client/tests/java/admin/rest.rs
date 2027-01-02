//! What concerns every call: time, attempts, pauses and logins.

use std::sync::Arc;
use std::time::Duration;

use kafka_client::admin::{Admin, ConfigKind, ConfigResource, NewTopic, ScramMechanism};
use kafka_client::{Error, Login, OffsetAndMetadata, Security};
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::add_raft_voter_request::AddRaftVoterRequest;
use kafka_protocol::messages::create_topics_response::CreatableTopicResult;
use kafka_protocol::messages::delete_topics_response::DeletableTopicResult;
use kafka_protocol::messages::describe_user_scram_credentials_response::{
    CredentialInfo, DescribeUserScramCredentialsResult,
};
use kafka_protocol::messages::find_coordinator_response::Coordinator;
use kafka_protocol::messages::list_config_resources_response::ConfigResource as Listed;
use kafka_protocol::messages::{
    AddRaftVoterResponse, BrokerId, CreateTopicsRequest, CreateTopicsResponse, DeleteTopicsRequest,
    DeleteTopicsResponse, DescribeUserScramCredentialsRequest,
    DescribeUserScramCredentialsResponse, FindCoordinatorRequest, FindCoordinatorResponse,
    ListConfigResourcesRequest, ListConfigResourcesResponse, MetadataRequest, OffsetCommitRequest,
    OffsetCommitResponse, OffsetDeleteRequest, OffsetDeleteResponse, RemoveRaftVoterRequest,
    RemoveRaftVoterResponse, SaslHandshakeRequest, SaslHandshakeResponse,
};

use super::mock::{Action, Mock};
use super::{code, str_bytes, topic, tp};

fn all_silent(mock: &Mock, requests: usize) {
    for _ in 0..requests {
        mock.silent::<MetadataRequest>();
    }
}

async fn takes(admin: &Admin) -> u64 {
    let start = tokio::time::Instant::now();
    let error = admin.list_topics().await.unwrap_err();
    assert!(error.is_timeout(), "{error}");
    start.elapsed().as_secs()
}

/// Java: KafkaAdminClientTest.testDefaultApiTimeoutAndRequestTimeoutConflicts
#[test]
fn only_an_implicit_admin_timeout_can_be_raised() {
    use kafka_client::{ClientConfig, settings::Settings};

    let parse = |text| {
        let mut settings = Settings::parse(text)?;
        let config = ClientConfig::from_admin_settings(&mut settings)?;
        settings.finish()?;
        Ok(config.default_api_timeout)
    };
    for conflict in [
        "default.api.timeout.ms=500",
        "request.timeout.ms=120000\ndefault.api.timeout.ms=60000",
    ] {
        assert!(matches!(parse(conflict), Err(Error::Config(message))
            if message.contains("default.api.timeout.ms") && message.contains("request.timeout.ms")));
    }
    assert!(matches!(
        parse("default.api.timeout.ms=2147483648"),
        Err(Error::Config(_))
    ));
    for (text, seconds) in [
        ("", 60),
        ("request.timeout.ms=120000", 120),
        ("default.api.timeout.ms=30000", 30),
        ("default.api.timeout.ms=45000", 45),
    ] {
        assert_eq!(parse(text).unwrap(), Duration::from_secs(seconds));
    }
    let mut shared = Settings::parse("default.api.timeout.ms=500").unwrap();
    assert_eq!(
        ClientConfig::from_settings(&mut shared)
            .unwrap()
            .default_api_timeout,
        Duration::from_millis(500)
    );
}

/// Java: KafkaAdminClientTest.testDefaultApiTimeout, KafkaAdminClientTest.testDefaultApiTimeoutOverride,
/// Java: KafkaAdminClientTest.testRequestTimeoutExceedingDefaultApiTimeout
#[tokio::test(start_paused = true)]
async fn a_call_has_its_time_and_no_more() {
    let mock = Mock::new();
    all_silent(&mock, 100);
    assert_eq!(takes(&mock.admin()).await, 60);
    let short = mock.admin().with_timeout(Duration::from_secs(3));
    assert_eq!(takes(&short).await, 3);
    // One attempt may take longer than a call by default, so a call takes as long.
    let patient = mock.client_with(|c| c.request_timeout = Duration::from_secs(120));
    assert_eq!(takes(&Admin::new(patient)).await, 120);
}

/// Java: KafkaAdminClientTest.testClientSideTimeoutAfterFailureToReceiveResponse,
/// Java: KafkaAdminClientTest.testSuccessfulRetryAfterRequestTimeout
#[tokio::test(start_paused = true)]
async fn a_request_without_an_answer_is_sent_again() {
    let mock = Mock::new();
    mock.silent::<DeleteTopicsRequest>();
    mock.on::<DeleteTopicsRequest>(|_, _| {
        let topic = DeletableTopicResult::default().with_name(Some(topic("a")));
        DeleteTopicsResponse::default().with_responses(vec![topic])
    });
    let client = mock.client_with(|c| c.request_timeout = Duration::from_secs(1));
    let start = tokio::time::Instant::now();
    let results = Admin::new(client).delete_topics(["a"]).await.unwrap();
    assert!(results["a"].is_ok(), "{results:?}");
    assert_eq!(start.elapsed().as_secs(), 1);
    mock.done();
}

/// Java: KafkaAdminClientTest.testTimeoutWithoutMetadata, KafkaAdminClientTest.testUnreachableBootstrapServer,
/// Java: KafkaAdminClientTest.testUnreachableBootstrapServerNoRebootstrap,
/// Java: KafkaAdminClientTest.testClientSideTimeoutAfterFailureToSend,
/// Java: KafkaAdminClientTest.testConnectionFailureOnMetadataUpdate
#[tokio::test(start_paused = true)]
async fn a_cluster_that_cannot_be_reached_is_waited_for() {
    let mock = Mock::new();
    let brokers = std::mem::take(&mut mock.state().brokers);
    let admin = mock.admin().with_timeout(Duration::from_secs(5));
    let results = admin.delete_topics(["a"]).await.unwrap();
    assert!(
        results["a"].as_ref().unwrap_err().is_timeout(),
        "{results:?}"
    );
    let later = mock.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(2)).await;
        later.state().brokers = brokers;
    });
    let described = mock.admin().list_topics().await;
    assert!(described.is_ok(), "{described:?}");
}

/// Java: KafkaAdminClientTest.testAdminClientApisAuthenticationFailure,
/// Java: KafkaAdminClientTest.testPropagatedMetadataFetchException
#[tokio::test(start_paused = true)]
async fn a_failed_login_fails_every_call_at_once() {
    let mock = Mock::new();
    for _ in 0..100 {
        mock.on::<SaslHandshakeRequest>(|_, _| {
            let unsupported = code(ResponseError::UnsupportedSaslMechanism);
            SaslHandshakeResponse::default().with_error_code(unsupported)
        });
    }
    let client = mock.client_with(|c| {
        c.security = Security {
            tls: None,
            login: Some(Login::plain("ann", "wrong")),
        };
    });
    let admin = Admin::new(client);
    let start = tokio::time::Instant::now();
    let login = |e: &Error| matches!(e, Error::Login(_));
    let results = admin.create_topics([NewTopic::new("a", 1, 1)]).await;
    let results = results.unwrap();
    assert!(login(results["a"].as_ref().unwrap_err()), "{results:?}");
    let results = admin.delete_groups(["g"]).await.unwrap();
    assert!(login(results["g"].as_ref().unwrap_err()), "{results:?}");
    let error = admin.describe_cluster().await.unwrap_err();
    assert!(login(&error), "{error}");
    assert!(
        start.elapsed() < Duration::from_secs(5),
        "{:?}",
        start.elapsed()
    );
}

/// Java: KafkaAdminClientTopicTest.testCreateTopicsRetryBackoff
/// Java: KafkaAdminClientTest.testCreateTopicsRetryBackoff,
/// Java: KafkaAdminClientTest.testOffsetCommitRetryBackoff, KafkaAdminClientTest.testStreamsOffsetCommitRetryBackoff,
/// Java: KafkaAdminClientTest.testDeleteConsumerGroupOffsetsRetryBackoff,
/// Java: KafkaAdminClientTest.testDeleteStreamsGroupOffsetsRetryBackoff,
/// Java: KafkaAdminClientTest.testDescribeConsumerGroupRetryBackoff,
/// Java: KafkaAdminClientTest.testListConsumerGroupOffsetsRetryBackoff,
/// Java: KafkaAdminClientTest.testRemoveMembersFromGroupRetryBackoff
#[tokio::test(start_paused = true)]
async fn a_second_attempt_waits_for_the_retry_backoff() {
    let mock = Mock::new();
    let times = Arc::new(parking_lot::Mutex::new(Vec::new()));
    for attempt in 0..2 {
        let times = times.clone();
        mock.act::<CreateTopicsRequest>(move |_, _, request| {
            assert_eq!(request.topics.len(), 1);
            assert_eq!(request.topics[0].name, topic("a"));
            times.lock().push(tokio::time::Instant::now());
            if attempt == 0 {
                return Action::Disconnect;
            }
            let topic = CreatableTopicResult::default().with_name(topic("a"));
            Action::Reply(CreateTopicsResponse::default().with_topics(vec![topic]))
        });
    }
    let admin = mock.admin().with_timeout(Duration::from_secs(10));
    let new = NewTopic::assigned("a", [(0, vec![0, 1, 2])].into());
    let results = admin.create_topics([new]).await;
    assert!(results.unwrap()["a"].is_ok());
    mock.done();
    let times = times.lock();
    assert_eq!(times.len(), 2);
    let pause = times[1] - times[0];
    // 100 ms, give or take a fifth, and the way there and back.
    assert!(
        (Duration::from_millis(80)..Duration::from_millis(200)).contains(&pause),
        "{pause:?}"
    );
}

/// Java: KafkaAdminClientTest.testAlterConsumerGroupOffsetsFindCoordinatorNonRetriableErrors,
/// Java: KafkaAdminClientTest.testAlterConsumerGroupOffsetsFindCoordinatorRetriableErrors,
/// Java: KafkaAdminClientTest.testAlterStreamsGroupOffsetsFindCoordinatorNonRetriableErrors,
/// Java: KafkaAdminClientTest.testAlterStreamsGroupOffsetsFindCoordinatorRetriableErrors,
/// Java: KafkaAdminClientTest.testDeleteConsumerGroupOffsetsFindCoordinatorNonRetriableErrors,
/// Java: KafkaAdminClientTest.testDeleteConsumerGroupOffsetsFindCoordinatorRetriableErrors,
/// Java: KafkaAdminClientTest.testDeleteStreamsGroupOffsetsFindCoordinatorNonRetriableErrors,
/// Java: KafkaAdminClientTest.testDeleteStreamsGroupOffsetsFindCoordinatorRetriableErrors
#[tokio::test(start_paused = true)]
async fn errors_of_looking_up_the_coordinator_of_a_group() {
    let lookup = |error: ResponseError| {
        move |_, request: FindCoordinatorRequest| {
            let found = Coordinator::default()
                .with_key(request.coordinator_keys[0].clone())
                .with_error_code(code(error))
                .with_node_id(BrokerId(0));
            FindCoordinatorResponse::default().with_coordinators(vec![found])
        }
    };
    let denied = ResponseError::GroupAuthorizationFailed;
    for alter in [true, false] {
        let run = async |admin: Admin| match alter {
            true => {
                let offsets = [(tp("t", 0), OffsetAndMetadata::from(1))];
                admin.alter_group_offsets("g", offsets).await.map(drop)
            }
            false => admin
                .delete_group_offsets("g", [tp("t", 0)])
                .await
                .map(drop),
        };
        let mock = Mock::new();
        mock.on::<FindCoordinatorRequest>(lookup(denied));
        let error = run(mock.admin()).await.unwrap_err();
        assert_eq!(error.code(), Some(denied));
        mock.done();

        for again in [
            ResponseError::CoordinatorNotAvailable,
            ResponseError::CoordinatorLoadInProgress,
        ] {
            let mock = Mock::new();
            mock.on::<FindCoordinatorRequest>(lookup(again));
            match alter {
                true => mock.on::<OffsetCommitRequest>(|_, _| OffsetCommitResponse::default()),
                false => mock.on::<OffsetDeleteRequest>(|_, _| OffsetDeleteResponse::default()),
            }
            run(mock.admin()).await.unwrap();
            assert_eq!(mock.seen::<FindCoordinatorRequest>().len(), 2);
            mock.done();
        }
    }
}

/// Java: KafkaAdminClientTest.testDescribeUserScramCredentials,
/// Java: KafkaAdminClientConfigTest.testDescribeUserScramCredentials
#[tokio::test(start_paused = true)]
async fn the_mechanisms_of_users_are_described() {
    let mock = Mock::new();
    let response = || {
        let credential = |mechanism: i8, iterations: i32| {
            CredentialInfo::default()
                .with_mechanism(mechanism)
                .with_iterations(iterations)
        };
        let user = |name: &str, credentials| {
            DescribeUserScramCredentialsResult::default()
                .with_user(str_bytes(name))
                .with_credential_infos(credentials)
        };
        DescribeUserScramCredentialsResponse::default().with_results(vec![
            user("a", vec![credential(1, 4096), credential(2, 8192)]),
            user("b", vec![credential(1, 4096)]),
        ])
    };
    let admin = mock.admin();
    let users = vec!["a".to_string(), "b".to_string()];
    // Kafka 4.4.0 DescribeUserScramCredentialsRequest.Builder.build(0).serialize().
    let all: &[u8] = &[1, 0];
    let named: &[u8] = &[3, 2, b'a', 0, 2, b'b', 0, 0];
    for (asked, sent) in [(None, all), (Some(vec![]), all), (Some(users), named)] {
        mock.act::<DescribeUserScramCredentialsRequest>(move |_, version, request| {
            use kafka_protocol::protocol::Encodable;
            assert_eq!(version, 0);
            let mut body = bytes::BytesMut::new();
            request.encode(&mut body, version).unwrap();
            assert_eq!(&body[..], sent);
            Action::Reply(response())
        });
        let results = admin.describe_user_scram_credentials(asked).await.unwrap();
        assert_eq!(results.len(), 2);
        let sha256 = kafka_client::admin::ScramCredential {
            mechanism: ScramMechanism::Sha256,
            iterations: 4096,
        };
        let sha512 = kafka_client::admin::ScramCredential {
            mechanism: ScramMechanism::Sha512,
            iterations: 8192,
        };
        assert_eq!(results["a"].as_deref().unwrap(), [sha256, sha512]);
        assert_eq!(results["b"].as_deref().unwrap(), [sha256]);
    }
    mock.done();
}

/// Java: KafkaAdminClientTest.testListConfigResources, KafkaAdminClientTest.testListConfigResourcesEmpty,
/// Java: KafkaAdminClientTest.testListConfigResourcesNotSupported,
/// Java: KafkaAdminClientTest.testListClientMetricsResources,
/// Java: KafkaAdminClientTest.testListClientMetricsResourcesEmpty,
/// Java: KafkaAdminClientTest.testListClientMetricsResourcesNotSupported
#[tokio::test(start_paused = true)]
async fn config_resources_are_listed() {
    let mock = Mock::new();
    let named = |name: &str, kind: i8| {
        Listed::default()
            .with_resource_name(str_bytes(name))
            .with_resource_type(kind)
    };
    mock.on::<ListConfigResourcesRequest>(move |_, request| {
        assert_eq!(request.resource_types, [2, 16]);
        let resources = vec![named("a", 2), named("m", 16)];
        ListConfigResourcesResponse::default().with_config_resources(resources)
    });
    let admin = mock.admin();
    let kinds = [ConfigKind::Topic, ConfigKind::ClientMetrics];
    let listed = admin.list_config_resources(&kinds).await.unwrap();
    let expected = [
        ConfigResource::topic("a"),
        ConfigResource::client_metrics("m"),
    ];
    assert_eq!(listed, expected);
    mock.on::<ListConfigResourcesRequest>(|_, _| ListConfigResourcesResponse::default());
    assert_eq!(admin.list_config_resources(&[]).await.unwrap(), []);
    // Version 0 knows client metrics only.
    mock.versions::<ListConfigResourcesRequest>(0, 0);
    mock.act::<ListConfigResourcesRequest>(move |_, version, request| {
        assert_eq!(version, 0);
        assert!(request.resource_types.is_empty());
        let resources = vec![named("m", 16)];
        Action::Reply(ListConfigResourcesResponse::default().with_config_resources(resources))
    });
    let admin = mock.admin();
    let metrics = [ConfigKind::ClientMetrics];
    let listed = admin.list_config_resources(&metrics).await.unwrap();
    assert_eq!(listed, [ConfigResource::client_metrics("m")]);
    let error = admin.list_config_resources(&kinds).await.unwrap_err();
    assert!(matches!(error, Error::UnsupportedVersion(_)), "{error}");
    mock.without::<ListConfigResourcesRequest>();
    let error = mock
        .admin()
        .list_config_resources(&metrics)
        .await
        .unwrap_err();
    assert!(matches!(error, Error::UnsupportedVersion(_)), "{error}");
    mock.done();
}

/// Java: KafkaAdminClientTest.testAddRaftVoterRequest, KafkaAdminClientTest.testRemoveRaftVoterRequest
#[tokio::test(start_paused = true)]
async fn voters_of_the_quorum_are_added_and_removed() {
    let mock = Mock::new();
    let directory = uuid::Uuid::from_u128(7);
    mock.on::<AddRaftVoterRequest>(move |_, request| {
        assert_eq!(request.cluster_id.as_deref(), Some("c"));
        assert_eq!(
            (request.voter_id, request.voter_directory_id),
            (3, directory)
        );
        assert_eq!(request.listeners[0].host.as_str(), "host");
        assert_eq!(request.listeners[0].port, 9093);
        AddRaftVoterResponse::default()
    });
    mock.on::<RemoveRaftVoterRequest>(move |_, request| {
        assert_eq!(request.cluster_id, None);
        assert_eq!(
            (request.voter_id, request.voter_directory_id),
            (3, directory)
        );
        RemoveRaftVoterResponse::default()
    });
    let admin = mock.admin();
    let endpoint = kafka_client::admin::RaftVoterEndpoint {
        name: "CONTROLLER".to_string(),
        host: "host".to_string(),
        port: 9093,
    };
    let added = admin
        .add_raft_voter(3, directory, &[endpoint], Some("c"))
        .await;
    added.unwrap();
    admin.remove_raft_voter(3, directory, None).await.unwrap();
    mock.done();
}

/// Java: KafkaAdminClientTest.testListGroupsMetadataFailure
#[tokio::test(start_paused = true)]
async fn finding_the_brokers_and_asking_them_share_the_time_of_a_call() {
    let mock = Mock::new();
    mock.state().brokers = std::collections::BTreeSet::from([0]);
    for _ in 0..3 {
        mock.silent::<kafka_protocol::messages::ListGroupsRequest>();
    }
    mock.on::<MetadataRequest>(|_, _| Default::default());
    let admin = mock.admin().with_timeout(Duration::from_secs(5));
    let start = tokio::time::Instant::now();
    let results = admin.list_groups().await.unwrap();
    assert!(
        results[&0].as_ref().unwrap_err().is_timeout(),
        "{results:?}"
    );
    assert_eq!(start.elapsed().as_secs(), 5);
}

/// The calls can run in a task of their own.
#[tokio::test(start_paused = true)]
async fn calls_can_be_spawned() {
    let mock = Mock::new();
    let admin = mock.admin().with_timeout(Duration::from_millis(10));
    let task = tokio::spawn(async move {
        let _ = admin.create_topics([NewTopic::new("a", 1, 1)]).await;
        let _ = admin.describe_topics(["a"]).await;
        let _ = admin.describe_consumer_groups(["g"]).await;
        let _ = admin.remove_all_members("g", None).await;
        let _ = admin.list_groups().await;
        let _ = admin.describe_features().await;
    });
    task.await.expect("it ends");
}
