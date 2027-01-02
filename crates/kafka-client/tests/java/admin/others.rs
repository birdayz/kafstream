//! Transactions, configs, access, users and the cluster.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use bytes::Bytes;
use kafka_client::Error;
use kafka_client::admin::{
    AbortTransactionSpec, Acl, AclFilter, AclOperation, AclPermission, Admin, AlterConfigOp,
    ConfigKind, ConfigResource, ConfigSource, FeatureUpdate, ListTransactionsOptions, PatternType,
    QuotaAlteration, QuotaFilter, QuotaMatch, Replica, ResourceType, ScramAlteration,
    ScramMechanism, TransactionState, UpgradeType,
};
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::alter_client_quotas_response as quota_result;
use kafka_protocol::messages::alter_replica_log_dirs_response::{
    AlterReplicaLogDirPartitionResult, AlterReplicaLogDirTopicResult,
};
use kafka_protocol::messages::alter_user_scram_credentials_response::AlterUserScramCredentialsResult;
use kafka_protocol::messages::api_versions_response::{FinalizedFeatureKey, SupportedFeatureKey};
use kafka_protocol::messages::create_acls_response::AclCreationResult;
use kafka_protocol::messages::delete_acls_response::{
    DeleteAclsFilterResult, DeleteAclsMatchingAcl,
};
use kafka_protocol::messages::describe_acls_response::{AclDescription, DescribeAclsResource};
use kafka_protocol::messages::describe_client_quotas_response as quotas;
use kafka_protocol::messages::describe_cluster_response::DescribeClusterBroker;
use kafka_protocol::messages::describe_configs_response::{
    DescribeConfigsResourceResult, DescribeConfigsResult,
};
use kafka_protocol::messages::describe_log_dirs_response::{
    DescribeLogDirsPartition, DescribeLogDirsResult, DescribeLogDirsTopic,
};
use kafka_protocol::messages::describe_producers_response::{
    PartitionResponse, ProducerState, TopicResponse,
};
use kafka_protocol::messages::describe_quorum_response::{PartitionData, ReplicaState, TopicData};
use kafka_protocol::messages::describe_transactions_response::{
    TopicData as TxnTopic, TransactionState as Txn,
};
use kafka_protocol::messages::incremental_alter_configs_response::AlterConfigsResourceResponse;
use kafka_protocol::messages::list_transactions_response::TransactionState as Listed;
use kafka_protocol::messages::update_features_response::UpdatableFeatureResult;
use kafka_protocol::messages::write_txn_markers_response::{
    WritableTxnMarkerPartitionResult, WritableTxnMarkerResult, WritableTxnMarkerTopicResult,
};
use kafka_protocol::messages::{
    AlterClientQuotasRequest, AlterClientQuotasResponse, AlterReplicaLogDirsRequest,
    AlterReplicaLogDirsResponse, AlterUserScramCredentialsRequest,
    AlterUserScramCredentialsResponse, ApiVersionsRequest, BrokerId, CreateAclsRequest,
    CreateAclsResponse, DeleteAclsRequest, DeleteAclsResponse, DescribeAclsRequest,
    DescribeAclsResponse, DescribeClientQuotasRequest, DescribeClientQuotasResponse,
    DescribeClusterRequest, DescribeClusterResponse, DescribeConfigsRequest,
    DescribeConfigsResponse, DescribeLogDirsRequest, DescribeLogDirsResponse,
    DescribeProducersRequest, DescribeProducersResponse, DescribeQuorumRequest,
    DescribeQuorumResponse, DescribeTransactionsRequest, DescribeTransactionsResponse,
    IncrementalAlterConfigsRequest, IncrementalAlterConfigsResponse, InitProducerIdRequest,
    InitProducerIdResponse, ListTransactionsRequest, ListTransactionsResponse, ProducerId,
    TransactionalId, UnregisterBrokerRequest, UnregisterBrokerResponse,
    UnregisterControllerRequest, UnregisterControllerResponse, UpdateFeaturesRequest,
    UpdateFeaturesResponse, WriteTxnMarkersRequest, WriteTxnMarkersResponse,
};

use super::groups::{After, after};
use super::mock::Mock;
use super::{code, outcomes, str_bytes, topic, tp};

const NOT_CONTROLLER: ResponseError = ResponseError::NotController;

fn markers(producer: i64, partition: i32, error: i16) -> WriteTxnMarkersResponse {
    let partition = WritableTxnMarkerPartitionResult::default()
        .with_partition_index(partition)
        .with_error_code(error);
    let topic = WritableTxnMarkerTopicResult::default()
        .with_name(topic("a"))
        .with_partitions(vec![partition]);
    let marker = WritableTxnMarkerResult::default()
        .with_producer_id(ProducerId(producer))
        .with_topics(vec![topic]);
    WriteTxnMarkersResponse::default().with_markers(vec![marker])
}

fn hanging() -> AbortTransactionSpec {
    AbortTransactionSpec {
        partition: tp("a", 0),
        producer_id: 5,
        producer_epoch: 2,
        coordinator_epoch: 9,
    }
}

/// Java: KafkaAdminClientTest.testAbortTransaction, AbortTransactionHandlerTest.testValidBuildRequestCall,
/// Java: AbortTransactionHandlerTest.testSuccessfulResponse, AbortTransactionHandlerTest.testFatalErrors,
/// Java: AbortTransactionHandlerTest.testRetriableErrors, AbortTransactionHandlerTest.testInvalidResponse
#[tokio::test(start_paused = true)]
async fn a_hanging_transaction_is_aborted_by_the_leader() {
    use ResponseError::*;
    let mock = Mock::new();
    mock.state().topics.insert("a".to_string(), vec![1]);
    mock.on::<WriteTxnMarkersRequest>(|broker, request| {
        assert_eq!(broker, 1);
        let marker = &request.markers[0];
        assert!(!marker.transaction_result);
        assert_eq!((marker.producer_id.0, marker.producer_epoch), (5, 2));
        assert_eq!(marker.coordinator_epoch, 9);
        assert_eq!(marker.topics[0].partition_indexes, [0]);
        markers(5, 0, 0)
    });
    mock.admin().abort_transaction(hanging()).await.unwrap();

    for error in [
        ClusterAuthorizationFailed,
        InvalidProducerEpoch,
        TransactionCoordinatorFenced,
        RequestTimedOut,
    ] {
        mock.on::<WriteTxnMarkersRequest>(move |_, _| markers(5, 0, code(error)));
        let got = mock.admin().abort_transaction(hanging()).await;
        assert_eq!(got.unwrap_err().code(), Some(error));
    }
    for error in [
        NotLeaderOrFollower,
        ReplicaNotAvailable,
        BrokerNotAvailable,
        UnknownTopicOrPartition,
    ] {
        mock.on::<WriteTxnMarkersRequest>(move |_, _| markers(5, 0, code(error)));
        mock.on::<WriteTxnMarkersRequest>(|_, _| markers(5, 0, 0));
        mock.admin().abort_transaction(hanging()).await.unwrap();
    }
    for wrong in [
        markers(6, 0, 0),
        markers(5, 1, 0),
        WriteTxnMarkersResponse::default(),
    ] {
        mock.on::<WriteTxnMarkersRequest>(move |_, _| wrong.clone());
        let got = mock.admin().abort_transaction(hanging()).await;
        assert_eq!(got.unwrap_err().code(), Some(UnknownServerError));
    }
    mock.done();
}

/// Java: KafkaAdminClientTest.testAbortTransactionFindLeaderAfterDisconnect
#[tokio::test(start_paused = true)]
async fn aborting_finds_the_leader_after_a_lost_connection() {
    let mock = Mock::new();
    mock.state().topics.insert("a".to_string(), vec![1]);
    let state = mock.clone();
    mock.act::<WriteTxnMarkersRequest>(move |_, _, _| {
        state.state().topics.insert("a".to_string(), vec![2]);
        super::mock::Action::Disconnect
    });
    mock.on::<WriteTxnMarkersRequest>(|broker, _| {
        assert_eq!(broker, 2);
        markers(5, 0, 0)
    });
    mock.admin().abort_transaction(hanging()).await.unwrap();
    mock.done();
}

fn producers(error: i16) -> DescribeProducersResponse {
    let producer = ProducerState::default()
        .with_producer_id(ProducerId(5))
        .with_producer_epoch(2)
        .with_last_sequence(10)
        .with_coordinator_epoch(-1)
        .with_current_txn_start_offset(7);
    let partition = PartitionResponse::default()
        .with_partition_index(0)
        .with_error_code(error)
        .with_active_producers(vec![producer]);
    let topic = TopicResponse::default()
        .with_name(topic("a"))
        .with_partitions(vec![partition]);
    DescribeProducersResponse::default().with_topics(vec![topic])
}

/// Java: KafkaAdminClientTest.testDescribeProducers, KafkaAdminClientTest.testDescribeProducersTimeout,
/// Java: KafkaAdminClientTest.testDescribeProducersRetryAfterDisconnect,
/// Java: DescribeProducersHandlerTest.testBuildRequest, DescribeProducersHandlerTest.testCompletedResult,
/// Java: DescribeProducersHandlerTest.testBrokerIdNotSetInOptions, DescribeProducersHandlerTest.testBrokerIdSetInOptions
#[tokio::test(start_paused = true)]
async fn producers_are_described_by_the_leader_or_a_named_replica() {
    let mock = Mock::new();
    mock.state().topics.insert("a".to_string(), vec![1]);
    mock.disconnect::<DescribeProducersRequest>();
    mock.on::<DescribeProducersRequest>(|broker, request| {
        assert_eq!(broker, 1);
        assert_eq!(request.topics[0].partition_indexes, [0]);
        producers(0)
    });
    let admin = mock.admin();
    let results = admin.describe_producers([tp("a", 0)]).await.unwrap();
    let state = &results[&tp("a", 0)].as_ref().unwrap()[0];
    assert_eq!(state.producer_id, 5);
    assert_eq!(state.coordinator_epoch, None);
    assert_eq!(state.current_transaction_start_offset, Some(7));
    mock.on::<DescribeProducersRequest>(|broker, _| {
        assert_eq!(broker, 2);
        producers(0)
    });
    let results = admin.describe_producers_with([tp("a", 0)], Some(2)).await;
    assert!(results.unwrap()[&tp("a", 0)].is_ok());

    mock.silent::<DescribeProducersRequest>();
    let admin = admin.with_timeout(Duration::from_secs(2));
    let results = admin.describe_producers([tp("a", 0)]).await.unwrap();
    assert!(results[&tp("a", 0)].as_ref().unwrap_err().is_timeout());
}

/// Java: DescribeProducersHandlerTest.testUnmappedAfterNotLeaderError,
/// Java: DescribeProducersHandlerTest.testFatalNotLeaderErrorIfStaticMapped,
/// Java: DescribeProducersHandlerTest.testInvalidTopic, DescribeProducersHandlerTest.testAuthorizationFailure,
/// Java: DescribeProducersHandlerTest.testUnexpectedError, DescribeProducersHandlerTest.testRetriableErrors
#[tokio::test(start_paused = true)]
async fn errors_of_describing_producers() {
    use ResponseError::*;
    let mock = Mock::new();
    mock.state().topics.insert("a".to_string(), vec![1]);
    let run = async |broker: Option<i32>| {
        let admin = mock.admin();
        let results = admin.describe_producers_with([tp("a", 0)], broker).await;
        outcomes(&results.unwrap())[&tp("a", 0)]
    };
    for error in [
        InvalidTopicException,
        TopicAuthorizationFailed,
        UnknownServerError,
    ] {
        mock.on::<DescribeProducersRequest>(move |_, _| producers(code(error)));
        assert_eq!(run(None).await, Some(error));
    }
    for error in [NotLeaderOrFollower, UnknownTopicOrPartition] {
        mock.on::<DescribeProducersRequest>(move |_, _| producers(code(error)));
        mock.on::<DescribeProducersRequest>(|_, _| producers(0));
        assert_eq!(run(None).await, None);
    }
    mock.on::<DescribeProducersRequest>(|_, _| producers(code(NotLeaderOrFollower)));
    assert_eq!(run(Some(1)).await, Some(NotLeaderOrFollower));
    mock.done();
}

fn transaction(error: i16) -> DescribeTransactionsResponse {
    let partitions = TxnTopic::default()
        .with_topic(topic("a"))
        .with_partitions(vec![1, 0]);
    let state = Txn::default()
        .with_transactional_id(TransactionalId(str_bytes("t")))
        .with_error_code(error)
        .with_transaction_state(str_bytes("Ongoing"))
        .with_producer_id(ProducerId(5))
        .with_producer_epoch(3)
        .with_transaction_timeout_ms(1000)
        .with_transaction_start_time_ms(-1)
        .with_topics(vec![partitions]);
    DescribeTransactionsResponse::default().with_transaction_states(vec![state])
}

async fn describe_transaction(admin: Admin) -> Option<ResponseError> {
    outcomes(&admin.describe_transactions(["t"]).await.unwrap())["t"]
}

/// Java: KafkaAdminClientTest.testDescribeTransactions,
/// Java: KafkaAdminClientTest.testRetryDescribeTransactionsAfterNotCoordinatorError,
/// Java: DescribeTransactionsHandlerTest.testBuildRequest,
/// Java: DescribeTransactionsHandlerTest.testHandleSuccessfulResponse,
/// Java: DescribeTransactionsHandlerTest.testHandleErrorResponse
#[tokio::test(start_paused = true)]
async fn transactions_are_described_by_their_coordinators() {
    let mock = Mock::new();
    mock.state().coordinators.insert("t".to_string(), 2);
    mock.on::<DescribeTransactionsRequest>(|broker, request| {
        assert_eq!(broker, 2);
        assert_eq!(request.transactional_ids, [TransactionalId(str_bytes("t"))]);
        transaction(0)
    });
    let results = mock.admin().describe_transactions(["t"]).await.unwrap();
    let described = results["t"].as_ref().unwrap();
    assert_eq!(described.coordinator, 2);
    assert_eq!(described.state, TransactionState::Ongoing);
    assert_eq!(described.start_time_ms, None);
    assert_eq!(
        described.partitions,
        BTreeSet::from([tp("a", 0), tp("a", 1)])
    );
    use ResponseError::*;
    for (error, expected) in [
        (NotCoordinator, After::LookedUpAgain),
        (CoordinatorNotAvailable, After::LookedUpAgain),
        (CoordinatorLoadInProgress, After::Again),
        (TransactionalIdNotFound, After::Fails),
        (TransactionalIdAuthorizationFailed, After::Fails),
        (UnknownServerError, After::Fails),
    ] {
        let got =
            after::<DescribeTransactionsRequest>(error, transaction, describe_transaction).await;
        assert_eq!(got, expected, "{error:?}");
    }
    mock.done();
}

fn new_epoch(error: i16) -> InitProducerIdResponse {
    InitProducerIdResponse::default()
        .with_error_code(error)
        .with_producer_id(ProducerId(5))
        .with_producer_epoch(4)
}

/// Java: KafkaAdminClientTransactionTest.testForceTerminateTransaction,
/// Java: KafkaAdminClientTransactionTest.testForceTerminateTransactionWithError,
/// Java: KafkaAdminClientTransactionTest.testForceTerminateTransactionWithCustomTimeout
#[tokio::test(start_paused = true)]
async fn terminate_fences_one_transactional_id() {
    use kafka_protocol::messages::find_coordinator_response::Coordinator;
    use kafka_protocol::messages::{FindCoordinatorRequest, FindCoordinatorResponse};

    let denied = ResponseError::TransactionalIdAuthorizationFailed;
    for (id, timeout, response) in [
        (
            "testForceTerminate",
            None,
            InitProducerIdResponse::default()
                .with_producer_id(ProducerId(5678))
                .with_producer_epoch(123),
        ),
        (
            "testForceTerminateError",
            None,
            InitProducerIdResponse::default().with_error_code(code(denied)),
        ),
        (
            "testForceTerminateTimeout",
            Some(10_000),
            InitProducerIdResponse::default()
                .with_producer_id(ProducerId(9012))
                .with_producer_epoch(456),
        ),
    ] {
        let mock = Mock::new();
        mock.on::<FindCoordinatorRequest>(move |_, request| {
            assert_eq!(request.key_type, 1);
            assert_eq!(request.coordinator_keys, [str_bytes(id)]);
            let found = Coordinator::default()
                .with_key(str_bytes(id))
                .with_node_id(BrokerId(2))
                .with_host(str_bytes("broker2"))
                .with_port(9092);
            FindCoordinatorResponse::default().with_coordinators(vec![found])
        });
        let admin =
            Admin::new(mock.client_with(|config| config.request_timeout = Duration::from_secs(17)));
        let expected = response.error_code;
        mock.on::<InitProducerIdRequest>(move |broker, request| {
            assert_eq!(broker, 2);
            assert_eq!(
                request.transactional_id,
                Some(TransactionalId(str_bytes(id)))
            );
            assert_eq!((request.producer_id.0, request.producer_epoch), (-1, -1));
            assert_eq!(request.transaction_timeout_ms, timeout.unwrap_or(17_000));
            response.clone()
        });
        let admin = match timeout {
            Some(ms) => admin.with_timeout(Duration::from_millis(ms as u64)),
            None => admin,
        };
        let result = admin.force_terminate_transaction(id).await;
        if expected == 0 {
            result.unwrap();
        } else {
            assert_eq!(result.unwrap_err().code(), Some(denied));
        }
        assert_eq!(mock.seen::<FindCoordinatorRequest>().len(), 1);
        assert_eq!(mock.seen::<InitProducerIdRequest>(), [2]);
        mock.done();
    }
}

/// Java: KafkaAdminClientTest.testFenceProducers, KafkaAdminClientTest.testForceTerminateTransaction,
/// Java: KafkaAdminClientTest.testForceTerminateTransactionWithError,
/// Java: KafkaAdminClientTest.testForceTerminateTransactionWithCustomTimeout,
/// Java: FenceProducersHandlerTest.testBuildRequest, FenceProducersHandlerTest.testBuildRequestOptionsTimeout,
/// Java: FenceProducersHandlerTest.testHandleSuccessfulResponse, FenceProducersHandlerTest.testHandleErrorResponse
#[tokio::test(start_paused = true)]
async fn producers_are_fenced_with_a_new_epoch() {
    let mock = Mock::new();
    for timeout in [30_000, 5_000] {
        mock.on::<InitProducerIdRequest>(move |_, request| {
            assert_eq!(request.transaction_timeout_ms, timeout);
            assert_eq!((request.producer_id.0, request.producer_epoch), (-1, -1));
            new_epoch(0)
        });
    }
    let admin = mock.admin();
    let results = admin.fence_producers(["t"]).await.unwrap();
    let id = results["t"].as_ref().unwrap();
    assert_eq!((id.producer_id, id.epoch), (5, 4));
    let admin = admin.with_timeout(Duration::from_secs(5));
    admin.force_terminate_transaction("t").await.unwrap();

    let fenced = ResponseError::ProducerFenced;
    mock.on::<InitProducerIdRequest>(move |_, _| new_epoch(code(fenced)));
    let error = admin.force_terminate_transaction("t").await.unwrap_err();
    assert_eq!(error.code(), Some(fenced));

    use ResponseError::*;
    for (error, expected) in [
        (NotCoordinator, After::LookedUpAgain),
        (CoordinatorNotAvailable, After::LookedUpAgain),
        (CoordinatorLoadInProgress, After::Again),
        (ConcurrentTransactions, After::Again),
        (ClusterAuthorizationFailed, After::Fails),
        (TransactionalIdAuthorizationFailed, After::Fails),
        (UnknownServerError, After::Fails),
    ] {
        let run = async |a: Admin| outcomes(&a.fence_producers(["t"]).await.unwrap())["t"];
        let got = after::<InitProducerIdRequest>(error, new_epoch, run).await;
        assert_eq!(got, expected, "{error:?}");
    }
    mock.done();
}

fn listing(id: &str) -> ListTransactionsResponse {
    let state = Listed::default()
        .with_transactional_id(TransactionalId(str_bytes(id)))
        .with_producer_id(ProducerId(5))
        .with_transaction_state(str_bytes("PrepareCommit"));
    ListTransactionsResponse::default().with_transaction_states(vec![state])
}

/// Java: KafkaAdminClientTest.testListTransactions, ListTransactionsHandlerTest.testBuildRequestWithoutFilters,
/// Java: ListTransactionsHandlerTest.testBuildRequestWithFilteredProducerId,
/// Java: ListTransactionsHandlerTest.testBuildRequestWithEmptyFilteredTransactionalIdPattern,
/// Java: ListTransactionsHandlerTest.testBuildRequestWithNullFilteredTransactionalIdPattern,
/// Java: ListTransactionsHandlerTest.testBuildRequestWithFilteredState,
/// Java: ListTransactionsHandlerTest.testBuildRequestWithDurationFilter,
/// Java: ListTransactionsHandlerTest.testBuildRequestWithFilteredTransactionalIdPattern,
/// Java: ListTransactionsHandlerTest.testHandleSuccessfulResponse,
/// Java: ListTransactionsHandlerTest.testHandleResponseWithFatalErrors,
/// Java: ListTransactionsHandlerTest.testCoordinatorLoadingErrorIsRetriable
#[tokio::test(start_paused = true)]
async fn each_broker_lists_its_transactions() {
    let mock = Mock::new();
    mock.state().brokers = BTreeSet::from([0]);
    mock.on::<ListTransactionsRequest>(|_, request| {
        assert_eq!(request.duration_filter, -1);
        assert_eq!(request.transactional_id_pattern, None);
        let loading = code(ResponseError::CoordinatorLoadInProgress);
        ListTransactionsResponse::default().with_error_code(loading)
    });
    mock.on::<ListTransactionsRequest>(|_, _| listing("t"));
    let admin = mock.admin();
    let results = admin.list_transactions().await.unwrap();
    let listed = &results[&0].as_ref().unwrap()[0];
    assert_eq!(listed.transactional_id, "t");
    assert_eq!(listed.state, TransactionState::PrepareCommit);

    mock.on::<ListTransactionsRequest>(|_, request| {
        assert_eq!(request.state_filters, [str_bytes("Ongoing")]);
        assert_eq!(request.producer_id_filters, [ProducerId(5)]);
        assert_eq!(request.duration_filter, 2000);
        assert_eq!(request.transactional_id_pattern, Some(str_bytes("t.*")));
        listing("t")
    });
    let options = ListTransactionsOptions {
        states: BTreeSet::from([TransactionState::Ongoing]),
        producer_ids: BTreeSet::from([5]),
        duration: Some(Duration::from_secs(2)),
        transactional_id_pattern: Some("t.*".to_string()),
    };
    let results = admin.list_transactions_with(options.clone()).await.unwrap();
    assert!(results[&0].is_ok());

    // An empty pattern is none.
    mock.on::<ListTransactionsRequest>(|_, request| {
        assert_eq!(request.transactional_id_pattern, None);
        listing("t")
    });
    let empty = ListTransactionsOptions {
        transactional_id_pattern: Some(String::new()),
        ..Default::default()
    };
    let results = admin.list_transactions_with(empty).await.unwrap();
    assert!(results[&0].is_ok());

    mock.versions::<ListTransactionsRequest>(0, 1);
    let results = mock.admin().list_transactions_with(options).await.unwrap();
    assert!(matches!(results[&0], Err(Error::UnsupportedVersion(_))));

    mock.versions::<ListTransactionsRequest>(0, 2);
    let shutting = ResponseError::CoordinatorNotAvailable;
    mock.on::<ListTransactionsRequest>(move |_, _| {
        ListTransactionsResponse::default().with_error_code(code(shutting))
    });
    let results = mock.admin().list_transactions().await.unwrap();
    assert_eq!(outcomes(&results)[&0], Some(shutting));
    mock.done();
}

fn configs(kind: i8, name: &str, error: i16) -> DescribeConfigsResult {
    let entry = DescribeConfigsResourceResult::default()
        .with_name(str_bytes("retention.ms"))
        .with_value(Some(str_bytes("1")))
        .with_config_source(1)
        .with_config_type(5);
    DescribeConfigsResult::default()
        .with_resource_type(kind)
        .with_resource_name(str_bytes(name))
        .with_error_code(error)
        .with_configs(vec![entry])
}

fn described(results: Vec<DescribeConfigsResult>) -> DescribeConfigsResponse {
    DescribeConfigsResponse::default().with_results(results)
}

fn empty_config(kind: i8, name: &str) -> DescribeConfigsResult {
    DescribeConfigsResult::default()
        .with_resource_type(kind)
        .with_resource_name(str_bytes(name))
}

/// Java: KafkaAdminClientConfigTest.testDescribeConfigsPartialResponse,
/// Java: KafkaAdminClientConfigTest.testDescribeConfigsUnrequested
#[tokio::test(start_paused = true)]
async fn empty_topic_configs_are_not_missing_results() {
    let mock = Mock::new();
    let admin = mock.admin();
    let topic = ConfigResource::topic("topic");
    let other = ConfigResource::topic("topic2");
    mock.on::<DescribeConfigsRequest>(|_, request| {
        let keys: Vec<_> = request
            .resources
            .iter()
            .map(|r| (r.resource_type, r.resource_name.as_str()))
            .collect();
        assert_eq!(keys, [(2, "topic"), (2, "topic2")]);
        described(vec![empty_config(2, "topic")])
    });
    let results = admin
        .describe_configs([topic.clone(), other.clone()])
        .await
        .unwrap();
    assert_eq!(results.len(), 2);
    assert!(results[&topic].as_ref().unwrap().is_empty());
    assert_eq!(
        outcomes(&results)[&other],
        Some(ResponseError::UnknownServerError)
    );

    mock.on::<DescribeConfigsRequest>(|_, request| {
        assert_eq!(request.resources.len(), 1);
        assert_eq!(request.resources[0].resource_type, 2);
        assert_eq!(request.resources[0].resource_name.as_str(), "topic");
        described(vec![
            empty_config(2, "topic"),
            empty_config(2, "unrequested"),
        ])
    });
    let results = admin.describe_configs([topic.clone()]).await.unwrap();
    assert_eq!(results.len(), 1);
    assert!(results[&topic].as_ref().unwrap().is_empty());
    mock.done();
}

/// Java: KafkaAdminClientConfigTest.testDescribeClientMetricsConfigs,
/// Java: KafkaAdminClientConfigTest.testDescribeConsumerGroupConfigs
#[tokio::test(start_paused = true)]
async fn each_subscription_and_group_has_its_own_empty_config() {
    for (kind, names, keys) in [
        (
            16,
            ["sub1", "sub2"],
            [
                ConfigResource::client_metrics("sub1"),
                ConfigResource::client_metrics("sub2"),
            ],
        ),
        (
            32,
            ["group1", "group2"],
            [
                ConfigResource::group("group1"),
                ConfigResource::group("group2"),
            ],
        ),
    ] {
        let mock = Mock::new();
        mock.on::<DescribeConfigsRequest>(move |_, request| {
            let sent: Vec<_> = request
                .resources
                .iter()
                .map(|r| (r.resource_type, r.resource_name.as_str()))
                .collect();
            assert_eq!(sent, names.map(|name| (kind, name)));
            described(
                names
                    .into_iter()
                    .rev()
                    .map(|name| empty_config(kind, name))
                    .collect(),
            )
        });
        let results = mock.admin().describe_configs(keys.clone()).await.unwrap();
        assert_eq!(results.len(), 2);
        for key in keys {
            assert!(results[&key].as_ref().unwrap().is_empty());
        }
        mock.done();
    }
}

/// Java: KafkaAdminClientConfigTest.testDescribeBrokerConfigs,
/// Java: KafkaAdminClientConfigTest.testDescribeBrokerAndLogConfigs
#[tokio::test(start_paused = true)]
async fn describe_configs_groups_by_broker_not_kind() {
    let mock = Mock::new();
    let admin = mock.admin();
    for _ in 0..2 {
        mock.on::<DescribeConfigsRequest>(|broker, request| {
            assert!(matches!(broker, 0 | 1));
            let name = broker.to_string();
            assert_eq!(request.resources.len(), 1);
            assert_eq!(request.resources[0].resource_type, 4);
            assert_eq!(request.resources[0].resource_name.as_str(), name);
            described(vec![empty_config(4, &name)])
        });
    }
    let brokers = [ConfigResource::broker(0), ConfigResource::broker(1)];
    let results = admin.describe_configs(brokers.clone()).await.unwrap();
    assert_eq!(results.len(), 2);
    for broker in brokers {
        assert!(results[&broker].as_ref().unwrap().is_empty());
    }

    mock.on::<DescribeConfigsRequest>(|broker, request| {
        assert_eq!(broker, 0);
        assert_eq!(request.resources.len(), 2);
        let keys: BTreeSet<_> = request
            .resources
            .iter()
            .map(|r| (r.resource_type, r.resource_name.as_str()))
            .collect();
        assert_eq!(keys, BTreeSet::from([(4, "0"), (8, "0")]));
        described(vec![empty_config(8, "0"), empty_config(4, "0")])
    });
    let both = [ConfigResource::broker(0), ConfigResource::broker_logger(0)];
    let results = admin.describe_configs(both.clone()).await.unwrap();
    assert_eq!(results.len(), 2);
    for resource in both {
        assert!(results[&resource].as_ref().unwrap().is_empty());
    }
    mock.done();
}

/// Java: KafkaAdminClientTest.testDescribeBrokerConfigs, KafkaAdminClientTest.testDescribeBrokerAndLogConfigs,
/// Java: KafkaAdminClientTest.testDescribeConfigsPartialResponse, KafkaAdminClientTest.testDescribeConfigsUnrequested,
/// Java: KafkaAdminClientTest.testDescribeConsumerGroupConfigs, KafkaAdminClientTest.testDescribeClientMetricsConfigs
#[tokio::test(start_paused = true)]
async fn configs_of_a_broker_come_from_that_broker() {
    let mock = Mock::new();
    for _ in 0..3 {
        mock.on::<DescribeConfigsRequest>(|broker, request| {
            let results = request.resources.iter().map(|r| {
                if r.resource_type == 4 || r.resource_type == 8 {
                    assert_eq!(r.resource_name.as_str(), broker.to_string());
                }
                configs(r.resource_type, &r.resource_name, 0)
            });
            // What nobody has asked for is ignored.
            let mut results: Vec<_> = results.collect();
            results.push(configs(2, "other", 0));
            described(results)
        });
    }
    let resources = [
        ConfigResource::broker(1),
        ConfigResource::broker_logger(1),
        ConfigResource::broker(2),
        ConfigResource::topic("a"),
        ConfigResource::group("g"),
        ConfigResource::client_metrics("m"),
    ];
    let admin = mock.admin();
    let results = admin.describe_configs(resources.clone()).await.unwrap();
    assert_eq!(results.len(), 6);
    let entry = &results[&resources[3]].as_ref().unwrap()[0];
    assert_eq!(entry.value.as_deref(), Some("1"));
    assert_eq!(entry.source, ConfigSource::Topic);

    let denied = ResponseError::TopicAuthorizationFailed;
    mock.on::<DescribeConfigsRequest>(move |_, _| described(vec![configs(2, "a", code(denied))]));
    let topics = [ConfigResource::topic("a"), ConfigResource::topic("b")];
    let results = outcomes(&admin.describe_configs(topics.clone()).await.unwrap());
    assert_eq!(results[&topics[0]], Some(denied));
    assert_eq!(results[&topics[1]], Some(ResponseError::UnknownServerError));
    let no_broker = ConfigResource {
        kind: ConfigKind::Broker,
        name: "x".to_string(),
    };
    let results = admin.describe_configs([no_broker.clone()]).await.unwrap();
    let invalid = Some(ResponseError::InvalidRequest);
    assert_eq!(outcomes(&results)[&no_broker], invalid);
    mock.done();
}

/// Java: KafkaAdminClientConfigTest.testIncrementalAlterConfigs
#[tokio::test(start_paused = true)]
async fn incremental_config_errors_belong_to_their_resources() {
    use ResponseError::{ClusterAuthorizationFailed, InvalidConfig, InvalidRequest};
    use kafka_client::admin::ConfigOp;

    let mock = Mock::new();
    let admin = mock.admin();
    let broker = ConfigResource::default_broker();
    let metric = ConfigResource::client_metrics("metric1");
    let topic = ConfigResource::topic("topic1");
    let group = ConfigResource::group("group1");
    let append = |name, value| AlterConfigOp {
        op: ConfigOp::Append,
        ..AlterConfigOp::set(name, value)
    };
    let mut changes = BTreeMap::from([
        (
            broker.clone(),
            vec![AlterConfigOp::set("log.segment.bytes", "1073741")],
        ),
        (metric.clone(), vec![append("interval.ms", "1000")]),
        (topic.clone(), vec![append("compression.type", "gzip")]),
        (
            group.clone(),
            vec![AlterConfigOp::set(
                "group.initial.rebalance.delay.ms",
                "1000",
            )],
        ),
    ]);
    let replies = [
        (4, "", ClusterAuthorizationFailed, "authorization error"),
        (16, "metric1", InvalidRequest, "Subscription is not allowed"),
        (
            2,
            "topic1",
            InvalidRequest,
            "Config value append is not allowed for config",
        ),
        (
            32,
            "group1",
            InvalidConfig,
            "Unknown group config name: group.initial.rebalance.delay.ms",
        ),
    ];
    for success in [false, true] {
        mock.on::<IncrementalAlterConfigsRequest>(move |_, request| {
            assert!(!request.validate_only);
            let mut expected = BTreeMap::from([
                ((4, ""), (0, "log.segment.bytes", "1073741")),
                ((16, "metric1"), (2, "interval.ms", "1000")),
                (
                    (32, "group1"),
                    (0, "group.initial.rebalance.delay.ms", "1000"),
                ),
            ]);
            if !success {
                expected.insert((2, "topic1"), (2, "compression.type", "gzip"));
            }
            for resource in &request.resources {
                let key = (resource.resource_type, resource.resource_name.as_str());
                let (op, name, value) = expected.remove(&key).unwrap();
                assert_eq!(resource.configs.len(), 1);
                let config = &resource.configs[0];
                assert_eq!(config.config_operation, op);
                assert_eq!(config.name.as_str(), name);
                assert_eq!(config.value.as_deref(), Some(value));
            }
            assert!(expected.is_empty());
            let responses = replies
                .into_iter()
                .filter(|(kind, ..)| !success || *kind != 2)
                .map(|(kind, name, error, message)| {
                    let reply = AlterConfigsResourceResponse::default()
                        .with_resource_type(kind)
                        .with_resource_name(str_bytes(name));
                    if success {
                        reply
                    } else {
                        reply
                            .with_error_code(code(error))
                            .with_error_message(Some(str_bytes(message)))
                    }
                });
            IncrementalAlterConfigsResponse::default().with_responses(responses.collect())
        });
    }
    let results = admin
        .incremental_alter_configs(changes.clone())
        .await
        .unwrap();
    assert_eq!(results.len(), 4);
    for (key, (_, _, expected, detail)) in
        [&broker, &metric, &topic, &group].into_iter().zip(replies)
    {
        let error = results[key].as_ref().unwrap_err();
        assert_eq!(error.code(), Some(expected));
        assert!(
            matches!(error, Error::Broker { message, .. } if message.as_deref() == Some(detail))
        );
    }
    changes.remove(&topic);
    let results = admin.incremental_alter_configs(changes).await.unwrap();
    assert_eq!(results.len(), 3);
    for key in [broker, metric, group] {
        results[&key].as_ref().unwrap();
    }
    mock.done();
}

/// Java: KafkaAdminClientTest.testIncrementalAlterConfigs
#[tokio::test(start_paused = true)]
async fn configs_are_altered_one_value_at_a_time() {
    let mock = Mock::new();
    let altered = |error: i16| {
        let resource = AlterConfigsResourceResponse::default()
            .with_resource_type(2)
            .with_resource_name(str_bytes("a"))
            .with_error_code(error);
        IncrementalAlterConfigsResponse::default().with_responses(vec![resource])
    };
    mock.on::<IncrementalAlterConfigsRequest>(move |_, _| altered(code(NOT_CONTROLLER)));
    mock.on::<IncrementalAlterConfigsRequest>(move |_, request| {
        assert!(request.validate_only);
        let configs = &request.resources[0].configs;
        let ops: Vec<_> = configs.iter().map(|c| c.config_operation).collect();
        assert_eq!(ops, [0, 1]);
        assert_eq!(configs[1].value, None);
        altered(0)
    });
    let changes = vec![
        AlterConfigOp::set("retention.ms", "1"),
        AlterConfigOp::delete("cleanup.policy"),
    ];
    let options = kafka_client::admin::AlterConfigsOptions {
        validate_only: true,
    };
    let resource = ConfigResource::topic("a");
    let results = mock
        .admin()
        .incremental_alter_configs_with([(resource.clone(), changes)], options)
        .await;
    assert!(results.unwrap()[&resource].is_ok());
    mock.done();
}

fn acl(resource: &str) -> Acl {
    Acl {
        resource_type: ResourceType::Topic,
        resource_name: resource.to_string(),
        pattern_type: PatternType::Literal,
        principal: "User:ann".to_string(),
        host: "*".to_string(),
        operation: AclOperation::Read,
        permission: AclPermission::Allow,
    }
}

/// Java: CreateAclsRequestTest.shouldThrowOnV0IfNotLiteral
/// Java: DeleteAclsRequestTest.shouldThrowOnV0IfPrefixed
#[tokio::test(start_paused = true)]
async fn acl_mutations_reject_v0() {
    for pattern_type in [PatternType::Prefixed, PatternType::Literal] {
        let mock = Mock::new();
        mock.versions::<CreateAclsRequest>(0, 0);
        mock.versions::<DeleteAclsRequest>(0, 0);
        let admin = mock.admin();
        let binding = Acl {
            resource_type: ResourceType::Group,
            resource_name: "prefix".into(),
            pattern_type,
            principal: "User:*".into(),
            host: "127.0.0.1".into(),
            operation: AclOperation::Create,
            permission: AclPermission::Allow,
        };
        let created = admin.create_acls([binding.clone()]).await.unwrap();
        assert!(matches!(
            created[&binding],
            Err(Error::UnsupportedVersion(_))
        ));
        let filter = AclFilter {
            resource_type: binding.resource_type,
            resource_name: Some(binding.resource_name),
            pattern_type,
            principal: Some(binding.principal),
            host: Some(binding.host),
            operation: binding.operation,
            permission: binding.permission,
        };
        let deleted = admin.delete_acls([filter.clone()]).await.unwrap();
        assert!(matches!(
            deleted[&filter],
            Err(Error::UnsupportedVersion(_))
        ));
        assert!(mock.seen::<CreateAclsRequest>().is_empty());
        assert!(mock.seen::<DeleteAclsRequest>().is_empty());
        mock.done();
    }
}

/// Java: CreateAclsRequestTest.shouldRoundTripV1
/// Java: DeleteAclsRequestTest.shouldRoundTripV1
/// Java: DescribeAclsRequestTest.shouldRoundTripAnyV1
/// Java: DescribeAclsRequestTest.shouldRoundTripPrefixedV1
#[tokio::test(start_paused = true)]
async fn acl_request_bodies_v1() {
    use kafka_protocol::protocol::Encodable;

    // Java 4.4.0 build(1).serialize(), split at binding/filter boundaries.
    const LITERAL: &[u8] = b"\x02\0\x03foo\x03\0\x0eUser:ANONYMOUS\0\x09127.0.0.1\x03\x02";
    const PREFIX: &[u8] = b"\x03\0\x06prefix\x04\0\x06User:*\0\x09127.0.0.1\x05\x03";
    const ANY: &[u8] = b"\x03\0\x03bar\x01\0\x06User:*\0\x09127.0.0.1\x05\x03";
    fn body(request: impl Encodable) -> Vec<u8> {
        let mut bytes = bytes::BytesMut::new();
        request.encode(&mut bytes, 1).unwrap();
        bytes.to_vec()
    }
    let mock = Mock::new();
    mock.versions::<CreateAclsRequest>(1, 1);
    mock.versions::<DeleteAclsRequest>(1, 1);
    mock.versions::<DescribeAclsRequest>(1, 1);
    let admin = mock.admin();
    let literal = Acl {
        principal: "User:ANONYMOUS".into(),
        host: "127.0.0.1".into(),
        permission: AclPermission::Deny,
        ..acl("foo")
    };
    let prefix = Acl {
        resource_type: ResourceType::Group,
        resource_name: "prefix".into(),
        pattern_type: PatternType::Prefixed,
        principal: "User:*".into(),
        host: "127.0.0.1".into(),
        operation: AclOperation::Create,
        permission: AclPermission::Allow,
    };
    let filter = |a: &Acl| AclFilter {
        resource_type: a.resource_type,
        resource_name: Some(a.resource_name.clone()),
        pattern_type: a.pattern_type,
        principal: Some(a.principal.clone()),
        host: Some(a.host.clone()),
        operation: a.operation,
        permission: a.permission,
    };
    let any = AclFilter {
        resource_name: Some("bar".into()),
        pattern_type: PatternType::Any,
        ..filter(&prefix)
    };
    mock.on::<CreateAclsRequest>(|_, request| {
        assert_eq!(body(request), [b"\0\0\0\x02", LITERAL, PREFIX].concat());
        CreateAclsResponse::default().with_results(vec![AclCreationResult::default(); 2])
    });
    let filters = [filter(&literal), filter(&prefix), any.clone()];
    let created = admin.create_acls([literal, prefix]).await.unwrap();
    assert_eq!(created.len(), 2);
    assert!(created.values().all(Result::is_ok));
    for (f, expected) in [(filters[1].clone(), PREFIX), (any, ANY)] {
        mock.on::<DescribeAclsRequest>(move |_, request| {
            assert_eq!(body(request), expected);
            DescribeAclsResponse::default()
        });
        admin.describe_acls(f).await.unwrap();
    }
    mock.on::<DeleteAclsRequest>(|_, request| {
        // Admin sorts the two Group filters by resource name: bar before prefix.
        assert_eq!(
            body(request),
            [b"\0\0\0\x03", LITERAL, ANY, PREFIX].concat()
        );
        DeleteAclsResponse::default()
            .with_filter_results(vec![DeleteAclsFilterResult::default(); 3])
    });
    let deleted = admin.delete_acls(filters).await.unwrap();
    assert_eq!(deleted.len(), 3);
    assert!(deleted.values().all(Result::is_ok));
    mock.done();
}

/// Java: CreateAclsRequestTest.shouldThrowOnIfUnknown
/// Java: DescribeAclsRequestTest.shouldThrowIfUnknown
#[tokio::test(start_paused = true)]
async fn unknown_acl_resource_type() {
    let mock = Mock::new();
    mock.versions::<CreateAclsRequest>(1, 1);
    mock.versions::<DescribeAclsRequest>(1, 1);
    let admin = mock.admin();
    let binding = Acl {
        resource_type: ResourceType::Unknown,
        principal: "User:*".into(),
        host: "127.0.0.1".into(),
        operation: AclOperation::Create,
        ..acl("unknown")
    };
    let results = admin.create_acls([binding.clone()]).await.unwrap();
    assert_eq!(
        outcomes(&results)[&binding],
        Some(ResponseError::InvalidRequest)
    );
    let filter = AclFilter {
        resource_type: ResourceType::Unknown,
        resource_name: Some("foo".into()),
        pattern_type: PatternType::Literal,
        principal: Some("User:ANONYMOUS".into()),
        host: Some("127.0.0.1".into()),
        operation: AclOperation::Read,
        permission: AclPermission::Deny,
    };
    let error = admin.describe_acls(filter).await.unwrap_err();
    assert_eq!(error.code(), Some(ResponseError::InvalidRequest));
    assert!(mock.seen::<CreateAclsRequest>().is_empty());
    assert!(mock.seen::<DescribeAclsRequest>().is_empty());
    mock.done();
}

// Kafka 4.4.0 MessageUtil.toByteBufferAccessor(data, (short) 1) controls.
fn acl_reply_v1<R: kafka_protocol::protocol::Decodable + kafka_protocol::protocol::Encodable>(
    body: &'static [u8],
) -> R {
    let mut wire = Bytes::from_static(body);
    let response = R::decode(&mut wire, 1).unwrap();
    assert!(wire.is_empty());
    let mut encoded = bytes::BytesMut::new();
    response.encode(&mut encoded, 1).unwrap();
    assert_eq!(&encoded[..], body);
    response
}

/// Java: DescribeAclsResponseTest.shouldRoundTripV1
/// Java: DescribeAclsResponseTest.testAclBindings
#[tokio::test(start_paused = true)]
async fn described_bindings_v1() {
    let mock = Mock::new();
    mock.versions::<DescribeAclsRequest>(1, 1);
    let admin = mock.admin();
    let literal = Acl {
        principal: "User:ANONYMOUS".into(),
        host: "127.0.0.1".into(),
        operation: AclOperation::Create,
        ..acl("foo")
    };
    let prefix = Acl {
        resource_type: ResourceType::Group,
        resource_name: "prefix".into(),
        pattern_type: PatternType::Prefixed,
        ..literal.clone()
    };
    mock.on::<DescribeAclsRequest>(|_, _| {
        acl_reply_v1(
            b"\0\0\0d\0\0\0\x04NONE\0\0\0\x01\
            \x02\0\x03foo\x03\0\0\0\x01\0\x0eUser:ANONYMOUS\0\x09127.0.0.1\x05\x03",
        )
    });
    let one = admin.describe_acls(AclFilter::default()).await.unwrap();
    assert_eq!(one, std::slice::from_ref(&literal));
    mock.on::<DescribeAclsRequest>(|_, _| {
        acl_reply_v1(
            b"\0\0\0d\0\0\0\x04NONE\0\0\0\x02\
            \x02\0\x03foo\x03\0\0\0\x01\0\x0eUser:ANONYMOUS\0\x09127.0.0.1\x05\x03\
            \x03\0\x06prefix\x04\0\0\0\x01\0\x0eUser:ANONYMOUS\0\x09127.0.0.1\x05\x03",
        )
    });
    let both = admin.describe_acls(AclFilter::default()).await.unwrap();
    assert_eq!(both, [literal, prefix]);
    mock.done();
}

/// Java: DeleteAclsResponseTest.shouldRoundTripV1
#[tokio::test(start_paused = true)]
async fn deleted_bindings_v1() {
    let mock = Mock::new();
    mock.versions::<DeleteAclsRequest>(1, 1);
    mock.on::<DeleteAclsRequest>(|_, _| {
        acl_reply_v1(
            b"\0\0\0\x0a\0\0\0\x02\
            \0\0\0\0\0\0\0\x02\
            \0\0\0\0\x02\0\x03foo\x03\0\x0eUser:ANONYMOUS\0\x09127.0.0.1\x03\x02\
            \0\0\0\0\x03\0\x05group\x03\0\x06User:*\0\x09127.0.0.1\x04\x03\
            \0\0\0\0\0\0\0\x02\
            \0\0\0\0\x02\0\x03foo\x03\0\x0eUser:ANONYMOUS\0\x09127.0.0.1\x03\x02\
            \0\0\0\0\x03\0\x06prefix\x04\0\x06User:*\0\x09127.0.0.1\x05\x03",
        )
    });
    let any = AclFilter::default();
    let local = AclFilter {
        host: Some("127.0.0.1".into()),
        ..any.clone()
    };
    let filters = [any.clone(), local.clone()];
    let mut results = mock.admin().delete_acls(filters).await.unwrap();
    let literal = Acl {
        principal: "User:ANONYMOUS".into(),
        host: "127.0.0.1".into(),
        permission: AclPermission::Deny,
        ..acl("foo")
    };
    let group = Acl {
        resource_type: ResourceType::Group,
        principal: "User:*".into(),
        host: "127.0.0.1".into(),
        operation: AclOperation::Write,
        ..acl("group")
    };
    let prefix = Acl {
        resource_name: "prefix".into(),
        pattern_type: PatternType::Prefixed,
        operation: AclOperation::Create,
        ..group.clone()
    };
    for (filter, second) in [(any, group), (local, prefix)] {
        let matches = results.remove(&filter).unwrap().unwrap();
        let bindings: Vec<_> = matches.into_iter().map(Result::unwrap).collect();
        assert_eq!(bindings, [literal.clone(), second]);
    }
    assert!(results.is_empty());
    mock.done();
}

fn principal_filter(name: &str) -> AclFilter {
    AclFilter {
        pattern_type: PatternType::Literal,
        principal: Some(name.into()),
        ..Default::default()
    }
}

fn anonymous_acl(topic: &str, permission: AclPermission) -> Acl {
    Acl {
        principal: "User:ANONYMOUS".into(),
        operation: AclOperation::Describe,
        permission,
        ..acl(topic)
    }
}

/// Java: KafkaAdminClientConfigTest.testDescribeAcls
#[tokio::test(start_paused = true)]
async fn acls_by_principal() {
    let mock = Mock::new();
    let admin = mock.admin();
    let check = |request: DescribeAclsRequest, principal: &str| {
        assert_eq!(request.resource_type_filter, 1);
        assert_eq!(request.resource_name_filter, None);
        assert_eq!(request.pattern_type_filter, 3);
        assert_eq!(request.principal_filter.as_deref(), Some(principal));
        assert_eq!(request.host_filter, None);
        assert_eq!((request.operation, request.permission_type), (1, 1));
    };
    mock.on::<DescribeAclsRequest>(move |_, request| {
        check(request, "User:ANONYMOUS");
        let resource = |name, permission| {
            let entry = AclDescription::default()
                .with_principal(str_bytes("User:ANONYMOUS"))
                .with_host(str_bytes("*"))
                .with_operation(8)
                .with_permission_type(permission);
            DescribeAclsResource::default()
                .with_resource_type(2)
                .with_resource_name(str_bytes(name))
                .with_pattern_type(3)
                .with_acls(vec![entry])
        };
        DescribeAclsResponse::default()
            .with_resources(vec![resource("mytopic3", 3), resource("mytopic4", 2)])
    });
    let bindings = admin
        .describe_acls(principal_filter("User:ANONYMOUS"))
        .await
        .unwrap();
    assert_eq!(bindings.len(), 2);
    assert!(bindings.contains(&anonymous_acl("mytopic3", AclPermission::Allow)));
    assert!(bindings.contains(&anonymous_acl("mytopic4", AclPermission::Deny)));
    let bob = principal_filter("User:bob");
    mock.on::<DescribeAclsRequest>(move |_, request| {
        check(request, "User:bob");
        DescribeAclsResponse::default()
    });
    assert!(admin.describe_acls(bob.clone()).await.unwrap().is_empty());
    let disabled = ResponseError::SecurityDisabled;
    mock.on::<DescribeAclsRequest>(move |_, request| {
        check(request, "User:bob");
        DescribeAclsResponse::default()
            .with_error_code(code(disabled))
            .with_error_message(Some(str_bytes("Security is disabled")))
    });
    assert_eq!(
        admin.describe_acls(bob.clone()).await.unwrap_err().code(),
        Some(disabled)
    );
    let unknown = AclFilter {
        resource_type: ResourceType::Unknown,
        ..bob
    };
    assert_eq!(
        admin.describe_acls(unknown).await.unwrap_err().code(),
        Some(ResponseError::InvalidRequest)
    );
    assert_eq!(mock.seen::<DescribeAclsRequest>().len(), 3);
    mock.done();
}

/// Java: KafkaAdminClientTest.testDescribeAcls
#[tokio::test(start_paused = true)]
async fn acls_are_described() {
    let mock = Mock::new();
    mock.on::<DescribeAclsRequest>(|_, request| {
        assert_eq!(request.resource_type_filter, 2);
        assert_eq!(request.operation, 1);
        let one = AclDescription::default()
            .with_principal(str_bytes("User:ann"))
            .with_host(str_bytes("*"))
            .with_operation(3)
            .with_permission_type(3);
        let resource = DescribeAclsResource::default()
            .with_resource_type(2)
            .with_resource_name(str_bytes("a"))
            .with_pattern_type(3)
            .with_acls(vec![one]);
        DescribeAclsResponse::default().with_resources(vec![resource])
    });
    let filter = AclFilter {
        resource_type: ResourceType::Topic,
        ..Default::default()
    };
    let admin = mock.admin();
    let acls = admin.describe_acls(filter.clone()).await.unwrap();
    assert_eq!(acls, [acl("a")]);
    let denied = ResponseError::SecurityDisabled;
    mock.on::<DescribeAclsRequest>(move |_, _| {
        DescribeAclsResponse::default().with_error_code(code(denied))
    });
    let error = admin.describe_acls(filter.clone()).await.unwrap_err();
    assert_eq!(error.code(), Some(denied));
    let unknown = AclFilter {
        operation: AclOperation::Unknown,
        ..filter
    };
    let error = admin.describe_acls(unknown).await.unwrap_err();
    assert_eq!(error.code(), Some(ResponseError::InvalidRequest));
    mock.done();
}

/// Java: KafkaAdminClientConfigTest.testCreateAcls
#[tokio::test(start_paused = true)]
async fn creation_errors_follow_the_sent_bindings() {
    let mock = Mock::new();
    let admin = mock.admin();
    let first = anonymous_acl("mytopic3", AclPermission::Allow);
    let second = anonymous_acl("mytopic4", AclPermission::Deny);
    for error in [None, Some(ResponseError::SecurityDisabled)] {
        mock.on::<CreateAclsRequest>(move |_, request| {
            let sent: Vec<_> = request
                .creations
                .iter()
                .map(|c| (c.resource_name.as_str(), c.permission_type))
                .collect();
            assert_eq!(sent, [("mytopic3", 3), ("mytopic4", 2)]);
            for binding in &request.creations {
                assert_eq!(
                    (binding.resource_type, binding.resource_pattern_type),
                    (2, 3)
                );
                assert_eq!(binding.principal.as_str(), "User:ANONYMOUS");
                assert_eq!(binding.host.as_str(), "*");
                assert_eq!(binding.operation, 8);
            }
            let mut result = AclCreationResult::default();
            if let Some(error) = error {
                result = result
                    .with_error_code(code(error))
                    .with_error_message(Some(str_bytes("Security is disabled")));
            }
            CreateAclsResponse::default().with_results(vec![result, AclCreationResult::default()])
        });
        let results = admin
            .create_acls([first.clone(), second.clone()])
            .await
            .unwrap();
        assert_eq!(
            outcomes(&results),
            BTreeMap::from([(first.clone(), error), (second.clone(), None)])
        );
    }
    mock.done();
}

/// Java: KafkaAdminClientTest.testCreateAcls
#[tokio::test(start_paused = true)]
async fn each_acl_that_is_created_has_a_result() {
    let mock = Mock::new();
    let denied = ResponseError::SecurityDisabled;
    mock.on::<CreateAclsRequest>(move |_, request| {
        assert_eq!(request.creations.len(), 3);
        let result = |error| AclCreationResult::default().with_error_code(error);
        CreateAclsResponse::default().with_results(vec![result(0), result(code(denied))])
    });
    let any = Acl {
        operation: AclOperation::Any,
        ..acl("d")
    };
    let acls = [acl("a"), acl("b"), acl("c"), any.clone()];
    let results = mock.admin().create_acls(acls).await.unwrap();
    let results = outcomes(&results);
    assert_eq!(results[&acl("a")], None);
    assert_eq!(results[&acl("b")], Some(denied));
    assert_eq!(results[&acl("c")], Some(ResponseError::UnknownServerError));
    assert_eq!(results[&any], Some(ResponseError::InvalidRequest));
    mock.done();
}

/// Java: DeleteAclsRequestTest.shouldThrowOnUnknownElements
#[tokio::test(start_paused = true)]
async fn unknown_element_prevents_all_deletions() {
    let prefix = AclFilter {
        resource_type: ResourceType::Group,
        resource_name: Some("prefix".into()),
        pattern_type: PatternType::Prefixed,
        principal: Some("User:*".into()),
        host: Some("127.0.0.1".into()),
        operation: AclOperation::Create,
        permission: AclPermission::Allow,
    };
    for invalid in [
        AclFilter {
            resource_type: ResourceType::Unknown,
            ..prefix.clone()
        },
        AclFilter {
            pattern_type: PatternType::Unknown,
            ..prefix.clone()
        },
        AclFilter {
            operation: AclOperation::Unknown,
            ..prefix.clone()
        },
        AclFilter {
            permission: AclPermission::Unknown,
            ..prefix.clone()
        },
    ] {
        for version in 1..=3 {
            let mock = Mock::new();
            mock.versions::<DeleteAclsRequest>(version, version);
            let admin = mock.admin();
            for filters in [
                vec![invalid.clone()],
                vec![AclFilter::default(), invalid.clone(), invalid.clone()],
            ] {
                let results = admin.delete_acls(filters.clone()).await.unwrap();
                assert!(mock.seen::<DeleteAclsRequest>().is_empty());
                assert_eq!(results.len(), filters.iter().collect::<BTreeSet<_>>().len());
                for filter in filters {
                    assert_eq!(
                        outcomes(&results)[&filter],
                        Some(ResponseError::InvalidRequest)
                    );
                }
            }
            mock.on::<DeleteAclsRequest>(|_, request| {
                assert_eq!(request.filters.len(), 1);
                assert_eq!(request.filters[0].pattern_type_filter, 1);
                DeleteAclsResponse::default()
                    .with_filter_results(vec![DeleteAclsFilterResult::default()])
            });
            let any = AclFilter::default();
            let result = admin.delete_acls([any.clone()]).await.unwrap();
            assert!(result[&any].is_ok());
            mock.done();
        }
    }
}

/// Java: KafkaAdminClientConfigTest.testDeleteAcls
#[tokio::test(start_paused = true)]
async fn deletion_errors_stay_at_their_own_level() {
    let mock = Mock::new();
    let admin = mock.admin();
    let matching = |name, permission| {
        DeleteAclsMatchingAcl::default()
            .with_resource_type(2)
            .with_resource_name(str_bytes(name))
            .with_pattern_type(3)
            .with_principal(str_bytes("User:ANONYMOUS"))
            .with_host(str_bytes("*"))
            .with_operation(8)
            .with_permission_type(permission)
    };
    let one = matching("mytopic3", 3);
    let two = matching("mytopic4", 2);
    let denied = ResponseError::SecurityDisabled;
    let failed = DeleteAclsMatchingAcl::default()
        .with_resource_type(4)
        .with_pattern_type(3)
        .with_operation(7)
        .with_permission_type(3)
        .with_error_code(code(denied))
        .with_error_message(Some(str_bytes("No security")));
    let reply = |matches, second| {
        let first = DeleteAclsFilterResult::default().with_matching_acls(matches);
        let response = DeleteAclsResponse::default().with_filter_results(vec![first, second]);
        mock.on::<DeleteAclsRequest>(move |_, request| {
            let filters: Vec<_> = request
                .filters
                .iter()
                .map(|f| (f.principal_filter.as_deref(), f.pattern_type_filter))
                .collect();
            assert_eq!(
                filters,
                [(Some("User:ANONYMOUS"), 3), (Some("User:bob"), 3)]
            );
            response.clone()
        });
    };
    let filters = [
        principal_filter("User:ANONYMOUS"),
        principal_filter("User:bob"),
    ];
    let [first, second] = &filters;
    let allow = anonymous_acl("mytopic3", AclPermission::Allow);
    let deny = anonymous_acl("mytopic4", AclPermission::Deny);

    reply(
        vec![one.clone(), two.clone()],
        DeleteAclsFilterResult::default()
            .with_error_code(code(denied))
            .with_error_message(Some(str_bytes("No security"))),
    );
    let results = admin.delete_acls(filters.clone()).await.unwrap();
    assert_eq!(results.len(), 2);
    let matches = results[first].as_deref().unwrap();
    assert_eq!(matches.len(), 2);
    assert_eq!(matches[0].as_ref().unwrap(), &allow);
    assert_eq!(matches[1].as_ref().unwrap(), &deny);
    assert_eq!(results[second].as_ref().unwrap_err().code(), Some(denied));

    reply(vec![one.clone(), failed], DeleteAclsFilterResult::default());
    let results = admin.delete_acls(filters.clone()).await.unwrap();
    assert_eq!(results.len(), 2);
    let matches = results[first].as_deref().unwrap();
    assert_eq!(matches.len(), 2);
    assert_eq!(matches[0].as_ref().unwrap(), &allow);
    assert_eq!(matches[1].as_ref().unwrap_err().code(), Some(denied));
    assert!(results[second].as_ref().unwrap().is_empty());

    reply(
        vec![one],
        DeleteAclsFilterResult::default().with_matching_acls(vec![two]),
    );
    let results = admin.delete_acls(filters.clone()).await.unwrap();
    assert_eq!(results.len(), 2);
    for (filter, expected) in [(first, allow), (second, deny)] {
        let matches = results[filter].as_deref().unwrap();
        assert_eq!(matches.len(), 1);
        assert_eq!(matches[0].as_ref().unwrap(), &expected);
    }
    mock.done();
}

/// Java: KafkaAdminClientTest.testDeleteAcls
#[tokio::test(start_paused = true)]
async fn deleting_acls_says_which_there_were() {
    let mock = Mock::new();
    let denied = ResponseError::SecurityDisabled;
    mock.on::<DeleteAclsRequest>(move |_, request| {
        assert_eq!(request.filters.len(), 2);
        let matching = |name: &str, error: i16| {
            DeleteAclsMatchingAcl::default()
                .with_resource_type(2)
                .with_resource_name(str_bytes(name))
                .with_pattern_type(3)
                .with_principal(str_bytes("User:ann"))
                .with_host(str_bytes("*"))
                .with_operation(3)
                .with_permission_type(3)
                .with_error_code(error)
        };
        let first = DeleteAclsFilterResult::default()
            .with_matching_acls(vec![matching("a", 0), matching("b", code(denied))]);
        let second = DeleteAclsFilterResult::default().with_error_code(code(denied));
        DeleteAclsResponse::default().with_filter_results(vec![first, second])
    });
    let filter = |name: &str| AclFilter {
        resource_name: Some(name.to_string()),
        ..Default::default()
    };
    let filters = [filter("x"), filter("y")];
    let results = mock.admin().delete_acls(filters.clone()).await.unwrap();
    let deleted = results[&filters[0]].as_ref().unwrap();
    assert_eq!(*deleted[0].as_ref().unwrap(), acl("a"));
    assert_eq!(deleted[1].as_ref().unwrap_err().code(), Some(denied));
    assert_eq!(outcomes(&results)[&filters[1]], Some(denied));
    mock.done();
}

/// Java: KafkaAdminClientConfigTest.testEqualsOfClientQuotaFilterComponent
#[test]
fn quota_filter_components_distinguish_default_from_any() {
    let user = |how| (String::from("user"), how);
    let named = user(QuotaMatch::Name("user".into()));
    let default = user(QuotaMatch::Default);
    let any = user(QuotaMatch::Any);
    assert_eq!(named, user(QuotaMatch::Name("user".into())));
    assert_eq!(default, user(QuotaMatch::Default));
    assert_eq!(any, user(QuotaMatch::Any));
    assert_ne!(default, any);
    assert_ne!(named, default);
    assert_ne!(named, any);
    assert_ne!(named, user(QuotaMatch::Name("other".into())));
    assert_ne!(any, (String::from("client-id"), QuotaMatch::Any));
}

/// Java: KafkaAdminClientConfigTest.testDescribeClientQuotas
#[tokio::test(start_paused = true)]
async fn quota_results_keep_the_complete_entity() {
    let mock = Mock::new();
    mock.on::<DescribeClientQuotasRequest>(|_, request| {
        assert!(!request.strict);
        assert_eq!(request.components.len(), 1);
        let component = &request.components[0];
        assert_eq!(component.entity_type.as_str(), "user");
        assert_eq!(component.match_type, 0);
        assert_eq!(component._match.as_deref(), Some("value"));
        let part = |kind, name| {
            quotas::EntityData::default()
                .with_entity_type(str_bytes(kind))
                .with_entity_name(Some(str_bytes(name)))
        };
        let entry = |user, key, value| {
            let rate = quotas::ValueData::default()
                .with_key(str_bytes(key))
                .with_value(value);
            quotas::EntryData::default()
                .with_entity(vec![part("user", user), part("client-id", "value")])
                .with_values(vec![rate])
        };
        // As in Java's test, the broker returns users other than the filter name.
        DescribeClientQuotasResponse::default().with_entries(Some(vec![
            entry("user-1", "consumer_byte_rate", 10000.0),
            entry("user-2", "producer_byte_rate", 20000.0),
        ]))
    });
    let filter = QuotaFilter {
        components: vec![("user".into(), QuotaMatch::Name("value".into()))],
        strict: false,
    };
    let results = mock.admin().describe_client_quotas(filter).await.unwrap();
    assert_eq!(results.len(), 2);
    for (user, key, value) in [
        ("user-1", "consumer_byte_rate", 10000.0),
        ("user-2", "producer_byte_rate", 20000.0),
    ] {
        let entity = BTreeMap::from([
            ("user".into(), Some(user.into())),
            ("client-id".into(), Some("value".into())),
        ]);
        assert_eq!(results[&entity], BTreeMap::from([(key.into(), value)]));
    }
    mock.done();
}

/// Java: KafkaAdminClientTest.testDescribeClientQuotas
#[tokio::test(start_paused = true)]
async fn quotas_are_described() {
    let mock = Mock::new();
    mock.on::<DescribeClientQuotasRequest>(|_, request| {
        let components = &request.components;
        let kinds: Vec<_> = components.iter().map(|c| c.match_type).collect();
        assert_eq!(kinds, [0, 1, 2]);
        assert!(request.strict);
        let entity = quotas::EntityData::default()
            .with_entity_type(str_bytes("user"))
            .with_entity_name(None);
        let value = quotas::ValueData::default()
            .with_key(str_bytes("producer_byte_rate"))
            .with_value(100.0);
        let entry = quotas::EntryData::default()
            .with_entity(vec![entity])
            .with_values(vec![value]);
        DescribeClientQuotasResponse::default().with_entries(Some(vec![entry]))
    });
    let filter = QuotaFilter {
        components: vec![
            ("user".to_string(), QuotaMatch::Name("ann".to_string())),
            ("client-id".to_string(), QuotaMatch::Default),
            ("ip".to_string(), QuotaMatch::Any),
        ],
        strict: true,
    };
    let entities = mock.admin().describe_client_quotas(filter).await.unwrap();
    let default_user = BTreeMap::from([("user".to_string(), None)]);
    assert_eq!(entities[&default_user]["producer_byte_rate"], 100.0);
    mock.done();
}

/// Java: KafkaAdminClientConfigTest.testAlterClientQuotas
#[tokio::test(start_paused = true)]
async fn quota_alteration_errors_distinguish_entity_types() {
    let mock = Mock::new();
    let denied = ResponseError::ClusterAuthorizationFailed;
    let invalid = ResponseError::InvalidRequest;
    mock.on::<AlterClientQuotasRequest>(move |_, request| {
        assert!(!request.validate_only);
        let mut expected = BTreeMap::from([
            (("user", "user-1"), ("consumer_byte_rate", 10000.0)),
            (("user", "user-0"), ("producer_byte_rate", 10000.0)),
            (("", "user-0"), ("producer_byte_rate", 100.0)),
        ]);
        for entry in &request.entries {
            assert_eq!(entry.entity.len(), 1);
            let part = &entry.entity[0];
            let key = (
                part.entity_type.as_str(),
                part.entity_name.as_deref().unwrap(),
            );
            let (rate, value) = expected.remove(&key).unwrap();
            assert_eq!(entry.ops.len(), 1);
            let op = &entry.ops[0];
            assert!(!op.remove);
            assert_eq!(op.key.as_str(), rate);
            assert_eq!(op.value, value);
        }
        assert!(expected.is_empty());
        let reply = |kind, name, error| {
            let part = quota_result::EntityData::default()
                .with_entity_type(str_bytes(kind))
                .with_entity_name(Some(str_bytes(name)));
            quota_result::EntryData::default()
                .with_entity(vec![part])
                .with_error_code(code(error))
        };
        AlterClientQuotasResponse::default().with_entries(vec![
            reply("user", "user-1", denied),
            reply("user", "user-0", denied),
            reply("", "user-0", invalid),
        ])
    });
    let entity =
        |kind: &str, name: &str| BTreeMap::from([(kind.to_string(), Some(name.to_string()))]);
    let changes = [
        ("user", "user-1", "consumer_byte_rate", 10000.0),
        ("user", "user-0", "producer_byte_rate", 10000.0),
        ("", "user-0", "producer_byte_rate", 100.0),
    ]
    .map(|(kind, name, key, value)| QuotaAlteration {
        entity: entity(kind, name),
        changes: vec![(key.into(), Some(value))],
    });
    let results = mock.admin().alter_client_quotas(changes).await.unwrap();
    assert_eq!(
        outcomes(&results),
        BTreeMap::from([
            (entity("user", "user-1"), Some(denied)),
            (entity("user", "user-0"), Some(denied)),
            (entity("", "user-0"), Some(invalid)),
        ])
    );
    mock.done();
}

/// Java: KafkaAdminClientTest.testAlterClientQuotas
#[tokio::test(start_paused = true)]
async fn quotas_are_altered_by_entity() {
    let mock = Mock::new();
    let denied = ResponseError::ClusterAuthorizationFailed;
    let entity = |name: &str| BTreeMap::from([("user".to_string(), Some(name.to_string()))]);
    mock.on::<AlterClientQuotasRequest>(move |_, request| {
        assert_eq!(request.entries.len(), 3);
        assert!(request.entries[0].ops[1].remove);
        let result = |name: &str, error: i16| {
            let entity = quota_result::EntityData::default()
                .with_entity_type(str_bytes("user"))
                .with_entity_name(Some(str_bytes(name)));
            quota_result::EntryData::default()
                .with_entity(vec![entity])
                .with_error_code(error)
        };
        AlterClientQuotasResponse::default()
            .with_entries(vec![result("b", code(denied)), result("a", 0)])
    });
    let alterations = ["a", "b", "c"].map(|name| QuotaAlteration {
        entity: entity(name),
        changes: vec![("x".to_string(), Some(1.0)), ("y".to_string(), None)],
    });
    let results = mock.admin().alter_client_quotas(alterations).await.unwrap();
    let results = outcomes(&results);
    assert_eq!(results[&entity("a")], None);
    assert_eq!(results[&entity("b")], Some(denied));
    assert_eq!(
        results[&entity("c")],
        Some(ResponseError::UnknownServerError)
    );
    mock.done();
}

/// Java: KafkaAdminClientConfigTest.testAlterUserScramCredentialsUnknownMechanism
#[tokio::test(start_paused = true)]
async fn unknown_scram_mechanisms_do_not_reach_the_controller() {
    let mock = Mock::new();
    mock.on::<AlterUserScramCredentialsRequest>(|_, request| {
        assert!(request.deletions.is_empty());
        assert_eq!(request.upsertions.len(), 1);
        let valid = &request.upsertions[0];
        assert_eq!(valid.name.as_str(), "user2");
        assert_eq!(valid.mechanism, 1);
        assert_eq!(valid.iterations, 4096);
        let result = AlterUserScramCredentialsResult::default().with_user(str_bytes("user2"));
        AlterUserScramCredentialsResponse::default().with_results(vec![result])
    });
    let changes = [
        ScramAlteration::delete("user0", ScramMechanism::Unknown),
        ScramAlteration::upsert("user1", ScramMechanism::Unknown, 8192, "password"),
        ScramAlteration::upsert("user2", ScramMechanism::Sha256, 4096, "password"),
    ];
    let results = mock
        .admin()
        .alter_user_scram_credentials(changes)
        .await
        .unwrap();
    let rejected = Some(ResponseError::UnsupportedSaslMechanism);
    assert_eq!(
        outcomes(&results),
        BTreeMap::from([
            ("user0".into(), rejected),
            ("user1".into(), rejected),
            ("user2".into(), None),
        ])
    );
    mock.done();
}

/// Java: KafkaAdminClientConfigTest.testAlterUserScramCredentials
#[tokio::test(start_paused = true)]
async fn scram_changes_share_a_result_by_user() {
    let mock = Mock::new();
    mock.on::<AlterUserScramCredentialsRequest>(|_, request| {
        let deleted: Vec<_> = request
            .deletions
            .iter()
            .map(|d| (d.name.as_str(), d.mechanism))
            .collect();
        assert_eq!(deleted, [("user0", 1), ("user2", 2)]);
        let added: Vec<_> = request
            .upsertions
            .iter()
            .map(|u| (u.name.as_str(), u.mechanism, u.iterations))
            .collect();
        assert_eq!(added, [("user0", 2, 8192), ("user1", 1, 8192)]);
        let results = ["user2", "user1", "user0"]
            .map(|user| AlterUserScramCredentialsResult::default().with_user(str_bytes(user)));
        AlterUserScramCredentialsResponse::default().with_results(results.into())
    });
    let changes = [
        ScramAlteration::delete("user0", ScramMechanism::Sha256),
        ScramAlteration::upsert("user0", ScramMechanism::Sha512, 8192, "password"),
        ScramAlteration::upsert("user1", ScramMechanism::Sha256, 8192, "password"),
        ScramAlteration::delete("user2", ScramMechanism::Sha512),
    ];
    let results = mock
        .admin()
        .alter_user_scram_credentials(changes)
        .await
        .unwrap();
    assert_eq!(results.len(), 3);
    for user in ["user0", "user1", "user2"] {
        results[user].as_ref().unwrap();
    }
    mock.done();
}

/// Java: KafkaAdminClientTest.testAlterUserScramCredentials,
/// Java: KafkaAdminClientTest.testAlterUserScramCredentialsUnknownMechanism
#[tokio::test(start_paused = true)]
async fn passwords_are_sent_salted_and_wrong_ones_not_at_all() {
    let mock = Mock::new();
    let result = |user: &str, error: i16| {
        AlterUserScramCredentialsResult::default()
            .with_user(str_bytes(user))
            .with_error_code(error)
    };
    mock.on::<AlterUserScramCredentialsRequest>(move |_, _| {
        AlterUserScramCredentialsResponse::default()
            .with_results(vec![result("a", code(NOT_CONTROLLER))])
    });
    let salts = std::sync::Arc::new(parking_lot::Mutex::new(Vec::new()));
    let seen = salts.clone();
    for _ in 0..1 {
        let seen = seen.clone();
        mock.on::<AlterUserScramCredentialsRequest>(move |_, request| {
            let users: Vec<_> = request
                .upsertions
                .iter()
                .map(|u| u.name.to_string())
                .collect();
            assert_eq!(users, ["a"]);
            assert_eq!(request.deletions[0].name.as_str(), "b");
            assert_eq!(request.upsertions[0].salted_password.len(), 64);
            seen.lock().push(request.upsertions[0].salt.clone());
            AlterUserScramCredentialsResponse::default()
                .with_results(vec![result("a", 0), result("b", 0)])
        });
    }
    let alterations = [
        ScramAlteration::upsert("a", ScramMechanism::Sha512, 4096, "secret"),
        ScramAlteration::delete("b", ScramMechanism::Sha256),
        ScramAlteration::upsert("c", ScramMechanism::Unknown, 4096, "secret"),
        ScramAlteration::upsert("d", ScramMechanism::Sha256, 4096, ""),
        ScramAlteration::delete("", ScramMechanism::Sha256),
        ScramAlteration::delete("e", ScramMechanism::Unknown),
    ];
    let admin = mock.admin();
    let results = admin
        .alter_user_scram_credentials(alterations)
        .await
        .unwrap();
    let results = outcomes(&results);
    assert_eq!([results["a"], results["b"]], [None, None]);
    let mechanism = Some(ResponseError::UnsupportedSaslMechanism);
    let credential = Some(ResponseError::UnacceptableCredential);
    assert_eq!([results["c"], results["e"]], [mechanism, mechanism]);
    assert_eq!([results["d"], results[""]], [credential, credential]);
    assert!(salts.lock()[0].len() >= 16);
    mock.done();
}

fn cluster() -> DescribeClusterResponse {
    let brokers = (0..3).map(|id| {
        DescribeClusterBroker::default()
            .with_broker_id(BrokerId(id))
            .with_host(str_bytes("host"))
            .with_port(9092)
            .with_rack(Some(str_bytes("r")))
    });
    DescribeClusterResponse::default()
        .with_cluster_id(str_bytes("c"))
        .with_controller_id(BrokerId(2))
        .with_brokers(brokers.collect())
        .with_cluster_authorized_operations(i32::MIN)
}

/// Java: KafkaAdminClientTest.testDescribeCluster, KafkaAdminClientTest.testDescribeClusterHandleError,
/// Java: KafkaAdminClientTest.testDescribeClusterFailBack,
/// Java: KafkaAdminClientTest.testDescribeClusterHandleUnsupportedVersionForIncludingFencedBrokers
#[tokio::test(start_paused = true)]
async fn the_cluster_is_described_also_by_old_brokers() {
    let mock = Mock::new();
    mock.on::<DescribeClusterRequest>(|_, _| cluster());
    let admin = mock.admin();
    let described = admin.describe_cluster().await.unwrap();
    assert_eq!(described.cluster_id, "c");
    assert_eq!(described.controller.unwrap().id, 2);
    assert_eq!(described.nodes[1].rack.as_deref(), Some("r"));
    assert_eq!(described.authorized_operations, None);
    let denied = ResponseError::ClusterAuthorizationFailed;
    mock.on::<DescribeClusterRequest>(move |_, _| {
        DescribeClusterResponse::default().with_error_code(code(denied))
    });
    let error = admin.describe_cluster().await.unwrap_err();
    assert_eq!(error.code(), Some(denied));
    mock.without::<DescribeClusterRequest>();
    let old = mock.admin();
    let described = old.describe_cluster().await.unwrap();
    assert_eq!(described.cluster_id, "mock");
    assert_eq!(described.nodes.len(), 3);
    let options = kafka_client::admin::DescribeClusterOptions {
        include_fenced_brokers: true,
        ..Default::default()
    };
    let error = old.describe_cluster_with(options).await.unwrap_err();
    assert!(matches!(error, Error::UnsupportedVersion(_)), "{error}");
    mock.done();
}

/// Java: KafkaAdminClientTest.testDescribeFeaturesWithNodeSuccess
/// Java: KafkaAdminClientTest.testDescribeFeaturesWithNodeFailure
#[tokio::test(start_paused = true)]
async fn features_from_selected_broker() {
    use super::mock::Action;
    use kafka_client::client::Lane;

    for (target, responding) in [(0, 0), (1, 1), (0, 1), (1, 0)] {
        let mock = Mock::new();
        let client = mock.client();
        client.update_metadata(&[]).await.unwrap();
        // Both brokers are ready. Neither connection probe can consume the script.
        for id in [0, 1] {
            client.conn(id, Lane::Control).await.unwrap();
        }
        let admin = Admin::new(client).with_timeout(Duration::from_secs(1));
        mock.act::<ApiVersionsRequest>(move |broker, _, request| {
            assert_eq!(broker, target);
            assert_eq!(request.node_id, -1);
            if broker != responding {
                return Action::Silent;
            }
            let finalized = FinalizedFeatureKey::default()
                .with_name(str_bytes("test_feature_1"))
                .with_min_version_level(2)
                .with_max_version_level(2);
            let supported = SupportedFeatureKey::default()
                .with_name(str_bytes("test_feature_1"))
                .with_min_version(1)
                .with_max_version(5);
            Action::Reply(
                kafka_protocol::messages::ApiVersionsResponse::default()
                    .with_finalized_features(vec![finalized])
                    .with_finalized_features_epoch(1)
                    .with_supported_features(vec![supported]),
            )
        });
        let result = admin.describe_features_on(target).await;
        if target == responding {
            let features = result.unwrap();
            assert_eq!(features.finalized["test_feature_1"], (2, 2));
            assert_eq!(features.supported["test_feature_1"], (1, 5));
            assert_eq!(features.finalized_epoch, Some(1));
        } else {
            assert!(result.unwrap_err().is_timeout());
        }
        mock.done();
    }
}

#[tokio::test(start_paused = true)]
async fn feature_target_survives_disconnect() {
    use super::mock::Action;
    use kafka_client::client::Lane;

    let mock = Mock::new();
    let client = mock.client();
    client.update_metadata(&[]).await.unwrap();
    client.conn(1, Lane::Control).await.unwrap();
    mock.act::<ApiVersionsRequest>(|broker, _, _| {
        assert_eq!(broker, 1);
        Action::Disconnect
    });
    // The replacement connection first probes, then asks explicitly.
    let probe = mock.state().api_versions();
    mock.on::<ApiVersionsRequest>(move |broker, _| {
        assert_eq!(broker, 1);
        probe.clone()
    });
    mock.on::<ApiVersionsRequest>(|broker, _| {
        assert_eq!(broker, 1);
        kafka_protocol::messages::ApiVersionsResponse::default().with_finalized_features_epoch(8)
    });
    let features = Admin::new(client).describe_features_on(1).await.unwrap();
    assert_eq!(features.finalized_epoch, Some(8));
    mock.done();
}

#[tokio::test(start_paused = true)]
async fn log_dirs_on_new_broker() {
    let mock = Mock::new();
    let client = mock.client();
    let known = client.update_metadata(&[]).await.unwrap();
    assert!(!known.brokers.contains_key(&3));
    mock.state().brokers.insert(3);
    mock.on::<DescribeLogDirsRequest>(|broker, _| {
        assert_eq!(broker, 3);
        log_dirs(&[("/new", 0, &[])])
    });
    let admin = Admin::new(client).with_timeout(Duration::from_secs(2));
    let results = admin.describe_log_dirs([3]).await.unwrap();
    assert!(results[&3].as_ref().unwrap().contains_key("/new"));
    mock.done();
}

#[tokio::test(start_paused = true)]
async fn feature_target_new_broker() {
    let mock = Mock::new();
    let client = mock.client();
    let known = client.update_metadata(&[]).await.unwrap();
    assert!(!known.brokers.contains_key(&3));
    // The first refresh still lacks broker 3. Only another refresh can find it.
    let state = mock.clone();
    mock.on::<kafka_protocol::messages::MetadataRequest>(move |_, request| {
        let mut state = state.state();
        let reply = state.metadata(&request);
        state.brokers.insert(3);
        reply
    });
    let admin = Admin::new(client.clone()).with_timeout(Duration::from_secs(2));
    admin.describe_features_on(3).await.unwrap();
    assert!(client.metadata().brokers.contains_key(&3));
    mock.done();
}

#[tokio::test(start_paused = true)]
async fn feature_target_cold_start() {
    let mock = Mock::new();
    mock.state().transaction_v2 = true;
    let admin = mock.admin().with_timeout(Duration::from_secs(2));
    let features = admin.describe_features_on(1).await.unwrap();
    assert_eq!(features.finalized["transaction.version"], (2, 2));
    assert!(
        admin
            .describe_features_on(99)
            .await
            .unwrap_err()
            .is_timeout()
    );
    mock.done();
}

#[tokio::test(start_paused = true)]
async fn admin_feature_versions() {
    for max in [5, 4, 3, 2, 1, 0, 6] {
        let mock = Mock::new();
        mock.versions::<ApiVersionsRequest>(0, max);
        let admin = mock.admin();
        // Finish the connection's own probe before scripting the Admin call.
        admin.list_topics().await.unwrap();
        mock.act::<ApiVersionsRequest>(move |_, version, request| {
            assert_eq!(version, max.min(5));
            assert_eq!(request.client_software_name.is_empty(), version < 3);
            assert_eq!(request.client_software_version.is_empty(), version < 3);
            assert_eq!(request.cluster_id, None);
            assert_eq!(request.node_id, -1);
            let mut answer = kafka_protocol::messages::ApiVersionsResponse::default();
            if version >= 3 {
                answer.finalized_features_epoch = 7;
            }
            super::mock::Action::Reply(answer)
        });
        let features = admin.describe_features().await.unwrap();
        assert_eq!(features.finalized_epoch, (max >= 3).then_some(7));
        assert!(features.finalized.is_empty());
        assert!(features.supported.is_empty());
        mock.done();
    }
}

/// Java: KafkaAdminClientTest.testDescribeFeaturesSuccess, KafkaAdminClientTest.testDescribeFeaturesFailure
#[tokio::test(start_paused = true)]
async fn features_are_what_a_broker_says_when_asked_for_its_versions() {
    let mock = Mock::new();
    // The first one of a connection is for the versions.
    let admin = mock.admin();
    admin.list_topics().await.unwrap();
    let response = |error: i16| {
        let finalized = FinalizedFeatureKey::default()
            .with_name(str_bytes("f"))
            .with_min_version_level(1)
            .with_max_version_level(2);
        let supported = SupportedFeatureKey::default()
            .with_name(str_bytes("f"))
            .with_min_version(0)
            .with_max_version(3);
        kafka_protocol::messages::ApiVersionsResponse::default()
            .with_error_code(error)
            .with_finalized_features(vec![finalized])
            .with_finalized_features_epoch(7)
            .with_supported_features(vec![supported])
    };
    mock.on::<ApiVersionsRequest>(move |_, _| response(0));
    let features = admin.describe_features().await.unwrap();
    assert_eq!(features.finalized["f"], (1, 2));
    assert_eq!(features.supported["f"], (0, 3));
    assert_eq!(features.finalized_epoch, Some(7));
    let invalid = ResponseError::InvalidRequest;
    mock.on::<ApiVersionsRequest>(move |_, _| response(code(invalid)));
    let error = admin.describe_features().await.unwrap_err();
    assert_eq!(error.code(), Some(invalid));
    mock.done();
}

/// Java: KafkaAdminClientTest.testUpdateFeaturesDuringSuccess,
/// Java: KafkaAdminClientTest.testUpdateFeaturesTopLevelError,
/// Java: KafkaAdminClientTest.testUpdateFeaturesHandleNotControllerException,
/// Java: KafkaAdminClientTest.testUpdateFeaturesShouldFailRequestForEmptyUpdates,
/// Java: KafkaAdminClientTest.testUpdateFeaturesShouldFailRequestForInvalidFeatureName,
/// Java: KafkaAdminClientTest.testUpdateFeaturesShouldFailRequestInClientWhenDowngradeFlagIsNotSetDuringDeletion
#[tokio::test(start_paused = true)]
async fn features_are_updated() {
    let mock = Mock::new();
    let response = |error: i16| UpdateFeaturesResponse::default().with_error_code(error);
    mock.on::<UpdateFeaturesRequest>(move |_, _| response(code(NOT_CONTROLLER)));
    mock.on::<UpdateFeaturesRequest>(move |_, request| {
        assert_eq!(request.feature_updates.len(), 2);
        assert_eq!(request.feature_updates[0].upgrade_type, 2);
        response(0)
    });
    let update = |level, upgrade_type| FeatureUpdate {
        max_version_level: level,
        upgrade_type,
    };
    let updates = [
        ("a", update(0, UpgradeType::SafeDowngrade)),
        ("b", update(2, UpgradeType::Upgrade)),
    ];
    let admin = mock.admin();
    let results = admin.update_features(updates).await.unwrap();
    assert!(results.values().all(Result::is_ok), "{results:?}");
    let denied = ResponseError::ClusterAuthorizationFailed;
    mock.on::<UpdateFeaturesRequest>(move |_, _| response(code(denied)));
    let results = admin.update_features(updates).await.unwrap();
    assert!(outcomes(&results).values().all(|e| *e == Some(denied)));
    let failed = ResponseError::FeatureUpdateFailed;
    mock.on::<UpdateFeaturesRequest>(move |_, _| {
        let result = |name: &str, error: i16| {
            UpdatableFeatureResult::default()
                .with_feature(str_bytes(name))
                .with_error_code(error)
        };
        response(0).with_results(vec![result("a", 0), result("b", code(failed))])
    });
    mock.versions::<UpdateFeaturesRequest>(0, 1);
    let results = mock.admin().update_features(updates).await.unwrap();
    assert_eq!(outcomes(&results)["b"], Some(failed));
    let none: [(&str, FeatureUpdate); 0] = [];
    assert!(admin.update_features(none).await.is_err());
    for wrong in [
        ("", update(1, UpgradeType::Upgrade)),
        ("a", update(0, UpgradeType::Upgrade)),
        ("a", update(-1, UpgradeType::SafeDowngrade)),
    ] {
        assert!(admin.update_features([wrong]).await.is_err());
    }
    mock.done();
}

/// Partition, offset lag and whether it is being moved there.
type OnDisk = (i32, i64, bool);

fn log_dirs(dirs: &[(&str, i16, &[OnDisk])]) -> DescribeLogDirsResponse {
    let results = dirs.iter().map(|&(path, error, replicas)| {
        let partitions = replicas.iter().map(|&(p, lag, future)| {
            DescribeLogDirsPartition::default()
                .with_partition_index(p)
                .with_partition_size(10)
                .with_offset_lag(lag)
                .with_is_future_key(future)
        });
        let topic = DescribeLogDirsTopic::default()
            .with_name(topic("a"))
            .with_partitions(partitions.collect());
        DescribeLogDirsResult::default()
            .with_log_dir(str_bytes(path))
            .with_error_code(error)
            .with_topics(vec![topic])
            .with_total_bytes(100)
            .with_usable_bytes(-1)
    });
    DescribeLogDirsResponse::default().with_results(results.collect())
}

/// Java: KafkaAdminClientTopicTest.testDescribeLogDirs, KafkaAdminClientTopicTest.testDescribeLogDirsWithVolumeBytes
#[tokio::test(start_paused = true)]
async fn log_directory_volume_sizes() {
    for (version, total, usable, expected) in [
        (3, 123, 456, (None, None)),
        (4, 123, 456, (Some(123), Some(456))),
        (5, -1, -1, (None, None)),
        (5, 123, 456, (Some(123), Some(456))),
        (4, -2, -1, (Some(-2), None)),
        (5, -1, i64::MIN, (None, Some(i64::MIN))),
        (5, 0, i64::MAX, (Some(0), Some(i64::MAX))),
    ] {
        let mock = Mock::new();
        mock.versions::<DescribeLogDirsRequest>(version, version);
        mock.on::<DescribeLogDirsRequest>(move |_, _| {
            let mut reply = log_dirs(&[("/data", 0, &[(12, 24, false)])]);
            let dir = &mut reply.results[0];
            dir.total_bytes = total;
            dir.usable_bytes = usable;
            dir.topics[0].partitions[0].partition_size = 1_234_567_890;
            reply
        });
        let admin = mock.admin();
        let results = admin.describe_log_dirs([0]).await.unwrap();
        assert_eq!(results.len(), 1);
        let dirs = results[&0].as_ref().unwrap();
        assert_eq!(dirs.len(), 1);
        let dir = &dirs["/data"];
        assert!(dir.error.is_none());
        assert!(!dir.is_cordoned);
        assert_eq!((dir.total_bytes, dir.usable_bytes), expected);
        assert_eq!(dir.replicas.len(), 1);
        let replica = &dir.replicas[&tp("a", 12)];
        assert_eq!((replica.size, replica.offset_lag), (1_234_567_890, 24));
        assert!(!replica.is_future);

        for (error, expected) in [
            (0, ResponseError::ClusterAuthorizationFailed),
            (-1, ResponseError::UnknownServerError),
        ] {
            mock.on::<DescribeLogDirsRequest>(move |_, _| {
                DescribeLogDirsResponse::default().with_error_code(error)
            });
            let results = admin.describe_log_dirs([0]).await.unwrap();
            assert_eq!(outcomes(&results)[&0], Some(expected));
        }
        mock.done();
    }
}

/// Java: KafkaAdminClientTopicTest.testDescribeLogDirsWithCordonedDir
#[tokio::test(start_paused = true)]
async fn log_directory_cordon_status() {
    for (low, high) in [(1, 1), (1, 4), (1, 5), (5, 6)] {
        let mock = Mock::new();
        mock.versions::<DescribeLogDirsRequest>(low, high);
        for filtered in [false, true] {
            mock.act::<DescribeLogDirsRequest>(move |broker, version, request| {
                assert_eq!((broker, version), (0, high.min(5)));
                assert_eq!(request.topics.is_some(), filtered);
                let mut reply = log_dirs(&[("/old", 0, &[(12, -1, false)]), ("/new", 0, &[])]);
                reply.results[0].is_cordoned = true;
                super::mock::Action::Reply(reply)
            });
        }
        let admin = mock.admin();
        let results = admin.describe_log_dirs([0]).await.unwrap();
        assert_eq!(results.len(), 1);
        let dirs = results[&0].as_ref().unwrap();
        assert_eq!(dirs.len(), 2);
        assert_eq!(dirs["/old"].is_cordoned, high >= 5);
        assert!(!dirs["/new"].is_cordoned);
        assert_eq!(dirs["/old"].replicas.len(), 1);
        assert_eq!(dirs["/old"].replicas[&tp("a", 12)].offset_lag, -1);
        let replica = Replica {
            topic: "a".to_string(),
            partition: 12,
            broker: 0,
        };
        let paths = admin
            .describe_replica_log_dirs([replica.clone()])
            .await
            .unwrap();
        assert_eq!(
            paths[&replica].as_ref().unwrap().current.as_deref(),
            Some("/old")
        );
        mock.done();
    }
}

/// Java: KafkaAdminClientTest.testDescribeLogDirs, KafkaAdminClientTest.testDescribeLogDirsWithVolumeBytes,
/// Java: KafkaAdminClientTest.testDescribeLogDirsOfflineDir, KafkaAdminClientTest.testDescribeLogDirsPartialFailure
#[tokio::test(start_paused = true)]
async fn each_broker_describes_its_directories() {
    let mock = Mock::new();
    let offline = ResponseError::KafkaStorageError;
    for _ in 0..2 {
        mock.on::<DescribeLogDirsRequest>(move |broker, request| {
            assert_eq!(request.topics, None);
            match broker {
                0 => log_dirs(&[("/a", 0, &[(0, 3, false)]), ("/b", code(offline), &[])]),
                _ => DescribeLogDirsResponse::default(),
            }
        });
    }
    let results = mock.admin().describe_log_dirs([0, 1]).await.unwrap();
    let dirs = results[&0].as_ref().unwrap();
    assert_eq!(dirs["/a"].replicas[&tp("a", 0)].offset_lag, 3);
    assert_eq!(dirs["/a"].total_bytes, Some(100));
    assert_eq!(dirs["/a"].usable_bytes, None);
    let error = dirs["/b"].error.as_ref().unwrap();
    assert_eq!(error.code(), Some(offline));
    let denied = ResponseError::ClusterAuthorizationFailed;
    assert_eq!(outcomes(&results)[&1], Some(denied));
    mock.done();
}

/// Java: KafkaAdminClientTopicTest.testDescribeLogDirsOfflineDir,
/// Java: KafkaAdminClientTopicTest.testDescribeLogDirsPartialFailure
#[tokio::test(start_paused = true)]
async fn directory_broker_results() {
    use super::mock::Action;
    let mock = Mock::new();
    let offline = ResponseError::KafkaStorageError;
    mock.on::<DescribeLogDirsRequest>(move |broker, _| {
        assert_eq!(broker, 0);
        log_dirs(&[("/offline", code(offline), &[])])
    });
    let admin = mock.admin().with_timeout(Duration::from_secs(1));
    let results = admin.describe_log_dirs([0]).await.unwrap();
    assert_eq!(results.len(), 1);
    let dirs = results[&0].as_ref().unwrap();
    assert_eq!(dirs.len(), 1);
    assert_eq!(
        dirs["/offline"].error.as_ref().unwrap().code(),
        Some(offline)
    );
    assert!(dirs["/offline"].replicas.is_empty());

    for _ in 0..2 {
        mock.act::<DescribeLogDirsRequest>(|broker, _, _| match broker {
            0 => Action::Silent,
            1 => Action::Reply(log_dirs(&[("/data", 0, &[])])),
            _ => panic!("unexpected broker {broker}"),
        });
    }
    let results = admin.describe_log_dirs([0, 1]).await.unwrap();
    assert_eq!(results.len(), 2);
    assert!(results[&0].as_ref().unwrap_err().is_timeout());
    assert!(results[&1].as_ref().unwrap()["/data"].error.is_none());
    mock.done();
}

fn assert_missing_copy(dirs: &kafka_client::admin::ReplicaLogDirs) {
    assert_eq!((&dirs.current, dirs.current_offset_lag), (&None, -1));
    assert_eq!((&dirs.future, dirs.future_offset_lag), (&None, -1));
}

/// Java: KafkaAdminClientTopicTest.testDescribeReplicaLogDirs,
/// Java: KafkaAdminClientTopicTest.testDescribeReplicaLogDirsUnexpected
#[tokio::test(start_paused = true)]
async fn replica_directory_results() {
    let first = Replica {
        topic: "a".into(),
        partition: 12,
        broker: 1,
    };
    let second = Replica {
        broker: 2,
        ..first.clone()
    };
    for replicas in [vec![first.clone()], vec![first.clone(), second.clone()]] {
        let mock = Mock::new();
        for _ in &replicas {
            mock.on::<DescribeLogDirsRequest>(|broker, request| {
                let topics = request.topics.unwrap();
                assert_eq!(topics.len(), 1);
                assert_eq!(topics[0].topic, topic("a"));
                assert_eq!(topics[0].partitions, [12]);
                match broker {
                    // The wire carries no broker ID per copy. Both paths belong to the responding broker.
                    1 => log_dirs(&[
                        ("/current", 0, &[(12, 24, false)]),
                        ("/future", 0, &[(12, 4321, true), (99, 0, false)]),
                    ]),
                    2 => log_dirs(&[("/offline", code(ResponseError::KafkaStorageError), &[])]),
                    _ => panic!("unexpected broker {broker}"),
                }
            });
        }
        let results = mock
            .admin()
            .describe_replica_log_dirs(replicas.clone())
            .await
            .unwrap();
        assert_eq!(results.len(), replicas.len());
        let dirs = results[&first].as_ref().unwrap();
        assert_eq!(
            (dirs.current.as_deref(), dirs.current_offset_lag),
            (Some("/current"), 24)
        );
        assert_eq!(
            (dirs.future.as_deref(), dirs.future_offset_lag),
            (Some("/future"), 4321)
        );
        if replicas.len() == 2 {
            assert_missing_copy(results[&second].as_ref().unwrap());
        }
        mock.done();
    }
}

/// Java: KafkaAdminClientTopicTest.testDescribeReplicaLogDirsWithNonExistReplica
#[tokio::test(start_paused = true)]
async fn missing_replica_directory() {
    let mock = Mock::new();
    mock.on::<DescribeLogDirsRequest>(|broker, request| {
        assert_eq!(broker, 0);
        let topics = request.topics.unwrap();
        assert_eq!(topics.len(), 2);
        assert_eq!(topics[0].topic, topic("a"));
        assert_eq!(topics[1].topic, topic("b"));
        assert!(topics.iter().all(|t| t.partitions == [12]));
        log_dirs(&[("/current", 0, &[(12, 1, false)])])
    });
    let first = Replica {
        topic: "a".into(),
        partition: 12,
        broker: 0,
    };
    let missing = Replica {
        topic: "b".into(),
        ..first.clone()
    };
    let results = mock
        .admin()
        .describe_replica_log_dirs([first.clone(), missing.clone()])
        .await
        .unwrap();
    assert_eq!(results.len(), 2);
    let dirs = results[&first].as_ref().unwrap();
    assert_eq!(
        (dirs.current.as_deref(), dirs.current_offset_lag),
        (Some("/current"), 1)
    );
    assert_eq!((&dirs.future, dirs.future_offset_lag), (&None, -1));
    assert_missing_copy(results[&missing].as_ref().unwrap());
    mock.done();
}

/// Java: KafkaAdminClientTest.testDescribeReplicaLogDirs,
/// Java: KafkaAdminClientTest.testDescribeReplicaLogDirsWithNonExistReplica,
/// Java: KafkaAdminClientTest.testDescribeReplicaLogDirsUnexpected
#[tokio::test(start_paused = true)]
async fn a_replica_says_where_it_is_and_where_it_goes() {
    let mock = Mock::new();
    let replica = |partition| Replica {
        topic: "a".to_string(),
        partition,
        broker: 1,
    };
    mock.on::<DescribeLogDirsRequest>(|broker, request| {
        assert_eq!(broker, 1);
        assert_eq!(request.topics.unwrap()[0].partitions, [0, 1]);
        log_dirs(&[("/a", 0, &[(0, 3, false)]), ("/b", 0, &[(0, 5, true)])])
    });
    let admin = mock.admin();
    let replicas = [replica(0), replica(1)];
    let results = admin.describe_replica_log_dirs(replicas.clone()).await;
    let results = results.unwrap();
    let first = results[&replica(0)].as_ref().unwrap();
    assert_eq!(first.current.as_deref(), Some("/a"));
    assert_eq!(
        (first.future.as_deref(), first.future_offset_lag),
        (Some("/b"), 5)
    );
    let second = results[&replica(1)].as_ref().unwrap();
    assert_eq!(
        (second.current.as_deref(), second.current_offset_lag),
        (None, -1)
    );
    let strange = ResponseError::UnknownServerError;
    mock.on::<DescribeLogDirsRequest>(move |_, _| log_dirs(&[("/a", code(strange), &[])]));
    let results = admin.describe_replica_log_dirs(replicas).await.unwrap();
    assert!(outcomes(&results).values().all(|e| *e == Some(strange)));
    mock.done();
}

fn move_response(partitions: &[i32], error: i16) -> AlterReplicaLogDirsResponse {
    let results = partitions.iter().map(|&partition| {
        AlterReplicaLogDirPartitionResult::default()
            .with_partition_index(partition)
            .with_error_code(error)
    });
    let result = AlterReplicaLogDirTopicResult::default()
        .with_topic_name(topic("a"))
        .with_partitions(results.collect());
    AlterReplicaLogDirsResponse::default().with_results(vec![result])
}

fn assert_move(request: AlterReplicaLogDirsRequest, path: &str, partitions: &[i32]) {
    assert_eq!(request.dirs.len(), 1);
    let dir = &request.dirs[0];
    assert_eq!(dir.path.as_str(), path);
    assert_eq!(dir.topics.len(), 1);
    assert_eq!(dir.topics[0].name, topic("a"));
    assert_eq!(dir.topics[0].partitions, partitions);
}

/// Java: KafkaAdminClientTopicTest.testAlterReplicaLogDirsSuccess,
/// Java: KafkaAdminClientTopicTest.testAlterReplicaLogDirsLogDirNotFound,
/// Java: KafkaAdminClientTopicTest.testAlterReplicaLogDirsPartialFailure
#[tokio::test(start_paused = true)]
async fn directory_moves_by_broker() {
    use super::mock::Action;
    let missing = ResponseError::LogDirNotFound;
    for (silent, error) in [(false, None), (false, Some(missing)), (true, None)] {
        let mock = Mock::new();
        let partition = move |broker| if silent { broker + 1 } else { 0 };
        let path = move |broker| {
            if silent || broker == 1 {
                "/data1"
            } else {
                "/data0"
            }
        };
        let replica = |broker| Replica {
            topic: "a".into(),
            partition: partition(broker),
            broker,
        };
        for _ in 0..2 {
            mock.act::<AlterReplicaLogDirsRequest>(move |broker, _, request| {
                let parts = [partition(broker)];
                assert_move(request, path(broker), &parts);
                match broker {
                    0 if silent => Action::Silent,
                    0 => Action::Reply(move_response(&parts, 0)),
                    1 => Action::Reply(move_response(&parts, error.map_or(0, code))),
                    _ => panic!("unexpected broker {broker}"),
                }
            });
        }
        let moves = [0, 1].map(|broker| (replica(broker), path(broker).to_owned()));
        let admin = mock.admin().with_timeout(Duration::from_secs(1));
        let results = admin.alter_replica_log_dirs(moves).await.unwrap();
        assert_eq!(results.len(), 2);
        if silent {
            assert!(results[&replica(0)].as_ref().unwrap_err().is_timeout());
        } else {
            results[&replica(0)].as_ref().unwrap();
        }
        if let Some(expected) = error {
            assert_eq!(
                results[&replica(1)].as_ref().unwrap_err().code(),
                Some(expected)
            );
        } else {
            results[&replica(1)].as_ref().unwrap();
        }
        mock.done();
    }
}

#[tokio::test(start_paused = true)]
async fn directory_move_grouping() {
    let mock = Mock::new();
    mock.on::<AlterReplicaLogDirsRequest>(|broker, request| {
        assert_eq!(broker, 0);
        assert_eq!(request.dirs.len(), 2);
        let first = &request.dirs[0];
        assert_eq!(first.path.as_str(), "/one");
        assert_eq!(first.topics.len(), 2);
        assert_eq!(first.topics[0].name, topic("a"));
        assert_eq!(first.topics[0].partitions, [0, 1]);
        assert_eq!(first.topics[1].name, topic("b"));
        assert_eq!(first.topics[1].partitions, [0]);
        let second = &request.dirs[1];
        assert_eq!(second.path.as_str(), "/two");
        assert_eq!(second.topics.len(), 1);
        assert_eq!(second.topics[0].name, topic("a"));
        assert_eq!(second.topics[0].partitions, [2]);
        let mut response = move_response(&[2, 1, 0], 0);
        let mut other = move_response(&[0], code(ResponseError::LogDirNotFound));
        other.results[0].topic_name = topic("b");
        response.results.extend(other.results);
        response
    });
    let moves = [
        ("a", 2, "/two"),
        ("b", 0, "/one"),
        ("a", 1, "/one"),
        ("a", 0, "/one"),
    ];
    let moves = moves.map(|(name, partition, path)| {
        (
            Replica {
                topic: name.into(),
                partition,
                broker: 0,
            },
            path.to_owned(),
        )
    });
    let results = mock.admin().alter_replica_log_dirs(moves).await.unwrap();
    assert_eq!(results.len(), 4);
    for (replica, result) in results {
        if replica.topic == "b" {
            assert_eq!(
                result.unwrap_err().code(),
                Some(ResponseError::LogDirNotFound)
            );
        } else {
            result.unwrap();
        }
    }
    mock.done();
}

/// Java: KafkaAdminClientTopicTest.testAlterReplicaLogDirsUnrequested,
/// Java: KafkaAdminClientTopicTest.testAlterReplicaLogDirsPartialResponse
#[tokio::test(start_paused = true)]
async fn directory_move_partitions() {
    let replica = |partition| Replica {
        topic: "a".into(),
        partition,
        broker: 0,
    };
    for (requested, returned) in [(vec![1], vec![1, 2]), (vec![1, 2], vec![1])] {
        let mock = Mock::new();
        let moves = requested
            .iter()
            .map(|&p| (replica(p), "/data1".to_owned()))
            .collect::<Vec<_>>();
        mock.on::<AlterReplicaLogDirsRequest>(move |broker, request| {
            assert_eq!(broker, 0);
            assert_move(request, "/data1", &requested);
            move_response(&returned, 0)
        });
        let results = mock
            .admin()
            .alter_replica_log_dirs(moves.clone())
            .await
            .unwrap();
        assert_eq!(results.len(), moves.len());
        results[&replica(1)].as_ref().unwrap();
        if moves.len() == 2 {
            let error = results[&replica(2)].as_ref().unwrap_err();
            assert_eq!(error.code(), Some(ResponseError::UnknownServerError));
            assert!(error.to_string().contains("no result"), "{error}");
        }
        mock.done();
    }
}

/// Java: KafkaAdminClientTest.testAlterReplicaLogDirsSuccess,
/// Java: KafkaAdminClientTest.testAlterReplicaLogDirsLogDirNotFound,
/// Java: KafkaAdminClientTest.testAlterReplicaLogDirsUnrequested,
/// Java: KafkaAdminClientTest.testAlterReplicaLogDirsPartialResponse,
/// Java: KafkaAdminClientTest.testAlterReplicaLogDirsPartialFailure
#[tokio::test(start_paused = true)]
async fn replicas_are_moved_by_their_brokers() {
    let mock = Mock::new();
    let missing = ResponseError::LogDirNotFound;
    let replica = |partition, broker| Replica {
        topic: "a".to_string(),
        partition,
        broker,
    };
    for _ in 0..2 {
        mock.act::<AlterReplicaLogDirsRequest>(move |broker, _, _| {
            if broker == 2 {
                return super::mock::Action::Silent;
            }
            let partition = |p: i32, error| {
                AlterReplicaLogDirPartitionResult::default()
                    .with_partition_index(p)
                    .with_error_code(error)
            };
            let results = AlterReplicaLogDirTopicResult::default()
                .with_topic_name(topic("a"))
                .with_partitions(vec![
                    partition(0, 0),
                    partition(1, code(missing)),
                    partition(9, 0),
                ]);
            super::mock::Action::Reply(
                AlterReplicaLogDirsResponse::default().with_results(vec![results]),
            )
        });
    }
    let moves = [(0, 1), (1, 1), (2, 1), (0, 2)].map(|(p, b)| (replica(p, b), "/d".to_string()));
    let admin = mock.admin().with_timeout(Duration::from_secs(5));
    let results = admin.alter_replica_log_dirs(moves).await.unwrap();
    assert!(results[&replica(0, 1)].is_ok());
    assert!(results[&replica(0, 2)].as_ref().unwrap_err().is_timeout());
    let code_of = |r: Replica| results[&r].as_ref().unwrap_err().code();
    assert_eq!(code_of(replica(1, 1)), Some(missing));
    assert_eq!(
        code_of(replica(2, 1)),
        Some(ResponseError::UnknownServerError)
    );
}

fn quorum(error: i16, partition_error: i16) -> DescribeQuorumResponse {
    let replica = ReplicaState::default()
        .with_replica_id(BrokerId(1))
        .with_log_end_offset(10)
        .with_last_fetch_timestamp(-1)
        .with_last_caught_up_timestamp(5);
    let partition = PartitionData::default()
        .with_error_code(partition_error)
        .with_leader_id(BrokerId(1))
        .with_leader_epoch(3)
        .with_high_watermark(10)
        .with_current_voters(vec![replica]);
    let data = TopicData::default()
        .with_topic_name(topic("__cluster_metadata"))
        .with_partitions(vec![partition]);
    DescribeQuorumResponse::default()
        .with_error_code(error)
        .with_topics(vec![data])
}

/// Java: KafkaAdminClientTest.testDescribeMetadataQuorumSuccess,
/// Java: KafkaAdminClientTest.testDescribeMetadataQuorumRetriableError,
/// Java: KafkaAdminClientTest.testDescribeMetadataQuorumFailure
#[tokio::test(start_paused = true)]
async fn the_quorum_of_the_controllers_is_described() {
    let mock = Mock::new();
    let moved = code(ResponseError::NotLeaderOrFollower);
    mock.on::<DescribeQuorumRequest>(move |_, _| quorum(0, moved));
    mock.on::<DescribeQuorumRequest>(|_, _| quorum(0, 0));
    let admin = mock.admin();
    let info = admin.describe_metadata_quorum().await.unwrap();
    assert_eq!(
        (info.leader_id, info.leader_epoch, info.high_watermark),
        (1, 3, 10)
    );
    assert_eq!(info.voters[0].last_fetch_timestamp, None);
    assert_eq!(info.voters[0].last_caught_up_timestamp, Some(5));
    let denied = ResponseError::ClusterAuthorizationFailed;
    mock.on::<DescribeQuorumRequest>(move |_, _| quorum(code(denied), 0));
    let error = admin.describe_metadata_quorum().await.unwrap_err();
    assert_eq!(error.code(), Some(denied));
    mock.done();
}

#[tokio::test(start_paused = true)]
async fn unregister_last_attempt() {
    for terminal in [None, Some(ResponseError::UnknownServerError)] {
        let mock = Mock::new();
        let admin = mock.admin().with_unregister_retries(2);
        let timeout = code(ResponseError::RequestTimedOut);
        for reply in [timeout, timeout, terminal.map_or(0, code)] {
            mock.on::<UnregisterBrokerRequest>(move |_, request| {
                assert_eq!(request.broker_id.0, 1);
                UnregisterBrokerResponse::default().with_error_code(reply)
            });
            mock.on::<UnregisterControllerRequest>(move |_, request| {
                assert_eq!(request.controller_id, 1);
                UnregisterControllerResponse::default().with_error_code(reply)
            });
        }
        let broker = admin.unregister_broker(1).await;
        let controller = admin.unregister_controller(1).await;
        for result in [broker, controller] {
            if let Some(expected) = terminal {
                let error = result.unwrap_err();
                assert!(!error.is_timeout());
                assert_eq!(error.code(), Some(expected));
            } else {
                result.unwrap();
            }
        }
        assert_eq!(mock.seen::<UnregisterBrokerRequest>().len(), 3);
        assert_eq!(mock.seen::<UnregisterControllerRequest>().len(), 3);
        mock.done();
    }
}

/// Java: KafkaAdminClientTest.testUnregisterControllerTimeoutMaxRetry
/// Java: KafkaAdminClientTest.testUnregisterBrokerTimeoutMaxRetry
#[tokio::test(start_paused = true)]
async fn unregister_retry_limits() {
    for retries in [0, 1] {
        let mock = Mock::new();
        let timeout = ResponseError::RequestTimedOut;
        let admin = mock.admin().with_unregister_retries(retries);
        for _ in 0..=retries {
            mock.on::<UnregisterBrokerRequest>(move |_, request| {
                assert_eq!(request.broker_id.0, 1);
                UnregisterBrokerResponse::default().with_error_code(code(timeout))
            });
            mock.on::<UnregisterControllerRequest>(move |_, request| {
                assert_eq!(request.controller_id, 1);
                UnregisterControllerResponse::default().with_error_code(code(timeout))
            });
        }
        let start = tokio::time::Instant::now();
        let broker = admin.unregister_broker(1).await.unwrap_err();
        let controller = admin.unregister_controller(1).await.unwrap_err();
        for error in [broker, controller] {
            assert!(error.is_timeout());
            assert_eq!(error.code(), Some(timeout));
        }
        assert!(start.elapsed() < Duration::from_secs(5));
        let attempts = retries as usize + 1;
        assert_eq!(mock.seen::<UnregisterBrokerRequest>().len(), attempts);
        assert_eq!(mock.seen::<UnregisterControllerRequest>().len(), attempts);
        mock.done();
    }
}

/// Java: KafkaAdminClientTest.testUnregisterControllerSuccess, KafkaAdminClientTest.testUnregisterControllerFailure,
/// Java: KafkaAdminClientTest.testUnregisterControllerTimeoutAndSuccessRetry,
/// Java: KafkaAdminClientTest.testUnregisterControllerTimeoutAndFailureRetry
#[tokio::test(start_paused = true)]
async fn unregister_controller_responses() {
    use ResponseError::{RequestTimedOut, UnknownServerError};
    for (timeouts, terminal) in [
        (0, None),
        (0, Some(UnknownServerError)),
        (1, None),
        (1, Some(UnknownServerError)),
        (2, Some(NOT_CONTROLLER)),
    ] {
        let mock = Mock::new();
        for error in std::iter::repeat_n(Some(RequestTimedOut), timeouts).chain([terminal]) {
            mock.on::<UnregisterControllerRequest>(move |_, request| {
                assert_eq!(request.controller_id, 42);
                UnregisterControllerResponse::default()
                    .with_error_code(error.map_or(0, code))
                    .with_error_message(error.map(|_| str_bytes("controller failure")))
            });
        }
        let result = mock.admin().unregister_controller(42).await;
        if let Some(expected) = terminal {
            let error = result.unwrap_err();
            assert_eq!(error.code(), Some(expected));
            assert!(error.to_string().contains("controller failure"), "{error}");
        } else {
            result.unwrap();
        }
        assert_eq!(
            mock.seen::<UnregisterControllerRequest>().len(),
            timeouts + 1
        );
        mock.done();
    }
}

/// Java: KafkaAdminClientTest.testUnregisterControllerTimeoutMaxWait
#[tokio::test(start_paused = true)]
async fn unregister_controller_limits() {
    let mock = Mock::new();
    mock.silent::<UnregisterControllerRequest>();
    let admin = mock.admin().with_timeout(Duration::from_millis(10));
    assert!(
        admin
            .unregister_controller(1)
            .await
            .unwrap_err()
            .is_timeout()
    );
    assert_eq!(mock.seen::<UnregisterControllerRequest>().len(), 1);
    mock.done();

    let mock = Mock::new();
    mock.without::<UnregisterControllerRequest>();
    let error = mock.admin().unregister_controller(1).await.unwrap_err();
    assert!(matches!(error, Error::UnsupportedVersion(_)), "{error}");
    assert!(mock.seen::<UnregisterControllerRequest>().is_empty());
    mock.done();
}

/// Java: KafkaAdminClientTest.testUnregisterBrokerSuccess, KafkaAdminClientTest.testUnregisterBrokerFailure,
/// Java: KafkaAdminClientTest.testUnregisterBrokerTimeoutAndSuccessRetry,
/// Java: KafkaAdminClientTest.testUnregisterBrokerTimeoutAndFailureRetry,
/// Java: KafkaAdminClientTest.testUnregisterBrokerTimeoutMaxWait
#[tokio::test(start_paused = true)]
async fn a_broker_is_unregistered() {
    let mock = Mock::new();
    let response =
        |error: ResponseError| UnregisterBrokerResponse::default().with_error_code(error.code());
    let timeout = ResponseError::RequestTimedOut;
    let denied = ResponseError::ClusterAuthorizationFailed;
    let ok = UnregisterBrokerResponse::default;
    mock.on::<UnregisterBrokerRequest>(move |_, request| {
        assert_eq!(request.broker_id.0, 5);
        response(timeout)
    });
    mock.on::<UnregisterBrokerRequest>(move |_, _| ok());
    let admin = mock.admin();
    admin.unregister_broker(5).await.unwrap();
    mock.on::<UnregisterBrokerRequest>(move |_, _| response(timeout));
    mock.on::<UnregisterBrokerRequest>(move |_, _| response(denied));
    let error = admin.unregister_broker(5).await.unwrap_err();
    assert_eq!(error.code(), Some(denied));
    for _ in 0..100 {
        mock.on::<UnregisterBrokerRequest>(move |_, _| response(timeout));
    }
    let admin = admin.with_timeout(Duration::from_secs(5));
    let error = admin.unregister_broker(5).await.unwrap_err();
    assert!(error.is_timeout(), "{error}");
}

#[tokio::test(start_paused = true)]
async fn a_password_does_not_show_in_logs() {
    let secret = ScramAlteration::upsert("a", ScramMechanism::Sha256, 4096, "hunter2");
    assert!(!format!("{secret:?}").contains("hunter"));
    let token = kafka_client::admin::DelegationToken {
        token_id: "t".to_string(),
        hmac: Bytes::from_static(b"hunter2"),
        owner: kafka_client::admin::Principal::user("a"),
        requester: kafka_client::admin::Principal::user("a"),
        renewers: Vec::new(),
        issued_ms: 0,
        expires_ms: 0,
        max_timestamp_ms: 0,
    };
    assert!(!format!("{token:?}").contains("hunter"));
}
