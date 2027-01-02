use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use kafka_client::admin::{
    Admin, GroupState, GroupType, ListGroupOffsetsOptions, ListGroupsOptions,
};
use kafka_client::{Consumer, ConsumerConfig, Error, OffsetAndMetadata};
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::consumer_group_describe_response as consumer;
use kafka_protocol::messages::consumer_protocol_assignment::TopicPartition as Assigned;
use kafka_protocol::messages::delete_groups_response::DeletableGroupResult;
use kafka_protocol::messages::describe_groups_response::{DescribedGroup, DescribedGroupMember};
use kafka_protocol::messages::find_coordinator_response::Coordinator;
use kafka_protocol::messages::leave_group_response::MemberResponse;
use kafka_protocol::messages::list_groups_response::ListedGroup;
use kafka_protocol::messages::offset_commit_response::{
    OffsetCommitResponsePartition, OffsetCommitResponseTopic,
};
use kafka_protocol::messages::offset_delete_response::{
    OffsetDeleteResponsePartition, OffsetDeleteResponseTopic,
};
use kafka_protocol::messages::offset_fetch_response::{
    OffsetFetchResponseGroup, OffsetFetchResponsePartition, OffsetFetchResponsePartitions,
    OffsetFetchResponseTopic, OffsetFetchResponseTopics,
};
use kafka_protocol::messages::{
    BrokerId, ConsumerGroupDescribeRequest, ConsumerGroupDescribeResponse,
    ConsumerProtocolAssignment, DeleteGroupsRequest, DeleteGroupsResponse, DescribeGroupsRequest,
    DescribeGroupsResponse, FindCoordinatorRequest, FindCoordinatorResponse, GroupId,
    LeaveGroupRequest, LeaveGroupResponse, ListGroupsRequest, ListGroupsResponse, MetadataRequest,
    MetadataResponse, OffsetCommitRequest, OffsetCommitResponse, OffsetDeleteRequest,
    OffsetDeleteResponse, OffsetFetchRequest, OffsetFetchResponse,
};
use kafka_protocol::protocol::{Encodable, Request, StrBytes};

use super::mock::Mock;
use super::{code, outcomes, str_bytes, topic, tp};

fn id(group: &str) -> GroupId {
    GroupId(str_bytes(group))
}

/// What a first answer with an error leads to, if the next one is success.
#[derive(Debug, PartialEq)]
pub enum After {
    Fails,
    /// The same coordinator is asked again.
    Again,
    LookedUpAgain,
}

/// `run` makes a call about one group or ID, and returns the error that it failed with. `answer` is the response with
/// this error code.
pub async fn after<R>(
    error: ResponseError,
    answer: impl Fn(i16) -> R::Response + Send + Clone + 'static,
    run: impl AsyncFnOnce(Admin) -> Option<ResponseError>,
) -> After
where
    R: Request,
    R::Response: Encodable + Send,
{
    let mock = Mock::new();
    let first = answer.clone();
    mock.on::<R>(move |_, _| first(code(error)));
    mock.on::<R>(move |_, _| answer(0));
    let failed = run(mock.admin()).await;
    let requests = mock.seen::<R>().len();
    let lookups = mock.seen::<FindCoordinatorRequest>().len();
    match failed {
        Some(failed) => {
            assert_eq!((failed, requests), (error, 1));
            After::Fails
        }
        None if lookups == 2 => After::LookedUpAgain,
        None => {
            assert_eq!((lookups, requests), (1, 2));
            After::Again
        }
    }
}

/// The errors that every call to a coordinator takes the same way.
async fn coordinator_errors<R>(
    answer: impl Fn(i16) -> R::Response + Send + Clone + 'static,
    run: impl AsyncFn(Admin) -> Option<ResponseError>,
    fatal: &[ResponseError],
) where
    R: Request,
    R::Response: Encodable + Send,
{
    use ResponseError::*;
    for error in [NotCoordinator, CoordinatorNotAvailable] {
        let got = after::<R>(error, answer.clone(), async |a| run(a).await).await;
        assert_eq!(got, After::LookedUpAgain, "{error:?}");
    }
    let got = after::<R>(CoordinatorLoadInProgress, answer.clone(), async |a| {
        run(a).await
    })
    .await;
    assert_eq!(got, After::Again);
    for &error in fatal {
        let got = after::<R>(error, answer.clone(), async |a| run(a).await).await;
        assert_eq!(got, After::Fails, "{error:?}");
    }
}

fn deleted(groups: &[(&str, i16)]) -> DeleteGroupsResponse {
    let results = groups.iter().map(|&(group, error)| {
        DeletableGroupResult::default()
            .with_group_id(id(group))
            .with_error_code(error)
    });
    DeleteGroupsResponse::default().with_results(results.collect())
}

#[tokio::test(start_paused = true)]
async fn departed_group_coordinator() {
    let mock = Mock::new();
    mock.on::<FindCoordinatorRequest>(|_, request| {
        let found = Coordinator::default()
            .with_key(request.coordinator_keys[0].clone())
            .with_node_id(BrokerId(99));
        FindCoordinatorResponse::default().with_coordinators(vec![found])
    });
    mock.on::<DeleteGroupsRequest>(|broker, request| {
        assert_eq!(broker, 0);
        assert_eq!(request.groups_names, [id("a")]);
        deleted(&[("a", 0)])
    });
    let admin = mock.admin().with_timeout(Duration::from_secs(5));
    let results = admin.delete_groups(["a"]).await.unwrap();
    results["a"].as_ref().unwrap();
    assert_eq!(mock.seen::<FindCoordinatorRequest>().len(), 2);
    mock.done();
}

/// Java: DeleteGroupsHandlerTest.testBuildRequest, DeleteGroupsHandlerTest.testSuccessfulHandleResponse,
/// Java: KafkaAdminClientTest.testDeleteMultipleConsumerGroupsWithOlderBroker,
/// Java: KafkaAdminClientTest.testDeleteConsumerGroupsWithOlderBroker,
/// Java: KafkaAdminClientTest.testDeleteStreamsGroupsWithOlderBroker,
/// Java: KafkaAdminClientTest.testDeleteMultipleStreamsGroupsWithOlderBroker
#[tokio::test(start_paused = true)]
async fn groups_are_deleted_by_their_coordinators() {
    let mock = Mock::new();
    mock.state().coordinators = BTreeMap::from([("a".into(), 1), ("b".into(), 2)]);
    mock.versions::<FindCoordinatorRequest>(0, 3);
    for _ in 0..2 {
        mock.on::<DeleteGroupsRequest>(|broker, request| {
            let group = if broker == 1 { "a" } else { "b" };
            assert_eq!(request.groups_names, [id(group)]);
            deleted(&[(group, 0)])
        });
    }
    let results = mock.admin().delete_groups(["a", "b"]).await.unwrap();
    assert!(results.values().all(Result::is_ok), "{results:?}");
    // The broker looks up one at a time.
    assert_eq!(mock.seen::<FindCoordinatorRequest>().len(), 2);
    mock.done();
}

/// Java: DeleteGroupsHandlerTest.testFailedHandleResponse, DeleteGroupsHandlerTest.testRetriableHandleResponse,
/// Java: DeleteGroupsHandlerTest.testUnmappedHandleResponse
#[tokio::test(start_paused = true)]
async fn errors_of_deleting_a_group() {
    use ResponseError::*;
    coordinator_errors::<DeleteGroupsRequest>(
        |e| deleted(&[("a", e)]),
        async |a| outcomes(&a.delete_groups(["a"]).await.unwrap())["a"],
        &[
            GroupAuthorizationFailed,
            InvalidGroupId,
            NonEmptyGroup,
            GroupIdNotFound,
        ],
    )
    .await;
}

/// Java: KafkaAdminClientTest.testDeleteConsumerGroupsNumRetries,
/// Java: KafkaAdminClientTest.testDeleteConsumerGroupsRetryBackoff,
/// Java: KafkaAdminClientTest.testDeleteStreamsGroupsNumRetries,
/// Java: KafkaAdminClientTest.testDeleteStreamsGroupsRetryBackoff
#[tokio::test(start_paused = true)]
async fn retries_end_with_the_time_of_the_call() {
    let mock = Mock::new();
    for _ in 0..1000 {
        mock.on::<DeleteGroupsRequest>(|_, _| {
            deleted(&[("a", code(ResponseError::NotCoordinator))])
        });
    }
    let start = tokio::time::Instant::now();
    let admin = mock.admin().with_timeout(Duration::from_secs(10));
    let results = admin.delete_groups(["a"]).await.unwrap();
    let error = results["a"].as_ref().unwrap_err();
    assert!(error.is_timeout(), "{error}");
    assert_eq!(start.elapsed().as_secs(), 10);
    // The attempts are further and further apart, up to a second.
    let attempts = mock.seen::<DeleteGroupsRequest>().len();
    assert!((8..30).contains(&attempts), "{attempts}");
}

fn assignment(partitions: &[(&str, &[i32])]) -> Bytes {
    let assigned = partitions.iter().map(|(t, ps)| {
        Assigned::default()
            .with_topic(topic(t))
            .with_partitions(ps.to_vec())
    });
    let assignment =
        ConsumerProtocolAssignment::default().with_assigned_partitions(assigned.collect());
    let mut bytes = BytesMut::new();
    bytes.put_i16(1);
    assignment.encode(&mut bytes, 1).unwrap();
    bytes.freeze()
}

fn classic(group: &str, error: i16, protocol_type: &str) -> DescribeGroupsResponse {
    let members = ["0", "1"].map(|member| {
        DescribedGroupMember::default()
            .with_member_id(str_bytes(member))
            .with_group_instance_id(Some(str_bytes(&format!("instance{member}"))))
            .with_client_id(str_bytes("client"))
            .with_client_host(str_bytes("host"))
            .with_member_assignment(assignment(&[("t", &[0, 1])]))
    });
    let group = DescribedGroup::default()
        .with_group_id(id(group))
        .with_error_code(error)
        .with_group_state(str_bytes("Stable"))
        .with_protocol_type(str_bytes(protocol_type))
        .with_protocol_data(str_bytes("range"))
        .with_members(members.to_vec());
    DescribeGroupsResponse::default().with_groups(vec![group])
}

fn new_protocol(group: &str, error: i16) -> ConsumerGroupDescribeResponse {
    let assigned = consumer::Assignment::default().with_topic_partitions(vec![
        consumer::TopicPartitions::default()
            .with_topic_name(topic("t"))
            .with_partitions(vec![1]),
    ]);
    let member = consumer::Member::default()
        .with_member_id(str_bytes("m"))
        .with_member_epoch(5)
        .with_assignment(assigned.clone())
        .with_target_assignment(assigned)
        .with_member_type(1);
    let group = consumer::DescribedGroup::default()
        .with_group_id(id(group))
        .with_error_code(error)
        .with_group_state(str_bytes("Reconciling"))
        .with_group_epoch(7)
        .with_assignment_epoch(6)
        .with_assignor_name(str_bytes("uniform"))
        .with_members(vec![member]);
    ConsumerGroupDescribeResponse::default().with_groups(vec![group])
}

/// Java: KafkaAdminClientTest.testDescribeConsumerGroups,
/// Java: DescribeConsumerGroupsHandlerTest.testSuccessfulHandleClassicGroupResponse
#[tokio::test(start_paused = true)]
async fn a_consumer_group_of_the_classic_protocol() {
    let mock = Mock::new();
    mock.without::<ConsumerGroupDescribeRequest>();
    let lookup = |error: ResponseError| {
        move |_, request: FindCoordinatorRequest| {
            let found = Coordinator::default()
                .with_key(request.coordinator_keys[0].clone())
                .with_error_code(code(error))
                .with_node_id(BrokerId(-1));
            FindCoordinatorResponse::default().with_coordinators(vec![found])
        }
    };
    mock.on::<FindCoordinatorRequest>(lookup(ResponseError::CoordinatorNotAvailable));
    mock.on::<FindCoordinatorRequest>(lookup(ResponseError::CoordinatorLoadInProgress));
    for error in [
        ResponseError::CoordinatorLoadInProgress,
        ResponseError::NotCoordinator,
        ResponseError::CoordinatorNotAvailable,
    ] {
        mock.on::<DescribeGroupsRequest>(move |_, _| classic("g", code(error), ""));
    }
    mock.on::<DescribeGroupsRequest>(|_, _| classic("g", 0, "consumer"));
    let results = mock.admin().describe_consumer_groups(["g"]).await.unwrap();
    let group = results["g"].as_ref().unwrap();
    assert_eq!(group.group_type, GroupType::Classic);
    assert_eq!(group.state, GroupState::Stable);
    assert_eq!(group.partition_assignor, "range");
    assert_eq!(group.coordinator.id, 0);
    assert_eq!(group.members.len(), 2);
    let both = BTreeSet::from([tp("t", 0), tp("t", 1)]);
    assert_eq!(group.members[1].assignment, both);
    assert_eq!(group.members[1].instance_id.as_deref(), Some("instance1"));
    assert_eq!(mock.seen::<FindCoordinatorRequest>().len(), 5);
    mock.done();
}

/// Java: DescribeConsumerGroupsHandlerTest.testSuccessfulHandleConsumerGroupResponse,
/// Java: DescribeConsumerGroupsHandlerTest.testBuildRequestWithMultipleGroupTypes,
/// Java: KafkaAdminClientTest.testDescribeOldAndNewConsumerGroups
#[tokio::test(start_paused = true)]
async fn a_consumer_group_of_the_new_protocol_and_one_of_the_classic() {
    let mock = Mock::new();
    mock.on::<ConsumerGroupDescribeRequest>(|_, request| {
        assert_eq!(request.group_ids, [id("new"), id("old")]);
        let mut response = new_protocol("new", 0);
        let unknown = new_protocol("old", code(ResponseError::GroupIdNotFound));
        response.groups.extend(unknown.groups);
        response
    });
    mock.on::<DescribeGroupsRequest>(|_, request| {
        assert_eq!(request.groups, [id("old")]);
        classic("old", 0, "consumer")
    });
    let results = mock.admin().describe_consumer_groups(["new", "old"]).await;
    let results = results.unwrap();
    let new = results["new"].as_ref().unwrap();
    assert_eq!(new.group_type, GroupType::Consumer);
    assert_eq!(new.state, GroupState::Reconciling);
    assert_eq!(
        (new.group_epoch, new.target_assignment_epoch),
        (Some(7), Some(6))
    );
    assert_eq!(new.members[0].upgraded, Some(true));
    assert_eq!(new.members[0].assignment, BTreeSet::from([tp("t", 1)]));
    assert_eq!(
        results["old"].as_ref().unwrap().group_type,
        GroupType::Classic
    );
    mock.done();
}

/// Java: KafkaAdminClientTest.testDescribeConsumerGroupsGroupIdNotFound,
/// Java: KafkaAdminClientTest.testDescribeNonConsumerGroups,
/// Java: DescribeConsumerGroupsHandlerTest.testFailedHandleClassicGroupResponse
#[tokio::test(start_paused = true)]
async fn a_group_that_is_not_there_or_not_of_consumers() {
    let mock = Mock::new();
    mock.on::<ConsumerGroupDescribeRequest>(|_, _| {
        let mut response = new_protocol("g", code(ResponseError::GroupIdNotFound));
        response.groups[0].error_message = Some(str_bytes("no such group"));
        response
    });
    mock.on::<DescribeGroupsRequest>(|_, _| classic("g", code(ResponseError::GroupIdNotFound), ""));
    let admin = mock.admin();
    let results = admin.describe_consumer_groups(["g"]).await.unwrap();
    let error = results["g"].as_ref().unwrap_err();
    assert_eq!(error.code(), Some(ResponseError::GroupIdNotFound));
    // What the new protocol has said is kept.
    assert!(error.to_string().contains("no such group"), "{error}");

    mock.without::<ConsumerGroupDescribeRequest>();
    mock.on::<DescribeGroupsRequest>(|_, _| classic("g", 0, "connect"));
    let results = mock.admin().describe_consumer_groups(["g"]).await.unwrap();
    let error = results["g"].as_ref().unwrap_err();
    assert_eq!(error.code(), Some(ResponseError::InconsistentGroupProtocol));
    mock.done();
}

/// Java: DescribeConsumerGroupsHandlerTest.testUnmappedHandleClassicGroupResponse,
/// Java: DescribeConsumerGroupsHandlerTest.testRetriableHandleClassicGroupResponse,
/// Java: DescribeConsumerGroupsHandlerTest.testUnmappedHandleConsumerGroupResponse,
/// Java: DescribeConsumerGroupsHandlerTest.testRetriableHandleConsumerGroupResponse,
/// Java: DescribeConsumerGroupsHandlerTest.testFailedHandleConsumerGroupResponse
#[tokio::test(start_paused = true)]
async fn errors_of_describing_a_consumer_group() {
    let fatal = [
        ResponseError::GroupAuthorizationFailed,
        ResponseError::TopicAuthorizationFailed,
        ResponseError::InvalidGroupId,
    ];
    coordinator_errors::<ConsumerGroupDescribeRequest>(
        |e| new_protocol("a", e),
        async |a| outcomes(&a.describe_consumer_groups(["a"]).await.unwrap())["a"],
        &fatal,
    )
    .await;
}

/// Java: KafkaAdminClientTest.testDescribeClassicGroups,
/// Java: KafkaAdminClientTest.testDescribeClassicGroupsWithAuthorizedOperationsOmitted
#[tokio::test(start_paused = true)]
async fn classic_groups_of_any_kind_are_described() {
    let mock = Mock::new();
    mock.on::<DescribeGroupsRequest>(|_, _| {
        let mut response = classic("g", 0, "connect");
        for member in &mut response.groups[0].members {
            member.member_assignment = Bytes::from_static(b"something else");
        }
        response.groups[0].authorized_operations = i32::MIN;
        response
    });
    let results = mock.admin().describe_classic_groups(["g"]).await.unwrap();
    let group = results["g"].as_ref().unwrap();
    assert_eq!(group.protocol_type, "connect");
    assert_eq!(group.authorized_operations, None);
    assert!(group.members[0].assignment.is_empty());
    coordinator_errors::<DescribeGroupsRequest>(
        |e| classic("a", e, ""),
        async |a| outcomes(&a.describe_classic_groups(["a"]).await.unwrap())["a"],
        &[ResponseError::GroupAuthorizationFailed],
    )
    .await;
    mock.done();
}

fn listed(groups: &[(&str, &str, &str, &str)]) -> ListGroupsResponse {
    let groups = groups.iter().map(|&(group, protocol, state, kind)| {
        ListedGroup::default()
            .with_group_id(id(group))
            .with_protocol_type(str_bytes(protocol))
            .with_group_state(str_bytes(state))
            .with_group_type(str_bytes(kind))
    });
    ListGroupsResponse::default().with_groups(groups.collect())
}

/// Java: KafkaAdminClientTest.testListGroups, KafkaAdminClientTest.testListGroupsEmptyProtocol,
/// Java: KafkaAdminClientTest.testListGroupsEmptyGroupType
/// Java: KafkaAdminClientTest.testListConsumerGroups,
/// Java: AllBrokersStrategyTest.testBuildRequest,
/// Java: AllBrokersStrategyTest.testHandleResponse,
/// Java: AllBrokersStrategyTest.testHandleResponseWithNoBrokers,
#[tokio::test(start_paused = true)]
async fn each_broker_lists_its_groups_and_can_fail_alone() {
    let mock = Mock::new();
    let admin = mock.admin();
    // The first metadata response knows no broker yet.
    mock.on::<MetadataRequest>(|_, _| MetadataResponse::default());
    for _ in 0..3 {
        mock.on::<ListGroupsRequest>(|broker, _| match broker {
            0 => listed(&[("a", "consumer", "Stable", "Classic"), ("b", "", "", "")]),
            1 => ListGroupsResponse::default()
                .with_error_code(code(ResponseError::UnknownServerError)),
            _ => listed(&[("c", "connect", "Empty", "Classic")]),
        });
    }
    let results = admin.list_groups().await.unwrap();
    let groups = results[&0].as_ref().unwrap();
    assert_eq!(groups[0].state, Some(GroupState::Stable));
    assert_eq!(groups[1].state, None);
    assert_eq!(groups[1].group_type, None);
    assert_eq!(groups[1].protocol_type, "");
    assert_eq!(results[&2].as_ref().unwrap()[0].group_id, "c");
    assert_eq!(
        outcomes(&results)[&1],
        Some(ResponseError::UnknownServerError)
    );
    mock.done();
}

/// Java: KafkaAdminClientTest.testListGroupsWithTypes, KafkaAdminClientTest.testListGroupsWithProtocolTypes,
/// Java: KafkaAdminClientTest.testListConsumerGroupsWithStates, KafkaAdminClientTest.testListConsumerGroupsWithTypes,
/// Java: KafkaAdminClientTest.testListConsumerGroupsWithProtocolTypes
/// Java: KafkaAdminClientTest.testListShareGroupsWithStates,
/// Java: KafkaAdminClientTest.testListStreamsGroupsWithStates,
#[tokio::test(start_paused = true)]
async fn groups_are_filtered_by_state_type_and_protocol() {
    let mock = Mock::new();
    mock.state().brokers = BTreeSet::from([0]);
    mock.on::<ListGroupsRequest>(|_, request| {
        assert_eq!(request.states_filter, [str_bytes("Stable")]);
        assert_eq!(request.types_filter, ["Consumer", "Classic"].map(str_bytes));
        listed(&[
            ("a", "consumer", "Stable", "Consumer"),
            ("b", "connect", "Stable", "Classic"),
        ])
    });
    let options = ListGroupsOptions {
        states: BTreeSet::from([GroupState::Stable]),
        ..ListGroupsOptions::consumer_groups()
    };
    let results = mock.admin().list_groups_with(options).await.unwrap();
    let groups = results[&0].as_ref().unwrap();
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].group_type, Some(GroupType::Consumer));
    mock.done();
}

/// Java: KafkaAdminClientTest.testListGroupsWithTypesOlderBrokerVersion,
/// Java: KafkaAdminClientTest.testListConsumerGroupsWithStatesOlderBrokerVersion,
/// Java: KafkaAdminClientTest.testListConsumerGroupsWithTypesOlderBrokerVersion
/// Java: KafkaAdminClientTest.testListShareGroupsWithStatesOlderBrokerVersion,
/// Java: KafkaAdminClientTest.testListStreamsGroupsWithStatesOlderBrokerVersion,
#[tokio::test(start_paused = true)]
async fn an_old_broker_cannot_filter_everything() {
    let mock = Mock::new();
    mock.state().brokers = BTreeSet::from([0]);
    mock.versions::<ListGroupsRequest>(0, 3);
    let admin = mock.admin();
    let states = ListGroupsOptions {
        states: BTreeSet::from([GroupState::Stable]),
        ..Default::default()
    };
    let shared = ListGroupsOptions {
        types: BTreeSet::from([GroupType::Share]),
        ..Default::default()
    };
    for options in [states, shared] {
        let results = admin.list_groups_with(options).await.unwrap();
        assert!(matches!(
            results[&0],
            Err(kafka_client::Error::UnsupportedVersion(_))
        ));
    }
    // All of its groups are classic ones, so this needs no filter.
    mock.on::<ListGroupsRequest>(|_, request| {
        assert!(request.types_filter.is_empty());
        listed(&[("a", "consumer", "", "")])
    });
    let options = ListGroupsOptions::consumer_groups();
    let results = admin.list_groups_with(options).await.unwrap();
    assert_eq!(results[&0].as_ref().unwrap().len(), 1);
    mock.done();
}

/// Java: KafkaAdminClientTest.testListGroupsMetadataFailure,
/// Java: KafkaAdminClientTest.testListConsumerGroupsMetadataFailure
/// Java: KafkaAdminClientTest.testListShareGroupsMetadataFailure,
/// Java: KafkaAdminClientTest.testListStreamsGroupsMetadataFailure,
#[tokio::test(start_paused = true)]
async fn without_brokers_there_is_no_list() {
    let mock = Mock::new();
    for _ in 0..1000 {
        mock.on::<MetadataRequest>(|_, _| MetadataResponse::default());
    }
    let admin = mock.admin().with_timeout(Duration::from_secs(5));
    let error = admin.list_groups().await.unwrap_err();
    assert!(error.is_timeout(), "{error}");
}

/// Partition, committed offset and error.
type Committed<'a> = (i32, i64, i16);

fn batched(groups: &[(&str, i16, &[Committed])]) -> OffsetFetchResponse {
    let groups = groups.iter().map(|&(group, error, partitions)| {
        let partitions = partitions.iter().map(|&(p, offset, error)| {
            OffsetFetchResponsePartitions::default()
                .with_partition_index(p)
                .with_committed_offset(offset)
                .with_committed_leader_epoch(-1)
                .with_error_code(error)
        });
        let topic = OffsetFetchResponseTopics::default()
            .with_name(topic("t"))
            .with_partitions(partitions.collect());
        OffsetFetchResponseGroup::default()
            .with_group_id(id(group))
            .with_error_code(error)
            .with_topics(vec![topic])
    });
    OffsetFetchResponse::default().with_groups(groups.collect())
}

fn single(error: i16, partitions: &[(i32, i64, i16)]) -> OffsetFetchResponse {
    let partitions = partitions.iter().map(|&(p, offset, error)| {
        OffsetFetchResponsePartition::default()
            .with_partition_index(p)
            .with_committed_offset(offset)
            .with_committed_leader_epoch(-1)
            .with_error_code(error)
    });
    let topic = OffsetFetchResponseTopic::default()
        .with_name(topic("t"))
        .with_partitions(partitions.collect());
    OffsetFetchResponse::default()
        .with_error_code(error)
        .with_topics(vec![topic])
}

fn committed(offset: i64) -> Option<OffsetAndMetadata> {
    Some(OffsetAndMetadata::from(offset))
}

/// Java: KafkaAdminClientTest.testListConsumerGroupOffsets,
/// Java: KafkaAdminClientTest.testListConsumerGroupOffsetsOptionsWithBatchedApi,
/// Java: ListConsumerGroupOffsetsHandlerTest.testSuccessfulHandleResponseWithOnePartitionError
/// Java: ListConsumerGroupOffsetsHandlerTest.testBuildRequest,
/// Java: ListConsumerGroupOffsetsHandlerTest.testSuccessfulHandleResponse,
#[tokio::test(start_paused = true)]
async fn offsets_of_a_group_are_listed() {
    let mock = Mock::new();
    mock.on::<OffsetFetchRequest>(|_, request| {
        assert!(request.require_stable);
        assert_eq!(request.groups[0].topics, None);
        let denied = code(ResponseError::TopicAuthorizationFailed);
        batched(&[("g", 0, &[(0, 10, 0), (1, -1, 0), (2, 3, denied)])])
    });
    let options = ListGroupOffsetsOptions {
        require_stable: true,
    };
    let groups = [("g", None)];
    let results = mock.admin().list_group_offsets_with(groups, options).await;
    let offsets = results.unwrap().remove("g").unwrap().unwrap();
    // A partition without an offset is there, and one with an error is not.
    assert_eq!(
        offsets,
        BTreeMap::from([(tp("t", 0), committed(10)), (tp("t", 1), None)])
    );
    mock.done();
}

/// Java: KafkaAdminClientTest.testBatchedListConsumerGroupOffsets,
/// Java: KafkaAdminClientTest.testBatchedListStreamsGroupOffsets,
/// Java: ListConsumerGroupOffsetsHandlerTest.testBuildRequestWithMultipleGroups,
/// Java: ListConsumerGroupOffsetsHandlerTest.testBuildRequestBatchGroups,
/// Java: ListConsumerGroupOffsetsHandlerTest.testSuccessfulHandleResponseWithMultipleGroups
/// Java: ListConsumerGroupOffsetsHandlerTest.testSuccessfulHandleResponseWithOnePartitionErrorWithMultipleGroups,
#[tokio::test(start_paused = true)]
async fn offsets_of_groups_of_one_coordinator_are_one_request() {
    let mock = Mock::new();
    mock.on::<OffsetFetchRequest>(|_, request| {
        let groups: Vec<_> = request.groups.iter().map(|g| g.group_id.clone()).collect();
        assert_eq!(groups, [id("a"), id("b")]);
        assert_eq!(
            request.groups[1].topics.as_ref().unwrap()[0].partition_indexes,
            [0]
        );
        batched(&[("a", 0, &[(0, 1, 0)]), ("b", 0, &[(0, 2, 0)])])
    });
    let groups = [("a", None), ("b", Some(vec![tp("t", 0)]))];
    let results = mock.admin().list_group_offsets(groups).await.unwrap();
    let offset = |g: &str| results[g].as_ref().unwrap()[&tp("t", 0)].clone();
    assert_eq!([offset("a"), offset("b")], [committed(1), committed(2)]);
    assert_eq!(mock.seen::<FindCoordinatorRequest>().len(), 1);
    mock.done();
}

/// Java: KafkaAdminClientTest.testBatchedListConsumerGroupOffsetsWithNoOffsetFetchBatching,
/// Java: KafkaAdminClientTest.testBatchedListConsumerGroupOffsetsWithNoFindCoordinatorBatching,
/// Java: KafkaAdminClientTest.testBatchedListStreamsGroupOffsetsWithNoOffsetFetchBatching,
/// Java: KafkaAdminClientTest.testBatchedListStreamsGroupOffsetsWithNoFindCoordinatorBatching,
/// Java: ListConsumerGroupOffsetsHandlerTest.testBuildRequestDoesNotBatchGroup
#[tokio::test(start_paused = true)]
async fn old_brokers_are_asked_for_one_group_at_a_time() {
    let mock = Mock::new();
    mock.versions::<OffsetFetchRequest>(1, 7);
    mock.versions::<FindCoordinatorRequest>(0, 3);
    for offset in [1, 2] {
        mock.on::<OffsetFetchRequest>(move |_, request| {
            let group = if offset == 1 { "a" } else { "b" };
            assert_eq!(request.group_id, id(group));
            single(0, &[(0, offset, 0)])
        });
    }
    let groups = [("a", None), ("b", None)];
    let results = mock.admin().list_group_offsets(groups).await.unwrap();
    let offset = |g: &str| results[g].as_ref().unwrap()[&tp("t", 0)].clone();
    assert_eq!([offset("a"), offset("b")], [committed(1), committed(2)]);
    mock.done();
}

/// Java: ListConsumerGroupOffsetsHandlerTest.testFailedHandleResponse,
/// Java: ListConsumerGroupOffsetsHandlerTest.testRetriableHandleResponse,
/// Java: ListConsumerGroupOffsetsHandlerTest.testUnmappedHandleResponse,
/// Java: KafkaAdminClientTest.testListConsumerGroupOffsetsNonRetriableErrors,
/// Java: KafkaAdminClientTest.testListConsumerGroupOffsetsRetriableErrors
/// Java: ListConsumerGroupOffsetsHandlerTest.testFailedHandleResponseWithMultipleGroups,
/// Java: ListConsumerGroupOffsetsHandlerTest.testRetriableHandleResponseWithMultipleGroups,
/// Java: ListConsumerGroupOffsetsHandlerTest.testUnmappedHandleResponseWithMultipleGroups,
#[tokio::test(start_paused = true)]
async fn errors_of_listing_offsets_of_a_group() {
    use ResponseError::*;
    coordinator_errors::<OffsetFetchRequest>(
        |e| batched(&[("a", e, &[])]),
        async |a| outcomes(&a.list_group_offsets([("a", None)]).await.unwrap())["a"],
        &[GroupAuthorizationFailed, UnknownMemberId, StaleMemberEpoch],
    )
    .await;
}

/// Java: OffsetFetchResponseTest.testGroupWithSingleGroup
#[tokio::test(start_paused = true)]
async fn offset_fetch_preserves_the_committed_position() {
    for version in 1..=9 {
        let mock = Mock::new();
        mock.versions::<OffsetFetchRequest>(version, version);
        mock.on::<OffsetFetchRequest>(move |_, req| {
            assert_eq!(req.require_stable, version >= 7);
            if version < 8 {
                let mut resp = single(0, &[(0, 10, 0)]);
                let p = &mut resp.topics[0].partitions[0];
                if version >= 5 {
                    p.committed_leader_epoch = 5;
                }
                p.metadata = Some(str_bytes("metadata"));
                resp
            } else {
                let mut resp = batched(&[("g", 0, &[(0, 10, 0)])]);
                let p = &mut resp.groups[0].topics[0].partitions[0];
                p.committed_leader_epoch = 5;
                p.metadata = Some(str_bytes("metadata"));
                resp
            }
        });
        let mut consumer = Consumer::new(mock.client(), ConsumerConfig::group("g")).unwrap();
        let offsets = consumer.committed(&[tp("t", 0)]).await.unwrap();
        let position = OffsetAndMetadata {
            offset: 10,
            leader_epoch: (version >= 5).then_some(5),
            metadata: "metadata".into(),
        };
        assert_eq!(
            offsets,
            BTreeMap::from([(tp("t", 0), Some(position))]),
            "v{version}"
        );
        mock.done();
    }
}

/// Java: OffsetFetchResponseTest.testGroupWithMultipleGroups
#[tokio::test(start_paused = true)]
async fn offset_fetch_uses_the_requested_group() {
    for version in [8, 9] {
        let mock = Mock::new();
        mock.versions::<OffsetFetchRequest>(version, version);
        for _ in 0..3 {
            mock.on::<OffsetFetchRequest>(|_, _| {
                batched(&[("b", 0, &[(0, 40, 0), (1, 41, 0)]), ("a", 0, &[(0, 10, 0)])])
            });
        }
        let mut consumer = Consumer::new(mock.client(), ConsumerConfig::group("a")).unwrap();
        let offsets = consumer.committed(&[tp("t", 0)]).await.unwrap();
        assert_eq!(offsets, BTreeMap::from([(tp("t", 0), committed(10))]));
        let direct = mock.client().all_committed_offsets("a").await.unwrap();
        assert_eq!(direct.len(), 1);
        assert_eq!(direct[&tp("t", 0)].offset, 10);
        let groups = mock
            .admin()
            .list_group_offsets([("a", None), ("b", None)])
            .await
            .unwrap();
        assert_eq!(groups["a"].as_ref().unwrap(), &offsets);
        assert_eq!(groups["b"].as_ref().unwrap()[&tp("t", 0)], committed(40));
        mock.done();
    }
}

#[tokio::test(start_paused = true)]
async fn ambiguous_offset_fetch_is_not_empty() {
    for groups in [vec![], vec!["b"], vec!["a", "a"], vec!["b", "a", "b"]] {
        let mock = Mock::new();
        mock.versions::<OffsetFetchRequest>(8, 9);
        for _ in 0..3 {
            let groups = groups.clone();
            mock.on::<OffsetFetchRequest>(move |_, _| {
                batched(
                    &groups
                        .iter()
                        .map(|&g| (g, 0, &[(0, 7, 0)][..]))
                        .collect::<Vec<_>>(),
                )
            });
        }
        let mut consumer = Consumer::new(mock.client(), ConsumerConfig::group("a")).unwrap();
        assert!(matches!(
            consumer.committed(&[tp("t", 0)]).await,
            Err(Error::Protocol(_))
        ));
        assert!(matches!(
            mock.client().all_committed_offsets("a").await,
            Err(Error::Protocol(_))
        ));
        let admin = mock
            .admin()
            .list_group_offsets([("a", None)])
            .await
            .unwrap();
        let error = admin["a"].as_ref().unwrap_err();
        if groups.len() > 1 {
            assert!(matches!(error, Error::Protocol(_)));
        } else {
            assert_eq!(error.code(), Some(ResponseError::UnknownServerError));
        }
        mock.done();
    }
}

/// Java: OffsetFetchResponseTest.testGroupWithSingleGroupWithTopLevelError
#[tokio::test(start_paused = true)]
async fn offset_fetch_error_level_depends_on_version() {
    use ResponseError::*;

    for version in 1..=9 {
        let mock = Mock::new();
        mock.versions::<OffsetFetchRequest>(version, version);
        for _ in 0..3 {
            mock.on::<OffsetFetchRequest>(move |_, _| match version {
                1 => single(
                    0,
                    &[
                        (0, 1, 0),
                        (1, -1, code(TopicAuthorizationFailed)),
                        (2, -1, code(InvalidGroupId)),
                        (3, -1, code(NotCoordinator)),
                    ],
                ),
                2..=7 => single(code(InvalidGroupId), &[(0, 1, 0)]),
                _ => batched(&[("g", code(InvalidGroupId), &[])]),
            });
        }
        let ps = (0..4).map(|p| tp("t", p)).collect::<Vec<_>>();
        let mut consumer = Consumer::new(mock.client(), ConsumerConfig::group("g")).unwrap();
        let error = consumer.committed(&ps).await.unwrap_err();
        assert_eq!(error.code(), Some(InvalidGroupId), "v{version}: {error}");
        let groups = mock
            .admin()
            .list_group_offsets([("g", Some(ps))])
            .await
            .unwrap();
        assert_eq!(outcomes(&groups)["g"], Some(InvalidGroupId));
        let error = mock
            .client()
            .latest_committed_offsets("g", &[("t", 0), ("t", 1), ("t", 2), ("t", 3)])
            .await
            .unwrap_err();
        assert_eq!(error.code(), Some(InvalidGroupId), "v{version}: {error}");
        mock.done();
    }
}

#[tokio::test(start_paused = true)]
async fn offset_fetch_v1_rediscovers_the_coordinator() {
    use ResponseError::*;

    for admin in [false, true] {
        let mock = Mock::new();
        mock.versions::<OffsetFetchRequest>(1, 1);
        mock.on::<OffsetFetchRequest>(|_, _| single(0, &[(0, -1, code(NotCoordinator))]));
        mock.on::<OffsetFetchRequest>(|_, _| single(0, &[(0, 12, 0)]));
        let ps = vec![tp("t", 0)];
        let offsets = if admin {
            mock.admin()
                .list_group_offsets([("g", Some(ps))])
                .await
                .unwrap()
                .remove("g")
                .unwrap()
                .unwrap()
        } else {
            let mut consumer = Consumer::new(mock.client(), ConsumerConfig::group("g")).unwrap();
            consumer.committed(&ps).await.unwrap()
        };
        assert_eq!(offsets[&tp("t", 0)], committed(12));
        assert_eq!(mock.seen::<FindCoordinatorRequest>().len(), 2);
        mock.done();
    }
    for version in [1, 2] {
        let mock = Mock::new();
        mock.versions::<OffsetFetchRequest>(version, version);
        mock.on::<OffsetFetchRequest>(move |_, _| {
            let e = if version == 1 {
                UnknownTopicOrPartition
            } else {
                NotCoordinator
            };
            single(
                0,
                &[
                    (0, 12, 0),
                    (1, -1, code(e)),
                    (2, -1, code(TopicAuthorizationFailed)),
                ],
            )
        });
        let ps = (0..3).map(|p| tp("t", p)).collect();
        let groups = mock
            .admin()
            .list_group_offsets([("g", Some(ps))])
            .await
            .unwrap();
        assert_eq!(
            groups["g"].as_ref().unwrap(),
            &BTreeMap::from([(tp("t", 0), committed(12))])
        );
        mock.done();
    }
}

/// Java: OffsetFetchRequestTest.testSingleGroup, OffsetFetchRequestTest.testSingleGroupWithAllTopics
/// Java: OffsetFetchRequestTest.testThrowOnFetchStableOffsetsUnsupported
#[tokio::test(start_paused = true)]
async fn offset_fetch_request_versions() {
    for version in 1..=9 {
        let mock = Mock::new();
        mock.versions::<OffsetFetchRequest>(version, version);
        let client = mock.client();
        for (all, stable) in [(true, false), (false, true), (false, false)] {
            let supported = (!all || version >= 2) && (!stable || version >= 7);
            if supported {
                mock.on::<OffsetFetchRequest>(move |_, req| {
                    assert_eq!(req.require_stable, stable);
                    if version < 8 {
                        assert_eq!(req.group_id, id("grp1"));
                        assert_eq!(req.topics.is_none(), all);
                        if let Some(topics) = req.topics {
                            assert_eq!(topics[0].name, topic("foo"));
                            assert_eq!(topics[0].partition_indexes, [0, 1, 2]);
                        }
                        single(0, &[])
                    } else {
                        assert_eq!(req.groups.len(), 1);
                        let group = &req.groups[0];
                        assert_eq!(group.group_id, id("grp1"));
                        assert_eq!(group.topics.is_none(), all);
                        if let Some(topics) = &group.topics {
                            assert_eq!(topics[0].name, topic("foo"));
                            assert_eq!(topics[0].partition_indexes, [0, 1, 2]);
                        }
                        batched(&[("grp1", 0, &[])])
                    }
                });
            }
            let ps = [("foo", 0), ("foo", 1), ("foo", 2)];
            let result = if all {
                client.all_committed_offsets("grp1").await
            } else if stable {
                client.committed_offsets("grp1", &ps).await
            } else {
                client.latest_committed_offsets("grp1", &ps).await
            };
            if supported {
                assert!(result.unwrap().is_empty());
            } else {
                assert!(
                    matches!(result, Err(Error::UnsupportedVersion(_))),
                    "v{version}: {result:?}"
                );
            }
        }
        mock.done();
    }
}

#[tokio::test(start_paused = true)]
async fn shared_offset_retry_ends_at_the_callers_deadline() {
    use ResponseError::*;
    use kafka_client::consumer::GroupProtocol;

    for error in [
        None,
        Some(GroupAuthorizationFailed),
        Some(RequestTimedOut),
        Some(CoordinatorLoadInProgress),
    ] {
        let mock = Mock::new();
        mock.state().topics.insert("t".into(), vec![0]);
        let timeout = Duration::from_millis(1200);
        let client = mock.client_with(|config| {
            config.request_timeout = Duration::from_millis(500);
            config.default_api_timeout = timeout;
        });
        let mut consumer = Consumer::new(
            client,
            ConsumerConfig {
                group_protocol: GroupProtocol::Consumer,
                enable_auto_commit: Some(false),
                ..ConsumerConfig::group("g")
            },
        )
        .unwrap();
        consumer.assign([("t", 0)]).unwrap();
        // Stop waiting for the position during discovery, before the broker answers OffsetFetch.
        let (tx, mut started) = tokio::sync::oneshot::channel();
        let mut signal = Some(tx);
        mock.versions::<FindCoordinatorRequest>(0, 3);
        mock.on::<FindCoordinatorRequest>(move |_, _| {
            signal.take().unwrap().send(()).unwrap();
            FindCoordinatorResponse::default()
                .with_node_id(BrokerId(0))
                .with_host(str_bytes("broker0"))
                .with_port(9092)
        });
        if let Some(error) = error {
            mock.on::<OffsetFetchRequest>(move |_, _| batched(&[("g", code(error), &[])]));
        }
        if error != Some(GroupAuthorizationFailed) {
            mock.on::<OffsetFetchRequest>(|_, _| batched(&[("g", 0, &[(0, 41, 0)])]));
        }
        tokio::select! {
            biased;
            result = &mut started => result.unwrap(),
            result = consumer.position("t", 0) => panic!("position already completed: {result:?}"),
        }
        let start = tokio::time::Instant::now();
        let result = consumer.committed(&[tp("t", 0)]).await;
        match error {
            None => {
                assert_eq!(result.unwrap()[&tp("t", 0)], Some(41.into()));
                assert_eq!(consumer.position("t", 0).await.unwrap(), 41);
                assert_eq!(mock.seen::<OffsetFetchRequest>().len(), 1);
            }
            Some(GroupAuthorizationFailed) => {
                assert_eq!(result.unwrap_err().code(), error);
                assert_eq!(mock.seen::<OffsetFetchRequest>().len(), 1);
            }
            Some(_) => {
                assert!(matches!(result, Err(Error::Timeout(_))), "{result:?}");
                assert_eq!(start.elapsed(), timeout);
                assert_eq!(consumer.position("t", 0).await.unwrap(), 41);
                assert_eq!(start.elapsed(), timeout);
                assert_eq!(mock.seen::<OffsetFetchRequest>().len(), 2);
            }
        }
        mock.done();
    }
}

/// Java: CommitRequestManagerTest.testOffsetFetchRequestTimeoutRequests
/// Java: CommitRequestManagerTest.testOffsetCommitSyncTimeoutNotReturnedOnPollAndFails
#[tokio::test(start_paused = true)]
async fn offset_retries_end_at_the_api_timeout() {
    use ResponseError::*;
    use kafka_client::consumer::GroupProtocol;

    for commit in [false, true] {
        let mock = Mock::new();
        let retry_backoff = Duration::from_secs(1);
        let client = mock.client_with(|config| {
            config.request_timeout = Duration::from_millis(500);
            config.default_api_timeout = Duration::from_millis(1500);
            config.retry_backoff = retry_backoff;
            config.retry_backoff_max = config.retry_backoff;
        });
        let config = ConsumerConfig {
            group_protocol: GroupProtocol::Consumer,
            enable_auto_commit: Some(false),
            ..ConsumerConfig::group("g")
        };
        let mut consumer = Consumer::new(client, config).unwrap();
        for _ in 0..2 {
            if commit {
                mock.on::<OffsetCommitRequest>(|_, _| {
                    commit_response(&[(0, code(RequestTimedOut))])
                });
            } else {
                mock.on::<OffsetFetchRequest>(|_, _| batched(&[("g", code(RequestTimedOut), &[])]));
            }
        }
        let start = tokio::time::Instant::now();
        let error = if commit {
            let offsets = BTreeMap::from([(tp("t", 0), 5.into())]);
            consumer.commit_offsets(offsets).await.unwrap_err()
        } else {
            consumer.committed(&[tp("t", 0)]).await.unwrap_err()
        };
        assert!(matches!(error, Error::Timeout(_)), "{error}");
        assert_eq!(start.elapsed(), Duration::from_millis(1500));
        // Run through the next retry and the mock broker's delivery timer on the paused clock.
        tokio::time::sleep(retry_backoff).await;
        assert_eq!(
            mock.seen::<OffsetFetchRequest>().len(),
            if commit { 0 } else { 2 }
        );
        assert_eq!(
            mock.seen::<OffsetCommitRequest>().len(),
            if commit { 2 } else { 0 }
        );
        assert_eq!(
            mock.seen::<FindCoordinatorRequest>().len(),
            if commit { 2 } else { 1 }
        );
        mock.done();
    }
}

fn commit_response(partitions: &[(i32, i16)]) -> OffsetCommitResponse {
    let partitions = partitions.iter().map(|&(p, error)| {
        OffsetCommitResponsePartition::default()
            .with_partition_index(p)
            .with_error_code(error)
    });
    let topic = OffsetCommitResponseTopic::default()
        .with_name(topic("t"))
        .with_partitions(partitions.collect());
    OffsetCommitResponse::default().with_topics(vec![topic])
}

async fn alter(admin: Admin) -> Option<ResponseError> {
    let offsets = [(tp("t", 0), OffsetAndMetadata::from(5))];
    match admin.alter_group_offsets("a", offsets).await {
        Ok(results) => outcomes(&results)[&tp("t", 0)],
        Err(e) => e.code(),
    }
}

/// Java: KafkaAdminClientTest.testAlterConsumerGroupOffsets,
/// Java: KafkaAdminClientTest.testAlterStreamsGroupOffsets,
/// Java: KafkaAdminClientTest.testStreamsOffsetCommitWithMultipleErrors,
/// Java: KafkaAdminClientTest.testOffsetCommitWithMultipleErrors,
/// Java: AlterConsumerGroupOffsetsHandlerTest.testBuildRequest,
/// Java: AlterConsumerGroupOffsetsHandlerTest.testHandleSuccessfulResponse,
/// Java: AlterConsumerGroupOffsetsHandlerTest.testHandleMultipleErrorsResponse
#[tokio::test(start_paused = true)]
async fn offsets_of_a_group_are_altered() {
    let mock = Mock::new();
    let large = ResponseError::OffsetMetadataTooLarge;
    mock.on::<OffsetCommitRequest>(move |_, request| {
        assert_eq!(request.group_id, id("a"));
        assert_eq!(request.generation_id_or_member_epoch, -1);
        let partition = &request.topics[0].partitions[0];
        assert_eq!(partition.committed_offset, 5);
        assert_eq!(partition.committed_leader_epoch, 3);
        assert_eq!(
            partition.committed_metadata,
            Some(StrBytes::from_static_str("m"))
        );
        commit_response(&[(0, 0), (1, code(large))])
    });
    let offset = OffsetAndMetadata {
        offset: 5,
        leader_epoch: Some(3),
        metadata: "m".to_string(),
    };
    let offsets = [(tp("t", 0), offset.clone()), (tp("t", 1), offset)];
    let admin = mock.admin();
    let results = admin.alter_group_offsets("a", offsets).await.unwrap();
    let results = outcomes(&results);
    assert_eq!(
        [results[&tp("t", 0)], results[&tp("t", 1)]],
        [None, Some(large)]
    );
    let negative = [(tp("t", 0), OffsetAndMetadata::from(-1))];
    assert!(admin.alter_group_offsets("a", negative).await.is_err());
    mock.done();
}

/// Java: KafkaAdminClientTest.testAlterConsumerGroupOffsetsRetriableErrors,
/// Java: KafkaAdminClientTest.testAlterConsumerGroupOffsetsNonRetriableErrors,
/// Java: KafkaAdminClientTest.testAlterStreamsGroupOffsetsRetriableErrors,
/// Java: KafkaAdminClientTest.testAlterStreamsGroupOffsetsNonRetriableErrors,
/// Java: AlterConsumerGroupOffsetsHandlerTest.testHandleRetriableResponse,
/// Java: AlterConsumerGroupOffsetsHandlerTest.testHandleErrorResponse
#[tokio::test(start_paused = true)]
async fn errors_of_altering_offsets() {
    use ResponseError::*;
    coordinator_errors::<OffsetCommitRequest>(
        |e| commit_response(&[(0, e)]),
        alter,
        &[
            GroupAuthorizationFailed,
            InvalidGroupId,
            InvalidCommitOffsetSize,
            UnknownMemberId,
            TopicAuthorizationFailed,
            UnknownTopicOrPartition,
        ],
    )
    .await;
    let got =
        after::<OffsetCommitRequest>(RebalanceInProgress, |e| commit_response(&[(0, e)]), alter)
            .await;
    assert_eq!(got, After::Again);
}

fn offsets_deleted(error: i16, partitions: &[(i32, i16)]) -> OffsetDeleteResponse {
    let partitions = partitions.iter().map(|&(p, error)| {
        OffsetDeleteResponsePartition::default()
            .with_partition_index(p)
            .with_error_code(error)
    });
    let topic = OffsetDeleteResponseTopic::default()
        .with_name(topic("t"))
        .with_partitions(partitions.collect());
    OffsetDeleteResponse::default()
        .with_error_code(error)
        .with_topics(vec![topic])
}

async fn delete_offsets(admin: Admin) -> Option<ResponseError> {
    match admin.delete_group_offsets("a", [tp("t", 0)]).await {
        Ok(results) => outcomes(&results)[&tp("t", 0)],
        Err(e) => e.code(),
    }
}

/// Java: KafkaAdminClientTest.testDeleteConsumerGroupOffsets,
/// Java: KafkaAdminClientTest.testDeleteStreamsGroupOffsets,
/// Java: DeleteConsumerGroupOffsetsHandlerTest.testBuildRequest,
/// Java: DeleteConsumerGroupOffsetsHandlerTest.testSuccessfulHandleResponse,
/// Java: DeleteConsumerGroupOffsetsHandlerTest.testFailedHandleResponseWithPartitionError
#[tokio::test(start_paused = true)]
async fn offsets_of_a_group_are_deleted() {
    let mock = Mock::new();
    let subscribed = ResponseError::GroupSubscribedToTopic;
    mock.on::<OffsetDeleteRequest>(move |_, request| {
        assert_eq!(request.group_id, id("a"));
        assert_eq!(request.topics[0].partitions.len(), 3);
        offsets_deleted(0, &[(0, 0), (1, code(subscribed))])
    });
    let partitions = [tp("t", 0), tp("t", 1), tp("t", 2)];
    let results = mock.admin().delete_group_offsets("a", partitions).await;
    let results = outcomes(&results.unwrap());
    assert_eq!(results[&tp("t", 0)], None);
    assert_eq!(results[&tp("t", 1)], Some(subscribed));
    assert_eq!(
        results[&tp("t", 2)],
        Some(ResponseError::UnknownServerError)
    );
    mock.done();
}

/// Java: DeleteConsumerGroupOffsetsHandlerTest.testFailedHandleResponseWithGroupError,
/// Java: DeleteConsumerGroupOffsetsHandlerTest.testRetriableHandleResponse,
/// Java: DeleteConsumerGroupOffsetsHandlerTest.testUnmappedHandleResponse,
/// Java: KafkaAdminClientTest.testDeleteConsumerGroupOffsetsRetriableErrors,
/// Java: KafkaAdminClientTest.testDeleteConsumerGroupOffsetsNonRetriableErrors,
/// Java: KafkaAdminClientTest.testDeleteStreamsGroupOffsetsRetriableErrors,
/// Java: KafkaAdminClientTest.testDeleteStreamsGroupOffsetsNonRetriableErrors
#[tokio::test(start_paused = true)]
async fn errors_of_deleting_offsets() {
    use ResponseError::*;
    coordinator_errors::<OffsetDeleteRequest>(
        |e| offsets_deleted(e, &[(0, 0)]),
        delete_offsets,
        &[
            GroupAuthorizationFailed,
            GroupIdNotFound,
            InvalidGroupId,
            NonEmptyGroup,
        ],
    )
    .await;
}

fn left(error: i16, members: &[(&str, i16)]) -> LeaveGroupResponse {
    let members = members.iter().map(|&(instance, error)| {
        MemberResponse::default()
            .with_group_instance_id(Some(str_bytes(instance)))
            .with_error_code(error)
    });
    LeaveGroupResponse::default()
        .with_error_code(error)
        .with_members(members.collect())
}

/// Java: KafkaAdminClientTest.testRemoveMembersFromGroup,
/// Java: KafkaAdminClientTest.testRemoveMembersFromGroupReason,
/// Java: KafkaAdminClientTest.testRemoveMembersFromGroupDefaultReason,
/// Java: KafkaAdminClientTest.testRemoveMembersFromGroupTruncatesReason,
/// Java: RemoveMembersFromConsumerGroupHandlerTest.testBuildRequest,
/// Java: RemoveMembersFromConsumerGroupHandlerTest.testSuccessfulHandleResponse,
/// Java: RemoveMembersFromConsumerGroupHandlerTest.testFailedHandleResponseInMemberLevel
#[tokio::test(start_paused = true)]
async fn members_are_removed_with_a_reason() {
    let mock = Mock::new();
    let unknown = ResponseError::UnknownMemberId;
    let long = "r".repeat(300);
    for reason in [None, Some(""), Some("upgrade"), Some(long.as_str())] {
        let expected = match reason {
            None | Some("") => "member was removed by an admin".to_string(),
            Some(r) => r.chars().take(255).collect(),
        };
        mock.on::<LeaveGroupRequest>(move |_, request| {
            let members = &request.members;
            assert_eq!(members[0].group_instance_id, Some(str_bytes("one")));
            assert_eq!(members[0].reason, Some(str_bytes(&expected)));
            left(0, &[("one", 0), ("two", code(unknown))])
        });
        let admin = mock.admin();
        let results = admin.remove_members_with("g", ["one", "two"], reason).await;
        let results = outcomes(&results.unwrap());
        assert_eq!(results["one"], None);
        assert_eq!(results["two"], Some(unknown));
    }
    mock.done();
}

/// Java: KafkaAdminClientTest.testRemoveMembersFromGroupNonRetriableErrors,
/// Java: KafkaAdminClientTest.testRemoveMembersFromGroupRetriableErrors,
/// Java: RemoveMembersFromConsumerGroupHandlerTest.testFailedHandleResponse,
/// Java: RemoveMembersFromConsumerGroupHandlerTest.testRetriableHandleResponse,
/// Java: RemoveMembersFromConsumerGroupHandlerTest.testUnmappedHandleResponse
#[tokio::test(start_paused = true)]
async fn errors_of_removing_members() {
    coordinator_errors::<LeaveGroupRequest>(
        |e| left(e, &[("one", 0)]),
        async |a| match a.remove_members("a", ["one"]).await {
            Ok(results) => outcomes(&results)["one"],
            Err(e) => e.code(),
        },
        &[
            ResponseError::GroupAuthorizationFailed,
            ResponseError::UnknownServerError,
        ],
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn removing_all_members_asks_who_they_are() {
    let mock = Mock::new();
    mock.on::<ConsumerGroupDescribeRequest>(|_, _| {
        new_protocol("g", code(ResponseError::GroupIdNotFound))
    });
    mock.on::<DescribeGroupsRequest>(|_, _| classic("g", 0, "consumer"));
    mock.on::<LeaveGroupRequest>(|_, request| {
        let ids: Vec<_> = request
            .members
            .iter()
            .map(|m| m.group_instance_id.as_ref().unwrap().to_string())
            .collect();
        assert_eq!(ids, ["instance0", "instance1"]);
        left(0, &[("instance0", 0), ("instance1", 0)])
    });
    let results = mock.admin().remove_all_members("g", None).await.unwrap();
    assert_eq!(results.len(), 2);
    assert!(results.values().all(Result::is_ok));
    mock.done();
}

/// Java: KafkaAdminClientTest.testDescribeMultipleConsumerGroups,
/// Java: KafkaAdminClientTest.testDescribeMultipleClassicGroups,
/// Java: KafkaAdminClientTest.testDescribeConsumerGroupsWithAuthorizedOperationsOmitted,
/// Java: KafkaAdminClientTest.testDescribeGroupsWithBothUnsupportedApis
#[tokio::test(start_paused = true)]
async fn several_groups_are_described_with_one_request() {
    let mock = Mock::new();
    mock.without::<ConsumerGroupDescribeRequest>();
    for _ in 0..2 {
        mock.on::<DescribeGroupsRequest>(|_, request| {
            assert_eq!(request.groups, [id("a"), id("b")]);
            let mut response = classic("a", 0, "consumer");
            response.groups.extend(classic("b", 0, "consumer").groups);
            for group in &mut response.groups {
                group.authorized_operations = i32::MIN;
            }
            response
        });
    }
    let admin = mock.admin();
    let results = admin.describe_consumer_groups(["a", "b"]).await.unwrap();
    assert_eq!(results.len(), 2);
    let a = results["a"].as_ref().unwrap();
    assert_eq!(a.authorized_operations, None);
    let results = admin.describe_classic_groups(["a", "b"]).await.unwrap();
    assert!(results.values().all(Result::is_ok), "{results:?}");

    mock.without::<DescribeGroupsRequest>();
    let results = mock.admin().describe_consumer_groups(["a"]).await.unwrap();
    assert!(
        matches!(
            results["a"],
            Err(kafka_client::Error::UnsupportedVersion(_))
        ),
        "{results:?}"
    );
    mock.done();
}
