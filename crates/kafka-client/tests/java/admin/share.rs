use std::collections::{BTreeMap, BTreeSet};

use kafka_client::OffsetAndMetadata;
use kafka_client::admin::{Admin, GroupState, GroupType, ListGroupsOptions};
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::alter_share_group_offsets_response::{
    AlterShareGroupOffsetsResponsePartition, AlterShareGroupOffsetsResponseTopic,
};
use kafka_protocol::messages::delete_share_group_offsets_response::DeleteShareGroupOffsetsResponseTopic;
use kafka_protocol::messages::describe_share_group_offsets_response::{
    DescribeShareGroupOffsetsResponseGroup, DescribeShareGroupOffsetsResponsePartition,
    DescribeShareGroupOffsetsResponseTopic,
};
use kafka_protocol::messages::list_groups_response::ListedGroup;
use kafka_protocol::messages::share_group_describe_response as share;
use kafka_protocol::messages::streams_group_describe_response as streams;
use kafka_protocol::messages::{
    AlterShareGroupOffsetsRequest, AlterShareGroupOffsetsResponse, DeleteShareGroupOffsetsRequest,
    DeleteShareGroupOffsetsResponse, DescribeShareGroupOffsetsRequest,
    DescribeShareGroupOffsetsResponse, GroupId, ListGroupsRequest, ListGroupsResponse,
    ShareGroupDescribeRequest, ShareGroupDescribeResponse, StreamsGroupDescribeRequest,
    StreamsGroupDescribeResponse,
};

use super::groups::{After, after};
use super::mock::Mock;
use super::{code, outcomes, str_bytes, topic, tp};

fn id(group: &str) -> GroupId {
    GroupId(str_bytes(group))
}

fn share_group(group: &str, error: i16) -> ShareGroupDescribeResponse {
    let partitions = share::TopicPartitions::default()
        .with_topic_name(topic("t"))
        .with_partitions(vec![0, 2]);
    let member = share::Member::default()
        .with_member_id(str_bytes("m"))
        .with_member_epoch(4)
        .with_assignment(share::Assignment::default().with_topic_partitions(vec![partitions]));
    let group = share::DescribedGroup::default()
        .with_group_id(id(group))
        .with_error_code(error)
        .with_group_state(str_bytes("Stable"))
        .with_group_epoch(3)
        .with_assignment_epoch(2)
        .with_authorized_operations(i32::MIN)
        .with_members(vec![member]);
    ShareGroupDescribeResponse::default().with_groups(vec![group])
}

/// Java: KafkaAdminClientTest.testDescribeShareGroups,
/// Java: KafkaAdminClientTest.testDescribeShareGroupsWithAuthorizedOperationsOmitted,
/// Java: KafkaAdminClientTest.testDescribeShareGroupsGroupIdNotFound,
/// Java: KafkaAdminClientTest.testDescribeMultipleShareGroups
#[tokio::test(start_paused = true)]
async fn share_groups_are_described() {
    let mock = Mock::new();
    mock.on::<ShareGroupDescribeRequest>(|_, request| {
        assert_eq!(request.group_ids, [id("a"), id("b")]);
        let mut response = share_group("a", 0);
        let unknown = share_group("b", code(ResponseError::GroupIdNotFound));
        response.groups.extend(unknown.groups);
        response
    });
    let results = mock
        .admin()
        .describe_share_groups(["a", "b"])
        .await
        .unwrap();
    let group = results["a"].as_ref().unwrap();
    assert_eq!(group.state, GroupState::Stable);
    assert_eq!((group.group_epoch, group.target_assignment_epoch), (3, 2));
    assert_eq!(group.authorized_operations, None);
    let assigned = BTreeSet::from([tp("t", 0), tp("t", 2)]);
    assert_eq!(group.members[0].assignment, assigned);
    assert_eq!(
        outcomes(&results)["b"],
        Some(ResponseError::GroupIdNotFound)
    );
    use ResponseError::*;
    for (error, expected) in [
        (NotCoordinator, After::LookedUpAgain),
        (CoordinatorNotAvailable, After::LookedUpAgain),
        (CoordinatorLoadInProgress, After::Again),
        (GroupAuthorizationFailed, After::Fails),
        (TopicAuthorizationFailed, After::Fails),
    ] {
        let run = async |a: Admin| outcomes(&a.describe_share_groups(["a"]).await.unwrap())["a"];
        let answer = |e| share_group("a", e);
        let got = after::<ShareGroupDescribeRequest>(error, answer, run).await;
        assert_eq!(got, expected, "{error:?}");
    }
    mock.done();
}

fn streams_group(group: &str, error: i16) -> StreamsGroupDescribeResponse {
    let changelog = streams::TopicInfo::default()
        .with_name(topic("changelog"))
        .with_partitions(2)
        .with_replication_factor(3);
    let subtopology = streams::Subtopology::default()
        .with_subtopology_id(str_bytes("0"))
        .with_source_topics(vec![topic("in")])
        .with_state_changelog_topics(vec![changelog]);
    let tasks = streams::TaskIds::default()
        .with_subtopology_id(str_bytes("0"))
        .with_partitions(vec![0, 1]);
    let member = streams::Member::default()
        .with_member_id(str_bytes("m"))
        .with_process_id(str_bytes("p"))
        .with_assignment(streams::Assignment::default().with_active_tasks(vec![tasks]));
    let group = streams::DescribedGroup::default()
        .with_group_id(id(group))
        .with_error_code(error)
        .with_group_state(str_bytes("NotReady"))
        .with_group_epoch(3)
        .with_assignment_epoch(2)
        .with_topology(Some(
            streams::Topology::default()
                .with_epoch(1)
                .with_subtopologies(Some(vec![subtopology])),
        ))
        .with_members(vec![member]);
    StreamsGroupDescribeResponse::default().with_groups(vec![group])
}

/// Java: KafkaAdminClientTest.testDescribeStreamsGroups,
/// Java: KafkaAdminClientTest.testDescribeStreamsGroupsWithAuthorizedOperationsOmitted,
/// Java: KafkaAdminClientTest.testDescribeMultipleStreamsGroups
#[tokio::test(start_paused = true)]
async fn streams_groups_are_described() {
    let mock = Mock::new();
    mock.on::<StreamsGroupDescribeRequest>(|_, request| {
        assert_eq!(request.group_ids, [id("a"), id("b")]);
        let mut response = streams_group("a", 0);
        let unknown = streams_group("b", code(ResponseError::GroupIdNotFound));
        response.groups.extend(unknown.groups);
        response
    });
    let results = mock.admin().describe_streams_groups(["a", "b"]).await;
    let results = results.unwrap();
    let group = results["a"].as_ref().unwrap();
    assert_eq!(group.state, GroupState::NotReady);
    assert_eq!(group.topology_epoch, 1);
    assert_eq!(group.subtopologies[0].source_topics, ["in"]);
    let changelog = &group.subtopologies[0].state_changelog_topics["changelog"];
    assert_eq!((changelog.partitions, changelog.replication_factor), (2, 3));
    let active = BTreeMap::from([("0".to_string(), vec![0, 1])]);
    assert_eq!(group.members[0].assignment.active, active);
    // As in Java, a group that there is not is a dead one.
    let unknown = results["b"].as_ref().unwrap();
    assert_eq!((unknown.state, unknown.group_epoch), (GroupState::Dead, -1));
    mock.done();
}

/// Java: KafkaAdminClientTest.testListShareGroups, KafkaAdminClientTest.testListStreamsGroups
#[tokio::test(start_paused = true)]
async fn share_and_streams_groups_are_listed_by_their_type() {
    let mock = Mock::new();
    mock.state().brokers = BTreeSet::from([0]);
    for kind in [GroupType::Share, GroupType::Streams] {
        mock.on::<ListGroupsRequest>(move |_, request| {
            assert_eq!(request.types_filter, [str_bytes(kind.as_str())]);
            let group = ListedGroup::default()
                .with_group_id(id("g"))
                .with_group_type(str_bytes(kind.as_str()));
            ListGroupsResponse::default().with_groups(vec![group])
        });
        let options = ListGroupsOptions {
            types: BTreeSet::from([kind]),
            ..Default::default()
        };
        let results = mock.admin().list_groups_with(options).await.unwrap();
        assert_eq!(results[&0].as_ref().unwrap()[0].group_type, Some(kind));
    }
    mock.done();
}

fn share_offsets(groups: &[(&str, i16)]) -> DescribeShareGroupOffsetsResponse {
    let groups = groups.iter().map(|&(group, error)| {
        let partition = |p: i32, offset: i64, error: i16| {
            DescribeShareGroupOffsetsResponsePartition::default()
                .with_partition_index(p)
                .with_start_offset(offset)
                .with_leader_epoch(-1)
                .with_error_code(error)
        };
        let denied = ResponseError::TopicAuthorizationFailed.code();
        let topic = DescribeShareGroupOffsetsResponseTopic::default()
            .with_topic_name(topic("t"))
            .with_partitions(vec![
                partition(0, 10, 0),
                partition(1, -1, 0),
                partition(2, 3, denied),
            ]);
        DescribeShareGroupOffsetsResponseGroup::default()
            .with_group_id(id(group))
            .with_error_code(error)
            .with_topics(vec![topic])
    });
    DescribeShareGroupOffsetsResponse::default().with_groups(groups.collect())
}

/// Java: KafkaAdminClientTest.testListShareGroupOffsets,
/// Java: KafkaAdminClientTest.testListShareGroupOffsetsMultipleGroups,
/// Java: KafkaAdminClientTest.testListShareGroupOffsetsWithErrorInOnePartition
#[tokio::test(start_paused = true)]
async fn offsets_of_share_groups_are_listed() {
    let mock = Mock::new();
    mock.on::<DescribeShareGroupOffsetsRequest>(|_, request| {
        assert_eq!(request.groups.len(), 2);
        assert_eq!(request.groups[0].topics, None);
        share_offsets(&[
            ("a", 0),
            ("b", ResponseError::GroupAuthorizationFailed.code()),
        ])
    });
    let groups = [("a", None), ("b", Some(vec![tp("t", 0)]))];
    let results = mock.admin().list_share_group_offsets(groups).await.unwrap();
    let offsets = BTreeMap::from([
        (tp("t", 0), Some(OffsetAndMetadata::from(10))),
        (tp("t", 1), None),
    ]);
    assert_eq!(*results["a"].as_ref().unwrap(), offsets);
    let denied = Some(ResponseError::GroupAuthorizationFailed);
    assert_eq!(outcomes(&results)["b"], denied);
    mock.done();
}

fn altered(error: i16, partition_error: i16) -> AlterShareGroupOffsetsResponse {
    let partition = AlterShareGroupOffsetsResponsePartition::default()
        .with_partition_index(0)
        .with_error_code(partition_error);
    let topic = AlterShareGroupOffsetsResponseTopic::default()
        .with_topic_name(topic("t"))
        .with_partitions(vec![partition]);
    AlterShareGroupOffsetsResponse::default()
        .with_error_code(error)
        .with_responses(vec![topic])
}

async fn alter(admin: Admin) -> Option<ResponseError> {
    match admin
        .alter_share_group_offsets("a", [(tp("t", 0), 5)])
        .await
    {
        Ok(results) => outcomes(&results)[&tp("t", 0)],
        Err(e) => e.code(),
    }
}

/// Java: KafkaAdminClientTest.testAlterShareGroupOffsets,
/// Java: KafkaAdminClientTest.testAlterShareGroupOffsetsWithErrorInOnePartition
#[tokio::test(start_paused = true)]
async fn offsets_of_a_share_group_are_altered() {
    let mock = Mock::new();
    mock.on::<AlterShareGroupOffsetsRequest>(|_, request| {
        assert_eq!(request.group_id, id("a"));
        assert_eq!(request.topics[0].partitions[0].start_offset, 5);
        altered(0, 0)
    });
    let results = mock
        .admin()
        .alter_share_group_offsets("a", [(tp("t", 0), 5), (tp("t", 1), 5)])
        .await;
    let results = outcomes(&results.unwrap());
    assert_eq!(results[&tp("t", 0)], None);
    assert_eq!(
        results[&tp("t", 1)],
        Some(ResponseError::UnknownServerError)
    );
    use ResponseError::*;
    for (error, expected) in [
        (NotCoordinator, After::LookedUpAgain),
        (RebalanceInProgress, After::Again),
        (NonEmptyGroup, After::Fails),
    ] {
        let answer = |e| altered(0, e);
        let got = after::<AlterShareGroupOffsetsRequest>(error, answer, alter).await;
        assert_eq!(got, expected, "{error:?}");
        // An error of the whole response counts as well.
        let answer = |e| altered(e, 0);
        if expected != After::Again {
            let got = after::<AlterShareGroupOffsetsRequest>(error, answer, alter).await;
            assert_eq!(got, expected, "{error:?}");
        }
    }
    mock.done();
}

fn offsets_deleted(error: i16) -> DeleteShareGroupOffsetsResponse {
    let topic = DeleteShareGroupOffsetsResponseTopic::default()
        .with_topic_name(topic("b"))
        .with_error_code(ResponseError::UnknownTopicOrPartition.code());
    DeleteShareGroupOffsetsResponse::default()
        .with_error_code(error)
        .with_responses(vec![topic])
}

/// Java: KafkaAdminClientTest.testDeleteShareGroupOffsets,
/// Java: KafkaAdminClientTest.testDeleteShareGroupOffsetsWithErrorInGroup,
/// Java: KafkaAdminClientTest.testDeleteShareGroupOffsetsWithErrorInOneTopic,
/// Java: KafkaAdminClientTest.testDeleteShareGroupOffsetsWithPartitionNotPresentInResult
#[tokio::test(start_paused = true)]
async fn offsets_of_a_share_group_are_deleted() {
    let mock = Mock::new();
    mock.on::<DeleteShareGroupOffsetsRequest>(|_, request| {
        assert_eq!(request.topics.len(), 2);
        offsets_deleted(0)
    });
    let admin = mock.admin();
    let results = admin.delete_share_group_offsets("g", ["a", "b"]).await;
    let results = outcomes(&results.unwrap());
    assert_eq!(results["a"], None);
    assert_eq!(results["b"], Some(ResponseError::UnknownTopicOrPartition));
    let denied = ResponseError::GroupAuthorizationFailed;
    mock.on::<DeleteShareGroupOffsetsRequest>(move |_, _| offsets_deleted(denied.code()));
    let error = admin.delete_share_group_offsets("g", ["a"]).await;
    assert_eq!(error.unwrap_err().code(), Some(denied));
    mock.done();
}

/// Java: KafkaAdminClientTest.testListShareGroupOffsetsEmpty,
/// Java: KafkaAdminClientTest.testDeleteShareGroupOffsetsEmpty,
/// Java: KafkaAdminClientTest.testListShareGroupOffsetsOptionsWithBatchedApi,
/// Java: KafkaAdminClientTest.testDeleteShareGroupOffsetsOptionsWithBatchedApi
#[tokio::test(start_paused = true)]
async fn nothing_in_a_share_group_is_an_empty_result() {
    let mock = Mock::new();
    mock.on::<DescribeShareGroupOffsetsRequest>(|_, request| {
        assert_eq!(request.groups.len(), 1);
        assert_eq!(request.groups[0].topics, None);
        let group = DescribeShareGroupOffsetsResponseGroup::default().with_group_id(id("g"));
        DescribeShareGroupOffsetsResponse::default().with_groups(vec![group])
    });
    mock.on::<DeleteShareGroupOffsetsRequest>(|_, request| {
        assert!(request.topics.is_empty());
        DeleteShareGroupOffsetsResponse::default()
    });
    let admin = mock.admin();
    let results = admin.list_share_group_offsets([("g", None)]).await.unwrap();
    assert!(results["g"].as_ref().unwrap().is_empty());
    let none: [&str; 0] = [];
    let results = admin.delete_share_group_offsets("g", none).await.unwrap();
    assert!(results.is_empty());
    mock.done();
}
