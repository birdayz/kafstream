use std::sync::Arc;

use kafka_client::Client;
use kafka_client::client::{Coordinator, Lane};
use kafka_client::conn::Conn;
use kafka_protocol::error::ResponseError as E;
use kafka_protocol::messages::{
    ApiVersionsRequest, ConsumerGroupDescribeRequest, ConsumerGroupHeartbeatRequest,
    ConsumerGroupHeartbeatResponse, GroupId, ListGroupsRequest, TopicName,
    consumer_group_heartbeat_request::TopicPartitions,
};
use kafka_protocol::protocol::StrBytes;

use kafka_protocol::messages::{
    OffsetCommitRequest, OffsetFetchRequest,
    offset_commit_request::{OffsetCommitRequestPartition, OffsetCommitRequestTopic},
    offset_fetch_request::{OffsetFetchRequestGroup, OffsetFetchRequestTopics},
};

use super::{Env, named_topic};

fn text(value: &str) -> StrBytes {
    StrBytes::from_string(value.to_string())
}

async fn group_connection(client: &Client, group: &str) -> Arc<Conn> {
    // The first request on a fresh broker can arrive while __consumer_offsets
    // is still loading. Probe with a read that cannot create a member.
    let describe =
        ConsumerGroupDescribeRequest::default().with_group_ids(vec![GroupId(text(group))]);
    client
        .coordinator_request(
            (Coordinator::Group, group),
            "ConsumerGroupDescribe",
            &describe,
            1,
            |r| {
                let error = r.groups[0].error_code;
                if [
                    E::NotCoordinator,
                    E::CoordinatorNotAvailable,
                    E::CoordinatorLoadInProgress,
                ]
                .iter()
                .any(|e| e.code() == error)
                {
                    error
                } else {
                    0
                }
            },
        )
        .await
        .unwrap();
    let broker = client.coordinator(Coordinator::Group, group).await.unwrap();
    client.conn(broker, Lane::Group).await.unwrap()
}

fn assignment(beat: &ConsumerGroupHeartbeatResponse) -> Vec<i32> {
    beat.assignment
        .as_ref()
        .expect("assignment")
        .topic_partitions
        .iter()
        .flat_map(|t| t.partitions.iter().copied())
        .collect()
}

/// Apache Kafka broker: CurrentAssignmentBuilderTest.testStableToUnreleasedPartitions, CurrentAssignmentBuilderTest.testUnreleasedPartitionsToStableWithNewPartitions.
pub async fn consumer_groups_revoke_before_new_ownership(env: &Env) {
    let c = env.client().await;
    let topic = env.unique("modern-topic");
    c.create_topic(&topic, 4, 1, &[]).await.unwrap();
    let bootstrap = c.any_conn().await.unwrap();
    let versions = ApiVersionsRequest::default()
        .with_client_software_name(text("conformance"))
        .with_client_software_version(text("1"));
    let versions = bootstrap.send(&versions, 3).unwrap().recv().await.unwrap();
    assert!(
        versions
            .finalized_features
            .iter()
            .any(|f| f.name.as_str() == "group.version" && f.max_version_level == 1)
    );
    let topic_id = named_topic(&bootstrap, &topic, 10).await.topic_id;
    let group = env.unique("modern-group");
    let conn = group_connection(&c, &group).await;
    let request = |member, epoch| {
        ConsumerGroupHeartbeatRequest::default()
            .with_group_id(GroupId(text(&group)))
            .with_member_id(text(member))
            .with_member_epoch(epoch)
    };
    let join = |member| {
        request(member, 0)
            .with_rebalance_timeout_ms(60_000)
            .with_server_assignor(Some(text("range")))
            .with_subscribed_topic_names(Some(vec![TopicName(text(&topic))]))
            .with_topic_partitions(Some(Vec::new()))
    };
    let with_owned = |r: ConsumerGroupHeartbeatRequest, owned| {
        r.with_topic_partitions(Some(vec![
            TopicPartitions::default()
                .with_topic_id(topic_id)
                .with_partitions(owned),
        ]))
    };
    let beat =
        async |r: ConsumerGroupHeartbeatRequest| conn.send(&r, 1).unwrap().recv().await.unwrap();

    let a = beat(join("a")).await;
    assert_eq!(a.error_code, 0, "{a:?}");
    assert_eq!(a.heartbeat_interval_ms, 5000);
    assert_eq!(assignment(&a), [0, 1, 2, 3]);
    let list = ListGroupsRequest::default().with_types_filter(vec![text("cOnSuMeR")]);
    let listed = conn.send(&list, 5).unwrap().recv().await.unwrap();
    let listed = listed
        .groups
        .iter()
        .find(|g| g.group_id.0.as_str() == group)
        .unwrap();
    assert_eq!(listed.group_type.as_str(), "consumer");
    let b = beat(join("b")).await;
    assert_eq!(b.error_code, 0, "{b:?}");
    assert!(assignment(&b).is_empty());

    let revoke = beat(with_owned(request("a", a.member_epoch), vec![0, 1, 2, 3])).await;
    assert_eq!(revoke.error_code, 0, "{revoke:?}");
    assert_eq!(revoke.member_epoch, a.member_epoch);
    assert_eq!(assignment(&revoke), [0, 1]);
    let no_ack = beat(request("a", revoke.member_epoch)).await;
    assert_eq!(no_ack.member_epoch, revoke.member_epoch);
    let waiting = beat(request("b", b.member_epoch)).await;
    assert_eq!(waiting.error_code, 0, "{waiting:?}");
    assert!(waiting.assignment.is_none());

    let ack = beat(with_owned(request("a", revoke.member_epoch), vec![0, 1])).await;
    assert_eq!(ack.error_code, 0, "{ack:?}");
    assert!(ack.member_epoch > revoke.member_epoch);
    // The member already acknowledged its epoch while waiting. A delayed copy of
    // its initial join must not take the new assignment instead of this heartbeat.
    assert_eq!(
        beat(join("b")).await.error_code,
        E::FencedMemberEpoch.code()
    );
    let finished = beat(request("b", waiting.member_epoch)).await;
    assert_eq!(finished.error_code, 0, "{finished:?}");
    assert_eq!(assignment(&finished), [2, 3]);
    // If that request was delayed after a disconnect, nobody got its answer.
    // A delta does not repeat it, but a full heartbeat recovers the assignment.
    let delta = beat(request("b", finished.member_epoch)).await;
    assert_eq!(delta.error_code, 0, "{delta:?}");
    assert!(delta.assignment.is_none());
    let full = beat(join("b").with_member_epoch(finished.member_epoch)).await;
    assert_eq!(full.error_code, 0, "{full:?}");
    assert_eq!(assignment(&full), [2, 3]);
    assert_eq!(
        beat(request("a", revoke.member_epoch)).await.error_code,
        E::FencedMemberEpoch.code()
    );
    assert_eq!(
        beat(with_owned(request("a", revoke.member_epoch), vec![0, 1]))
            .await
            .error_code,
        0
    );
    // Apache Kafka broker: OffsetMetadataManagerTest.testConsumerGroupOffsetCommitWithStaleMemberEpoch,
    // OffsetMetadataManagerTest.testConsumerGroupOffsetFetchWithStaleMemberEpoch.
    let commit = async |epoch, version| {
        let req = OffsetCommitRequest::default()
            .with_group_id(GroupId(text(&group)))
            .with_member_id(text("a"))
            .with_generation_id_or_member_epoch(epoch)
            .with_topics(vec![
                OffsetCommitRequestTopic::default()
                    .with_name(TopicName(text(&topic)))
                    .with_partitions(vec![
                        OffsetCommitRequestPartition::default()
                            .with_partition_index(0)
                            .with_committed_offset(7),
                    ]),
            ]);
        conn.send(&req, version)
            .unwrap()
            .recv()
            .await
            .unwrap()
            .topics[0]
            .partitions[0]
            .error_code
    };
    assert_eq!(
        commit(ack.member_epoch, 8).await,
        E::UnsupportedVersion.code()
    );
    assert_eq!(
        commit(revoke.member_epoch, 9).await,
        E::StaleMemberEpoch.code()
    );
    assert_eq!(commit(ack.member_epoch, 9).await, 0);
    let fetch = async |epoch| {
        let req = OffsetFetchRequest::default().with_groups(vec![
            OffsetFetchRequestGroup::default()
                .with_group_id(GroupId(text(&group)))
                .with_member_id(Some(text("a")))
                .with_member_epoch(epoch)
                .with_topics(Some(vec![
                    OffsetFetchRequestTopics::default()
                        .with_name(TopicName(text(&topic)))
                        .with_partition_indexes(vec![0]),
                ])),
        ]);
        conn.send(&req, 9)
            .unwrap()
            .recv()
            .await
            .unwrap()
            .groups
            .remove(0)
    };
    assert_eq!(
        fetch(revoke.member_epoch).await.error_code,
        E::StaleMemberEpoch.code()
    );
    assert_eq!(
        fetch(ack.member_epoch).await.topics[0].partitions[0].committed_offset,
        7
    );

    let groups =
        ConsumerGroupDescribeRequest::default().with_group_ids(vec![GroupId(text(&group))]);
    let described = conn
        .send(&groups, 1)
        .unwrap()
        .recv()
        .await
        .unwrap()
        .groups
        .remove(0);
    assert_eq!(described.error_code, 0, "{described:?}");
    assert_eq!(described.group_state.as_str(), "Stable");
    assert_eq!(described.assignor_name.as_str(), "range");
    assert_eq!(described.group_epoch, described.assignment_epoch);
    assert_eq!(described.members.len(), 2);
    assert!(described.members.iter().all(|m| m.member_type == 1));
}

/// Apache Kafka broker: GroupMetadataManagerTest.testStaticMemberGetsBackAssignmentUponRejoin,
/// GroupMetadataManagerTest.testNoGroupEpochBumpWhenStaticMemberTemporarilyLeaves.
pub async fn consumer_static_members_can_pause_and_resume(env: &Env) {
    let c = env.client().await;
    let topic = env.unique("modern-static-topic");
    c.create_topic(&topic, 2, 1, &[]).await.unwrap();
    c.create_topic(&format!("{topic}-other"), 2, 1, &[])
        .await
        .unwrap();
    let group = env.unique("modern-static-group");
    let conn = group_connection(&c, &group).await;
    let request = |id, epoch| {
        ConsumerGroupHeartbeatRequest::default()
            .with_group_id(GroupId(text(&group)))
            .with_member_id(text(id))
            .with_member_epoch(epoch)
            .with_instance_id(Some(text("the-instance")))
    };
    let join = |id, pattern: &str| {
        request(id, 0)
            .with_rebalance_timeout_ms(60_000)
            .with_subscribed_topic_regex(Some(text(pattern)))
            .with_topic_partitions(Some(Vec::new()))
    };
    let beat =
        async |r: ConsumerGroupHeartbeatRequest| conn.send(&r, 1).unwrap().recv().await.unwrap();
    assert_eq!(
        beat(join("first", "[")).await.error_code,
        E::InvalidRegularExpression.code()
    );
    let joined = beat(join("first", &topic)).await;
    assert_eq!(joined.error_code, 0, "{joined:?}");
    let mut epoch = joined.member_epoch;
    let mut found = assignment(&joined);
    tokio::time::timeout(std::time::Duration::from_secs(8), async {
        while found.is_empty() {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            let response = beat(request("first", epoch)).await;
            assert_eq!(response.error_code, 0, "{response:?}");
            epoch = response.member_epoch;
            if response.assignment.is_some() {
                found = assignment(&response);
            }
        }
    })
    .await
    .expect("pattern resolves");
    assert_eq!(found, [0, 1]);
    assert_eq!(
        beat(join("new", &topic)).await.error_code,
        E::UnreleasedInstanceId.code()
    );
    assert_eq!(
        beat(request("new", epoch)).await.error_code,
        E::FencedInstanceId.code()
    );
    let parked = beat(request("first", -2)).await;
    assert_eq!((parked.error_code, parked.member_epoch), (0, -2));
    let delayed =
        beat(request("first", joined.member_epoch).with_topic_partitions(Some(Vec::new()))).await;
    assert_eq!(delayed.error_code, E::FencedMemberEpoch.code());
    let resumed = beat(join("new", &topic)).await;
    assert_eq!((resumed.error_code, resumed.member_epoch), (0, epoch));
    assert_eq!(assignment(&resumed), [0, 1]);
}

/// Apache Kafka broker: GroupMetadataManagerTest.testConsumerGroupHeartbeatWithCustomAssignorClassicGroup (no custom data).
pub async fn consumer_group_migration_keeps_offsets(env: &Env) {
    use kafka_client::assignor::{Assignment, Subscription};
    use kafka_protocol::messages::{
        HeartbeatRequest, JoinGroupRequest, SyncGroupRequest,
        join_group_request::JoinGroupRequestProtocol,
        sync_group_request::SyncGroupRequestAssignment,
    };
    let c = env.client().await;
    let topic = env.unique("migrating-topic");
    c.create_topic(&topic, 4, 1, &[]).await.unwrap();
    let group = env.unique("migrating-group");
    let group_id = GroupId(text(&group));
    let conn = group_connection(&c, &group).await;
    let subscription = Subscription {
        topics: vec![topic.clone()],
        ..Default::default()
    }
    .encode()
    .unwrap();
    let join = |member| {
        JoinGroupRequest::default()
            .with_group_id(group_id.clone())
            .with_member_id(member)
            .with_session_timeout_ms(60_000)
            .with_rebalance_timeout_ms(60_000)
            .with_protocol_type(text("consumer"))
            .with_protocols(vec![
                JoinGroupRequestProtocol::default()
                    .with_name(text("range"))
                    .with_metadata(subscription.clone()),
            ])
    };
    let joined = conn
        .send(&join(StrBytes::default()), 3)
        .unwrap()
        .recv()
        .await
        .unwrap();
    assert_eq!(joined.error_code, 0, "{joined:?}");
    let classic_assignment = Assignment {
        partitions: (0..4).map(|p| (topic.clone(), p)).collect(),
        user_data: None,
    }
    .encode()
    .unwrap();
    let sync = SyncGroupRequest::default()
        .with_group_id(group_id.clone())
        .with_member_id(joined.member_id.clone())
        .with_generation_id(joined.generation_id)
        .with_assignments(vec![
            SyncGroupRequestAssignment::default()
                .with_member_id(joined.member_id.clone())
                .with_assignment(classic_assignment),
        ]);
    assert_eq!(
        conn.send(&sync, 3)
            .unwrap()
            .recv()
            .await
            .unwrap()
            .error_code,
        0
    );
    let commit = OffsetCommitRequest::default()
        .with_group_id(group_id.clone())
        .with_member_id(joined.member_id.clone())
        .with_generation_id_or_member_epoch(joined.generation_id)
        .with_topics(vec![
            OffsetCommitRequestTopic::default()
                .with_name(TopicName(text(&topic)))
                .with_partitions(vec![
                    OffsetCommitRequestPartition::default()
                        .with_partition_index(0)
                        .with_committed_offset(13),
                ]),
        ]);
    assert_eq!(
        conn.send(&commit, 8).unwrap().recv().await.unwrap().topics[0].partitions[0].error_code,
        0
    );

    let modern = ConsumerGroupHeartbeatRequest::default()
        .with_group_id(group_id.clone())
        .with_member_id(text("new"));
    let upgrade = modern
        .clone()
        .with_member_epoch(0)
        .with_rebalance_timeout_ms(60_000)
        .with_subscribed_topic_names(Some(vec![TopicName(text(&topic))]))
        .with_topic_partitions(Some(Vec::new()));
    let upgraded = conn.send(&upgrade, 1).unwrap().recv().await.unwrap();
    assert_eq!(upgraded.error_code, 0, "{upgraded:?}");
    assert!(upgraded.member_epoch > joined.generation_id);
    assert!(assignment(&upgraded).is_empty());
    let describe = ConsumerGroupDescribeRequest::default().with_group_ids(vec![group_id.clone()]);
    let mixed = conn
        .send(&describe, 1)
        .unwrap()
        .recv()
        .await
        .unwrap()
        .groups
        .remove(0);
    assert_eq!(mixed.error_code, 0, "{mixed:?}");
    assert_eq!(
        mixed
            .members
            .iter()
            .find(|m| m.member_id == joined.member_id)
            .unwrap()
            .member_type,
        0
    );
    let classic = HeartbeatRequest::default()
        .with_group_id(group_id.clone())
        .with_member_id(joined.member_id.clone())
        .with_generation_id(joined.generation_id);
    assert_eq!(
        conn.send(&classic, 4)
            .unwrap()
            .recv()
            .await
            .unwrap()
            .error_code,
        E::RebalanceInProgress.code()
    );
    let read = async |modern: bool| {
        let mut g = OffsetFetchRequestGroup::default()
            .with_group_id(group_id.clone())
            .with_topics(None);
        if modern {
            g = g
                .with_member_id(Some(text("new")))
                .with_member_epoch(upgraded.member_epoch);
        }
        let req = OffsetFetchRequest::default().with_groups(vec![g]);
        let result = conn
            .send(&req, 9)
            .unwrap()
            .recv()
            .await
            .unwrap()
            .groups
            .remove(0);
        assert_eq!(result.error_code, 0, "{result:?}");
        assert_eq!(result.topics[0].partitions[0].committed_offset, 13);
    };
    // A v0 JoinGroup has no rebalance timeout on the wire. The coordinator must
    // still give the classic member time to sync in a modern group.
    for version in [3, 0] {
        let rejoined = conn
            .send(&join(joined.member_id.clone()), version)
            .unwrap()
            .recv()
            .await
            .unwrap();
        assert_eq!(rejoined.error_code, 0, "{rejoined:?}");
        let sync = SyncGroupRequest::default()
            .with_group_id(group_id.clone())
            .with_member_id(joined.member_id.clone())
            .with_generation_id(rejoined.generation_id);
        let synced = conn.send(&sync, version).unwrap().recv().await.unwrap();
        assert_eq!(synced.error_code, 0, "v{version}: {synced:?}");
        assert_eq!(
            Assignment::decode(synced.assignment)
                .unwrap()
                .partitions
                .len(),
            2
        );
    }

    read(true).await;
    assert_eq!(
        conn.send(&modern.with_member_epoch(-1), 1)
            .unwrap()
            .recv()
            .await
            .unwrap()
            .error_code,
        0
    );
    let gone = conn
        .send(&describe, 1)
        .unwrap()
        .recv()
        .await
        .unwrap()
        .groups
        .remove(0);
    assert_eq!(gone.error_code, E::GroupIdNotFound.code());
    read(false).await;
}
