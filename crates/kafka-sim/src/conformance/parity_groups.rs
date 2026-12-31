//! Classic group checks at specific protocol versions, for comparison with Kafka 4.1.1.

use std::time::Duration;

use bytes::Bytes;
use kafka_client::Client;
use kafka_client::assignor::{Assignment, Subscription};
use kafka_client::client::{Coordinator, Lane};
use kafka_client::conn::Conn;
use kafka_protocol::error::ResponseError as E;
use kafka_protocol::messages::describe_groups_response::DescribedGroup;
use kafka_protocol::messages::join_group_request::JoinGroupRequestProtocol;
use kafka_protocol::messages::leave_group_request::MemberIdentity;
use kafka_protocol::messages::sync_group_request::SyncGroupRequestAssignment;
use kafka_protocol::messages::{
    DescribeGroupsRequest, GroupId, HeartbeatRequest, JoinGroupRequest, JoinGroupResponse,
    LeaveGroupRequest, ListGroupsRequest, SyncGroupRequest,
};
use kafka_protocol::protocol::StrBytes;

use super::{Env, manual_commit};

fn text(s: &str) -> StrBytes {
    StrBytes::from_string(s.to_owned())
}

fn join(group: &GroupId) -> JoinGroupRequest {
    JoinGroupRequest::default()
        .with_group_id(group.clone())
        .with_session_timeout_ms(45_000)
        .with_rebalance_timeout_ms(10_000)
        .with_protocol_type(text("example"))
        .with_protocols(vec![
            JoinGroupRequestProtocol::default()
                .with_name(text("range"))
                .with_metadata(Bytes::from_static(b"range")),
        ])
}

pub async fn classic_group_parity(env: &Env) {
    let c = env.client().await;
    let group = GroupId(text(&env.unique("classic-parity")));
    let broker = c.coordinator(Coordinator::Group, &group).await.unwrap();
    let conn = c.conn(broker, Lane::Group).await.unwrap();
    let base = join(&group);
    let ghost = text("not-a-member");
    let malformed = base.clone().with_protocols(vec![]);

    for (version, timeout, expected_name) in [(6, 5999, Some("")), (7, 1_800_001, None)] {
        let invalid = malformed
            .clone()
            .with_session_timeout_ms(timeout)
            .with_member_id(ghost.clone());
        let r = conn.send(&invalid, version).unwrap().recv().await.unwrap();
        assert_eq!(r.error_code, E::InvalidSessionTimeout.code());
        assert_eq!(r.member_id, ghost);
        assert_eq!(r.generation_id, -1);
        assert_eq!(r.protocol_name.as_deref(), expected_name);
    }

    let no_protocol = malformed.clone().with_member_id(ghost.clone());
    let r = conn.send(&no_protocol, 9).unwrap().recv().await.unwrap();
    assert_eq!(r.error_code, E::UnknownMemberId.code());
    assert_eq!(r.member_id, ghost);
    let r = conn.send(&malformed, 9).unwrap().recv().await.unwrap();
    assert_eq!(r.error_code, E::InconsistentGroupProtocol.code());
    assert!(r.protocol_name.is_none());
    assert!(r.member_id.is_empty());

    let sync = SyncGroupRequest::default()
        .with_group_id(group.clone())
        .with_member_id(ghost.clone());
    for (version, error) in [(4, E::UnknownMemberId), (5, E::InconsistentGroupProtocol)] {
        let r = conn.send(&sync, version).unwrap().recv().await.unwrap();
        assert_eq!(r.error_code, error.code());
    }

    let absent = GroupId(text(&env.unique("classic-absent")));
    let broker = c.coordinator(Coordinator::Group, &absent).await.unwrap();
    let absent_conn = c.conn(broker, Lane::Group).await.unwrap();
    let describe = DescribeGroupsRequest::default().with_groups(vec![absent.clone()]);
    let d: DescribedGroup = absent_conn
        .send(&describe, 6)
        .unwrap()
        .recv()
        .await
        .unwrap()
        .groups
        .remove(0);
    assert_eq!(d.error_code, E::GroupIdNotFound.code());
    assert_eq!(d.group_state.as_str(), "Dead");

    let leave_absent = LeaveGroupRequest::default()
        .with_group_id(absent)
        .with_members(vec![
            MemberIdentity::default().with_member_id(ghost.clone()),
        ]);
    let r = absent_conn
        .send(&leave_absent, 5)
        .unwrap()
        .recv()
        .await
        .unwrap();
    assert_eq!(r.error_code, 0);
    assert_eq!(r.members[0].error_code, E::UnknownMemberId.code());
    assert_eq!(r.members[0].member_id, ghost);
    let r = absent_conn
        .send(
            &leave_absent
                .with_members(vec![])
                .with_member_id(ghost.clone()),
            2,
        )
        .unwrap()
        .recv()
        .await
        .unwrap();
    assert_eq!(r.error_code, E::UnknownMemberId.code());
    assert!(r.members.is_empty());

    let announced = conn.send(&base, 9).unwrap().recv().await.unwrap();
    assert_eq!(announced.error_code, E::MemberIdRequired.code());
    assert!(announced.protocol_name.is_none());
    assert!(!announced.member_id.is_empty());
    let heartbeat = HeartbeatRequest::default()
        .with_group_id(group.clone())
        .with_member_id(announced.member_id.clone());
    let r = conn.send(&heartbeat, 4).unwrap().recv().await.unwrap();
    assert_eq!(r.error_code, E::UnknownMemberId.code());
    let pending = MemberIdentity::default().with_member_id(announced.member_id.clone());
    let leave = LeaveGroupRequest::default()
        .with_group_id(group.clone())
        .with_members(vec![
            MemberIdentity::default().with_member_id(ghost.clone()),
            pending.clone(),
            pending,
        ]);
    let r = conn.send(&leave, 5).unwrap().recv().await.unwrap();
    assert_eq!(r.error_code, 0);
    let errors: Vec<_> = r.members.iter().map(|m| m.error_code).collect();
    assert_eq!(
        errors,
        [E::UnknownMemberId.code(), 0, E::UnknownMemberId.code()]
    );
    let r = conn
        .send(&base.clone().with_member_id(announced.member_id), 9)
        .unwrap()
        .recv()
        .await
        .unwrap();
    assert_eq!(r.error_code, E::UnknownMemberId.code());

    let stat = base.with_group_instance_id(Some(text("static")));
    let j = conn.send(&stat, 9).unwrap().recv().await.unwrap();
    assert_eq!(j.error_code, 0);
    assert_eq!(j.protocol_type.as_deref(), Some("example"));
    assert_eq!(j.protocol_name.as_deref(), Some("range"));
    assert_eq!(j.leader, j.member_id);
    assert_eq!(j.members[0].metadata, Bytes::from_static(b"range"));
    let describe = DescribeGroupsRequest::default().with_groups(vec![group.clone()]);
    let d = conn
        .send(&describe, 6)
        .unwrap()
        .recv()
        .await
        .unwrap()
        .groups
        .remove(0);
    assert_eq!(d.group_state.as_str(), "CompletingRebalance");
    assert!(d.protocol_data.is_empty());
    assert!(d.members[0].member_metadata.is_empty());

    let sync = sync
        .with_member_id(j.member_id.clone())
        .with_group_instance_id(stat.group_instance_id.clone())
        .with_generation_id(j.generation_id)
        .with_protocol_type(j.protocol_type.clone())
        .with_protocol_name(Some(text("wrong")));
    let r = conn.send(&sync, 5).unwrap().recv().await.unwrap();
    assert_eq!(r.error_code, E::InconsistentGroupProtocol.code());
    let stale = sync.clone().with_generation_id(j.generation_id - 1);
    let r = conn.send(&stale, 5).unwrap().recv().await.unwrap();
    assert_eq!(r.error_code, E::IllegalGeneration.code());
    let r = conn
        .send(&sync.with_protocol_name(j.protocol_name), 5)
        .unwrap()
        .recv()
        .await
        .unwrap();
    assert_eq!(r.error_code, 0);
    assert_eq!(r.protocol_type.as_deref(), Some("example"));
    assert_eq!(r.protocol_name.as_deref(), Some("range"));

    let replacement = conn.send(&stat, 9).unwrap().recv().await.unwrap();
    assert_eq!(replacement.error_code, 0);
    assert_ne!(replacement.member_id, j.member_id);
    assert_eq!(replacement.leader, replacement.member_id);
    assert!(replacement.skip_assignment);
    assert_eq!(replacement.generation_id, j.generation_id);
    let leave = MemberIdentity::default().with_group_instance_id(stat.group_instance_id);
    let r = conn
        .send(
            &LeaveGroupRequest::default()
                .with_group_id(group)
                .with_members(vec![
                    leave.clone().with_member_id(j.member_id),
                    leave
                        .clone()
                        .with_group_instance_id(Some(text("no-such-instance")))
                        .with_member_id(replacement.member_id),
                    leave,
                ]),
            5,
        )
        .unwrap()
        .recv()
        .await
        .unwrap();
    assert_eq!(r.error_code, 0);
    let errors: Vec<_> = r.members.iter().map(|m| m.error_code).collect();
    assert_eq!(
        errors,
        [E::FencedInstanceId.code(), E::UnknownMemberId.code(), 0]
    );

    let topic = env.unique("classic-parity-topic");
    c.create_topic(&topic, 1, 1, &[]).await.unwrap();
    let group = env.unique("classic-parity-commit");
    let broker = c.coordinator(Coordinator::Group, &group).await.unwrap();
    let conn = c.conn(broker, Lane::Group).await.unwrap();
    let commit = manual_commit(&group, &topic, 10)
        .with_member_id(ghost)
        .with_generation_id_or_member_epoch(0);
    for (version, error) in [(8, E::IllegalGeneration), (9, E::GroupIdNotFound)] {
        let r = conn.send(&commit, version).unwrap().recv().await.unwrap();
        assert_eq!(r.topics[0].partitions[0].error_code, error.code());
    }
    simple_group_publication(env, &c, &topic).await;
    late_join_replaces_subscription(env, &c).await;
    last_leave_can_immediately_delete_or_rejoin(env).await;
}

async fn simple_group_publication(env: &Env, client: &Client, topic: &str) {
    use kafka_protocol::messages::DeleteGroupsRequest;

    let prefix = env.unique("simple");
    let name = format!("{prefix}-Aa");
    let group = GroupId(text(&name));
    let broker = client
        .coordinator(Coordinator::Group, &group)
        .await
        .unwrap();
    let conn = client.conn(broker, Lane::Group).await.unwrap();
    let mut oversized = manual_commit(&name, topic, 5);
    oversized.topics[0].partitions[0].committed_metadata = Some(text(&"x".repeat(4097)));
    let managed = manual_commit(&name, topic, 6)
        .with_member_id(text("ghost"))
        .with_generation_id_or_member_epoch(0);
    let describe = DescribeGroupsRequest::default().with_groups(vec![group.clone()]);
    let list = ListGroupsRequest::default();
    let delete = DeleteGroupsRequest::default().with_groups_names(vec![group.clone()]);
    let check = async |published| {
        let d = conn.send(&describe, 6).unwrap().recv().await.unwrap();
        let g = &d.groups[0];
        if published {
            assert_eq!(g.error_code, 0);
            assert_eq!(g.group_state.as_str(), "Empty");
        } else {
            assert_eq!(g.error_code, E::GroupIdNotFound.code());
            assert_eq!(g.group_state.as_str(), "Dead");
        }
        let l = conn.send(&list, 5).unwrap().recv().await.unwrap();
        assert_eq!(l.error_code, 0);
        assert_eq!(l.groups.iter().any(|g| g.group_id == group), published);
    };
    for publish in [false, true] {
        let r = conn.send(&oversized, 9).unwrap().recv().await.unwrap();
        assert_eq!(
            r.topics[0].partitions[0].error_code,
            E::OffsetMetadataTooLarge.code()
        );
        for version in [8, 9] {
            let r = conn.send(&managed, version).unwrap().recv().await.unwrap();
            assert_eq!(
                r.topics[0].partitions[0].error_code,
                E::UnknownMemberId.code()
            );
        }
        check(false).await;
        if publish {
            // Aa and BB have the same Java hash. AB goes to another offsets partition.
            for suffix in ["AB", "BB"] {
                let other = format!("{prefix}-{suffix}");
                let broker = client
                    .coordinator(Coordinator::Group, &other)
                    .await
                    .unwrap();
                let other_conn = client.conn(broker, Lane::Group).await.unwrap();
                let mut write = manual_commit(&other, topic, 7);
                write.topics[0].partitions[0].committed_metadata = Some(text(&"😀".repeat(2048)));
                let r = other_conn.send(&write, 9).unwrap().recv().await.unwrap();
                assert_eq!(r.topics[0].partitions[0].error_code, 0);
                check(suffix == "BB").await;
            }
        }
        let r = conn.send(&delete, 2).unwrap().recv().await.unwrap();
        assert_eq!(r.results[0].error_code, 0);
        check(false).await;
        let r = conn.send(&managed, 9).unwrap().recv().await.unwrap();
        assert_eq!(
            r.topics[0].partitions[0].error_code,
            E::GroupIdNotFound.code()
        );
    }
}

/// The broker does not interpret cooperative subscription metadata (D-35).
async fn late_join_replaces_subscription(env: &Env, client: &Client) {
    let group = GroupId(text(&env.unique("late-join")));
    let broker = client
        .coordinator(Coordinator::Group, &group)
        .await
        .unwrap();
    let a = client.conn(broker, client.own_lane()).await.unwrap();
    let b = client.conn(broker, client.own_lane()).await.unwrap();
    let delayed = client.conn(broker, client.own_lane()).await.unwrap();
    let partition = ("topic".to_string(), 1);
    let protocols = |generation, owns_partition| {
        let subscription = Subscription {
            topics: vec![partition.0.clone()],
            owned: if owns_partition {
                vec![partition.clone()]
            } else {
                Vec::new()
            },
            generation,
            ..Subscription::default()
        };
        vec![
            JoinGroupRequestProtocol::default()
                .with_name(text("cooperative-sticky"))
                .with_metadata(subscription.encode().unwrap()),
        ]
    };
    let join_member = |instance| {
        join(&group)
            .with_group_instance_id(Some(text(instance)))
            .with_protocol_type(text("consumer"))
            .with_rebalance_timeout_ms(4_000)
            .with_protocols(protocols(None, false))
    };
    let join_a = join_member("a");
    let first = a.send(&join_a, 9).unwrap().recv().await.unwrap();
    assert_eq!(first.error_code, 0);
    let join_a = join_a.with_member_id(first.member_id.clone());
    let assignment = |member, partitions| {
        SyncGroupRequestAssignment::default()
            .with_member_id(member)
            .with_assignment(
                Assignment {
                    partitions,
                    user_data: None,
                }
                .encode()
                .unwrap(),
            )
    };
    sync_member(
        &a,
        &join_a,
        &first,
        vec![assignment(first.member_id.clone(), vec![partition.clone()])],
    )
    .await;

    let join_b = join_member("b");
    let b_join = b.send(&join_b, 9).unwrap();
    wait_for_rebalance(&a, &join_a, &first).await;
    let old = join_a
        .clone()
        .with_protocols(protocols(Some(first.generation_id), true));
    let second = a.send(&old, 9).unwrap().recv().await.unwrap();
    let follower = b_join.recv().await.unwrap();
    assert_eq!(second.error_code, 0);
    assert_eq!(follower.error_code, 0);
    assert_eq!(second.generation_id, follower.generation_id);
    let revoked = vec![
        assignment(second.member_id.clone(), Vec::new()),
        assignment(follower.member_id.clone(), Vec::new()),
    ];
    sync_member(&a, &join_a, &second, revoked).await;
    sync_member(&b, &join_b, &follower, Vec::new()).await;

    let fresh = join_a.with_protocols(protocols(Some(second.generation_id), false));
    let fresh_reply = a.send(&fresh, 9).unwrap();
    // B remains idle after observing the new round, so both Joins enter the same rebalance.
    wait_for_rebalance(&b, &join_b, &follower).await;
    let later = delayed.send(&old, 9).unwrap().recv().await.unwrap();
    assert_eq!(later.error_code, 0);
    assert_eq!(later.generation_id, second.generation_id + 1);
    assert_eq!(later.leader, second.member_id);
    let own = later
        .members
        .iter()
        .find(|m| m.member_id == later.leader)
        .unwrap();
    let echoed = Subscription::decode(own.metadata.clone()).unwrap();
    assert_eq!(echoed.owned, std::slice::from_ref(&partition));
    assert_eq!(echoed.generation, Some(first.generation_id));
    // The later join replaced the callback as well as the subscription. Only it gets a reply.
    assert!(
        tokio::time::timeout(Duration::from_millis(100), fresh_reply.recv())
            .await
            .is_err()
    );

    // Replacing a static member with a new ID is different. The pending join is fenced
    // immediately and the response identifies the old member, not the new one.
    let rejoin = join_b
        .clone()
        .with_member_id(follower.member_id.clone())
        .with_protocols(protocols(Some(second.generation_id), false));
    let pending = b.send(&rejoin, 9).unwrap();
    wait_for_rebalance(&delayed, &old, &later).await;
    let replacement = client.conn(broker, client.own_lane()).await.unwrap();
    let next = replacement.send(&join_b, 9).unwrap();
    let fenced = pending.recv().await.unwrap();
    assert_eq!(fenced.error_code, E::FencedInstanceId.code());
    assert_eq!(fenced.member_id, follower.member_id);
    let leader = delayed.send(&old, 9).unwrap().recv().await.unwrap();
    let joined = next.recv().await.unwrap();
    assert_eq!((leader.error_code, joined.error_code), (0, 0));
    assert_ne!(joined.member_id, fenced.member_id);
    assert_eq!(joined.generation_id, leader.generation_id);
}

async fn sync_member(
    conn: &Conn,
    join: &JoinGroupRequest,
    joined: &JoinGroupResponse,
    assignments: Vec<SyncGroupRequestAssignment>,
) {
    let request = SyncGroupRequest::default()
        .with_group_id(join.group_id.clone())
        .with_generation_id(joined.generation_id)
        .with_member_id(joined.member_id.clone())
        .with_group_instance_id(join.group_instance_id.clone())
        .with_protocol_type(joined.protocol_type.clone())
        .with_protocol_name(joined.protocol_name.clone())
        .with_assignments(assignments);
    let response = conn.send(&request, 5).unwrap().recv().await.unwrap();
    assert_eq!(response.error_code, 0);
}

async fn wait_for_rebalance(conn: &Conn, join: &JoinGroupRequest, active: &JoinGroupResponse) {
    let request = HeartbeatRequest::default()
        .with_group_id(join.group_id.clone())
        .with_member_id(active.member_id.clone())
        .with_group_instance_id(join.group_instance_id.clone())
        .with_generation_id(active.generation_id);
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let response = conn.send(&request, 4).unwrap().recv().await.unwrap();
            if response.error_code == E::RebalanceInProgress.code() {
                return;
            }
            assert_eq!(response.error_code, 0);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("group enters PreparingRebalance");
}

async fn last_leave_can_immediately_delete_or_rejoin(env: &Env) {
    use kafka_protocol::messages::DeleteGroupsRequest;

    let c = env.client().await;
    let group = GroupId(text(&env.unique("last-classic-leave")));
    let broker = c.coordinator(Coordinator::Group, &group).await.unwrap();
    let conn = c.conn(broker, Lane::Group).await.unwrap();
    let req = join(&group).with_group_instance_id(Some(text("only")));
    let first = conn.send(&req, 9).unwrap().recv().await.unwrap();
    assert_eq!(first.error_code, 0);
    let leave = async |member_id| {
        let req = LeaveGroupRequest::default()
            .with_group_id(group.clone())
            .with_members(vec![MemberIdentity::default().with_member_id(member_id)]);
        let r = conn.send(&req, 5).unwrap().recv().await.unwrap();
        assert_eq!(r.error_code, 0);
        assert_eq!(r.members[0].error_code, 0);
    };
    leave(first.member_id).await;
    let desc = DescribeGroupsRequest::default().with_groups(vec![group.clone()]);
    let r = conn.send(&desc, 6).unwrap().recv().await.unwrap();
    assert_eq!(r.groups[0].error_code, 0);
    assert_eq!(r.groups[0].group_state.as_str(), "Empty");
    let second = conn.send(&req, 9).unwrap().recv().await.unwrap();
    assert_eq!(second.error_code, 0);
    assert_eq!(second.generation_id, first.generation_id + 2);
    leave(second.member_id).await;
    let del = DeleteGroupsRequest::default().with_groups_names(vec![group.clone()]);
    let r = conn.send(&del, 2).unwrap().recv().await.unwrap();
    assert_eq!(r.results[0].error_code, 0);
}

/// Compare the stable group administration versions released in Kafka 4.1.1.
pub async fn coordinator_batch_parity(env: &Env) {
    use kafka_protocol::messages::offset_fetch_request::{
        OffsetFetchRequestGroup, OffsetFetchRequestTopics,
    };
    use kafka_protocol::messages::{
        DeleteGroupsRequest, FindCoordinatorRequest, OffsetFetchRequest,
    };

    let c = env.client().await;
    let name = env.unique("batch-group");
    let group = GroupId(text(&name));
    let absent = env.unique("batch-absent");
    let unused = GroupId(text(&absent));
    let broker = c.coordinator(Coordinator::Group, &group).await.unwrap();
    let other = c.coordinator(Coordinator::Group, &unused).await.unwrap();
    let here = broker;
    let owns_unused = here == other;
    let conn = c.conn(broker, Lane::Group).await.unwrap();

    let find = FindCoordinatorRequest::default().with_coordinator_keys(vec![
        group.0.clone(),
        unused.0.clone(),
        group.0.clone(),
    ]);
    for version in 4..=6 {
        let found = conn.send(&find, version).unwrap().recv().await.unwrap();
        let answers: Vec<_> = found
            .coordinators
            .iter()
            .map(|r| (r.key.as_str(), r.node_id.0, r.error_code))
            .collect();
        assert_eq!(
            answers,
            [
                (name.as_str(), here, 0),
                (absent.as_str(), other, 0),
                (name.as_str(), here, 0)
            ]
        );
    }
    let invalid = find.clone().with_key_type(99);
    let found = conn.send(&invalid, 6).unwrap().recv().await.unwrap();
    assert_eq!(found.coordinators.len(), 3);
    assert!(
        found
            .coordinators
            .iter()
            .all(|r| r.node_id.0 == -1 && r.error_code == E::InvalidRequest.code())
    );
    let invalid_share = find
        .with_key_type(2)
        .with_coordinator_keys(vec![text("not-a-share-key")]);
    let found = conn.send(&invalid_share, 6).unwrap().recv().await.unwrap();
    assert_eq!(found.coordinators[0].error_code, E::InvalidRequest.code());

    let topic = env.unique("batch-offset");
    c.create_topic(&topic, 1, 1, &[]).await.unwrap();
    let commit = manual_commit(&name, &topic, 27);
    let committed = conn.send(&commit, 8).unwrap().recv().await.unwrap();
    assert_eq!(committed.topics[0].partitions[0].error_code, 0);
    let fetch_topics = || {
        vec![
            OffsetFetchRequestTopics::default()
                .with_name(text(&topic).into())
                .with_partition_indexes(vec![0, 1]),
        ]
    };
    let fetch_group = || OffsetFetchRequestGroup::default().with_group_id(group.clone());
    for version in [8, 9] {
        let first = fetch_group().with_topics(Some(fetch_topics()));
        let first = if version >= 9 {
            first
                .with_member_id(Some(text("unused-classic-member")))
                .with_member_epoch(27)
        } else {
            first
        };
        let fetch = OffsetFetchRequest::default()
            .with_require_stable(true)
            .with_groups(vec![
                first,
                OffsetFetchRequestGroup::default()
                    .with_group_id(unused.clone())
                    .with_topics(Some(fetch_topics())),
                fetch_group().with_topics(None),
                fetch_group().with_topics(Some(vec![])),
            ]);
        let fetched = conn.send(&fetch, version).unwrap().recv().await.unwrap();
        let groups = fetched.groups;
        assert_eq!(groups.len(), 4);
        assert_eq!(groups[0].group_id, group);
        assert_eq!(groups[0].error_code, 0);
        let parts = &groups[0].topics[0].partitions;
        assert_eq!(parts.len(), 2);
        assert_eq!(
            (
                parts[0].committed_offset,
                parts[0].committed_leader_epoch,
                parts[0].metadata.as_deref()
            ),
            (27, 2, Some("manual"))
        );
        assert_eq!(
            (
                parts[1].committed_offset,
                parts[1].committed_leader_epoch,
                parts[1].metadata.as_deref()
            ),
            (-1, -1, Some(""))
        );
        assert_eq!(groups[1].group_id, unused);
        if owns_unused {
            assert_eq!(groups[1].error_code, 0);
            assert_eq!(groups[1].topics[0].partitions[0].committed_offset, -1);
        } else {
            assert_eq!(groups[1].error_code, E::NotCoordinator.code());
            assert!(groups[1].topics.is_empty());
        }
        assert_eq!(groups[2].topics[0].partitions.len(), 1);
        assert_eq!(groups[2].topics[0].partitions[0].committed_offset, 27);
        assert!(groups[3].topics.is_empty());
    }

    let delete = DeleteGroupsRequest::default().with_groups_names(vec![
        group.clone(),
        unused.clone(),
        group.clone(),
    ]);
    let results = conn.send(&delete, 2).unwrap().recv().await.unwrap().results;
    assert_eq!(results.len(), 2);
    assert_eq!(
        results
            .iter()
            .find(|r| r.group_id == group)
            .unwrap()
            .error_code,
        0
    );
    let error = if owns_unused {
        E::GroupIdNotFound
    } else {
        E::NotCoordinator
    };
    assert_eq!(
        results
            .iter()
            .find(|r| r.group_id == unused)
            .unwrap()
            .error_code,
        error.code()
    );
    let fetch = OffsetFetchRequest::default().with_groups(vec![fetch_group().with_topics(None)]);
    let result = conn.send(&fetch, 9).unwrap().recv().await.unwrap();
    assert_eq!(result.groups[0].error_code, 0);
    assert!(result.groups[0].topics.is_empty());

    let j = conn
        .send(
            &join(&group).with_group_instance_id(Some(text("active"))),
            9,
        )
        .unwrap()
        .recv()
        .await
        .unwrap();
    assert_eq!(j.error_code, 0);
    let delete = DeleteGroupsRequest::default().with_groups_names(vec![group]);
    let r = conn.send(&delete, 2).unwrap().recv().await.unwrap();
    assert_eq!(r.results[0].error_code, E::NonEmptyGroup.code());
}

/// Both brokers preserve a stable static assignment, but disagree on the old wire reply and
/// whether repeated DeleteGroups IDs are executed twice.
pub async fn legacy_static_replacement_and_group_delete(env: &Env, redpanda: bool) {
    use kafka_protocol::messages::DeleteGroupsRequest;
    use kafka_protocol::messages::sync_group_request::SyncGroupRequestAssignment;

    let c = env.client().await;
    let name = env.unique("legacy-static");
    let group = GroupId(text(&name));
    let broker = c.coordinator(Coordinator::Group, &group).await.unwrap();
    let conn = c.conn(broker, Lane::Group).await.unwrap();
    let join = join(&group).with_group_instance_id(Some(text("static")));
    let initial = conn.send(&join, 6).unwrap().recv().await.unwrap();
    assert_eq!(initial.error_code, 0);
    let assignment = Bytes::from_static(b"kept");
    let sync = SyncGroupRequest::default()
        .with_group_id(group)
        .with_group_instance_id(join.group_instance_id.clone())
        .with_generation_id(initial.generation_id)
        .with_member_id(initial.member_id.clone());
    let r = conn
        .send(
            &sync.clone().with_assignments(vec![
                SyncGroupRequestAssignment::default()
                    .with_member_id(initial.member_id.clone())
                    .with_assignment(assignment.clone()),
            ]),
            4,
        )
        .unwrap()
        .recv()
        .await
        .unwrap();
    assert_eq!(r.error_code, 0);
    assert_eq!(r.assignment, assignment);

    let list = ListGroupsRequest::default().with_types_filter(vec![text("cLaSsIc")]);
    let listed = conn.send(&list, 5).unwrap().recv().await.unwrap();
    let listed = listed
        .groups
        .iter()
        .find(|g| g.group_id.0.as_str() == name)
        .unwrap();
    assert_eq!(listed.group_type.as_str(), "classic");
    assert_eq!(listed.group_state.as_str(), "Stable");

    // A changed protocol must not fence even the sole member or discard its assignment (V-A12).
    let mut incompatible = join.clone();
    incompatible.protocols[0].name = text("other");
    let r = conn.send(&incompatible, 5).unwrap().recv().await.unwrap();
    assert_eq!(r.error_code, E::InconsistentGroupProtocol.code());
    let heartbeat = HeartbeatRequest::default()
        .with_group_id(join.group_id.clone())
        .with_group_instance_id(join.group_instance_id.clone())
        .with_generation_id(initial.generation_id)
        .with_member_id(initial.member_id.clone());
    let r = conn.send(&heartbeat, 3).unwrap().recv().await.unwrap();
    assert_eq!(r.error_code, 0);

    let replacement = conn.send(&join, 6).unwrap().recv().await.unwrap();
    assert_eq!(replacement.error_code, 0);
    assert_ne!(replacement.member_id, initial.member_id);
    assert_eq!(replacement.generation_id, initial.generation_id);
    if redpanda {
        assert_eq!(replacement.leader, replacement.member_id);
        assert_eq!(replacement.members.len(), 1);
        assert_eq!(replacement.members[0].member_id, replacement.member_id);
        assert_eq!(
            replacement.members[0].metadata,
            Bytes::from_static(b"range")
        );
    } else {
        assert_eq!(replacement.leader, initial.member_id);
        assert!(replacement.members.is_empty());
    }
    let r = conn
        .send(&sync.with_member_id(replacement.member_id), 4)
        .unwrap()
        .recv()
        .await
        .unwrap();
    assert_eq!(r.error_code, 0);
    assert_eq!(r.assignment, assignment);

    let name = env.unique("repeated-delete");
    let group = GroupId(text(&name));
    let broker = c.coordinator(Coordinator::Group, &group).await.unwrap();
    let conn = c.conn(broker, Lane::Group).await.unwrap();
    let topic = env.unique("repeated-delete-topic");
    c.create_topic(&topic, 1, 1, &[]).await.unwrap();
    let r = conn
        .send(&manual_commit(&name, &topic, 1), 8)
        .unwrap()
        .recv()
        .await
        .unwrap();
    assert_eq!(r.topics[0].partitions[0].error_code, 0);
    let delete =
        DeleteGroupsRequest::default().with_groups_names(vec![group.clone(), group.clone()]);
    let r = conn.send(&delete, 2).unwrap().recv().await.unwrap();
    assert!(r.results.iter().all(|r| r.group_id == group));
    let errors: Vec<_> = r.results.iter().map(|r| r.error_code).collect();
    let expected = if redpanda {
        vec![0, E::GroupIdNotFound.code()]
    } else {
        vec![0]
    };
    assert_eq!(errors, expected);

    use kafka_protocol::messages::{AddOffsetsToTxnRequest, EndTxnRequest, InitProducerIdRequest};

    let tx = env.unique("enrollment-tx");
    let name = env.unique("enrollment-group");
    let group = GroupId(text(&name));
    let tx_broker = c.coordinator(Coordinator::Transaction, &tx).await.unwrap();
    let group_broker = c.coordinator(Coordinator::Group, &group).await.unwrap();
    let tx_conn = c.conn(tx_broker, Lane::Group).await.unwrap();
    let group_conn = c.conn(group_broker, Lane::Group).await.unwrap();
    let init = InitProducerIdRequest::default()
        .with_transactional_id(Some(text(&tx).into()))
        .with_transaction_timeout_ms(60_000);
    let producer = tx_conn.send(&init, 3).unwrap().recv().await.unwrap();
    assert_eq!(producer.error_code, 0);
    let enroll = AddOffsetsToTxnRequest::default()
        .with_transactional_id(text(&tx).into())
        .with_group_id(group.clone())
        .with_producer_id(producer.producer_id)
        .with_producer_epoch(producer.producer_epoch);
    let r = tx_conn.send(&enroll, 3).unwrap().recv().await.unwrap();
    assert_eq!(r.error_code, 0);
    let describe = DescribeGroupsRequest::default().with_groups(vec![group.clone()]);
    let r = group_conn.send(&describe, 5).unwrap().recv().await.unwrap();
    assert_eq!(
        r.groups[0].group_state.as_str(),
        if redpanda { "Empty" } else { "Dead" }
    );
    let delete = DeleteGroupsRequest::default().with_groups_names(vec![group]);
    let r = group_conn.send(&delete, 2).unwrap().recv().await.unwrap();
    assert_eq!(
        r.results[0].error_code,
        if redpanda {
            E::NonEmptyGroup
        } else {
            E::GroupIdNotFound
        }
        .code()
    );
    let abort = EndTxnRequest::default()
        .with_transactional_id(text(&tx).into())
        .with_producer_id(producer.producer_id)
        .with_producer_epoch(producer.producer_epoch)
        .with_committed(false);
    let r = tx_conn.send(&abort, 2).unwrap().recv().await.unwrap();
    assert_eq!(r.error_code, 0);
}
