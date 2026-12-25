// SPDX-License-Identifier: (MIT OR Apache-2.0) AND BSD-3-Clause
//! Ported from github.com/twmb/franz-go/pkg/kgo/group_balancer_test.go

use std::collections::{HashMap, HashSet};

use kafka_client::group_balancer::{
    BalancePlan, ConsumerBalancer, ConsumerMemberMetadata, JoinGroupMemberInput, OwnedPartition,
    balance_range, balance_sticky, build_partition_racks, need_rack_meta, simple_member_metadata,
};

// Upstream: github.com/twmb/franz-go/pkg/kgo/group_balancer_test.go::Test_stickyAdjustCooperative
#[test]
fn test_sticky_adjust_cooperative() {
    let owned = |pairs: &[(&str, &[i32])]| -> Vec<OwnedPartition> {
        pairs
            .iter()
            .map(|&(t, ps)| OwnedPartition {
                topic: t.into(),
                partitions: ps.to_vec(),
            })
            .collect()
    };
    let b = ConsumerBalancer {
        members: vec![
            JoinGroupMemberInput {
                member_id: "a".into(),
                ..Default::default()
            },
            JoinGroupMemberInput {
                member_id: "b".into(),
                ..Default::default()
            },
            JoinGroupMemberInput {
                member_id: "c".into(),
                ..Default::default()
            },
            JoinGroupMemberInput {
                member_id: "d".into(),
                ..Default::default()
            },
        ],
        metadatas: vec![
            ConsumerMemberMetadata {
                owned_partitions: owned(&[
                    ("t1", &[1, 2, 3, 4]),
                    ("tmove", &[1, 2]),
                    ("tdelete", &[1, 2]),
                ]),
                ..Default::default()
            },
            ConsumerMemberMetadata {
                owned_partitions: owned(&[("t2", &[1, 2, 3])]),
                ..Default::default()
            },
            ConsumerMemberMetadata::default(),
            ConsumerMemberMetadata {
                owned_partitions: owned(&[("t1", &[1, 2, 3, 4])]),
                ..Default::default()
            },
        ],
        topics: HashSet::new(),
        partition_racks: None,
    };

    let mut plan = BalancePlan {
        plan: HashMap::from([
            (
                "a".into(),
                HashMap::from([
                    ("t1".into(), vec![1, 4]),
                    ("t2".into(), vec![3]),
                    ("tnew".into(), vec![1, 2]),
                ]),
            ),
            (
                "b".into(),
                HashMap::from([
                    ("t2".into(), vec![2]),
                    ("tnew".into(), vec![3, 4]),
                    ("tmove".into(), vec![1]),
                ]),
            ),
            (
                "c".into(),
                HashMap::from([
                    ("t1".into(), vec![3]),
                    ("t2".into(), vec![1]),
                    ("tnew".into(), vec![5]),
                    ("tmove".into(), vec![2]),
                ]),
            ),
            ("d".into(), HashMap::from([("t1".into(), vec![2])])),
        ]),
    };
    plan.adjust_cooperative(&b);

    let exp = HashMap::from([
        (
            "a".into(),
            HashMap::from([("t1".into(), vec![1, 4]), ("tnew".into(), vec![1, 2])]),
        ),
        (
            "b".into(),
            HashMap::from([("t2".into(), vec![2]), ("tnew".into(), vec![3, 4])]),
        ),
        ("c".into(), HashMap::from([("tnew".into(), vec![5])])),
        ("d".into(), HashMap::from([("t1".into(), vec![2])])),
    ]);
    assert_eq!(plan.plan, exp);
}

fn run_range_balance(
    members: &[(&str, &[&str], &str)],
    topics: &[(&str, i32)],
    partition_racks: Option<&[(&str, &[&str])]>,
) -> BalancePlan {
    let mut b = ConsumerBalancer {
        members: members
            .iter()
            .map(|(id, _, _)| JoinGroupMemberInput {
                member_id: (*id).into(),
                ..Default::default()
            })
            .collect(),
        metadatas: members
            .iter()
            .map(|(_, ts, rack)| ConsumerMemberMetadata {
                topics: ts.iter().map(|s| (*s).into()).collect(),
                rack: if rack.is_empty() {
                    None
                } else {
                    Some((*rack).into())
                },
                ..Default::default()
            })
            .collect(),
        topics: topics.iter().map(|(t, _)| (*t).into()).collect(),
        partition_racks: partition_racks.map(|prs| {
            prs.iter()
                .map(|(t, rs)| ((*t).into(), rs.iter().map(|r| (*r).into()).collect()))
                .collect()
        }),
    };
    let _ = &mut b;
    let topic_map: HashMap<String, i32> = topics.iter().map(|(t, n)| ((*t).into(), *n)).collect();
    balance_range(&b, &topic_map)
}

// Upstream: github.com/twmb/franz-go/pkg/kgo/group_balancer_test.go::TestRangeBalancerRackAware
#[test]
fn test_range_balancer_rack_aware() {
    let racks = ["rackA", "rackB", "rackA", "rackB"];
    let bp = run_range_balance(
        &[("A", &["t1"], "rackA"), ("B", &["t1"], "rackB")],
        &[("t1", 4)],
        Some(&[("t1", &racks)]),
    );
    let a = &bp.plan["A"]["t1"];
    let b = &bp.plan["B"]["t1"];
    assert_eq!(a.len(), 2);
    assert_eq!(b.len(), 2);
    for &p in a {
        assert_eq!(racks[p as usize], "rackA");
    }
    for &p in b {
        assert_eq!(racks[p as usize], "rackB");
    }
}

// Upstream: github.com/twmb/franz-go/pkg/kgo/group_balancer_test.go::TestRangeBalancerNoRacks
#[test]
fn test_range_balancer_no_racks() {
    let bp = run_range_balance(
        &[("A", &["t1"], ""), ("B", &["t1"], "")],
        &[("t1", 4)],
        None,
    );
    assert_eq!(bp.plan["A"]["t1"], vec![0, 1]);
    assert_eq!(bp.plan["B"]["t1"], vec![2, 3]);
}

// Upstream: github.com/twmb/franz-go/pkg/kgo/group_balancer_test.go::TestRangeBalancerRackNoMatchingRacks
#[test]
fn test_range_balancer_rack_no_matching_racks() {
    let bp = run_range_balance(
        &[("A", &["t1"], "rackX"), ("B", &["t1"], "rackY")],
        &[("t1", 4)],
        Some(&[("t1", &["rackA", "rackB", "rackA", "rackB"])]),
    );
    assert_eq!(bp.plan["A"]["t1"], vec![0, 1]);
    assert_eq!(bp.plan["B"]["t1"], vec![2, 3]);
}

// Upstream: github.com/twmb/franz-go/pkg/kgo/group_balancer_test.go::TestRangeBalancerRackMixedMemberRacks
#[test]
fn test_range_balancer_rack_mixed_member_racks() {
    let racks = ["rackA", "rackB", "rackA", "rackB"];
    let bp = run_range_balance(
        &[("A", &["t1"], "rackA"), ("B", &["t1"], "")],
        &[("t1", 4)],
        Some(&[("t1", &racks)]),
    );
    assert_eq!(bp.plan["A"]["t1"], vec![0, 2]);
    assert_eq!(bp.plan["B"]["t1"], vec![1, 3]);
}

// Upstream: github.com/twmb/franz-go/pkg/kgo/group_balancer_test.go::TestRangeBalancerRackShortRackSlice
#[test]
fn test_range_balancer_rack_short_rack_slice() {
    let bp = run_range_balance(
        &[("A", &["t1"], "rackA"), ("B", &["t1"], "rackB")],
        &[("t1", 6)],
        Some(&[("t1", &["rackA", "rackB"])]),
    );
    assert_eq!(bp.plan["A"]["t1"].len(), 3);
    assert_eq!(bp.plan["B"]["t1"].len(), 3);
}

// Upstream: github.com/twmb/franz-go/pkg/kgo/group_balancer_test.go::TestRangeBalancerRackOddPartitions
#[test]
fn test_range_balancer_rack_odd_partitions() {
    let bp = run_range_balance(
        &[("A", &["t1"], "rackA"), ("B", &["t1"], "rackB")],
        &[("t1", 5)],
        Some(&[("t1", &["rackA", "rackB", "rackA", "rackB", "rackA"])]),
    );
    assert_eq!(bp.plan["A"]["t1"].len(), 3);
    assert_eq!(bp.plan["B"]["t1"].len(), 2);
}

// Upstream: github.com/twmb/franz-go/pkg/kgo/group_balancer_test.go::TestRangeBalancerRackMultiTopicDisjoint
#[test]
fn test_range_balancer_rack_multi_topic_disjoint() {
    let bp = run_range_balance(
        &[
            ("A", &["t1"], "rackA"),
            ("B", &["t1", "t2"], "rackB"),
            ("C", &["t2"], "rackA"),
        ],
        &[("t1", 4), ("t2", 4)],
        Some(&[
            ("t1", &["rackA", "rackA", "rackA", "rackA"]),
            ("t2", &["rackB", "rackB", "rackB", "rackB"]),
        ]),
    );
    assert_eq!(bp.plan["A"]["t1"].len(), 2);
    assert_eq!(bp.plan["B"]["t1"].len(), 2);
    assert_eq!(bp.plan["B"]["t2"].len(), 2);
    assert_eq!(bp.plan["C"]["t2"].len(), 2);
}

// Upstream: github.com/twmb/franz-go/pkg/kgo/group_balancer_test.go::TestNewConsumerBalancerIssue493
#[test]
fn test_new_consumer_balancer_issue_493() {
    let mut raw = ConsumerMemberMetadata {
        version: 0,
        topics: vec!["foo".into()],
        ..Default::default()
    }
    .encode();
    raw[1] = 1; // Claim v1 without v1 OwnedPartitions bytes.
    let b = ConsumerBalancer::from_members(vec![JoinGroupMemberInput {
        member_id: "test".into(),
        protocol_metadata: raw,
        ..Default::default()
    }]);
    assert!(b.is_ok(), "expected #493 workaround to succeed: {b:?}");
}

// Upstream: github.com/twmb/franz-go/pkg/kgo/group_balancer_test.go::TestAdjustCooperativeStaleClaimIsTransfer
#[test]
fn test_adjust_cooperative_stale_claim_is_transfer() {
    let mk_meta = |generation: i32, parts: Vec<i32>| -> Vec<u8> {
        ConsumerMemberMetadata {
            version: 3,
            topics: vec!["t".into()],
            generation,
            owned_partitions: vec![OwnedPartition {
                topic: "t".into(),
                partitions: parts,
            }],
            ..Default::default()
        }
        .encode()
    };
    let members = vec![
        JoinGroupMemberInput {
            member_id: "a".into(),
            protocol_metadata: mk_meta(1, vec![0]),
            ..Default::default()
        },
        JoinGroupMemberInput {
            member_id: "b".into(),
            protocol_metadata: mk_meta(2, vec![0, 1, 2]),
            ..Default::default()
        },
    ];
    let cb = ConsumerBalancer::from_members(members).unwrap();
    let bp = balance_sticky(&cb, &HashMap::from([("t".into(), 3)]), true);
    for (m, topics) in &bp.plan {
        if let Some(ps) = topics.get("t") {
            assert!(
                !ps.contains(&0),
                "t/0 assigned to {m} before generation-2 owner b revoked it"
            );
        }
    }
    assert_eq!(bp.plan["b"]["t"].len(), 2);
}

// Upstream: github.com/twmb/franz-go/pkg/kgo/group_balancer_test.go::TestNewConsumerBalancerMalformedMetadataErrors
#[test]
fn test_new_consumer_balancer_malformed_metadata_errors() {
    let bad = vec![0u8, 0, 0, 0, 0, 2, 0, 1, b'a'];
    let res = ConsumerBalancer::from_members(vec![JoinGroupMemberInput {
        member_id: "m".into(),
        protocol_metadata: bad,
        ..Default::default()
    }]);
    assert!(res.is_err());
}

// Upstream: github.com/twmb/franz-go/pkg/kgo/group_balancer_test.go::TestNewConsumerBalancerDuplicateMemberIDs
#[test]
fn test_new_consumer_balancer_duplicate_member_ids() {
    let meta = simple_member_metadata(&["t"], 0);
    let cb = ConsumerBalancer::from_members(vec![
        JoinGroupMemberInput {
            member_id: "a".into(),
            protocol_metadata: meta.clone(),
            ..Default::default()
        },
        JoinGroupMemberInput {
            member_id: "a".into(),
            protocol_metadata: meta,
            ..Default::default()
        },
    ])
    .unwrap();
    let bp = balance_sticky(&cb, &HashMap::from([("t".into(), 2)]), false);
    let total: usize = bp
        .plan
        .values()
        .filter_map(|topics| topics.get("t"))
        .map(|ps| ps.len())
        .sum();
    assert_eq!(total, 2);
}

// Upstream: github.com/twmb/franz-go/pkg/kgo/group_balancer_test.go::TestBuildPartitionRacks
#[test]
fn test_build_partition_racks() {
    let cb = ConsumerBalancer {
        members: vec![JoinGroupMemberInput {
            member_id: "m".into(),
            ..Default::default()
        }],
        metadatas: vec![ConsumerMemberMetadata {
            topics: vec!["t1".into()],
            rack: Some("rackA".into()),
            ..Default::default()
        }],
        topics: HashSet::from(["t1".into()]),
        partition_racks: None,
    };
    let broker_racks = HashMap::from([(1, "rackA".into())]);
    let cached = HashMap::from([
        ("t1".into(), vec![(0, 1)]),
        ("t2".into(), vec![(1, 1), (0, 2), (2, 1)]),
    ]);
    let own = HashMap::from([("t4".into(), vec![1])]);
    let counts = HashMap::from([
        ("t1".into(), 1),
        ("t2".into(), 2),
        ("t3".into(), 1),
        ("t4".into(), 1),
    ]);
    let got = build_partition_racks(&cb, &broker_racks, &cached, &own, &counts).unwrap();
    let exp = HashMap::from([
        ("t1".into(), vec!["rackA".to_string()]),
        ("t2".into(), vec!["".to_string(), "rackA".to_string()]),
        ("t3".into(), vec!["".to_string()]),
        ("t4".into(), vec!["rackA".to_string()]),
    ]);
    assert_eq!(got, exp);
}

// Upstream: github.com/twmb/franz-go/pkg/kgo/group_balancer_test.go::TestNeedRackMeta
#[test]
fn test_need_rack_meta() {
    let topics = HashSet::from(["t1".to_string(), "t2".to_string()]);
    let my_topics = HashSet::from(["t1".to_string()]);
    let rack_b = ConsumerBalancer {
        members: vec![JoinGroupMemberInput {
            member_id: "m".into(),
            ..Default::default()
        }],
        metadatas: vec![ConsumerMemberMetadata {
            topics: vec!["t1".into()],
            rack: Some("rack".into()),
            ..Default::default()
        }],
        topics: topics.clone(),
        partition_racks: None,
    };
    let norack_b = ConsumerBalancer {
        members: vec![JoinGroupMemberInput {
            member_id: "m".into(),
            ..Default::default()
        }],
        metadatas: vec![ConsumerMemberMetadata {
            topics: vec!["t1".into()],
            rack: None,
            ..Default::default()
        }],
        topics: topics.clone(),
        partition_racks: None,
    };
    assert!(need_rack_meta(
        &rack_b,
        &my_topics,
        &HashSet::from(["t1".into()]),
        &topics
    ));
    assert!(!need_rack_meta(
        &rack_b,
        &my_topics,
        &HashSet::from(["t1".into(), "t2".into()]),
        &topics
    ));
    assert!(!need_rack_meta(
        &rack_b,
        &my_topics,
        &HashSet::from(["t2".into()]),
        &topics
    ));
    assert!(!need_rack_meta(
        &norack_b,
        &my_topics,
        &HashSet::from(["t1".into()]),
        &topics
    ));
}

// Not from upstream.
#[test]
fn sticky_gives_unowned_partitions_to_the_idle_member() {
    let member = |id: &str, owned: Vec<i32>| JoinGroupMemberInput {
        member_id: id.into(),
        protocol_metadata: ConsumerMemberMetadata {
            version: 3,
            topics: vec!["t".into()],
            generation: 1,
            owned_partitions: vec![OwnedPartition {
                topic: "t".into(),
                partitions: owned,
            }],
            ..Default::default()
        }
        .encode(),
        ..Default::default()
    };
    let owned: Vec<i32> = (0..10).collect();
    let cb = ConsumerBalancer::from_members(vec![member("a", owned.clone()), member("b", vec![])])
        .unwrap();
    // 10 partitions are owned by a, 10 have no owner: b can take those and nothing has to move.
    let bp = balance_sticky(&cb, &HashMap::from([("t".into(), 20)]), false);
    let mut a = bp.plan["a"]["t"].clone();
    a.sort();
    assert_eq!(a, owned);
    assert_eq!(bp.plan["b"]["t"].len(), 10);
}
