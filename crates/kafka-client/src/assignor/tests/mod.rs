//! Tests of the Java client that need private parts, ported from Apache Kafka 4.1.1. They stay under its license, see
//! `LICENSE-kafka` and `NOTICE-kafka` at the root of the crate. The others are in `tests/java/assignor.rs`.

mod range;
mod sticky;

use std::collections::{BTreeMap, BTreeSet};

use super::*;

const ALL_RACKS: [&str; 6] = ["a", "b", "c", "d", "e", "f"];

/// Who has a rack, as in Java. `NoBrokers` has racks for consumers only, `NoConsumers` for brokers only.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RackConfig {
    NoBrokers,
    NoConsumers,
    Both,
}

const RACK_CONFIGS: [RackConfig; 3] = [
    RackConfig::NoBrokers,
    RackConfig::NoConsumers,
    RackConfig::Both,
];

/// With and without racks of consumers, the brokers have them in both.
const CONSUMER_RACKS: [RackConfig; 2] = [RackConfig::NoConsumers, RackConfig::Both];

/// Members by ID. The assignor gets them listed in the order of the IDs.
type Group = BTreeMap<String, Subscription>;

fn listed(group: &Group) -> Members {
    group.clone().into_iter().collect()
}

fn tp(topic: &str, partition: i32) -> TopicPartition {
    (topic.to_owned(), partition)
}

/// `"t1-0, t2-3"`
fn parse(list: &str) -> Vec<TopicPartition> {
    list.split(", ")
        .filter(|s| !s.is_empty())
        .map(|s| {
            let (topic, partition) = s.rsplit_once('-').unwrap();
            tp(topic, partition.parse().unwrap())
        })
        .collect()
}

fn topics(names: &[&str]) -> Vec<String> {
    names.iter().map(|&n| n.to_owned()).collect()
}

fn set(partitions: &[TopicPartition]) -> BTreeSet<TopicPartition> {
    partitions.iter().cloned().collect()
}

/// Brokers with these racks, and the partitions of one topic on them, as in `AbstractPartitionAssignorTest`.
fn on_brokers(
    partitions: usize,
    replicas: usize,
    brokers: &[Option<&str>],
    next: usize,
) -> Vec<Vec<String>> {
    (0..partitions)
        .map(|i| {
            (0..replicas)
                .filter_map(|j| brokers[(i + j + next) % brokers.len()].map(str::to_owned))
                .collect()
        })
        .collect()
}

fn partition_racks(
    partitions: usize,
    replicas: usize,
    broker_racks: usize,
    next: usize,
) -> Vec<Vec<String>> {
    let brokers: Vec<Option<&str>> = if broker_racks == 0 {
        vec![None; replicas]
    } else {
        (0..broker_racks * replicas)
            .map(|i| Some(ALL_RACKS[i % broker_racks]))
            .collect()
    };
    on_brokers(partitions, replicas, &brokers, next)
}

fn racks(n: usize) -> Vec<Option<&'static str>> {
    (0..n)
        .map(|i| Some(ALL_RACKS[i % ALL_RACKS.len()]))
        .collect()
}

fn run(
    assignor: &mut Builtin,
    cluster: &Cluster,
    members: &Group,
) -> Vec<(String, Vec<TopicPartition>)> {
    assignor
        .assign(cluster, &listed(members))
        .into_iter()
        .map(|(id, a)| (id, a.partitions))
        .collect()
}

/// `verifyRackAssignment` of `AbstractPartitionAssignorTest`: consumers `consumer0..`, brokers in `broker_racks`, and
/// the assignment as sorted lists. `mismatches` counts partitions that have no replica in the rack of their owner.
#[expect(clippy::too_many_arguments)]
fn verify_rack_assignment(
    assignor: &mut Builtin,
    partitions: &[(&str, usize)],
    replicas: usize,
    broker_racks: &[Option<&str>],
    consumer_racks: &[Option<&str>],
    consumer_topics: &[&[&str]],
    owned: &[&str],
    expected: &[&str],
    mismatches: Option<usize>,
) {
    let mut cluster = Cluster::new();
    let mut next = 0;
    for &(topic, n) in partitions {
        cluster.insert(
            topic.to_owned(),
            on_brokers(n, replicas, broker_racks, next),
        );
        next += n;
    }
    let members: Group = consumer_topics
        .iter()
        .enumerate()
        .map(|(i, subscribed)| {
            let subscription = Subscription {
                topics: topics(subscribed),
                owned: owned.get(i).map_or_else(Vec::new, |o| parse(o)),
                rack: consumer_racks[i].map(str::to_owned),
                ..Default::default()
            };
            (format!("consumer{i}"), subscription)
        })
        .collect();
    let assignment = assignor.assign(&cluster, &listed(&members));
    let sorted = |a: &Assignment| {
        let mut names: Vec<String> = a
            .partitions
            .iter()
            .map(|(t, p)| format!("{t}-{p}"))
            .collect();
        names.sort();
        names.join(", ")
    };
    let actual: Vec<String> = assignment.values().map(sorted).collect();
    assert_eq!(
        actual, expected,
        "brokers {broker_racks:?}, consumers {consumer_racks:?}, {replicas} replicas"
    );

    if let Some(mismatches) = mismatches {
        let found = assignment
            .values()
            .zip(consumer_racks)
            .filter_map(|(a, rack)| Some((a, (*rack)?)))
            .flat_map(|(a, rack)| a.partitions.iter().map(move |p| (p, rack)))
            .filter(|((t, p), rack)| !cluster[t][*p as usize].iter().any(|r| r == rack))
            .count();
        assert_eq!(found, mismatches);
    }
}

/// Java: AbstractPartitionAssignorTest.testMemberInfoSortingWithoutGroupInstanceId,
/// Java: AbstractPartitionAssignorTest.testMemberInfoSortingWithAllGroupInstanceId,
/// Java: AbstractPartitionAssignorTest.testMemberInfoSortingSomeGroupInstanceId,
/// Java: AbstractPartitionAssignorTest.testMergeSortManyMemberInfo
#[test]
fn static_members_come_first() {
    let order = |members: &[(&str, Option<&str>)]| -> Vec<String> {
        let members: Group = members
            .iter()
            .map(|&(id, instance)| {
                let subscription = Subscription {
                    instance_id: instance.map(str::to_owned),
                    ..Default::default()
                };
                (id.to_owned(), subscription)
            })
            .collect();
        let cluster = Cluster::new();
        let members = listed(&members);
        let input = Input::new(&cluster, &members);
        input
            .static_first()
            .iter()
            .map(|&m| input.ids[m as usize].to_owned())
            .collect()
    };
    assert_eq!(
        order(&[("a", None), ("b", None), ("c", None)]),
        ["a", "b", "c"]
    );
    assert_eq!(
        order(&[("a", Some("y")), ("b", Some("z")), ("c", Some("x"))]),
        ["c", "a", "b"]
    );
    assert_eq!(
        order(&[("a", None), ("b", Some("y")), ("c", Some("x"))]),
        ["c", "b", "a"]
    );

    let ids: Vec<String> = (100..200).map(|i| i.to_string()).collect();
    let members: Vec<(&str, Option<&str>)> = ids
        .iter()
        .map(|id| {
            (
                id.as_str(),
                (id.as_bytes()[2] % 3 == 0).then_some(id.as_str()),
            )
        })
        .collect();
    let expected: Vec<&str> = members
        .iter()
        .filter(|m| m.1.is_some())
        .chain(members.iter().filter(|m| m.1.is_none()))
        .map(|m| m.0)
        .collect();
    assert_eq!(order(&members), expected);
}

/// Java: AbstractPartitionAssignorTest.testUseRackAwareAssignment
#[test]
fn racks_matter_only_if_they_can_make_a_difference() {
    let all: Vec<Vec<String>> = vec![topics(&["a", "b", "c"]); 10];
    let subset: Vec<Vec<String>> = (0..10).map(|i| topics(&[["a", "b", "c"][i % 3]])).collect();
    let none: Vec<Vec<String>> = Vec::new();
    let uses = |consumers: &[&str], partitions: &[Vec<String>], prefer| {
        use_racks(
            |r| consumers.contains(&r),
            partitions.iter().map(Vec::as_slice),
            prefer,
        )
    };
    for prefer in [false, true] {
        assert!(!uses(&[], &none, prefer));
        assert!(!uses(&[], &all, prefer));
        assert!(!uses(&["a", "b", "c"], &none, prefer));
        assert!(!uses(&["d"], &all, prefer));
        assert_eq!(uses(&["a", "b", "c"], &all, prefer), prefer);
        assert_eq!(uses(&["a", "b"], &all, prefer), prefer);
        assert_eq!(uses(&["a", "d"], &all, prefer), prefer);
        assert!(uses(&["a", "b", "c"], &subset, prefer));
        assert!(uses(&["a", "b"], &subset, prefer));
        assert!(uses(&["a", "d"], &subset, prefer));
    }
}

/// The orders of the Java client. The hashes come from a JVM.
#[test]
fn hashes_are_those_of_java() {
    assert_eq!(java_hash("consumer1"), 3_873_962_747);
    assert_eq!(java_hash("k\u{f6}nig-\u{1F600}"), 35_779_183);
    assert_eq!(java_hash(""), 0);
    assert_eq!(java_table_size(12), 16);
    assert_eq!(java_table_size(13), 32);
    assert_eq!(java_table_size(2000), 4096);
}

#[test]
fn nobody_gets_nothing() {
    let cluster = Cluster::from([("t".to_owned(), vec![Vec::new(); 3])]);
    for strategy in Strategy::ALL {
        assert!(Builtin::new(strategy).assign(&cluster, &[]).is_empty());
        assert_eq!(Strategy::from_name(strategy.name()), Some(strategy));
    }
}

/// `b` has all four partitions of `t`, and `d` had the first one in an older generation. It gets it back, though `a`
/// comes first. Without the topic in its subscription it must not.
#[test]
fn an_older_owner_gets_its_partition_back() {
    let cluster = Cluster::from([
        ("t".to_owned(), vec![Vec::new(); 4]),
        ("u".to_owned(), vec![Vec::new(); 1]),
    ]);
    let member = |subscribed: &[&str], owned: &str, generation| {
        let owned = parse(owned);
        Subscription {
            topics: topics(subscribed),
            user_data: Some(protocol::sticky_user_data(&owned, Some(generation))),
            owned,
            generation: Some(generation),
            ..Default::default()
        }
    };
    for (still_wanted, expected) in [(true, "d"), (false, "a")] {
        let topic = if still_wanted { "t" } else { "u" };
        let members = Group::from([
            ("a".to_owned(), member(&["t"], "", 2)),
            ("b".to_owned(), member(&["t"], "t-0, t-1, t-2, t-3", 2)),
            ("c".to_owned(), member(&["u"], "", 2)),
            ("d".to_owned(), member(&[topic], "t-0", 1)),
        ]);
        let assignment = Builtin::new(Strategy::Sticky).assign(&cluster, &listed(&members));
        let has_it: Vec<&String> = assignment
            .iter()
            .filter(|(_, a)| a.partitions.contains(&tp("t", 0)))
            .map(|(id, _)| id)
            .collect();
        assert_eq!(has_it, [expected], "{assignment:?}");
        for (id, a) in &assignment {
            assert!(
                a.partitions
                    .iter()
                    .all(|p| members[id].topics.contains(&p.0))
            );
        }
    }
}

/// Partitions move between members and back, so the order of Java's sets decides which one moves. The result is what
/// the Java client gives. The IDs are not in the same order in UTF-8 as in Java.
#[test]
fn partitions_go_back_in_the_order_of_java() {
    let cluster: Cluster = [("t0", 8), ("t1", 11), ("t2", 10), ("t3", 3), ("t4", 1)]
        .into_iter()
        .map(|(t, n)| (t.to_owned(), vec![Vec::new(); n]))
        .collect();
    let member = |id: &str, subscribed: &[&str], claims: &str, generation| {
        let subscription = Subscription {
            topics: topics(subscribed),
            user_data: Some(protocol::sticky_user_data(&parse(claims), generation)),
            generation: Some(5),
            ..Default::default()
        };
        (id.to_owned(), subscription)
    };
    let members = Group::from([
        member("a295f6e9", &["t0", "t2", "t3", "t4"], "t0-7, t3-1", Some(5)),
        member("c3", &["t2"], "", Some(5)),
        member(
            "\u{FF21}-0",
            &["t0", "t1", "t2", "t3", "t4"],
            "t0-3, t0-6, t1-9, t1-5, t1-3, t1-2, t1-4, t2-1, t2-6, t2-9, t2-7, t2-3, t3-2",
            Some(5),
        ),
        member("\u{FF21}-4", &["t2", "t3", "t4"], "", None),
        member(
            "\u{1F600}-1",
            &["t1", "t2", "t3"],
            "t0-2, t0-0, t1-0, t1-10, t2-0, t2-5, t3-0",
            Some(5),
        ),
    ]);
    let assignment = run(&mut Builtin::new(Strategy::Sticky), &cluster, &members);
    let expected = [
        "t0-7, t0-0, t0-1, t0-2, t0-4, t0-5, t0-3",
        "t2-2, t2-4, t2-0, t2-1, t2-3, t2-5",
        "t1-9, t1-5, t1-3, t1-4, t2-9, t2-7, t0-6",
        "t4-0, t2-8, t2-6, t3-0, t3-1, t3-2",
        "t1-0, t1-10, t1-1, t1-6, t1-7, t1-8, t1-2",
    ];
    for ((id, partitions), expected) in assignment.iter().zip(expected) {
        assert_eq!(set(partitions), set(&parse(expected)), "{id}");
    }
}

/// With racks and different subscriptions, Java can take another partition away in each round, for ever.
#[test]
fn a_cooperative_group_comes_to_rest() {
    let cluster: Cluster = [
        ("t0", "r0 r1,r0 r2 r0 - -"),
        ("t1", "r2,r2,r0 r1,r0,r1 r2,r1,r2 r1,r2,r0 r1 -"),
        ("t4", "r0,r1 r2,r1 r1,r1,r2"),
        ("t5", "r1,r0 r2,r2,r0 r2,r2,r0 r0,r2,r2 r0 r0,r1"),
    ]
    .into_iter()
    .map(|(topic, partitions)| {
        let racks = partitions.split(' ').map(|racks| {
            let racks = racks.split(',').filter(|&r| r != "-");
            racks.map(str::to_owned).collect()
        });
        (topic.to_owned(), racks.collect())
    })
    .collect();
    let group: [(&str, &[&str], &str, &str); 4] = [
        (
            "consumer-1-9e0fc4c11e6057f9",
            &["t1", "t4", "t5"],
            "t1-0, t1-2, t1-3, t1-4, t1-5, t4-2",
            "r2",
        ),
        (
            "consumer-3-1ff20041dc7d02ad",
            &["t0", "t1", "t4", "t5"],
            "t0-0, t0-3, t0-5, t1-1, t5-4",
            "r0",
        ),
        (
            "consumer-2-6394396215b1f03",
            &["t0", "t4", "t5"],
            "t0-1, t0-2, t0-4, t4-0, t4-1",
            "r1",
        ),
        (
            "consumer-4-dd3e894216e20f79",
            &["t5"],
            "t5-0, t5-1, t5-2, t5-3",
            "r2",
        ),
    ];

    // How often the group has to join again. A leader that forgets everything goes on as Java does.
    let rounds = |forgets: bool| {
        let mut members: Members = group
            .iter()
            .map(|&(id, subscribed, owned, rack)| {
                let subscription = Subscription {
                    topics: topics(subscribed),
                    owned: parse(owned),
                    generation: Some(1),
                    rack: Some(rack.to_owned()),
                    ..Default::default()
                };
                (id.to_owned(), subscription)
            })
            .collect();
        let mut leader = Builtin::new(Strategy::CooperativeSticky);
        for round in 0..20 {
            if forgets {
                leader = Builtin::new(Strategy::CooperativeSticky);
            }
            let assignment = leader.assign(&cluster, &members);
            let mut again = false;
            for (id, member) in &mut members {
                let got = &assignment[id.as_str()].partitions;
                again |= member.owned.iter().any(|p| !got.contains(p));
                member.owned = got.clone();
                member.generation = member.generation.map(|g| g + 1);
            }
            if !again {
                let total: usize = members.iter().map(|m| m.1.owned.len()).sum();
                assert_eq!(total, 21);
                return Some(round);
            }
        }
        None
    };
    assert_eq!(rounds(true), None);
    // The third round would be the first one again.
    assert_eq!(rounds(false), Some(2));
}

/// `Aa` and `BB` have the same hash in Java, so their order in the coordinator's list decides which of them keeps the
/// partition more.
#[test]
fn members_of_one_bucket_go_in_the_order_of_the_coordinator() {
    let cluster = Cluster::from([("t".to_owned(), vec![Vec::new(); 4])]);
    let member = |id: &str, owned: &str| {
        let subscription = Subscription {
            topics: topics(&["t"]),
            user_data: Some(protocol::sticky_user_data(&parse(owned), Some(1))),
            generation: Some(1),
            ..Default::default()
        };
        (id.to_owned(), subscription)
    };
    let (first, second) = (member("Aa", "t-0, t-1"), member("BB", "t-2, t-3"));
    let other = member("c", "");
    for (listed, keeps_both) in [
        ([first.clone(), second.clone(), other.clone()], "Aa"),
        ([second, first, other], "BB"),
    ] {
        let assignment = Builtin::new(Strategy::Sticky).assign(&cluster, &listed);
        for id in ["Aa", "BB"] {
            let expected = if id == keeps_both { 2 } else { 1 };
            assert_eq!(assignment[id].partitions.len(), expected, "{assignment:?}");
        }
    }
}

/// As the Java leader, ours remembers the highest generation that a member has named. `b` has all partitions of `t`,
/// and `p` had the first one in the generation before. A leader that has seen a later generation takes `b` for one that
/// was away as well, and then its claim is the newer one.
#[test]
fn the_leader_remembers_the_highest_generation() {
    let cluster = Cluster::from([
        ("t".to_owned(), vec![Vec::new(); 4]),
        ("u".to_owned(), vec![Vec::new(); 1]),
    ]);
    let member = |id: &str, topic: &str, owned: &str, generation| {
        let subscription = Subscription {
            topics: topics(&[topic]),
            user_data: Some(protocol::sticky_user_data(&parse(owned), Some(generation))),
            generation: Some(generation),
            ..Default::default()
        };
        (id.to_owned(), subscription)
    };
    let members = [
        member("a", "t", "", 2),
        member("b", "t", "t-0, t-1, t-2, t-3", 2),
        member("c", "u", "", 2),
        member("p", "t", "t-0", 1),
    ];
    let first_goes_to = |leader: &mut Builtin| {
        let assignment = leader.assign(&cluster, &members);
        let owner = assignment
            .iter()
            .find(|(_, a)| a.partitions.contains(&tp("t", 0)));
        owner.unwrap().0.clone()
    };
    let mut leader = Builtin::new(Strategy::Sticky);
    assert_eq!(first_goes_to(&mut leader), "p");
    leader.assign(&cluster, &[member("e", "t", "", 3)]);
    assert_eq!(first_goes_to(&mut leader), "a");
}

/// With a pattern that matches nothing, a member joins without topics. These IDs make it the first one in the order of
/// Java, which then takes all members to want the same.
#[test]
fn a_member_without_topics_gets_nothing() {
    let cluster = Cluster::from([("t".to_owned(), vec![Vec::new(); 4])]);
    for strategy in Strategy::ALL {
        let mut members = Group::new();
        for (id, subscribed) in [("a", &[][..]), ("b", &["t"]), ("c", &["t"])] {
            let subscription = Subscription {
                topics: topics(subscribed),
                ..Default::default()
            };
            members.insert(id.to_owned(), subscription);
        }
        let assignment = Builtin::new(strategy).assign(&cluster, &listed(&members));
        assert!(
            assignment["a"].partitions.is_empty(),
            "{strategy:?} {assignment:?}"
        );
        assert_eq!(assignment["b"].partitions.len(), 2);
        assert_eq!(assignment["c"].partitions.len(), 2);
    }
}

/// A topic was deleted and created again with fewer partitions, and a member still says that it has the old ones.
#[test]
fn partitions_that_are_gone_are_forgotten() {
    let cluster = Cluster::from([
        ("a".to_owned(), vec![Vec::new(); 2]),
        ("b".to_owned(), vec![Vec::new(); 2]),
    ]);
    for strategy in [Strategy::Sticky, Strategy::CooperativeSticky] {
        for second in [&["a", "b"][..], &["b"]] {
            let mut owned = parse("a-0, a-7, b-0, nothing-0");
            owned.push(tp("b", -1));
            let user_data = protocol::sticky_user_data(&owned, Some(1));
            let first = Subscription {
                topics: topics(&["a", "b"]),
                user_data: Some(user_data),
                owned,
                generation: Some(1),
                ..Default::default()
            };
            let other = Subscription {
                topics: topics(second),
                ..Default::default()
            };
            let members = Group::from([("c1".to_owned(), first), ("c2".to_owned(), other)]);
            let assignment = Builtin::new(strategy).assign(&cluster, &listed(&members));
            let mut all: Vec<TopicPartition> = assignment
                .values()
                .flat_map(|a| a.partitions.clone())
                .collect();
            // The cooperative one holds back what has to be given up first.
            if strategy == Strategy::CooperativeSticky {
                let held_back = members["c1"].owned.iter().filter(|p| {
                    let there = cluster.contains_key(&p.0) && (0..2).contains(&p.1);
                    there && !assignment["c1"].partitions.contains(p)
                });
                all.extend(held_back.cloned());
            }
            all.sort();
            assert_eq!(
                all,
                parse("a-0, a-1, b-0, b-1"),
                "{strategy:?} {assignment:?}"
            );
        }
    }
}
