//! `AbstractStickyAssignorTest`, which Java runs for both sticky assignors, and what each of them adds.

use std::collections::HashSet;

use rand::rngs::SmallRng;
use rand::{Rng, SeedableRng};

use super::super::sticky;
use super::*;

const BOTH: [Strategy; 2] = [Strategy::Sticky, Strategy::CooperativeSticky];

/// `"topic-0=consumer"`, or nothing from the general algorithm.
type Transferring = Option<Vec<(TopicPartition, String)>>;

struct Fixture {
    assignor: Builtin,
    cluster: Cluster,
    members: Group,
    replicas: usize,
    broker_racks: usize,
    consumer_rack: bool,
    next_topic: usize,
    /// Of the last assignment.
    transferring: Transferring,
    sticky: bool,
}

impl Fixture {
    fn new(strategy: Strategy, config: RackConfig) -> Self {
        let mut assignor = Builtin::new(strategy);
        assignor.prefer_rack_aware = true;
        Self {
            assignor,
            cluster: Cluster::new(),
            members: Group::new(),
            replicas: 3,
            broker_racks: if config == RackConfig::NoBrokers {
                0
            } else {
                3
            },
            consumer_rack: config != RackConfig::NoConsumers,
            next_topic: 0,
            transferring: None,
            sticky: true,
        }
    }

    /// Both assignors with each configuration of racks.
    fn all() -> impl Iterator<Item = Self> {
        BOTH.into_iter()
            .flat_map(|s| RACK_CONFIGS.map(|c| Self::new(s, c)))
    }

    fn cooperative(&self) -> bool {
        self.assignor.strategy == Strategy::CooperativeSticky
    }

    fn topic(&mut self, name: &str, partitions: usize) {
        let racks = partition_racks(
            partitions,
            self.replicas,
            self.broker_racks,
            self.next_topic,
        );
        self.next_topic += 1;
        self.cluster.insert(name.to_owned(), racks);
    }

    fn rack(&self, index: usize) -> Option<String> {
        let n = if self.broker_racks > 0 {
            self.broker_racks
        } else {
            ALL_RACKS.len()
        };
        self.consumer_rack.then(|| ALL_RACKS[index % n].to_owned())
    }

    /// A member that says nothing about what it had.
    fn join(&mut self, id: &str, subscribed: &[&str], index: usize) {
        let subscription = Subscription {
            topics: topics(subscribed),
            rack: self.rack(index),
            ..Default::default()
        };
        self.members.insert(id.to_owned(), subscription);
    }

    /// `generateUserData`: the cooperative one only knows its generation.
    fn user_data(&mut self, owned: &[TopicPartition], generation: i32) -> Option<Bytes> {
        if self.cooperative() {
            let assignment = Assignment {
                partitions: owned.to_vec(),
                user_data: None,
            };
            self.assignor.assigned(&assignment, generation);
            self.assignor.user_data(&[])
        } else {
            Some(protocol::sticky_user_data(owned, Some(generation)))
        }
    }

    /// `buildSubscriptionV2Above`: a member of version 2 or newer.
    fn v2(
        &self,
        subscribed: &[String],
        owned: &[TopicPartition],
        generation: i32,
        index: Option<usize>,
    ) -> Subscription {
        let (user_data, rack) = if self.cooperative() {
            (
                self.assignor.user_data(&[]),
                index.and_then(|i| self.rack(i)),
            )
        } else {
            (
                Some(protocol::sticky_user_data(owned, Some(generation))),
                None,
            )
        };
        Subscription {
            topics: subscribed.to_vec(),
            user_data,
            owned: owned.to_vec(),
            generation: (generation >= 0).then_some(generation),
            rack,
            ..Default::default()
        }
    }

    /// `buildSubscriptionV1`: owned partitions, but no generation in the message.
    fn v1(
        &mut self,
        subscribed: &[&str],
        owned: &[TopicPartition],
        generation: i32,
    ) -> Subscription {
        Subscription {
            topics: topics(subscribed),
            user_data: self.user_data(owned, generation),
            owned: owned.to_vec(),
            ..Default::default()
        }
    }

    fn owns(
        &mut self,
        id: &str,
        subscribed: &[&str],
        owned: &[TopicPartition],
        generation: i32,
        index: usize,
    ) {
        let subscription = self.v2(&topics(subscribed), owned, generation, Some(index));
        self.members.insert(id.to_owned(), subscription);
    }

    /// The same member says that it has what `assignment` gave it.
    fn keeps(&mut self, assignment: &Assignments, id: &str, index: usize) {
        let subscribed = self.members[id].topics.clone();
        self.resubscribes(assignment, id, &subscribed, index);
    }

    fn resubscribes(
        &mut self,
        assignment: &Assignments,
        id: &str,
        subscribed: &[String],
        index: usize,
    ) {
        let owned = assignment[id].partitions.clone();
        let subscription = self.v2(subscribed, &owned, 1, Some(index));
        self.members.insert(id.to_owned(), subscription);
    }

    fn member_data(&self, subscription: &Subscription) -> (Vec<TopicPartition>, Option<i32>) {
        let (owned, generation) = sticky::member_data(subscription, self.cooperative());
        (owned.into_owned(), generation)
    }

    fn assign(&mut self) -> Assignments {
        let members = listed(&self.members);
        let input = Input::new(&self.cluster, &members);
        let mut leader = self.assignor.leader.clone();
        let outcome = sticky::assign(
            &input,
            self.cooperative(),
            self.assignor.prefer_rack_aware,
            &mut leader,
        );
        self.sticky = outcome.sticky;
        self.transferring = outcome.transferring.map(|moving| {
            moving
                .into_iter()
                .map(|(p, member)| {
                    let t = input.topic_of[p as usize];
                    let partition = (p - input.first[t as usize]) as i32;
                    (
                        tp(input.topics[t as usize], partition),
                        input.ids[member as usize].to_owned(),
                    )
                })
                .collect()
        });
        let assignment = input.output(outcome.assignment);
        assert_eq!(
            assignment,
            self.assignor.assign(&self.cluster, &listed(&self.members))
        );
        assignment
    }

    fn assert_nothing_moved(&self) {
        assert_eq!(self.transferring, Some(Vec::new()));
    }

    fn assert_moved(&self, moved: &[(&str, &str)]) {
        let expected: Vec<_> = moved
            .iter()
            .map(|&(p, id)| (parse(p).remove(0), id.to_owned()))
            .collect();
        assert_eq!(self.transferring, Some(expected));
    }

    /// `verifyValidityAndBalance`. With the cooperative assignor, partitions that move are first taken away, so the
    /// group rebalances again until nothing moves. This changes the members and the assignment, as in Java.
    fn verify(&mut self, assignment: &mut Assignments) {
        if self.cooperative() {
            let mut rebalances = 0;
            while self.check_cooperative(assignment) {
                for (id, a) in assignment.iter() {
                    let old = &self.members[id];
                    let index = old
                        .rack
                        .as_deref()
                        .and_then(|r| ALL_RACKS.iter().position(|&a| a == r));
                    let mut new = self.v2(&old.topics, &a.partitions, 1, index);
                    if index.is_none() {
                        new.rack = None;
                    }
                    self.members.insert(id.clone(), new);
                }
                // The transfers of the first round are what a test asks about.
                let transferring = self.transferring.clone();
                *assignment = self.assign();
                self.transferring = transferring;
                rebalances += 1;
                assert!(rebalances <= 4);
            }
        }
        self.check_validity_and_balance(assignment);
    }

    /// Whether something was revoked. Nothing may go to a member in the same round.
    fn check_cooperative(&self, assignment: &Assignments) -> bool {
        let mut added = BTreeSet::new();
        let mut revoked = BTreeSet::new();
        for (id, a) in assignment {
            let owned = set(&self.members[id].owned);
            let assigned = set(&a.partitions);
            revoked.extend(owned.difference(&assigned).cloned());
            added.extend(assigned.difference(&owned).cloned());
        }
        assert!(added.is_disjoint(&revoked), "{added:?} {revoked:?}");
        !revoked.is_empty()
    }

    fn check_validity_and_balance(&self, assignment: &Assignments) {
        assert_eq!(assignment.len(), self.members.len());
        for (id, a) in assignment {
            for (topic, _) in &a.partitions {
                assert!(self.members[id].topics.contains(topic), "{id} gets {topic}");
            }
        }
        let mut seen = HashSet::new();
        for p in assignment.values().flat_map(|a| &a.partitions) {
            assert!(seen.insert(p), "{p:?} twice");
        }
        // Of two members whose sizes differ by more than one, none has a topic that the other has.
        let list: Vec<(usize, BTreeSet<&str>)> = assignment
            .values()
            .map(|a| {
                (
                    a.partitions.len(),
                    a.partitions.iter().map(|p| p.0.as_str()).collect(),
                )
            })
            .collect();
        for (i, (n, topics)) in list.iter().enumerate() {
            for (m, others) in &list[i + 1..] {
                if n.abs_diff(*m) > 1 {
                    assert!(topics.is_disjoint(others), "{n} and {m}: {assignment:?}");
                }
            }
        }
    }
}

fn is_fully_balanced(assignment: &Assignments) -> bool {
    let sizes = assignment.values().map(|a| a.partitions.len());
    sizes.clone().max().unwrap_or(0) - sizes.min().unwrap_or(0) <= 1
}

fn gets(assignment: &Assignments, id: &str) -> Vec<TopicPartition> {
    assignment[id].partitions.clone()
}

fn assert_gets(assignment: &Assignments, id: &str, expected: &str) {
    assert_eq!(
        gets(assignment, id),
        parse(expected),
        "{id}: {assignment:?}"
    );
}

fn assert_gets_set(assignment: &Assignments, id: &str, expected: &str) {
    assert_eq!(
        set(&gets(assignment, id)),
        set(&parse(expected)),
        "{id}: {assignment:?}"
    );
}

/// `getTopicName` and `getConsumerName`: numbers with leading zeros.
fn name(prefix: &str, i: usize, max: usize) -> String {
    format!("{prefix}{i:0width$}", width = max.to_string().len())
}

fn refs(list: &[String]) -> Vec<&str> {
    list.iter().map(String::as_str).collect()
}

/// Java: AbstractStickyAssignorTest.testMemberData
#[test]
fn member_data_of_all_versions() {
    for strategy in BOTH {
        let mut t = Fixture::new(strategy, RackConfig::NoBrokers);
        let owned = parse("topic1-0, topic2-1");
        let mut subscriptions = vec![
            t.v1(&["topic"], &owned, 1),
            t.v2(&topics(&["topic"]), &owned, 1, Some(2)),
        ];
        // Version 0 has all in the user data, which the cooperative one never wrote.
        if !t.cooperative() {
            subscriptions.push(Subscription {
                topics: topics(&["topic"]),
                user_data: Some(protocol::sticky_user_data(&owned, Some(1))),
                ..Default::default()
            });
        }
        for subscription in subscriptions {
            assert_eq!(
                t.member_data(&subscription),
                (owned.clone(), Some(1)),
                "{subscription:?}"
            );
        }
    }
}

/// Java: AbstractStickyAssignorTest.testOneConsumerNoTopic, AbstractStickyAssignorTest.testOneConsumerNonexistentTopic,
/// Java: AbstractStickyAssignorTest.testOneConsumerOneTopic, AbstractStickyAssignorTest.testOneConsumerMultipleTopics
#[test]
fn one_consumer() {
    for mut t in Fixture::all() {
        t.join("consumer", &[], 0);
        let mut a = t.assign();
        assert_gets(&a, "consumer", "");
        t.assert_nothing_moved();
        t.verify(&mut a);

        t.join("consumer", &["topic"], 0);
        t.topic("topic", 0);
        let mut a = t.assign();
        assert_gets(&a, "consumer", "");
        t.assert_nothing_moved();
        t.verify(&mut a);

        t.topic("topic", 3);
        let mut a = t.assign();
        assert_gets(&a, "consumer", "topic-0, topic-1, topic-2");
        t.assert_nothing_moved();
        t.verify(&mut a);

        t.cluster.clear();
        t.topic("topic1", 1);
        t.topic("topic2", 2);
        t.join("consumer", &["topic1", "topic2"], 0);
        let mut a = t.assign();
        assert_gets(&a, "consumer", "topic1-0, topic2-0, topic2-1");
        t.assert_nothing_moved();
        t.verify(&mut a);
        assert!(is_fully_balanced(&a));
    }
}

/// Java: AbstractStickyAssignorTest.testOnlyAssignsPartitionsFromSubscribedTopics
#[test]
fn only_subscribed_topics() {
    for mut t in Fixture::all() {
        t.topic("topic", 2);
        t.owns(
            "consumer",
            &["topic"],
            &parse("topic-0, topic-1, other-0, other-1"),
            1,
            0,
        );
        let mut a = t.assign();
        assert_gets(&a, "consumer", "topic-0, topic-1");
        t.assert_nothing_moved();
        t.verify(&mut a);
        assert!(is_fully_balanced(&a));
    }
}

/// Java: AbstractStickyAssignorTest.testTwoConsumersOneTopicOnePartition,
/// Java: AbstractStickyAssignorTest.testTwoConsumersOneTopicTwoPartitions,
/// Java: AbstractStickyAssignorTest.testTwoConsumersTwoTopicsSixPartitions
#[test]
fn two_consumers() {
    for mut t in Fixture::all() {
        t.topic("topic", 1);
        t.join("consumer1", &["topic"], 0);
        t.join("consumer2", &["topic"], 1);
        let mut a = t.assign();
        t.assert_nothing_moved();
        t.verify(&mut a);
        assert!(is_fully_balanced(&a));

        t.topic("topic", 2);
        let mut a = t.assign();
        assert_gets(&a, "consumer1", "topic-0");
        assert_gets(&a, "consumer2", "topic-1");
        t.assert_nothing_moved();
        t.verify(&mut a);

        t.cluster.clear();
        t.topic("topic1", 3);
        t.topic("topic2", 3);
        t.join("consumer1", &["topic1", "topic2"], 0);
        t.join("consumer2", &["topic1", "topic2"], 1);
        let mut a = t.assign();
        assert_gets(&a, "consumer1", "topic1-0, topic1-2, topic2-1");
        assert_gets(&a, "consumer2", "topic1-1, topic2-0, topic2-2");
        t.assert_nothing_moved();
        t.verify(&mut a);
        assert!(is_fully_balanced(&a));
    }
}

/// Java: AbstractStickyAssignorTest.testMultipleConsumersMixedTopicSubscriptions
#[test]
fn mixed_subscriptions() {
    for mut t in Fixture::all() {
        t.topic("topic1", 3);
        t.topic("topic2", 2);
        t.join("consumer1", &["topic1"], 0);
        t.join("consumer2", &["topic1", "topic2"], 1);
        t.join("consumer3", &["topic1"], 2);
        let mut a = t.assign();
        assert_gets(&a, "consumer1", "topic1-0, topic1-2");
        assert_gets(&a, "consumer2", "topic2-0, topic2-1");
        assert_gets(&a, "consumer3", "topic1-1");
        assert_eq!(t.transferring, None);
        t.verify(&mut a);
        assert!(is_fully_balanced(&a));
    }
}

/// Java: AbstractStickyAssignorTest.testConsumerOwningMinQuotaExpectedMaxQuota,
/// Java: AbstractStickyAssignorTest.testAllConsumersAreUnderMinQuota
#[test]
fn quotas_are_filled_up() {
    for mut t in Fixture::all() {
        t.topic("topic1", 2);
        t.topic("topic2", 3);
        let both = ["topic1", "topic2"];
        t.owns("consumer1", &both, &parse("topic1-0, topic2-1"), 1, 0);
        t.owns("consumer2", &both, &parse("topic1-1, topic2-2"), 1, 1);
        let mut a = t.assign();
        assert_gets(&a, "consumer1", "topic1-0, topic2-1, topic2-0");
        assert_gets(&a, "consumer2", "topic1-1, topic2-2");
        t.assert_nothing_moved();
        t.verify(&mut a);

        t.owns("consumer1", &both, &parse("topic1-0"), 1, 0);
        t.owns("consumer2", &both, &parse("topic1-1"), 1, 1);
        t.owns("consumer3", &both, &[], 1, 2);
        let mut a = t.assign();
        t.assert_nothing_moved();
        t.verify(&mut a);
        assert_gets(&a, "consumer1", "topic1-0, topic2-1");
        assert_gets(&a, "consumer2", "topic1-1, topic2-2");
        assert_gets(&a, "consumer3", "topic2-0");
        assert!(is_fully_balanced(&a));
    }
}

/// Java: AbstractStickyAssignorTest.testMaxQuotaConsumerMoreThanNumExpectedMaxCapacityMembers
#[test]
fn more_members_at_the_maximum_than_may_be() {
    for mut t in Fixture::all() {
        t.topic("topic1", 2);
        t.topic("topic2", 2);
        let both = ["topic1", "topic2"];
        t.owns("consumer1", &both, &parse("topic1-0, topic2-0"), 1, 0);
        t.owns("consumer2", &both, &parse("topic1-1, topic2-1"), 1, 1);
        t.owns("consumer3", &both, &[], 1, 2);
        let mut a = t.assign();
        t.assert_moved(&[("topic2-0", "consumer3")]);
        t.verify(&mut a);
        assert_gets(&a, "consumer1", "topic1-0");
        assert_gets(&a, "consumer2", "topic1-1, topic2-1");
        assert_gets(&a, "consumer3", "topic2-0");
        assert!(is_fully_balanced(&a));
    }
}

/// Java: AbstractStickyAssignorTest.testAddRemoveConsumerOneTopic
#[test]
fn a_consumer_comes_and_goes() {
    for mut t in Fixture::all() {
        t.topic("topic", 3);
        t.join("consumer1", &["topic"], 0);
        let mut a = t.assign();
        assert_gets(&a, "consumer1", "topic-0, topic-1, topic-2");
        t.verify(&mut a);

        t.keeps(&a, "consumer1", 0);
        t.owns("consumer2", &["topic"], &[], 1, 1);
        let mut a = t.assign();
        t.assert_moved(&[("topic-2", "consumer2")]);
        t.verify(&mut a);
        assert_gets(&a, "consumer1", "topic-0, topic-1");
        assert_gets(&a, "consumer2", "topic-2");

        t.members.remove("consumer1");
        t.keeps(&a, "consumer2", 1);
        let mut a = t.assign();
        assert_gets_set(&a, "consumer2", "topic-0, topic-1, topic-2");
        t.assert_nothing_moved();
        t.verify(&mut a);
    }
}

/// Java: AbstractStickyAssignorTest.testTopicBalanceAfterReassignment
#[test]
fn topics_stay_balanced() {
    for mut t in Fixture::all() {
        t.topic("topic1", 12);
        t.topic("topic2", 12);
        let both = ["topic1", "topic2"];
        let ids = ["consumer1", "consumer2", "consumer3", "consumer4"];
        let each = |a: &Assignments, n: usize| {
            for (id, assignment) in a {
                for topic in both {
                    let count = assignment
                        .partitions
                        .iter()
                        .filter(|p| p.0 == topic)
                        .count();
                    assert_eq!(count, n, "{id} {topic}");
                }
            }
            assert!(is_fully_balanced(a));
        };
        t.join(ids[0], &both, 0);
        let mut a = t.assign();
        t.assert_nothing_moved();
        t.verify(&mut a);
        each(&a, 12);

        t.keeps(&a, ids[0], 0);
        t.owns(ids[1], &both, &[], 1, 1);
        let mut a = t.assign();
        t.verify(&mut a);
        each(&a, 6);

        t.keeps(&a, ids[0], 0);
        t.keeps(&a, ids[1], 1);
        t.owns(ids[2], &both, &[], 1, 2);
        t.owns(ids[3], &both, &[], 1, 3);
        let mut a = t.assign();
        t.verify(&mut a);
        each(&a, 3);

        t.members.remove(ids[0]);
        t.members.remove(ids[1]);
        t.keeps(&a, ids[2], 2);
        t.keeps(&a, ids[3], 3);
        let mut a = t.assign();
        t.assert_nothing_moved();
        t.verify(&mut a);
        each(&a, 6);
    }
}

/// Java: AbstractStickyAssignorTest.testAddRemoveTwoConsumersTwoTopics
#[test]
fn two_consumers_come_and_go() {
    for mut t in Fixture::all() {
        t.topic("topic1", 3);
        t.topic("topic2", 4);
        let both = ["topic1", "topic2"];
        t.join("consumer1", &both, 0);
        t.join("consumer2", &both, 1);
        let mut a = t.assign();
        assert_gets(&a, "consumer1", "topic1-0, topic1-2, topic2-1, topic2-3");
        assert_gets(&a, "consumer2", "topic1-1, topic2-0, topic2-2");
        t.assert_nothing_moved();
        t.verify(&mut a);

        t.keeps(&a, "consumer1", 0);
        t.keeps(&a, "consumer2", 1);
        t.owns("consumer3", &both, &[], 1, 2);
        t.owns("consumer4", &both, &[], 1, 3);
        let mut a = t.assign();
        t.assert_moved(&[
            ("topic1-2", "consumer3"),
            ("topic2-2", "consumer4"),
            ("topic2-3", "consumer3"),
        ]);
        t.verify(&mut a);
        assert_gets(&a, "consumer1", "topic1-0, topic2-1");
        assert_gets(&a, "consumer2", "topic2-0, topic1-1");
        assert_gets(&a, "consumer3", "topic1-2, topic2-3");
        assert_gets(&a, "consumer4", "topic2-2");

        t.members.remove("consumer1");
        t.members.remove("consumer2");
        t.keeps(&a, "consumer3", 2);
        t.keeps(&a, "consumer4", 3);
        let mut a = t.assign();
        assert_gets(&a, "consumer3", "topic1-2, topic2-3, topic1-0, topic2-1");
        assert_gets(&a, "consumer4", "topic2-2, topic1-1, topic2-0");
        t.assert_nothing_moved();
        t.verify(&mut a);
        assert!(is_fully_balanced(&a));
    }
}

/// Java: AbstractStickyAssignorTest.testPoorRoundRobinAssignmentScenario
#[test]
fn where_round_robin_does_badly() {
    for mut t in Fixture::all() {
        for i in 1..=5 {
            t.topic(&format!("topic{i}"), (i % 2) + 1);
        }
        let all = ["topic1", "topic2", "topic3", "topic4", "topic5"];
        let odd = ["topic1", "topic3", "topic5"];
        t.join("consumer1", &all, 0);
        t.join("consumer2", &odd, 1);
        t.join("consumer3", &odd, 2);
        t.join("consumer4", &all, 3);
        let mut a = t.assign();
        t.verify(&mut a);
    }
}

/// Java: AbstractStickyAssignorTest.testAddRemoveTopicTwoConsumers
#[test]
fn a_topic_comes_and_goes() {
    for mut t in Fixture::all() {
        t.topic("topic", 3);
        t.join("consumer1", &["topic"], 0);
        t.join("consumer2", &["topic"], 1);
        let mut a = t.assign();
        t.assert_nothing_moved();
        t.verify(&mut a);
        assert!(is_fully_balanced(&a));
        let (first1, first2) = (set(&gets(&a, "consumer1")), set(&gets(&a, "consumer2")));
        assert_eq!(first1.len() + first2.len(), 3);

        t.topic("topic2", 3);
        let both = topics(&["topic", "topic2"]);
        t.resubscribes(&a, "consumer1", &both, 0);
        t.resubscribes(&a, "consumer2", &both, 1);
        let mut a = t.assign();
        t.assert_nothing_moved();
        t.verify(&mut a);
        let (second1, second2) = (set(&gets(&a, "consumer1")), set(&gets(&a, "consumer2")));
        assert_eq!((second1.len(), second2.len()), (3, 3));
        assert!(second1.is_superset(&first1) && second2.is_superset(&first2));

        t.cluster.remove("topic");
        let one = topics(&["topic2"]);
        t.resubscribes(&a, "consumer1", &one, 0);
        t.resubscribes(&a, "consumer2", &one, 1);
        let mut a = t.assign();
        t.assert_nothing_moved();
        t.verify(&mut a);
        assert!(is_fully_balanced(&a));
        let (third1, third2) = (set(&gets(&a, "consumer1")), set(&gets(&a, "consumer2")));
        assert_eq!(third1.len() + third2.len(), 3);
        assert!(second1.is_superset(&third1) && second2.is_superset(&third2));
    }
}

/// Java: AbstractStickyAssignorTest.testReassignmentAfterOneConsumerLeaves
#[test]
fn a_consumer_of_many_leaves() {
    for mut t in Fixture::all() {
        for i in 1..20 {
            t.topic(&name("t", i, 20), i);
        }
        for i in 1..20 {
            let subscribed: Vec<String> = (1..=i).map(|j| name("t", j, 20)).collect();
            t.join(&name("c", i, 20), &refs(&subscribed), i);
        }
        let mut a = t.assign();
        t.verify(&mut a);
        for i in 1..20 {
            t.keeps(&a, &name("c", i, 20), i);
        }
        t.members.remove("c10");
        let mut a = t.assign();
        t.verify(&mut a);
        assert!(t.sticky);
    }
}

/// Java: AbstractStickyAssignorTest.testReassignmentAfterOneConsumerAdded
#[test]
fn a_consumer_of_many_joins() {
    for mut t in Fixture::all() {
        t.topic("topic", 20);
        for i in 1..10 {
            t.join(&name("c", i, 10), &["topic"], i);
        }
        let mut a = t.assign();
        t.assert_nothing_moved();
        t.verify(&mut a);
        t.join("c10", &["topic"], 10);
        let mut a = t.assign();
        t.assert_nothing_moved();
        t.verify(&mut a);
    }
}

/// Java: AbstractStickyAssignorTest.testSameSubscriptions
#[test]
fn same_subscriptions_of_many_topics() {
    for mut t in Fixture::all() {
        for i in 1..15 {
            t.topic(&name("t", i, 15), i);
        }
        let subscribed: Vec<String> = (1..15).map(|j| name("t", j, 15)).collect();
        for i in 1..9 {
            t.join(&name("c", i, 9), &refs(&subscribed), i);
        }
        let mut a = t.assign();
        t.assert_nothing_moved();
        t.verify(&mut a);
        for i in 1..9 {
            t.keeps(&a, &name("c", i, 9), i);
        }
        t.members.remove("c5");
        let mut a = t.assign();
        t.assert_nothing_moved();
        t.verify(&mut a);
    }
}

/// Java gives them 30 and 90 seconds. These take some seconds without optimization.
fn large(
    strategy: Strategy,
    config: RackConfig,
    topic_count: usize,
    partitions: usize,
    consumers: usize,
    subscribed: impl Fn(usize, &[String]) -> Vec<String>,
) {
    let mut t = Fixture::new(strategy, config);
    let names: Vec<String> = (0..topic_count)
        .map(|i| name("t", i, topic_count))
        .collect();
    for n in &names {
        t.topic(n, partitions);
    }
    for i in 0..consumers {
        let topics = subscribed(i, &names);
        t.join(&name("c", i, consumers), &refs(&topics), i);
    }
    let a = t.assignor.assign(&t.cluster, &listed(&t.members));
    for i in 1..consumers {
        t.keeps(&a, &name("c", i, consumers), i);
    }
    t.assignor.assign(&t.cluster, &listed(&t.members));
}

/// Java: AbstractStickyAssignorTest.testLargeAssignmentAndGroupWithUniformSubscription,
/// Java: StickyAssignorTest.testLargeAssignmentAndGroupWithUniformSubscription
#[test]
fn large_group_with_equal_subscriptions() {
    for strategy in BOTH {
        // A million partitions without racks.
        large(
            strategy,
            RackConfig::NoConsumers,
            500,
            2000,
            2000,
            |_, all| all.to_vec(),
        );
        large(strategy, RackConfig::Both, 50, 2000, 2000, |_, all| {
            all.to_vec()
        });
    }
}

/// Java: AbstractStickyAssignorTest.testLargeAssignmentAndGroupWithNonEqualSubscription
#[test]
fn large_group_with_one_different_subscription() {
    for strategy in BOTH {
        for config in CONSUMER_RACKS {
            let count = if config == RackConfig::NoConsumers {
                500
            } else {
                50
            };
            large(strategy, config, count, 2000, 2000, |i, all| {
                if i == 1999 {
                    all[..1].to_vec()
                } else {
                    all.to_vec()
                }
            });
        }
    }
}

/// Java: AbstractStickyAssignorTest.testAssignmentAndGroupWithNonEqualSubscriptionNotTimeout
#[test]
fn large_group_with_two_kinds_of_subscriptions() {
    for strategy in BOTH {
        for config in CONSUMER_RACKS {
            let count = if config == RackConfig::NoConsumers {
                100
            } else {
                50
            };
            large(strategy, config, count, 200, 500, |i, all| {
                let half = all.len() / 2;
                if i % 4 == 0 {
                    all[..half].to_vec()
                } else {
                    all[half..].to_vec()
                }
            });
        }
    }
}

/// Java: AbstractStickyAssignorTest.testSubscriptionNotEqualAndAssignSamePartitionWith3Generation
#[test]
fn one_partition_claimed_in_three_generations() {
    for strategy in BOTH {
        let mut t = Fixture::new(strategy, RackConfig::NoBrokers);
        t.topic("topic", 6);
        t.topic("topic1", 1);
        for [g1, g2, g3] in [
            [1, 2, 3],
            [1, 3, 2],
            [2, 1, 3],
            [2, 3, 1],
            [3, 1, 2],
            [3, 2, 1],
        ] {
            t.owns("consumer1", &["topic"], &parse("topic-0, topic-2"), g1, 0);
            t.owns(
                "consumer2",
                &["topic"],
                &parse("topic-1, topic-2, topic-3"),
                g2,
                1,
            );
            t.owns(
                "consumer3",
                &["topic"],
                &parse("topic-2, topic-4, topic-5"),
                g3,
                2,
            );
            t.owns("consumer4", &["topic1"], &parse("topic1-0"), 2, 3);
            let a = t.assign();
            let all: Vec<&TopicPartition> = a.values().flat_map(|a| &a.partitions).collect();
            assert_eq!(all.len(), all.iter().collect::<HashSet<_>>().len(), "{a:?}");
            assert!(
                a.values().all(|a| (1..=2).contains(&a.partitions.len())),
                "{a:?}"
            );
        }
    }
}

/// Java: AbstractStickyAssignorTest.testLargeAssignmentWithMultipleConsumersLeavingAndRandomSubscription
#[test]
fn many_consumers_leave() {
    let mut rng = SmallRng::seed_from_u64(1);
    for strategy in BOTH {
        for config in CONSUMER_RACKS {
            let mut t = Fixture::new(strategy, config);
            for i in 0..40 {
                let n = rng.gen_range(1..=10);
                t.topic(&name("t", i, 40), n);
            }
            for i in 0..200 {
                // As in Java, where the bound of the loop is drawn again each time.
                let mut subscribed = Vec::new();
                let mut j = 0;
                while j < rng.gen_range(0..20) {
                    subscribed.push(name("t", rng.gen_range(0..40), 40));
                    j += 1;
                }
                t.join(&name("c", i, 200), &refs(&subscribed), i);
            }
            let mut a = t.assign();
            t.verify(&mut a);
            for i in 1..200 {
                t.keeps(&a, &name("c", i, 200), i);
            }
            for _ in 0..50 {
                t.members.remove(&name("c", rng.gen_range(0..200), 200));
            }
            let mut a = t.assign();
            t.verify(&mut a);
            assert!(t.sticky);
        }
    }
}

/// Java: AbstractStickyAssignorTest.testNewSubscription
#[test]
fn a_new_subscription() {
    for mut t in Fixture::all() {
        for i in 1..5 {
            t.topic(&name("t", i, 5), 1);
        }
        for i in 0..3usize {
            let subscribed: Vec<String> = (i..(3 * i).saturating_sub(1))
                .map(|j| name("t", j, 5))
                .collect();
            t.join(&name("c", i, 3), &refs(&subscribed), i);
        }
        let mut a = t.assign();
        t.verify(&mut a);
        t.members
            .get_mut("c0")
            .unwrap()
            .topics
            .push("t1".to_owned());
        let mut a = t.assign();
        t.verify(&mut a);
        assert!(t.sticky);
    }
}

/// Java: AbstractStickyAssignorTest.testMoveExistingAssignments
#[test]
fn existing_assignments_move() {
    for mut t in Fixture::all() {
        for i in 1..=6 {
            t.topic(&format!("topic{i}"), 1);
        }
        t.owns("consumer1", &["topic1", "topic2"], &parse("topic1-0"), 1, 0);
        let second = ["topic1", "topic2", "topic3", "topic4"];
        t.owns("consumer2", &second, &parse("topic2-0, topic3-0"), 1, 1);
        let third = ["topic2", "topic3", "topic4", "topic5", "topic6"];
        t.owns(
            "consumer3",
            &third,
            &parse("topic4-0, topic5-0, topic6-0"),
            1,
            2,
        );
        let mut a = t.assign();
        assert_eq!(t.transferring, None);
        t.verify(&mut a);
    }
}

/// Java: AbstractStickyAssignorTest.testStickiness
#[test]
fn partitions_stay() {
    for mut t in Fixture::all() {
        t.topic("topic1", 3);
        let ids = ["consumer1", "consumer2", "consumer3", "consumer4"];
        for (i, id) in ids.iter().enumerate() {
            t.join(id, &["topic1"], i);
        }
        let mut a = t.assign();
        t.assert_nothing_moved();
        t.verify(&mut a);
        assert!(a.values().all(|a| a.partitions.len() <= 1));
        let before = a.clone();

        t.members.remove("consumer1");
        for (i, id) in ids.iter().enumerate().skip(1) {
            t.keeps(&a, id, i);
        }
        let mut a = t.assign();
        t.assert_nothing_moved();
        t.verify(&mut a);
        for (id, assignment) in &a {
            assert_eq!(assignment.partitions.len(), 1);
            let had = &before[id].partitions;
            assert!(
                had.iter().all(|p| assignment.partitions.contains(p)),
                "{id}"
            );
        }
    }
}

/// Java: AbstractStickyAssignorTest.testAssignmentUpdatedForDeletedTopic
#[test]
fn a_deleted_topic() {
    for mut t in Fixture::all() {
        t.topic("topic1", 1);
        t.topic("topic3", 100);
        t.join("consumer", &["topic1", "topic2", "topic3"], 0);
        let a = t.assign();
        t.assert_nothing_moved();
        assert_eq!(a["consumer"].partitions.len(), 101);
    }
}

/// Java: AbstractStickyAssignorTest.testNoExceptionThrownWhenOnlySubscribedTopicDeleted
#[test]
fn the_only_topic_is_deleted() {
    for mut t in Fixture::all() {
        t.topic("topic", 3);
        t.join("consumer", &["topic"], 0);
        let a = t.assign();
        t.assert_nothing_moved();
        t.keeps(&a, "consumer", 0);
        t.cluster.clear();
        let a = t.assign();
        t.assert_nothing_moved();
        assert_gets(&a, "consumer", "");
    }
}

/// Java: AbstractStickyAssignorTest.testReassignmentWithRandomSubscriptionsAndChanges
#[test]
fn random_subscriptions_change() {
    let mut rng = SmallRng::seed_from_u64(2);
    for strategy in BOTH {
        for config in RACK_CONFIGS {
            for _round in 0..100 {
                let mut t = Fixture::new(strategy, config);
                t.assignor.prefer_rack_aware = false;
                let count = rng.gen_range(10..20);
                let names: Vec<String> = (0..count).map(|i| name("t", i, 20)).collect();
                for (i, n) in names.iter().enumerate() {
                    t.topic(n, i + 1);
                }
                let sublist = |rng: &mut SmallRng| {
                    let mut list = names.clone();
                    for _ in 0..rng.gen_range(0..names.len()) {
                        list.remove(rng.gen_range(0..list.len()));
                    }
                    list
                };
                let consumers = rng.gen_range(20..40);
                for i in 0..consumers {
                    let subscribed = sublist(&mut rng);
                    t.join(&name("c", i, 40), &refs(&subscribed), i);
                }
                let mut a = t.assign();
                t.verify(&mut a);
                t.members.clear();
                for i in 0..consumers {
                    let subscribed = sublist(&mut rng);
                    let owned = a[&name("c", i, 40)].partitions.clone();
                    let subscription = t.v2(&subscribed, &owned, 1, Some(i));
                    t.members.insert(name("c", i, 40), subscription);
                }
                let mut a = t.assign();
                t.verify(&mut a);
                assert!(t.sticky);
            }
        }
    }
}

/// Java: AbstractStickyAssignorTest.testAllConsumersReachExpectedQuotaAndAreConsideredFilled
#[test]
fn all_reach_their_quota() {
    for mut t in Fixture::all() {
        t.topic("topic", 4);
        t.owns("consumer1", &["topic"], &parse("topic-0, topic-1"), 1, 0);
        t.owns("consumer2", &["topic"], &parse("topic-2"), 1, 1);
        t.owns("consumer3", &["topic"], &[], 1, 2);
        let mut a = t.assign();
        assert_gets(&a, "consumer1", "topic-0, topic-1");
        assert_gets(&a, "consumer2", "topic-2");
        assert_gets(&a, "consumer3", "topic-3");
        t.assert_nothing_moved();
        t.verify(&mut a);
        assert!(is_fully_balanced(&a));
    }
}

/// Java: AbstractStickyAssignorTest.testOwnedPartitionsAreInvalidatedForConsumerWithStaleGeneration,
/// Java: AbstractStickyAssignorTest.testOwnedPartitionsAreInvalidatedForConsumerWithNoGeneration
#[test]
fn older_claims_lose() {
    for older in [9, -1] {
        for mut t in Fixture::all() {
            t.topic("topic", 3);
            t.topic("topic2", 3);
            let both = ["topic", "topic2"];
            let owned = parse("topic-0, topic-2, topic2-1");
            t.owns("consumer1", &both, &owned, 10, 0);
            t.owns("consumer2", &both, &owned, older, 1);
            let mut a = t.assign();
            assert_gets_set(&a, "consumer1", "topic-0, topic-2, topic2-1");
            assert_gets_set(&a, "consumer2", "topic-1, topic2-0, topic2-2");
            t.assert_nothing_moved();
            t.verify(&mut a);
            assert!(is_fully_balanced(&a));
        }
    }
}

/// Java: AbstractStickyAssignorTest.testPartitionsTransferringOwnershipIncludeThePartitionClaimedByMultipleConsumersInSameGeneration
#[test]
fn a_partition_claimed_twice_is_in_transfer() {
    for mut t in Fixture::all() {
        t.topic("topic", 3);
        t.owns("consumer1", &["topic"], &parse("topic-0, topic-1"), 1, 0);
        t.owns("consumer2", &["topic"], &parse("topic-0, topic-2"), 1, 1);
        t.owns("consumer3", &["topic"], &[], 1, 2);
        let mut a = t.assign();
        t.assert_moved(&[("topic-0", "consumer3")]);
        t.verify(&mut a);
        assert_gets(&a, "consumer1", "topic-1");
        assert_gets(&a, "consumer2", "topic-2");
        assert_gets(&a, "consumer3", "topic-0");
        assert!(is_fully_balanced(&a));
    }
}

/// Java: AbstractStickyAssignorTest.testEnsurePartitionsAssignedToHighestGeneration
#[test]
fn the_highest_generation_wins() {
    for mut t in Fixture::all() {
        let three = ["topic", "topic2", "topic3"];
        for name in three {
            t.topic(name, 3);
        }
        t.owns(
            "consumer1",
            &three,
            &parse("topic-0, topic2-0, topic3-0"),
            10,
            0,
        );
        t.owns(
            "consumer2",
            &three,
            &parse("topic-1, topic2-1, topic3-1"),
            9,
            1,
        );
        t.owns(
            "consumer3",
            &three,
            &parse("topic2-1, topic3-0, topic3-2"),
            8,
            1,
        );
        let mut a = t.assign();
        assert_gets_set(&a, "consumer1", "topic-0, topic2-0, topic3-0");
        assert_gets_set(&a, "consumer2", "topic-1, topic2-1, topic3-1");
        assert_gets_set(&a, "consumer3", "topic-2, topic2-2, topic3-2");
        t.assert_nothing_moved();
        t.verify(&mut a);
        assert!(is_fully_balanced(&a));
    }
}

/// Java: AbstractStickyAssignorTest.testNoReassignmentOnCurrentMembers
#[test]
fn current_members_keep_theirs() {
    for mut t in Fixture::all() {
        for name in ["topic", "topic1", "topic2", "topic3"] {
            t.topic(name, 3);
        }
        let four = ["topic", "topic2", "topic3", "topic1"];
        t.owns("consumer1", &four, &[], -1, 0);
        t.owns(
            "consumer2",
            &four,
            &parse("topic-0, topic2-0, topic1-0"),
            9,
            1,
        );
        t.owns(
            "consumer3",
            &four,
            &parse("topic3-2, topic2-2, topic1-1"),
            8,
            2,
        );
        t.owns(
            "consumer4",
            &four,
            &parse("topic3-1, topic-1, topic-2"),
            7,
            3,
        );
        let mut a = t.assign();
        assert_gets_set(&a, "consumer1", "topic1-2, topic2-1, topic3-0");
        t.assert_nothing_moved();
        t.verify(&mut a);
        assert!(is_fully_balanced(&a));
    }
}

/// Java: AbstractStickyAssignorTest.testOwnedPartitionsAreInvalidatedForConsumerWithMultipleGeneration
#[test]
fn only_newer_claims_count() {
    for mut t in Fixture::all() {
        t.topic("topic", 3);
        t.topic("topic2", 3);
        let both = ["topic", "topic2"];
        t.owns(
            "consumer1",
            &both,
            &parse("topic-0, topic2-1, topic-1"),
            10,
            0,
        );
        t.owns(
            "consumer2",
            &both,
            &parse("topic-0, topic2-1, topic2-2"),
            8,
            1,
        );
        let mut a = t.assign();
        assert_gets_set(&a, "consumer1", "topic-0, topic2-1, topic-1");
        assert_gets_set(&a, "consumer2", "topic-2, topic2-2, topic2-0");
        t.assert_nothing_moved();
        t.verify(&mut a);
        assert!(is_fully_balanced(&a));
    }
}

const ALL3: &[&str] = &["t1", "t2", "t3"];
const NOT_T2: &[&str] = &["t1", "t3"];
const THREE_TOPICS: &[(&str, usize)] = &[("t1", 6), ("t2", 7), ("t3", 2)];
const OWNED: &[&str] = &[
    "t1-0, t1-1, t1-2, t1-3, t1-4",
    "t1-5, t2-0, t2-1, t2-2, t2-3",
    "t2-4, t2-5, t2-6, t3-0, t3-1",
];

/// The rack tests of one assignor.
struct Racked {
    assignor: Builtin,
    consumer_topics: &'static [&'static [&'static str]],
}

impl Racked {
    fn check(
        &mut self,
        replicas: usize,
        brokers: &[Option<&str>],
        consumers: &[Option<&str>],
        owned: &[&str],
        expected: &[&str],
        mismatches: Option<usize>,
    ) {
        verify_rack_assignment(
            &mut self.assignor,
            THREE_TOPICS,
            replicas,
            brokers,
            consumers,
            self.consumer_topics,
            owned,
            expected,
            mismatches,
        );
    }

    /// Once from nothing, and once with that already in place.
    fn twice(
        &mut self,
        replicas: usize,
        brokers: &[Option<&str>],
        consumers: &[Option<&str>],
        expected: &[&str],
        mismatches: Option<usize>,
    ) {
        self.check(replicas, brokers, consumers, &[], expected, mismatches);
        self.check(replicas, brokers, consumers, expected, expected, mismatches);
    }

    /// Racks that cannot make a difference, in the order of the Java test.
    fn without_racks(&mut self, expected: &[&str]) {
        let r3 = racks(3);
        self.twice(3, &[None; 3], &r3, expected, None);
        self.twice(3, &r3, &[None; 3], expected, None);
        self.assignor.prefer_rack_aware = true;
        self.twice(3, &r3, &r3, expected, Some(0));
        self.twice(4, &racks(4), &r3, expected, Some(0));
        self.assignor.prefer_rack_aware = false;
        self.twice(3, &r3, &r3, expected, Some(0));
        self.twice(3, &r3, &[Some("d"), Some("e"), Some("f")], expected, None);
        self.twice(3, &r3, &[None, Some("e"), Some("f")], expected, None);
    }
}

/// Java: AbstractStickyAssignorTest.testRackAwareAssignmentWithUniformSubscription
#[test]
fn sticky_with_racks() {
    for strategy in BOTH {
        let mut t = Racked {
            assignor: Builtin::new(strategy),
            consumer_topics: &[ALL3, ALL3, ALL3],
        };
        let expected: &[&str] = &[
            "t1-0, t1-3, t2-0, t2-3, t2-6",
            "t1-1, t1-4, t2-1, t2-4, t3-0",
            "t1-2, t1-5, t2-2, t2-5, t3-1",
        ];
        t.without_racks(expected);
        let r3 = racks(3);
        t.twice(1, &r3, &r3, expected, Some(0));
        t.twice(2, &r3, &r3, expected, Some(0));
        t.twice(3, &racks(2), &r3, expected, Some(5));
        if strategy == Strategy::CooperativeSticky {
            let first = &["t1-0, t1-3", "t2-1", "t2-5, t3-1"];
            t.check(1, &r3, &r3, OWNED, first, Some(0));
        } else {
            t.check(1, &r3, &r3, OWNED, expected, Some(0));
        }
        t.assignor.prefer_rack_aware = true;
        t.check(3, &r3, &r3, expected, expected, Some(0));
    }
}

/// Java: AbstractStickyAssignorTest.testRackAwareAssignmentWithNonEqualSubscription
#[test]
fn sticky_with_racks_and_different_subscriptions() {
    for strategy in BOTH {
        let cooperative = strategy == Strategy::CooperativeSticky;
        let mut t = Racked {
            assignor: Builtin::new(strategy),
            consumer_topics: &[ALL3, ALL3, NOT_T2],
        };
        let expected: &[&str] = &[
            "t1-5, t2-0, t2-2, t2-4, t2-6",
            "t1-3, t2-1, t2-3, t2-5, t3-0",
            "t1-0, t1-1, t1-2, t1-4, t3-1",
        ];
        t.without_racks(expected);
        let r3 = racks(3);
        let one_replica: &[&str] = &[
            "t1-3, t2-0, t2-2, t2-3, t2-6",
            "t1-4, t2-1, t2-4, t2-5, t3-0",
            "t1-0, t1-1, t1-2, t1-5, t3-1",
        ];
        t.twice(1, &r3, &r3, one_replica, Some(4));
        t.twice(
            2,
            &r3,
            &r3,
            &[
                "t1-3, t2-0, t2-2, t2-5, t2-6",
                "t1-0, t2-1, t2-3, t2-4, t3-0",
                "t1-1, t1-2, t1-4, t1-5, t3-1",
            ],
            Some(0),
        );
        t.twice(3, &racks(2), &r3, expected, Some(5));

        if cooperative {
            let first: &[&str] = &["t1-3", "t2-1", "t3-1"];
            t.check(1, &r3, &r3, OWNED, first, Some(0));
            t.check(1, &r3, &r3, first, one_replica, Some(4));
            // With all racks the same, as without racks. Partitions move in two steps.
            let first: &[&str] = &["t1-2, t1-3, t1-4", "t2-0, t2-1, t2-2, t2-3", "t3-0, t3-1"];
            let second: &[&str] = &[
                "t1-2, t1-3, t1-4, t2-4, t2-5",
                "t2-0, t2-1, t2-2, t2-3, t2-6",
                "t1-0, t1-1, t1-5, t3-0, t3-1",
            ];
            for prefer in [false, true] {
                t.assignor.prefer_rack_aware = prefer;
                t.check(3, &r3, &r3, OWNED, first, Some(0));
                t.check(3, &r3, &r3, first, second, Some(0));
            }
        } else {
            t.check(1, &r3, &r3, OWNED, one_replica, Some(4));
            for prefer in [false, true] {
                t.assignor.prefer_rack_aware = prefer;
                t.check(3, &r3, &r3, OWNED, expected, Some(0));
            }
        }
    }
}

/// Java: CooperativeStickyAssignorTest.testEncodeAndDecodeGeneration, CooperativeStickyAssignorTest.testDecodeGeneration
#[test]
fn the_cooperative_generation() {
    let mut t = Fixture::new(Strategy::CooperativeSticky, RackConfig::NoBrokers);
    let with_user_data = |t: &Fixture| Subscription {
        topics: topics(&["topic"]),
        user_data: t.assignor.user_data(&[]),
        ..Default::default()
    };
    assert_eq!(t.member_data(&with_user_data(&t)).1, Some(-1));
    t.assignor.assigned(&Assignment::default(), 10);
    assert_eq!(t.member_data(&with_user_data(&t)).1, Some(10));
    assert_eq!(t.member_data(&Subscription::default()).1, None);
    let short = Subscription {
        user_data: Some(Bytes::from_static(b"ab")),
        ..Default::default()
    };
    assert_eq!(t.member_data(&short).1, Some(-1));
}

/// Java: CooperativeStickyAssignorTest.testAllConsumersHaveOwnedPartitionInvalidatedWhenClaimedByMultipleConsumersInSameGenerationWithEqualPartitionsPerConsumer,
/// Java: CooperativeStickyAssignorTest.testAllConsumersHaveOwnedPartitionInvalidatedWhenClaimedByMultipleConsumersInSameGenerationWithUnequalPartitionsPerConsumer,
/// Java: StickyAssignorTest.testAllConsumersHaveOwnedPartitionInvalidatedWhenClaimedByMultipleConsumersInSameGenerationWithEqualPartitionsPerConsumer,
/// Java: StickyAssignorTest.testAllConsumersHaveOwnedPartitionInvalidatedWhenClaimedByMultipleConsumersInSameGenerationWithUnequalPartitionsPerConsumer
#[test]
fn a_partition_claimed_twice_is_taken_from_both() {
    for strategy in BOTH {
        for config in RACK_CONFIGS {
            for partitions in [3, 4] {
                let mut t = Fixture::new(strategy, config);
                t.topic("topic", partitions);
                t.owns("consumer1", &["topic"], &parse("topic-0, topic-1"), 1, 0);
                t.owns("consumer2", &["topic"], &parse("topic-0, topic-2"), 1, 1);
                t.owns("consumer3", &["topic"], &[], 1, 2);
                let mut a = t.assign();
                let first = if partitions == 3 {
                    "topic-1"
                } else {
                    "topic-1, topic-3"
                };
                assert_gets(&a, "consumer1", first);
                assert_gets(&a, "consumer2", "topic-2");
                // The cooperative one gives it to nobody until both have given it up.
                let third = if t.cooperative() { "" } else { "topic-0" };
                assert_gets(&a, "consumer3", third);
                t.verify(&mut a);
                assert!(is_fully_balanced(&a));
            }
        }
    }
}

/// Java: CooperativeStickyAssignorTest.testMemberDataWithInconsistentData,
/// Java: CooperativeStickyAssignorTest.testMemberDataWithEmptyPartitionsAndEqualGeneration,
/// Java: CooperativeStickyAssignorTest.testMemberDataWithEmptyPartitionsAndHigherGeneration
#[test]
fn the_cooperative_one_believes_the_message() {
    let mut t = Fixture::new(Strategy::CooperativeSticky, RackConfig::NoBrokers);
    let in_user_data = parse("topic-1");
    let in_message = parse("topic-0");
    let subscription = Subscription {
        topics: topics(&["topic"]),
        user_data: t.user_data(&in_user_data, 1),
        owned: in_message.clone(),
        ..Default::default()
    };
    assert_eq!(t.member_data(&subscription), (in_message, Some(1)));

    for older in [1, 0] {
        let subscription = Subscription {
            topics: topics(&["topic"]),
            user_data: t.user_data(&parse("topic1-0, topic2-1"), older),
            generation: Some(1),
            ..Default::default()
        };
        assert_eq!(t.member_data(&subscription), (Vec::new(), Some(1)));
    }
}

/// Java: CooperativeStickyAssignorTest.testAssignorWithOldVersionSubscriptions,
/// Java: StickyAssignorTest.testAssignorWithOldVersionSubscriptions
#[test]
fn old_versions_take_part() {
    for strategy in BOTH {
        let mut t = Fixture::new(strategy, RackConfig::NoBrokers);
        t.consumer_rack = false;
        t.topic("topic1", 3);
        let first = if t.cooperative() {
            t.v1(&["topic1"], &parse("topic1-0"), 1)
        } else {
            Subscription {
                topics: topics(&["topic1"]),
                user_data: t.user_data(&parse("topic1-0"), 1),
                ..Default::default()
            }
        };
        t.members.insert("consumer1".to_owned(), first);
        let second = t.v1(&["topic1"], &parse("topic1-1"), 1);
        t.members.insert("consumer2".to_owned(), second);
        t.owns("consumer3", &["topic1"], &[], 1, 2);
        let mut a = t.assign();
        assert_gets(&a, "consumer1", "topic1-0");
        assert_gets(&a, "consumer2", "topic1-1");
        assert_gets(&a, "consumer3", "topic1-2");
        // Version 0 says nothing about owned partitions, so the check of moves cannot start from it.
        if t.cooperative() {
            t.verify(&mut a);
        } else {
            t.check_validity_and_balance(&a);
        }
        assert!(is_fully_balanced(&a));
    }
}

/// Java: CooperativeStickyAssignorTest.testUniformSubscriptionTransferOwnershipListIsRight
#[test]
fn partitions_in_the_wrong_rack_are_in_transfer() {
    let mut t = Fixture::new(Strategy::CooperativeSticky, RackConfig::Both);
    t.assignor.prefer_rack_aware = false;
    t.replicas = 1;
    t.broker_racks = 2;
    t.topic("topic1", 4);
    t.owns("c0", &["topic1"], &parse("topic1-0, topic1-1"), 1, 0);
    t.owns("c1", &["topic1"], &parse("topic1-2, topic1-3"), 1, 1);
    t.assign();
    assert_eq!(t.transferring.map(|moving| moving.len()), Some(2));
}

/// Java: StickyAssignorTest.testMemberDataWithInconsistentData, StickyAssignorTest.testMemberDataWillHonorUserData
#[test]
fn the_eager_one_believes_the_user_data() {
    let mut t = Fixture::new(Strategy::Sticky, RackConfig::NoBrokers);
    let in_user_data = parse("topic-1");
    let assignment = Assignment {
        partitions: in_user_data.clone(),
        user_data: None,
    };
    assert_eq!(t.assignor.user_data(&[]), None);
    t.assignor.assigned(&assignment, 1);
    let subscription = Subscription {
        topics: topics(&["topic"]),
        user_data: t.assignor.user_data(&[]),
        owned: parse("topic-0"),
        ..Default::default()
    };
    assert_eq!(t.member_data(&subscription), (in_user_data, Some(1)));

    let owned = parse("topic1-0, topic2-1");
    let subscription = Subscription {
        topics: topics(&["topic"]),
        user_data: t.user_data(&owned, 0),
        generation: Some(1),
        ..Default::default()
    };
    assert_eq!(t.member_data(&subscription), (owned, Some(0)));
}

/// Java: StickyAssignorTest.testAssignmentWithMultipleGenerations1
#[test]
fn several_generations() {
    for config in RACK_CONFIGS {
        for equal in [true, false] {
            let mut t = Fixture::new(Strategy::Sticky, config);
            t.topic("topic", 6);
            t.topic("topic2", 6);
            let all: &[&str] = &["topic", "topic2"];
            let second: &[&str] = if equal { all } else { &["topic"] };
            t.join("consumer1", all, 0);
            t.join("consumer2", second, 1);
            t.join("consumer3", all, 2);
            let mut a = t.assign();
            assert!(a.values().all(|a| a.partitions.len() == 4));
            t.verify(&mut a);
            let (r1c1, r1c2, r1c3) = (
                gets(&a, "consumer1"),
                gets(&a, "consumer2"),
                gets(&a, "consumer3"),
            );

            t.owns("consumer1", all, &r1c1, 1, 0);
            t.owns("consumer2", second, &r1c2, 1, 1);
            t.members.remove("consumer3");
            let mut a = t.assign();
            let (r2c1, r2c2) = (gets(&a, "consumer1"), gets(&a, "consumer2"));
            assert_eq!((r2c1.len(), r2c2.len()), (6, 6));
            if equal {
                assert!(set(&r2c1).is_superset(&set(&r1c1)));
            }
            assert!(set(&r2c2).is_superset(&set(&r1c2)));
            t.verify(&mut a);
            assert!(!set(&r2c2).is_disjoint(&set(&r1c3)));

            t.members.remove("consumer1");
            t.owns("consumer2", second, &r2c2, 2, 1);
            t.owns("consumer3", all, &r1c3, 1, 2);
            let mut a = t.assign();
            let (r3c2, r3c3) = (gets(&a, "consumer2"), gets(&a, "consumer3"));
            assert_eq!((r3c2.len(), r3c3.len()), (6, 6));
            assert!(set(&r3c2).is_disjoint(&set(&r3c3)));
            t.verify(&mut a);
            assert!(is_fully_balanced(&a));
        }
    }
}

/// Java: StickyAssignorTest.testAssignmentWithMultipleGenerations2
#[test]
fn members_that_were_away_come_back() {
    for config in RACK_CONFIGS {
        for equal in [true, false] {
            let mut t = Fixture::new(Strategy::Sticky, config);
            for name in ["topic", "topic2", "topic3"] {
                t.topic(name, 4);
            }
            let all: &[&str] = &["topic", "topic2", "topic3"];
            let first: &[&str] = if equal { all } else { &["topic"] };
            let third: &[&str] = if equal { all } else { &["topic", "topic2"] };
            t.join("consumer1", first, 0);
            t.join("consumer2", all, 1);
            t.join("consumer3", third, 2);
            let mut a = t.assign();
            assert!(a.values().all(|a| a.partitions.len() == 4));
            t.verify(&mut a);
            let (r1c1, r1c2, r1c3) = (
                gets(&a, "consumer1"),
                gets(&a, "consumer2"),
                gets(&a, "consumer3"),
            );

            t.members.remove("consumer1");
            t.owns("consumer2", all, &r1c2, 1, 1);
            t.members.remove("consumer3");
            let mut a = t.assign();
            let r2c2 = gets(&a, "consumer2");
            assert_eq!(r2c2.len(), 12);
            assert!(set(&r2c2).is_superset(&set(&r1c2)));
            t.verify(&mut a);

            t.owns("consumer1", first, &r1c1, 1, 0);
            t.owns("consumer2", all, &r2c2, 2, 1);
            t.owns("consumer3", third, &r1c3, 1, 2);
            let mut a = t.assign();
            assert!(a.values().all(|a| a.partitions.len() == 4));
            t.verify(&mut a);
            assert!(is_fully_balanced(&a));
        }
    }
}

/// Java: StickyAssignorTest.testAssignmentWithConflictingPreviousGenerations
#[test]
fn conflicting_older_claims() {
    for config in RACK_CONFIGS {
        for equal in [true, false] {
            let mut t = Fixture::new(Strategy::Sticky, config);
            for name in ["topic", "topic2", "topic3"] {
                t.topic(name, 4);
            }
            let all: &[&str] = &["topic", "topic2", "topic3"];
            let first: &[&str] = if equal { all } else { &["topic"] };
            let second: &[&str] = if equal { all } else { &["topic", "topic2"] };
            let c1 = parse(if equal {
                "topic-0, topic-1, topic-2, topic2-2, topic2-3, topic3-0"
            } else {
                "topic-0, topic-1, topic-2, topic-3"
            });
            let c2 = parse("topic-0, topic-1, topic2-0, topic2-1, topic2-2, topic2-3");
            let c3 = parse("topic-2, topic-3, topic3-0, topic3-1, topic3-2, topic3-3");
            t.owns("consumer1", first, &c1, 1, 0);
            t.owns("consumer2", second, &c2, 2, 1);
            t.owns("consumer3", all, &c3, 2, 2);
            let mut a = t.assign();
            assert!(a.values().all(|a| a.partitions.len() == 4));
            assert!(set(&c2).is_superset(&set(&gets(&a, "consumer2"))));
            assert!(set(&c3).is_superset(&set(&gets(&a, "consumer3"))));
            t.verify(&mut a);
            assert!(is_fully_balanced(&a));
        }
    }
}

/// Java: StickyAssignorTest.testSchemaBackwardCompatibility
#[test]
fn user_data_without_a_generation() {
    for config in RACK_CONFIGS {
        let mut t = Fixture::new(Strategy::Sticky, config);
        t.topic("topic", 3);
        t.join("consumer3", &["topic"], 2);
        let (first, second) = (parse("topic-0, topic-2"), parse("topic-1"));
        t.owns("consumer1", &["topic"], &first, 1, 0);
        let old = Subscription {
            topics: topics(&["topic"]),
            user_data: Some(protocol::sticky_user_data(&second, None)),
            rack: t.rack(1),
            ..Default::default()
        };
        assert_eq!(t.member_data(&old), (second.clone(), None));
        t.members.insert("consumer2".to_owned(), old);
        let a = t.assign();
        assert!(a.values().all(|a| a.partitions.len() == 1), "{a:?}");
        assert!(set(&first).is_superset(&set(&gets(&a, "consumer1"))));
        assert!(set(&second).is_superset(&set(&gets(&a, "consumer2"))));
        t.check_validity_and_balance(&a);
    }
}
