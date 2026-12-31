//! Random groups that go through many rebalances: what must hold for any assignment.
//!
//! A failure names its seed. `ASSIGNOR_SEED=<n>` runs that one alone.

use std::collections::{BTreeMap, BTreeSet};

use kafka_client::assignor::{
    Assignment, Assignments, Builtin, Cluster, Members, PartitionAssignor, Strategy, Subscription,
    TopicPartition,
};
use rand::rngs::SmallRng;
use rand::{Rng, SeedableRng};

type ById = BTreeMap<String, Subscription>;

struct Group {
    rng: SmallRng,
    strategy: Strategy,
    cluster: Cluster,
    /// What each member wants, has and remembers.
    members: BTreeMap<String, Member>,
    topics: usize,
    racks: usize,
    equal: bool,
    generation: i32,
    named: usize,
    /// Whoever leads the group. It remembers things, until it leaves.
    leader: Builtin,
}

struct Member {
    assignor: Builtin,
    topics: Vec<String>,
    rack: Option<String>,
    instance_id: Option<String>,
    owned: Vec<TopicPartition>,
    /// Where the coordinator lists it.
    listed: u64,
}

impl Group {
    fn new(seed: u64) -> Self {
        let mut rng = SmallRng::seed_from_u64(seed);
        let strategy = Strategy::ALL[rng.gen_range(0..4)];
        let topics = rng.gen_range(1..8);
        let racks = if rng.gen_bool(0.4) {
            rng.gen_range(1..4)
        } else {
            0
        };
        let mut group = Self {
            strategy,
            cluster: Cluster::new(),
            members: BTreeMap::new(),
            topics,
            racks,
            equal: rng.gen_bool(0.5),
            generation: 1,
            named: 0,
            leader: Builtin::new(strategy),
            rng,
        };
        for t in 0..topics {
            group.create_topic(t);
        }
        for _ in 0..group.rng.gen_range(1..10) {
            group.join();
        }
        group
    }

    fn create_topic(&mut self, t: usize) {
        let racks = (0..self.rng.gen_range(1..12))
            .map(|_| {
                let replicas = self.rng.gen_range(0..=self.racks);
                (0..replicas)
                    .map(|_| format!("r{}", self.rng.gen_range(0..self.racks)))
                    .collect()
            })
            .collect();
        self.cluster.insert(format!("t{t}"), racks);
    }

    fn wanted(&mut self) -> Vec<String> {
        (0..self.topics)
            .filter(|_| self.equal || self.rng.gen_bool(0.6))
            .map(|t| format!("t{t}"))
            .collect()
    }

    fn join(&mut self) {
        self.named += 1;
        let topics = self.wanted();
        let rack = (self.racks > 0 && self.rng.gen_bool(0.8))
            .then(|| format!("r{}", self.rng.gen_range(0..self.racks)));
        let member = Member {
            assignor: Builtin::new(self.strategy),
            topics,
            rack,
            instance_id: self
                .rng
                .gen_bool(0.1)
                .then(|| format!("instance-{}", self.named)),
            owned: Vec::new(),
            listed: self.rng.r#gen(),
        };
        let id = format!("consumer-{}-{:x}", self.named, self.rng.r#gen::<u64>());
        self.members.insert(id, member);
    }

    fn change(&mut self) {
        for _ in 0..self.rng.gen_range(1..4) {
            match self.rng.gen_range(0..5) {
                0 => self.join(),
                1 if self.members.len() > 1 => {
                    let at = self.rng.gen_range(0..self.members.len());
                    let id = self.members.keys().nth(at).unwrap().clone();
                    self.members.remove(&id);
                    if self.rng.gen_bool(0.3) {
                        // It was the leader.
                        self.leader = Builtin::new(self.strategy);
                    }
                }
                2 if !self.equal => {
                    let at = self.rng.gen_range(0..self.members.len());
                    let topics = self.wanted();
                    self.members.values_mut().nth(at).unwrap().topics = topics;
                }
                3 => {
                    let t = self.rng.gen_range(0..self.topics);
                    // A topic gets partitions, or is created again with others.
                    self.create_topic(t);
                }
                _ => {}
            }
        }
    }

    /// What the leader gets, after a way over the wire.
    fn subscriptions(&self) -> Members {
        let mut listed: Vec<(&String, &Member)> = self.members.iter().collect();
        listed.sort_by_key(|(_, m)| m.listed);
        listed
            .into_iter()
            .map(|(id, m)| {
                let subscription = Subscription {
                    topics: m.topics.clone(),
                    user_data: m.assignor.user_data(&m.topics),
                    owned: m.owned.clone(),
                    generation: Some(self.generation),
                    rack: m.rack.clone(),
                    instance_id: None,
                };
                let mut received = Subscription::decode(subscription.encode().unwrap()).unwrap();
                received.instance_id = m.instance_id.clone();
                (id.clone(), received)
            })
            .collect()
    }

    /// One round of the group, and whether it needs another one.
    fn rebalance(&mut self) -> bool {
        let subscriptions = self.subscriptions();
        let mut twin = self.leader.clone();
        let assignment = self.leader.assign(&self.cluster, &subscriptions);
        assert_eq!(
            assignment,
            twin.assign(&self.cluster, &subscriptions),
            "the same input, another result"
        );
        let subscriptions = subscriptions.into_iter().collect();
        let held_back = self.check(&subscriptions, &assignment);

        self.generation += 1;
        let mut again = held_back;
        for (id, m) in &mut self.members {
            let data = assignment[id].encode().unwrap();
            let received = Assignment::decode(data).unwrap();
            m.assignor.assigned(&received, self.generation);
            if self.strategy == Strategy::CooperativeSticky {
                again |= m.owned.iter().any(|p| !received.partitions.contains(p));
                m.owned = received.partitions;
            } else {
                // With the eager protocol members give up all before they join, but `sticky` remembers.
                m.owned = Vec::new();
            }
        }
        again
    }

    fn exists(&self, (topic, partition): &TopicPartition) -> bool {
        self.cluster
            .get(topic)
            .is_some_and(|racks| (0..racks.len() as i32).contains(partition))
    }

    /// Whether partitions are held back until their owner has given them up.
    fn check(&self, members: &ById, assignment: &Assignments) -> bool {
        let seed_info = || format!("{:?} {members:#?} {assignment:?}", self.strategy);
        assert!(assignment.keys().eq(members.keys()), "{}", seed_info());

        // Nothing twice, and only what is there and wanted.
        let mut owner = BTreeMap::new();
        for (id, a) in assignment {
            for p in &a.partitions {
                assert!(self.exists(p), "{p:?} {}", seed_info());
                assert!(
                    members[id].topics.contains(&p.0),
                    "{id} {p:?} {}",
                    seed_info()
                );
                assert!(
                    owner.insert(p.clone(), id).is_none(),
                    "{p:?} twice {}",
                    seed_info()
                );
            }
        }

        // Nothing is left over, apart from what the cooperative one holds back.
        let mut held_back = false;
        let wanted: BTreeSet<&String> = members.values().flat_map(|m| &m.topics).collect();
        for topic in wanted {
            for partition in 0..self.cluster[topic].len() as i32 {
                let p = (topic.clone(), partition);
                if owner.contains_key(&p) {
                    continue;
                }
                let had = members.values().any(|m| m.owned.contains(&p));
                assert!(
                    self.strategy == Strategy::CooperativeSticky && had,
                    "{p:?} has no owner {}",
                    seed_info()
                );
                held_back = true;
            }
        }

        // The cooperative one never takes and gives in one step.
        if self.strategy == Strategy::CooperativeSticky {
            for (id, a) in assignment {
                for p in &a.partitions {
                    let another = members
                        .iter()
                        .find(|(other, m)| *other != id && m.owned.contains(p));
                    assert!(
                        another.is_none() || members[id].owned.contains(p),
                        "{id} gets {p:?} while another has it {}",
                        seed_info()
                    );
                }
            }
        }

        if !held_back {
            self.check_balance(members, assignment);
        }
        held_back
    }

    fn check_balance(&self, members: &ById, assignment: &Assignments) {
        let sizes: Vec<usize> = assignment.values().map(|a| a.partitions.len()).collect();
        let spread = sizes.iter().max().unwrap() - sizes.iter().min().unwrap();
        let all_equal = members
            .values()
            .map(|m| &m.topics)
            .collect::<BTreeSet<_>>()
            .len()
            == 1;
        let fail = || format!("{:?} {sizes:?} {members:#?} {assignment:?}", self.strategy);
        match self.strategy {
            // Per topic, the consumers of it differ by at most one, apart from moves for racks between topics that
            // belong together.
            Strategy::Range => {
                for (topic, partitions) in &self.cluster {
                    let counts: Vec<usize> = members
                        .iter()
                        .filter(|(_, m)| m.topics.contains(topic))
                        .map(|(id, _)| {
                            assignment[id]
                                .partitions
                                .iter()
                                .filter(|p| p.0 == *topic)
                                .count()
                        })
                        .collect();
                    if counts.is_empty() {
                        continue;
                    }
                    let each = partitions.len() / counts.len();
                    assert!(
                        counts.iter().all(|&n| n == each || n == each + 1),
                        "{topic} {counts:?} {}",
                        fail()
                    );
                }
            }
            Strategy::RoundRobin => assert!(!all_equal || spread <= 1, "{}", fail()),
            // No member can take a partition from one that has two more.
            Strategy::Sticky | Strategy::CooperativeSticky => {
                for (id, a) in assignment {
                    for other in assignment.values() {
                        if other.partitions.len() > a.partitions.len() + 1 {
                            let movable = other
                                .partitions
                                .iter()
                                .find(|p| members[id].topics.contains(&p.0));
                            assert!(movable.is_none(), "{id} could take {movable:?} {}", fail());
                        }
                    }
                }
            }
        }
    }

    /// With the same subscriptions, `sticky` moves as little as balance allows: a member keeps what it had, up to
    /// its new share.
    fn check_stickiness(&self, before: &Assignments, after: &Assignments) {
        let smallest = after
            .values()
            .map(|a| a.partitions.len())
            .min()
            .unwrap_or(0);
        for (id, a) in after {
            let Some(had) = before.get(id) else {
                continue;
            };
            let had = had.partitions.iter().filter(|p| self.exists(p)).count();
            let kept = a
                .partitions
                .iter()
                .filter(|p| before[id].partitions.contains(p))
                .count();
            assert!(
                kept >= had.min(smallest),
                "{id} kept {kept} of {had}, and {smallest} is the least {before:?} {after:?}"
            );
        }
    }

    fn current(&self) -> Assignments {
        self.leader
            .clone()
            .assign(&self.cluster, &self.subscriptions())
    }
}

fn run(seed: u64) {
    let mut group = Group::new(seed);
    for _ in 0..8 {
        let sticky = matches!(
            group.strategy,
            Strategy::Sticky | Strategy::CooperativeSticky
        );
        // A cooperative group needs a second round to hand over what moves. With racks it can take some more, as in Java.
        let mut rounds = 0;
        while group.rebalance() {
            rounds += 1;
            assert!(rounds < 25, "no end");
        }
        let before = group.current();
        // Nothing changes: nothing moves. Racks may move partitions once more.
        if sticky && group.racks == 0 && group.equal {
            let mut again = group.current();
            for (a, b) in again.values_mut().zip(before.values()) {
                a.partitions.sort();
                let mut b = b.partitions.clone();
                b.sort();
                assert_eq!(a.partitions, b, "moved without a change");
            }
        }
        group.change();
        if sticky && group.racks == 0 && group.equal {
            let after = group.current();
            // The cooperative one has taken away what moves, but not what stays.
            group.check_stickiness(&before, &after);
        }
    }
}

#[test]
fn random_groups() {
    match std::env::var("ASSIGNOR_SEED") {
        Ok(seed) => run(seed.parse().unwrap()),
        Err(_) => {
            for seed in 0..3000 {
                println!("seed {seed}");
                run(seed);
            }
        }
    }
}

/// 2000 topics and 2000 consumers. The times are those of an unoptimized build on a slow machine, many times over.
#[test]
fn a_large_group_is_fast_enough() {
    let names: Vec<String> = (0..2000).map(|i| format!("topic-{i:04}")).collect();
    let cluster: Cluster = names
        .iter()
        .map(|n| (n.clone(), vec![Vec::new(); 10]))
        .collect();
    for (what, subscriptions) in [("the same topics", 2000), ("different topics", 1)] {
        for strategy in Strategy::ALL {
            let mut assignor = Builtin::new(strategy);
            let mut members: Members = (0..2000)
                .map(|i| {
                    let topics = if i % 2000 < subscriptions {
                        names.clone()
                    } else {
                        names[i % 2..].to_vec()
                    };
                    let subscription = Subscription {
                        topics,
                        ..Default::default()
                    };
                    (format!("consumer-{i:04}"), subscription)
                })
                .collect();
            let start = tokio::time::Instant::now();
            let first = assignor.assign(&cluster, &members);
            let from_nothing = start.elapsed();
            // Everybody comes back with what it has, and one has left.
            members.retain(|(id, _)| id != "consumer-0007");
            for (id, m) in &mut members {
                let got = &first[id.as_str()];
                m.owned = got.partitions.clone();
                m.generation = Some(1);
                assignor.assigned(got, 1);
                m.user_data = assignor.user_data(&m.topics);
            }
            let start = tokio::time::Instant::now();
            let second = assignor.assign(&cluster, &members);
            let after_a_leave = start.elapsed();
            println!("{strategy:?}, {what}: {from_nothing:?}, then {after_a_leave:?}");
            let count = |a: &Assignments| a.values().map(|a| a.partitions.len()).sum::<usize>();
            assert_eq!(count(&first), 20_000);
            assert!(count(&second) <= 20_000);
            assert!(from_nothing.as_secs() < 60 && after_a_leave.as_secs() < 60);
        }
    }
}
