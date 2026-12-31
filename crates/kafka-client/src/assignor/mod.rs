//! The assignors of consumer groups, and their messages.
//!
//! Ported from Apache Kafka 4.1.1 (`RangeAssignor`, `RoundRobinAssignor`, `AbstractStickyAssignor` and what is around
//! them), which is under the Apache License 2.0, see `LICENSE-kafka`. The same input gives the same
//! assignment as in the Java client, so its members and ours can be in one group, and any of them can lead it.
//! Nothing here talks to anybody: input and output are plain data.
//!
//! Where the Java client depends on the order of a hash map:
//! - Members are taken in the order of a `java.util.HashMap` with their IDs. IDs that share a bucket of it are in the
//!   order in which the coordinator lists them ([`Members`]), as there.
//! - With `range`, the partitions of a member are listed topic by topic in the order of their names. The set is the
//!   same.
//! - The user data of `sticky` lists topics in the order of their names.
//!
//! Like a Java leader, a [`Builtin`] remembers the highest generation that a member has ever named.
//!
//! Where we do something else than Java (K-27 in `docs/spec`):
//! - A member without topics (a pattern that matches nothing) gets nothing from the sticky assignors. Java can give it
//!   partitions, and it then joins the group again and again.
//! - A partition that a member says it owns, but that the cluster does not have (a topic that was created again with
//!   fewer partitions), is ignored. Java then assigns partitions twice, or fails.
//! - The sticky assignors give a partition back to an older owner that does not subscribe to its topic any more, as
//!   Java does. If it would stay there, or Java would throw, they leave such owners out.
//! - `cooperative-sticky` does not rebalance for ever. With racks and different subscriptions, Java can move two
//!   partitions back and forth in each round. When the claims of an earlier round come back, everybody gets what was
//!   planned in the round before.

mod protocol;
mod simple;
mod sticky;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, HashMap};

use bytes::Bytes;

pub use protocol::{Assignment, PROTOCOL_TYPE, Subscription};

/// Topic and partition.
pub type TopicPartition = (String, i32);

/// What the assignors need to know about the cluster: the partitions of each topic. Element `i` is partition `i`, and
/// has the racks of its replicas.
pub type Cluster = BTreeMap<String, Vec<Vec<String>>>;

/// The members of a group: ID and subscription, in the order in which the coordinator lists them in its answer to
/// JoinGroup. The result of an assignment can depend on it, as in Java.
pub type Members = Vec<(String, Subscription)>;

/// What each member gets, by member ID.
pub type Assignments = BTreeMap<String, Assignment>;

/// How members give up their partitions. A group uses the highest one that all of its assignors know.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum RebalanceProtocol {
    /// All partitions before joining.
    Eager,
    /// Only those that move, and then the group joins once more.
    Cooperative,
}

/// An assignment strategy of a consumer. All of this runs on the member that leads the group, except
/// [`user_data`](PartitionAssignor::user_data) and [`assigned`](PartitionAssignor::assigned).
pub trait PartitionAssignor: Send {
    /// The name under which the group knows it.
    fn name(&self) -> &str;

    fn protocols(&self) -> &[RebalanceProtocol] {
        &[RebalanceProtocol::Eager]
    }

    /// Goes to the leader with the subscription of this member.
    fn user_data(&self, _topics: &[String]) -> Option<Bytes> {
        None
    }

    /// Every member gets an assignment, even if it is empty. See [`Members`] for their order.
    fn assign(&mut self, cluster: &Cluster, members: &[(String, Subscription)]) -> Assignments;

    /// What this member got, and in which generation of the group.
    fn assigned(&mut self, _assignment: &Assignment, _generation: i32) {}
}

/// The assignors that come with the Java client.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Strategy {
    Range,
    RoundRobin,
    Sticky,
    CooperativeSticky,
}

impl Strategy {
    pub const ALL: [Strategy; 4] = [
        Strategy::Range,
        Strategy::RoundRobin,
        Strategy::Sticky,
        Strategy::CooperativeSticky,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Strategy::Range => "range",
            Strategy::RoundRobin => "roundrobin",
            Strategy::Sticky => "sticky",
            Strategy::CooperativeSticky => "cooperative-sticky",
        }
    }

    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|s| s.name() == name)
    }
}

/// One of the assignors of the Java client. It remembers things from one rebalance to the next, both as a member and as
/// the leader of its group, so keep it for as long as the consumer lives.
#[derive(Debug, Clone)]
pub struct Builtin {
    strategy: Strategy,
    /// `sticky` tells the leader what it had.
    last: Option<Vec<TopicPartition>>,
    generation: i32,
    /// What the sticky assignors remember as the leader.
    leader: sticky::Leader,
    /// Only tests set this, as in Java: racks then matter even if all partitions have replicas in all of them.
    prefer_rack_aware: bool,
}

impl Builtin {
    pub fn new(strategy: Strategy) -> Self {
        Self {
            strategy,
            last: None,
            generation: -1,
            leader: sticky::Leader::default(),
            prefer_rack_aware: false,
        }
    }
}

impl PartitionAssignor for Builtin {
    fn name(&self) -> &str {
        self.strategy.name()
    }

    fn protocols(&self) -> &[RebalanceProtocol] {
        match self.strategy {
            Strategy::CooperativeSticky => {
                &[RebalanceProtocol::Cooperative, RebalanceProtocol::Eager]
            }
            _ => &[RebalanceProtocol::Eager],
        }
    }

    fn user_data(&self, _topics: &[String]) -> Option<Bytes> {
        match self.strategy {
            Strategy::Range | Strategy::RoundRobin => None,
            Strategy::Sticky => self
                .last
                .as_ref()
                .map(|partitions| protocol::sticky_user_data(partitions, Some(self.generation))),
            Strategy::CooperativeSticky => {
                Some(Bytes::copy_from_slice(&self.generation.to_be_bytes()))
            }
        }
    }

    fn assign(&mut self, cluster: &Cluster, members: &[(String, Subscription)]) -> Assignments {
        let input = Input::new(cluster, members);
        let prefer = self.prefer_rack_aware;
        let assignment = match self.strategy {
            Strategy::Range => simple::range(&input, prefer),
            Strategy::RoundRobin => simple::round_robin(&input),
            Strategy::Sticky | Strategy::CooperativeSticky => {
                let cooperative = self.strategy == Strategy::CooperativeSticky;
                sticky::assign(&input, cooperative, prefer, &mut self.leader).assignment
            }
        };
        input.output(assignment)
    }

    fn assigned(&mut self, assignment: &Assignment, generation: i32) {
        if self.strategy == Strategy::Sticky {
            self.last = Some(assignment.partitions.clone());
        }
        self.generation = generation;
    }
}

/// The input with numbers instead of names. Members are numbered in the order of their IDs, topics in the order of
/// their names, and partitions by topic and then by partition. So the numbers sort like what they stand for.
struct Input<'a> {
    /// Those that a member subscribes to and that have partitions.
    topics: Vec<&'a str>,
    topic_numbers: HashMap<&'a str, u32>,
    /// The partitions of topic `t` are `first[t]..first[t + 1]`.
    first: Vec<u32>,
    topic_of: Vec<u32>,
    /// The racks of the replicas of each partition.
    replicas: Vec<&'a [String]>,
    ids: Vec<&'a str>,
    members: Vec<&'a Subscription>,
    /// The topics of each member, as it names them.
    subscribed: Vec<Vec<u32>>,
    /// The same as a set of bits.
    bits: Vec<Vec<u64>>,
    /// The members in the order of a Java `HashMap`.
    hash_order: Vec<u32>,
}

impl<'a> Input<'a> {
    fn new(cluster: &'a Cluster, members: &'a [(String, Subscription)]) -> Self {
        // As Java's map of them: if an ID is there twice, the last one counts, in the place of the first.
        let mut listed: Vec<(&str, &Subscription)> = Vec::with_capacity(members.len());
        let mut places: HashMap<&str, usize> = HashMap::with_capacity(members.len());
        for (id, subscription) in members {
            let place = *places.entry(id).or_insert(listed.len());
            if place == listed.len() {
                listed.push((id, subscription));
            } else {
                listed[place].1 = subscription;
            }
        }
        // Where each member is in the list, in the order of the IDs. Java compares UTF-16, which is not quite the
        // order of Rust.
        let mut place_of: Vec<usize> = (0..listed.len()).collect();
        place_of.sort_by(|&a, &b| listed[a].0.encode_utf16().cmp(listed[b].0.encode_utf16()));
        let (ids, members): (Vec<_>, Vec<_>) = place_of.iter().map(|&i| listed[i]).unzip();

        let mut topics: Vec<&str> = members
            .iter()
            .flat_map(|m| &m.topics)
            .filter_map(|t| cluster.get_key_value(t))
            .filter(|(_, partitions)| !partitions.is_empty())
            .map(|(name, _)| name.as_str())
            .collect();
        topics.sort_unstable();
        topics.dedup();
        let topic_numbers: HashMap<&str, u32> = topics.iter().copied().zip(0..).collect();

        let mut first = vec![0];
        let mut topic_of = Vec::new();
        let mut replicas = Vec::new();
        for (t, name) in (0u32..).zip(&topics) {
            for racks in &cluster[*name] {
                topic_of.push(t);
                replicas.push(racks.as_slice());
            }
            first.push(topic_of.len() as u32);
        }

        let subscribed: Vec<Vec<u32>> = members
            .iter()
            .map(|m| {
                m.topics
                    .iter()
                    .filter_map(|t| topic_numbers.get(t.as_str()).copied())
                    .collect()
            })
            .collect();
        let bits = subscribed
            .iter()
            .map(|list: &Vec<u32>| {
                let mut bits = vec![0u64; topics.len().div_ceil(64)];
                for &t in list {
                    bits[t as usize / 64] |= 1 << (t % 64);
                }
                bits
            })
            .collect();

        let buckets = java_table_size(ids.len());
        let mut hash_order: Vec<u32> = (0..ids.len() as u32).collect();
        hash_order.sort_by_cached_key(|&m| {
            let bucket = java_spread(java_hash(ids[m as usize])) & (buckets - 1);
            (bucket, place_of[m as usize])
        });

        Self {
            topics,
            topic_numbers,
            first,
            topic_of,
            replicas,
            ids,
            members,
            subscribed,
            bits,
            hash_order,
        }
    }

    fn partitions(&self) -> usize {
        self.topic_of.len()
    }

    fn of_topic(&self, t: u32) -> std::ops::Range<u32> {
        self.first[t as usize]..self.first[t as usize + 1]
    }

    fn subscribes(&self, member: u32, t: u32) -> bool {
        self.bits[member as usize][t as usize / 64] & (1 << (t % 64)) != 0
    }

    /// `None` for a partition that is not there, or of a topic that nobody subscribes to.
    fn number(&self, (topic, partition): &TopicPartition) -> Option<u32> {
        let range = self.of_topic(*self.topic_numbers.get(topic.as_str())?);
        let number = range.start.checked_add(u32::try_from(*partition).ok()?)?;
        range.contains(&number).then_some(number)
    }

    /// The order of `group.instance.id` and then of the member ID, those without an instance ID last.
    fn static_first(&self) -> Vec<u32> {
        let mut order: Vec<u32> = (0..self.ids.len() as u32).collect();
        order.sort_by_cached_key(|&m| {
            let instance = self.members[m as usize].instance_id.as_deref();
            let utf16 = instance.map(|i| i.encode_utf16().collect::<Vec<_>>());
            (instance.is_none(), utf16, m)
        });
        order
    }

    fn output(&self, assignment: Vec<Vec<u32>>) -> Assignments {
        let name = |p: u32| {
            let t = self.topic_of[p as usize];
            (
                self.topics[t as usize].to_owned(),
                (p - self.first[t as usize]) as i32,
            )
        };
        self.ids
            .iter()
            .zip(assignment)
            .map(|(id, partitions)| {
                let assignment = Assignment {
                    partitions: partitions.into_iter().map(name).collect(),
                    user_data: None,
                };
                ((*id).to_owned(), assignment)
            })
            .collect()
    }
}

/// Racks matter only if consumers and replicas have some in common, and if not every partition is in all of them.
fn use_racks<'a>(
    consumers: impl Fn(&str) -> bool,
    partitions: impl Iterator<Item = &'a [String]> + Clone,
    prefer: bool,
) -> bool {
    let mut all: Vec<&str> = partitions.clone().flatten().map(String::as_str).collect();
    all.sort_unstable();
    all.dedup();
    if !all.iter().any(|rack| consumers(rack)) {
        return false;
    }
    prefer
        || partitions
            .into_iter()
            .any(|racks| !all.iter().all(|a| racks.iter().any(|r| r == a)))
}

/// `String.hashCode` of Java.
fn java_hash(s: &str) -> u32 {
    s.encode_utf16()
        .fold(0u32, |h, c| h.wrapping_mul(31).wrapping_add(u32::from(c)))
}

/// What `java.util.HashMap` makes of a hash code to choose a bucket.
fn java_spread(hash: u32) -> u32 {
    hash ^ (hash >> 16)
}

/// The number of buckets of a `java.util.HashMap` that has grown to this size.
fn java_table_size(entries: usize) -> u32 {
    let mut size = 16u32;
    while entries as u64 * 4 > u64::from(size) * 3 {
        size *= 2;
    }
    size
}
