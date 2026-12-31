//! `sticky` and `cooperative-sticky`: balance first, then racks, then keeping what a member has.
//!
//! There is a fast algorithm for members that all subscribe to the same topics, and a general one for the rest.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::hash::{DefaultHasher, Hash, Hasher};

use super::protocol::read_sticky_user_data;
use super::{
    Input, Subscription, TopicPartition, java_hash, java_spread, java_table_size, use_racks,
};

const NOBODY: u32 = u32::MAX;

/// What a member says it had, and in which generation.
pub(super) fn member_data(
    subscription: &Subscription,
    cooperative: bool,
) -> (Cow<'_, [TopicPartition]>, Option<i32>) {
    let user_data = subscription.user_data.as_deref();
    if cooperative {
        let generation = subscription.generation.or_else(|| {
            user_data.map(|data| data.first_chunk().map_or(-1, |d| i32::from_be_bytes(*d)))
        });
        (Cow::Borrowed(&subscription.owned), generation)
    } else {
        // All that it says is in the user data.
        match user_data {
            Some(data) if !data.is_empty() => {
                let (owned, generation) = read_sticky_user_data(data);
                (Cow::Owned(owned), generation)
            }
            _ => (Cow::Borrowed(&[]), None),
        }
    }
}

/// What the leader of a group remembers from one rebalance to the next.
#[derive(Debug, Clone)]
pub(super) struct Leader {
    /// The highest generation that a member has ever named. As in Java, it is never forgotten.
    highest_generation: i32,
    /// Set if `cooperative-sticky` has held partitions back.
    held: Option<Held>,
}

impl Default for Leader {
    fn default() -> Self {
        Self {
            highest_generation: -1,
            held: None,
        }
    }
}

/// The rounds in which something was held back, one after the other, with nothing else changing in between.
#[derive(Debug, Clone)]
struct Held {
    /// What the next round looks like if nothing changes.
    next: Round,
    /// What everybody has in the end if nothing moves any more.
    plan: Vec<Vec<u32>>,
    /// Hashes of the claims of these rounds.
    seen: BTreeSet<u64>,
}

/// What tells whether a round is the one that follows ours.
#[derive(Debug, Clone, PartialEq)]
struct Round {
    /// With their numbers of partitions.
    topics: Vec<(String, u32)>,
    /// ID, topics and rack.
    members: Vec<(String, Vec<u32>, Option<String>)>,
    /// What each member says it has.
    claims: Vec<Vec<u32>>,
}

impl Round {
    fn new(input: &Input, mut claims: Vec<Vec<u32>>) -> Self {
        for list in &mut claims {
            list.sort_unstable();
            list.dedup();
        }
        let topics = (0u32..)
            .zip(&input.topics)
            .map(|(t, name)| ((*name).to_owned(), input.of_topic(t).len() as u32))
            .collect();
        let members = input
            .ids
            .iter()
            .zip(&input.members)
            .zip(&input.subscribed)
            .map(|((id, member), subscribed)| {
                let mut subscribed = subscribed.clone();
                subscribed.sort_unstable();
                subscribed.dedup();
                ((*id).to_owned(), subscribed, member.rack.clone())
            })
            .collect();
        Self {
            topics,
            members,
            claims,
        }
    }
}

pub(super) struct Outcome {
    pub assignment: Vec<Vec<u32>>,
    /// Partitions that another member had, and who gets them. `cooperative-sticky` takes them out of the assignment.
    /// Only the fast algorithm knows them while it works.
    pub transferring: Option<BTreeMap<u32, u32>>,
    /// The general algorithm has not moved partitions of a topic back and forth between two members.
    #[cfg_attr(not(test), expect(dead_code))]
    pub sticky: bool,
}

/// A partition that a member says it has, by number.
struct Claims {
    partitions: Vec<u32>,
    generation: Option<i32>,
}

pub(super) fn assign(
    input: &Input,
    cooperative: bool,
    prefer_rack_aware: bool,
    leader: &mut Leader,
) -> Outcome {
    if input.ids.is_empty() {
        return Outcome {
            assignment: Vec::new(),
            transferring: Some(BTreeMap::new()),
            sticky: true,
        };
    }
    let claims: Vec<Claims> = input
        .members
        .iter()
        .map(|m| {
            let (partitions, generation) = member_data(m, cooperative);
            Claims {
                partitions: partitions.iter().filter_map(|p| input.number(p)).collect(),
                generation,
            }
        })
        .collect();
    let racks = Racks::new(input, prefer_rack_aware);
    let owned = Owned::new(input, &claims, leader.highest_generation);
    leader.highest_generation = owned.max_generation;
    let mut outcome = if owned.equal_subscriptions {
        constrained(input, &racks, owned)
    } else {
        general(input, &racks, &owned, &claims)
    };
    if cooperative {
        let computed;
        let moving = match &outcome.transferring {
            Some(moving) => moving,
            None => {
                computed = transferring(input, &outcome.assignment);
                &computed
            }
        };
        hold_back(input, &mut outcome.assignment, moving, leader);
    }
    outcome
}

/// Takes what moves out of the assignment, until its owner has given it up. Then the group joins again.
///
/// In Java that can go on for ever: with racks and different subscriptions, it takes one partition away in one round
/// and gives it back in the next. So we remember the claims of these rounds. If they come back, the group is going round
/// in circles, and everybody gets what we had planned in the round before, which takes nothing away.
fn hold_back(
    input: &Input,
    assignment: &mut [Vec<u32>],
    moving: &BTreeMap<u32, u32>,
    leader: &mut Leader,
) {
    let held = leader.held.take();
    if moving.is_empty() {
        return;
    }
    let claims = input
        .members
        .iter()
        .map(|m| m.owned.iter().filter_map(|p| input.number(p)).collect())
        .collect();
    let now = Round::new(input, claims);
    let mut hasher = DefaultHasher::new();
    now.claims.hash(&mut hasher);
    let hash = hasher.finish();
    let mut seen = match held {
        Some(held) if held.next == now => {
            if held.seen.contains(&hash) {
                assignment.clone_from_slice(&held.plan);
                return;
            }
            held.seen
        }
        _ => BTreeSet::new(),
    };
    seen.insert(hash);
    let plan = assignment.to_vec();
    for (&p, &member) in moving {
        assignment[member as usize].retain(|&q| q != p);
    }
    leader.held = Some(Held {
        next: Round::new(input, assignment.to_vec()),
        plan,
        seen,
    });
}

/// Java gives a partition back to who had it in an older generation, even if that member does not want the topic any
/// more, or throws if it has nothing to do there. Mostly the partition moves on from there. If it stays, we run again
/// and leave such members out.
fn general(input: &Input, racks: &Racks, owned: &Owned, claims: &[Claims]) -> Outcome {
    let outcome = General::new(input, racks, owned, false).run(claims);
    let wanted = (0u32..).zip(&outcome.assignment).all(|(member, list)| {
        list.iter()
            .all(|&p| input.subscribes(member, input.topic_of[p as usize]))
    });
    if wanted {
        outcome
    } else {
        General::new(input, racks, owned, true).run(claims)
    }
}

/// Which of the assigned partitions another member has not given up yet.
fn transferring(input: &Input, assignment: &[Vec<u32>]) -> BTreeMap<u32, u32> {
    let mut added = BTreeMap::new();
    let mut revoked = vec![false; input.partitions()];
    for (member, (partitions, subscription)) in (0u32..).zip(assignment.iter().zip(&input.members))
    {
        let owned: HashSet<u32> = subscription
            .owned
            .iter()
            .filter_map(|p| input.number(p))
            .collect();
        for &p in partitions {
            if !owned.contains(&p) {
                added.insert(p, member);
            }
        }
        let assigned: HashSet<u32> = partitions.iter().copied().collect();
        for p in &subscription.owned {
            if let Some(p) = input.number(p)
                && !assigned.contains(&p)
            {
                revoked[p as usize] = true;
            }
        }
    }
    added.retain(|&p, _| revoked[p as usize]);
    added
}

/// What each member keeps if nothing else is in the way: what it claims, unless a newer claim or one of the same
/// generation is against it.
struct Owned {
    current: Vec<Vec<u32>>,
    /// Claimed twice in the same generation, so nobody has it.
    claimed_twice: Vec<bool>,
    max_generation: i32,
    equal_subscriptions: bool,
}

impl Owned {
    fn new(input: &Input, claims: &[Claims], mut max_generation: i32) -> Self {
        let mut owner = vec![NOBODY; input.partitions()];
        let mut current = vec![Vec::new(); claims.len()];
        let mut claimed_twice = vec![false; input.partitions()];
        let mut equal = true;
        let mut first_topics: Option<HashSet<&str>> = None;
        for &member in &input.hash_order {
            let topics = &input.members[member as usize].topics;
            // Java takes the topics of the first member with any. So if a member without topics comes before it,
            // that member gets partitions as if it wanted them.
            match &first_topics {
                None => first_topics = Some(topics.iter().map(String::as_str).collect()),
                Some(first) => {
                    equal = equal
                        && topics.len() == first.len()
                        && topics.iter().all(|t| first.contains(t.as_str()));
                }
            }

            let claim = &claims[member as usize];
            let generation = claim.generation.unwrap_or(-1);
            max_generation = max_generation.max(generation);
            for &p in &claim.partitions {
                let other = owner[p as usize];
                if other != NOBODY {
                    // Java compares with the generation of the message, not with the one in the user data.
                    let others = input.members[other as usize].generation.unwrap_or(-1);
                    if generation < others {
                        continue;
                    }
                    let list: &mut Vec<u32> = &mut current[other as usize];
                    if let Some(at) = list.iter().position(|&q| q == p) {
                        list.remove(at);
                    }
                    owner[p as usize] = member;
                    if generation == others {
                        claimed_twice[p as usize] = true;
                        continue;
                    }
                }
                owner[p as usize] = member;
                current[member as usize].push(p);
            }
        }
        Self {
            current,
            claimed_twice,
            max_generation,
            equal_subscriptions: equal,
        }
    }
}

/// The racks of the members, and nothing if racks do not matter.
struct Racks<'a> {
    enabled: bool,
    consumer: Vec<Option<&'a str>>,
    by_rack: BTreeMap<&'a str, usize>,
}

impl<'a> Racks<'a> {
    fn new(input: &Input<'a>, prefer: bool) -> Self {
        let mut consumer: Vec<Option<&str>> = input
            .members
            .iter()
            .map(|m| m.rack.as_deref().filter(|r| !r.is_empty()))
            .collect();
        let mut by_rack = BTreeMap::new();
        for rack in consumer.iter().flatten() {
            *by_rack.entry(*rack).or_insert(0) += 1;
        }
        let enabled = !by_rack.is_empty()
            && use_racks(
                |r| by_rack.contains_key(r),
                input.replicas.iter().copied(),
                prefer,
            );
        if !enabled {
            consumer.fill(None);
        }
        Self {
            enabled,
            consumer,
            by_rack,
        }
    }

    /// The member has a rack, and no replica of the partition is in it.
    fn mismatch(&self, input: &Input, member: u32, p: u32) -> bool {
        self.consumer[member as usize]
            .is_some_and(|rack| !input.replicas[p as usize].iter().any(|r| r == rack))
    }

    /// How many members are in a rack of this partition.
    fn consumers_of(&self, input: &Input, p: u32) -> usize {
        let racks = input.replicas[p as usize];
        racks
            .iter()
            .enumerate()
            .filter(|&(i, rack)| !racks[..i].contains(rack))
            .filter_map(|(_, rack)| self.by_rack.get(rack.as_str()))
            .sum()
    }

    /// The next member in the list, from `from` on, that is in a rack of the partition.
    fn next_consumer(
        &self,
        input: &Input,
        p: u32,
        list: impl ExactSizeIterator<Item = u32> + Clone,
        from: usize,
    ) -> Option<usize> {
        let racks = input.replicas[p as usize];
        let n = list.len();
        if racks.is_empty() || n == 0 {
            return None;
        }
        let from = from % n;
        let matches = |member: u32| {
            self.consumer[member as usize].is_some_and(|rack| racks.iter().any(|r| r == rack))
        };
        list.clone()
            .enumerate()
            .skip(from)
            .chain(list.enumerate().take(from))
            .find(|&(_, member)| matches(member))
            .map(|(i, _)| i)
    }
}

/// The algorithm for members with the same subscriptions: everybody gets the same number, give or take one.
fn constrained(input: &Input, racks: &Racks, mut owned: Owned) -> Outcome {
    let total = input.partitions();
    let consumers = input.ids.len();
    let (min, max) = (total / consumers, total.div_ceil(consumers));
    // How many members get one more than the minimum, and how many have it already.
    let expected_over = total % consumers;
    let mut over = 0;

    let mut assignment: Vec<Vec<u32>> = vec![Vec::new(); consumers];
    let mut assigned = vec![false; total];
    // Members that need more to reach the minimum, and those at the minimum that may still get one.
    let mut under: Vec<u32> = Vec::new();
    let mut at_min: VecDeque<u32> = VecDeque::new();
    let mut revoked_from = vec![NOBODY; total];
    for &member in &input.hash_order {
        let mut keep = std::mem::take(&mut owned.current[member as usize]);
        keep.retain(|&p| {
            let mismatch = racks.mismatch(input, member, p);
            if mismatch {
                revoked_from[p as usize] = member;
            }
            !mismatch
        });
        // By partition first, so that the topics of a member are spread.
        keep.sort_by_key(|&p| (p - input.first[input.topic_of[p as usize] as usize], p));
        keep.retain(|&p| !owned.claimed_twice[p as usize]);

        let kept = if keep.len() < min {
            under.push(member);
            keep.len()
        } else if keep.len() >= max && over < expected_over {
            over += 1;
            if over == expected_over {
                at_min.clear();
            }
            max
        } else {
            if over < expected_over {
                at_min.push_back(member);
            }
            min
        };
        for &p in &keep[kept..] {
            revoked_from[p as usize] = member;
        }
        keep.truncate(kept);
        for &p in &keep {
            assigned[p as usize] = true;
        }
        assignment[member as usize] = keep;
    }

    under.sort_unstable();
    at_min.make_contiguous().sort_unstable();
    let mut unassigned: Vec<u32> = (0..total as u32)
        .filter(|&p| !assigned[p as usize])
        .collect();
    // Partitions that few members are close to come first.
    if racks.enabled {
        unassigned.sort_by_cached_key(|&p| racks.consumers_of(input, p));
    }

    let mut transferring = BTreeMap::new();
    let mut give = |assignment: &mut Vec<Vec<u32>>, p: u32, member: u32| {
        let list = &mut assignment[member as usize];
        list.push(p);
        let from = revoked_from[p as usize];
        if (from != NOBODY && from != member) || owned.claimed_twice[p as usize] {
            transferring.insert(p, member);
        }
        list.len()
    };

    // First within racks.
    if racks.enabled {
        let mut next = 0;
        unassigned.retain(|&p| {
            let found = racks.next_consumer(input, p, under.iter().copied(), next);
            let member = if let Some(mut at) = found {
                let member = under[at];
                let count = assignment[member as usize].len() + 1;
                if count >= min {
                    under.remove(at);
                    if count < max && over < expected_over {
                        at_min.push_back(member);
                    }
                } else {
                    at += 1;
                }
                next = at.checked_rem(under.len()).unwrap_or(0);
                member
            } else if let Some(at) = racks.next_consumer(input, p, at_min.iter().copied(), 0) {
                let member = at_min[at];
                if assignment[member as usize].len() + 1 == max {
                    at_min.remove(at);
                    over += 1;
                    if over == expected_over {
                        at_min.clear();
                    }
                }
                member
            } else {
                return true;
            };
            give(&mut assignment, p, member);
            false
        });
    }

    // Then wherever there is room.
    let mut next = 0;
    for p in unassigned {
        let member = if next < under.len() {
            next += 1;
            under[next - 1]
        } else if let Some(&first) = under.first() {
            next = 1;
            first
        } else if let Some(member) = at_min.pop_front() {
            member
        } else {
            // Java throws here. The counting above leaves no partition without room.
            debug_assert!(false, "no member for a partition");
            break;
        };
        let count = give(&mut assignment, p, member);
        if count == min {
            next -= 1;
            under.remove(next);
            at_min.push_back(member);
        }
    }

    Outcome {
        assignment,
        transferring: Some(transferring),
        sticky: true,
    }
}

/// The partitions of one topic that moved from one member to another, in the order of a Java `HashSet`.
#[derive(Default)]
struct Moved {
    partitions: Vec<u32>,
    /// The most that there ever were, which is what the size of the table of a Java set depends on.
    most: usize,
}

/// Who has taken a partition from whom, so that two members do not exchange partitions of a topic.
#[derive(Default)]
struct Movements {
    of_partition: HashMap<u32, (u32, u32)>,
    by_topic: BTreeMap<(u32, u32, u32), Moved>,
}

impl Movements {
    fn moved(&mut self, input: &Input, p: u32, from: u32, to: u32) {
        let topic = input.topic_of[p as usize];
        let mut source = from;
        if let Some((first, last)) = self.of_partition.remove(&p) {
            debug_assert_eq!(last, from);
            source = first;
            if let Some(moved) = self.by_topic.get_mut(&(topic, first, last)) {
                moved.partitions.retain(|&q| q != p);
                if moved.partitions.is_empty() {
                    self.by_topic.remove(&(topic, first, last));
                }
            }
        }
        // Back where it came from is no movement.
        if source != to {
            self.of_partition.insert(p, (source, to));
            let moved = self.by_topic.entry((topic, source, to)).or_default();
            moved.partitions.push(p);
            moved.most = moved.most.max(moved.partitions.len());
        }
    }

    /// If a partition of the same topic went the other way, that one goes back instead.
    fn instead_of(&self, input: &Input, p: u32, from: u32, to: u32) -> u32 {
        let topic = input.topic_of[p as usize];
        let from = self
            .of_partition
            .get(&p)
            .map_or(from, |&(source, _)| source);
        let Some(moved) = self.by_topic.get(&(topic, to, from)) else {
            return p;
        };
        let buckets = java_table_size(moved.most);
        let name = java_hash(input.topics[topic as usize]);
        let bucket = |&q: &u32| {
            let partition = q - input.first[topic as usize];
            // `TopicPartition.hashCode`.
            let hash = (31u32.wrapping_add(partition))
                .wrapping_mul(31)
                .wrapping_add(name);
            java_spread(hash) & (buckets - 1)
        };
        moved
            .partitions
            .iter()
            .copied()
            .min_by_key(bucket)
            .unwrap_or(p)
    }

    /// No two members have exchanged partitions of a topic.
    fn is_sticky(&self) -> bool {
        self.by_topic
            .keys()
            .all(|&(topic, from, to)| !self.by_topic.contains_key(&(topic, to, from)))
    }
}

/// The algorithm for members with different subscriptions: move partitions until no member could take one from a
/// member that has two more.
struct General<'a, 'b> {
    input: &'b Input<'a>,
    racks: &'b Racks<'a>,
    max_generation: i32,
    current: Vec<Vec<u32>>,
    owner: Vec<u32>,
    /// How many members subscribe to each topic.
    subscribers: Vec<usize>,
    /// Members that can take or give partitions, by how many they have.
    sorted: BTreeSet<(usize, u32)>,
    movements: Movements,
    /// Give nothing back to a member that does not want the topic.
    only_subscribers: bool,
    /// The answer of [`General::is_balanced`], until something moves.
    balanced: Option<bool>,
}

impl<'a, 'b> General<'a, 'b> {
    fn new(
        input: &'b Input<'a>,
        racks: &'b Racks<'a>,
        owned: &Owned,
        only_subscribers: bool,
    ) -> Self {
        let mut subscribers = vec![0; input.topics.len()];
        for &t in input.subscribed.iter().flatten() {
            subscribers[t as usize] += 1;
        }
        Self {
            input,
            racks,
            max_generation: owned.max_generation,
            current: owned.current.clone(),
            only_subscribers,
            owner: vec![NOBODY; input.partitions()],
            subscribers,
            sorted: BTreeSet::new(),
            movements: Movements::default(),
            balanced: None,
        }
    }

    /// Who had each partition in an older generation.
    fn previous(&self, claims: &[Claims]) -> HashMap<u32, (u32, i32)> {
        let mut previous: HashMap<u32, (u32, i32)> = HashMap::new();
        for &member in &self.input.hash_order {
            let claim = &claims[member as usize];
            let generation = match claim.generation {
                Some(generation) if generation < self.max_generation => generation,
                None if self.max_generation > -1 => -1,
                _ => continue,
            };
            for &p in &claim.partitions {
                if previous.get(&p).is_none_or(|&(_, g)| generation > g) {
                    previous.insert(p, (member, generation));
                }
            }
        }
        previous
    }

    fn run(mut self, claims: &[Claims]) -> Outcome {
        let input = self.input;
        let previous = self.previous(claims);

        // Members keep what they may still have.
        let mut assigned = vec![false; input.partitions()];
        let mut revocation_required = false;
        for (member, list) in (0u32..).zip(&mut self.current) {
            let racks = self.racks;
            list.retain(|&p| {
                let keep = input.subscribes(member, input.topic_of[p as usize])
                    && !racks.mismatch(input, member, p);
                revocation_required |= !keep;
                if keep {
                    self.owner[p as usize] = member;
                    assigned[p as usize] = true;
                }
                keep
            });
        }

        // Topics with few subscribers first.
        let mut topics: Vec<u32> = (0..input.topics.len() as u32).collect();
        topics.sort_by_key(|&t| (self.subscribers[t as usize], t));
        let mut all: Vec<u32> = topics.iter().flat_map(|&t| input.of_topic(t)).collect();
        let mut unassigned: Vec<u32> = all
            .iter()
            .copied()
            .filter(|&p| !assigned[p as usize])
            .collect();
        self.sorted = (0u32..)
            .zip(&self.current)
            .map(|(member, list)| (list.len(), member))
            .collect();
        let initializing = self.sorted.last().is_none_or(|&(n, _)| n == 0);

        // First within racks, then wherever.
        if self.racks.enabled {
            let rest: Vec<u32> = unassigned
                .iter()
                .copied()
                .filter(|&p| !self.give_to_least_loaded(p, true))
                .collect();
            for p in rest {
                self.give_to_least_loaded(p, false);
            }
        } else {
            for &p in &unassigned {
                self.give_to_least_loaded(p, false);
            }
        }

        // Only what two or more members want can move.
        let movable = |p: &u32| self.subscribers[input.topic_of[*p as usize] as usize] >= 2;
        all.retain(movable);
        unassigned.retain(movable);
        // And only members that do not have all that they could, or have something that can move.
        let mut participating = Vec::new();
        for (member, list) in (0u32..).zip(&self.current) {
            let max = self.max_of(member);
            if list.len() < max || list.iter().any(movable) {
                participating.push(member);
            } else {
                self.sorted.remove(&(list.len(), member));
            }
        }

        let before: Vec<Vec<u32>> = participating
            .iter()
            .map(|&m| self.current[m as usize].clone())
            .collect();
        // Without a change of subscriptions, try to balance by moving only what had no owner.
        if !revocation_required {
            self.reassign(&unassigned, &previous);
        }
        let moved = self.reassign(&all, &previous);

        // Keep the old assignment if the new one is not more balanced.
        if !initializing && moved {
            let after = score(
                participating
                    .iter()
                    .map(|&m| self.current[m as usize].len()),
            );
            if after >= score(before.iter().map(Vec::len)) {
                for (&m, list) in participating.iter().zip(before) {
                    self.current[m as usize] = list;
                }
            }
        }

        Outcome {
            assignment: self.current,
            transferring: None,
            sticky: self.movements.is_sticky(),
        }
    }

    /// How many partitions the topics of a member have.
    fn max_of(&self, member: u32) -> usize {
        self.input.subscribed[member as usize]
            .iter()
            .map(|&t| self.input.of_topic(t).len())
            .sum()
    }

    /// The member with the fewest partitions that subscribes to the topic of this one.
    fn least_loaded(&self, p: u32) -> Option<(usize, u32)> {
        let topic = self.input.topic_of[p as usize];
        self.sorted
            .iter()
            .copied()
            .find(|&(_, member)| self.input.subscribes(member, topic))
    }

    fn give_to_least_loaded(&mut self, p: u32, within_racks: bool) -> bool {
        let topic = self.input.topic_of[p as usize];
        let found = self.sorted.iter().copied().find(|&(_, member)| {
            self.input.subscribes(member, topic)
                && !(within_racks && self.racks.mismatch(self.input, member, p))
        });
        let Some((n, member)) = found else {
            return false;
        };
        self.sorted.remove(&(n, member));
        self.current[member as usize].push(p);
        self.owner[p as usize] = member;
        self.sorted.insert((n + 1, member));
        true
    }

    /// No member could take a partition of its topics from a member that has two or more than it.
    fn is_balanced(&self) -> bool {
        let (Some(&(min, _)), Some(&(max, _))) = (self.sorted.first(), self.sorted.last()) else {
            return true;
        };
        if min + 1 >= max {
            return true;
        }
        // For each topic, the most that an owner of one of its partitions has.
        let mut most: Vec<Option<usize>> = vec![None; self.input.topics.len()];
        self.sorted.iter().all(|&(n, member)| {
            n == self.max_of(member)
                || self.input.subscribed[member as usize].iter().all(|&t| {
                    let most = *most[t as usize].get_or_insert_with(|| {
                        self.input
                            .of_topic(t)
                            .filter_map(|p| self.current.get(self.owner[p as usize] as usize))
                            .map(Vec::len)
                            .max()
                            .unwrap_or(0)
                    });
                    most <= n + 1
                })
        })
    }

    fn reassign(&mut self, partitions: &[u32], previous: &HashMap<u32, (u32, i32)>) -> bool {
        let mut performed = false;
        loop {
            let mut modified = false;
            for &p in partitions {
                let balanced = match self.balanced {
                    Some(balanced) => balanced,
                    None => self.is_balanced(),
                };
                self.balanced = Some(balanced);
                if balanced {
                    break;
                }
                let owner = self.owner[p as usize];
                let Some(have) = self.current.get(owner as usize).map(Vec::len) else {
                    continue;
                };
                let topic = self.input.topic_of[p as usize];
                // Back to who had it before, if that one has much less.
                if let Some(&(before, _)) = previous.get(&p)
                    && self.may_take_back(before, topic)
                    && have > self.current[before as usize].len() + 1
                {
                    self.move_to(p, before);
                } else if let Some((n, member)) = self.least_loaded(p)
                    && have > n + 1
                {
                    self.move_to(p, member);
                } else {
                    continue;
                }
                performed = true;
                modified = true;
            }
            if !modified {
                return performed;
            }
        }
    }

    fn may_take_back(&self, member: u32, topic: u32) -> bool {
        if self.input.subscribes(member, topic) {
            return true;
        }
        // Java takes it from its table of those that take part, and throws if the member is not in it.
        !self.only_subscribers
            && self
                .sorted
                .contains(&(self.current[member as usize].len(), member))
    }

    fn move_to(&mut self, p: u32, to: u32) {
        let p = self
            .movements
            .instead_of(self.input, p, self.owner[p as usize], to);
        let from = self.owner[p as usize];
        self.sorted
            .remove(&(self.current[from as usize].len(), from));
        self.sorted.remove(&(self.current[to as usize].len(), to));
        self.movements.moved(self.input, p, from, to);
        if let Some(at) = self.current[from as usize].iter().position(|&q| q == p) {
            self.current[from as usize].remove(at);
        }
        self.current[to as usize].push(p);
        self.owner[p as usize] = to;
        self.sorted.insert((self.current[to as usize].len(), to));
        self.sorted
            .insert((self.current[from as usize].len(), from));
        self.balanced = None;
    }
}

/// The sum of the differences between all pairs of members. Lower is more balanced.
fn score(sizes: impl Iterator<Item = usize>) -> usize {
    let mut sizes: Vec<usize> = sizes.collect();
    sizes.sort_unstable();
    let mut below = 0;
    let mut score = 0;
    for (i, n) in sizes.into_iter().enumerate() {
        score += i * n - below;
        below += n;
    }
    score
}
