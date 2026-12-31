//! `range` and `roundrobin`.

use std::collections::BTreeMap;

use super::{Input, use_racks};

/// What `range` knows about one topic.
struct Topic {
    /// Its subscribers, static members first.
    consumers: Vec<u32>,
    partitions: std::ops::Range<u32>,
    /// Some consumer of this topic has a rack.
    has_racks: bool,
    needs_racks: bool,
    taken: Vec<bool>,
    /// Partitions before this one are taken.
    first_free: u32,
    left: usize,
    /// How many each consumer got.
    assigned: Vec<usize>,
    each: usize,
    /// How many consumers may still get one more than `each`.
    extra: usize,
}

impl Topic {
    fn max_assignable(&self, consumer: usize) -> usize {
        (self.each + usize::from(self.extra > 0)).saturating_sub(self.assigned[consumer])
    }

    fn racks_match(&self, input: &Input, rack: &[Option<&str>], consumer: usize, p: u32) -> bool {
        rack[self.consumers[consumer] as usize].is_none_or(|rack| {
            self.has_racks && input.replicas[p as usize].iter().any(|r| r == rack)
        })
    }

    fn assign(&mut self, consumer: usize, p: u32, assignment: &mut [Vec<u32>]) {
        assignment[self.consumers[consumer] as usize].push(p);
        self.taken[(p - self.partitions.start) as usize] = true;
        self.left -= 1;
        self.assigned[consumer] += 1;
        if self.assigned[consumer] > self.each {
            self.extra = self.extra.saturating_sub(1);
        }
    }

    /// Each consumer in turn gets the next partitions that it may have.
    fn assign_ranges(
        &mut self,
        racks: Option<(&Input, &[Option<&str>])>,
        assignment: &mut [Vec<u32>],
    ) {
        for consumer in 0..self.consumers.len() {
            if self.left == 0 {
                break;
            }
            let mut wanted = self.max_assignable(consumer);
            while self.first_free < self.partitions.end
                && self.taken[(self.first_free - self.partitions.start) as usize]
            {
                self.first_free += 1;
            }
            let mut p = self.first_free;
            while wanted > 0 && p < self.partitions.end {
                if !self.taken[(p - self.partitions.start) as usize]
                    && racks.is_none_or(|(input, rack)| self.racks_match(input, rack, consumer, p))
                {
                    self.assign(consumer, p, assignment);
                    wanted -= 1;
                }
                p += 1;
            }
        }
    }
}

pub(super) fn range(input: &Input, prefer_rack_aware: bool) -> Vec<Vec<u32>> {
    let rack: Vec<Option<&str>> = input
        .members
        .iter()
        .map(|m| m.rack.as_deref().filter(|r| !r.is_empty()))
        .collect();
    let mut consumers = vec![Vec::new(); input.topics.len()];
    for m in input.static_first() {
        for &t in &input.subscribed[m as usize] {
            let list: &mut Vec<u32> = &mut consumers[t as usize];
            if list.last() != Some(&m) {
                list.push(m);
            }
        }
    }

    let mut topics: Vec<Topic> = (0u32..)
        .zip(consumers)
        .map(|(t, consumers)| {
            let partitions = input.of_topic(t);
            let n = partitions.len();
            let mut racks: Vec<&str> = consumers.iter().filter_map(|&m| rack[m as usize]).collect();
            racks.sort_unstable();
            let needs_racks = !racks.is_empty()
                && use_racks(
                    |r| racks.binary_search(&r).is_ok(),
                    partitions.clone().map(|p| input.replicas[p as usize]),
                    prefer_rack_aware,
                );
            Topic {
                has_racks: !racks.is_empty(),
                needs_racks,
                taken: vec![false; n],
                first_free: partitions.start,
                left: n,
                assigned: vec![0; consumers.len()],
                each: n / consumers.len(),
                extra: n % consumers.len(),
                consumers,
                partitions,
            }
        })
        .collect();

    let mut assignment = vec![Vec::new(); input.ids.len()];
    let rack_aware = topics.iter().any(|t| t.needs_racks);
    if rack_aware {
        assign_with_racks(input, &rack, &mut topics, &mut assignment);
    }
    for topic in &mut topics {
        topic.assign_ranges(None, &mut assignment);
    }
    if rack_aware {
        for partitions in &mut assignment {
            partitions.sort_unstable();
        }
    }
    assignment
}

/// Topics with the same consumers and the same number of partitions stay together: partition `i` of all of them goes
/// to the same consumer, even if that costs a rack match elsewhere.
fn assign_with_racks(
    input: &Input,
    rack: &[Option<&str>],
    topics: &mut [Topic],
    assignment: &mut [Vec<u32>],
) {
    let mut groups: BTreeMap<(Vec<u32>, usize), Vec<usize>> = BTreeMap::new();
    for (t, topic) in topics.iter().enumerate() {
        let n = if topic.has_racks {
            topic.partitions.len()
        } else {
            0
        };
        groups
            .entry((topic.consumers.clone(), n))
            .or_default()
            .push(t);
    }
    for ((consumers, n), group) in groups {
        if let [t] = group[..] {
            if topics[t].needs_racks {
                topics[t].assign_ranges(Some((input, rack)), assignment);
            }
            continue;
        }
        let mut remaining: Vec<usize> = (0..consumers.len()).collect();
        for i in 0..n as u32 {
            let matching = remaining.iter().position(|&consumer| {
                group.iter().all(|&t| {
                    let topic = &topics[t];
                    topic.racks_match(input, rack, consumer, topic.partitions.start + i)
                        && topic.max_assignable(consumer) > 0
                })
            });
            let Some(at) = matching else {
                continue;
            };
            let consumer = remaining[at];
            for &t in &group {
                let p = topics[t].partitions.start + i;
                topics[t].assign(consumer, p, assignment);
            }
            if group
                .iter()
                .all(|&t| topics[t].max_assignable(consumer) == 0)
            {
                remaining.remove(at);
                if remaining.is_empty() {
                    break;
                }
            }
        }
    }
}

/// All partitions in turn, each to the next member that subscribes to its topic.
pub(super) fn round_robin(input: &Input) -> Vec<Vec<u32>> {
    let order = input.static_first();
    let mut assignment = vec![Vec::new(); input.ids.len()];
    let mut at = 0;
    for t in 0..input.topics.len() as u32 {
        for p in input.of_topic(t) {
            // Somebody subscribes to each topic here.
            while !input.subscribes(order[at], t) {
                at = (at + 1) % order.len();
            }
            assignment[order[at] as usize].push(p);
            at = (at + 1) % order.len();
        }
    }
    assignment
}
