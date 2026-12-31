// Portions adapted from Apache Kafka 4.1.1, licensed to the Apache Software
// Foundation (ASF) under one or more contributor license agreements. See the
// NOTICE file distributed with Kafka for additional information regarding
// copyright ownership. The ASF licenses this file to you under the Apache
// License, Version 2.0 (the "License"); you may not use this file except in
// compliance with the License. You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
// License for the specific language governing permissions and limitations.

//! Kafka 4.1.1 server-side target assignment (not cooperative reconciliation).
//! Caller resolves topics and carries over the old target on static replacement.
//! Missing topic metadata and malformed prior ownership are filtered by this
//! infallible API. Uniform uses Java bucket ordering where reconstructable;
//! within-bucket insertion history and transient HashMap capacity are unavailable.

use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;

pub type Assignment = BTreeMap<Uuid, BTreeSet<i32>>;
#[derive(Clone, Debug, Default)]
pub struct Member {
    pub instance: Option<String>,
    pub topics: BTreeSet<Uuid>,
    pub target: Assignment,
}
type Members = BTreeMap<String, Member>;
type Counts = BTreeMap<Uuid, i32>;
type Assignments = BTreeMap<String, Assignment>;
type Partition = (Uuid, i32);

/// The caller validates `kind` before invoking the assignor.
pub fn assign(kind: &str, members: &Members, partitions: &Counts) -> Assignments {
    let mut ids: Vec<_> = members.keys().collect();
    if ids.is_empty() {
        return BTreeMap::new();
    }
    if kind == "range" {
        return range(ids, members, partitions);
    }
    let cap = map_capacity(ids.len());
    ids.sort_by(|a, b| {
        bucket(string_hash(a), cap)
            .cmp(&bucket(string_hash(b), cap))
            .then_with(|| a.encode_utf16().cmp(b.encode_utf16()))
    });
    let mut subscribers: BTreeMap<Uuid, Vec<usize>> = BTreeMap::new();
    for (i, id) in ids.iter().enumerate() {
        for &t in &members[*id].topics {
            if partitions.get(&t).is_some_and(|&n| n >= 0) {
                subscribers.entry(t).or_default().push(i);
            }
        }
    }
    if subscribers.is_empty() {
        return BTreeMap::new();
    }
    let homogeneous = subscribers.values().all(|v| v.len() == ids.len());
    let mut seen = BTreeSet::new();
    let mut old = vec![vec![]; ids.len()];
    for (i, id) in ids.iter().enumerate() {
        let target = &members[*id].target;
        let mut topics: Vec<_> = target.keys().copied().collect();
        topics.sort_by_key(|&t| {
            (
                bucket(uuid_hash(t), map_capacity(target.len())),
                uuid_order(t),
            )
        });
        for t in topics {
            if !subscribers.get(&t).is_some_and(|s| s.contains(&i)) {
                continue;
            }
            let mut ps: Vec<_> = target[&t].iter().copied().collect();
            let cap = set_capacity(ps.len());
            ps.sort_by_key(|&p| (bucket(p as u32, cap), p));
            old[i].extend(
                ps.into_iter()
                    .filter(|&p| (0..partitions[&t]).contains(&p) && seen.insert((t, p)))
                    .map(|p| (t, p)),
            );
        }
    }
    let result = if homogeneous {
        uniform_homogeneous(
            subscribers.keys().copied().collect(),
            old,
            &seen,
            partitions,
        )
    } else {
        uniform_heterogeneous(&subscribers, &old, partitions)
    };
    ids.into_iter().cloned().zip(result).collect()
}

fn range(mut ids: Vec<&String>, members: &Members, partitions: &Counts) -> Assignments {
    ids.sort_by(
        |a, b| match (&members[*a].instance, &members[*b].instance) {
            (Some(a), Some(b)) => a.encode_utf16().cmp(b.encode_utf16()),
            (Some(_), None) => std::cmp::Ordering::Less,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            (None, None) => a.encode_utf16().cmp(b.encode_utf16()),
        },
    );
    let mut output: Assignments = ids
        .iter()
        .map(|&id| (id.clone(), Assignment::new()))
        .collect();
    for (&topic, &n) in partitions {
        let subs: Vec<_> = ids
            .iter()
            .copied()
            .filter(|&id| members[id].topics.contains(&topic))
            .collect();
        if n <= 0 || subs.is_empty() {
            continue;
        }
        let count = subs.len() as i32;
        let mut start = 0;
        for (i, id) in subs.into_iter().enumerate() {
            let end = start + n / count + i32::from((i as i32) < n % count);
            if end > start {
                output
                    .get_mut(id)
                    .unwrap()
                    .insert(topic, (start..end).collect());
            }
            start = end;
        }
    }
    output
}

fn string_hash(key: &str) -> u32 {
    key.encode_utf16()
        .fold(0u32, |h, c| h.wrapping_mul(31).wrapping_add(c.into()))
}
fn uuid_hash(t: Uuid) -> u32 {
    let n = t.as_u128();
    (n ^ (n >> 32) ^ (n >> 64) ^ (n >> 96)) as u32
}
fn uuid_order(t: Uuid) -> (i64, i64) {
    let n = t.as_u128();
    ((n >> 64) as i64, n as i64)
}
fn bucket(h: u32, cap: usize) -> usize {
    ((h ^ (h >> 16)) as usize) & (cap - 1)
}
fn map_capacity(n: usize) -> usize {
    (n + n.div_ceil(3)).max(16).next_power_of_two()
}
fn set_capacity(n: usize) -> usize {
    (n + n / 3 + 1).max(16).next_power_of_two()
}

fn uniform_homogeneous(
    mut topics: Vec<Uuid>,
    old: Vec<Vec<Partition>>,
    seen: &BTreeSet<Partition>,
    counts: &Counts,
) -> Vec<Assignment> {
    let mut output = vec![Assignment::new(); old.len()];
    let cap = set_capacity(topics.len());
    topics.sort_by_key(|&t| (bucket(uuid_hash(t), cap), uuid_order(t)));
    let total: usize = topics.iter().map(|t| counts[t] as usize).sum();
    let mut free: Vec<_> = topics
        .into_iter()
        .flat_map(|t| (0..counts[&t]).map(move |p| (t, p)))
        .filter(|p| !seen.contains(p))
        .collect();
    let n = old.len();
    let (min, mut extras) = (total / n, total % n);
    let mut shortages = Vec::with_capacity(n);
    for (i, previous) in old.into_iter().enumerate() {
        let mut extra = extras > 0;
        let quota = min + usize::from(extra);
        let kept = quota.min(previous.len());
        for &(t, p) in &previous[..kept] {
            output[i].entry(t).or_default().insert(p);
        }
        free.extend_from_slice(&previous[kept..]);
        let mut left = quota - kept;
        if left > 0 && extra && n - i > extras {
            extra = false;
            left -= 1;
        }
        extras -= usize::from(extra);
        shortages.push(left);
    }
    let mut free = free.into_iter();
    for (target, quota) in output.iter_mut().zip(shortages) {
        for (t, p) in free.by_ref().take(quota) {
            target.entry(t).or_default().insert(p);
        }
    }
    debug_assert!(free.next().is_none());
    output
}

fn uniform_heterogeneous(
    subscribers: &BTreeMap<Uuid, Vec<usize>>,
    old: &[Vec<Partition>],
    counts: &Counts,
) -> Vec<Assignment> {
    let mut owners: BTreeMap<_, _> = subscribers
        .keys()
        .map(|&t| (t, vec![None; counts[&t] as usize]))
        .collect();
    let mut loads = vec![0; old.len()];
    for (i, previous) in old.iter().enumerate() {
        loads[i] = previous.len() as i64;
        for &(t, p) in previous {
            owners.get_mut(&t).unwrap()[p as usize] = Some(i);
        }
    }
    let mut topics: Vec<_> = subscribers.keys().copied().collect();
    topics.sort_by(|a, b| {
        let na = subscribers[a].len();
        let nb = subscribers[b].len();
        let wa = f64::from(counts[a]) / na as f64;
        let wb = f64::from(counts[b]) / nb as f64;
        wb.total_cmp(&wa)
            .then_with(|| na.cmp(&nb))
            .then_with(|| uuid_order(*a).cmp(&uuid_order(*b)))
    });
    for t in &topics {
        let mut lanes = Lanes::new(&subscribers[t], &loads);
        for o in owners
            .get_mut(t)
            .unwrap()
            .iter_mut()
            .filter(|o| o.is_none())
        {
            let i = lanes.least(&loads);
            *o = Some(i);
            loads[i] += 1;
        }
    }
    topics.retain(|t| subscribers[t].len() > 1);
    let mut last_changed = None;
    'passes: for _ in 0..16 {
        for (i, t) in topics.iter().enumerate() {
            if last_changed == Some(i) {
                break 'passes;
            }
            if balance_topic(&subscribers[t], owners.get_mut(t).unwrap(), &mut loads)
                || last_changed.is_none()
            {
                last_changed = Some(i);
            }
        }
    }
    let mut output = vec![Assignment::new(); old.len()];
    for (t, slots) in owners {
        for (p, i) in slots.into_iter().enumerate() {
            output[i.unwrap()].entry(t).or_default().insert(p as i32);
        }
    }
    output
}

// Snapshot the initial load order and fill/drain ranges of equally loaded
// members, rather than re-sorting after each partition movement.
struct Lanes {
    members: Vec<usize>,
    low_end: usize,
    low_level: i64,
    low_next: usize,
    high_start: usize,
    high_end: usize,
    high_level: i64,
    high_next: usize,
}
impl Lanes {
    fn new(subs: &[usize], loads: &[i64]) -> Self {
        let mut members = subs.to_vec();
        members.sort_by_key(|&i| (loads[i], i));
        let n = members.len();
        Self {
            low_end: 0,
            low_level: loads[members[0]] - 1,
            low_next: 0,
            high_start: n,
            high_end: n,
            high_level: loads[members[n - 1]] + 1,
            high_next: n,
            members,
        }
    }
    fn least(&mut self, loads: &[i64]) -> usize {
        if self.low_next >= self.low_end {
            self.low_level += 1;
            while self.low_end < self.members.len()
                && loads[self.members[self.low_end]] == self.low_level
            {
                self.low_end += 1;
            }
            self.low_next = 0;
        }
        let i = self.members[self.low_next];
        self.low_next += 1;
        i
    }
    fn most(&mut self, loads: &[i64]) -> Option<usize> {
        if self.high_next <= self.high_start {
            if self.high_end <= self.high_start && self.high_start > 0 {
                self.high_level = loads[self.members[self.high_start - 1]];
            } else {
                self.high_level -= 1;
            }
            while self.high_start > 0 && loads[self.members[self.high_start - 1]] == self.high_level
            {
                self.high_start -= 1;
            }
            self.high_next = self.high_end;
        }
        self.high_next = self.high_next.checked_sub(1)?;
        Some(self.members[self.high_next])
    }
    fn exclude_most(&mut self) {
        self.high_end -= 1;
        self.members.swap(self.high_next, self.high_end);
    }
    fn balanced(&self) -> bool {
        self.high_level - self.low_level <= 1
    }
}
fn balance_topic(subs: &[usize], owners: &mut [Option<usize>], loads: &mut [i64]) -> bool {
    let mut lanes = Lanes::new(subs, loads);
    // Initial range levels start one above/below the actual load extrema.
    if lanes.high_level - lanes.low_level <= 3 {
        return false;
    }
    let mut donors: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
    for (p, i) in owners.iter().enumerate() {
        donors.entry(i.unwrap()).or_default().push(p);
    }
    let mut changed = false;
    while !lanes.balanced() {
        let (donor, p) = loop {
            let Some(donor) = lanes.most(loads) else {
                return changed;
            };
            if let Some(p) = donors.get_mut(&donor).and_then(Vec::pop) {
                break (donor, p);
            }
            lanes.exclude_most();
        };
        let receiver = lanes.least(loads);
        if lanes.balanced() {
            break;
        }
        owners[p] = Some(receiver);
        loads[donor] -= 1;
        loads[receiver] += 1;
        changed = true;
    }
    changed
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: Uuid = Uuid::from_u128(0x4f5f80e2cdd54f0888e424db129e8f3b);
    const B: Uuid = Uuid::from_u128(0x4f6f81e2cdd54f0888e581db3e9e9851);
    const C: Uuid = Uuid::from_u128(0x4f7f8253c7d54cb0b3e583242e80d0b1);

    fn target(parts: &[(Uuid, &[i32])]) -> Assignment {
        parts
            .iter()
            .map(|(topic, ps)| (*topic, ps.iter().copied().collect()))
            .collect()
    }

    fn member(instance: Option<&str>, topics: &[Uuid], old: &[(Uuid, &[i32])]) -> Member {
        Member {
            instance: instance.map(str::to_owned),
            topics: topics.iter().copied().collect(),
            target: target(old),
        }
    }

    // RangeAssignorTest.testMixedStaticMembership.
    #[test]
    fn range_mixed_static_membership() {
        let mut members = BTreeMap::from([
            ("A".into(), member(Some("instanceA"), &[A], &[])),
            ("B".into(), member(None, &[A], &[])),
            ("C".into(), member(Some("instanceC"), &[A], &[])),
        ]);
        let counts = BTreeMap::from([(A, 5)]);
        let first = assign("range", &members, &counts);
        assert_eq!(first["A"], target(&[(A, &[0, 1])]));
        assert_eq!(first["C"], target(&[(A, &[2, 3])]));
        assert_eq!(first["B"], target(&[(A, &[4])]));
        let a = members.remove("A").unwrap();
        members.insert("ZZ".into(), a);
        let new = assign("range", &members, &counts);
        assert_eq!(new["ZZ"], first["A"]);
        assert_eq!(new["B"], first["B"]);
        assert_eq!(new["C"], first["C"]);
    }

    // OptimizedUniformAssignmentBuilderTest.testFirstAssignmentTwoMembersTwoTopicsNoMemberRacks.
    #[test]
    fn uniform_first_assignment_two_members_two_topics_no_member_racks() {
        let members = BTreeMap::from([
            ("A".into(), member(None, &[A, C], &[])),
            ("B".into(), member(None, &[A, C], &[])),
        ]);
        let result = assign("uniform", &members, &BTreeMap::from([(A, 3), (C, 2)]));
        assert_eq!(result["A"], target(&[(C, &[0, 1])]));
        assert_eq!(result["B"], target(&[(A, &[0, 1, 2])]));
    }

    // OptimizedUniformAssignmentBuilderTest.testReassignmentStickinessWhenAlreadyBalanced.
    #[test]
    fn uniform_reassignment_stickiness_when_already_balanced() {
        let members = BTreeMap::from([
            ("A".into(), member(None, &[A], &[(A, &[0, 3])])),
            ("B".into(), member(None, &[A], &[(A, &[1])])),
            ("C".into(), member(None, &[A], &[(A, &[2, 4])])),
        ]);
        let result = assign("uniform", &members, &BTreeMap::from([(A, 5)]));
        for (id, m) in members {
            assert_eq!(result[&id], m.target);
        }
    }

    // UniformHeterogeneousAssignmentBuilderTest.testReassignmentForTwoMembersThreeTopicsGivenUnbalancedPrevAssignment.
    #[test]
    fn uniform_heterogeneous_reassignment_given_unbalanced_prev_assignment() {
        let members = BTreeMap::from([
            ("A".into(), member(None, &[A], &[(A, &[0, 1, 2])])),
            ("B".into(), member(None, &[A, B], &[(A, &[3]), (B, &[0])])),
            (
                "C".into(),
                member(
                    None,
                    &[A, B, C],
                    &[(A, &[4, 5]), (B, &[1, 2, 3]), (C, &[0, 1, 2, 3])],
                ),
            ),
        ]);
        let result = assign(
            "uniform",
            &members,
            &BTreeMap::from([(A, 6), (B, 4), (C, 4)]),
        );
        assert_eq!(result["A"], target(&[(A, &[0, 1, 2, 5])]));
        assert_eq!(result["B"], target(&[(A, &[3]), (B, &[0, 1, 2, 3])]));
        assert_eq!(result["C"], target(&[(A, &[4]), (C, &[0, 1, 2, 3])]));
    }

    #[test]
    fn uniform_exhaustive_small_subscription_changes() {
        let counts = BTreeMap::from([(A, 2), (B, 3)]);
        for before in 0..64u32 {
            for after in 0..64u32 {
                let from_mask = |mask: u32, previous: &Assignments| -> Members {
                    ["A", "B", "C"]
                        .into_iter()
                        .enumerate()
                        .map(|(i, id)| {
                            let topics = [A, B]
                                .into_iter()
                                .enumerate()
                                .filter(|(j, _)| mask & (1 << (2 * i + j)) != 0)
                                .map(|(_, t)| t)
                                .collect();
                            (
                                id.into(),
                                Member {
                                    instance: None,
                                    topics,
                                    target: previous.get(id).cloned().unwrap_or_default(),
                                },
                            )
                        })
                        .collect()
                };
                let initial = assign("uniform", &from_mask(before, &Assignments::new()), &counts);
                let members = from_mask(after, &initial);
                let result = assign("uniform", &members, &counts);
                for (&topic, &n) in &counts {
                    let mut owned = BTreeSet::new();
                    for (id, target) in &result {
                        if let Some(partitions) = target.get(&topic) {
                            assert!(members[id].topics.contains(&topic));
                            assert!(partitions.iter().copied().all(|p| owned.insert(p)));
                        }
                    }
                    let needed = if members.values().any(|m| m.topics.contains(&topic)) {
                        n
                    } else {
                        0
                    };
                    assert_eq!(owned, (0..needed).collect());
                }
            }
        }
    }
}
