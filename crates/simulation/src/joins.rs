//! Joins with faults. The order in which a task reads its topics is not always the same, so there is no single right
//! output. But each result says which values it was made of, and those have to be in the topics, in that order.

use std::collections::BTreeMap;
use std::time::Duration;

use anyhow::{Context as _, Result, ensure};
use fastrand::Rng;
use kafstream::runtime::RawRecord;
use kafstream::{Json, Key, Record, Stream, Table, Timestamp, Topic, Topology, Value};
use serde::{Deserialize, Serialize};

use crate::Cluster;
use crate::app::INPUTS;
use crate::run::{is_readable, is_usable};
use crate::windows::time_of;

/// They are read as tables.
pub const TOPICS: [&str; 2] = ["names", "cities"];

const LOOKED_UP: Topic<String, Both> = Topic::new("looked-up");
const MATCHES: Topic<String, Both> = Topic::new("matches");
const PROFILES: Topic<String, Both> = Topic::new("profiles");
const AGAIN: Topic<String, Both> = Topic::new("profiles-again");
const GROUPS: Topic<u64, Sums> = Topic::new("groups");
/// Of the changes of the groups.
pub(crate) const MOVED: &str = "app-by-city-repartition";
const PAIRS: Topic<String, Pair> = Topic::new("pairs");

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Inner,
    Left,
    Outer,
}

#[derive(Debug, Clone)]
pub(crate) struct Joins {
    tables: Kind,
    streams: Kind,
    distance: i64,
    grace: i64,
}

/// The values of both sides, or of a record and a table.
#[derive(
    Json, schemars::JsonSchema, Serialize, Deserialize, Debug, Clone, PartialEq, Eq, PartialOrd, Ord,
)]
struct Both(Option<u64>, Option<u64>);

/// How many entries of the joined table are in a group, and the sums of both sides.
#[derive(
    Json, schemars::JsonSchema, Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq,
)]
struct Sums(u64, u64, u64);

impl Both {
    /// Often another one when one of the sides changes.
    fn group(&self) -> u64 {
        self.1.or(self.0).unwrap_or(0) % 5
    }
}

/// Time and value.
type Item = (i64, u64);

#[derive(
    Json, schemars::JsonSchema, Serialize, Deserialize, Debug, Clone, PartialEq, Eq, PartialOrd, Ord,
)]
struct Pair(Option<Item>, Option<Item>);

#[derive(Json, schemars::JsonSchema, Serialize, Deserialize, Debug, Clone, Copy)]
struct Timed(i64, u64);

impl Joins {
    pub fn random(random: &mut Rng) -> Self {
        let kind = |random: &mut Rng| match random.u8(..3) {
            0 => Kind::Inner,
            1 => Kind::Left,
            _ => Kind::Outer,
        };
        Joins {
            tables: kind(random),
            streams: kind(random),
            distance: random.i64(0..4000),
            grace: random.i64(0..4000),
        }
    }

    /// Everything that has to wait is sent up to a second later than possible.
    pub fn behind(&self) -> i64 {
        self.distance + self.grace + 2000
    }

    pub fn branch<'t>(&self, t: &'t Topology, s: Stream<'t, String, u64>) {
        let [names, cities] = TOPICS.map(|name| t.table(name, Topic::<String, u64>::new(name)));
        // Record the actual committed interleaving: a lookup has a stream value and a
        // table insertion has none. Deletions are visible as misses at subsequent lookups.
        s.clone()
            .left_join(&names, |v, name| Both(Some(v), name.copied()))
            .merge(names.changes().map(|name| Both(None, Some(name))))
            .to(LOOKED_UP);
        s.clone()
            .join(names.wait_on_miss("pending"), |v, name| {
                Both(Some(v), Some(*name))
            })
            .to(MATCHES);
        let both = |a: Option<&u64>, b: Option<&u64>| Both(a.copied(), b.copied());
        let profiles: Table<'_, _, _> = match self.tables {
            Kind::Inner => names.join(&cities, move |a, b| both(Some(a), Some(b))),
            Kind::Left => names.left_join(&cities, move |a, b| both(Some(a), b)),
            Kind::Outer => names.outer_join(&cities, both),
        };
        profiles.to(PROFILES);
        let sum = |a: &mut Sums, b: Both| {
            *a = Sums(a.0 + 1, a.1 + b.0.unwrap_or(0), a.2 + b.1.unwrap_or(0));
        };
        let less = |a: &mut Sums, b: Both| {
            *a = Sums(a.0 - 1, a.1 - b.0.unwrap_or(0), a.2 - b.1.unwrap_or(0));
        };
        profiles
            .group_by("by-city", |_, both| both.group())
            .aggregate("groups", sum, less)
            .to(GROUPS);
        // One of the sides is there twice.
        profiles
            .join(&cities, |p, city| Both(p.0, Some(*city)))
            .to(AGAIN);

        let s = s.records().map(|r| {
            let time = time_of(r.timestamp.as_millis(), r.value);
            Record::<String, Timed>::new(r.key().clone(), Timed(time, r.value))
                .at(Timestamp::from_millis(time))
        });
        let s = s.values();
        let evens = s.clone().filter(|v| v.1 % 2 == 0);
        let near = evens.near(
            s.filter(|v| v.1 % 2 != 0),
            Duration::from_millis(self.distance as u64),
        );
        let near = near.grace(Duration::from_millis(self.grace as u64));
        let item = |v: &Timed| (v.0, v.1);
        match self.streams {
            Kind::Inner => near.join("pairs", move |a, b| Pair(Some(item(a)), Some(item(b)))),
            Kind::Left => near.left_join("pairs", move |a, b| Pair(Some(item(a)), b.map(item))),
            Kind::Outer => near.outer_join("pairs", move |a, b| Pair(a.map(item), b.map(item))),
        }
        .to(PAIRS);
    }

    /// `now` is the time that all tasks have reached.
    /// `after_windows` says that the records have been through a step that needs their time.
    pub fn check(
        &self,
        cluster: &Cluster,
        inputs: usize,
        after_windows: bool,
        now: i64,
    ) -> Result<()> {
        let mut groups = BTreeMap::<u64, Sums>::new();
        for p in 0..cluster.partitions(INPUTS[0]) {
            let both = self.check_tables(cluster, inputs, after_windows, p);
            let both = both.and_then(|both| {
                self.check_pairs(cluster, inputs, now, p)?;
                Ok(both)
            });
            for both in both.with_context(|| format!("joins of partition {p}"))? {
                let group = groups.entry(both.group()).or_default();
                group.0 += 1;
                group.1 += both.0.unwrap_or(0);
                group.2 += both.1.unwrap_or(0);
            }
        }
        let mut got = BTreeMap::new();
        for p in 0..cluster.partitions(GROUPS.name()) {
            for (group, sums) in read::<u64, Sums>(cluster, GROUPS.name(), p)? {
                match sums {
                    Some(sums) => drop(got.insert(group, sums)),
                    // Perhaps it came and went between two checkpoints.
                    None => drop(got.remove(&group)),
                }
            }
        }
        ensure!(got == groups, "the groups are {got:?}, not {groups:?}");
        Ok(())
    }

    /// Returns what the table of both has to be.
    fn check_tables(
        &self,
        cluster: &Cluster,
        inputs: usize,
        after_windows: bool,
        p: i32,
    ) -> Result<Vec<Both>> {
        // All values that a key has ever had.
        let histories = |topic: &str| -> Result<BTreeMap<String, Vec<Option<u64>>>> {
            let mut all = BTreeMap::new();
            for (key, value) in read::<String, u64>(cluster, topic, p)? {
                all.entry(key).or_insert_with(|| vec![None]).push(value);
            }
            Ok(all)
        };
        let (names, cities) = (histories(TOPICS[0])?, histories(TOPICS[1])?);
        let mut want = Vec::new();
        for topic in &INPUTS[..inputs] {
            let all = cluster.records(topic, p, |r| {
                let of = |r: &RawRecord<'_>| -> Result<_> {
                    let key = <String as Key>::read(r.key.context("no key")?)?;
                    Ok((
                        key,
                        Some(<u64 as Value>::read(r.value.context("no value")?)?),
                    ))
                };
                let gets_there = match after_windows {
                    true => is_usable(&r),
                    false => is_readable(&r),
                };
                gets_there.then(|| of(&r)).transpose()
            })?;
            let all = all.into_iter().filter_map(Result::transpose);
            want.extend(all.collect::<Result<Vec<_>>>()?);
        }
        let mut got = Vec::new();
        // Insertions and lookups share a position in the input history of each key.
        let mut at = BTreeMap::<String, usize>::new();
        let mut waiting = BTreeMap::<String, Vec<u64>>::new();
        let mut matches = Vec::new();
        for (key, joined) in read::<String, Both>(cluster, LOOKED_UP.name(), p)? {
            let Both(value, name) = joined.context("a join without a value")?;
            let history = names.get(&key).map_or(&[None][..], |h| h);
            let i = at.entry(key.clone()).or_default();
            let Some(v) = value else {
                let n = name.context("a table insertion without a name")?;
                *i += 1;
                while history.get(*i) == Some(&None) {
                    *i += 1;
                }
                let next = history.get(*i).copied().flatten();
                ensure!(next == Some(n), "{key}: inserted {n}, expected {next:?}");
                for v in waiting.remove(&key).unwrap_or_default() {
                    matches.push((key.clone(), Some(Both(Some(v), name))));
                }
                continue;
            };
            // Deletions leave no trace. A miss can reveal one, but cannot skip an insertion.
            if name.is_none() && history.get(*i + 1) == Some(&None) {
                *i += 1;
            }
            ensure!(
                history[*i] == name,
                "{key}: looked up {name:?} at position {i} in {history:?}"
            );
            match name {
                None => waiting.entry(key.clone()).or_default().push(v),
                Some(_) => matches.push((key.clone(), Some(Both(value, name)))),
            }
            got.push((key, value));
        }
        for (key, history) in &names {
            let i = at.get(key).copied().unwrap_or_default();
            if let Some(n) = history[i + 1..].iter().flatten().next() {
                anyhow::bail!("{key}: missing insertion of {n}");
            }
        }
        let mut released = read::<String, Both>(cluster, MATCHES.name(), p)?;
        // Stable sort: order is promised per key, not between keys.
        for list in [&mut matches, &mut released] {
            list.sort_by(|a, b| a.0.cmp(&b.0));
        }
        ensure!(
            released == matches,
            "released {released:?}, expected {matches:?}"
        );
        got.sort();
        want.sort();
        ensure!(
            got == want,
            "{got:?} were joined with a table, and not {want:?}"
        );

        let now = |all: &BTreeMap<String, Vec<Option<u64>>>, key: &str| {
            all.get(key).and_then(|h| h.last().copied().flatten())
        };
        let mut want = BTreeMap::new();
        let mut again = BTreeMap::new();
        for key in names.keys().chain(cities.keys()) {
            let (name, city) = (now(&names, key), now(&cities, key));
            let there = match self.tables {
                Kind::Inner => name.is_some() && city.is_some(),
                Kind::Left => name.is_some(),
                Kind::Outer => name.is_some() || city.is_some(),
            };
            if there {
                want.insert(key.clone(), Both(name, city));
            }
            if there && city.is_some() {
                again.insert(key.clone(), Both(name, city));
            }
        }
        let both = want.values().cloned().collect();
        for (topic, want) in [(PROFILES, want), (AGAIN, again)] {
            let mut table = BTreeMap::new();
            for (key, value) in read::<String, Both>(cluster, topic.name(), p)? {
                match value {
                    Some(value) => drop(table.insert(key, value)),
                    None => ensure!(table.remove(&key).is_some(), "{key} was not there"),
                }
            }
            ensure!(table == want, "{topic:?} is {table:?}, not {want:?}");
        }
        Ok(both)
    }

    fn check_pairs(&self, cluster: &Cluster, inputs: usize, now: i64, p: i32) -> Result<()> {
        let mut late = cluster
            .records("dead", p, |r| {
                let headers: kafstream::Headers = r.headers.into();
                let of = headers.text("kstreams.store") == Some("pairs");
                of.then(|| item(&r)).transpose()
            })?
            .into_iter()
            .filter_map(Result::transpose)
            .collect::<Result<Vec<_>>>()?;
        let mut kept = BTreeMap::<String, Vec<Item>>::new();
        for topic in &INPUTS[..inputs] {
            for r in cluster.records(topic, p, |r| is_usable(&r).then(|| item(&r)))? {
                let Some(r) = r.transpose()? else { continue };
                match late.iter().position(|l| *l == r) {
                    Some(i) => drop(late.swap_remove(i)),
                    None => kept.entry(r.0).or_default().push(r.1),
                }
            }
        }
        ensure!(
            late.is_empty(),
            "these are late, but were never written: {late:?}"
        );
        let mut want = Vec::new();
        // Not yet, or only because of the end.
        let mut maybe = Vec::new();
        for (key, all) in &kept {
            let (left, right): (Vec<Item>, Vec<_>) = all.iter().partition(|i| i.1 % 2 == 0);
            let near = |a: &Item, b: &Item| a.0.abs_diff(b.0) <= self.distance as u64;
            for a in &left {
                let partners = right.iter().filter(|b| near(a, b));
                want.extend(partners.map(|b| (key.clone(), Pair(Some(*a), Some(*b)))));
            }
            let mut alone = |item: &Item, pair: Pair| match item
                .0
                .saturating_add(self.distance + self.grace + 1000)
                < now
            {
                true => want.push((key.clone(), pair)),
                false => maybe.push((key.clone(), pair)),
            };
            let mut single = |of: &[Item], others: &[Item], pair: fn(Item) -> Pair| {
                let of = of.iter().filter(|a| !others.iter().any(|b| near(a, b)));
                of.for_each(|a| alone(a, pair(*a)));
            };
            if self.streams != Kind::Inner {
                single(&left, &right, |a| Pair(Some(a), None));
            }
            if self.streams == Kind::Outer {
                single(&right, &left, |b| Pair(None, Some(b)));
            }
        }
        let mut got = Vec::new();
        for (key, pair) in read::<String, Pair>(cluster, PAIRS.name(), p)? {
            let pair = (key, pair.context("a pair without a value")?);
            match maybe.iter().position(|m| *m == pair) {
                Some(i) => drop(maybe.swap_remove(i)),
                None => got.push(pair),
            }
        }
        got.sort();
        want.sort();
        let missing: Vec<_> = want.iter().filter(|w| !got.contains(w)).collect();
        let wrong: Vec<_> = got.iter().filter(|g| !want.contains(g)).collect();
        ensure!(
            got == want,
            "{} pairs, not {}. Missing: {missing:?}, wrong: {wrong:?}",
            got.len(),
            want.len()
        );
        Ok(())
    }
}

fn item(r: &kafstream::runtime::RawRecord<'_>) -> Result<(String, Item)> {
    let value = <u64 as Value>::read(r.value.context("no value")?)?;
    let key = <String as Key>::read(r.key.context("no key")?)?;
    Ok((key, (time_of(r.timestamp, value), value)))
}

fn read<K: Key, V: Value>(cluster: &Cluster, topic: &str, p: i32) -> Result<Vec<(K, Option<V>)>> {
    let all = cluster.records(topic, p, |r| {
        let key = K::read(r.key.context("no key")?)?;
        Ok((key, r.value.map(|v| V::read(V::bare(v))).transpose()?))
    })?;
    all.into_iter().collect()
}

#[tokio::test(start_paused = true)]
async fn the_trace_must_include_every_insertion_in_order() {
    let check = |trace: &[u64], after: usize, lookup: Option<u64>| {
        let cluster = Cluster::start(crate::Sim::new(1));
        for topic in [
            INPUTS[0],
            TOPICS[0],
            TOPICS[1],
            LOOKED_UP.name(),
            MATCHES.name(),
            PROFILES.name(),
            AGAIN.name(),
        ] {
            cluster.create_topic(topic, 1);
        }
        let put = |topic, value: &[u8]| cluster.append(topic, 0, 1, Some(b"ann"), Some(value));
        put(INPUTS[0], &1u64.to_be_bytes());
        for name in [7u64, 7, 8] {
            put(TOPICS[0], &name.to_be_bytes());
        }
        cluster.append(TOPICS[0], 0, 1, Some(b"ann"), None);

        // The match and the trace agree, even when both missed the same update.
        let emit = |topic, pair: Both| put(topic, &serde_json::to_vec(&pair).unwrap());
        let (before, rest) = trace.split_at(after);
        for &name in before {
            emit(LOOKED_UP.name(), Both(None, Some(name)));
        }
        emit(LOOKED_UP.name(), Both(Some(1), lookup));
        for &name in rest {
            emit(LOOKED_UP.name(), Both(None, Some(name)));
        }
        if let Some(first) = lookup.or_else(|| rest.first().copied()) {
            emit(MATCHES.name(), Both(Some(1), Some(first)));
        }
        Joins::random(&mut Rng::with_seed(1)).check_tables(&cluster, 1, false, 0)
    };
    let all = &[7, 7, 8];
    check(all, 0, None).unwrap();
    for wrong in [&[8][..], &[7, 8], &[8, 7, 7], &[7, 7], &[7, 7, 8, 8]] {
        assert!(check(wrong, 0, None).is_err(), "accepted {wrong:?}");
    }
    // There is no deletion between the second 7 and the 8. Only after the 8 can
    // a lookup see either the inserted value or a miss due to the untraced deletion.
    check(all, 2, Some(7)).unwrap();
    assert!(check(all, 2, None).is_err());
    assert!(check(all, 2, Some(8)).is_err());
    check(all, 3, Some(8)).unwrap();
    check(all, 3, None).unwrap();
    assert!(check(all, 3, Some(7)).is_err());
}
