//! Random applications, and what they have to compute.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context as _, Result, ensure};
use fastrand::Rng;
use kafstream::testing::TestDriver;
use kafstream::{
    Context, Guarantee, Map, OnError, Processor, Record, State, Stores, Stream, Topic, Topology,
};

use crate::iceberg;
use crate::joins::{self, Joins};
use crate::kafka::Seen;
use crate::sales::{self, Sales};
use crate::sink::{LooseSink, SimSink};
use crate::windows::Windows;
use crate::{Cluster, Sim};

pub type In = Topic<String, u64>;

pub const INPUTS: [&str; 2] = ["in", "more"];
const DEAD: &str = "dead";
pub(crate) const CHANGES: &str = "ordinary-changes";
pub(crate) const TOTALS: &str = "ordinary-totals";
/// Everything that the ends get too, with keys that are not those of the tasks.
pub(crate) const OTHER_KEYS: &str = "other-keys";

#[derive(Debug, Clone)]
enum Step {
    Filter,
    Map,
    FlatMap,
    TryMap,
    /// Asks somebody who may take long, fail, or never answer.
    Call,
}

/// How long IDs are remembered: longer than any run, so that it does not matter when the records come.
const FOREVER: Duration = Duration::from_hours(1000);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum End {
    /// All records, as they are.
    Stream,
    /// The count per key, whenever it changes.
    CountChanges,
    /// The same, with `process`.
    Process,
    /// A processor with several stores, see [`Buckets`].
    Buckets,
    /// The count per key, once per checkpoint.
    Count,
    Sum,
    Max,
}

impl End {
    /// Whether only the last value of each key matters.
    fn is_table(self) -> bool {
        matches!(self, End::Count | End::Sum | End::Max)
    }
}

/// Counts in several stores at once, and compares them all the time. Every third value of a bucket is sent, so the
/// output does not depend on the order of the input.
struct Buckets;

#[derive(Stores)]
struct Counts {
    /// Sum of all entries.
    total: State<u64>,
    /// The bucket that was used last.
    last: State<u64>,
    entries: Map<u64, u64>,
    /// The same for all keys of the partition.
    #[store(per_partition)]
    all: State<u64>,
    #[store(per_partition)]
    by_bucket: Map<(u64, String), u64>,
}

impl Processor for Buckets {
    type Key = String;
    type In<'a> = u64;
    type Out = u64;
    type State = Counts;

    async fn process(
        &self,
        counts: &mut Counts,
        r: Record<String, Self::In<'_>>,
        cx: &mut Context<'_, u64>,
    ) -> Result<()> {
        let bucket = r.value % 20;
        // Which entry this is depends on the state, so it can only be loaded when that is known.
        if let Some(last) = *counts.last {
            let shared = counts.by_bucket.get(&(last, r.key().clone())).await;
            let own = counts.entries.get(&last).await;
            ensure!(shared == own, "bucket {last}: {shared:?} and {own:?}");
        }
        let n = counts.entries.get(&bucket).await.copied().unwrap_or(0) + 1;
        let shared = (bucket, r.key().clone());
        let total = counts.total.unwrap_or(0) + 1;
        *counts.last = Some(bucket);
        *counts.all.get_or_insert_default() += 1;
        if n < 3 {
            counts.entries.put(&bucket, n);
            counts.by_bucket.put(&shared, n);
            *counts.total = Some(total);
        } else {
            counts.entries.remove(&bucket);
            counts.by_bucket.remove(&shared);
            *counts.total = Some(total - 3);
            *counts.all = counts.all.map(|n| n - 3);
            cx.send(bucket).await;
        }
        if r.value.is_multiple_of(5) {
            let (mut all, mut sum) = (counts.entries.range(..), 0);
            while let Some((_, n)) = all.next().await {
                sum += *n;
            }
            ensure!(Some(sum) == *counts.total, "{sum} and {:?}", counts.total);
            let mut some = counts.entries.range(5..15);
            while let Some((b, n)) = some.next().await {
                ensure!(counts.entries.get(&b).await == Some(&*n), "bucket {b}");
            }
        }
        if r.value.is_multiple_of(50) {
            let (mut all, mut sum) = (counts.by_bucket.range(..), 0);
            while let Some((_, n)) = all.next_back().await {
                sum += *n;
            }
            ensure!(Some(sum) == *counts.all, "{sum} and {:?}", counts.all);
        }
        Ok(())
    }
}

/// A record of the input.
#[derive(Debug, Clone)]
pub struct Sent {
    pub topic: usize,
    pub key: String,
    pub value: u64,
    /// Whether its time can be right (T-15).
    pub possible: bool,
}

/// What an application does.
#[derive(Debug, Clone)]
pub struct Shape {
    pub(crate) guarantee: Guarantee,
    pub inputs: usize,
    before: Vec<Step>,
    moves: bool,
    /// Of the topic for that, if it is another number than that of the input.
    partitions: Option<u32>,
    after: Vec<Step>,
    dedupes: bool,
    ends: Vec<End>,
    /// How often tables are written, if not with each checkpoint.
    pub(crate) every: Option<u64>,
    external: u8,
    /// Which of these only take items, and whether there is no topic in front of them.
    loose: (u8, bool),
    pub(crate) period: Option<i64>,
    pub(crate) windows: Option<Windows>,
    pub(crate) joins: Option<Joins>,
    /// Only if there is a schema registry.
    pub(crate) sales: Option<Sales>,
    other_keys: bool,
}

fn steps(random: &mut Rng) -> Vec<Step> {
    let step = |random: &mut Rng| match random.u8(..5) {
        0 => Step::Filter,
        1 => Step::Map,
        2 => Step::FlatMap,
        3 => Step::Call,
        _ => Step::TryMap,
    };
    (0..random.usize(..3)).map(|_| step(random)).collect()
}

/// The answer is always the same, but not when it comes. Without a simulation, right away.
async fn ask(sim: Option<Arc<Sim>>, v: u64) -> Result<Option<u64>> {
    if let Some(sim) = sim {
        tokio::time::sleep(sim.delay(Duration::from_millis(60))).await;
        ensure!(!sim.fault(0.1), "no answer for {v}");
        // Not often enough that all attempts for a record hang: then it is a dead letter, and nobody has made a mistake.
        if sim.fault(0.001) {
            std::future::pending::<()>().await;
        }
    }
    // It would not help to ask again.
    Ok((!v.is_multiple_of(13)).then_some(v + 3))
}

fn apply<'t>(
    mut s: Stream<'t, String, u64>,
    steps: &[Step],
    sim: Option<&Arc<Sim>>,
) -> Stream<'t, String, u64> {
    for step in steps {
        s = match step {
            Step::Filter => s.filter(|v| v % 3 != 0),
            Step::Map => s.map(|v| v * 2 + 1),
            Step::FlatMap => s.flat_map(|v| [v, v + 1_000_000]),
            Step::Call => s
                .map_async(5, sim.cloned(), async |sim, v| ask(sim, v).await)
                .try_map(|v| v.context("nobody knows")),
            Step::TryMap => s.try_map(|v| {
                ensure!(v % 11 != 0, "{v} is not allowed");
                Ok(v)
            }),
        };
    }
    s
}

pub(crate) enum Destination {
    Sim(SimSink),
    Iceberg(Box<iceberg::Target>),
    Loose(LooseSink),
}

impl Shape {
    pub fn random(random: &mut Rng) -> Self {
        let end = |random: &mut Rng| match random.u8(..8) {
            6.. => End::Buckets,
            0 => End::Stream,
            1 => End::CountChanges,
            2 => End::Process,
            3 => End::Count,
            4 => End::Sum,
            _ => End::Max,
        };
        Shape {
            guarantee: Guarantee::ExactlyOnce,
            inputs: random.usize(1..=2),
            before: steps(random),
            moves: random.bool(),
            partitions: random.bool().then(|| random.u32(1..6)),
            after: steps(random),
            dedupes: random.u8(..4) == 0,
            ends: (0..random.usize(1..=3)).map(|_| end(random)).collect(),
            every: random.bool().then(|| random.u64(1..5000)),
            external: random.u8(..8),
            loose: (random.u8(..8), random.bool()),
            period: random.bool().then(|| random.i64(200..4000)),
            windows: random.bool().then(|| Windows::random(random)),
            joins: random.bool().then(|| Joins::random(random)),
            sales: (random.u8(..3) == 0).then(|| Sales::random(random)),
            other_keys: random.bool(),
        }
    }

    pub(crate) fn at_least_once(&mut self) {
        self.guarantee = Guarantee::AtLeastOnce;
        // Keep the reference independent of timing and of duplicates in intermediate topics.
        self.moves = false;
        self.windows = None;
        self.joins = None;
        self.sales = None;
        // Exercise the checkpoint outbox alongside ordinary output in every such run.
        self.external |= 1;
        self.loose = (0, false);
    }

    pub fn topology(&self) -> Topology {
        self.topology_with_sinks(None, |_, _| None)
    }

    pub(crate) fn topology_with_sinks(
        &self,
        sim: Option<&Arc<Sim>>,
        external: impl Fn(&str, bool) -> Option<Destination>,
    ) -> Topology {
        let t = Topology::new("app");
        t.on_error(OnError::dead_letters(DEAD));
        let mut s = t.stream(In::new(INPUTS[0]));
        if self.inputs > 1 {
            s = s.merge(t.stream(In::new(INPUTS[1])));
        }
        if let Some(period) = self.period {
            crate::ticks::branch(s.clone(), period, self.guarantee);
        }
        if let Some(windows) = &self.windows {
            windows.branch(s.clone());
        }
        if let Some(joins) = &self.joins {
            joins.branch(&t, s.clone());
        }
        if let Some(sales) = &self.sales {
            sales.branch(&t);
        }
        s = apply(s, &self.before, sim);
        if self.moves {
            s = s.repartition("moved", |v| format!("m{}", v % 7));
            if let Some(n) = self.partitions {
                s = s.partitions(n);
            }
        }
        s = apply(s, &self.after, sim);
        if self.dedupes {
            // Many come more than once, and which of them is the first one makes no difference.
            s = s.map(|v| v % 200).dedupe_by("seen", FOREVER, |v| *v);
        }
        if self.guarantee == Guarantee::AtLeastOnce {
            let counts = s.clone().count("ordinary");
            counts.changes().to(In::new(CHANGES));
            counts.to(In::new(TOTALS));
        }
        if self.other_keys {
            let other = In::new(OTHER_KEYS).with_key(|v| format!("o{}", v % 5));
            s.clone().to(other);
        }
        for (i, end) in self.ends.iter().enumerate() {
            const STORES: [&str; 3] = ["store-0", "store-1", "store-2"];
            let (s, out, store) = (s.clone(), In::named(self.output(i)), STORES[i]);
            let deliver = |to: kafstream::Delivering<'_>| {
                if self.loose.1 {
                    to.direct();
                }
            };
            let stream = |s: Stream<'_, String, u64>| {
                if self.sends_external(i)
                    && let Some(sink) = external(out.name(), false)
                {
                    match sink {
                        Destination::Sim(sink) => s.clone().to_sink(out.name(), sink),
                        Destination::Iceberg(sink) => s.clone().to_sink(out.name(), *sink),
                        Destination::Loose(sink) => {
                            deliver(s.clone().to_at_least_once(out.name(), sink));
                        }
                    }
                }
                let to = s.to(out);
                if self.guarantee == Guarantee::AtLeastOnce {
                    to.confirmed();
                }
            };
            let every = |to: kafstream::Sending<'_>| {
                if let Some(ms) = self.every {
                    to.every(Duration::from_millis(ms));
                }
            };
            let table = |t: kafstream::Table<'_, String, u64>| {
                if self.sends_external(i)
                    && let Some(sink) = external(out.name(), true)
                {
                    match sink {
                        Destination::Sim(sink) => every(t.to_sink(out.name(), sink)),
                        Destination::Iceberg(sink) => every(t.to_sink(out.name(), *sink)),
                        Destination::Loose(sink) => {
                            deliver(t.to_at_least_once(out.name(), sink));
                        }
                    }
                }
                let to = t.to(out);
                every(if self.guarantee == Guarantee::AtLeastOnce {
                    to.confirmed()
                } else {
                    to
                });
            };
            match end {
                End::Stream => stream(s),
                End::CountChanges => stream(s.count(store).changes()),
                End::Process => stream(s.process(store, |n: &mut State<u64>, _, cx| {
                    let now = n.unwrap_or(0) + 1;
                    **n = Some(now);
                    cx.send(now);
                    Ok(())
                })),
                End::Buckets => stream(s.process_as(store, Buckets)),
                End::Count => table(s.count(store)),
                End::Sum => table(s.reduce(store, |a, b| a.wrapping_add(b))),
                End::Max => table(s.reduce(store, u64::max)),
            }
        }
        // All of its uses were clones.
        s.ignore();
        t
    }

    fn sends_external(&self, i: usize) -> bool {
        self.external & (1 << i) != 0
    }

    pub(crate) fn external(&self, name: &str) -> Option<bool> {
        let i: usize = name.strip_prefix("out-")?.parse().ok()?;
        self.sends_external(i).then(|| self.ends[i].is_table())
    }

    pub(crate) fn is_loose(&self, name: &str) -> bool {
        let i = name.strip_prefix("out-").and_then(|i| i.parse().ok());
        i.is_some_and(|i| self.loose_at(i))
    }

    fn loose_at(&self, i: usize) -> bool {
        self.sends_external(i) && self.loose.0 & (1 << i) != 0
    }

    pub(crate) fn external_outputs(&self) -> impl Iterator<Item = (String, bool)> + '_ {
        self.ends
            .iter()
            .enumerate()
            .filter(|(i, _)| self.sends_external(*i) && !self.loose_at(*i))
            .map(|(i, end)| (self.output(i), end.is_table()))
    }

    pub(crate) fn is_table(&self, topic: &str) -> bool {
        let mut ends = self.ends.iter().enumerate();
        ends.any(|(i, end)| self.output(i) == topic && end.is_table())
    }

    fn output(&self, i: usize) -> String {
        format!("out-{i}")
    }

    pub(crate) fn uses_time_for_ids(&self) -> bool {
        self.dedupes
    }

    /// Checks what depends on the order in which the topics were read, and so has no reference.
    pub(crate) fn check_branches(&self, cluster: &Cluster, now: i64) -> Result<()> {
        if let Some(period) = self.period {
            crate::ticks::check_portions(cluster, period)?;
        }
        if let Some(windows) = &self.windows {
            windows.check(cluster, self.inputs, now)?;
        }
        match &self.joins {
            Some(joins) => {
                let after_windows = self.windows.is_some();
                joins.check(cluster, self.inputs, after_windows, now)
            }
            None => Ok(()),
        }
    }

    /// The longest time until a table is written.
    pub(crate) fn longest_every(&self) -> i64 {
        let windows = self.windows.as_ref().map_or(0, Windows::every);
        windows.max(self.every.unwrap_or(0) as i64)
    }

    /// How much time has to pass after the last record until nothing more can come.
    pub(crate) fn settled_after(&self) -> i64 {
        let windows = self.windows.as_ref().map_or(0, Windows::settled_after);
        let every = self.every.unwrap_or(0) as i64;
        windows
            .max(self.joins.as_ref().map_or(0, Joins::behind))
            .max(every)
    }

    /// How far the time of others is behind that of the first tasks.
    pub(crate) fn behind(&self) -> i64 {
        let windows = self.windows.as_ref().map_or(0, Windows::behind);
        windows.max(self.joins.as_ref().map_or(0, Joins::behind))
    }

    /// Topics whose records have to be processed until everything is done.
    pub fn sources(&self) -> Vec<String> {
        let inputs = INPUTS[..self.inputs].iter().map(|t| t.to_string());
        let moved = self.moves.then(|| "app-moved-repartition".to_string());
        let windows = self.windows.as_ref().and_then(Windows::source);
        let tables = self.joins.iter();
        let tables = tables.flat_map(|_| joins::TOPICS.into_iter().chain([joins::MOVED]));
        let tables = tables.map(str::to_string);
        let loose = (0..self.ends.len()).filter(|i| self.loose_at(*i) && !self.loose.1);
        let loose = loose.map(|i| format!("app-{}-repartition", self.output(i)));
        let sales = self.sales.iter();
        let sales = sales.flat_map(|_| [sales::TOPIC, sales::MOVED].map(str::to_string));
        let all = inputs
            .chain(moved)
            .chain(windows)
            .chain(tables)
            .chain(sales);
        all.chain(loose).collect()
    }

    /// Compares visible output with that of the test driver. `read` returns what is in a topic.
    pub fn check(&self, input: &[Sent], read: impl Fn(&str) -> Result<Vec<Seen>>) -> Result<()> {
        // What is late depends on when the tasks run.
        let shape = Shape {
            windows: None,
            joins: None,
            sales: None,
            // In the end, it makes no difference.
            every: None,
            ..self.clone()
        };
        let mut reference = TestDriver::new(shape.topology());
        // Only these two have steps that need the time.
        let needs_time = self.windows.is_some() || self.joins.is_some();
        let mut dead = Vec::new();
        for sent in input {
            // They come first, so the others do not get such a record (A-21).
            if needs_time && !sent.possible {
                dead.push((sent.key.clone(), sent.value));
                continue;
            }
            let topic = In::new(INPUTS[sent.topic]);
            reference.send(topic, sent.key.clone(), sent.value);
        }
        dead.extend(reference.received(In::new(DEAD)));
        let repeats = self.guarantee == Guarantee::AtLeastOnce;
        if repeats {
            let want: BTreeMap<_, _> = reference.received(In::new(TOTALS)).into_iter().collect();
            let changes = read(CHANGES)?
                .into_iter()
                .map(entry)
                .collect::<Result<_>>()?;
            check_counts(changes, &want)?;
            let last = read(TOTALS)?
                .into_iter()
                .map(entry)
                .collect::<Result<BTreeMap<_, _>>>()?;
            ensure!(last == want, "{TOTALS}: {last:?}, expected {want:?}");
        }
        for (i, end) in self.ends.iter().enumerate() {
            let topic = self.output(i);
            let want = reference.received(In::named(topic.clone()));
            let got = read(&topic)?
                .into_iter()
                .map(entry)
                .collect::<Result<Vec<_>>>()?;
            match end.is_table() {
                true => {
                    let last: BTreeMap<_, _> = got.iter().cloned().collect();
                    let want: BTreeMap<_, _> = want.into_iter().collect();
                    same(
                        &topic,
                        last.into_iter().collect(),
                        want.into_iter().collect(),
                        false,
                    )?;
                }
                false => same(&topic, got.clone(), want, false)?,
            }
            if !matches!(end, End::Stream | End::Sum | End::Buckets) {
                in_order(&topic, &got, end.is_table())?;
            }
        }
        if self.other_keys {
            let got = read(OTHER_KEYS)?.into_iter().map(entry);
            let got = got.collect::<Result<_>>()?;
            same(
                OTHER_KEYS,
                got,
                reference.received(In::new(OTHER_KEYS)),
                repeats,
            )?;
        }
        let got = read(DEAD)?
            .into_iter()
            .map(entry)
            .collect::<Result<Vec<_>>>()?;
        same(DEAD, got, dead, repeats)
    }
}

fn entry(r: Seen) -> Result<(String, u64)> {
    let key = String::from_utf8(r.key.unwrap_or_default())?;
    let value = r.value.unwrap_or_default();
    Ok((key, <u64 as kafstream::Value>::read(&value)?))
}

/// The same records in any order. When repeats are allowed, only expected rows can have extra copies.
fn same(
    topic: &str,
    mut got: Vec<(String, u64)>,
    mut want: Vec<(String, u64)>,
    repeats: bool,
) -> Result<()> {
    got.sort();
    want.sort();
    if got == want {
        return Ok(());
    }
    let mut count: BTreeMap<_, i64> = BTreeMap::new();
    got.iter().for_each(|r| *count.entry(r).or_default() += 1);
    want.iter().for_each(|r| *count.entry(r).or_default() -= 1);
    if repeats {
        count.retain(|row, n| *n < 0 || want.binary_search(row).is_err());
        if count.is_empty() {
            return Ok(());
        }
    }
    let wrong: Vec<_> = count.iter().filter(|c| *c.1 != 0).collect();
    let some: Vec<_> = wrong.iter().take(6).collect();
    anyhow::bail!(
        "{topic} has {} records instead of {}, and {} are too many (+) or too few (-): {some:?}",
        got.len(),
        want.len(),
        wrong.len()
    )
}

/// L-2 and L-3. A key can go back on replay, but it has to pass every count again.
fn check_counts(got: Vec<(String, u64)>, want: &BTreeMap<String, u64>) -> Result<()> {
    let mut last = BTreeMap::new();
    for (key, value) in got {
        let before = last.insert(key.clone(), value).unwrap_or(0);
        let end = want.get(&key).copied().unwrap_or(0);
        ensure!(
            (1..=end).contains(&value) && value <= before + 1,
            "{CHANGES}: {key} goes from {before} to {value}, expected up to {end}"
        );
    }
    ensure!(&last == want, "{CHANGES}: {last:?}, expected {want:?}");
    Ok(())
}

#[test]
fn a_replay_can_rewind_but_not_skip_or_end_early() {
    let want = BTreeMap::from([("a".to_string(), 3)]);
    let check = |values: &[u64]| {
        let got = values.iter().map(|n| ("a".to_string(), *n)).collect();
        check_counts(got, &want)
    };
    check(&[1, 2, 1, 2, 3]).unwrap();
    assert!(check(&[1, 3]).is_err());
    assert!(check(&[1, 2, 3, 2]).is_err());
    assert!(check(&[1, 2, 3, 4, 3]).is_err());
}

/// Values of a key only grow, and by one if every change is there.
fn in_order(topic: &str, all: &[(String, u64)], gaps: bool) -> Result<()> {
    let mut last: BTreeMap<&str, u64> = BTreeMap::new();
    for (key, value) in all {
        let before = last.insert(key, *value);
        let ok = match gaps {
            true => before.is_none_or(|b| b <= *value),
            false => before.unwrap_or(0) + 1 == *value,
        };
        ensure!(ok, "{topic}: {key} goes from {before:?} to {value}");
    }
    Ok(())
}
