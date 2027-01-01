//! Windows with faults. Which records are late depends on when the tasks run, so there is no single right output. But
//! the application writes down the time of each decision, and then everything else follows from the rules.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use anyhow::{Context as _, Result, ensure};
use fastrand::Rng;
use kafstream::{
    Hopping, Json, Key, Record, Session, State, Stream, Timestamp, Topic, Tumbling, Value,
    WindowTable, Windowed,
};
use serde::{Deserialize, Serialize};

use crate::Cluster;
use crate::app::INPUTS;
use crate::kafka::Seen;
use crate::run::{is_readable, is_usable};

type Win = Windowed<String>;

/// Everything that happens to a window, in one topic, so that there is an order.
const EVENTS: Topic<Win, Event> = Topic::new("windows");
const TABLE: Topic<Win, Items> = Topic::new("windows-table");
/// Larger windows made of those that were closed.
const LARGE: Topic<Win, Items> = Topic::new("windows-large");

#[derive(Debug, Clone, Copy)]
enum Kind {
    /// Size and period.
    Aligned(i64, i64),
    /// The gap.
    Session(i64),
}

#[derive(Debug, Clone)]
pub(crate) struct Windows {
    kind: Kind,
    keep: i64,
    after: i64,
    /// How often the table is written, if not with each checkpoint.
    every: Option<i64>,
    large: Option<Large>,
}

#[derive(Debug, Clone)]
struct Large {
    size: i64,
    after: i64,
    /// Other keys, so they go through a topic.
    moved: bool,
}

/// Time and value of each record.
#[derive(Json, schemars::JsonSchema, Serialize, Deserialize, Debug, Clone, Default, PartialEq)]
struct Items(Vec<(i64, u64)>);

#[derive(Json, schemars::JsonSchema, Serialize, Deserialize, Debug, Clone)]
struct Event {
    closed: bool,
    /// Of the task.
    now: i64,
    items: Items,
}

#[derive(Json, schemars::JsonSchema, Serialize, Deserialize, Debug, Clone)]
struct Moved {
    key: String,
    items: Items,
}

fn ms(ms: i64) -> Duration {
    Duration::from_millis(ms as u64)
}

/// Some records are older than others that came before.
pub(crate) fn time_of(timestamp: i64, value: u64) -> i64 {
    match value.is_multiple_of(3) {
        true => timestamp - (value % 977 * 8) as i64,
        false => timestamp,
    }
}

fn moved(key: &str) -> String {
    format!("m{}", key.len() * 7 % 3 + key.as_bytes()[1] as usize % 2)
}

impl Windows {
    pub fn random(random: &mut Rng) -> Self {
        let kind = match random.u8(..3) {
            0 => {
                let size = random.i64(200..4000);
                Kind::Aligned(size, size)
            }
            1 => {
                let size = random.i64(400..4000);
                Kind::Aligned(size, random.i64(size / 4..size))
            }
            _ => Kind::Session(random.i64(50..1500)),
        };
        let keep = random.i64(1..8000);
        let every = matches!(kind, Kind::Aligned(..)) && random.bool();
        Windows {
            every: every.then(|| random.i64(1..5000)),
            kind,
            keep,
            after: random.i64(0..=keep.min(3000)),
            large: random.bool().then(|| Large {
                size: random.i64(1000..9000),
                after: random.i64(0..500),
                moved: random.bool(),
            }),
        }
    }

    pub fn branch(&self, s: Stream<'_, String, u64>) {
        let s = s.records().map(|r| {
            let time = time_of(r.timestamp.as_millis(), r.value);
            // The state shows which records are in it.
            Record::new(r.key().clone(), Items(vec![(time, r.value)]))
                .at(Timestamp::from_millis(time))
        });
        let add = |all: &mut Items, new: Items| all.0.extend(new.0);
        match self.kind {
            Kind::Aligned(size, every) => {
                let s = s.values().window(Hopping::new(ms(size), ms(every)));
                self.table(s.keep(ms(self.keep)).aggregate("windows", add));
            }
            Kind::Session(gap) => {
                let s = s.values().window(Session::new(ms(gap)));
                self.table(s.keep(ms(self.keep)).aggregate("windows", add, add));
            }
        }
    }

    fn table(&self, table: WindowTable<'_, String, Items>) {
        let to = table.to(TABLE);
        if let Some(every) = self.every {
            to.every(ms(every));
        }
        let closed = table.closed_after(ms(self.after));
        let event = |s: Stream<'_, Win, Items>, closed: bool, name: &'static str| {
            // This store has the keys of windows, and they are not known before.
            let s = s.process(name, move |n: &mut State<u64>, r, cx| {
                **n = Some(n.unwrap_or(0) + 1);
                cx.send(Event {
                    closed,
                    now: cx.time().as_millis(),
                    items: r.value,
                });
                Ok(())
            });
            s.to(EVENTS);
        };
        event(table.changes(), false, "changes");
        event(closed.clone(), true, "closed");
        let Some(large) = &self.large else {
            closed.ignore();
            return;
        };
        let windows = match large.moved {
            false => closed.without_window(),
            true => closed
                .records()
                .map(|r| {
                    let moved = Moved {
                        key: moved(r.key().key()),
                        items: r.value.clone(),
                    };
                    Record::new(r.key().clone(), moved).at(r.timestamp)
                })
                .values()
                .repartition_by("windows", |m: &Moved| m.key.clone())
                .map(|m| m.items),
        };
        windows
            .window(Tumbling::new(ms(large.size)))
            .aggregate("large", |all: &mut Items, new: Items| all.0.extend(new.0))
            .closed_after(ms(large.after))
            .to(LARGE);
    }

    pub fn source(&self) -> Option<String> {
        let moved = self.large.as_ref().is_some_and(|l| l.moved);
        moved.then(|| "app-windows-repartition".to_string())
    }

    /// How far the time of others is behind that of the first tasks.
    pub fn behind(&self) -> i64 {
        // Those of sessions are closed up to a second later.
        self.after + 2000
    }

    pub fn every(&self) -> i64 {
        self.every.unwrap_or(0)
    }

    /// How long it takes until all windows are closed.
    pub fn settled_after(&self) -> i64 {
        let size = match self.kind {
            Kind::Aligned(size, _) => size,
            Kind::Session(gap) => gap,
        };
        let large = self.large.as_ref().map_or(0, |l| l.size + l.after);
        (size + large + self.behind()).max(self.every.unwrap_or(0))
    }

    /// All windows with a time.
    fn windows(&self, time: i64) -> Vec<(i64, i64)> {
        match self.kind {
            Kind::Session(gap) => vec![(time, time + gap)],
            Kind::Aligned(size, every) => {
                let last = time.div_euclid(every) * every;
                let starts = (0..).map(|i| last - i * every);
                let starts = starts.take_while(|start| start + size > time);
                starts.map(|start| (start, start + size)).collect()
            }
        }
    }

    /// `now` is the time that all tasks have reached.
    pub fn check(&self, cluster: &Cluster, inputs: usize, now: i64) -> Result<()> {
        for p in 0..cluster.partitions(INPUTS[0]) {
            self.check_partition(cluster, inputs, now, p)
                .with_context(|| format!("windows of partition {p}"))?;
        }
        if let Some(large) = &self.large {
            self.check_large(cluster, large, now)?;
        }
        Ok(())
    }

    fn check_partition(&self, cluster: &Cluster, inputs: usize, now: i64, p: i32) -> Result<()> {
        type Item = (String, i64, u64);
        let mut input = Vec::<Item>::new();
        for topic in &INPUTS[..inputs] {
            let all = cluster.records(topic, p, |r| {
                is_usable(&r).then(|| {
                    let value = <u64 as Value>::read(r.value.unwrap()).unwrap();
                    let key = <String as Key>::read(r.key.unwrap()).unwrap();
                    (key, time_of(r.timestamp, value), value)
                })
            })?;
            input.extend(all.into_iter().flatten());
        }
        let events = read(cluster, EVENTS, p)?;

        // For each window its records, with the time of the task when they came, and the closed result.
        let mut windows = BTreeMap::<Id, (BTreeMap<(i64, u64, u32), i64>, Option<Vec<_>>)>::new();
        // Those of sessions, whatever their bounds were.
        let mut accepted = BTreeMap::<(String, i64, u64, u32), i64>::new();
        let mut last = BTreeMap::<Id, Vec<(i64, u64)>>::new();
        for (id, event) in events {
            let event = event.context("an event without a value")?;
            let (window, closed) = windows.entry(id.clone()).or_default();
            let items = sorted(event.items);
            if event.closed {
                ensure!(closed.is_none(), "{id:?} is closed twice");
                ensure!(
                    id.1.saturating_add(self.after) <= event.now,
                    "{id:?} is closed too early"
                );
                ensure!(
                    last.get(&id) == Some(&items),
                    "{id:?} is closed with {items:?}, but it was {:?}",
                    last.get(&id)
                );
                *closed = Some(items);
                continue;
            }
            for item in numbered(&items) {
                window.entry(item).or_insert(event.now);
                accepted
                    .entry((id.2.clone(), item.0, item.1, item.2))
                    .or_insert(event.now);
            }
            ensure!(
                event.now < id.1.saturating_add(self.keep),
                "{id:?} has changed at {}, which is too late",
                event.now
            );
            last.insert(id, items);
        }

        let is_session = matches!(self.kind, Kind::Session(_));
        let mut in_results = BTreeMap::<(String, i64, u64), usize>::new();
        for (id, (items, closed)) in &windows {
            for (time, value) in closed.iter().flatten() {
                *in_results.entry((id.2.clone(), *time, *value)).or_default() += 1;
            }
            if is_session {
                continue;
            }
            let due = id.1.saturating_add(self.after);
            let in_time = items.iter().filter(|(_, at)| **at < due);
            let in_time: Vec<_> = in_time
                .map(|((time, value, _), _)| (*time, *value))
                .collect();
            if due > now || in_time.is_empty() {
                ensure!(closed.is_none() || due <= now, "{id:?} is closed too early");
                ensure!(
                    closed.is_none() || !in_time.is_empty(),
                    "{id:?} had nothing in time"
                );
                continue;
            }
            let closed = closed.as_ref();
            let closed = closed.with_context(|| format!("{id:?} is not closed at {now}"))?;
            ensure!(*closed == in_time, "{id:?} has {closed:?}, not {in_time:?}");
        }
        if let Kind::Session(gap) = self.kind {
            let mut in_time = BTreeMap::<(String, i64, u64), usize>::new();
            for ((key, time, value, _), at) in &accepted {
                let due = time.saturating_add(gap + self.after);
                if *at < due && due <= now {
                    *in_time.entry((key.clone(), *time, *value)).or_default() += 1;
                }
            }
            for (item, n) in &in_time {
                let got = in_results.get(item).copied().unwrap_or(0);
                ensure!(got >= *n, "{item:?} is not in a closed session");
            }
        }
        // The table has everything, also after the windows are deleted.
        let mut table = BTreeMap::new();
        for (id, items) in read(cluster, TABLE, p)? {
            match items {
                None => drop(table.remove(&id)),
                Some(items) => drop(table.insert(id, sorted(items))),
            }
        }
        if !is_session {
            ensure!(table == last, "the table is {table:?}, not {last:?}");
        }
        let mut all = Vec::new();
        for (id, items) in &table {
            all.extend(items.iter().map(|i| (id.2.clone(), i.0, i.1)));
            if is_session {
                ensure!(
                    last.get(id) == Some(items),
                    "{id:?} is {items:?} in the table"
                );
            }
        }
        // Each record is in its windows, or it was late.
        let mut late = cluster.records("dead", p, |r| {
            let headers: kafstream::Headers = r.headers.into();
            let is_late = headers.text("kstreams.error") == Some("late");
            let store = headers.text("kstreams.store").filter(|_| is_late);
            ensure!(store != Some("large"), "a closed window is late");
            let read = || {
                let value = <u64 as Value>::read(r.value.unwrap())?;
                let key = <String as Key>::read(r.key.unwrap())?;
                Ok((key, time_of(r.timestamp, value), value))
            };
            (store == Some("windows")).then(read).transpose()
        })?;
        let late = late.drain(..).filter_map(Result::transpose);
        let late = late.collect::<Result<Vec<Item>>>()?;
        for item in &late {
            let end = self.windows(item.1).iter().map(|w| w.1).max();
            let end = end.context("a record between the windows")?;
            ensure!(
                end.saturating_add(self.keep) <= now,
                "{item:?} is not late at {now}"
            );
        }
        if is_session {
            all.extend(late);
            all.sort();
            input.sort();
            ensure!(all == input, "the sessions have {all:?}, not {input:?}");
            return Ok(());
        }
        // How often a record is there says how many of its windows took it, and those are the last ones.
        let mut want = BTreeMap::<Item, usize>::new();
        input
            .into_iter()
            .for_each(|i| *want.entry(i).or_default() += 1);
        let mut dead = BTreeMap::<Item, usize>::new();
        late.into_iter()
            .for_each(|i| *dead.entry(i).or_default() += 1);
        for (item, n) in &want {
            let dead = dead.remove(item).unwrap_or(0);
            let mut before = 0;
            let mut windows = self.windows(item.1);
            windows.sort();
            for (start, end) in &windows {
                let items = table.get(&(*start, *end, item.0.clone()));
                let same = |i: &&(i64, u64)| **i == (item.1, item.2);
                let got = items.map_or(0, |items| items.iter().filter(same).count());
                ensure!(
                    got >= before,
                    "{item:?} is in a window, but not in the next"
                );
                before = got;
            }
            ensure!(
                before + dead == *n,
                "{item:?} was written {n} times, is {before} times in {windows:?}, and {dead} times late"
            );
        }
        ensure!(dead.is_empty(), "these were never written: {dead:?}");
        let of = |i: &(String, i64, u64)| want.contains_key(i);
        ensure!(
            all.iter().all(of),
            "the table has records that were never written"
        );
        Ok(())
    }

    /// All results of small windows are in the large ones when those are closed.
    fn check_large(&self, cluster: &Cluster, large: &Large, now: i64) -> Result<()> {
        let mut want = BTreeMap::<Id, Vec<(i64, u64)>>::new();
        let mut got = BTreeMap::new();
        for p in 0..cluster.partitions(INPUTS[0]) {
            for ((_, end, key), event) in read(cluster, EVENTS, p)? {
                let event = event.context("an event without a value")?;
                if !event.closed {
                    continue;
                }
                let start = (end - 1).div_euclid(large.size) * large.size;
                let key = if large.moved { moved(&key) } else { key };
                let all = want.entry((start, start + large.size, key)).or_default();
                all.extend(event.items.0);
            }
            for (id, items) in read(cluster, LARGE, p)? {
                let items = sorted(items.context("a result without a value")?);
                ensure!(
                    got.insert(id.clone(), items).is_none(),
                    "{id:?} is closed twice"
                );
            }
        }
        for (id, items) in want {
            let items = sorted(Items(items));
            match got.remove(&id) {
                Some(got) => ensure!(got == items, "{id:?} has {got:?}, not {items:?}"),
                // The time of a task begins at zero, so it had no records in time.
                None if id.1 + large.after <= 0 => {}
                None => ensure!(
                    id.1.saturating_add(large.after + self.after + 1000) > now,
                    "{id:?} is not closed at {now}"
                ),
            }
        }
        ensure!(got.is_empty(), "these have nothing in them: {got:?}");
        Ok(())
    }
}

/// Start and end first.
type Id = (i64, i64, String);

fn sorted(items: Items) -> Vec<(i64, u64)> {
    let mut items = items.0;
    items.sort();
    items
}

/// The same record can be there more than once.
fn numbered(items: &[(i64, u64)]) -> BTreeSet<(i64, u64, u32)> {
    let mut all = BTreeSet::new();
    for (time, value) in items {
        let n = (0..).find(|n| all.insert((*time, *value, *n)));
        debug_assert!(n.is_some());
    }
    all
}

fn read<V: Value>(cluster: &Cluster, topic: Topic<Win, V>, p: i32) -> Result<Vec<(Id, Option<V>)>> {
    let all = cluster.records(topic.name(), p, |r| {
        let key = Win::read(r.key.context("no key")?)?;
        let id = (
            key.start().as_millis(),
            key.end().as_millis(),
            key.into_key(),
        );
        Ok((id, r.value.map(|v| V::read(V::bare(v))).transpose()?))
    })?;
    all.into_iter().collect()
}

pub(crate) fn dead_but_not_late(cluster: &Cluster, p: i32) -> Result<Vec<Seen>> {
    let all = cluster.records("dead", p, |r| {
        let headers: kafstream::Headers = r.headers.into();
        let sales = headers.text("kstreams.topic") == Some(crate::sales::TOPIC);
        let late = headers.text("kstreams.error") == Some("late");
        (!sales && !late && is_readable(&r)).then(|| Seen {
            offset: r.offset,
            key: r.key.map(<[u8]>::to_vec),
            value: r.value.map(<[u8]>::to_vec),
        })
    })?;
    Ok(all.into_iter().flatten().collect())
}
