//! Independently replay the times and keys of the advances *inside* committed checkpoints.
//! Their final times alone would not tell us how many jumps there were.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Mutex;
use std::time::Duration;

use anyhow::{Result, ensure};
use kafstream::{
    Context, Guarantee, Map, PartitionOf, Processor, Record, State, Stores, Stream, TickContext,
    Topic, Value,
};

use crate::kafka::{Moved, Watcher};
use crate::run::time_went_back;
use crate::{Cluster, app::INPUTS};

const OUT: Topic<String, u64> = Topic::new("ticks");
const IN_PORTIONS: Topic<String, u64> = Topic::new("ticks-in-portions");

pub(crate) fn branch(s: Stream<'_, String, u64>, period: i64, guarantee: Guarantee) {
    let portions = s.clone().process_with(Portions(period)).to(IN_PORTIONS);
    let pulse = s
        .process_with(Pulse(period))
        .process("last-pulse", |state: &mut State<u64>, r, cx| {
            ensure!(state.unwrap_or_default() < r.value, "duplicate tick");
            **state = Some(r.value);
            cx.send(r.value);
            Ok(())
        })
        .to(OUT);
    // Ticks depend on the exact advances inside committed checkpoints.
    if guarantee == Guarantee::AtLeastOnce {
        portions.confirmed();
        pulse.confirmed();
    }
}

struct Pulse(i64);

#[derive(Stores)]
struct Beats {
    #[store(per_partition)]
    last: State<String>,
    #[store(per_partition)]
    count: State<u64>,
    #[store(per_partition)]
    check: Map<u64, u64>,
}

impl Processor for Pulse {
    type State = Beats;
    type Key = String;
    type In<'a> = u64;
    type Out = u64;

    fn tick_every(&self) -> Option<Duration> {
        Some(Duration::from_millis(self.0 as u64))
    }

    async fn on_tick(
        &self,
        beats: &mut PartitionOf<Beats>,
        cx: &mut TickContext<'_, String, u64>,
    ) -> Result<()> {
        let count = beats.count.get_or_insert_default();
        *count += 1;
        if let Some(key) = beats.last.as_ref() {
            cx.send(key.clone(), *count).await;
        }
        // Wait for state after both a state change and a send.
        ensure!(
            beats.check.get(&0).await.copied().unwrap_or(0) + 1 == *count,
            "tick state differs"
        );
        beats.check.put(&0, *count);
        Ok(())
    }

    async fn process(
        &self,
        beats: &mut Beats,
        r: Record<String, Self::In<'_>>,
        _: &mut Context<'_, u64>,
    ) -> Result<()> {
        *beats.last = Some(r.key().clone());
        Ok(())
    }
}

/// Numbers the records, and sends some of them at each tick until none is left.
struct Portions(i64);

#[derive(Stores)]
struct Waiting {
    #[store(per_partition)]
    count: State<u64>,
    #[store(per_partition)]
    keys: Map<u64, String>,
}

impl Processor for Portions {
    type State = Waiting;
    type Key = String;
    type In<'a> = u64;
    type Out = u64;

    fn tick_every(&self) -> Option<Duration> {
        Some(Duration::from_millis(self.0 as u64))
    }

    async fn on_tick(
        &self,
        waiting: &mut PartitionOf<Waiting>,
        cx: &mut TickContext<'_, String, u64>,
    ) -> Result<()> {
        // More than the pieces in which they are loaded.
        const SOME: usize = 20;
        let mut sent = 0;
        let mut keys = waiting.keys.drain(..);
        while let Some((n, key)) = keys.next().await {
            cx.send(key, n).await;
            sent += 1;
            if sent == SOME {
                cx.again();
                break;
            }
        }
        Ok(())
    }

    async fn process(
        &self,
        waiting: &mut Waiting,
        r: Record<String, Self::In<'_>>,
        _: &mut Context<'_, u64>,
    ) -> Result<()> {
        let count = waiting.count.get_or_insert_default();
        *count += 1;
        waiting.keys.put(count, r.key().clone());
        Ok(())
    }
}

type Producer = (i64, i16);
type Steps = Vec<(i64, Option<Vec<u8>>)>;

/// The producer can start the next snapshot before the previous group marker arrives.
#[derive(Default)]
pub(crate) struct Histories {
    staged: Mutex<BTreeMap<Producer, VecDeque<(i32, Steps)>>>,
    committed: Mutex<BTreeMap<i32, Steps>>,
}

impl Histories {
    pub fn stage(&self, producer: Producer, p: i32, steps: Steps) {
        self.staged
            .lock()
            .unwrap()
            .entry(producer)
            .or_default()
            .push_back((p, steps));
    }

    pub fn commit(&self, producer: Producer) {
        if let Some((p, steps)) = self
            .staged
            .lock()
            .unwrap()
            .get_mut(&producer)
            .and_then(VecDeque::pop_front)
        {
            self.committed
                .lock()
                .unwrap()
                .entry(p)
                .or_default()
                .extend(steps);
        }
    }
}

impl Watcher for Histories {
    fn commits(&self, producer: Producer, group: &str, moved: &[Moved<'_>]) -> Vec<String> {
        if group != "app" {
            return Vec::new();
        }
        self.commit(producer);
        let back = moved.iter().filter_map(|m| {
            let (old, new) = (&m.before?.1, &m.after.1);
            let of = m.of;
            time_went_back(old, new)
                .then(|| format!("{of:?}: committed time went back from {old} to {new}"))
        });
        back.collect()
    }
}

/// Of the cluster that `crate::cluster` has started.
pub(crate) fn histories(cluster: &Cluster) -> &Histories {
    cluster.watcher().expect("started with it")
}

/// Everything from before the last tick was sent, once and in order. It can need a moment, until all portions are done.
pub(crate) fn check_portions(cluster: &Cluster, period: i64) -> Result<()> {
    let history = histories(cluster).committed.lock().unwrap();
    for p in 0..cluster.partitions(INPUTS[0]) {
        let (mut previous, mut count, mut due) = (0, 0u64, 0);
        for (now, record) in &history[&p] {
            if now / period > previous / period {
                due = count;
            }
            count += u64::from(record.is_some());
            previous = *now;
        }
        let read = |r: kafstream::runtime::RawRecord<'_>| u64::read(r.value.unwrap()).unwrap();
        let got = cluster.records(IN_PORTIONS.name(), p, read)?;
        ensure!(
            got.iter().copied().eq(1..=got.len() as u64)
                && (due..=count).contains(&(got.len() as u64)),
            "partition {p}: {due} of {count} records had to be sent in portions, and these were: {got:?}"
        );
    }
    Ok(())
}

pub(crate) fn check(cluster: &Cluster, period: i64) -> Result<()> {
    let history = histories(cluster).committed.lock().unwrap();
    for p in 0..cluster.partitions(INPUTS[0]) {
        let (mut previous, mut count, mut last) = (0, 0u64, None);
        let mut want = Vec::new();
        for (now, record) in &history[&p] {
            ensure!(*now >= previous, "tick clock went back");
            if now / period > previous / period {
                count += 1;
                if let Some(key) = last {
                    want.push((*now, key, count));
                }
            }
            if let Some(key) = record {
                last = Some(key.as_slice());
            }
            previous = *now;
        }
        let committed = cluster.progress("app", INPUTS[0], p).0.unwrap();
        ensure!(
            previous == crate::run::committed_time(&committed.1),
            "incomplete time history"
        );
        let got = cluster.records(OUT.name(), p, |r| {
            (
                r.timestamp,
                r.key.unwrap().to_vec(),
                u64::read(r.value.unwrap()).unwrap(),
            )
        })?;
        ensure!(
            got.iter()
                .map(|(t, k, v)| (*t, k.as_slice(), *v))
                .eq(want.iter().copied()),
            "wrong ticks for partition {p}: {got:?}, expected {want:?}"
        );
    }
    Ok(())
}
