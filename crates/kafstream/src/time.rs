//! The time of a task and the two questions an instance asks Kafka (T-1 to T-5).

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use anyhow::{Context, ensure};
use parking_lot::Mutex;
use tokio::sync::watch;

use crate::app::Shared;
use crate::layout::AppInfo;
use crate::wal::Place;
use crate::world::Bug;
use crate::{Result, TaskId};

#[derive(Clone, Copy)]
pub(crate) struct Mark {
    pub end: i64,
    pub time: i64,
}

#[derive(Clone)]
pub(crate) struct Partition {
    pub time: i64,
    written: bool,
    pending: Option<Mark>,
    latest: Option<Mark>,
}

impl Partition {
    pub fn new(time: i64, written: bool) -> Self {
        Partition {
            time,
            written,
            pending: None,
            latest: None,
        }
    }

    pub fn end(&self) -> i64 {
        self.pending.map_or(i64::MAX, |m| m.end)
    }
}

#[derive(Clone)]
pub(crate) struct Clock {
    pub now: i64,
    pub sources: Vec<Partition>,
}

impl Clock {
    pub fn new(now: i64, sources: impl IntoIterator<Item = Partition>) -> Self {
        Clock {
            now,
            sources: sources.into_iter().collect(),
        }
    }

    pub fn offer(&mut self, i: usize, position: i64, mark: Mark) {
        let source = &mut self.sources[i];
        if mark.time <= source.time {
            return;
        }
        // Replacing a pending end could keep a reader behind forever.
        if source.pending.is_none() {
            source.pending = Some(mark);
        } else {
            source.latest = Some(mark);
        }
        self.reached(i, position);
    }

    pub fn reached(&mut self, i: usize, position: i64) {
        let source = &mut self.sources[i];
        while let Some(mark) = source.pending
            && position >= mark.end
        {
            source.time = source.time.max(mark.time);
            source.pending = source.latest.take();
        }
        if let Some(lowest) = self.sources.iter().map(|s| s.time).min() {
            self.now = self.now.max(lowest);
        }
    }

    pub fn slice(&self, i: usize, wall: i64) -> Slice {
        let source = &self.sources[i];
        let others = self
            .sources
            .iter()
            .enumerate()
            .filter(|(j, _)| *j != i)
            .map(|(_, s)| s.time);
        Slice {
            time: self.now,
            source: source.time,
            // Records of a written topic never move its time (T-4).
            limit: if source.written { 0 } else { wall },
            others: others.min().unwrap_or(i64::MAX),
        }
    }

    pub fn finish(&mut self, i: usize, slice: Slice) {
        self.now = slice.time;
        self.sources[i].time = slice.source;
    }
}

/// During a slice, only one partition can move. Compute the minimum of the others once.
#[derive(Default, Clone, Copy)]
pub(crate) struct Slice {
    pub time: i64,
    source: i64,
    limit: i64,
    others: i64,
}

impl Slice {
    #[inline]
    pub fn record(&mut self, timestamp: i64) {
        self.source = self.source.max(timestamp.min(self.limit));
        self.time = self.time.max(self.source.min(self.others));
    }
}

/// `sent` is what tasks that read the output may use as its time, `places` where the changes of the last checkpoints
/// are, up to this one, and `unfinished` which ticks have more to do.
pub(crate) fn metadata(saved: &Saved, sub: &str) -> String {
    let Saved {
        epoch,
        time,
        source,
        sent,
        places,
        unfinished,
    } = saved;
    let mut out = format!("t2:{epoch}:{time}:{source}:{sent}");
    // Since a task has started, all of them are from the same instance.
    let instance = |p: &Place| p.object.split_once('-').map(|(i, _)| i.to_string());
    if let Some(instance) = places.first().and_then(instance) {
        out.push(':');
        out.push_str(&instance);
        for place in places {
            let place = place.to_string();
            let rest = place.strip_prefix(&instance);
            let rest = rest.and_then(|p| p.strip_prefix('-'));
            out.push(',');
            out.push_str(rest.expect("the same instance"));
        }
    }
    if !unfinished.is_empty() {
        if places.is_empty() {
            out.push(':');
        }
        let ids: Vec<_> = unfinished.iter().map(|id| format!("{id:x}")).collect();
        out.push(':');
        out.push_str(&ids.join(","));
    }
    out.push(' ');
    out.push_str(sub);
    out
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Saved {
    pub epoch: u64,
    pub time: i64,
    /// Of the source itself.
    pub source: i64,
    pub sent: i64,
    /// Of the last checkpoints up to this one: those that may not be in the files of the database yet.
    pub places: Vec<Place>,
    /// `on_tick` of these processors has said that there is more to do (T-16).
    pub unfinished: Vec<u32>,
}

/// The places in the metadata of any task.
pub(crate) fn places(metadata: &str) -> Result<Vec<Place>> {
    let (numbers, _) = metadata.split_once(' ').context("no task")?;
    let Some(list) = numbers.split(':').nth(5).filter(|l| !l.is_empty()) else {
        return Ok(Vec::new());
    };
    let (instance, list) = list.split_once(',').context("no place")?;
    let list = list.split(',');
    list.map(|p| format!("{instance}-{p}").parse()).collect()
}

/// An unsealed owner may still append ordinary results (L-4). Older binaries must reject the marker.
pub(crate) fn active(metadata: &str) -> bool {
    metadata.starts_with("t3:")
}

pub(crate) fn parse(sub: &str, topic: &str, p: i32, metadata: &str) -> Result<Saved> {
    let read = || {
        let (numbers, by) = metadata.split_once(' ')?;
        let mut parts = numbers.split(':');
        let version = parts.next();
        let mut next = || parts.next()?.parse::<i64>().ok();
        let (epoch, time, source, sent) = (next()?, next()?, next()?, next()?);
        let ids = parts.nth(1).into_iter().flat_map(|ids| ids.split(','));
        let unfinished = ids.map(|id| u32::from_str_radix(id, 16));
        let saved = Saved {
            epoch: epoch.try_into().ok()?,
            time,
            source,
            sent,
            places: places(metadata).ok()?,
            unfinished: unfinished.collect::<Result<_, _>>().ok()?,
        };
        if version != Some("t2") && !active(metadata) {
            return None;
        }
        (time >= 0 && source >= 0 && (0..=time).contains(&sent)).then_some((saved, by))
    };
    let (saved, by) = read().with_context(|| {
        format!("{topic}, partition {p}: unknown checkpoint metadata {metadata:?}")
    })?;
    ensure!(
        by == sub,
        "{topic}, partition {p}, was processed by {by:?}, which has checkpoints of its own"
    );
    Ok(saved)
}

pub(crate) fn quiet(sent: i64, idle: Option<Duration>) -> i64 {
    idle.map_or(0, |d| {
        sent.saturating_sub(i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
            .max(0)
    })
}

/// A new owner subscribes with a new channel, so an old round cannot reach it.
pub(crate) struct Poller {
    written: BTreeSet<String>,
    tasks: Mutex<BTreeMap<TaskId, watch::Sender<Vec<Mark>>>>,
}

impl Poller {
    pub fn new(info: &AppInfo) -> Self {
        let written = info
            .subs
            .iter()
            .flat_map(|s| s.sinks.iter().cloned())
            .collect();
        Self {
            written,
            tasks: Mutex::default(),
        }
    }

    pub fn written(&self, topic: &str) -> bool {
        self.written.contains(topic)
    }

    pub fn subscribe(&self, id: &TaskId) -> watch::Receiver<Vec<Mark>> {
        let (tx, rx) = watch::channel(Vec::new());
        self.tasks.lock().insert(id.clone(), tx);
        rx
    }

    pub async fn run(&self, cx: &Shared, info: &AppInfo) {
        let mut timer = tokio::time::interval(cx.config.checkpoint_interval);
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            timer.tick().await;
            if let Err(e) = self.round(cx, info).await {
                tracing::warn!("cannot poll task times: {e:#}");
            }
        }
    }

    async fn round(&self, cx: &Shared, info: &AppInfo) -> Result<()> {
        let tasks = {
            let mut tasks = self.tasks.lock();
            tasks.retain(|_, tx| !tx.is_closed());
            tasks.clone()
        };
        if tasks.is_empty() {
            return Ok(());
        }
        let mut inputs = Vec::new();
        let mut local = Vec::new();
        for (id, tx) in &tasks {
            let sub = info
                .subs
                .iter()
                .find(|s| s.name == id.sub)
                .expect("local task");
            inputs.extend(sub.sources.iter().map(|t| (t.as_str(), id.partition)));
            local.push((tx, sub.sources.len()));
        }
        let early = if cx.world.has(Bug::EndFirst) {
            let sent = cx.world.now();
            let ends = cx.client.end_offsets(&inputs).await?;
            // Exercise a slow answer: writers can finish a checkpoint in the gap.
            tokio::time::sleep(cx.config.checkpoint_interval).await;
            Some((sent, ends))
        } else {
            None
        };
        // The second question must start after the first answer. See Time.other_order_makes_records_late.
        let times = writer_times(cx, info, &inputs).await?;
        let (sent, ends) = match early {
            Some(pair) => pair,
            None => {
                let sent = cx.world.now();
                (sent, cx.client.end_offsets(&inputs).await?)
            }
        };
        let at = if cx.world.has(Bug::OwnClock) {
            cx.world.now()
        } else {
            sent
        };
        #[cfg(feature = "simulation")]
        let at = at.min(
            cx.world
                .end_of_time
                .load(std::sync::atomic::Ordering::Relaxed),
        );
        let outside = quiet(at, cx.config.idle_after);
        let mut marks = inputs.into_iter().map(|(topic, p)| Mark {
            end: ends[&(topic.to_string(), p)],
            time: times.get(topic).copied().unwrap_or(outside),
        });
        for (tx, n) in local {
            let _ = tx.send(marks.by_ref().take(n).collect());
        }
        Ok(())
    }
}

/// A topic may have several writing sub-topologies. Every partition of every writer counts.
async fn writer_times<'a>(
    cx: &Shared,
    info: &'a AppInfo,
    inputs: &[(&str, i32)],
) -> Result<BTreeMap<&'a str, i64>> {
    let topics: BTreeSet<_> = inputs.iter().map(|(t, _)| *t).collect();
    let writers: Vec<_> = info
        .subs
        .iter()
        .filter(|s| s.sinks.iter().any(|t| topics.contains(t.as_str())))
        .collect();
    let mut parts = Vec::new();
    for sub in &writers {
        for topic in &sub.sources {
            parts.extend((0..sub.partitions).map(|p| (topic.as_str(), p)));
        }
    }
    let mut times = BTreeMap::new();
    if parts.is_empty() {
        return Ok(times);
    }
    let saved = cx
        .client
        .latest_committed_offsets(&cx.app_id, &parts)
        .await?;
    for sub in writers {
        let mut lowest = i64::MAX;
        for p in 0..sub.partitions {
            let mut time = 0;
            for topic in &sub.sources {
                if let Some(c) = saved.get(&(topic.clone(), p)) {
                    time = time.max(parse(&sub.name, topic, p, &c.metadata)?.sent);
                }
            }
            lowest = lowest.min(time);
        }
        for topic in &sub.sinks {
            let t = times.entry(topic.as_str()).or_insert(lowest);
            *t = (*t).min(lowest);
        }
    }
    Ok(times)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn time_is_limited_once_and_survives_a_clock_jump() {
        let mut clock = Clock::new(0, [Partition::new(0, false)]);
        for (now, timestamp, want) in [(7, 100, 7), (3, 10, 7), (11, 0, 7), (15, 12, 12)] {
            let mut slice = clock.slice(0, now);
            slice.record(timestamp);
            assert_eq!(slice.time, want);
            clock.finish(0, slice);
        }
    }

    #[test]
    fn a_moving_end_cannot_lead_or_starve_the_reader() {
        let mut clock = Clock::new(0, [Partition::new(0, true)]);
        for n in 1..=4 {
            clock.offer(
                0,
                0,
                Mark {
                    end: 2 * n,
                    time: 10 * n,
                },
            );
        }
        let mut slice = clock.slice(0, 100);
        slice.record(99);
        clock.finish(0, slice);
        clock.reached(0, 1);
        assert_eq!(clock.now, 0);
        clock.reached(0, 2);
        assert_eq!(clock.now, 10);
        clock.reached(0, 7);
        assert_eq!(clock.now, 10);
        clock.reached(0, 8);
        assert_eq!(clock.now, 40);
    }
}
