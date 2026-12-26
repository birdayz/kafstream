//! Runs one task: reads its partitions, processes, and takes checkpoints.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;

use anyhow::{Context, bail, ensure};
use kafka_client::Client;
use kafka_client::client::{CommittedOffset, EARLIEST};
use kafka_client::compression::KafkaCompression;
use kafka_client::fetcher::{Fetched, Fetcher, PartitionStream};
use kafka_client::producer::{OffsetCommit, Producer};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::Result;
use crate::app::{Config, Shared, TaskId};
use crate::output::Output;
use crate::state::{Changes, DbOptions, TaskDb};
use crate::topology::{NewProcessor, SubTopology, TaskProcessor};
use crate::world::Bug;

/// Changes that may be in redo records only. All of them have to be read after a crash.
const MAX_UNAPPLIED: usize = 64 << 20;
/// Output that may pile up while a checkpoint is in progress.
const MAX_WAITING_OUTPUT: usize = 32 << 20;

/// What a [`Work::Custom`](crate::runtime::Work::Custom) task gets.
pub struct CustomTask {
    cx: Arc<Shared>,
    pub id: TaskId,
    pub client: Client,
    pub fetcher: Arc<Fetcher>,
    pub sources: Vec<String>,
    /// Becomes true when the task has to end.
    pub stop: watch::Receiver<bool>,
}

impl CustomTask {
    pub(crate) fn new(
        cx: Arc<Shared>,
        id: TaskId,
        sources: Vec<String>,
        stop: watch::Receiver<bool>,
    ) -> Self {
        let (client, fetcher) = (cx.client.clone(), cx.fetcher.clone());
        CustomTask {
            cx,
            id,
            client,
            fetcher,
            sources,
            stop,
        }
    }

    pub fn config(&self) -> &Config {
        &self.cx.config
    }

    /// Opens the database of this task and fences a previous owner. It has to be closed again.
    pub async fn open_db(&self) -> Result<TaskDb> {
        open_db(&self.cx, &self.id).await
    }
}

async fn open_db(cx: &Shared, id: &TaskId) -> Result<TaskDb> {
    let options = DbOptions {
        background: cx.background.clone(),
        block_cache: cx.block_cache.clone(),
        block_cache_id: cx.block_cache_ids.fetch_add(1, Relaxed),
        world: cx.world.clone(),
    };
    let path = cx.layout.task_db(&id.sub, id.partition);
    TaskDb::open(&path, cx.store.clone(), options).await
}

struct Source {
    topic: String,
    /// Next offset to process.
    position: i64,
    stream: PartitionStream,
}

struct Task {
    cx: Arc<Shared>,
    id: TaskId,
    db: TaskDb,
    processor: Box<dyn TaskProcessor>,
    /// First byte of the database keys of each store.
    store_ids: Vec<u8>,
    sources: Vec<Source>,
    output: Output,
    /// `None` while a checkpoint is using it.
    producer: Option<Producer>,
    checkpoint: Option<JoinHandle<CheckpointDone>>,
    /// Number of the last checkpoint that was started.
    epoch: u64,
    /// There are records that no checkpoint covers yet.
    progressed: bool,
    /// Readers do not know yet that the last checkpoint is committed.
    unpublished: bool,
    /// Number of the last checkpoint that is in the actual keys of the database.
    applied: u64,
    /// Bytes in redo records since then.
    unapplied_bytes: usize,
    /// Everything in the database is also in memory, so a missing key does not exist.
    complete: bool,
    buffers: Vec<Vec<u8>>,
}

pub(crate) async fn run(
    cx: Arc<Shared>,
    sub: &SubTopology,
    make: &NewProcessor,
    id: TaskId,
    stop: watch::Receiver<bool>,
) -> Result<()> {
    let started = Instant::now();
    // The order matters. First the database: from here on, nobody else writes state. Then the producer:
    // from here on, nobody commits what was written before. Only then the offsets are final. In another
    // order, an owner that hangs in between can wake up with old offsets, lock out its successor, and
    // drop state that the successor has committed. There is a proof in `proofs/`.
    let early = match cx.world.has(Bug::ProducerFirst) {
        true => Some(claim(&cx, sub, &id).await?),
        false => None,
    };
    let db = open_db(&cx, &id).await?;
    let claimed = match early {
        Some(claimed) => Ok(claimed),
        None => claim(&cx, sub, &id).await,
    };
    let result = match claimed {
        Ok(claimed) => run_with(cx, sub, make, id, stop, db.clone(), claimed, started).await,
        Err(e) => Err(e),
    };
    // Also after an error, to end its background work.
    let closed = db.close().await;
    result.and(closed)
}

type Claimed = (Producer, BTreeMap<(String, i32), CommittedOffset>);

/// Takes over the right to commit, and then finds out what is committed.
async fn claim(cx: &Shared, sub: &SubTopology, id: &TaskId) -> Result<Claimed> {
    let app = &cx.app_id;
    let txn_id = format!("{app}-{}-{}", id.sub, id.partition);
    let timeout = cx.config.transaction_timeout;
    let codec = KafkaCompression::Lz4;
    let producer = Producer::transactional(cx.io_client.clone(), &txn_id, timeout, codec).await?;
    let parts: Vec<_> = (sub.sources.iter())
        .map(|t| (t.as_str(), id.partition))
        .collect();
    let committed = cx.client.committed_offsets(app, &parts).await?;
    Ok((producer, committed))
}

#[expect(clippy::too_many_arguments, reason = "all of it is needed once")]
async fn run_with(
    cx: Arc<Shared>,
    sub: &SubTopology,
    make: &NewProcessor,
    id: TaskId,
    mut stop: watch::Receiver<bool>,
    db: TaskDb,
    (producer, committed): Claimed,
    started: Instant,
) -> Result<()> {
    let epoch = last_checkpoint(&id.sub, &committed)?;
    let recovered = db.recover(epoch).await?;
    let stores = db.open_stores(epoch, &sub.stores).await?;
    if epoch > 0 {
        for name in &stores.new {
            tracing::warn!(
                "{id}: the store {name:?} is new, but the task has already processed records: it only sees \
                 those from now on"
            );
        }
    }

    let mut sources = Vec::new();
    for topic in &sub.sources {
        let position = match committed.get(&(topic.clone(), id.partition)) {
            Some(c) => c.offset,
            None => {
                cx.client
                    .list_offset(topic, id.partition, EARLIEST, true)
                    .await?
            }
        };
        let stream = cx.fetcher.subscribe(topic, id.partition, position);
        sources.push(Source {
            topic: topic.clone(),
            position,
            stream,
        });
    }
    let mut processor = make(id.partition);
    let store_ids = stores.ids;
    let mut complete = true;
    for (store, id) in processor.stores().into_iter().zip(&store_ids) {
        store.set_capacity(cx.config.cached_entries);
        if epoch > 0 {
            let mut entries = db.scan(*id).await?;
            let mut left = cx.config.preloaded_entries;
            while let Some(kv) = entries.next().await? {
                if left == 0 || !store.preload(&kv.key[1..], &kv.value)? {
                    complete = false;
                    break;
                }
                left -= 1;
                cx.stats.preloaded.fetch_add(1, Relaxed);
            }
        }
    }
    let sinks = sub
        .sinks
        .iter()
        .map(|t| (t.as_str().into(), cx.partitions[t]));
    tracing::info!(
        "{id}: started at checkpoint {epoch} ({recovered:?}) in {:?}",
        started.elapsed()
    );
    cx.stats.started(started.elapsed());
    let mut task = Task {
        output: Output::new(sinks),
        db,
        processor,
        store_ids,
        sources,
        producer: Some(producer),
        checkpoint: None,
        epoch,
        progressed: false,
        unpublished: false,
        applied: epoch,
        unapplied_bytes: 0,
        complete,
        buffers: Vec::new(),
        cx,
        id,
    };
    let result = match task.run(&mut stop).await {
        Ok(()) => task.finish().await,
        Err(e) => Err(e),
    };
    if let Some(checkpoint) = &task.checkpoint {
        checkpoint.abort();
    }
    result
}

impl Task {
    async fn run(&mut self, stop: &mut watch::Receiver<bool>) -> Result<()> {
        // Spread the checkpoints of the tasks over the interval.
        let interval = self.cx.config.checkpoint_interval;
        let offset = interval.mul_f64((self.id.partition as f64 * 0.618).fract());
        let mut timer = tokio::time::interval_at(Instant::now() + offset, interval);
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            let room = self.producer.is_some() || self.output.waiting() < MAX_WAITING_OUTPUT;
            tokio::select! {
                biased;
                () = stopped(stop) => return Ok(()),
                done = wait(&mut self.checkpoint) => self.checkpoint_done(done)?,
                _ = timer.tick(), if self.checkpoint.is_none() => {
                    if self.progressed {
                        self.start_checkpoint(false)?;
                    } else if self.unpublished {
                        self.db.publish(self.epoch).await?;
                        self.unpublished = false;
                    }
                }
                (source, fetched) = next(&mut self.sources), if room => {
                    self.process(source, fetched?).await?;
                }
            }
            if let Some(producer) = &mut self.producer {
                self.output.take_full().send(producer).await?;
            }
        }
    }

    /// Commits what has been processed.
    async fn finish(&mut self) -> Result<()> {
        let done = match &mut self.checkpoint {
            None => None,
            some => Some(wait(some).await),
        };
        if let Some(done) = done {
            self.checkpoint_done(done)?;
        }
        // Without unapplied changes the next start has less to do.
        if self.progressed || self.unapplied_bytes > 0 {
            self.start_checkpoint(true)?;
            let done = wait(&mut self.checkpoint).await;
            self.checkpoint_done(done)?;
        }
        tracing::info!("{}: stopped at checkpoint {}", self.id, self.epoch);
        Ok(())
    }

    async fn process(&mut self, source: usize, fetched: Fetched) -> Result<()> {
        let started = Instant::now();
        let batches = fetched.batches()?;
        let position = self.sources[source].position;
        self.buffers
            .resize_with(batches.len().max(self.buffers.len()), Vec::new);
        let mut records = Vec::with_capacity(batches.len());
        for (batch, buf) in batches.iter().zip(&mut self.buffers) {
            records.push(batch.records(buf)?);
        }
        // A batch may start before the position, if we continue in the middle of it.
        let mut skip = 0;
        for r in records.iter().flat_map(Clone::clone) {
            let r = r?;
            if r.offset < position {
                skip += 1;
            } else {
                self.processor.prefetch(source, &r)?;
            }
        }
        if self.complete {
            self.processor
                .stores()
                .into_iter()
                .for_each(|s| drop(s.take_wanted()));
        } else {
            let parallel = self.cx.config.parallel_loads;
            for (store, id) in self.processor.stores().into_iter().zip(&self.store_ids) {
                let loaded = self.db.load_wanted(*id, store, parallel).await?;
                self.cx.stats.loaded.fetch_add(loaded, Relaxed);
            }
        }
        let mut count = 0;
        let careful = self.processor.may_miss() && !self.complete;
        for store in self.processor.stores() {
            store.set_complete(!careful || self.cx.world.has(Bug::IgnoreMissing));
        }
        if careful {
            // Most of what is missing can be loaded at once.
            for r in records.iter().flat_map(Clone::clone).skip(skip) {
                let output = &mut self.output;
                self.processor.try_process(source, &r?, output, true)?;
            }
            self.processor.rewind();
            load_missing(&self.cx, &self.db, &mut *self.processor, &self.store_ids).await?;
        }
        for r in records.into_iter().flatten().skip(skip) {
            let (r, output) = (r?, &mut self.output);
            if careful {
                while !self.processor.try_process(source, &r, output, false)? {
                    load_missing(&self.cx, &self.db, &mut *self.processor, &self.store_ids).await?;
                }
            } else {
                self.processor.process(source, &r, output)?;
            }
            count += 1;
        }
        self.sources[source].position = fetched.next_offset;
        // Transaction markers alone are no reason for a checkpoint. In a chain of sub-topologies they
        // would keep each other busy forever.
        self.progressed |= count > 0;
        self.cx.stats.processed(count, started.elapsed());
        Ok(())
    }

    /// `last` also brings the actual keys of the database up to date.
    fn start_checkpoint(&mut self, last: bool) -> Result<()> {
        let started = Instant::now();
        self.processor.before_checkpoint(&mut self.output)?;
        self.epoch += 1;
        self.progressed = false;
        let epoch = self.epoch;
        let mut changes = Changes::default();
        for (store, id) in self.processor.stores().into_iter().zip(&self.store_ids) {
            store.collect_changes(epoch, *id, &mut changes);
        }
        self.unapplied_bytes += changes.bytes();
        let every = self.cx.config.apply_every.max(1);
        let apply = last || epoch.is_multiple_of(every) || self.unapplied_bytes > MAX_UNAPPLIED;
        let all = apply.then(|| {
            self.unapplied_bytes = 0;
            let mut all = Changes::default();
            for (store, id) in self.processor.stores().into_iter().zip(&self.store_ids) {
                store.collect_unapplied(*id, &mut all);
            }
            all.freeze()
        });
        if apply && self.cx.world.has(Bug::EvictEarly) {
            for store in self.processor.stores() {
                self.complete &= !store.evict(u64::MAX);
            }
        }
        let changes = changes.freeze();
        let batches = self.output.take_all();
        let stats = self.cx.stats.clone();
        let output = std::mem::take(&mut self.output.records);
        stats.output.fetch_add(output, Relaxed);
        stats.changed_keys.fetch_add(changes.len() as u64, Relaxed);
        let applied = all.as_ref().map_or(0, |a| a.len());
        stats.applied_keys.fetch_add(applied as u64, Relaxed);
        stats.processed(0, started.elapsed());

        let positions: Vec<_> = self
            .sources
            .iter()
            .map(|s| (s.topic.clone(), s.position))
            .collect();
        let (group, sub, partition) = (
            self.cx.app_id.clone(),
            self.id.sub.clone(),
            self.id.partition,
        );
        let mut producer = self.producer.take().context("checkpoint already running")?;
        let db = self.db.clone();
        let commit_first = self.cx.world.has(Bug::CommitBeforeStage);
        // Processing continues in the meantime.
        self.checkpoint = Some(self.cx.io.spawn(async move {
            let send = async {
                batches.send(&mut producer).await?;
                Ok(producer.flush().await?)
            };
            let stage = async {
                let r = db.stage(epoch, &changes).await;
                stats.stage.record(started.elapsed());
                r
            };
            match commit_first {
                true => send.await?,
                false => drop(tokio::try_join!(send, stage)?),
            }
            failpoint("staged");
            let metadata = metadata(epoch, &sub);
            let offsets: Vec<_> = positions
                .iter()
                .map(|(topic, offset)| OffsetCommit {
                    topic,
                    partition,
                    offset: *offset,
                    metadata: &metadata,
                })
                .collect();
            producer.commit(&group, &offsets).await?;
            if commit_first {
                db.stage(epoch, &changes).await?;
            }
            failpoint("committed");
            stats.checkpoint.record(started.elapsed());
            if let Some(all) = &all {
                db.apply(epoch, all).await?;
                failpoint("applied");
            }
            Ok((producer, all.is_some()))
        }));
        Ok(())
    }

    fn checkpoint_done(&mut self, done: CheckpointDone) -> Result<()> {
        let (producer, applied) = done?;
        self.producer = Some(producer);
        self.checkpoint = None;
        self.unpublished = true;
        if applied {
            self.applied = self.epoch;
            for store in self.processor.stores() {
                if store.evict(self.applied) {
                    self.complete = false;
                }
            }
        }
        Ok(())
    }
}

/// Loads the state that functions have asked for in vain.
async fn load_missing(
    cx: &Shared,
    db: &TaskDb,
    processor: &mut dyn TaskProcessor,
    ids: &[u8],
) -> Result<()> {
    for (store, id) in processor.stores().into_iter().zip(ids) {
        if store.is_missing() {
            let loaded = db
                .load_missing(*id, store, cx.config.parallel_loads)
                .await?;
            cx.stats.loaded.fetch_add(loaded, Relaxed);
        }
    }
    Ok(())
}

/// What a checkpoint writes next to the offsets.
fn metadata(epoch: u64, sub: &str) -> String {
    format!("{epoch} {sub}")
}

/// Number of the last checkpoint, from the offsets of all sources of a task. A source that was added later, or
/// was not there for a while, has an older number or none.
fn last_checkpoint(sub: &str, committed: &BTreeMap<(String, i32), CommittedOffset>) -> Result<u64> {
    let mut last = 0;
    for ((topic, partition), offset) in committed {
        let parsed =
            (offset.metadata.split_once(' ')).and_then(|(n, s)| Some((n.parse().ok()?, s)));
        let (epoch, by): (u64, &str) = parsed.with_context(|| {
            format!("the offset of {topic}, partition {partition}, was not committed by kstreams")
        })?;
        ensure!(
            by == sub,
            "{topic}, partition {partition}, was processed by {by:?}, which has checkpoints of its own"
        );
        last = last.max(epoch);
    }
    Ok(last)
}

/// The producer comes back, and whether the changes are in the actual keys now.
type CheckpointDone = Result<(Producer, bool)>;

async fn next(sources: &mut [Source]) -> (usize, kafka_client::Result<Fetched>) {
    let streams = sources.iter_mut().map(|s| Box::pin(s.stream.recv()));
    let (fetched, index, _) = futures::future::select_all(streams).await;
    (index, fetched)
}

async fn stopped(stop: &mut watch::Receiver<bool>) {
    // An error means that the sender is gone, which is a stop as well.
    let _ = stop.wait_for(|s| *s).await;
}

async fn wait(checkpoint: &mut Option<JoinHandle<CheckpointDone>>) -> CheckpointDone {
    match checkpoint {
        None => std::future::pending().await,
        Some(handle) => match handle.await {
            Ok(r) => r,
            Err(e) => bail!("checkpoint: {e}"),
        },
    }
}

/// Ends the process at a named point, for crash tests: `KSTREAMS_CRASH=staged:20` crashes when the
/// point is reached for the 20th time.
#[doc(hidden)]
pub fn failpoint(name: &str) {
    use std::sync::LazyLock;
    use std::sync::atomic::AtomicI64;
    static CRASH: LazyLock<Option<(String, AtomicI64)>> = LazyLock::new(|| {
        let var = std::env::var("KSTREAMS_CRASH").ok()?;
        let (name, n) = var.split_once(':')?;
        Some((name.to_string(), AtomicI64::new(n.parse().ok()?)))
    });
    if let Some((at, left)) = &*CRASH
        && at == name
        && left.fetch_sub(1, Relaxed) == 1
    {
        eprintln!("KSTREAMS_CRASH: {name}");
        // Not `abort`, which would write a core dump.
        std::process::exit(134);
    }
}

pub(crate) const RESTART_DELAY: Duration = Duration::from_millis(500);

#[cfg(test)]
mod tests {
    use super::*;

    fn offsets(of: &[(&str, &str)]) -> BTreeMap<(String, i32), CommittedOffset> {
        let offset = |metadata: &str| CommittedOffset {
            offset: 1,
            metadata: metadata.into(),
        };
        (of.iter())
            .map(|(topic, metadata)| ((topic.to_string(), 0), offset(metadata)))
            .collect()
    }

    #[test]
    fn the_last_checkpoint_does_not_depend_on_the_order_of_topics() {
        assert_eq!(last_checkpoint("in", &offsets(&[])).unwrap(), 0);
        // More than one topic, so that a hash map has many orders.
        let old: Vec<_> = (0..20)
            .map(|i| (format!("t{i}"), format!("{i} in")))
            .collect();
        let old: Vec<_> = old.iter().map(|(t, m)| (&t[..], &m[..])).collect();
        for _ in 0..20 {
            assert_eq!(last_checkpoint("in", &offsets(&old)).unwrap(), 19);
        }
        assert_eq!(metadata(19, "in"), "19 in");
    }

    #[test]
    fn offsets_of_others_are_not_used() {
        for wrong in ["5 other", "5", "", "x in"] {
            let offsets = offsets(&[("a", "5 in"), ("b", wrong)]);
            assert!(last_checkpoint("in", &offsets).is_err(), "{wrong:?}");
        }
    }
}
