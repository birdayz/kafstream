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
use crate::sink::{Pending, Writer};
use crate::state::{Changes, DbOptions, TaskDb};
use crate::topology::{NewProcessor, SubTopology, TaskProcessor};
use crate::world::Bug;

/// Changes that may be in redo records only. All of them have to be read after a crash.
const MAX_UNAPPLIED: usize = 64 << 20;
/// Output that may pile up while a checkpoint is in progress.
const MAX_WAITING_OUTPUT: usize = 32 << 20;
/// How long a slice should take, and how many records the first one has.
const SLICE: Duration = Duration::from_millis(100);
const FIRST_SLICE: usize = 64;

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
    writer: Option<Writer>,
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
    /// What is not processed yet of the last chunk, and its source.
    rest: Option<(usize, Fetched)>,
    /// Records to process before the task looks at other things again.
    slice: usize,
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
    let saved = db.recover_output(epoch).await?;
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
    let bindings = processor.external_sinks().to_vec();
    let external_count = bindings.len();
    let writer = if bindings.is_empty() && saved.is_empty() {
        None
    } else {
        Some(Writer::start(
            &cx.io,
            db.clone(),
            id.clone(),
            epoch,
            bindings,
            saved,
            cx.stats.clone(),
        )?)
    };
    let mut task = Task {
        output: Output::new(sinks)
            .with_batch_bytes(cx.world.batch_bytes)
            .with_outbox(external_count),
        writer,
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
        rest: None,
        slice: FIRST_SLICE,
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
    if let Some(writer) = &mut task.writer {
        writer.stop().await;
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
            let backlog = self.writer.as_ref().map(|w| w.backlog.clone());
            let sink_room_now = backlog.as_ref().is_none_or(|b| {
                b.bytes.load(Relaxed) + self.output.external_waiting()
                    < self.cx.world.sink_backlog_bytes
            });
            let room = sink_room_now
                && (self.producer.is_some() || self.output.waiting() < MAX_WAITING_OUTPUT);
            tokio::select! {
                biased;
                () = stopped(stop) => return Ok(()),
                done = wait(&mut self.checkpoint) => self.checkpoint_done(done)?,
                result = writer_done(&mut self.writer) => {
                    return result.and_then(|()| bail!("{}: sink writer stopped", self.id));
                },
                () = sink_room(&backlog), if !sink_room_now => {}
                _ = timer.tick(), if self.checkpoint.is_none() => {
                    if self.progressed {
                        self.start_checkpoint(false)?;
                    } else if self.unpublished {
                        self.db.publish(self.epoch).await?;
                        self.unpublished = false;
                    }
                }
                (source, fetched) = next(&mut self.rest, &mut self.sources), if room => {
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

    /// Processes the next slice of a chunk (A-51 in `docs/spec`).
    async fn process(&mut self, source: usize, fetched: Fetched) -> Result<()> {
        let started = Instant::now();
        // Waiting for the state says nothing about how much work a record is.
        let mut waited = Duration::ZERO;
        let limit = match self.cx.world.has(Bug::WholeChunks) {
            true => usize::MAX,
            false => self.slice,
        };
        let batches = fetched.batches()?;
        let position = self.sources[source].position;
        self.buffers
            .resize_with(batches.len().max(self.buffers.len()), Vec::new);
        let mut records = Vec::with_capacity(batches.len());
        for (batch, buf) in batches.iter().zip(&mut self.buffers) {
            records.push(batch.records(buf)?);
        }
        // A batch may start before the position, if we continue in the middle of it.
        let (mut skip, mut count) = (0, 0);
        // Where the next slice starts, if there is one.
        let mut next = None;
        for r in records.iter().flat_map(Clone::clone) {
            let r = r?;
            if r.offset < position {
                skip += 1;
            } else if count == limit {
                next = Some(r.offset);
                break;
            } else {
                self.processor.prefetch(source, &r)?;
                count += 1;
            }
        }
        let before = Instant::now();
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
        waited += before.elapsed();
        let careful = self.processor.may_miss() && !self.complete;
        for store in self.processor.stores() {
            store.set_complete(!careful || self.cx.world.has(Bug::IgnoreMissing));
        }
        if careful {
            // Most of what is missing can be loaded at once.
            for r in (records.iter().flat_map(Clone::clone))
                .skip(skip)
                .take(count)
            {
                let output = &mut self.output;
                self.processor.try_process(source, &r?, output, true)?;
            }
            self.processor.rewind();
            let before = Instant::now();
            load_missing(&self.cx, &self.db, &mut *self.processor, &self.store_ids).await?;
            waited += before.elapsed();
        }
        for r in records.into_iter().flatten().skip(skip).take(count) {
            let (r, output) = (r?, &mut self.output);
            if careful {
                while !self.processor.try_process(source, &r, output, false)? {
                    let before = Instant::now();
                    load_missing(&self.cx, &self.db, &mut *self.processor, &self.store_ids).await?;
                    waited += before.elapsed();
                }
            } else {
                self.processor.process(source, &r, output)?;
            }
        }
        self.cx.world.work(count).await;
        self.sources[source].position = next.unwrap_or(fetched.next_offset);
        self.slice = next_slice(self.slice, count, started.elapsed().saturating_sub(waited));
        self.rest = next.map(|_| (source, fetched));
        // Transaction markers alone are no reason for a checkpoint. In a chain of sub-topologies they
        // would keep each other busy forever.
        self.progressed |= count > 0;
        self.cx.stats.processed(count as u64, started.elapsed());
        if self.rest.is_some() {
            // Others want to run too.
            tokio::task::yield_now().await;
        }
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
        let mut outbox = Vec::new();
        let mut indexes = Vec::new();
        let senders = self.writer.as_ref().map(|writer| {
            for (i, data) in self.output.take_outbox() {
                indexes.push(i);
                outbox.push((self.processor.external_sinks()[i].name.clone(), data));
            }
            writer
                .backlog
                .add(outbox.iter().map(|(_, data)| data.len()).sum());
            writer.senders()
        });
        let sink_first = self.cx.world.has(Bug::SinkBeforeCommit);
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
            let dispatch = || -> Result<()> {
                if let Some(senders) = &senders {
                    for (i, (_, data)) in indexes.iter().zip(&outbox) {
                        senders[*i]
                            .send(Pending {
                                epoch,
                                data: data.clone(),
                            })
                            .map_err(|_| anyhow::anyhow!("sink writer stopped"))?;
                    }
                }
                Ok(())
            };
            let send = async {
                batches.send(&mut producer).await?;
                Ok(producer.flush().await?)
            };
            let stage = async {
                let r = db.stage_with_output(epoch, &changes, &outbox).await;
                stats.stage.record(started.elapsed());
                r
            };
            match commit_first {
                true => send.await?,
                false => drop(tokio::try_join!(send, stage)?),
            }
            if sink_first {
                dispatch()?;
                tokio::time::sleep(Duration::from_millis(100)).await;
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
                db.stage_with_output(epoch, &changes, &outbox).await?;
            }
            if !sink_first {
                dispatch()?;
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

/// Records for the next slice, after some took that long.
fn next_slice(slice: usize, count: usize, took: Duration) -> usize {
    if count == 0 {
        return slice;
    }
    let per_record = (took.as_nanos() as usize / count).max(1);
    let fits = SLICE.as_nanos() as usize / per_record;
    // Not all at once, because the last ones may have been others than usual.
    fits.clamp(slice / 8, slice.saturating_mul(8))
        .clamp(1, 1 << 20)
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

async fn writer_done(writer: &mut Option<Writer>) -> Result<()> {
    match writer {
        Some(writer) => writer.wait().await,
        None => std::future::pending().await,
    }
}

async fn sink_room(backlog: &Option<Arc<crate::sink::Backlog>>) {
    if let Some(backlog) = backlog {
        backlog.changed.notified().await;
    }
}

/// The rest of the last chunk, or a new one.
async fn next(
    rest: &mut Option<(usize, Fetched)>,
    sources: &mut [Source],
) -> (usize, kafka_client::Result<Fetched>) {
    if let Some((source, fetched)) = rest.take() {
        return (source, Ok(fetched));
    }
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
    fn slices_take_about_the_same_time() {
        for per_record in [
            Duration::from_nanos(500),
            Duration::from_millis(3),
            Duration::from_millis(50),
        ] {
            let mut slice = FIRST_SLICE;
            for _ in 0..10 {
                slice = next_slice(slice, slice, per_record * slice as u32);
            }
            let takes = per_record * slice as u32;
            assert!(
                takes <= SLICE && takes * 2 >= SLICE,
                "{slice} of {per_record:?}"
            );
        }
        // One is the least, and a chunk without records says nothing.
        assert_eq!(next_slice(1, 1, Duration::from_secs(5)), 1);
        assert_eq!(next_slice(64, 0, Duration::ZERO), 64);
    }

    #[test]
    fn offsets_of_others_are_not_used() {
        for wrong in ["5 other", "5", "", "x in"] {
            let offsets = offsets(&[("a", "5 in"), ("b", wrong)]);
            assert!(last_checkpoint("in", &offsets).is_err(), "{wrong:?}");
        }
    }
}
