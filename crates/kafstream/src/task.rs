//! Runs one task: reads its partitions, processes, and takes checkpoints.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::task::Poll;
use std::time::Duration;

use anyhow::{Context, bail};
use kafka_client::client::{CommittedOffset, EARLIEST};
use kafka_client::compression::KafkaCompression;
use kafka_client::fetcher::{Fetched, PartitionStream};
use kafka_client::producer::Producer;
use kafka_client::records::{Batch, Record as RawRecord};
use parking_lot::Mutex;
use schema_registry::wire::{self, VALUE_HEADER};
use slatedb::IterationOrder;
use smallvec::SmallVec;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::activity::Activity;
use crate::app::{Shared, TaskId};
use crate::calls::Limits;
use crate::exit::{CheckpointFailed, Committing, Exit, Snapshot};
use crate::graph::Graph;
use crate::memory::{OLDEST, Order, Share, Starting, TURN};
use crate::output::{Output, Way, When, partition_for};
use crate::preload::{self, Loaded, Preload};
use crate::repair;
use crate::replay::{Claim, Committed, Recovered};
use crate::scheduler::{Backlog, pass_turn};
use crate::sink::{Pending, Writer};
use crate::state::{Changes, DbOptions, Loader, TaskDb, Waits};
use crate::telemetry::{Spans, TaskStats};
use crate::tick::Ticked;
use crate::time::{Clock, Partition, Saved, active, metadata, parse};
use crate::topology::SubTopology;
use crate::wal::Place;
use crate::world::Bug;
use crate::{Result, Timestamp};

/// Changes that are not applied yet. All of them have to be read after a crash, and are in memory several times then.
const MAX_UNAPPLIED: u64 = 16 << 20;
const LEAST_UNAPPLIED: u64 = 256 << 10;
/// So many bytes may be in the log since the last flush, because all of them could have to be read again. Less if the files
/// are small, so that there is something to write each time, but not much more than one of them.
const MAX_LOGGED: u64 = 64 << 20;
const LEAST_LOGGED: u64 = 4 << 20;
/// Kafka takes 4 KB with a commit. From the first of these on, places have to be dropped, and with the second there are no
/// more checkpoints until that is done.
const MANY_PLACES: usize = 80;
const MAX_PLACES: usize = 120;
/// Output that may pile up while a checkpoint is in progress.
const MAX_WAITING_OUTPUT: usize = 32 << 20;
/// How long a slice should take, and how many records the first one has.
const SLICE: Duration = Duration::from_millis(100);
const FIRST_SLICE: usize = 64;
/// Not even less because of the memory. Each slice unpacks what was fetched once more.
const LEAST_SLICE: usize = 256;
/// So many keys are looked up at the same time.
const GROUP: usize = 32;
/// Of each source, if its keys have to be in the same partition as those of others.
const KEYS_TO_CHECK: usize = 1000;
/// Between two checkpoints because of the memory.
const SOONEST: Duration = Duration::from_millis(100);
/// Several rounds of calls (A-52) should not take longer than that together.
const CALL_ROUNDS: Duration = Duration::from_secs(1);
/// How long open calls may hold up a task that is asked to stop.
const CALLS_AFTER_STOP: Duration = Duration::from_secs(5);

/// Opens the database, and takes over the right to commit at the moment when nobody else can write to it any more.
async fn open_db(
    cx: &Arc<Shared>,
    sub: &SubTopology,
    id: &TaskId,
) -> Result<(TaskDb, Recovered, Claimed)> {
    let options = DbOptions {
        block_cache: cx.block_cache.clone(),
        block_cache_id: cx.block_cache_ids.fetch_add(1, Relaxed),
        world: cx.world.clone(),
        share: cx.file_bytes(),
        codec: cx.config.compression.state,
        wal: cx.wal.clone(),
    };
    let path = cx.layout.task_db(&id.sub, id.partition);
    let claimed = Arc::new(Mutex::new(None));
    let of = (cx.clone(), sub.sources.clone(), id.clone(), claimed.clone());
    let claim: Claim = Arc::new(move || {
        let (cx, sources, id, claimed) = of.clone();
        Box::pin(async move {
            let (producer, committed, ready) = claim(&cx, &sources, &id).await?;
            let Checkpoint { epoch, places, .. } = last_checkpoint(&id.sub, &committed)?;
            *claimed.lock() = Some((producer, committed, ready));
            Ok(Committed { epoch, places })
        })
    });
    let (db, recovered) = TaskDb::open(&path, cx.store.clone(), options, claim).await?;
    let claimed = claimed
        .lock()
        .take()
        .context("nobody has claimed the task")?;
    Ok((db, recovered, claimed))
}

struct Source {
    topic: String,
    /// Next offset to process.
    position: i64,
    stream: PartitionStream,
    /// Of several sources, each has one here, so that their records can be put in order (T-6).
    chunk: Option<Fetched>,
    /// When the broker was asked last, there was nothing after `position`.
    dry: bool,
    /// When it was chosen last.
    chosen: u64,
    /// The schemas of all records before this offset are there.
    schemas_to: i64,
}

struct Task {
    early: Early,
    cx: Arc<Shared>,
    id: TaskId,
    db: TaskDb,
    processor: Box<Graph>,
    /// First byte of the database keys of each store.
    store_ids: Vec<u8>,
    sources: Vec<Source>,
    clock: Clock,
    committed_time: i64,
    /// What readers of the output may use as the time of this task, in the last commit that was started.
    sent_time: i64,
    last_commit: Instant,
    output: Output,
    writer: Option<Writer>,
    /// A checkpoint needs it for a while.
    exit: Exit,
    checkpoint: Option<JoinHandle<CheckpointDone>>,
    /// Number of the last checkpoint that was started.
    epoch: u64,
    #[cfg(feature = "simulation")]
    advances: crate::world::Advances,
    /// Records or tick effects that no checkpoint covers yet.
    progressed: bool,
    /// Number of the last checkpoint that is in the actual keys of the database.
    applied: u64,
    /// Bytes in the log since then.
    unapplied_bytes: usize,
    /// Of the last checkpoints: those that are not in a file of the database yet, as far as we know.
    places: Vec<(u64, Place)>,
    /// Bytes in the log since the last flush was started.
    logged: usize,
    /// When it is time again.
    next_flush: Instant,
    /// Waits until what was applied is in a file.
    flush: Option<JoinHandle<Result<u64>>>,
    /// Everything in the database is also in memory, so a missing key does not exist.
    complete: bool,
    waits: Arc<Waits>,
    /// As long as the state is still being loaded.
    preload: Option<Preload>,
    /// Nothing of it was left out because the memory is full.
    has_room: bool,
    share: Share,
    orders: watch::Receiver<Order>,
    /// When to process something although the memory is almost full.
    next_turn: Instant,
    /// How many records are left of this turn.
    turn: usize,
    /// When to look at the age of the entries again.
    next_look: Instant,
    /// How many there were then.
    looked_at: usize,
    /// Bytes that a record has changed on average, in the last slice that has changed something.
    each: u64,
    /// Bytes in the checkpoint that is running.
    saving: u64,
    random: fastrand::Rng,
    buffers: Vec<Vec<u8>>,
    /// What is not processed yet of the last chunk, and its source.
    rest: Option<(usize, Fetched)>,
    /// How many records were chosen from several sources.
    chosen: u64,
    /// For each source, whether its records come before others with the same time.
    first: Vec<bool>,
    /// How many keys of each source have to be checked.
    unchecked: Vec<usize>,
    source_tails: Vec<usize>,
    /// Records to process before the task looks at other things again.
    slice: usize,
    /// Suggested sends per wake turn, including on retry (T-17).
    wake_round: usize,
    /// About functions that block the thread. Once is enough.
    warned: bool,
    /// Ticks that have more to do.
    unfinished: BTreeSet<usize>,
    stop: watch::Receiver<bool>,
    /// There was a checkpoint since the start.
    got_on: Arc<AtomicBool>,
    /// On retry, take one record per slice up to the first successful checkpoint (A-51).
    retry: bool,
    counts: Arc<TaskStats>,
    backlog: Arc<Backlog>,
}

pub(crate) async fn run(
    cx: Arc<Shared>,
    sub: &SubTopology,
    id: TaskId,
    stop: watch::Receiver<bool>,
    got_on: Arc<AtomicBool>,
    backlog: Arc<Backlog>,
    retry: bool,
) -> Result<()> {
    let started = Instant::now();
    let mut asked = stop.clone();
    tokio::select! {
        biased;
        () = stopped(&mut asked) => return Ok(()),
        _ = tokio::time::timeout(Duration::from_secs(2), handoff(&cx, &sub.sources, id.partition)) => {}
    }
    let turn = tokio::select! {
        turn = cx.memory.start() => turn,
        () = stopped(&mut asked) => return Ok(()),
    };
    // The order matters. First nobody else can write state, then nobody else can commit, and only then the offsets are
    // final. `TaskDb::open` does it. There is a proof in `proofs/`.
    let (db, recovered, claimed) = open_db(&cx, sub, &id).await?;
    let run = (stop, got_on, turn, backlog, retry);
    let result = run_with(cx, sub, id, run, (db.clone(), recovered), claimed, started).await;
    let result = match result {
        // Then the next start has nothing to do. Sinks may have written something at last.
        Ok(()) => db.flush().await.map(drop),
        e => e,
    };
    // Also after an error, to end its background work.
    let closed = db.close().await;
    result.and(closed)
}

type Claimed = (
    Producer,
    BTreeMap<(String, i32), CommittedOffset>,
    Option<Instant>,
);

/// Give a clean stop a chance before fencing either the database or the transaction. Only the
/// stable read *after* the claim decides whether we can start (L-4, L-5).
async fn handoff(cx: &Shared, sources: &[String], partition: i32) {
    let parts: Vec<_> = sources.iter().map(|t| (t.as_str(), partition)).collect();
    while let Ok(offsets) = cx.client.latest_committed_offsets(&cx.app_id, &parts).await {
        if !offsets.values().any(|c| active(&c.metadata)) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Takes over the right to commit, and then finds out what is committed.
async fn claim(cx: &Shared, sources: &[String], id: &TaskId) -> Result<Claimed> {
    let app = &cx.app_id;
    let txn_id = format!("{app}-{}-{}", id.sub, id.partition);
    let timeout = cx.transaction_timeout();
    let codec = KafkaCompression::Lz4;
    let mut producer = Producer::transactional(cx.client.clone(), &txn_id, timeout, codec).await?;
    let claimed = Instant::now();
    producer.clear_offsets(app).await?;
    let parts: Vec<_> = (sources.iter())
        .map(|t| (t.as_str(), id.partition))
        .collect();
    let committed = cx.client.committed_offsets(app, &parts).await?;
    let ready = committed
        .values()
        .any(|c| active(&c.metadata))
        .then_some(claimed + Duration::from_secs(6));
    Ok((producer, committed, ready))
}

async fn run_with(
    cx: Arc<Shared>,
    sub: &SubTopology,
    id: TaskId,
    (mut stop, got_on, turn, backlog, retry): (
        watch::Receiver<bool>,
        Arc<AtomicBool>,
        Starting,
        Arc<Backlog>,
        bool,
    ),
    (db, recovered): (TaskDb, Recovered),
    (producer, committed, ready): Claimed,
    started: Instant,
) -> Result<()> {
    let saved_time = last_checkpoint(&id.sub, &committed)?;
    let epoch = saved_time.epoch;
    let saved = db.recover_output().await?;
    let stores = db.open_stores(epoch, &sub.stores).await?;
    drop(turn);
    // Also on a switch back to exactly once. A stop here must leave the previous marker intact.
    if let Some(ready) = ready {
        tokio::select! {
            biased;
            () = stopped(&mut stop) => return Ok(()),
            () = tokio::time::sleep_until(ready) => {}
        }
    }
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
            chunk: None,
            dry: false,
            chosen: 0,
            schemas_to: 0,
        });
    }
    let mut processor = (sub.processor)(id.partition);
    processor.set_round(cx.world.round, cx.world.bug);
    let spans = Spans::new(&cx.app_id);
    processor.trace(spans.clone(), cx.config.trace_one_in);
    processor.set_schemas(&cx.schemas);
    // A nontransactional result cannot hold up the committed readers of other tasks (O-47, L-1).
    let partitions = cx.partitions[&sub.sources[0]];
    let early: Vec<_> = (sub.sinks.iter().zip(&sub.own_sinks))
        .zip(&sub.early_sinks)
        .map(|((topic, own), early)| {
            *early && (cx.ordinary.is_some() || (*own && cx.partitions[topic] == partitions))
        })
        .collect();
    let mut exit = Exit::new(producer);
    if let Some(client) = &cx.ordinary
        && early.contains(&true)
    {
        let ordinary = Producer::idempotent(client.clone(), KafkaCompression::Lz4).await?;
        let positions = sources.iter().map(|s| {
            let prior = committed.get(&(s.topic.clone(), id.partition));
            let meta = prior.map(|c| c.metadata.clone()).unwrap_or_else(|| {
                metadata(
                    &Saved {
                        epoch,
                        time: saved_time.time,
                        sent: saved_time.sent,
                        places: saved_time.places.clone(),
                        unfinished: saved_time.unfinished.clone(),
                        ..Saved::default()
                    },
                    &id.sub,
                )
            });
            (s.topic.clone(), s.position, meta)
        });
        exit = exit.with_ordinary(
            ordinary,
            Snapshot {
                group: cx.app_id.clone(),
                partition: id.partition,
                positions: positions.collect(),
            },
            cx.world.has(Bug::LocalRenewal),
        );
    }
    // Otherwise the checkpoint is soon enough.
    let often = early.contains(&true) && cx.config.checkpoint_interval > cx.world.table_interval;
    if often {
        processor.track_tables();
    }
    let store_ids = stores.ids;
    let waits = Arc::<Waits>::default();
    let counts = cx.stats.task(&id, &sub.sources);
    let parallel = cx.config.parallel_loads.max(1);
    let loader = |id: &u8| Loader::new(db.clone(), *id, parallel, waits.clone(), counts.clone());
    processor.connect(store_ids.iter().map(loader).collect());
    let mut orders = Vec::new();
    let infos = store_ids.iter().zip(&sub.stores);
    for (id, info) in infos {
        // Of windows, the newest ones will be needed (W-12).
        let order = match info.key.by_time() {
            true => IterationOrder::Descending,
            false => IterationOrder::Ascending,
        };
        orders.push((*id, order));
    }
    let preload =
        (epoch > 0 && !orders.is_empty()).then(|| Preload::start(db.clone(), orders, &cx.world));
    let sinks = sub
        .sinks
        .iter()
        .map(|t| (t.as_str().into(), cx.partitions[t]));
    tracing::info!(
        "{id}: started at checkpoint {epoch} ({recovered:?}) in {:?}",
        started.elapsed()
    );
    cx.stats.started(started.elapsed());
    cx.meters.start.record(started.elapsed().as_secs_f64(), &[]);
    let bindings = processor.external_sinks().to_vec();
    let external_count = bindings.len();
    let writer = if bindings.is_empty() && saved.is_empty() {
        None
    } else {
        Some(Writer::start(
            db.clone(),
            id.clone(),
            epoch,
            bindings,
            saved,
            &cx,
        )?)
    };
    let clock = Clock::new(
        saved_time.time,
        sub.sources.iter().map(|topic| {
            let t = saved_time.sources.get(topic).copied().unwrap_or(0);
            Partition::new(t, cx.times.written(topic))
        }),
    );
    cx.stats
        .times
        .lock()
        .insert(id.clone(), Timestamp::from_millis(clock.now));
    let way = Way {
        exit: exit.clone(),
        waits: waits.clone(),
        counts: counts.clone(),
    };
    let check = if processor.has_wake_map() {
        // A later send must not discover a routing error after the queue has committed.
        usize::MAX
    } else if sub.same_keys {
        KEYS_TO_CHECK
    } else {
        0
    };
    let mut task = Task {
        clock,
        committed_time: saved_time.time,
        sent_time: saved_time.sent,
        last_commit: Instant::now(),
        early: Early {
            next: Instant::now(),
            tables: often.then(Instant::now),
        },
        output: Output::new(sinks)
            .with_tails(&sub.tails)
            .with_marks(&cx.marks)
            .with_spans(spans)
            .with_early(id.partition, exit.independent(), early.into_iter())
            .with_batch_bytes(cx.world.batch_bytes)
            .with_exit(way)
            .with_outbox(external_count),
        writer,
        db,
        // Those that this version does not have any more have nothing left to do.
        unfinished: (processor.tick_ids().iter().enumerate())
            .filter(|(_, id)| id.is_some_and(|id| saved_time.unfinished.contains(&id)))
            .map(|(i, _)| i)
            .collect(),
        processor,
        store_ids,
        sources,
        exit,
        checkpoint: None,
        epoch,
        #[cfg(feature = "simulation")]
        advances: Vec::new(),
        progressed: false,
        applied: epoch,
        unapplied_bytes: 0,
        // Now the database has everything.
        places: Vec::new(),
        logged: 0,
        // Not all tasks at the same time, because each of them writes files of its own.
        next_flush: Instant::now()
            + (cx.world.files.flush_every).mul_f64((id.partition as f64 * 0.618).fract()),
        flush: None,
        complete: preload.is_none(),
        waits: waits.clone(),
        preload,
        has_room: true,
        share: Share::new(cx.memory.clone()),
        orders: cx.memory.orders(),
        next_look: Instant::now(),
        looked_at: 0,
        each: 100,
        saving: 0,
        next_turn: Instant::now(),
        turn: TURN,
        random: fastrand::Rng::with_seed(cx.world.seed()),
        buffers: Vec::new(),
        rest: None,
        chosen: 0,
        first: sub.first.clone(),
        unchecked: vec![check; sub.sources.len()],
        source_tails: sub.source_tails.clone(),
        slice: FIRST_SLICE,
        wake_round: if retry { 1 } else { cx.world.round },
        warned: false,
        stop: stop.clone(),
        got_on,
        retry,
        counts,
        backlog,
        cx,
        id,
    };
    task.count_positions();
    let (shared, counts) = (task.cx.clone(), task.counts.clone());
    let _running = Running::new(&shared, &counts);
    let work = async {
        task.repair(&sub.own_sinks).await?;
        task.run(&mut stop).await
    };
    let result = match waits.unless_failed(work).await {
        Ok(()) => task.finish().await,
        Err(e) => Err(checkpoint_error(e, &mut task.checkpoint).await),
    };
    task.abort_writes();
    if let Some(writer) = &mut task.writer {
        writer.stop().await;
    }
    result
}

/// When a task may send results again before the next checkpoint.
struct Early {
    next: Instant,
    /// The newest values of tables, if that is more often than the checkpoints.
    tables: Option<Instant>,
}

/// What early results cost depends on the number of requests and hardly on the data. So all tasks of an instance together
/// send so many per second at most (O-43).
pub(crate) const EARLY_REQUESTS: u32 = 400;
/// A slow broker gets bigger batches, and not more requests at the same time.
const EARLY_IN_FLIGHT: usize = 2;

/// Counts the tasks that are running.
struct Running<'a>(&'a Shared, &'a TaskStats);

impl<'a> Running<'a> {
    fn new(cx: &'a Shared, task: &'a TaskStats) -> Self {
        cx.running.fetch_add(1, Relaxed);
        task.running.store(true, Relaxed);
        Running(cx, task)
    }
}

impl Drop for Running<'_> {
    fn drop(&mut self) {
        self.0.running.fetch_sub(1, Relaxed);
        self.1.running.store(false, Relaxed);
    }
}

impl Drop for Task {
    fn drop(&mut self) {
        // Dropping `run_until` skips the normal stop. Dropping a JoinHandle alone detaches its work.
        self.abort_writes();
    }
}

impl Task {
    fn abort_writes(&mut self) {
        if let Some(checkpoint) = self.checkpoint.take() {
            checkpoint.abort();
        }
        if let Some(flush) = self.flush.take() {
            flush.abort();
        }
    }

    async fn run(&mut self, stop: &mut watch::Receiver<bool>) -> Result<()> {
        // All of them at the same time, because they share an object.
        let interval = self.cx.config.checkpoint_interval;
        let idle = self.cx.config.idle_after.unwrap_or(interval).max(interval);
        let mut times = self.cx.times.subscribe(&self.id);
        let since = self.cx.started.elapsed().as_nanos() / interval.as_nanos();
        let first = self.cx.started + interval * (since as u32 + 1);
        let mut timer = tokio::time::interval_at(first, interval);
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let merged = self.sources.len() > 1 && !self.cx.world.has(Bug::AnySource);
        // What was left undone, before anything new.
        if self.processor.has_ticks() {
            self.output.slice.time = self.clock.now;
            // Validate every window and restore all sent-time gates before the first checkpoint.
            let mut work = self.ticks(self.clock.now, false).await?;
            let split = self.retry && self.processor.has_wake_map();
            if split {
                self.save_startup().await?;
            }
            for i in self.processor.woken().collect::<Vec<_>>() {
                self.limit_calls();
                work = work.max(self.tick(i, !split).await?);
                if split {
                    self.save_startup().await?;
                }
            }
            self.unfinished.extend(self.processor.woken());
            self.spent_idle(work);
        }
        loop {
            // On retry, do not build the same oversized transaction out of many small slices (A-51).
            if self.retry && self.progressed && self.may_checkpoint() {
                self.start_checkpoint(false).await?;
            }
            self.look_at_memory();
            let hold = self.cx.memory.on_hold();
            let may_process = match self.cx.world.has(Bug::WaitForMemory) {
                true => !hold,
                false => !hold || self.next_turn <= Instant::now(),
            };
            // Otherwise nothing could be dropped until all of it is there.
            if self.preload.is_some() && self.cx.memory.is_full() {
                self.stop_loading();
            }
            let written = match self.cx.memory.is_full() {
                true => self.progressed || self.unapplied_bytes > 0,
                false => self.progressed && self.share.has_much_to_save(),
            };
            let backlog = self.writer.as_ref().map(|w| w.backlog.clone());
            let sink_room_now = backlog.as_ref().is_none_or(|b| {
                b.bytes.load(Relaxed) + self.output.external_waiting()
                    < self.cx.world.sink_backlog_bytes
            });
            let room = sink_room_now
                && !(self.retry && self.checkpoint.is_some())
                && self.output.confirmed_bytes < MAX_WAITING_OUTPUT
                && may_process
                && (self.exit.is_open() || self.output.waiting() < MAX_WAITING_OUTPUT);
            // Otherwise the scan of the state goes on first.
            let may_load = self.preload.as_ref().is_none_or(|p| p.slice().is_some());
            self.counts.waits_for(match () {
                () if !may_process => Activity::Memory,
                () if !room => Activity::Output,
                () if !may_load => Activity::State,
                () if !self.unfinished.is_empty() => Activity::Cpu,
                () => Activity::Input,
            });
            tokio::select! {
                biased;
                () = stopped(stop) => return Ok(()),
                done = wait(&mut self.checkpoint) => self.checkpoint_done(done)?,
                flushed = wait(&mut self.flush) => self.flushed(flushed?),
                result = writer_done(&mut self.writer) => {
                    return result.and_then(|()| bail!("{}: sink writer stopped", self.id));
                },
                () = sink_room(&backlog), if !sink_room_now => {}
                changed = self.orders.changed() => {
                    changed.context("nobody looks after the memory")?;
                    self.make_room();
                }
                // Only what is in the database can be dropped.
                () = tokio::time::sleep_until(self.last_commit + SOONEST),
                    if hold && written && self.may_checkpoint() => self.start_checkpoint(false).await?,
                () = self.cx.memory.changes(), if !may_process => {}
                _ = timer.tick(), if self.may_checkpoint() => {
                    if self.progressed {
                        self.start_checkpoint(false).await?;
                    } else if self.unapplied_bytes > 0 && self.cx.memory.is_tight() {
                        // A quiet task cannot drop them otherwise.
                        self.start_checkpoint(false).await?;
                    } else if self.should_flush() {
                        // Nothing else will come that does it.
                        match self.applied == self.epoch {
                            true => self.start_flush(),
                            false => self.start_checkpoint(false).await?,
                        }
                    } else if self.last_commit.elapsed() >= idle
                        && (self.clock.now > self.committed_time
                            || self.processor.sent_time(self.clock.now) > self.sent_time)
                    {
                        self.commit_time()?;
                    }
                }
                // The time can make a lot of work, for all tasks at once.
                result = times.changed(), if room => {
                    result.context("time poller stopped")?;
                    let before = self.clock.now;
                    for (i, mark) in times.borrow_and_update().iter().enumerate() {
                        self.clock.offer(i, self.sources[i].position, *mark);
                        self.counts.sources[i].end.fetch_max(mark.end, Relaxed);
                    }
                    self.observe();
                    if self.clock.now > before {
                        self.idle_ticks(before).await?;
                    }
                }
                loaded = preload::next(&mut self.preload) => self.preloaded(loaded?)?,
                // If something has to be sent again, then now and not with the next batch.
                result = step(&self.exit) => result?,
                chunk = next(&mut self.rest, &mut self.sources, merged), if room && may_load => match chunk? {
                    Some((source, fetched)) => self.process(source, fetched).await?,
                    None => self.process_merged().await?,
                },
                // What was too early before.
                () = tokio::time::sleep_until(self.early.next), if self.exit.is_open() && self.output.has_early() => {}
                () = tokio::time::sleep_until(self.early.tables.unwrap_or(self.early.next)),
                    if self.early.tables.is_some()
                        && self.exit.is_open()
                        && self.processor.has_unsent_tables(&self.output) => {}
                // There are no records right now.
                () = tokio::task::yield_now(), if room && !self.unfinished.is_empty() => {
                    self.idle_ticks(self.clock.now).await?;
                }
            }
            self.send_early().await?;
        }
    }

    /// Tells the others how much this task holds.
    fn count_memory(&mut self) {
        let loaded = self.waits.take_loaded() as u64;
        self.cx.stats.loaded.fetch_add(loaded, Relaxed);
        let held = self.processor.stores().iter().map(|s| s.held()).sum();
        self.share.set(held);
        let unsaved: u64 = self.processor.stores().iter().map(|s| s.unsaved()).sum();
        self.share.unsaved(unsaved + self.saving);
    }

    /// Before each slice.
    fn look_at_memory(&mut self) {
        let tick = self.cx.memory.tick() as u16;
        let applied = self.preload.is_none().then_some(self.applied);
        for s in self.processor.stores() {
            s.before_slice(tick, applied);
        }
        // Nothing is known about entries that have just come.
        let entries: usize = self.processor.stores().iter().map(|s| s.len()).sum();
        if self.next_look > Instant::now() && entries < self.looked_at * 2 + 1000 {
            return;
        }
        self.looked_at = entries;
        self.next_look = Instant::now() + Duration::from_secs(1);
        let mut samples = Vec::new();
        for s in self.processor.stores() {
            s.sample(&mut self.random, &mut samples);
        }
        self.share.samples(&samples);
        self.count_memory();
        if self.preload.is_some() {
            return;
        }
        // Once an entry was dropped, each new key has to be looked for in the database. So it has to be worth it (E-10).
        let bytes = |old: bool| -> u64 {
            let some = samples.iter().filter(|s| !old || s.age >= OLDEST);
            some.map(|s| s.bytes).sum()
        };
        let worth = bytes(true) * 4 > bytes(false);
        let age = if worth { OLDEST } else { u16::MAX };
        for s in self.processor.stores() {
            // Everything within ten minutes.
            let some = s.len() / 600 + 100;
            let mut gone = 0;
            self.complete &= !s.drop_old(self.applied, age, some, &mut |b| {
                gone += b;
                true
            });
            self.share.dropped(gone);
        }
    }

    /// Drops what was not used for the longest time, if the stores of this instance hold too much (E-4).
    fn make_room(&mut self) {
        let order = *self.orders.borrow_and_update();
        let memory = self.cx.memory.clone();
        // While others are being loaded, what is dropped could come back as it was before.
        let loading = self.preload.is_some() && !self.cx.world.has(Bug::DropWhileLoading);
        if loading || memory.held() <= memory.budget() {
            return;
        }
        let age = memory.tick().saturating_sub(order.until);
        let age = age.min(OLDEST.into()) as u16;
        for s in self.processor.stores() {
            if memory.held() <= order.goal {
                break;
            }
            // Others want to run too. The next order comes soon.
            let most = (s.len() / 4).max(1 << 18);
            let share = &self.share;
            self.complete &= !s.drop_old(self.applied, age, most, &mut |bytes| {
                share.dropped(bytes);
                memory.held() > order.goal
            });
        }
        self.count_memory();
    }

    /// Whatever is not in memory yet will be loaded when it is needed.
    fn stop_loading(&mut self) {
        tracing::info!(
            "{}: does not load more, because the memory is almost full",
            self.id
        );
        self.preload = None;
        self.complete = false;
    }

    /// Takes what the scan has read into memory.
    fn preloaded(&mut self, loaded: Loaded) -> Result<()> {
        let Some(preload) = &mut self.preload else {
            return Ok(());
        };
        match loaded {
            Loaded::Some(i, entries) => {
                preload.scanned += entries.len();
                let entries: Vec<_> = entries.iter().collect();
                let store = self.processor.stores()[i];
                if self.cx.world.has(Bug::LoadOver) {
                    for (key, value) in &entries {
                        let slot = store.want(key);
                        store.loaded(slot, Some(value))?;
                    }
                }
                if self.has_room && !self.share.has_room() {
                    preload.is_full();
                    self.has_room = false;
                }
                if self.has_room {
                    store.preload(&entries)?;
                }
                let count = entries.len() as u64;
                self.cx.stats.preloaded.fetch_add(count, Relaxed);
            }
            Loaded::End { whole } => {
                tracing::info!("{}: loaded in {:?}", self.id, preload.started.elapsed());
                self.complete = whole && self.has_room;
                self.preload = None;
            }
        }
        self.count_memory();
        Ok(())
    }

    /// How many records to process next.
    fn limit(&self) -> usize {
        // So that all tasks together do not get far over what may be unsaved.
        let part = self.cx.part_of_target(50) / self.each.max(1);
        let most = (part as usize).max(LEAST_SLICE);
        match &self.preload {
            _ if self.cx.world.has(Bug::WholeChunks) => usize::MAX,
            _ if self.retry => 1,
            _ if self.cx.memory.on_hold() => self.slice.min(self.turn).min(most),
            Some(preload) => preload.slice().unwrap_or(1).min(self.slice).min(most),
            None => self.slice.min(most),
        }
    }

    /// Writes the saved value of each key again whose last record was taken back (O-46).
    async fn repair(&mut self, own: &[bool]) -> Result<()> {
        if self.cx.world.has(Bug::ForgetRepair) {
            return Ok(());
        }
        self.output.slice.time = self.clock.now;
        let partitions = self.cx.partitions[&self.sources[0].topic];
        for sink in self.processor.repairs() {
            let topic = self.output.topic(sink).clone();
            if !own[sink] || self.cx.partitions[&*topic] != partitions {
                continue;
            }
            let (client, fetcher) = (&self.cx.client, &self.cx.fetcher);
            let keys = repair::taken_back(client, fetcher, &topic, self.id.partition).await?;
            if keys.is_empty() {
                continue;
            }
            tracing::info!("{}: repairs {} keys of {topic}", self.id, keys.len());
            self.set_complete();
            for key in &keys {
                self.processor.repair(sink, key, &mut self.output).await?;
            }
        }
        // Readers of committed records have never seen anything wrong, and must not see this either.
        let repairs = self.output.take_all();
        if !repairs.is_empty() {
            self.output.records = 0;
            let mut producer = self.exit.transaction().expect("no checkpoint is running");
            repairs.send(&mut producer).await?;
            producer.flush().await?;
            producer.abort().await?;
        }
        Ok(())
    }

    /// Sends results before the checkpoint that confirms them (O-41).
    async fn send_early(&mut self) -> Result<()> {
        let Some(mut producer) = self.exit.take() else {
            return Ok(());
        };
        let now = Instant::now();
        if self.early.tables.is_some_and(|at| at <= now)
            && self.processor.has_unsent_tables(&self.output)
        {
            self.processor.send_tables(&mut self.output, When::Early);
            self.early.tables = Some(now + self.cx.world.table_interval);
        }
        let mut early = false;
        if self.early.next <= now && self.output.has_early() {
            // If the broker is slow, the batches get bigger.
            early = producer.in_flight()? < EARLY_IN_FLIGHT;
            let tasks = self.cx.running.load(Relaxed).max(1);
            self.early.next = now + Duration::from_secs(1) * tasks / self.cx.world.early_requests;
        }
        let batches = match early {
            true => self.output.take_early(),
            false => self.output.take_full(),
        };
        if !batches.is_empty() {
            self.counts.waits_for(Activity::Output);
            batches
                .send_via(&mut producer, self.exit.independent().then_some(&self.exit))
                .await?;
        }
        Ok(())
    }

    /// Commits what has been processed.
    async fn finish(&mut self) -> Result<()> {
        self.counts.waits_for(Activity::Output);
        let done = match &mut self.checkpoint {
            None => None,
            some => Some(wait(some).await),
        };
        if let Some(done) = done {
            self.checkpoint_done(done)?;
        }
        // Without changes that are only in the log, the next start has less to do.
        if self.progressed || self.applied < self.epoch {
            self.start_checkpoint(true).await?;
        } else if self.exit.began() {
            self.exit.flush(true).await?;
            self.commit_time()?;
        }
        if self.checkpoint.is_some() {
            let done = wait(&mut self.checkpoint).await;
            self.checkpoint_done(done)?;
        }
        tracing::info!("{}: stopped at checkpoint {}", self.id, self.epoch);
        Ok(())
    }

    /// Processes the next slice of a chunk (A-51 in `docs/spec`).
    async fn process(&mut self, source: usize, fetched: Fetched) -> Result<()> {
        let started = Instant::now();
        let before = (self.waits.loaded(), self.counts.spent.state_time());
        self.limit_calls();
        let wall = self.cx.world.now();
        let end = self.clock.sources[source].end();
        let limit = self.limit();
        let batches = fetched.batches()?;
        let position = self.sources[source].position;
        let end_offset = &self.counts.sources[source].end;
        end_offset.fetch_max(fetched.end_offset, Relaxed);
        let mut buffers = std::mem::take(&mut self.buffers);
        buffers.resize_with(batches.len().max(buffers.len()), Vec::new);
        let mut records = Vec::with_capacity(batches.len());
        for (batch, buf) in batches.iter().zip(&mut buffers) {
            records.push(batch.records(buf)?);
        }
        if self.processor.needs_schemas(source) {
            self.counts.waits_for(Activity::State);
            let new = records.iter().flat_map(Clone::clone);
            let source = &mut self.sources[source];
            load_schemas(&self.cx, source, fetched.next_offset, new).await?;
        }
        // A batch may start before the position, if we continue in the middle of it.
        let (mut skip, mut count) = (0, 0);
        let mut time = 0;
        // Where the next slice starts, if there is one.
        let mut next = None;
        let mut group = SmallVec::<[RawRecord<'_>; GROUP]>::new();
        for r in records.iter().flat_map(Clone::clone) {
            let r = r?;
            if r.offset < position {
                skip += 1;
            } else if count == limit || r.offset >= end {
                next = Some(r.offset);
                break;
            } else {
                self.check_partition(source, &r)?;
                time = r.timestamp;
                group.push(r);
                if group.len() == GROUP {
                    self.processor.prefetch_all(source, &group)?;
                    group.clear();
                }
                count += 1;
            }
        }
        self.processor.prefetch_all(source, &group)?;
        drop(group);
        let records = (records.iter().flat_map(Clone::clone))
            .skip(skip)
            .take(count);
        self.output.slice = self.clock.slice(source, wall);
        let of = move |r| (source, r);
        self.run_slice::<_, false>(records, of, wall).await?;
        self.clock.finish(source, self.output.slice);
        self.buffers = buffers;
        self.sources[source].position = next.unwrap_or(fetched.next_offset);
        if count > 0 {
            self.counts.sources[source].time.store(time, Relaxed);
        }
        self.rest = next.map(|_| (source, fetched));
        let more = self.rest.is_some();
        if let Some(preload) = &mut self.preload {
            preload.processed(count, self.waits.loaded() - before.0);
        }
        let waited = self.counts.spent.state_time() - before.1;
        self.slice_done(source, count, started, waited, more).await
    }

    /// The same for several sources: the oldest record of all of them comes first (T-6).
    async fn process_merged(&mut self) -> Result<()> {
        let started = Instant::now();
        let before = (self.waits.loaded(), self.counts.spent.state_time());
        self.limit_calls();
        let wall = self.cx.world.now();
        let chunks: Vec<_> = self.sources.iter_mut().map(|s| s.chunk.take()).collect();
        let mut batches: Vec<Vec<Batch>> = Vec::with_capacity(chunks.len());
        for chunk in &chunks {
            batches.push(chunk.as_ref().map_or(Ok(Vec::new()), Fetched::batches)?);
        }
        let mut buffers = std::mem::take(&mut self.buffers);
        let n = batches.iter().map(Vec::len).sum::<usize>();
        buffers.resize_with(n.max(buffers.len()), Vec::new);
        let mut buffer = buffers.iter_mut();
        let mut heads = Vec::with_capacity(batches.len());
        for (i, batches) in batches.iter().enumerate() {
            if let Some(chunk) = &chunks[i] {
                let end = &self.counts.sources[i].end;
                end.fetch_max(chunk.end_offset, Relaxed);
            }
            let mut records = Vec::with_capacity(batches.len());
            for batch in batches {
                records.push(batch.records(buffer.next().expect("one for each batch"))?);
            }
            let position = self.sources[i].position;
            if let Some(chunk) = chunks[i]
                .as_ref()
                .filter(|_| self.processor.needs_schemas(i))
            {
                self.counts.waits_for(Activity::State);
                let new = records.iter().flat_map(Clone::clone);
                let source = &mut self.sources[i];
                load_schemas(&self.cx, source, chunk.next_offset, new).await?;
            }
            let new = move |r: &kafka_client::Result<RawRecord<'_>>| {
                r.as_ref().is_ok_and(|r| r.offset < position)
            };
            heads.push(records.into_iter().flatten().skip_while(new).peekable());
        }
        let limit = self.limit();
        let mut chosen: Vec<_> = self.sources.iter().map(|s| s.chosen).collect();
        let mut slice = Vec::new();
        // Which one is next stays as it is until its record is taken.
        let mut next: Vec<Option<(i64, RawRecord<'_>)>> = vec![None; heads.len()];
        let mut look = 0..heads.len();
        'slice: while slice.len() < limit {
            for i in look {
                next[i] = match heads[i].next_if(|r| r.is_err()) {
                    Some(Err(e)) => return Err(e.into()),
                    _ => heads[i].peek().map(|r| {
                        let r = *r.as_ref().expect("checked right before");
                        (self.processor.timestamp(i, &r), r)
                    }),
                };
                // Whether its next record is older than those of others is only known when it is here.
                let over = |f: &Fetched| f.next_offset < f.end_offset;
                if next[i].is_none() && chunks[i].as_ref().is_some_and(over) {
                    break 'slice;
                }
            }
            let oldest = (next.iter().enumerate())
                .filter_map(|(i, r)| r.map(|(time, r)| (time, self.first[i], chosen[i], i, r)))
                .min_by_key(|(time, first, chosen, ..)| (*time, !first, *chosen));
            let Some((.., i, r)) = oldest else {
                break;
            };
            if r.offset >= self.clock.sources[i].end() {
                break;
            }
            self.processor.prefetch(i, &r)?;
            self.check_partition(i, &r)?;
            slice.push((i, r));
            heads[i].next();
            self.chosen += 1;
            chosen[i] = self.chosen;
            look = i..i + 1;
        }
        let positions: Vec<_> = (heads.iter_mut().zip(&chunks).zip(&self.sources))
            .map(|((rest, chunk), s)| match (rest.peek(), chunk) {
                (Some(Ok(r)), _) => (r.offset, false),
                (Some(Err(_)), _) => (s.position, false),
                (None, Some(chunk)) => (chunk.next_offset, true),
                (None, None) => (s.position, true),
            })
            .collect();
        let records = slice.iter().map(|r| Ok(*r));
        self.run_slice::<_, true>(records, |r| r, wall).await?;
        let count = slice.len();
        for (i, r) in &slice {
            self.counts.sources[*i].time.store(r.timestamp, Relaxed);
        }
        drop(slice);
        self.buffers = buffers;
        let parts = self.sources.iter_mut().zip(chunks).zip(positions);
        for (((s, chunk), (position, over)), chosen) in parts.zip(chosen) {
            (s.position, s.chosen) = (position, chosen);
            match over {
                false => s.chunk = chunk,
                true => s.dry = chunk.map_or(s.dry, |c| c.next_offset >= c.end_offset),
            }
        }
        let more = self.sources.iter().any(|s| s.chunk.is_some());
        if let Some(preload) = &mut self.preload {
            preload.processed(count, self.waits.loaded() - before.0);
        }
        let waited = self.counts.spent.state_time() - before.1;
        self.slice_done(0, count, started, waited, more).await
    }

    /// All windows of a key share a lane: `without_window` can give them the same state (F-6).
    fn partition_key<'a>(&self, source: usize, key: &'a [u8]) -> &'a [u8] {
        &key[..key.len().saturating_sub(self.source_tails[source])]
    }

    /// Whether keys are where this application expects them (M-10).
    fn check_partition(&mut self, source: usize, r: &RawRecord<'_>) -> Result<()> {
        if self.unchecked[source] == 0 {
            return Ok(());
        }
        if self.unchecked[source] != usize::MAX {
            self.unchecked[source] -= 1;
        }
        let Some(key) = r.key else { return Ok(()) };
        let topic = &self.sources[source].topic;
        let key = self.partition_key(source, key);
        let p = partition_for(key, self.cx.partitions[topic] as usize) as i32;
        anyhow::ensure!(
            p == self.id.partition,
            "{topic} has a key in partition {} that belongs to partition {p}, so its records cannot meet those of other \
             topics. Its producer does not use the default partitioner of the Java client (murmur2). Change that, or use \
             `repartition` first",
            self.id.partition
        );
        Ok(())
    }

    fn set_complete(&mut self) {
        let complete = self.complete || self.cx.world.has(Bug::IgnoreMissing);
        self.processor.set_complete(complete);
    }

    /// Processes records that are prefetched.
    async fn run_slice<'a, R, const MERGED: bool>(
        &mut self,
        records: impl Iterator<Item = kafka_client::Result<R>>,
        of: impl Fn(R) -> (usize, RawRecord<'a>) + Copy,
        wall: i64,
    ) -> Result<()> {
        if self.complete {
            for s in self.processor.stores() {
                s.take_wanted();
            }
        } else {
            self.counts.waits_for(Activity::State);
            let parallel = self.cx.config.parallel_loads.max(1);
            let mut all = 0;
            for (store, id) in self.processor.stores().into_iter().zip(&self.store_ids) {
                all += self.db.load_wanted(*id, store, parallel).await?;
            }
            self.waits.add_loaded(all as usize);
        }
        self.set_complete();
        if !self.complete && self.processor.may_wait() {
            self.counts.waits_for(Activity::Calls);
            self.overlapping::<_, MERGED>(records, of, wall).await?;
        } else if self.processor.has_ticks() {
            self.records::<_, true, MERGED>(records, of, wall).await?;
        } else {
            self.records::<_, false, MERGED>(records, of, wall).await?;
        }
        if !self.cx.world.has(Bug::OpenCalls) {
            self.calls().await?;
        }
        Ok(())
    }

    /// `more` says that there are records which could be processed right away.
    async fn slice_done(
        &mut self,
        source: usize,
        count: usize,
        started: Instant,
        waited: Duration,
        more: bool,
    ) -> Result<()> {
        if !self.warned && blocks(started.elapsed().saturating_sub(waited), count) {
            self.warned = true;
            tracing::warn!(
                "{}: processing took {:?} per record of {:?}, including time awaiting user futures",
                self.id,
                started.elapsed().saturating_sub(waited) / count as u32,
                self.sources[source].topic
            );
        }
        self.cx.world.work(count).await;
        let before = self.clock.now;
        for (i, s) in self.sources.iter().enumerate() {
            self.clock.reached(i, s.position);
        }
        let since = self.counts.spent.state_time();
        self.observe();
        self.unfinished.extend(self.processor.woken());
        // A pending end mark can require time ticks. On retry save the new work with
        // the input before running any optional continuation (A-51, T-17).
        let ticks = self
            .between_slices(before, !self.retry || count == 0)
            .await?;
        let waited = waited + self.counts.spent.state_time() - since;
        self.slice = match self.processor.calls() {
            None => next_slice(self.slice, count, started.elapsed().saturating_sub(waited)),
            Some(c) => slice_with_calls(self.slice, count, started.elapsed(), c.parallel()),
        };
        // Transaction markers alone are no reason for a checkpoint. In a chain of sub-topologies they
        // would keep each other busy forever.
        self.progressed |= count > 0;
        self.cx.stats.processed(count as u64, started.elapsed());
        self.counts.input.fetch_add(count as u64, Relaxed);
        self.count_positions();
        let before = self.share.how_much_is_unsaved();
        self.count_memory();
        let grown = self.share.how_much_is_unsaved().saturating_sub(before);
        if let Some(each) = grown.checked_div(count as u64).filter(|e| *e > 0) {
            self.each = each;
        }
        // They are for the next slice. But all tasks together can have a lot of them.
        let size: usize = self.buffers.iter().map(Vec::capacity).sum();
        if size as u64 > self.cx.part_of_target(16) {
            self.buffers = Vec::new();
        }
        self.spend(count, ticks);
        self.count_late();
        self.set_backlog(more);
        pass_turn().await;
        Ok(())
    }

    /// Tells the scheduler how much there is to do. What fits into a slice does not take long.
    fn set_backlog(&self, more: bool) {
        let behind = |(i, s): (usize, &Source)| {
            let end = self.counts.sources[i].end.load(Relaxed);
            end.saturating_sub(s.position).max(0) as u64
        };
        let behind: u64 = self.sources.iter().enumerate().map(behind).sum();
        let is_little = !more && behind <= self.slice as u64;
        self.backlog.set(if is_little { 0 } else { behind.max(1) });
    }

    /// A turn without input (E-7).
    async fn idle_ticks(&mut self, before: i64) -> Result<()> {
        let work = self.between_slices(before, true).await?;
        self.spent_idle(work);
        Ok(())
    }

    fn spent_idle(&mut self, work: usize) {
        if work > 0 {
            self.count_memory();
            self.spend(0, work);
            self.count_late();
        }
    }

    /// One round, whether time has advanced, a tick has work left, or both.
    async fn between_slices(&mut self, before: i64, resume: bool) -> Result<usize> {
        if self.clock.now != before {
            #[cfg(feature = "simulation")]
            if self.cx.world.observe_checkpoint.is_some() {
                self.advances.push((self.clock.now, None));
            }
            if !self.processor.has_ticks() || self.cx.world.has(Bug::ForgetIdleTick) {
                return Ok(0);
            }
        } else if !resume || self.unfinished.is_empty() {
            return Ok(0);
        }
        self.output.slice.time = self.clock.now;
        let work = self.ticks(before, resume).await?;
        self.unfinished.extend(self.processor.woken());
        Ok(work)
    }

    /// On retry each restored queue must fit alone, not together with the others (T-17).
    async fn save_startup(&mut self) -> Result<()> {
        if self.progressed {
            self.count_late();
            self.start_checkpoint(false).await?;
            let done = wait(&mut self.checkpoint).await;
            self.checkpoint_done(done)?;
            if !self.may_checkpoint() {
                let epoch = wait(&mut self.flush).await?;
                self.flushed(epoch);
            }
        }
        Ok(())
    }

    async fn ticks(&mut self, before: i64, resume: bool) -> Result<usize> {
        let (mut start, mut work) = (0, 0);
        while let Some(i) = self
            .processor
            .next_tick(start, before, self.output.slice.time, |i| {
                resume && self.unfinished.contains(&i)
            })
        {
            if start == 0 {
                // What came before the tick has to be finished first.
                self.calls().await?;
                self.limit_calls();
            }
            work = work.max(self.tick(i, !self.retry).await?);
            start = i + 1;
        }
        Ok(work)
    }

    /// Runs a tick once. If there is more to do, it is remembered.
    async fn tick(&mut self, i: usize, adapt: bool) -> Result<usize> {
        let started = (adapt && self.processor.wakes(i)).then(Instant::now);
        let partitions = self.cx.partitions[&self.sources[0].topic];
        self.set_complete();
        self.counts.waits_for(Activity::Calls);
        let Ticked {
            changed,
            again,
            counts,
        } = self
            .processor
            .tick(i, partitions, self.wake_round, &mut self.output)
            .await?;
        let was_open = match again {
            true => !self.unfinished.insert(i),
            false => self.unfinished.remove(&i),
        };
        // Otherwise it would be called once more after a restart.
        self.progressed |= changed || counts && was_open && !again;
        self.cx.stats.ticks.fetch_add(counts.into(), Relaxed);
        // The steps behind it have to see everything before their own time goes on.
        self.calls().await?;
        // Only a periodic processor has no batch limit (E-7).
        Ok(if self.processor.wakes(i) {
            let budget = self.wake_round;
            if let Some(started) = started
                && again
            {
                self.wake_round =
                    next_slice(budget, budget, started.elapsed()).min(self.cx.world.round);
            }
            budget
        } else if counts {
            TURN
        } else {
            self.cx.world.round
        })
    }

    /// With records, count the slice as usual. A slice of just transaction markers is like no input.
    fn spend(&mut self, records: usize, ticks: usize) {
        let count = if records == 0 && ticks > 0 && self.cx.memory.on_hold() {
            ticks
        } else {
            records
        };
        self.turn = self.turn.saturating_sub(count);
        if self.turn == 0 {
            self.turn = TURN;
            self.next_turn = Instant::now() + self.cx.memory.pause();
        }
    }

    /// Calls that begin from here on may take so long.
    fn limit_calls(&mut self) {
        let total = self.cx.config.call_timeout;
        if let Some(calls) = self.processor.calls() {
            calls.limits = Limits {
                until: Instant::now() + total,
                attempt: total / 3,
            };
        }
    }

    /// Waits for all open calls and goes on with their results (A-52).
    async fn calls(&mut self) -> Result<()> {
        if self.processor.calls().is_none_or(|c| c.is_empty()) {
            return Ok(());
        }
        self.set_complete();
        let mut stop = self.stop.clone();
        let mut too_late = std::pin::pin!(async {
            stopped(&mut stop).await;
            tokio::time::sleep(CALLS_AFTER_STOP).await;
        });
        loop {
            self.counts.waits_for(Activity::Calls);
            let answered = tokio::select! {
                biased;
                a = std::future::poll_fn(|cx| match self.processor.calls() {
                    Some(calls) => calls.poll_next(cx),
                    None => Poll::Ready(None),
                }) => a,
                // Whoever has the task next begins again after the last checkpoint.
                () = &mut too_late => bail!("asked to stop, and calls of map_async are still open"),
            };
            let Some(answered) = answered else {
                return Ok(());
            };
            self.processor.finish(answered, &mut self.output).await?;
        }
    }

    /// Select once per slice. The usual loop does not check schedules or decode twice.
    async fn records<'a, R, const TICKS: bool, const MERGED: bool>(
        &mut self,
        records: impl Iterator<Item = kafka_client::Result<R>>,
        of: impl Fn(R) -> (usize, RawRecord<'a>),
        wall: i64,
    ) -> Result<()> {
        for r in records {
            let (source, r) = of(r?);
            if MERGED {
                self.output.slice = self.clock.slice(source, wall);
            }
            if TICKS {
                let before = self.output.slice.time;
                self.processor.advance_record(source, &r, &mut self.output);
                if before != self.output.slice.time {
                    self.ticks(before, false).await?;
                }
            }
            if self.processor.process(source, &r, &mut self.output)? {
                self.counts.waits_for(Activity::Calls);
                (self.processor.settle(source, &r, &mut self.output)).await?;
            }
            if self.output.has_much() {
                self.output.leave().await;
            }
            self.observe_record(source, &r);
            if MERGED {
                self.clock.finish(source, self.output.slice);
                self.sources[source].position = r.offset + 1;
            }
        }
        Ok(())
    }

    /// The same if some of the state is not in memory: while a function waits for it, those for other keys go on (F-6).
    async fn overlapping<'a, R, const MERGED: bool>(
        &mut self,
        records: impl Iterator<Item = kafka_client::Result<R>>,
        of: impl Fn(R) -> (usize, RawRecord<'a>),
        wall: i64,
    ) -> Result<()> {
        let most = self.cx.config.parallel_loads.max(1);
        for r in records {
            let (source, r) = of(r?);
            if MERGED {
                self.output.slice = self.clock.slice(source, wall);
            }
            let before = self.output.slice.time;
            self.processor.note_time(source, &r, &mut self.output);
            let now = self.output.slice.time;
            if before != now && self.processor.due(0, before, now).is_some() {
                while self.next_done(true).await? {}
                self.ticks(before, false).await?;
            }
            let key = r.key.map(|k| self.partition_key(source, k));
            while !self.processor.has_room(key, most) {
                self.next_done(true).await?;
            }
            self.processor.start(source, &r, key, &self.output);
            // It runs until it has to wait.
            while self.next_done(false).await? {}
            self.observe_record(source, &r);
            if MERGED {
                self.clock.finish(source, self.output.slice);
                self.sources[source].position = r.offset + 1;
            }
        }
        while self.next_done(true).await? {}
        Ok(())
    }

    /// Goes on with functions that have waited, until the first one of them is done, or until all of them wait again. Returns
    /// false if none is done.
    async fn next_done(&mut self, wait: bool) -> Result<bool> {
        let next =
            std::future::poll_fn(|cx| match self.processor.poll_next(cx, &mut self.output) {
                Poll::Pending if !wait => Poll::Ready(None),
                done => done,
            });
        let done = next.await.transpose()?.is_some();
        if done && self.output.has_much() {
            self.output.leave().await;
        }
        Ok(done)
    }

    /// For simulations.
    fn observe_record(&mut self, source: usize, r: &RawRecord<'_>) {
        let _ = (source, r);
        #[cfg(feature = "simulation")]
        if self.cx.world.observe_checkpoint.is_some() {
            // Those of tables are not in any stream.
            let key = r.key.filter(|_| !self.first[source]);
            let record = key.map(|k| (k.to_vec(), r.value.map(<[u8]>::to_vec)));
            self.advances.push((self.output.slice.time, record));
        }
        #[cfg(feature = "simulation")]
        if let Some(observe) = &self.cx.world.observe_time {
            for (i, s) in self.sources.iter().enumerate() {
                let pos = if i == source { r.offset } else { s.position };
                observe(&s.topic, self.id.partition, pos, self.output.slice.time);
            }
        }
    }

    fn count_positions(&self) {
        for (s, counts) in self.sources.iter().zip(&self.counts.sources) {
            counts.position.store(s.position, Relaxed);
        }
    }

    fn count_late(&mut self) {
        let failed = std::mem::take(&mut self.output.failed);
        if failed > 0 {
            self.cx.stats.failed.fetch_add(failed, Relaxed);
        }
        let late = std::mem::take(&mut self.output.late);
        let corrections = std::mem::take(&mut self.output.corrections);
        if late + corrections > 0 {
            self.cx.stats.late.fetch_add(late, Relaxed);
            let all = &self.cx.stats.corrections;
            all.fetch_add(corrections, Relaxed);
        }
    }

    fn observe(&self) {
        #[cfg(feature = "simulation")]
        if let Some(observe) = &self.cx.world.observe_time {
            for s in &self.sources {
                observe(&s.topic, self.id.partition, s.position, self.clock.now);
            }
        }
    }

    fn offsets(&mut self, producer: &Producer) -> Offsets {
        let _ = producer;
        #[cfg(feature = "simulation")]
        if let Some(observe) = &self.cx.world.observe_checkpoint {
            observe(
                producer.identity(),
                self.id.partition,
                &self.sources[0].topic,
                std::mem::take(&mut self.advances),
            );
        }
        let time = self.clock.now;
        let sent = self.processor.sent_time(time).max(0);
        self.sent_time = sent;
        let ids = self.processor.tick_ids();
        let unfinished = self.unfinished.iter().filter_map(|i| ids[*i]);
        let unfinished: Vec<_> = match self.cx.world.has(Bug::ForgetUnfinished) {
            true => Vec::new(),
            false => unfinished.collect(),
        };
        let positions = self
            .sources
            .iter()
            .zip(&self.clock.sources)
            .map(|(s, at)| {
                let saved = Saved {
                    epoch: self.epoch,
                    time,
                    source: at.time,
                    sent,
                    places: Vec::new(),
                    unfinished: unfinished.clone(),
                };
                (s.topic.clone(), s.position, saved)
            })
            .collect();
        Offsets {
            positions,
            time,
            id: self.id.clone(),
            group: self.cx.app_id.clone(),
        }
    }

    /// The same checkpoint number: no changes have to be saved (T-5).
    fn commit_time(&mut self) -> Result<()> {
        anyhow::ensure!(
            !self.progressed,
            "cannot commit time alone after processing or a tick effect"
        );
        let committing = self.exit.checkpoint(&self.waits)?;
        let offsets = self.offsets(&committing.producer);
        self.last_commit = Instant::now();
        let places = self.named();
        self.checkpoint = Some(tokio::spawn(async move {
            offsets.commit(committing, &places).await?;
            Ok((offsets.time, None))
        }));
        Ok(())
    }

    /// The places that the next commit still has to name.
    fn named(&self) -> Vec<Place> {
        self.places.iter().map(|(_, p)| p.clone()).collect()
    }

    fn may_checkpoint(&self) -> bool {
        self.checkpoint.is_none() && self.places.len() < MAX_PLACES
    }

    /// Whether it is time to get what is in the log into the files of the database.
    fn should_flush(&self) -> bool {
        let is_due = self.next_flush <= Instant::now()
            || self.places.len() >= MANY_PLACES
            || self.logged as u64 > (self.cx.file_bytes() * 8).clamp(LEAST_LOGGED, MAX_LOGGED);
        is_due && !self.places.is_empty() && self.flush.is_none()
    }

    /// Checkpoints go on in the meantime.
    fn start_flush(&mut self) {
        self.next_flush = Instant::now() + self.cx.world.files.flush_every;
        self.logged = 0;
        let db = self.db.clone();
        self.flush = Some(tokio::spawn(async move { db.flush().await }));
    }

    /// Everything up to this checkpoint is in files (C-17).
    fn flushed(&mut self, epoch: u64) {
        self.flush = None;
        self.places.retain(|(e, _)| *e > epoch);
    }

    /// `last` also brings the actual keys of the database up to date.
    async fn start_checkpoint(&mut self, last: bool) -> Result<()> {
        self.waits.check()?;
        let started = Instant::now();
        if !self.cx.world.has(Bug::ForgetUnsent) {
            self.processor.send_tables(&mut self.output, When::Early);
        }
        self.processor.send_tables(&mut self.output, When::Late);
        if self.exit.independent() {
            let ordinary = self.output.take_early();
            if !ordinary.is_empty() {
                self.exit.send(ordinary).await?;
            }
            // No offset or state can commit before the corresponding results are acknowledged.
            self.exit.flush(last).await?;
        }
        let mut committing = self.exit.checkpoint(&self.waits)?;
        self.epoch += 1;
        let epoch = self.epoch;
        let mut changes = Changes::default();
        for (store, id) in self.processor.stores().into_iter().zip(&self.store_ids) {
            store.collect_changes(epoch, *id, &mut changes);
        }
        self.unapplied_bytes += changes.bytes();
        self.logged += changes.bytes();
        self.saving = changes.bytes() as u64;
        let every = self.cx.config.apply_every.max(1);
        let apply = last
            || epoch.is_multiple_of(every)
            || self.unapplied_bytes as u64
                > self.cx.file_bytes().clamp(LEAST_UNAPPLIED, MAX_UNAPPLIED)
            || self.should_flush()
            || self.cx.memory.is_tight();
        let all = apply.then(|| {
            self.unapplied_bytes = 0;
            let mut all = Changes::default();
            for (store, id) in self.processor.stores().into_iter().zip(&self.store_ids) {
                store.collect_unapplied(*id, &mut all);
            }
            // Now no list has places of entries in it.
            self.processor.stores().into_iter().for_each(|s| s.shrink());
            all.freeze()
        });
        if apply && self.cx.world.has(Bug::EvictEarly) {
            for store in self.processor.stores() {
                self.complete &= !store.drop_old(u64::MAX, 0, usize::MAX, &mut |_| true);
            }
        }
        let changes = changes.freeze();
        let batches = self.output.take_all();
        let sending = std::mem::take(&mut self.output.sending);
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
        self.counts.output.fetch_add(output, Relaxed);
        stats.changed_keys.fetch_add(changes.len() as u64, Relaxed);
        let applied = all.as_ref().map_or(0, |a| a.len());
        stats.applied_keys.fetch_add(applied as u64, Relaxed);
        stats.processed(0, started.elapsed());

        self.last_commit = started;
        let offsets = self.offsets(&committing.producer);
        let db = self.db.clone();
        let commit_first = self.cx.world.has(Bug::CommitBeforeStage);
        let mut places = self.named();
        // Later, somebody could have deleted the object already.
        let latest = started + self.cx.keep_wal() / 2;
        // The snapshot includes every tick up to this point. Later effects belong to the next
        // snapshot, even while this one is in flight. Any failure discards the entire task.
        self.progressed = false;
        let meters = self.cx.meters.clone();
        // Processing continues in the meantime.
        self.checkpoint = Some(tokio::spawn(async move {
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
                batches.send(&mut committing.producer).await?;
                Ok(committing.producer.flush().await?)
            };
            let stage = async {
                let r = db.stage(epoch, &changes, &outbox).await;
                stats.stage.record(started.elapsed());
                meters.log.record(started.elapsed().as_secs_f64(), &[]);
                r
            };
            let ((), place) = tokio::try_join!(send, stage)?;
            places.push(place.clone());
            if sink_first {
                dispatch()?;
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            failpoint("staged");
            anyhow::ensure!(Instant::now() < latest, "the checkpoint has taken too long");
            if commit_first {
                // As if nobody had waited for the object.
                places = vec!["0-0.0.0".parse()?];
            }
            offsets.commit(committing, &places).await?;
            sending.arrived();
            if !sink_first {
                dispatch()?;
            }
            failpoint("committed");
            stats.checkpoint.record(started.elapsed());
            meters
                .checkpoint
                .record(started.elapsed().as_secs_f64(), &[]);
            if let Some(all) = &all {
                db.apply(epoch, all).await?;
                failpoint("applied");
            }
            Ok((offsets.time, Some((place, all.is_some()))))
        }));
        Ok(())
    }

    fn checkpoint_done(&mut self, done: CheckpointDone) -> Result<()> {
        let (time, done) = done?;
        self.committed_time = time;
        self.cx
            .stats
            .times
            .lock()
            .insert(self.id.clone(), Timestamp::from_millis(time));
        self.checkpoint = None;
        self.saving = 0;
        self.count_memory();
        let Some((place, applied)) = done else {
            return Ok(());
        };
        self.places.push((self.epoch, place));
        self.got_on.store(true, Relaxed);
        self.retry = false;
        if applied {
            self.applied = self.epoch;
            if self.should_flush() {
                self.start_flush();
            }
            if self.cx.world.has(Bug::ForgetPlaces) {
                self.places.clear();
            }
            // More can be dropped than before.
            self.make_room();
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

/// How many records to take if there are calls for them, `parallel` at once. At the end of a slice, some places are
/// empty while the last calls are open. So there should be several rounds, unless that takes too long.
fn slice_with_calls(slice: usize, count: usize, took: Duration, parallel: usize) -> usize {
    if count == 0 {
        return slice;
    }
    let round = took / count.div_ceil(parallel) as u32;
    let least = match round * 4 <= CALL_ROUNDS {
        true => parallel.saturating_mul(4),
        false => parallel,
    };
    next_slice(slice, count, took).max(least)
}

/// Whether functions hold a thread for too long (P-8). Slices get shorter for slow ones, but not less than a record.
fn blocks(took: Duration, records: usize) -> bool {
    records > 0 && took / records as u32 >= SLICE
}

/// Gets the schemas that these records have and that nobody has asked for yet. Records of a chunk come here with each of its
/// slices, and are only looked at once.
async fn load_schemas(
    cx: &Shared,
    source: &mut Source,
    end: i64,
    records: impl Iterator<Item = kafka_client::Result<RawRecord<'_>>>,
) -> Result<()> {
    if source.schemas_to >= end {
        return Ok(());
    }
    let mut ids = BTreeSet::new();
    for r in records {
        let r = r?;
        if r.offset < source.position {
            continue;
        }
        let header = r.headers.get(VALUE_HEADER);
        ids.extend(r.value.and_then(|v| Some(wire::find(header, v)?.0)));
    }
    cx.schemas.load(&source.topic, ids, cx.world.bug).await?;
    source.schemas_to = end;
    Ok(())
}

/// If something has to be sent again. Never, if there is nothing to wait for.
async fn step(exit: &Exit) -> Result<()> {
    match exit.take().filter(|p| p.is_waiting()) {
        Some(mut producer) => Ok(producer.step().await?),
        None => std::future::pending().await,
    }
}

struct Offsets {
    group: String,
    id: TaskId,
    time: i64,
    positions: Vec<(String, i64, Saved)>,
}

impl Offsets {
    async fn commit(&self, committing: Committing, places: &[Place]) -> Result<()> {
        let positions = self.positions.iter().map(|(topic, offset, saved)| {
            let places = places.to_vec();
            let unfinished = saved.unfinished.clone();
            let saved = Saved {
                places,
                unfinished,
                ..*saved
            };
            (topic.clone(), *offset, metadata(&saved, &self.id.sub))
        });
        committing
            .commit(Snapshot {
                group: self.group.clone(),
                partition: self.id.partition,
                positions: positions.collect(),
            })
            .await
    }
}

#[derive(Default)]
pub(crate) struct Checkpoint {
    pub epoch: u64,
    time: i64,
    sent: i64,
    sources: BTreeMap<String, i64>,
    pub places: Vec<Place>,
    /// Ticks that have more to do.
    unfinished: Vec<u32>,
}

/// A source that was absent for a while may have an older checkpoint or none.
pub(crate) fn last_checkpoint(
    sub: &str,
    committed: &BTreeMap<(String, i32), CommittedOffset>,
) -> Result<Checkpoint> {
    let mut last = Checkpoint::default();
    let mut newest = (0, 0);
    for ((topic, p), c) in committed {
        let saved = parse(sub, topic, *p, &c.metadata)?;
        if (saved.epoch, saved.time) >= newest {
            newest = (saved.epoch, saved.time);
            (last.epoch, last.places, last.unfinished) =
                (saved.epoch, saved.places, saved.unfinished);
        }
        last.time = last.time.max(saved.time);
        last.sent = last.sent.max(saved.sent);
        last.sources.insert(topic.clone(), saved.source);
    }
    Ok(last)
}

/// For an ordinary checkpoint also where its changes are, and whether the database has them too.
type CheckpointDone = Result<(i64, Option<(Place, bool)>)>;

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

/// Waits until it is known which record comes next: each source has a chunk, or there is nothing at its position. At least
/// one of them has a chunk.
async fn chunks(sources: &mut [Source]) -> kafka_client::Result<()> {
    loop {
        for s in sources.iter_mut().filter(|s| s.chunk.is_none()) {
            if let Some(fetched) = s.stream.try_recv() {
                s.chunk = Some(fetched?);
            } else if !s.dry {
                match s.stream.recv_now(s.position).await {
                    Some(fetched) => s.chunk = Some(fetched?),
                    None => s.dry = true,
                }
            }
        }
        if sources.iter().any(|s| s.chunk.is_some()) {
            return Ok(());
        }
        let streams = sources.iter_mut().map(|s| Box::pin(s.stream.recv()));
        let (fetched, i, _) = futures::future::select_all(streams).await;
        sources[i].chunk = Some(fetched?);
    }
}

/// The rest of the last chunk, or a new one.
/// `None` if the sources themselves have the chunks.
async fn next(
    rest: &mut Option<(usize, Fetched)>,
    sources: &mut [Source],
    merged: bool,
) -> kafka_client::Result<Option<(usize, Fetched)>> {
    if merged {
        chunks(sources).await?;
        return Ok(None);
    }
    if let Some(next) = rest.take() {
        return Ok(Some(next));
    }
    let streams = sources.iter_mut().map(|s| Box::pin(s.stream.recv()));
    let (fetched, index, _) = futures::future::select_all(streams).await;
    Ok(Some((index, fetched?)))
}

pub(crate) async fn stopped(stop: &mut watch::Receiver<bool>) {
    // An error means that the sender is gone, which is a stop as well.
    let _ = stop.wait_for(|s| *s).await;
}

/// Sending may have observed an empty slot before the task collected the checkpoint.
pub(crate) async fn checkpoint_error<T>(
    e: crate::Error,
    checkpoint: &mut Option<JoinHandle<Result<T>>>,
) -> crate::Error {
    if e.is::<CheckpointFailed>()
        && checkpoint.is_some()
        && let Err(cause) = wait(checkpoint).await
    {
        return cause.context(e);
    }
    e
}

async fn wait<T>(job: &mut Option<JoinHandle<Result<T>>>) -> Result<T> {
    match job {
        None => std::future::pending().await,
        Some(handle) => match handle.await {
            Ok(r) => r,
            Err(e) => Err(e).context("checkpoint"),
        },
    }
}

/// Ends the process at a named point, for crash tests: `KSTREAMS_CRASH=staged:20` crashes when the
/// point is reached for the 20th time.
fn failpoint(name: &str) {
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
/// If a task fails again and again without a checkpoint in between.
pub(crate) const LONGEST_DELAY: Duration = Duration::from_secs(10);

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
        assert_eq!(last_checkpoint("in", &offsets(&[])).unwrap().epoch, 0);
        // More than one topic, so that a hash map has many orders.
        let old: Vec<_> = (0..20)
            .map(|i| (format!("t{i}"), format!("t2:{i}:0:0:0 in")))
            .collect();
        let old: Vec<_> = old.iter().map(|(t, m)| (&t[..], &m[..])).collect();
        for _ in 0..20 {
            assert_eq!(last_checkpoint("in", &offsets(&old)).unwrap().epoch, 19);
        }
        let read = |metadata: &str| {
            let saved = parse("in", "in", 0, metadata).unwrap();
            (saved.epoch, saved.time, saved.source, saved.sent)
        };
        let saved = Saved {
            epoch: 19,
            time: 4,
            source: 7,
            sent: 3,
            places: Vec::new(),
            unfinished: Vec::new(),
        };
        assert_eq!(metadata(&saved, "in"), "t2:19:4:7:3 in");
        let open = Saved {
            unfinished: vec![0xab, 1],
            ..saved.clone()
        };
        let open = metadata(&open, "in");
        assert_eq!(open, "t2:19:4:7:3::ab,1 in");
        assert_eq!(parse("in", "in", 0, &open).unwrap().unfinished, [0xab, 1]);
        assert_eq!(read("t2:19:4:7:3 in"), (19, 4, 7, 3));
        let places = ["00ab-3.0.1f", "00ab-4.10.5"].map(|p| p.parse().unwrap());
        let places = places.to_vec();
        let unfinished = vec![2];
        let with = metadata(
            &Saved {
                places,
                ..saved.clone()
            },
            "the sub",
        );
        assert_eq!(with, "t2:19:4:7:3:00ab,3.0.1f,4.10.5 the sub");
        let c = last_checkpoint("the sub", &offsets(&[("a", &with)])).unwrap();
        assert_eq!((c.places.len(), c.unfinished.len()), (2, 0));
        let both = Saved {
            places: c.places,
            unfinished,
            ..saved
        };
        let both = metadata(&both, "the sub");
        assert_eq!(both, "t2:19:4:7:3:00ab,3.0.1f,4.10.5:2 the sub");
        let c = last_checkpoint("the sub", &offsets(&[("a", &both)])).unwrap();
        assert_eq!((c.places.len(), c.unfinished), (2, vec![2]));
        assert_eq!(c.places[1].to_string(), "00ab-4.10.5");
    }

    #[test]
    fn restores_time_with_the_position_of_each_source() {
        let saved = offsets(&[
            ("a", "t2:5:90:120:90 a"),
            ("b", "t2:4:60:60:60 a"),
            ("c", "t2:2:0:0:0 a"),
        ]);
        let c = last_checkpoint("a", &saved).unwrap();
        assert_eq!((c.epoch, c.time), (5, 90));
        assert_eq!(c.sources["a"], 120);
        assert_eq!(c.sources["b"], 60);
        assert_eq!(c.sources["c"], 0);
        for wrong in [
            "t2:1:0:-1:0 a",
            "t2:4:3:3 a",
            "t2:4:3:3:4 a",
            "t2:4:3:3:3:3 a",
            "t1:4:3:3:3 a",
            "t2:1:2:3 a",
            "t2:0:1:1:1 b",
        ] {
            assert!(last_checkpoint("a", &offsets(&[("a", wrong)])).is_err());
        }
    }

    #[test]
    fn slices_have_several_rounds_of_calls() {
        let ms = Duration::from_millis;
        // The calls take 100 ms, and 50 are open at once.
        let mut slice = FIRST_SLICE;
        for _ in 0..5 {
            slice = slice_with_calls(slice, slice, ms(100) * slice.div_ceil(50) as u32, 50);
        }
        assert_eq!(slice, 200);
        // They take 2 s. One round is enough.
        for _ in 0..5 {
            slice = slice_with_calls(slice, slice, ms(2000) * slice.div_ceil(50) as u32, 50);
        }
        assert_eq!(slice, 50);
        // They take 1 ms, so there can be many rounds.
        for _ in 0..5 {
            slice = slice_with_calls(slice, slice, ms(1) * slice.div_ceil(50) as u32, 50);
        }
        assert!((4000..6000).contains(&slice), "{slice}");
        assert_eq!(slice_with_calls(64, 0, ms(0), 50), 64);
    }

    #[test]
    fn only_slow_functions_block() {
        let ms = Duration::from_millis;
        // A slice with fast records takes as long as one slow record.
        assert!(!blocks(ms(100), 1000));
        assert!(!blocks(ms(300), 4));
        assert!(blocks(ms(300), 1));
        assert!(!blocks(ms(300), 0));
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
