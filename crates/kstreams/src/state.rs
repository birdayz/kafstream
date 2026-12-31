//! The database of a task, and how it stays in step with Kafka.
//!
//! A checkpoint has two steps:
//!
//! 1. `TaskDb::stage` hands all changes to the log of the instance, which says where they are (`wal.rs`).
//! 2. The Kafka transaction commits output, input offsets, the number of the checkpoint, and that place.
//!
//! Every few checkpoints, `TaskDb::apply` gives the changes to SlateDB. A key that changed in each checkpoint is
//! written only once then. From time to time, `TaskDb::flush` waits until they are in a file, and after that no commit names
//! their places any more.
//!
//! After a crash, SlateDB gets the changes that it does not have in a file from the places that Kafka has committed
//! (`replay.rs`). So the database only ever contains committed state, also for a [`Reader`].

use std::collections::BTreeMap;
use std::ops::{Bound, Range};
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::time::Duration;

use anyhow::{Context, bail};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use chrono::{DateTime, TimeDelta, Utc};
use futures::{StreamExt, TryStreamExt};
use kafka_client::Client;
use parking_lot::Mutex;
use slatedb::IterationOrder;
use slatedb::config::{
    CloseOptions, CompactorOptions, DbReaderOptions, FlushOptions, FlushType,
    GarbageCollectorDirectoryOptions, GarbageCollectorOptions, ScanOptions, Settings,
};
use slatedb::db_cache::DbCache;
use slatedb::manifest::VersionedManifest;
use slatedb::object_store::ObjectStore;
use slatedb::{
    BlockCachePolicy, CacheTarget, CompactorBuilder, Db, DbIterator, DbReader, DbReaderMode,
    WriteBatch,
};
use slatedb_common::clock::{SystemClock, SystemClockTicker};
use tokio::runtime::Handle;
use tokio::time::Instant;

use crate::activity::Activity;
use crate::layout::{Layout, SubInfo};
use crate::registry::{OpenStores, Registry};
use crate::replay::{Claim, Committed, Outside, Recovered, Replay};
use crate::sink::Pending;
use crate::store::{KeyRange, Needed, StateStore};
use crate::task::{Checkpoint, last_checkpoint};
use crate::telemetry::TaskStats;
use crate::topology::StoreInfo;
use crate::wal::{Entry, Place, Wal};
use crate::world::World;
use crate::{Codec, Error, Result, Value};

/// First byte of every key: 0 for the runtime, then one number per store.
const META: u8 = 0;
pub(crate) const FIRST_STORE: u8 = 1;

/// The last checkpoint whose changes are in here.
pub(crate) const APPLIED: &[u8] = &[META, b'a'];
const OUTBOX: &[u8] = &[META, b'q'];
const STORES: &[u8] = &[META, b's'];
const SINKS: &[u8] = &[META, b'k'];
/// A batch for a sink is in so many bytes per key.
const OUTPUT_CHUNK: usize = 1 << 20;

fn outbox_key(epoch: u64, name: &str, chunk: usize) -> Bytes {
    let mut key = BytesMut::from(OUTBOX);
    key.put_u64(epoch);
    key.put_slice(name.as_bytes());
    key.put_u8(0);
    key.put_u32(chunk as u32);
    key.freeze()
}

fn outbox_parts(mut key: &[u8]) -> Result<(u64, &str, u32)> {
    key.advance(OUTBOX.len());
    let epoch = key.try_get_u64()?;
    let name = key
        .iter()
        .position(|b| *b == 0)
        .context("invalid outbox key")?;
    let (name, rest) = key.split_at(name);
    let chunk = u32::from_be_bytes(rest[1..].try_into()?);
    Ok((epoch, str::from_utf8(name)?, chunk))
}

/// Batches for sinks as they are in the database, by the names of the sinks.
pub(crate) fn output_entries(
    epoch: u64,
    output: &[(Arc<str>, Bytes)],
) -> impl Iterator<Item = (Bytes, Bytes)> {
    output.iter().flat_map(move |(name, data)| {
        let starts = (0..data.len()).step_by(OUTPUT_CHUNK).enumerate();
        starts.map(move |(i, at)| {
            let end = data.len().min(at + OUTPUT_CHUNK);
            (outbox_key(epoch, name, i), data.slice(at..end))
        })
    })
}

/// Database key of an entry in a store.
pub(crate) fn store_key(store: u8, key: &[u8]) -> Bytes {
    let mut out = BytesMut::with_capacity(1 + key.len());
    out.put_u8(store);
    out.put_slice(key);
    out.freeze()
}

/// The changes of one checkpoint: database keys and new values, `None` for deleted.
#[derive(Default)]
pub(crate) struct Changes {
    /// Per entry: key length, value length + 1 or 0 for deleted, key, value.
    buf: BytesMut,
    entries: Vec<(Range<usize>, Option<Range<usize>>)>,
}

const ENTRY_HEADER: usize = 8;

impl Changes {
    pub fn push(&mut self, store: u8, key: &[u8], value: Option<&impl Value>) {
        let at = self.buf.len();
        self.buf.put_u32(1 + key.len() as u32);
        self.buf.put_u32(0);
        self.buf.put_u8(store);
        self.buf.put_slice(key);
        let key = at + ENTRY_HEADER..self.buf.len();
        let value = value.map(|v| {
            v.write(&mut self.buf);
            key.end..self.buf.len()
        });
        let len = value.as_ref().map_or(0, |v| v.len() as u32 + 1);
        self.buf[at + 4..at + 8].copy_from_slice(&len.to_be_bytes());
        self.entries.push((key, value));
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn bytes(&self) -> usize {
        self.buf.len()
    }

    pub fn freeze(self) -> FrozenChanges {
        // It has grown by doubling, and lives until everything in it is in files.
        let is_loose = self.buf.capacity() > self.buf.len() / 4 * 5 + 1024;
        FrozenChanges {
            buf: match is_loose {
                true => Bytes::copy_from_slice(&self.buf),
                false => self.buf.freeze(),
            },
            entries: self.entries,
        }
    }
}

#[derive(Default)]
pub(crate) struct FrozenChanges {
    buf: Bytes,
    entries: Vec<(Range<usize>, Option<Range<usize>>)>,
}

impl FrozenChanges {
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn decode(buf: Bytes) -> Result<Self> {
        let mut entries = Vec::new();
        let mut at = 0;
        while at < buf.len() {
            let mut header = buf
                .get(at..at + ENTRY_HEADER)
                .context("the changes are cut off")?;
            let key = at + ENTRY_HEADER..at + ENTRY_HEADER + header.get_u32() as usize;
            let len = header.get_u32() as usize;
            at = key.end + len.saturating_sub(1);
            entries.push((key.clone(), (len > 0).then_some(key.end..at)));
        }
        if at != buf.len() {
            bail!("the changes are cut off");
        }
        Ok(FrozenChanges { buf, entries })
    }

    pub fn iter(&self) -> impl Iterator<Item = (Bytes, Option<Bytes>)> {
        self.entries.iter().map(|(k, v)| {
            (
                self.buf.slice(k.clone()),
                v.clone().map(|v| self.buf.slice(v)),
            )
        })
    }

    fn write(&self, batch: &mut WriteBatch) {
        for (key, value) in self.iter() {
            match value {
                Some(value) => batch.put_bytes(key, value),
                None => batch.delete(key),
            }
        }
    }
}

#[derive(Clone)]
pub(crate) struct DbOptions {
    pub block_cache: Arc<dyn DbCache>,
    pub block_cache_id: u64,
    pub world: World,
    /// Memory for what is not in a file yet.
    pub share: u64,
    /// Of new files. Each says how it was written, so it can be another one than before.
    pub codec: Codec,
    pub wal: Wal,
}

/// By checkpoint and name of the sink.
type Batches = BTreeMap<(u64, Arc<str>), Bytes>;

/// SlateDB refuses whatever seems to be older than what it has. So the clock of a database must not be behind that of
/// whoever has written to it before, no matter which of them is right (S-24).
#[derive(Debug)]
pub(crate) struct DbClock {
    of: Arc<dyn SystemClock>,
    /// Milliseconds.
    ahead: AtomicI64,
}

impl DbClock {
    /// Goes on from the last time in the tables, if it is behind that. Returns by how much.
    pub fn catch_up(&self, manifest: &VersionedManifest) -> Duration {
        let last = last_time(manifest).unwrap_or_default();
        let behind = last.saturating_sub(self.now().timestamp_millis()).max(0);
        self.ahead.fetch_add(behind, Relaxed);
        Duration::from_millis(behind as u64)
    }
}

impl SystemClock for DbClock {
    fn now(&self) -> DateTime<Utc> {
        self.of.now() + TimeDelta::milliseconds(self.ahead.load(Relaxed))
    }

    fn sleep<'a>(&'a self, d: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        self.of.sleep(d)
    }

    fn ticker<'a>(&'a self, d: Duration) -> SystemClockTicker<'a> {
        SystemClockTicker::new(self, d)
    }
}

/// The newest file, or the newest entry in one. In milliseconds.
fn last_time(manifest: &VersionedManifest) -> Option<i64> {
    let files = manifest.all_sst_views();
    let files = files.map(|f| f.sst.id.value().timestamp_ms() as i64);
    files.chain([manifest.last_l0_clock_tick()]).max()
}

/// SlateDB starts its workers before returning a Db. Only after Replay::init has claimed the task
/// can that happen. If cancelled then, finish building just to stop the workers; never start a claim
/// on behalf of a task that is gone.
struct Opening {
    build: Option<futures::future::BoxFuture<'static, Result<Db, slatedb::Error>>>,
    recovered: Arc<Mutex<Option<Recovered>>>,
    runtime: Handle,
}

impl Drop for Opening {
    fn drop(&mut self) {
        if self.recovered.lock().is_some()
            && let Some(build) = self.build.take()
        {
            self.runtime.spawn(async move {
                if let Ok(db) = build.await {
                    let _ = db
                        .close_with_options(CloseOptions { flush_type: None })
                        .await;
                }
            });
        }
    }
}

/// Keep the opening runtime: a caller may drop the application from outside it.
struct Open {
    db: Db,
    runtime: Handle,
    closing: AtomicBool,
}

impl std::ops::Deref for Open {
    type Target = Db;
    fn deref(&self) -> &Db {
        &self.db
    }
}

impl Open {
    /// Closing must survive cancellation of the task that waits for it.
    fn start_close(
        &self,
        options: CloseOptions,
    ) -> Option<tokio::task::JoinHandle<Result<(), slatedb::Error>>> {
        if self.closing.swap(true, Relaxed) {
            return None;
        }
        let db = self.db.clone();
        Some(
            self.runtime
                .spawn(async move { db.close_with_options(options).await }),
        )
    }
}

impl Drop for Open {
    fn drop(&mut self) {
        // A crash must not initiate a flush. Recovery reads the committed changes from the log.
        drop(self.start_close(CloseOptions { flush_type: None }));
    }
}

#[derive(Clone)]
pub(crate) struct TaskDb {
    db: Arc<Open>,
    path: Arc<str>,
    wal: Wal,
    /// Batches for sinks that are only in the log, and not in the database yet.
    waiting: Arc<Mutex<Batches>>,
    /// What sinks have remembered since the last checkpoint.
    notes: Arc<Mutex<BTreeMap<Bytes, Bytes>>>,
    /// The last checkpoint that was applied.
    rolled: Arc<AtomicU64>,
}

impl TaskDb {
    /// Opens the database and fences whoever had it open before. Then it calls `claim`, and brings the database to the
    /// checkpoint that Kafka has committed.
    pub async fn open(
        path: &str,
        store: Arc<dyn ObjectStore>,
        options: DbOptions,
        claim: Claim,
    ) -> Result<(Self, Recovered)> {
        let world = &options.world;
        let files = &world.files;
        let delete = GarbageCollectorDirectoryOptions {
            interval: Some(files.delete_every),
            min_age: files.keep,
            dry_run: false,
        };
        // The log of SlateDB itself. We never write one, but a version before this one did (C-16).
        let log = slatedb::object_store::path::Path::from(format!("{path}/wal"));
        if let Some(file) = store.list(Some(&log)).next().await.transpose()? {
            bail!(
                "the state in {path} is from a version that is older than the common log of all tasks ({}). This one \
                 cannot read it: use another application ID or another place for the state",
                file.location
            );
        }
        // What was just written is in our own memory too, so only what helps to find something else goes into the cache.
        let cache = [CacheTarget::Index, CacheTarget::Filters];
        let cache = BlockCachePolicy::default().with_flush_targets(&cache);
        let bytes = files.bytes.min((options.share as usize).max(256 << 10));
        let settings = Settings {
            // Only checkpoints decide when to write.
            flush_interval: None,
            manifest_poll_interval: Duration::from_secs(5),
            l0_sst_size_bytes: bytes,
            compression_codec: options.codec.of_files(),
            // Whoever writes faster has to wait. Each of them needs several times its size in memory.
            max_unflushed_bytes: bytes * 3,
            // If somebody died while merging files, nobody merges them for 30 seconds. To open the database writes one, and
            // must not wait for that.
            l0_max_ssts: 64,
            l0_max_ssts_per_key: 64,
            compactor_options: None,
            garbage_collector_options: Some(GarbageCollectorOptions {
                manifest_options: Some(delete),
                wal_options: None,
                compacted_options: Some(delete),
                compactions_options: Some(delete),
                ..Default::default()
            }),
            ..Default::default()
        };
        let clock = Arc::new(DbClock {
            of: world.clock.clone(),
            ahead: AtomicI64::new(0),
        });
        let compactor = CompactorBuilder::new(path.to_string(), store.clone())
            .with_options(CompactorOptions {
                poll_interval: files.compact_every,
                ..Default::default()
            })
            .with_system_clock(clock.clone())
            .with_seed(world.seed())
            .with_runtime(Handle::current());
        let recovered = Arc::new(Mutex::new(None));
        let path: Arc<str> = path.into();
        let replay = Replay {
            path: path.clone(),
            wal: options.wal.clone(),
            clock: clock.clone(),
            claim,
            recovered: recovered.clone(),
        };
        let build = Db::builder(path.to_string(), store)
            .with_system_clock(clock.clone())
            .with_seed(world.seed())
            .with_settings(settings)
            .with_compactor_builder(compactor)
            .with_gc_runtime(Handle::current())
            .with_db_cache(options.block_cache.clone(), options.block_cache_id)
            .with_block_cache_policy(cache)
            .with_wal_writer(Box::new(replay))
            .build();
        let mut opening = Opening {
            build: Some(Box::pin(build)),
            recovered: recovered.clone(),
            runtime: Handle::current(),
        };
        let built = opening.build.as_mut().unwrap().await;
        opening.build = None;
        let db = Arc::new(Open {
            db: built?,
            runtime: Handle::current(),
            closing: AtomicBool::new(false),
        });
        let recovered: Recovered = recovered
            .lock()
            .take()
            .context("nobody has asked for the log")?;
        let db = TaskDb {
            db,
            path,
            wal: options.wal,
            waiting: Arc::default(),
            notes: Arc::default(),
            rolled: Arc::default(),
        };
        db.rolled.store(recovered.epoch, Relaxed);
        let own = async {
            if recovered.applied == 0 {
                // Then there is something to flush: only a new file shows that the database is still our own (C-13).
                db.apply(recovered.epoch, &FrozenChanges::default()).await?;
            }
            // If there was a lot in the log, SlateDB would never take another write before this.
            db.flush().await
        };
        if let Err(e) = own.await {
            // To end its background work.
            let _ = db.close().await;
            return Err(e);
        }
        Ok((db, recovered))
    }

    /// Not durable before the next [`flush`](Self::flush).
    async fn write(&self, batch: WriteBatch) -> Result<()> {
        self.db.write(batch).await?;
        Ok(())
    }

    /// The batches of committed checkpoints that no sink has written yet.
    pub(crate) async fn recover_output(&self) -> Result<BTreeMap<String, Vec<Pending>>> {
        let mut scan = self.db.scan_prefix(OUTBOX, ..).await?;
        let mut by_sink = BTreeMap::<String, Vec<Pending>>::new();
        let mut chunks = BytesMut::new();
        let mut current: Option<(u64, String, u32)> = None;
        while let Some(kv) = scan.next().await? {
            let (epoch, name, part) = outbox_parts(&kv.key)?;
            if let Some((e, n, _)) = &current
                && (*e != epoch || n != name)
            {
                let (epoch, name, _) = current.take().expect("there is a batch");
                by_sink.entry(name).or_default().push(Pending {
                    epoch,
                    data: chunks.split().freeze(),
                });
            }
            let (_, _, next) = current.get_or_insert_with(|| (epoch, name.to_owned(), 0));
            anyhow::ensure!(
                *next == part,
                "outbox {name:?} checkpoint {epoch} is missing chunk {next}"
            );
            *next += 1;
            chunks.put_slice(&kv.value);
        }
        if let Some((epoch, name, _)) = current {
            by_sink.entry(name).or_default().push(Pending {
                epoch,
                data: chunks.freeze(),
            });
        }
        Ok(by_sink)
    }

    pub(crate) async fn forget_output(&self, name: &str, batch: &Pending) -> Result<()> {
        let key = (batch.epoch, name.into());
        if self.waiting.lock().remove(&key).is_some() {
            return Ok(());
        }
        let mut deletes = WriteBatch::new();
        for i in 0..batch.data.len().div_ceil(OUTPUT_CHUNK) {
            deletes.delete(outbox_key(batch.epoch, name, i));
        }
        // If this is not durable yet and the task crashes, the position suppresses a replay.
        match deletes.is_empty() {
            true => Ok(()),
            false => self.write(deletes).await,
        }
    }

    /// Makes the changes of a checkpoint durable. They count as soon as a commit names the place.
    pub(crate) async fn stage(
        &self,
        epoch: u64,
        changes: &FrozenChanges,
        output: &[(Arc<str>, Bytes)],
    ) -> Result<Place> {
        let mut notes = BytesMut::new();
        for (key, value) in std::mem::take(&mut *self.notes.lock()) {
            notes.put_u32(key.len() as u32);
            notes.put_u32(value.len() as u32 + 1);
            notes.put_slice(&key);
            notes.put_slice(&value);
        }
        let entry = Entry {
            task: self.path.to_string(),
            notes: notes.freeze(),
            epoch,
            output: output.to_vec(),
            changes: changes.buf.clone(),
        };
        let place = self.wal.save(entry).await?;
        let output = output.iter().filter(|(_, data)| !data.is_empty());
        let output = output.map(|(name, data)| ((epoch, name.clone()), data.clone()));
        self.waiting.lock().extend(output);
        Ok(place)
    }

    /// Gives the changes of all checkpoints up to `epoch` to SlateDB. They have to be committed. The log has them until they
    /// are in a file.
    pub async fn apply(&self, epoch: u64, changes: &FrozenChanges) -> Result<()> {
        let mut batch = WriteBatch::new();
        changes.write(&mut batch);
        let waiting = std::mem::take(&mut *self.waiting.lock());
        for ((epoch, name), data) in waiting {
            for (key, value) in output_entries(epoch, &[(name, data)]) {
                batch.put_bytes(key, value);
            }
        }
        batch.put(APPLIED, epoch.to_be_bytes());
        self.write(batch).await?;
        self.rolled.store(epoch, Relaxed);
        Ok(())
    }

    /// Finds the IDs of these stores, and gives new ones to those that are not in the database yet. Fails if
    /// one of them has missed records (S-18 in `docs/spec`). `epoch` is the last committed checkpoint.
    pub async fn open_stores(&self, epoch: u64, stores: &[StoreInfo]) -> Result<OpenStores> {
        let before = registry(self.get(STORES).await?)?;
        let (now, opened) = before.open(epoch, stores)?;
        if now != before {
            let mut batch = WriteBatch::new();
            batch.put(STORES, serde_json::to_vec(&now)?);
            self.write(batch).await?;
            // Before anything is written under a new ID.
            self.flush().await?;
        }
        Ok(opened)
    }

    pub async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        Ok(self.db.get(key).await?)
    }

    /// Loads the keys that a store wants. Returns how many there were.
    pub async fn load_wanted(
        &self,
        id: u8,
        store: &dyn StateStore,
        parallel: usize,
    ) -> Result<u64> {
        let wanted = store.take_wanted();
        let count = wanted.len() as u64;
        let mut loads = futures::stream::iter(wanted)
            .map(|(slot, key)| async move { (slot, self.get(&store_key(id, &key)).await) })
            .buffer_unordered(parallel);
        while let Some((slot, value)) = loads.next().await {
            store.loaded(slot, value?.as_deref())?;
        }
        Ok(count)
    }

    /// Reads a whole store in large pieces, which is much faster than one key at a time.
    pub async fn scan(&self, store: u8, order: IterationOrder) -> Result<DbIterator> {
        self.scan_prefix(&[store], order).await
    }

    async fn scan_prefix(&self, prefix: &[u8], order: IterationOrder) -> Result<DbIterator> {
        let options = ScanOptions {
            order,
            read_ahead_bytes: 4 << 20,
            max_fetch_tasks: 4,
            cache_blocks: false,
            ..Default::default()
        };
        Ok(self
            .db
            .scan_prefix_with_options(prefix, .., &options)
            .await?)
    }

    /// Waits until everything that was written is in a file. Returns the last checkpoint whose changes are. Only then a
    /// commit may forget its place (C-17). What SlateDB says about its files is ahead of what is saved.
    pub async fn flush(&self) -> Result<u64> {
        let rolled = self.rolled.load(Relaxed);
        let flush_type = FlushType::MemTable;
        let options = FlushOptions { flush_type };
        self.db.flush_with_options(options).await?;
        Ok(rolled)
    }

    /// Another owner has taken over, or it was closed.
    pub(crate) fn is_closed(&self) -> bool {
        self.db.status().close_reason.is_some()
    }

    pub async fn close(self) -> Result<()> {
        if let Some(close) = self.db.start_close(CloseOptions::default()) {
            close.await??;
        }
        Ok(())
    }
}

/// Gets for a store what it does not have in memory.
pub struct Loader {
    db: TaskDb,
    id: u8,
    /// Reads at the same time.
    parallel: usize,
    waits: Arc<Waits>,
    counts: Arc<TaskStats>,
}

/// What the functions of a task have waited for, all together.
#[derive(Default)]
pub(crate) struct Waits {
    /// Entries of its state that were loaded one by one.
    loaded: AtomicUsize,
    nanos: AtomicU64,
    /// Several wait at the same time, so the time of each of them says nothing.
    pub overlap: AtomicBool,
    /// Why one of them will never go on.
    failed: Mutex<Option<Error>>,
}

impl Waits {
    pub fn add(&self, since: Instant) {
        // While polling lanes, next_done measures only the time they all wait together.
        if self.overlap.load(Relaxed) {
            return;
        }
        self.nanos
            .fetch_add(since.elapsed().as_nanos() as u64, Relaxed);
    }

    pub fn time(&self) -> Duration {
        Duration::from_nanos(self.nanos.load(Relaxed))
    }

    pub fn add_loaded(&self, entries: usize) {
        self.loaded.fetch_add(entries, Relaxed);
    }

    /// And starts to count from zero.
    pub fn take_loaded(&self) -> usize {
        self.loaded.swap(0, Relaxed)
    }

    pub fn loaded(&self) -> usize {
        self.loaded.load(Relaxed)
    }

    /// For errors that no function can do anything about: the one that waits for this does not go on, and
    /// `unless_failed` ends the task.
    pub async fn fail(&self, e: Error) -> ! {
        self.failed.lock().get_or_insert(e);
        std::future::pending().await
    }

    /// A caller may have abandoned a failed wait and returned success in the same poll.
    pub fn check(&self) -> Result<()> {
        self.failed.lock().take().map_or(Ok(()), Err)
    }

    /// Does the work of a task, or as much of it as there is until something fails.
    pub async fn unless_failed<T>(&self, work: impl Future<Output = Result<T>>) -> Result<T> {
        let mut work = pin!(work);
        std::future::poll_fn(|cx| {
            let done = work.as_mut().poll(cx);
            self.check()?;
            done
        })
        .await
    }
}

impl Loader {
    pub(crate) fn new(
        db: TaskDb,
        id: u8,
        parallel: usize,
        waits: Arc<Waits>,
        counts: Arc<TaskStats>,
    ) -> Self {
        Loader {
            db,
            id,
            parallel,
            waits,
            counts,
        }
    }

    /// Waits for something from the database in the middle of a function. If that fails, the function does not go on, and the
    /// task starts again: nobody could do anything about it.
    pub(crate) async fn wait<T>(&self, work: impl Future<Output = Result<T>>) -> T {
        let _wait = self.counts.spent.waiting(Activity::State);
        let started = Instant::now();
        let result = work.await;
        self.waits.add(started);
        match result {
            Ok(done) => done,
            Err(e) => self.fail(e.context("cannot read the state")).await,
        }
    }

    pub(crate) async fn fail(&self, e: Error) -> ! {
        self.waits.fail(e).await
    }

    /// The values of these keys.
    pub(crate) async fn get(&self, keys: Vec<Bytes>) -> Result<Vec<(Bytes, Option<Bytes>)>> {
        self.waits.add_loaded(keys.len());
        let get = async |key: Bytes| {
            let value = self.db.get(&store_key(self.id, &key)).await?;
            Ok((key, value))
        };
        let all = futures::stream::iter(keys).map(get);
        all.buffer_unordered(self.parallel).try_collect().await
    }

    /// The first entries of a range, or the last ones, and the part of the range that has no others.
    pub(crate) async fn piece(
        &self,
        Needed { mut range, limit }: Needed,
        order: IterationOrder,
    ) -> Result<(Vec<(Bytes, Bytes)>, KeyRange)> {
        /// Of keys and values.
        const ENOUGH: usize = 1 << 20;
        let from = Bound::Included(store_key(self.id, &range.from));
        let to = match &range.to {
            Some(to) => Bound::Excluded(store_key(self.id, to)),
            // The registry never gives out the last ID.
            None => Bound::Excluded(Bytes::copy_from_slice(&[self.id + 1])),
        };
        let options = ScanOptions {
            order,
            ..Default::default()
        };
        let mut found = self.db.db.scan_with_options((from, to), &options).await?;
        let (mut entries, mut bytes) = (Vec::new(), 0);
        while let Some(kv) = found.next().await? {
            let key = kv.key.slice(1..);
            bytes += key.len() + kv.value.len();
            entries.push((key.clone(), kv.value));
            if entries.len() == limit || bytes >= ENOUGH {
                match order {
                    // Up to here, and not further.
                    IterationOrder::Ascending => range.to = Some([&key[..], &[0]].concat().into()),
                    IterationOrder::Descending => range.from = key,
                }
                break;
            }
        }
        self.waits.add_loaded(entries.len());
        Ok((entries, range))
    }
}

/// Keys and values that a sink remembers for a task (O-29 in `docs/spec`). They are in the database of the task, and
/// only its newest owner can write them. They are not part of the checkpoints: which of the changes count is for the
/// sink to find out.
#[derive(Clone)]
pub struct SinkStorage {
    db: TaskDb,
    prefix: Bytes,
}

impl SinkStorage {
    pub(crate) fn new(db: TaskDb, sink: &str) -> Self {
        let prefix = [SINKS, sink.as_bytes(), &[0]].concat().into();
        SinkStorage { db, prefix }
    }

    fn key(&self, key: &[u8]) -> Bytes {
        [&self.prefix[..], key].concat().into()
    }

    pub async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.db.get(&self.key(key)).await
    }

    /// All entries with keys that start like this, in their order.
    pub async fn scan(&self, start: &[u8]) -> Result<SinkEntries> {
        Ok(SinkEntries {
            entries: self
                .db
                .scan_prefix(&self.key(start), IterationOrder::Ascending)
                .await?,
            prefix: self.prefix.len(),
        })
    }

    /// Changes everything or nothing. It is durable after `flush`, or earlier, and never before what was written before it.
    pub async fn write(
        &self,
        changes: impl IntoIterator<Item = (Bytes, Option<Bytes>)>,
    ) -> Result<()> {
        let mut batch = WriteBatch::new();
        for (key, value) in changes {
            match value {
                Some(value) => batch.put_bytes(self.key(&key), value),
                None => batch.delete(self.key(&key)),
            }
        }
        if !batch.is_empty() {
            self.db.write(batch).await?;
        }
        Ok(())
    }

    /// Like `write`, and the next checkpoint saves it too. After a crash there can be an older value, but only one from before
    /// the last checkpoint.
    pub(crate) async fn remember(&self, key: &'static [u8], value: Bytes) -> Result<()> {
        let of = (self.key(key), value.clone());
        self.write([(Bytes::from_static(key), Some(value))]).await?;
        self.db.notes.lock().extend([of]);
        Ok(())
    }

    /// Waits until everything that was written is durable, which writes a file. Fails if the task has another owner.
    pub async fn flush(&self) -> Result<()> {
        self.db.flush().await.map(drop)
    }

    /// The task has another owner by now, as far as we know.
    pub(crate) fn is_closed(&self) -> bool {
        self.db.is_closed()
    }
}

pub struct SinkEntries {
    entries: DbIterator,
    prefix: usize,
}

impl SinkEntries {
    /// The next key and its value.
    pub async fn next(&mut self) -> Result<Option<(Bytes, Bytes)>> {
        let next = self.entries.next().await?;
        Ok(next.map(|kv| (kv.key.slice(self.prefix..), kv.value)))
    }
}

fn registry(value: Option<Bytes>) -> Result<Registry> {
    match value {
        None => Ok(Registry::default()),
        Some(json) => serde_json::from_slice(&json).context("cannot read the list of stores"),
    }
}

fn number(value: Option<Bytes>) -> Result<u64> {
    match value {
        None => Ok(0),
        Some(mut v) if v.len() == 8 => Ok(v.get_u64()),
        Some(_) => bail!("unreadable checkpoint number"),
    }
}

/// Reads the state of an application from outside, also while it runs or when nobody runs it. It writes nothing, and does not
/// disturb anybody.
///
/// Object storage is enough. Then the state is as of when it was last written to files, a minute ago at most while there is
/// input. The changes since then are in the log, and only Kafka knows where. So with a client, there is everything that is
/// committed (C-19 in `docs/spec`):
///
/// ```no_run
/// # async fn example() -> kstreams::Result<()> {
/// use kstreams::layout::{Layout, open_store};
/// use kstreams::state::AppReader;
/// use kstreams::{Client, Security};
///
/// let store = open_store("s3://bucket/state")?;
/// let client = Client::connect_with("localhost:9092", "my-tool", Security::from_env()?).await?;
/// let states = AppReader::new(store.clone(), "order-totals").with_wal(client);
///
/// let (app, _) = Layout::new("order-totals").load(&*store).await?;
/// if let Some(task) = states.task(&app.subs[0], 0).await? {
///     println!("at checkpoint {}", task.epoch());
/// }
/// # Ok(()) }
/// ```
#[derive(Clone)]
pub struct AppReader {
    app: String,
    store: Arc<dyn ObjectStore>,
    kafka: Option<Client>,
}

impl AppReader {
    pub fn new(store: Arc<dyn ObjectStore>, app: &str) -> Self {
        AppReader {
            app: app.to_string(),
            store,
            kafka: None,
        }
    }

    /// Reads the log too. The client is for the Kafka cluster of the application, and only reads the offsets of its group.
    #[must_use]
    pub fn with_wal(mut self, client: Client) -> Self {
        self.kafka = Some(client);
        self
    }

    /// The state of a task as it is now. `None` if it has never started.
    pub async fn task(&self, sub: &SubInfo, partition: i32) -> Result<Option<Reader>> {
        let opened = self.open(sub, partition).await;
        opened.with_context(|| format!("cannot read the state of {}/{partition}", sub.name))
    }

    async fn open(&self, sub: &SubInfo, partition: i32) -> Result<Option<Reader>> {
        let (mut committed, mut offsets) = (None, BTreeMap::new());
        // Before the files are opened. Otherwise there could be a gap between them and the log.
        if let Some(client) = &self.kafka {
            let parts: Vec<_> = sub.sources.iter().map(|t| (&t[..], partition)).collect();
            let own = client.latest_committed_offsets(&self.app, &parts).await?;
            let Checkpoint { epoch, places, .. } = last_checkpoint(&sub.name, &own)?;
            committed = Some(Committed { epoch, places });
            offsets = own.into_iter().map(|((t, _), c)| (t, c.offset)).collect();
        }
        let layout = Layout::new(&self.app);
        let wal = Wal::outside(self.store.clone(), &layout.wal());
        let path = layout.task_db(&sub.name, partition);
        let reader = Reader::open_at(&path, self.store.clone(), wal, committed).await?;
        Ok(reader.map(|r| Reader { offsets, ..r }))
    }
}

/// Committed state of a task, which does not change for as long as this lives, see [`AppReader`].
pub struct Reader {
    db: DbReader,
    epoch: u64,
    stores: Registry,
    offsets: BTreeMap<String, i64>,
}

impl Reader {
    pub(crate) async fn open_at(
        path: &str,
        store: Arc<dyn ObjectStore>,
        wal: Wal,
        committed: Option<Committed>,
    ) -> Result<Option<Self>> {
        let manifests = slatedb::object_store::path::Path::from(format!("{path}/manifest"));
        let found = store.list(Some(&manifests)).next().await.transpose()?;
        if found.is_none() {
            return Ok(None);
        }
        let options = DbReaderOptions {
            // One state for as long as the reader lives.
            manifest_poll_interval: Duration::from_secs(365 * 24 * 3600),
            checkpoint_lifetime: Duration::from_secs(3 * 365 * 24 * 3600),
            ..Default::default()
        };
        let outside = Outside {
            path: path.into(),
            wal,
            committed: committed.unwrap_or_default(),
        };
        let db = DbReader::builder(path, store)
            .with_reader_mode(DbReaderMode::FollowLatest)
            .with_options(options)
            .with_wal_reader(Arc::new(outside))
            // In a simulation, this is always the same (V-23).
            .with_seed(fastrand::u64(..))
            .build()
            .await?;
        let epoch = number(db.get(APPLIED).await?)?;
        let stores = registry(db.get(STORES).await?)?;
        let offsets = BTreeMap::new();
        Ok(Some(Reader {
            db,
            epoch,
            stores,
            offsets,
        }))
    }

    /// Ends its background work.
    pub async fn close(self) -> Result<()> {
        Ok(self.db.close().await?)
    }

    /// The checkpoint that this state belongs to.
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// How many records of a source were committed when Kafka was asked. The state can have more by now. `None` without
    /// Kafka, or if there is no commit.
    pub fn offset(&self, topic: &str) -> Option<i64> {
        self.offsets.get(topic).copied()
    }

    /// The ID of a store, and its types. `None` if this task has not started with it yet.
    pub fn store(&self, name: &str) -> Option<(u8, &StoreInfo)> {
        self.stores.find(name)
    }

    pub async fn get(&self, store: u8, key: &[u8]) -> Result<Option<Bytes>> {
        Ok(self.db.get(store_key(store, key)).await?)
    }

    /// All entries of a store whose key starts with `prefix`, in the order of the keys.
    pub async fn scan(&self, store: u8, prefix: &[u8]) -> Result<Scan> {
        let prefix = store_key(store, prefix);
        Ok(Scan(self.db.scan_prefix(prefix, ..).await?))
    }
}

pub struct Scan(DbIterator);

impl Scan {
    pub async fn next(&mut self) -> Result<Option<(Bytes, Bytes)>> {
        let next = self.0.next().await?;
        Ok(next.map(|kv| (kv.key.slice(1..), kv.value)))
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use anyhow::ensure;
    use slatedb::db_cache::foyer::FoyerCache;
    use slatedb::object_store::memory::InMemory;

    use super::*;
    use crate::replay::already;

    /// Where the last try of each checkpoint is. A commit names those up to its own.
    type Places = Mutex<BTreeMap<u64, Place>>;

    pub(crate) async fn open(store: &Arc<dyn ObjectStore>) -> TaskDb {
        open_at(store, &Places::default(), 0).await.unwrap().0
    }

    async fn open_at(
        store: &Arc<dyn ObjectStore>,
        at: &Places,
        committed: u64,
    ) -> Result<(TaskDb, Recovered)> {
        open_in(store, World::real(), already(up_to(at, committed))).await
    }

    fn up_to(at: &Places, epoch: u64) -> Committed {
        let places = at.lock().range(..=epoch).map(|(_, p)| p.clone()).collect();
        Committed { epoch, places }
    }

    async fn open_in(
        store: &Arc<dyn ObjectStore>,
        world: World,
        claim: Claim,
    ) -> Result<(TaskDb, Recovered)> {
        let codec = fastrand::choice([Codec::None, Codec::Lz4, Codec::Zstd]).expect("some");
        open_with(store, world, claim, codec).await
    }

    async fn open_with(
        store: &Arc<dyn ObjectStore>,
        world: World,
        claim: Claim,
        codec: Codec,
    ) -> Result<(TaskDb, Recovered)> {
        let options = DbOptions {
            block_cache: Arc::new(FoyerCache::new()),
            block_cache_id: 0,
            world,
            share: 1 << 30,
            codec,
            wal: Wal::alone(store.clone()),
        };
        TaskDb::open("db", store.clone(), options, claim).await
    }

    async fn stage(db: &TaskDb, at: &Places, epoch: u64, changes: &FrozenChanges) -> Result<()> {
        stage_with(db, at, epoch, changes, &[]).await
    }

    async fn stage_with(
        db: &TaskDb,
        at: &Places,
        epoch: u64,
        changes: &FrozenChanges,
        output: &[(Arc<str>, Bytes)],
    ) -> Result<()> {
        let place = db.stage(epoch, changes, output).await?;
        at.lock().insert(epoch, place);
        Ok(())
    }

    fn changes(values: &[(&str, Option<u64>)]) -> FrozenChanges {
        let mut c = Changes::default();
        for (k, v) in values {
            c.push(FIRST_STORE, k.as_bytes(), v.as_ref());
        }
        c.freeze()
    }

    async fn value(db: &TaskDb, key: &str) -> Option<u64> {
        let v = db
            .get(&store_key(FIRST_STORE, key.as_bytes()))
            .await
            .unwrap()?;
        Some(crate::Value::read(&v).unwrap())
    }

    fn recovered(epoch: u64, applied: u64) -> Recovered {
        Recovered { epoch, applied }
    }

    #[tokio::test(start_paused = true)]
    async fn a_pending_read_keeps_its_label() {
        let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let counts = Arc::new(TaskStats::new(&[]));
        let loader = Loader::new(
            open(&objects).await,
            FIRST_STORE,
            2,
            Arc::default(),
            counts.clone(),
        );
        let spent = &counts.spent;
        let second = Duration::from_secs(1);
        let get = |key| {
            loader.wait(async move {
                tokio::time::sleep(second * key).await;
                Ok(key)
            })
        };
        let mut both = pin!(async { tokio::join!(biased; get(1), get(2)) });
        counts.waits_for(Activity::Calls);
        for _ in 0..2 {
            spent.runs();
            assert!(futures::poll!(&mut both).is_pending());
            spent.stops(false);
            tokio::time::advance(second).await;
        }
        spent.runs();
        assert_eq!(both.await, (1, 2));
        spent.stops(false);
        tokio::time::advance(second).await;
        assert_eq!(spent.all()[Activity::State as usize].1, second * 2);
        assert_eq!(spent.all()[Activity::Calls as usize].1, second);
    }

    #[tokio::test(start_paused = true)]
    async fn overlapping_waits_only_count_once() {
        let waits = Waits::default();
        let start = Instant::now();
        let second = Duration::from_secs(1);
        tokio::time::advance(second).await;
        waits.overlap.store(true, Relaxed);
        waits.add(start);
        waits.add(start);
        waits.overlap.store(false, Relaxed);
        waits.add(start);
        assert_eq!(waits.time(), second);
    }

    #[tokio::test(start_paused = true)]
    async fn cancellation_does_not_start_a_flush() {
        let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let db = open(&objects).await;
        let at = Places::default();
        let changes = changes(&[("a", Some(1))]);
        stage(&db, &at, 1, &changes).await.unwrap();
        db.apply(1, &changes).await.unwrap();
        drop(db);
        tokio::time::sleep(Duration::from_secs(2)).await;
        // No shutdown flush racing the next owner or a reader. The committed log is sufficient.
        let reader = Reader::open_at(
            "db",
            objects.clone(),
            Wal::outside(objects.clone(), "wal"),
            None,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(reader.epoch(), 0);
        reader.close().await.unwrap();
        let (next, _) = open_at(&objects, &at, 1).await.unwrap();
        assert_eq!(value(&next, "a").await, Some(1));
        next.close().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn dropping_replay_closes_the_database() {
        use crate::meter::{Latency, Metered};
        let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let db = open(&objects).await;
        let at = Places::default();
        stage(&db, &at, 1, &changes(&[("a", Some(1))]))
            .await
            .unwrap();
        db.close().await.unwrap();
        let delay = Latency {
            read: Duration::from_millis(100),
            write: Duration::ZERO,
        };
        let (store, requests) = Metered::new(objects, delay);
        let objects: Arc<dyn ObjectStore> = Arc::new(store);
        tokio::select! {
            biased;
            _ = open_at(&objects, &at, 1) => panic!("replay finished without waiting"),
            result = tokio::time::timeout(Duration::from_secs(30),requests.replaying.notified()) => result.unwrap(),
        }
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert_eq!(Handle::current().metrics().num_alive_tasks(), 0);
        let reads = requests.reads.load(Relaxed);
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert_eq!(requests.reads.load(Relaxed), reads);
    }

    #[tokio::test(start_paused = true)]
    async fn dropping_the_initial_flush_closes_the_database() {
        use crate::meter::{Latency, Metered};
        let delay = Latency {
            read: Duration::ZERO,
            write: Duration::from_secs(1),
        };
        let (store, requests) = Metered::new(Arc::new(InMemory::new()), delay);
        let objects: Arc<dyn ObjectStore> = Arc::new(store);
        let alive = || Handle::current().metrics().num_alive_tasks();
        let before = alive();
        tokio::select! {
            biased;
            _ = open(&objects) => panic!("the first flush did not wait"),
            result = tokio::time::timeout(Duration::from_secs(30),requests.flushing.notified()) => result.unwrap(),
        }
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert_eq!(alive(), before);
    }

    /// SlateDB lets writes wait if too much is not in a file yet, and nobody else would flush it. Also when it is opened, and
    /// there is a lot in the log (S-25).
    #[tokio::test(start_paused = true)]
    async fn nobody_waits_forever_for_a_flush() {
        for seed in 0..40 {
            let mut random = fastrand::Rng::with_seed(seed);
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let mut world = World::real();
            world.files.bytes = random.usize(100..3000);
            let at = Places::default();
            let mut epoch = 0;
            for _ in 0..4 {
                let limit = Duration::from_secs(60);
                let claim = already(up_to(&at, epoch));
                let open = tokio::time::timeout(limit, open_in(&store, world.clone(), claim));
                let (db, _) = open.await.expect("it waits").unwrap();
                for _ in 0..random.usize(1..30) {
                    epoch += 1;
                    let names: Vec<_> = (0..random.usize(..60))
                        .map(|i| format!("key {i}"))
                        .collect();
                    let all = names.iter().map(|k| (&k[..], Some(epoch)));
                    let all = changes(&all.collect::<Vec<_>>());
                    let some = async {
                        // Without a checkpoint that would flush.
                        for _ in 0..random.usize(..4) {
                            db.apply(epoch - 1, &all).await.unwrap();
                        }
                        stage(&db, &at, epoch, &all).await.unwrap();
                    };
                    let some = tokio::time::timeout(limit, some);
                    some.await.expect("it waits");
                }
            }
        }
    }

    /// Stops at every point and starts again from what is in the object store.
    #[tokio::test]
    async fn recovers_from_a_crash_at_any_point() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let at = Places::default();
        let (db, r) = open_at(&store, &at, 0).await.unwrap();
        assert_eq!(r, recovered(0, 0));
        let one = changes(&[("a", Some(1)), ("b", Some(1))]);
        stage(&db, &at, 1, &one).await.unwrap();

        // Crash before Kafka committed.
        let (db, r) = open_at(&store, &at, 0).await.unwrap();
        assert_eq!(r, recovered(0, 0));
        assert_eq!(value(&db, "a").await, None);
        stage(&db, &at, 1, &one).await.unwrap();

        // Crash after Kafka committed.
        let (db, r) = open_at(&store, &at, 1).await.unwrap();
        assert_eq!(r, recovered(1, 1));
        assert_eq!(value(&db, "a").await, Some(1));

        // Several checkpoints that are not applied, the last one not committed.
        let some = [
            changes(&[("a", Some(2)), ("b", None)]),
            changes(&[("a", Some(3))]),
            changes(&[]),
            changes(&[("a", Some(5))]),
        ];
        for (epoch, c) in (2..).zip(&some) {
            stage(&db, &at, epoch, c).await.unwrap();
        }
        let (db, r) = open_at(&store, &at, 4).await.unwrap();
        assert_eq!(r, recovered(4, 3));
        assert_eq!(
            (value(&db, "a").await, value(&db, "b").await),
            (Some(3), None)
        );

        // Crash after changes were applied, but before that was durable.
        let (five, six) = (changes(&[("a", Some(6))]), changes(&[("b", Some(6))]));
        let both = changes(&[("a", Some(6)), ("b", Some(6))]);
        stage(&db, &at, 5, &five).await.unwrap();
        stage(&db, &at, 6, &six).await.unwrap();
        db.apply(6, &both).await.unwrap();
        let (db, r) = open_at(&store, &at, 6).await.unwrap();
        assert_eq!(r, recovered(6, 2));
        assert_eq!(
            (value(&db, "a").await, value(&db, "b").await),
            (Some(6), Some(6))
        );

        // It is durable, but no commit says so.
        stage(&db, &at, 7, &five).await.unwrap();
        db.apply(7, &five).await.unwrap();
        assert_eq!(db.flush().await.unwrap(), 7);
        let (db, r) = open_at(&store, &at, 7).await.unwrap();
        assert_eq!(r, recovered(7, 0));
        // Now one does.
        db.close().await.unwrap();
        let nothing = |epoch| {
            let places = Vec::new();
            already(Committed { epoch, places })
        };
        let (_, r) = open_in(&store, World::real(), nothing(7)).await.unwrap();
        assert_eq!(r, recovered(7, 0));
        // Offsets that were deleted or moved from outside.
        assert!(open_at(&store, &at, 6).await.is_err());
        assert!(open_at(&store, &at, 0).await.is_err());
        assert!(open_in(&store, World::real(), nothing(8)).await.is_err());
        assert!(open_at(&store, &at, 7).await.is_ok());
    }

    #[tokio::test]
    async fn outbox_survives_apply_and_discards_uncommitted_checkpoints() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let at = Places::default();
        let (db, _) = open_at(&store, &at, 0).await.unwrap();
        let empty = FrozenChanges::default();
        let batch = |b| {
            let data = Bytes::from(vec![b; OUTPUT_CHUNK + 1]);
            [(Arc::from("destination"), data)]
        };
        // The first one is in a file, the second one in the log, and the third one is not committed.
        for epoch in 1..=3 {
            let output = batch(epoch as u8);
            stage_with(&db, &at, epoch, &empty, &output).await.unwrap();
            if epoch == 1 {
                db.apply(1, &empty).await.unwrap();
                db.flush().await.unwrap();
            }
        }
        let (db, _) = open_at(&store, &at, 2).await.unwrap();
        let saved = db.recover_output().await.unwrap();
        let items = &saved["destination"];
        assert_eq!(items.len(), 2);
        for (epoch, item) in (1..).zip(items) {
            assert_eq!((item.epoch, &item.data), (epoch, &batch(epoch as u8)[0].1));
            db.forget_output("destination", item).await.unwrap();
        }
        // Written before it had to be in the database.
        stage_with(&db, &at, 3, &empty, &batch(4)).await.unwrap();
        let third = Pending {
            epoch: 3,
            data: batch(4)[0].1.clone(),
        };
        db.forget_output("destination", &third).await.unwrap();
        db.apply(3, &empty).await.unwrap();
        db.flush().await.unwrap();
        let (db, _) = open_at(&store, &at, 3).await.unwrap();
        assert!(db.recover_output().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn what_a_sink_remembers_comes_with_the_next_checkpoint() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let at = Places::default();
        let db = open(&store).await;
        let sink = SinkStorage::new(db.clone(), "a");
        let set = |n: &'static str| sink.remember(b"position", Bytes::from(n));
        set("1").await.unwrap();
        stage(&db, &at, 1, &changes(&[("a", Some(1))]))
            .await
            .unwrap();
        set("2").await.unwrap();
        for (epoch, want) in [(0, None), (1, Some("1"))] {
            let (db, _) = open_at(&store, &at, epoch).await.unwrap();
            let got = SinkStorage::new(db.clone(), "a").get(b"position").await;
            assert_eq!(got.unwrap(), want.map(Bytes::from));
            assert_eq!(value(&db, "a").await, want.map(|_| 1));
        }
    }

    /// Whatever the owners before have used, for files that were merged too (S-26).
    #[tokio::test]
    async fn compression_can_change_at_any_time() {
        const VALUE: usize = 100_000;
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let at = Places::default();
        let mut epoch = 0;
        let mut world = World::real();
        world.files.compact_every = Duration::from_millis(20);
        // Everything is written again at the end, so what is left is from the last one.
        for codec in [
            Codec::None,
            Codec::Zstd,
            Codec::Lz4,
            Codec::None,
            Codec::Zstd,
        ] {
            let claim = already(up_to(&at, epoch));
            let opened = open_with(&store, world.clone(), claim, codec).await;
            let (db, _) = opened.unwrap();
            for round in 0..12 {
                let key = |i| store_key(FIRST_STORE, format!("{i}").as_bytes());
                for i in 0..if epoch == 0 { 0 } else { 3 } {
                    let value = db.get(&key(i)).await.unwrap().unwrap();
                    let want = format!("{epoch} ").repeat(VALUE);
                    assert!(String::read(&value).unwrap() == want, "{codec:?} {round}");
                }
                epoch += 1;
                let mut changes = Changes::default();
                for i in 0..3 {
                    let value = format!("{epoch} ").repeat(VALUE);
                    changes.push(FIRST_STORE, format!("{i}").as_bytes(), Some(&value));
                }
                let changes = changes.freeze();
                stage(&db, &at, epoch, &changes).await.unwrap();
                db.apply(epoch, &changes).await.unwrap();
                db.flush().await.unwrap();
            }
            // Somebody from outside does not need to know.
            let wal = Wal::outside(store.clone(), "wal");
            let reader = Reader::open_at("db", store.clone(), wal, Some(up_to(&at, epoch))).await;
            let value = reader
                .unwrap()
                .unwrap()
                .get(FIRST_STORE, b"0")
                .await
                .unwrap();
            let want = format!("{epoch} ").repeat(VALUE);
            assert!(String::read(&value.unwrap()).unwrap() == want);
            let merged = async {
                loop {
                    let manifest = db.db.manifest();
                    if let Some(run) = manifest.compacted().first() {
                        let used =
                            |v: &slatedb::manifest::SsTableView| v.sst.info.compression_codec;
                        let all: Vec<_> = run.sst_views().iter().map(used).collect();
                        if all.iter().all(|c| *c == codec.of_files()) {
                            return;
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            };
            let limit = Duration::from_secs(20);
            let merged = tokio::time::timeout(limit, merged).await;
            merged.unwrap_or_else(|_| panic!("no merged files with {codec:?}"));
        }
    }

    /// Like `Outbox.lean::unchecked_sends_what_has_failed`.
    #[tokio::test]
    async fn an_owner_that_was_away_does_not_start() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let at = Arc::new(Places::default());
        let output = |b: u8| [(Arc::from("destination"), Bytes::from(vec![b]))];
        let empty = FrozenChanges::default();
        let first = open(&store).await;
        let staged = stage_with(&first, &at, 1, &empty, &output(1)).await;
        staged.unwrap();
        // The second one opens the database, but then it takes long until it reaches Kafka. A third one commits meanwhile.
        let world = (store.clone(), at.clone());
        let late: Claim = Arc::new(move || {
            let (store, at) = world.clone();
            Box::pin(async move {
                let third = open_at(&store, &at, 0).await?.0;
                assert!(third.recover_output().await?.is_empty());
                stage_with(&third, &at, 1, &FrozenChanges::default(), &output(3)).await?;
                Ok(up_to(&at, 1))
            })
        });
        assert!(open_in(&store, World::real(), late).await.is_err());
        let (fourth, _) = open_at(&store, &at, 1).await.unwrap();
        let found = fourth.recover_output().await.unwrap();
        assert_eq!(found["destination"][0].data, output(3)[0].1);
    }

    /// The log of SlateDB itself is not ours (C-16).
    #[tokio::test]
    async fn state_of_an_older_version_is_refused() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let old = Db::open("db", store.clone()).await.unwrap();
        old.put(b"a", b"1").await.unwrap();
        old.close().await.unwrap();
        let at = Places::default();
        let Err(e) = open_at(&store, &at, 0).await else {
            panic!("it was opened");
        };
        assert!(e.to_string().contains("older"), "{e}");
    }

    #[tokio::test]
    async fn the_storage_of_a_sink_belongs_to_the_newest_owner() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let put = |k: &'static str, v: &'static str| (Bytes::from(k), Some(Bytes::from(v)));
        let first = open(&store).await;
        let (a, b) = (
            SinkStorage::new(first.clone(), "a"),
            SinkStorage::new(first.clone(), "ab"),
        );
        a.write([put("x1", "1"), put("x2", "2"), put("y", "3")])
            .await
            .unwrap();
        b.write([put("x3", "other")]).await.unwrap();
        a.flush().await.unwrap();
        // The next owner has everything that was durable, and locks out the first.
        let second = open(&store).await;
        let a2 = SinkStorage::new(second.clone(), "a");
        a2.write([(Bytes::from("x1"), None)]).await.unwrap();
        assert_eq!(a2.get(b"x1").await.unwrap(), None);
        assert_eq!(a2.get(b"x2").await.unwrap().unwrap(), "2");
        let mut found = Vec::new();
        let mut entries = a2.scan(b"x").await.unwrap();
        while let Some((k, v)) = entries.next().await.unwrap() {
            found.push((k, v));
        }
        assert_eq!(found, [("x2".into(), "2".into())]);
        let late = async {
            a.write([put("x2", "late")]).await?;
            a.flush().await
        };
        assert!(late.await.is_err());
        assert!(first.is_closed() && !second.is_closed());
        assert_eq!(a2.get(b"x2").await.unwrap().unwrap(), "2");
        second.close().await.unwrap();
    }

    /// The clocks of two owners are a year apart.
    #[tokio::test]
    async fn an_owner_whose_clock_is_behind_goes_on() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let at = Places::default();
        let value = "x".repeat(1 << 20);
        for epoch in 1..10 {
            let year = 365 * 24 * 3600 * 1000;
            let mut world = World::real();
            world.clock = Arc::new(DbClock {
                of: world.clock,
                ahead: AtomicI64::new(if epoch % 3 == 1 { year } else { 0 }),
            });
            let start = tokio::time::Instant::now();
            let claim = already(up_to(&at, epoch - 1));
            let (db, _) = open_in(&store, world, claim).await.unwrap();
            // More than fits into one file, so there are some, and there is also something in the log.
            let mut changes = Changes::default();
            for i in 0..20 {
                changes.push(FIRST_STORE, format!("{i}").as_bytes(), Some(&value));
            }
            stage(&db, &at, epoch, &changes.freeze()).await.unwrap();
            db.apply(epoch, &FrozenChanges::default()).await.unwrap();
            if epoch % 2 == 0 {
                db.flush().await.unwrap();
                db.close().await.unwrap();
            }
            assert!(start.elapsed() < Duration::from_secs(5), "it has waited");
        }
    }

    /// A key that is written in one checkpoint and deleted in a later one, both not applied.
    #[tokio::test]
    async fn deleted_keys_stay_deleted() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let at = Places::default();
        let db = open(&store).await;
        let all = [
            changes(&[("a", Some(1)), ("b", None), ("c", Some(1))]),
            changes(&[("a", None), ("b", Some(2)), ("c", None)]),
            changes(&[("c", Some(3))]),
        ];
        for (epoch, c) in (1..).zip(&all) {
            stage(&db, &at, epoch, c).await.unwrap();
        }
        let (db, r) = open_at(&store, &at, 3).await.unwrap();
        assert_eq!(r, recovered(3, 3));
        assert_eq!(value(&db, "a").await, None);
        assert_eq!(
            (value(&db, "b").await, value(&db, "c").await),
            (Some(2), Some(3))
        );
    }

    #[tokio::test]
    async fn a_new_owner_fences_the_old_one() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let at = Places::default();
        let old = open(&store).await;
        stage(&old, &at, 1, &changes(&[("a", Some(1))]))
            .await
            .unwrap();
        let (new, r) = open_at(&store, &at, 1).await.unwrap();
        // It can still write to the log, but nobody will name that. No file of the database has it.
        let more = changes(&[("a", Some(2))]);
        stage(&old, &Places::default(), 2, &more).await.unwrap();
        let late = async {
            old.apply(2, &more).await?;
            old.flush().await
        };
        assert!(late.await.is_err());
        assert_eq!(r, recovered(1, 1));
        assert_eq!(value(&new, "a").await, Some(1));
        assert_eq!(read(&store).await, (1, vec![("a".into(), 1)]));
    }

    #[tokio::test]
    async fn large_checkpoints_come_back() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let at = Places::default();
        let db = open(&store).await;
        let keys: Vec<String> = (0..60_000).map(|i| format!("key-{i:030}")).collect();
        let all: Vec<_> = keys
            .iter()
            .map(|k| (k.as_str(), Some(k.len() as u64)))
            .collect();
        stage(&db, &at, 1, &changes(&all)).await.unwrap();
        let (db, r) = open_at(&store, &at, 1).await.unwrap();
        assert_eq!(r, recovered(1, 1));
        assert_eq!(value(&db, &keys[59_999]).await, Some(34));
    }

    async fn read(store: &Arc<dyn ObjectStore>) -> (u64, Vec<(String, u64)>) {
        read_at(store, None).await.unwrap()
    }

    /// With what Kafka has said some time ago.
    async fn read_at(
        store: &Arc<dyn ObjectStore>,
        committed: Option<Committed>,
    ) -> Result<(u64, Vec<(String, u64)>)> {
        let wal = Wal::outside(store.clone(), "wal");
        let reader = Reader::open_at("db", store.clone(), wal, committed).await?;
        let reader = reader.context("no database")?;
        let mut scan = reader.scan(FIRST_STORE, b"").await.unwrap();
        let mut out = Vec::new();
        while let Some((k, v)) = scan.next().await.unwrap() {
            assert_eq!(
                reader.get(FIRST_STORE, &k).await.unwrap().as_ref(),
                Some(&v)
            );
            out.push((
                String::from_utf8(k.to_vec()).unwrap(),
                crate::Value::read(&v).unwrap(),
            ));
        }
        Ok((reader.epoch(), out))
    }

    #[tokio::test]
    async fn readers_see_committed_state_only() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let at = Places::default();
        let db = open(&store).await;
        let rows = |r: &[(&str, u64)]| {
            r.iter()
                .map(|(k, v)| (k.to_string(), *v))
                .collect::<Vec<_>>()
        };
        let one = changes(&[("a", Some(1)), ("c", Some(1)), ("d", Some(1))]);
        stage(&db, &at, 1, &one).await.unwrap();
        assert_eq!(read(&store).await, (0, vec![]));
        db.apply(1, &one).await.unwrap();
        db.flush().await.unwrap();
        // Checkpoint 2 has rows before, between and after the others, replaces one and deletes one.
        let two = [
            ("0", Some(2)),
            ("b", Some(2)),
            ("c", None),
            ("d", Some(2)),
            ("e", Some(2)),
        ];
        stage(&db, &at, 2, &changes(&two)).await.unwrap();
        let before = rows(&[("a", 1), ("c", 1), ("d", 1)]);
        assert_eq!(read(&store).await, (1, before.clone()));
        // They see it when it is in a file.
        db.apply(2, &changes(&two)).await.unwrap();
        assert_eq!(read(&store).await, (1, before));
        db.flush().await.unwrap();
        let want = rows(&[("0", 2), ("a", 1), ("b", 2), ("d", 2), ("e", 2)]);
        assert_eq!(read(&store).await, (2, want));
    }

    /// Whoever asks Kafka first sees everything that is committed, and nothing else (C-19).
    #[tokio::test]
    async fn readers_that_ask_kafka_see_the_last_commit() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let at = Places::default();
        let told = |epoch| read_at(&store, Some(up_to(&at, epoch)));
        assert!(told(0).await.is_err(), "there is no database");
        let db = open(&store).await;
        assert_eq!(told(0).await.unwrap(), (0, vec![]));
        let row = |k: &str, v| (k.to_string(), v);
        let changes = [
            changes(&[("a", Some(1)), ("b", Some(1))]),
            changes(&[("a", Some(2)), ("b", None)]),
            changes(&[("b", Some(3))]),
            changes(&[("a", None)]),
        ];
        let want = [
            vec![],
            vec![row("a", 1), row("b", 1)],
            vec![row("a", 2)],
            vec![row("a", 2), row("b", 3)],
            vec![row("b", 3)],
        ];
        for (epoch, c) in (1..).zip(&changes) {
            stage(&db, &at, epoch, c).await.unwrap();
        }
        for (epoch, want) in (0..).zip(&want) {
            assert_eq!(told(epoch).await.unwrap(), (epoch, want.clone()));
        }
        // Many small writes, so that the numbers of rows in the files are far ahead of those of the checkpoints.
        for _ in 0..50 {
            db.write(WriteBatch::new()).await.ok();
            db.apply(1, &changes[0]).await.unwrap();
        }
        db.apply(2, &changes[1]).await.unwrap();
        db.flush().await.unwrap();
        for (epoch, want) in (0..).zip(&want).skip(2) {
            assert_eq!(told(epoch).await.unwrap(), (epoch, want.clone()));
        }
        // What Kafka has said is older than the files.
        assert_eq!(told(1).await.unwrap(), (2, want[2].clone()));
        // There is a gap.
        let mut gap = up_to(&at, 4);
        gap.places.drain(..3);
        assert!(read_at(&store, Some(gap)).await.is_err());
        let mut rest = up_to(&at, 4);
        rest.places.drain(..2);
        assert_eq!(
            read_at(&store, Some(rest)).await.unwrap(),
            (4, want[4].clone())
        );
    }

    /// Versions with different stores take over a task in any order, and end at any point. Each store counts
    /// the records since it was added, and knows its own name.
    #[tokio::test(flavor = "multi_thread")]
    async fn stores_survive_any_order_of_versions() {
        for seed in 0..40 {
            versions(seed)
                .await
                .unwrap_or_else(|e| panic!("seed {seed}: {e:#}"));
        }
    }

    async fn versions(seed: u64) -> Result<()> {
        const NAMES: [&str; 4] = ["a", "b", "c", "d"];
        let mut random = fastrand::Rng::with_seed(seed);
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let at = Places::default();
        // What Kafka has committed.
        let (mut epoch, mut records) = (0, 0u64);
        // For each store: records when it was added, and what it should have counted by now.
        let mut want: BTreeMap<&str, (u64, u64)> = BTreeMap::new();
        for _ in 0..25 {
            let names: Vec<_> = NAMES.into_iter().filter(|_| random.u8(..4) > 0).collect();
            let infos: Vec<_> = (names.iter())
                .map(|n| StoreInfo::new(*n, crate::KeySchema::Text, crate::ValueSchema::Text))
                .collect();
            let (db, _) = open_at(&store, &at, epoch).await?;
            let gap = |n: &&&str| want.get(**n).is_some_and(|(at, n)| at + n < records);
            // A store that had everything must not come back with a gap.
            let lost = names
                .iter()
                .filter(gap)
                .any(|n| want[n].0 == 0 && want[n].1 > 0);
            let opened = match db.open_stores(epoch, &infos).await {
                Ok(opened) => opened,
                Err(_) if lost => continue,
                Err(e) => return Err(e),
            };
            ensure!(!lost, "a store with a gap was opened");
            for n in names.iter().filter(gap).copied().collect::<Vec<_>>() {
                want.remove(n);
            }
            let mut counts = Vec::new();
            for (name, id) in names.iter().zip(&opened.ids) {
                let is_new = opened.new.iter().any(|n| n == name);
                // If nothing was committed since it was added, that may be lost.
                let seen = want.get(name).map(|w| w.1);
                let right = if is_new {
                    seen.unwrap_or(0) == 0
                } else {
                    seen.is_some()
                };
                ensure!(right, "{name} is new: {is_new}, but has seen {seen:?}");
                let (_, want) = *want.entry(name).or_insert((records, 0));
                let get = async |key: &str| db.get(&store_key(*id, key.as_bytes())).await;
                let count = (get("count").await?)
                    .map_or(Ok(0), |v| v.as_ref().try_into().map(u64::from_be_bytes))?;
                ensure!(count == want, "{name} has {count}, not {want}");
                let owner = get("name").await?;
                let right = owner.is_none_or(|o| o == name.as_bytes());
                ensure!(right, "{name} sees data of another store");
                counts.push(count);
            }
            for _ in 0..random.u8(..4) {
                let n = random.u64(1..5);
                let mut changes = Changes::default();
                for ((name, id), count) in names.iter().zip(&opened.ids).zip(&mut counts) {
                    *count += n;
                    changes.push(*id, b"count", Some(&*count));
                    changes.push(*id, b"name", Some(&name.to_string()));
                }
                let changes = changes.freeze();
                if random.u8(..8) == 0 {
                    break; // before the stage
                }
                stage(&db, &at, epoch + 1, &changes).await?;
                if random.u8(..8) == 0 {
                    break; // before the commit
                }
                (epoch, records) = (epoch + 1, records + n);
                for name in &names {
                    want.get_mut(name).expect("it is open").1 += n;
                }
                if random.u8(..8) == 0 {
                    break; // before the apply
                }
                db.apply(epoch, &changes).await?;
            }
            if random.bool() {
                db.flush().await?;
                db.close().await?;
            }
        }
        Ok(())
    }
}
