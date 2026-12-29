//! The database of a task, and how it stays in step with Kafka.
//!
//! A checkpoint has two steps:
//!
//! 1. `TaskDb::stage_with_output` writes all changes to the database as one redo record.
//! 2. The Kafka transaction commits output and input offsets, and the number of the checkpoint.
//!
//! Every few checkpoints, `TaskDb::apply` writes the changes to the actual keys and removes the redo
//! records. A key that changed in each checkpoint is written only once then.
//!
//! After a crash, `TaskDb::recover` looks at what Kafka has committed. It applies the redo records of
//! committed checkpoints and drops the others. So the actual keys only ever contain committed state.
//! A [`Reader`] sees them together with the redo records that are known to be committed.

use std::collections::BTreeMap;
use std::ops::{Bound, Range};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering::Relaxed};
use std::time::Duration;

use anyhow::{Context, bail};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use chrono::{DateTime, TimeDelta, Utc};
use futures::StreamExt;
use parking_lot::Mutex;
use slatedb::IterationOrder;
use slatedb::admin::Admin;
use slatedb::config::{
    CompactorOptions, DbReaderOptions, GarbageCollectorDirectoryOptions, GarbageCollectorOptions,
    ScanOptions, Settings,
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

use crate::registry::{OpenStores, Registry};
use crate::sink::Pending;
use crate::store::{KeyRange, StateStore};
use crate::topology::StoreInfo;
use crate::world::World;
use crate::{Result, Value};

/// First byte of every key: 0 for the runtime, then one number per store.
const META: u8 = 0;
pub(crate) const FIRST_STORE: u8 = 1;

const APPLIED: &[u8] = &[META, b'a'];
const COMMITTED: &[u8] = &[META, b'c'];
const REDO: &[u8] = &[META, b'r'];
const OUTBOX: &[u8] = &[META, b'q'];
const STORES: &[u8] = &[META, b's'];
const SINKS: &[u8] = &[META, b'k'];
/// Changes with each write, so the database knows when the last one was.
const WRITTEN: &[u8] = &[META, b'w'];
const REDO_CHUNK: usize = 1 << 20;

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

fn redo_key(epoch: u64, chunk: u32) -> Bytes {
    let mut key = BytesMut::from(REDO);
    key.put_u64(epoch);
    key.put_u32(chunk);
    key.freeze()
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

    fn decode(buf: Bytes) -> Result<Self> {
        let mut entries = Vec::new();
        let mut at = 0;
        while at < buf.len() {
            let mut header = buf
                .get(at..at + ENTRY_HEADER)
                .context("redo record is cut off")?;
            let key = at + ENTRY_HEADER..at + ENTRY_HEADER + header.get_u32() as usize;
            let len = header.get_u32() as usize;
            at = key.end + len.saturating_sub(1);
            entries.push((key.clone(), (len > 0).then_some(key.end..at)));
        }
        if at != buf.len() {
            bail!("redo record is cut off");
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
    /// Runs compactions, so that they do not get in the way of processing.
    pub background: Handle,
    pub block_cache: Arc<dyn DbCache>,
    pub block_cache_id: u64,
    pub world: World,
    /// Memory for what is not in a file yet.
    pub share: u64,
}

/// SlateDB refuses whatever seems to be older than what it has. So the clock of a database must not be behind that of
/// whoever has written to it before, no matter which of them is right (S-24).
#[derive(Debug)]
struct DbClock {
    of: Arc<dyn SystemClock>,
    /// Milliseconds.
    ahead: AtomicI64,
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

#[derive(Clone)]
pub(crate) struct TaskDb {
    db: Db,
    /// Keys of the redo records that are not applied yet.
    redo: Arc<Mutex<Vec<Bytes>>>,
}

impl TaskDb {
    /// Opens the database and fences whoever had it open before.
    pub async fn open(path: &str, store: Arc<dyn ObjectStore>, options: DbOptions) -> Result<Self> {
        let world = &options.world;
        let files = &world.files;
        let delete = GarbageCollectorDirectoryOptions {
            interval: Some(files.delete_every),
            min_age: files.keep,
            dry_run: false,
        };
        // What was just written is in our own memory too, so only what helps to find something else goes into the cache.
        let cache = [CacheTarget::Index, CacheTarget::Filters];
        let cache = BlockCachePolicy::default().with_flush_targets(&cache);
        let bytes = files.bytes.min((options.share as usize).max(256 << 10));
        let settings = Settings {
            // Only checkpoints decide when to write.
            flush_interval: None,
            manifest_poll_interval: Duration::from_secs(5),
            l0_sst_size_bytes: bytes,
            // Whoever writes faster has to wait. Each of them needs several times its size in memory.
            max_unflushed_bytes: bytes * 3,
            compactor_options: None,
            garbage_collector_options: Some(GarbageCollectorOptions {
                manifest_options: Some(delete),
                wal_options: Some(delete),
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
        let open = || {
            let (store, background) = (store.clone(), options.background.clone());
            let compactor = CompactorBuilder::new(path, store.clone())
                .with_options(CompactorOptions {
                    poll_interval: files.compact_every,
                    ..Default::default()
                })
                .with_system_clock(clock.clone())
                .with_seed(world.seed())
                .with_runtime(background.clone());
            Db::builder(path, store)
                .with_system_clock(clock.clone())
                .with_seed(world.seed())
                .with_settings(settings.clone())
                .with_compactor_builder(compactor)
                .with_gc_runtime(background)
                .with_db_cache(options.block_cache.clone(), options.block_cache_id)
                .with_block_cache_policy(cache.clone())
                .build()
        };
        let started = clock.now().timestamp_millis();
        let mut db = open().await;
        let last = match &db {
            Ok(db) => {
                let written = db.get_key_value(WRITTEN).await?;
                last_time(&db.manifest()).max(written.map(|kv| kv.create_ts))
            }
            // Maybe because of the clock.
            Err(_) => {
                let admin = Admin::builder(path, store.clone()).build();
                let manifest = admin.read_manifest(None).await?;
                manifest.as_ref().and_then(last_time)
            }
        };
        // Without entries, it is the lowest of all numbers.
        if let Some(last) = last.filter(|t| *t > started) {
            let behind = last - started;
            if behind > 1000 {
                let behind = Duration::from_millis(behind as u64);
                tracing::warn!("{path}: the clock is {behind:?} behind that of the last owner");
            }
            clock.ahead.store(behind, Relaxed);
            // It may have written files with the old time already, which nobody accepts.
            if let Ok(db) = db {
                let _ = db.close().await;
            }
            db = open().await;
        }
        Ok(TaskDb {
            db: db?,
            redo: Arc::default(),
        })
    }

    /// Not durable before the next [`flush`](Self::flush).
    async fn write(&self, mut batch: WriteBatch) -> Result<()> {
        batch.put(WRITTEN, []);
        let mut write = std::pin::pin!(self.db.write(batch));
        // If there is too much that is not in a file yet, SlateDB lets each write wait for the oldest part of it. That does
        // not become a file before it is flushed, and nobody else would do that (S-25).
        let mut wait = Duration::from_millis(10);
        loop {
            match tokio::time::timeout(wait, &mut write).await {
                Ok(done) => return done.map(drop).map_err(Into::into),
                Err(_) => self.flush().await?,
            }
            wait = (wait * 2).min(Duration::from_secs(1));
        }
    }

    /// Brings the database to the checkpoint that Kafka has committed, 0 for none. Fails if somebody else has
    /// opened it since: then `committed` is not about what is in here (C-13).
    pub async fn recover(&self, committed: u64) -> Result<Recovered> {
        let applied = number(self.db.get(APPLIED).await?)?;
        let mut result = Recovered {
            applied: 0,
            dropped: 0,
        };
        let mut records = read_redo(self.db.scan_prefix(REDO, ..).await?).await?;
        let uncommitted = records.split_off(&(committed + 1));
        let mut batch = WriteBatch::new();
        for (epoch, record) in &records {
            if *epoch != applied + result.applied + 1 {
                break;
            }
            FrozenChanges::decode(record.data.clone())?.write(&mut batch);
            result.applied += 1;
        }
        if applied + result.applied != committed || result.applied < records.len() as u64 {
            bail!(
                "the state is at checkpoint {} but Kafka has committed {committed}: one of them was \
                 changed or deleted from outside",
                applied + result.applied
            );
        }
        result.dropped = uncommitted.len() as u64;
        batch.put(APPLIED, committed.to_be_bytes());
        batch.put(COMMITTED, committed.to_be_bytes());
        for key in (records.values().chain(uncommitted.values())).flat_map(|r| &r.keys) {
            batch.delete(key);
        }
        // Also if there is nothing to change: only this write shows that the database is still our own.
        self.write(batch).await?;
        self.flush().await?;
        Ok(result)
    }

    /// Keeps the outbox records of committed checkpoints, independent of applying ordinary state. After
    /// `recover`, which makes sure that they are what was committed (O-39).
    pub(crate) async fn recover_output(
        &self,
        committed: u64,
    ) -> Result<BTreeMap<String, Vec<Pending>>> {
        let mut scan = self.db.scan_prefix(OUTBOX, ..).await?;
        let mut drop = WriteBatch::new();
        let mut by_sink = BTreeMap::<String, Vec<Pending>>::new();
        let mut chunks = BytesMut::new();
        let mut current: Option<(u64, String, u32)> = None;
        while let Some(kv) = scan.next().await? {
            let (epoch, name, part) = outbox_parts(&kv.key)?;
            if epoch > committed {
                drop.delete(kv.key);
                continue;
            }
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
        if !drop.is_empty() {
            self.write(drop).await?;
        }
        Ok(by_sink)
    }

    pub(crate) async fn forget_output(&self, name: &str, batch: &Pending) -> Result<()> {
        let mut deletes = WriteBatch::new();
        for i in 0..batch.data.len().div_ceil(REDO_CHUNK) {
            deletes.delete(outbox_key(batch.epoch, name, i));
        }
        // If this is not durable yet and the task crashes, the position suppresses a replay.
        self.write(deletes).await
    }

    /// Makes the changes of a checkpoint durable. All checkpoints before it have to be committed.
    #[cfg(test)]
    pub async fn stage(&self, epoch: u64, changes: &FrozenChanges) -> Result<()> {
        self.stage_with_output(epoch, changes, &[]).await
    }

    pub(crate) async fn stage_with_output(
        &self,
        epoch: u64,
        changes: &FrozenChanges,
        output: &[(Arc<str>, Bytes)],
    ) -> Result<()> {
        let mut batch = WriteBatch::new();
        for (name, data) in output {
            for i in 0..data.len().div_ceil(REDO_CHUNK) {
                let at = i * REDO_CHUNK;
                batch.put_bytes(
                    outbox_key(epoch, name, i),
                    data.slice(at..data.len().min(at + REDO_CHUNK)),
                );
            }
        }
        let mut keys = Vec::new();
        // Without changes there is still an empty record: recovery has to find each checkpoint.
        for i in 0..changes.buf.len().div_ceil(REDO_CHUNK).max(1) {
            let at = i * REDO_CHUNK;
            let end = changes.buf.len().min(at + REDO_CHUNK);
            let key = redo_key(epoch, i as u32);
            batch.put_bytes(key.clone(), changes.buf.slice(at..end));
            keys.push(key);
        }
        batch.put(COMMITTED, (epoch - 1).to_be_bytes());
        self.write(batch).await?;
        self.flush().await?;
        self.redo.lock().extend(keys);
        Ok(())
    }

    /// Writes the changes of all checkpoints up to `epoch` to the actual keys. The checkpoints have to
    /// be committed. This becomes durable with the next [`stage`](Self::stage); until then the redo
    /// records cover it.
    pub async fn apply(&self, epoch: u64, changes: &FrozenChanges) -> Result<()> {
        let mut batch = WriteBatch::new();
        changes.write(&mut batch);
        batch.put(APPLIED, epoch.to_be_bytes());
        batch.put(COMMITTED, epoch.to_be_bytes());
        for key in std::mem::take(&mut *self.redo.lock()) {
            batch.delete(key);
        }
        self.write(batch).await
    }

    /// Lets readers know that the last checkpoint is committed. Otherwise the next one does that.
    pub async fn publish(&self, epoch: u64) -> Result<()> {
        let mut batch = WriteBatch::new();
        batch.put(COMMITTED, epoch.to_be_bytes());
        self.write(batch).await?;
        self.flush().await
    }

    /// Finds the IDs of these stores, and gives new ones to those that are not in the database yet. Fails if
    /// one of them has missed records (S-18 in `docs/spec`). `epoch` is the last committed checkpoint.
    pub async fn open_stores(&self, epoch: u64, stores: &[StoreInfo]) -> Result<OpenStores> {
        let before = registry(self.get(STORES).await?)?;
        let (now, opened) = before.open(epoch, stores)?;
        if now != before {
            // Becomes durable before anything that is written under a new ID.
            let mut batch = WriteBatch::new();
            batch.put(STORES, serde_json::to_vec(&now)?);
            self.write(batch).await?;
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
        store: &mut dyn StateStore,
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

    /// Loads everything that somebody has asked for in vain. Returns how many entries there were.
    pub async fn load_missing(
        &self,
        id: u8,
        store: &mut dyn StateStore,
        parallel: usize,
    ) -> Result<u64> {
        let mut count = 0;
        for mut range in store.want_missing() {
            let KeyRange { from, to, limit } = &range;
            let mut left = limit.unwrap_or(usize::MAX);
            let from = Bound::Included(store_key(id, from));
            let to = match to {
                Some(to) => Bound::Excluded(store_key(id, to)),
                // The registry never gives out the last ID.
                None => Bound::Excluded(Bytes::copy_from_slice(&[id + 1])),
            };
            let mut entries = self.db.scan((from, to)).await?;
            while let Some(kv) = entries.next().await? {
                store.loaded_entry(&kv.key[1..], &kv.value)?;
                count += 1;
                left -= 1;
                if left == 0 {
                    // Up to here, and not further.
                    range.to = Some([&kv.key[1..], &[0]].concat().into());
                    break;
                }
            }
            store.loaded_range(range);
        }
        Ok(count + self.load_wanted(id, store, parallel).await?)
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

    pub async fn flush(&self) -> Result<()> {
        Ok(self.db.flush().await?)
    }

    /// Another owner has taken over, or it was closed.
    pub(crate) fn is_closed(&self) -> bool {
        self.db.status().close_reason.is_some()
    }

    pub async fn close(self) -> Result<()> {
        Ok(self.db.close().await?)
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

    /// Waits until everything that was written is durable. Fails if the task has another owner.
    pub async fn flush(&self) -> Result<()> {
        self.db.flush().await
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

/// Checkpoints that were found at the start.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Recovered {
    pub applied: u64,
    /// Checkpoints that Kafka had not committed.
    pub dropped: u64,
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

#[derive(Default)]
struct RedoRecord {
    keys: Vec<Bytes>,
    data: Bytes,
}

/// Redo records by checkpoint.
async fn read_redo(mut it: DbIterator) -> Result<BTreeMap<u64, RedoRecord>> {
    let mut records: BTreeMap<u64, RedoRecord> = BTreeMap::new();
    while let Some(kv) = it.next().await? {
        let epoch = kv.key.slice(REDO.len()..).get_u64();
        let record = records.entry(epoch).or_default();
        record.data = match record.data.is_empty() {
            true => kv.value,
            false => [&record.data[..], &kv.value].concat().into(),
        };
        record.keys.push(kv.key);
    }
    Ok(records)
}

/// Committed state of a task, as of when it was opened. Reading writes nothing to object storage and
/// does not disturb the owner.
pub struct Reader {
    db: DbReader,
    /// Changes that are not in the actual keys yet.
    recent: BTreeMap<Bytes, Option<Bytes>>,
    epoch: u64,
    stores: Registry,
}

impl Reader {
    pub async fn open(path: &str, store: Arc<dyn ObjectStore>) -> Result<Self> {
        let options = DbReaderOptions {
            // One state for as long as the reader lives.
            manifest_poll_interval: Duration::from_secs(24 * 3600),
            checkpoint_lifetime: Duration::from_secs(72 * 3600),
            ..Default::default()
        };
        let db = DbReader::builder(path, store)
            .with_reader_mode(DbReaderMode::FollowLatest)
            .with_options(options)
            .build()
            .await?;
        let epoch = number(db.get(COMMITTED).await?)?;
        let mut recent = BTreeMap::new();
        for (_, record) in read_redo(db.scan_prefix(REDO, ..).await?)
            .await?
            .range(..=epoch)
        {
            recent.extend(FrozenChanges::decode(record.data.clone())?.iter());
        }
        let stores = registry(db.get(STORES).await?)?;
        Ok(Reader {
            db,
            recent,
            epoch,
            stores,
        })
    }

    /// The checkpoint that this state belongs to.
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// The ID of a store, and its types. `None` if this task has not started with it yet.
    pub fn store(&self, name: &str) -> Option<(u8, &StoreInfo)> {
        self.stores.find(name)
    }

    pub async fn get(&self, store: u8, key: &[u8]) -> Result<Option<Bytes>> {
        let key = store_key(store, key);
        match self.recent.get(&key) {
            Some(value) => Ok(value.clone()),
            None => Ok(self.db.get(key).await?),
        }
    }

    /// All entries of a store whose key starts with `prefix`, in the order of the keys.
    pub async fn scan(&self, store: u8, prefix: &[u8]) -> Result<Scan<'_>> {
        let prefix = store_key(store, prefix);
        let recent = self.recent.range(prefix.clone()..);
        let mut db = self.db.scan_prefix(prefix.clone(), ..).await?;
        let next = db.next().await?.map(|kv| (kv.key, kv.value));
        Ok(Scan {
            db,
            next,
            recent: recent.peekable(),
            prefix,
        })
    }
}

pub struct Scan<'a> {
    db: DbIterator,
    next: Option<(Bytes, Bytes)>,
    recent: std::iter::Peekable<std::collections::btree_map::Range<'a, Bytes, Option<Bytes>>>,
    prefix: Bytes,
}

impl Scan<'_> {
    pub async fn next(&mut self) -> Result<Option<(Bytes, Bytes)>> {
        loop {
            let recent = self
                .recent
                .peek()
                .filter(|(k, _)| k.starts_with(&self.prefix));
            let (key, value) = match (&self.next, recent) {
                (None, None) => return Ok(None),
                (Some((k, _)), Some((r, _))) if k < r => self.advance().await?,
                (Some(_), None) => self.advance().await?,
                (next, Some((r, value))) => {
                    let (same, entry) = (
                        next.as_ref().is_some_and(|(k, _)| k == *r),
                        ((*r).clone(), (*value).clone()),
                    );
                    self.recent.next();
                    if same {
                        self.advance().await?;
                    }
                    entry
                }
            };
            if let Some(value) = value {
                return Ok(Some((key.slice(1..), value)));
            }
        }
    }

    async fn advance(&mut self) -> Result<(Bytes, Option<Bytes>)> {
        let next = self.db.next().await?.map(|kv| (kv.key, kv.value));
        let (key, value) = std::mem::replace(&mut self.next, next).context("at the end")?;
        Ok((key, Some(value)))
    }
}

#[cfg(test)]
mod tests {
    use anyhow::ensure;
    use slatedb::db_cache::foyer::FoyerCache;
    use slatedb::object_store::memory::InMemory;

    use super::*;

    async fn open(store: &Arc<dyn ObjectStore>) -> TaskDb {
        open_in(store, World::real()).await
    }

    async fn open_in(store: &Arc<dyn ObjectStore>, world: World) -> TaskDb {
        let options = DbOptions {
            background: Handle::current(),
            block_cache: Arc::new(FoyerCache::new()),
            block_cache_id: 0,
            world,
            share: 1 << 30,
        };
        TaskDb::open("db", store.clone(), options).await.unwrap()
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

    fn recovered(applied: u64, dropped: u64) -> Recovered {
        Recovered { applied, dropped }
    }

    /// SlateDB lets writes wait if too much is not in a file yet, and nobody else would flush it.
    #[tokio::test(start_paused = true)]
    async fn nobody_waits_forever_for_a_flush() {
        for seed in 0..40 {
            let mut random = fastrand::Rng::with_seed(seed);
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let mut world = World::real();
            world.files.bytes = random.usize(100..3000);
            let db = open_in(&store, world).await;
            db.recover(0).await.unwrap();
            for epoch in 1..=60 {
                let names: Vec<_> = (0..random.usize(..60))
                    .map(|i| format!("key {i}"))
                    .collect();
                let all = names.iter().map(|k| (&k[..], Some(epoch)));
                let all = changes(&all.collect::<Vec<_>>());
                let some = async {
                    // Without a checkpoint that would flush.
                    for _ in 0..random.usize(1..4) {
                        db.apply(epoch - 1, &all).await.unwrap();
                    }
                    db.stage(epoch, &all).await.unwrap();
                };
                let limit = Duration::from_secs(60);
                tokio::time::timeout(limit, some).await.expect("it waits");
            }
        }
    }

    /// Stops at every point and starts again from what is in the object store.
    #[tokio::test]
    async fn recovers_from_a_crash_at_any_point() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let db = open(&store).await;
        assert_eq!(db.recover(0).await.unwrap(), recovered(0, 0));
        let one = changes(&[("a", Some(1)), ("b", Some(1))]);
        db.stage(1, &one).await.unwrap();

        // Crash before Kafka committed.
        let db = open(&store).await;
        assert_eq!(db.recover(0).await.unwrap(), recovered(0, 1));
        assert_eq!(value(&db, "a").await, None);
        db.stage(1, &one).await.unwrap();

        // Crash after Kafka committed.
        let db = open(&store).await;
        assert_eq!(db.recover(1).await.unwrap(), recovered(1, 0));
        assert_eq!(value(&db, "a").await, Some(1));

        // Several checkpoints that are not applied, the last one not committed.
        db.stage(2, &changes(&[("a", Some(2)), ("b", None)]))
            .await
            .unwrap();
        db.stage(3, &changes(&[("a", Some(3))])).await.unwrap();
        db.stage(4, &changes(&[])).await.unwrap();
        db.stage(5, &changes(&[("a", Some(5))])).await.unwrap();
        let db = open(&store).await;
        assert_eq!(db.recover(4).await.unwrap(), recovered(3, 1));
        assert_eq!(
            (value(&db, "a").await, value(&db, "b").await),
            (Some(3), None)
        );

        // Crash after changes were applied, but before that was durable.
        db.stage(5, &changes(&[("a", Some(6))])).await.unwrap();
        db.stage(6, &changes(&[("b", Some(6))])).await.unwrap();
        db.apply(6, &changes(&[("a", Some(6)), ("b", Some(6))]))
            .await
            .unwrap();
        let db = open(&store).await;
        assert_eq!(db.recover(6).await.unwrap(), recovered(2, 0));
        assert_eq!(
            (value(&db, "a").await, value(&db, "b").await),
            (Some(6), Some(6))
        );

        // A clean end.
        db.close().await.unwrap();
        let db = open(&store).await;
        assert_eq!(db.recover(6).await.unwrap(), recovered(0, 0));
        // Offsets that were deleted or moved from outside.
        assert!(db.recover(5).await.is_err());
        assert!(db.recover(0).await.is_err());
        assert!(db.recover(7).await.is_err());
    }

    #[tokio::test]
    async fn outbox_survives_apply_and_discards_uncommitted_checkpoints() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let db = open(&store).await;
        let empty = FrozenChanges::default();
        db.stage(1, &empty).await.unwrap();
        db.apply(1, &empty).await.unwrap();
        let output = [(
            Arc::from("destination"),
            Bytes::from(vec![4; REDO_CHUNK + 1]),
        )];
        db.stage_with_output(2, &empty, &output).await.unwrap();
        db.apply(2, &empty).await.unwrap();
        db.stage_with_output(3, &empty, &output).await.unwrap();
        db.close().await.unwrap();
        let db = open(&store).await;
        db.recover(2).await.unwrap();
        let saved = db.recover_output(2).await.unwrap();
        let items = &saved["destination"];
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].epoch, 2);
        assert_eq!(items[0].data, output[0].1);
        db.forget_output("destination", &items[0]).await.unwrap();
        db.flush().await.unwrap();
        db.close().await.unwrap();
        let db = open(&store).await;
        assert!(db.recover_output(2).await.unwrap().is_empty());
        db.close().await.unwrap();
    }

    /// Like `Outbox.lean::unchecked_sends_what_has_failed`.
    #[tokio::test]
    async fn an_owner_that_was_away_does_not_start() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let empty = FrozenChanges::default();
        let output = |b: u8| [(Arc::from("destination"), Bytes::from(vec![b]))];
        let first = open(&store).await;
        first
            .stage_with_output(1, &empty, &output(1))
            .await
            .unwrap();
        // The second one opens the database, but then it takes long until it reaches Kafka.
        let second = open(&store).await;
        let third = open(&store).await;
        third.recover(0).await.unwrap();
        assert!(third.recover_output(0).await.unwrap().is_empty());
        third
            .stage_with_output(1, &empty, &output(3))
            .await
            .unwrap();
        // Now Kafka says that checkpoint 1 is committed. The second one has only seen the first attempt.
        assert!(second.recover(1).await.is_err());
        let fourth = open(&store).await;
        fourth.recover(1).await.unwrap();
        let found = fourth.recover_output(1).await.unwrap();
        assert_eq!(found["destination"][0].data, output(3)[0].1);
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
        let value = "x".repeat(1 << 20);
        for epoch in 1..10 {
            let year = 365 * 24 * 3600 * 1000;
            let mut world = World::real();
            world.clock = Arc::new(DbClock {
                of: world.clock,
                ahead: AtomicI64::new(if epoch % 3 == 1 { year } else { 0 }),
            });
            let db = open_in(&store, world).await;
            let start = tokio::time::Instant::now();
            assert_eq!(db.recover(epoch - 1).await.unwrap().dropped, 0);
            // More than fits into one file, so there are some, and there is also something in the log.
            let mut changes = Changes::default();
            for i in 0..20 {
                changes.push(FIRST_STORE, format!("{i}").as_bytes(), Some(&value));
            }
            db.stage(epoch, &changes.freeze()).await.unwrap();
            db.apply(epoch, &FrozenChanges::default()).await.unwrap();
            assert!(start.elapsed() < Duration::from_secs(5), "it has waited");
            match epoch % 2 {
                0 => db.close().await.unwrap(),
                _ => db.publish(epoch).await.unwrap(),
            }
        }
    }

    /// A key that is written in one checkpoint and deleted in a later one, both not applied.
    #[tokio::test]
    async fn deleted_keys_stay_deleted() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let db = open(&store).await;
        db.stage(1, &changes(&[("a", Some(1)), ("b", None), ("c", Some(1))]))
            .await
            .unwrap();
        db.stage(2, &changes(&[("a", None), ("b", Some(2)), ("c", None)]))
            .await
            .unwrap();
        db.stage(3, &changes(&[("c", Some(3))])).await.unwrap();
        let db = open(&store).await;
        assert_eq!(db.recover(3).await.unwrap(), recovered(3, 0));
        assert_eq!(value(&db, "a").await, None);
        assert_eq!(
            (value(&db, "b").await, value(&db, "c").await),
            (Some(2), Some(3))
        );
    }

    #[tokio::test]
    async fn a_new_owner_fences_the_old_one() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let old = open(&store).await;
        old.stage(1, &changes(&[("a", Some(1))])).await.unwrap();
        let new = open(&store).await;
        assert!(old.stage(2, &changes(&[("a", Some(2))])).await.is_err());
        assert_eq!(new.recover(1).await.unwrap(), recovered(1, 0));
        assert_eq!(value(&new, "a").await, Some(1));
    }

    #[tokio::test]
    async fn large_checkpoints_are_split() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let db = open(&store).await;
        let keys: Vec<String> = (0..60_000).map(|i| format!("key-{i:030}")).collect();
        let all: Vec<_> = keys
            .iter()
            .map(|k| (k.as_str(), Some(k.len() as u64)))
            .collect();
        let c = changes(&all);
        assert!(c.buf.len() > 2 * REDO_CHUNK);
        db.stage(1, &c).await.unwrap();
        let db = open(&store).await;
        assert_eq!(db.recover(1).await.unwrap(), recovered(1, 0));
        assert_eq!(value(&db, &keys[59_999]).await, Some(34));
    }

    async fn read(store: &Arc<dyn ObjectStore>) -> (u64, Vec<(String, u64)>) {
        let reader = Reader::open("db", store.clone()).await.unwrap();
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
        (reader.epoch(), out)
    }

    #[tokio::test]
    async fn readers_see_committed_state_only() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let db = open(&store).await;
        let rows = |r: &[(&str, u64)]| {
            r.iter()
                .map(|(k, v)| (k.to_string(), *v))
                .collect::<Vec<_>>()
        };
        let one = changes(&[("a", Some(1)), ("c", Some(1)), ("d", Some(1))]);
        db.stage(1, &one).await.unwrap();
        assert_eq!(read(&store).await, (0, vec![]));
        db.apply(1, &one).await.unwrap();
        // Checkpoint 2 has rows before, between and after the others, replaces one and deletes one.
        let two = [
            ("0", Some(2)),
            ("b", Some(2)),
            ("c", None),
            ("d", Some(2)),
            ("e", Some(2)),
        ];
        db.stage(2, &changes(&two)).await.unwrap();
        assert_eq!(
            read(&store).await,
            (1, rows(&[("a", 1), ("c", 1), ("d", 1)]))
        );
        // The next checkpoint tells that this one is committed.
        db.stage(3, &changes(&[("a", Some(3))])).await.unwrap();
        let want = rows(&[("0", 2), ("a", 1), ("b", 2), ("d", 2), ("e", 2)]);
        assert_eq!(read(&store).await, (2, want));
        db.publish(3).await.unwrap();
        let want = rows(&[("0", 2), ("a", 3), ("b", 2), ("d", 2), ("e", 2)]);
        assert_eq!(read(&store).await, (3, want));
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
        // What Kafka has committed.
        let (mut epoch, mut records) = (0, 0u64);
        // For each store: records when it was added, and what it should have counted by now.
        let mut want: BTreeMap<&str, (u64, u64)> = BTreeMap::new();
        for _ in 0..25 {
            let names: Vec<_> = NAMES.into_iter().filter(|_| random.u8(..4) > 0).collect();
            let infos: Vec<_> = (names.iter())
                .map(|n| StoreInfo::new(*n, crate::KeySchema::Text, crate::ValueSchema::Text))
                .collect();
            let db = open(&store).await;
            db.recover(epoch).await?;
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
                db.stage(epoch + 1, &changes).await?;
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
                db.close().await?;
            }
        }
        Ok(())
    }
}
