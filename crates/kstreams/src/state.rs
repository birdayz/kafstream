//! The database of a task, and how it stays in step with Kafka.
//!
//! A checkpoint has three steps:
//!
//! 1. [`TaskDb::stage`] writes all changes to the database as one redo record.
//! 2. The Kafka transaction commits output and input offsets, and the number of the checkpoint.
//! 3. [`TaskDb::apply`] writes the changes to the actual keys and removes the redo record.
//!
//! After a crash, [`TaskDb::recover`] looks at what Kafka has committed. If the redo record belongs to
//! a committed checkpoint it is applied, otherwise it is dropped. The actual keys only ever contain
//! committed state, so anyone can read them at any time.

use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, bail};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use slatedb::config::{CompactorOptions, Settings};
use slatedb::db_cache::DbCache;
use slatedb::object_store::ObjectStore;
use slatedb::{CompactorBuilder, Db, DbReader, DbReaderMode, WriteBatch};
use tokio::runtime::Handle;

use crate::Result;
use crate::store::encode;

/// First byte of every key: 0 for the runtime, then one number per store.
const META: u8 = 0;
pub const FIRST_STORE: u8 = 1;

const APPLIED: &[u8] = &[META, b'a'];
const REDO: &[u8] = &[META, b'r'];
const REDO_CHUNK: usize = 1 << 20;

fn redo_key(epoch: u64, chunk: u32) -> Bytes {
    let mut key = BytesMut::from(REDO);
    key.put_u64(epoch);
    key.put_u32(chunk);
    key.freeze()
}

/// Database key of an entry in a store.
pub fn store_key(store: u8, key: &[u8]) -> Bytes {
    let mut out = BytesMut::with_capacity(1 + key.len());
    out.put_u8(store);
    out.put_slice(key);
    out.freeze()
}

/// The changes of one checkpoint: database keys and new values, `None` for deleted.
#[derive(Default)]
pub struct Changes {
    /// Per entry: key length, value length + 1 or 0 for deleted, key, value.
    buf: BytesMut,
    entries: Vec<(Range<usize>, Option<Range<usize>>)>,
}

const ENTRY_HEADER: usize = 8;

impl Changes {
    pub(crate) fn push(&mut self, store: u8, key: &[u8], value: Option<&impl prost::Message>) {
        let at = self.buf.len();
        self.buf.put_u32(1 + key.len() as u32);
        self.buf.put_u32(0);
        self.buf.put_u8(store);
        self.buf.put_slice(key);
        let key = at + ENTRY_HEADER..self.buf.len();
        let value = value.map(|v| {
            encode(&mut self.buf, v);
            key.end..self.buf.len()
        });
        let len = value.as_ref().map_or(0, |v| v.len() as u32 + 1);
        self.buf[at + 4..at + 8].copy_from_slice(&len.to_be_bytes());
        self.entries.push((key, value));
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn bytes(&self) -> usize {
        self.buf.len()
    }

    pub fn freeze(self) -> FrozenChanges {
        FrozenChanges {
            buf: self.buf.freeze(),
            entries: self.entries,
        }
    }
}

#[derive(Default)]
pub struct FrozenChanges {
    buf: Bytes,
    entries: Vec<(Range<usize>, Option<Range<usize>>)>,
}

impl FrozenChanges {
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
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

    fn chunks(&self) -> u32 {
        self.buf.len().div_ceil(REDO_CHUNK) as u32
    }
}

#[derive(Clone)]
pub struct DbOptions {
    /// Runs compactions, so that they do not get in the way of processing.
    pub background: Handle,
    pub block_cache: Arc<dyn DbCache>,
    pub block_cache_id: u64,
}

#[derive(Clone)]
pub struct TaskDb {
    db: Db,
}

impl TaskDb {
    /// Opens the database and fences whoever had it open before.
    pub async fn open(path: &str, store: Arc<dyn ObjectStore>, options: DbOptions) -> Result<Self> {
        let settings = Settings {
            // Only checkpoints decide when to write.
            flush_interval: None,
            manifest_poll_interval: Duration::from_secs(5),
            compactor_options: None,
            ..Default::default()
        };
        let compactor = CompactorBuilder::new(path, store.clone())
            .with_options(CompactorOptions::default())
            .with_runtime(options.background.clone());
        let db = Db::builder(path, store)
            .with_settings(settings)
            .with_compactor_builder(compactor)
            .with_gc_runtime(options.background)
            .with_db_cache(options.block_cache, options.block_cache_id)
            .build()
            .await?;
        Ok(TaskDb { db })
    }

    /// Brings the database to the checkpoint that Kafka has committed, 0 for none.
    pub async fn recover(&self, committed: u64) -> Result<Recovered> {
        let applied = match self.db.get(APPLIED).await? {
            Some(mut v) if v.len() == 8 => v.get_u64(),
            Some(_) => bail!("unreadable checkpoint number"),
            None => 0,
        };
        let mut redo = BytesMut::new();
        let mut keys = Vec::new();
        let mut it = self.db.scan_prefix(REDO, ..).await?;
        while let Some(kv) = it.next().await? {
            if kv.key.slice(REDO.len()..).get_u64() == committed {
                redo.extend_from_slice(&kv.value);
            }
            keys.push(kv.key);
        }
        if applied == committed {
            if !keys.is_empty() {
                let mut batch = WriteBatch::new();
                keys.iter().for_each(|k| batch.delete(k));
                self.db.write(batch).await?;
                return Ok(Recovered::Dropped);
            }
            return Ok(Recovered::Clean);
        }
        if applied + 1 != committed || keys.is_empty() {
            bail!(
                "state is at checkpoint {applied} but Kafka has committed {committed}: one of them \
                 was changed or deleted from outside"
            );
        }
        self.apply(committed, &FrozenChanges::decode(redo.freeze())?)
            .await?;
        Ok(Recovered::Applied)
    }

    /// Makes the changes durable without making them visible.
    pub async fn stage(&self, epoch: u64, changes: &FrozenChanges) -> Result<()> {
        let mut batch = WriteBatch::new();
        for i in 0..changes.chunks() {
            let at = i as usize * REDO_CHUNK;
            let end = changes.buf.len().min(at + REDO_CHUNK);
            batch.put_bytes(redo_key(epoch, i), changes.buf.slice(at..end));
        }
        if changes.is_empty() {
            // Recovery has to find the checkpoint even if it only moved offsets.
            batch.put_bytes(redo_key(epoch, 0), Bytes::new());
        }
        self.db.write(batch).await?;
        self.db.flush().await?;
        Ok(())
    }

    /// Makes the changes of a committed checkpoint visible. They become durable with the next
    /// [`stage`](Self::stage) or [`flush`](Self::flush); until then the redo record covers them.
    pub async fn apply(&self, epoch: u64, changes: &FrozenChanges) -> Result<()> {
        let mut batch = WriteBatch::new();
        for (key, value) in changes.iter() {
            match value {
                Some(value) => batch.put_bytes(key, value),
                None => batch.delete(key),
            }
        }
        batch.put(APPLIED, epoch.to_be_bytes());
        for i in 0..changes.chunks().max(1) {
            batch.delete(redo_key(epoch, i));
        }
        self.db.write(batch).await?;
        Ok(())
    }

    pub async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        Ok(self.db.get(key).await?)
    }

    pub async fn flush(&self) -> Result<()> {
        Ok(self.db.flush().await?)
    }

    pub async fn close(self) -> Result<()> {
        Ok(self.db.close().await?)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Recovered {
    /// The last run ended between two checkpoints.
    Clean,
    /// Kafka had committed the last checkpoint, so its changes were applied.
    Applied,
    /// Kafka had not committed the last checkpoint, so its changes were dropped.
    Dropped,
}

/// Opens the database of a task for reading. This writes nothing and does not disturb the owner.
pub async fn open_reader(path: &str, store: Arc<dyn ObjectStore>) -> Result<DbReader> {
    Ok(DbReader::builder(path, store)
        .with_reader_mode(DbReaderMode::FollowLatest)
        .build()
        .await?)
}

/// The last applied checkpoint.
pub async fn applied_epoch(reader: &DbReader) -> Result<u64> {
    Ok(reader.get(APPLIED).await?.map_or(0, |mut v| v.get_u64()))
}

#[cfg(test)]
mod tests {
    use slatedb::db_cache::foyer::FoyerCache;
    use slatedb::object_store::memory::InMemory;

    use super::*;

    async fn open(store: &Arc<dyn ObjectStore>) -> TaskDb {
        let options = DbOptions {
            background: Handle::current(),
            block_cache: Arc::new(FoyerCache::new()),
            block_cache_id: 0,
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
        Some(prost::Message::decode(v).unwrap())
    }

    /// Stops at every point of a checkpoint and starts again from what is in the object store.
    #[tokio::test]
    async fn recovers_from_a_crash_at_any_point() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let db = open(&store).await;
        assert_eq!(db.recover(0).await.unwrap(), Recovered::Clean);
        let one = changes(&[("a", Some(1)), ("b", Some(1))]);
        db.stage(1, &one).await.unwrap();
        assert_eq!(value(&db, "a").await, None); // staged is not visible

        // Crash before Kafka committed.
        let db = open(&store).await;
        assert_eq!(db.recover(0).await.unwrap(), Recovered::Dropped);
        assert_eq!(value(&db, "a").await, None);
        db.stage(1, &one).await.unwrap();

        // Crash after Kafka committed, before the changes were applied.
        let db = open(&store).await;
        assert_eq!(db.recover(1).await.unwrap(), Recovered::Applied);
        assert_eq!(value(&db, "a").await, Some(1));

        // Crash after they were applied, but before that was durable.
        let two = changes(&[("a", Some(2)), ("b", None)]);
        db.stage(2, &two).await.unwrap();
        db.apply(2, &two).await.unwrap();
        let db = open(&store).await;
        assert_eq!(db.recover(2).await.unwrap(), Recovered::Applied);
        assert_eq!(
            (value(&db, "a").await, value(&db, "b").await),
            (Some(2), None)
        );

        // Checkpoint without changes, then a clean end.
        db.stage(3, &changes(&[])).await.unwrap();
        let db = open(&store).await;
        assert_eq!(db.recover(3).await.unwrap(), Recovered::Applied);
        db.close().await.unwrap();
        let db = open(&store).await;
        assert_eq!(db.recover(3).await.unwrap(), Recovered::Clean);
        assert!(db.recover(7).await.is_err());
    }

    #[tokio::test]
    async fn a_new_owner_fences_the_old_one() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let old = open(&store).await;
        old.stage(1, &changes(&[("a", Some(1))])).await.unwrap();
        let new = open(&store).await;
        assert!(old.stage(2, &changes(&[("a", Some(2))])).await.is_err());
        assert_eq!(new.recover(1).await.unwrap(), Recovered::Applied);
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
        assert!(c.chunks() > 2);
        db.stage(1, &c).await.unwrap();
        let db = open(&store).await;
        assert_eq!(db.recover(1).await.unwrap(), Recovered::Applied);
        assert_eq!(value(&db, &keys[59_999]).await, Some(34));
    }
}
