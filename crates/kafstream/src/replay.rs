//! What SlateDB wants to know from its log, answered with ours.
//!
//! SlateDB never writes a log. Changes are in ours since before their commit, and only after that they are given to
//! SlateDB. So whatever it asks to keep is safe already. When it is opened, it gets back what it does not have in a file:
//! exactly the checkpoints that Kafka has committed since.
//!
//! The number of a file of the log is the number of a checkpoint. SlateDB saves with its tables up to which one they are.

use std::ops::Bound;
use std::sync::Arc;

use anyhow::{Context, ensure};
use async_trait::async_trait;
use bytes::{Buf, Bytes};
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use futures::{FutureExt, StreamExt, TryStreamExt};
use parking_lot::Mutex;
use slatedb::wal::{
    WalError, WalEvent, WalFileRange, WalFlushResult, WalIterator, WalObserver, WalReader, WalRows,
    WalStatus, WalStatusListener, WalWriter, WriterInit, WriterInitResult, WriterManifest,
};
use slatedb::{RowEntry, ValueDeletable};
use slatedb_common::clock::SystemClock;

use crate::Result;
use crate::state::{APPLIED, DbClock, FrozenChanges, output_entries};
use crate::wal::{Entry, Place, Wal};

/// Bytes that are read from the log before they are needed.
const READ_AHEAD: u64 = 1 << 20;

/// What Kafka says about a task.
#[derive(Debug, Clone, Default)]
pub(crate) struct Committed {
    /// The last checkpoint, 0 for none.
    pub epoch: u64,
    /// Where the changes of the last ones are, up to this one.
    pub places: Vec<Place>,
}

/// Takes over the right to commit, and then finds out what is committed.
pub(crate) type Claim = Arc<dyn Fn() -> BoxFuture<'static, Result<Committed>> + Send + Sync>;

/// For tests without Kafka.
pub(crate) fn already(committed: Committed) -> Claim {
    Arc::new(move || std::future::ready(Ok(committed.clone())).boxed())
}

/// What SlateDB believes about its log.
#[derive(Clone)]
struct Known(Arc<Mutex<(WalStatus, Vec<WalStatusListener>)>>);

impl Known {
    fn new(epoch: u64, seq: u64) -> Self {
        let status = WalStatus {
            closed_reason: None,
            estimated_bytes: 0,
            last_flushed_wal_id: epoch,
            last_flushed_seq: Some(seq),
            buffered_wal_entries_count: 0,
        };
        Known(Arc::new(Mutex::new((status, Vec::new()))))
    }

    fn change(&self, change: impl FnOnce(&mut WalStatus)) -> (WalStatus, Vec<WalStatusListener>) {
        let mut known = self.0.lock();
        change(&mut known.0);
        known.clone()
    }
}

impl WalObserver for Known {
    fn status(&self) -> Result<WalStatus, WalStatus> {
        let status = self.0.lock().0.clone();
        match status.closed_reason {
            None => Ok(status),
            Some(_) => Err(status),
        }
    }

    fn subscribe(&self, listener: WalStatusListener) -> Result<(), WalError> {
        self.0.lock().1.push(listener);
        Ok(())
    }
}

struct Writer(Known);

#[async_trait]
impl WalWriter for Writer {
    async fn append(&mut self, rows: &[RowEntry]) -> Result<(), WalError> {
        let Some(seq) = rows.iter().map(|r| r.seq).max() else {
            return Ok(());
        };
        // Others write too, such as sinks. That does not change up to which checkpoint the changes are in here.
        let applied = rows.iter().find(|r| r.key == APPLIED);
        let epoch = applied.and_then(|r| r.value.as_bytes().map(|mut v| v.get_u64()));
        let (status, listeners) = self.0.change(|s| {
            s.last_flushed_seq = Some(seq);
            s.last_flushed_wal_id = epoch.unwrap_or(s.last_flushed_wal_id);
        });
        for l in listeners {
            l(WalEvent::WalFlushed(status.clone()));
        }
        Ok(())
    }

    async fn flush(&mut self) -> Result<WalFlushResult, WalError> {
        Ok(WalFlushResult {
            wal_id: self.0.0.lock().0.last_flushed_wal_id,
            completion: std::future::ready(Ok(())).boxed(),
        })
    }

    fn observer(&self) -> Box<dyn WalObserver> {
        Box::new(self.0.clone())
    }

    fn status(&self) -> Result<WalStatus, WalStatus> {
        self.0.status()
    }

    async fn close(&mut self) -> Result<(), WalError> {
        let (status, listeners) = self.0.change(|s| {
            s.closed_reason.get_or_insert(WalError::Closed);
        });
        for l in listeners {
            l(WalEvent::WalClosed(status.clone()));
        }
        Ok(())
    }
}

/// All that is missing can be a lot, so it is not in memory at once.
struct Rows(BoxStream<'static, Result<WalRows>>);

#[async_trait]
impl WalIterator for Rows {
    async fn next(&mut self) -> Result<Option<WalRows>, WalError> {
        self.0.try_next().await.map_err(wal_error)
    }
}

/// What is found when the database is opened.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Recovered {
    pub epoch: u64,
    /// So many checkpoints were not in the tables yet.
    pub applied: u64,
}

pub(crate) struct Replay {
    pub path: Arc<str>,
    pub wal: Wal,
    pub clock: Arc<DbClock>,
    pub claim: Claim,
    pub recovered: Arc<Mutex<Option<Recovered>>>,
}

impl Replay {
    /// SlateDB has made sure that nobody else can add files from here on. Now nobody else may commit, and then we look at
    /// what is committed (C-6).
    async fn init(&self, manifest: &mut WriterManifest) -> Result<WriterInitResult> {
        let Committed { epoch, places } = (self.claim)().await?;
        // Somebody may have opened it since. Then what is committed is not about what is in here (C-13).
        manifest.refresh().await?;
        let tables = manifest.manifest();
        let behind = self.clock.catch_up(&tables);
        if behind.as_millis() > 1000 {
            let path = &self.path;
            tracing::warn!("{path}: the clock is {behind:?} behind that of the last owner");
        }
        let have = tables.replay_after_wal_id();
        let first = (epoch + 1).saturating_sub(places.len() as u64);
        ensure!(
            have <= epoch && first <= have + 1,
            "the state is at checkpoint {have}, and Kafka has committed {epoch}, with the changes from {first} on: one \
             of them was changed or deleted from outside"
        );
        // Those before are in the tables, but no commit has come that says so.
        let missing = (first..).zip(places).filter(|(epoch, _)| *epoch > have);
        let time = self.clock.now().timestamp_millis();
        // SlateDB leaves out what is not newer than its tables. Something else may have been written after a checkpoint, so
        // its number says nothing about that.
        let start = tables.last_l0_seq();
        let missing: Vec<_> = (start + 1..).zip(missing).collect();
        let applied = missing.len() as u64;
        let rows = read(&self.wal, &self.path, missing, time);
        *self.recovered.lock() = Some(Recovered { epoch, applied });
        Ok(WriterInitResult {
            replay_iterator: Box::new(Rows(rows)),
            wal_writer: Box::new(Writer(Known::new(epoch, start + applied))),
        })
    }
}

#[async_trait]
impl WriterInit for Replay {
    async fn fence_and_init(
        &self,
        manifest: &mut WriterManifest,
    ) -> Result<WriterInitResult, WalError> {
        self.init(manifest).await.map_err(wal_error)
    }
}

/// Reads what is missing, one checkpoint after the other. Each has the number of its rows, its own, and the place.
fn read(
    wal: &Wal,
    path: &Arc<str>,
    missing: Vec<(u64, (u64, Place))>,
    time: i64,
) -> BoxStream<'static, Result<WalRows>> {
    // Many small ones at once, but not much memory.
    let bytes: u64 = missing.iter().map(|(_, (_, place))| place.len()).sum();
    let ahead = (READ_AHEAD * missing.len() as u64 / bytes.max(1)).clamp(1, 8) as usize;
    let (wal, path, task) = (wal.clone(), path.clone(), path.clone());
    futures::stream::iter(missing)
        .map(move |(seq, (epoch, place))| {
            let (wal, path) = (wal.clone(), path.clone());
            async move {
                let saved = wal.fetch(&place).await;
                let saved = saved.with_context(|| format!("checkpoint {epoch} of {path}"))?;
                Ok::<_, crate::Error>((saved, epoch, seq))
            }
        })
        .buffered(ahead)
        // Only one of them is unpacked at a time.
        .map(move |read| {
            let (saved, epoch, seq) = read?;
            rows(saved.open(&task, epoch)?, seq, time)
        })
        .boxed()
}

/// For somebody who only reads, and has asked Kafka *before* looking at the tables. The tables can have more by now, but
/// nothing can be missing between them and what Kafka has said (C-19).
pub(crate) struct Outside {
    pub path: Arc<str>,
    pub wal: Wal,
    pub committed: Committed,
}

/// SlateDB leaves out rows that are not newer than its tables, and does not say here how new those are. No table ever gets
/// that far.
const NEWER: u64 = 1 << 62;

#[async_trait]
impl WalReader for Outside {
    async fn iterator(&self, range: WalFileRange) -> Result<Box<dyn WalIterator>, WalError> {
        let Committed { epoch, places } = &self.committed;
        let from = match range.0 {
            Bound::Included(from) => from,
            Bound::Excluded(before) => before + 1,
            Bound::Unbounded => 0,
        };
        let to = match range.1 {
            Bound::Included(to) => to,
            Bound::Excluded(end) => end.saturating_sub(1),
            Bound::Unbounded => *epoch,
        };
        let first = (epoch + 1).saturating_sub(places.len() as u64);
        if from < first && from <= to {
            return Err(wal_error(anyhow::anyhow!(
                "the state is at checkpoint {}, and Kafka has committed {epoch}, with the changes from {first} on: one \
                 of them was changed or deleted from outside",
                from.saturating_sub(1)
            )));
        }
        let missing = (first..).zip(places.iter().cloned());
        let missing = missing.filter(|(epoch, _)| (from..=to).contains(epoch));
        let missing = missing.map(|(epoch, place)| (NEWER + epoch, (epoch, place)));
        // Nothing of ours expires.
        let rows = read(&self.wal, &self.path, missing.collect(), 0);
        Ok(Box::new(Rows(rows)))
    }

    async fn last_wal_file_id(&self, have: u64) -> Result<u64, WalError> {
        Ok(self.committed.epoch.max(have))
    }
}

fn wal_error(e: crate::Error) -> WalError {
    match e.downcast_ref::<WalError>() {
        Some(e) => e.clone(),
        None => WalError::InternalError(Arc::new(std::io::Error::other(format!("{e:#}")))),
    }
}

/// A checkpoint, as if SlateDB had written it to a log of its own.
fn rows(entry: Entry, seq: u64, time: i64) -> Result<WalRows> {
    let row = |(key, value): (Bytes, Option<Bytes>)| RowEntry {
        key,
        value: value.map_or(ValueDeletable::Tombstone, ValueDeletable::Value),
        seq,
        create_ts: Some(time),
        expire_ts: None,
    };
    let epoch = entry.epoch;
    let changes = FrozenChanges::decode(entry.changes)?;
    let applied = Bytes::copy_from_slice(&epoch.to_be_bytes());
    let more = output_entries(epoch, &entry.output).chain([(Bytes::from_static(APPLIED), applied)]);
    let more = more.map(|(key, value)| (key, Some(value)));
    Ok(WalRows {
        rows: changes.iter().chain(more).map(row).collect(),
        last_consumed_wal_file_id: epoch,
    })
}
