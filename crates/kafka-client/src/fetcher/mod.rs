//! Reads many partitions with few requests.
//!
//! [`Fetcher`] hands each partition its own [`PartitionStream`], or all of them one [`Queue`]. What is asked when is decided in
//! `plan`, and `driver` does it.

mod driver;
mod plan;
mod session;
#[cfg(test)]
mod tests;
#[cfg(test)]
pub(crate) use tests::ManualFetch;

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::time::Instant;

use crate::client::Client;
use crate::records::{self, Batch};
use crate::settings::Settings;
use crate::{Error, Result};
use plan::{Plan, Reader};

/// Topic and partition.
type Key = (Arc<str>, i32);

/// Which records of transactions are returned.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum IsolationLevel {
    /// All of them.
    #[default]
    ReadUncommitted = 0,
    /// Only those of transactions that are committed. Nothing after the start of a transaction that is still open.
    ReadCommitted = 1,
}

/// Names and defaults are those of the Java client.
#[derive(Debug, Clone)]
pub struct FetchConfig {
    /// The broker waits until there is so much.
    pub fetch_min_bytes: i32,
    /// Of one answer. A batch that is larger is returned anyway.
    pub fetch_max_bytes: i32,
    /// So long does a broker wait if there is not enough.
    pub fetch_max_wait: Duration,
    /// Of a partition in one answer. A batch that is larger is returned anyway if it is the first one.
    pub max_partition_fetch_bytes: i32,
    pub isolation_level: IsolationLevel,
    /// Whether batches that were changed on the way are an error.
    pub check_crcs: bool,
    /// Where this client is. If the brokers are set up for it, it reads from a replica that is near (KIP-392).
    pub client_rack: String,
    /// Fetched chunks per partition that may wait for the reader. A chunk already handed to the reader does not count.
    /// Java has no such setting.
    pub buffered: usize,
}

impl Default for FetchConfig {
    fn default() -> Self {
        FetchConfig {
            fetch_min_bytes: 1,
            fetch_max_bytes: 50 << 20,
            fetch_max_wait: Duration::from_millis(500),
            max_partition_fetch_bytes: 1 << 20,
            isolation_level: IsolationLevel::default(),
            check_crcs: true,
            client_rack: String::new(),
            buffered: 2,
        }
    }
}

impl FetchConfig {
    /// How many partitions can fill an answer.
    fn fits(&self) -> usize {
        (self.fetch_max_bytes / self.max_partition_fetch_bytes.max(1)).max(1) as usize
    }

    /// Takes its settings out of `all`. What is left there is for others, see [`Settings`].
    pub fn from_settings(all: &mut Settings) -> Result<Self> {
        let mut c = FetchConfig::default();
        if let Some(bytes) = all.number("fetch.min.bytes", 0..)? {
            c.fetch_min_bytes = bytes;
        }
        if let Some(bytes) = all.number("fetch.max.bytes", 0..)? {
            c.fetch_max_bytes = bytes;
        }
        if let Some(wait) = all.millis("fetch.max.wait.ms", ..=i32::MAX as u64)? {
            c.fetch_max_wait = wait;
        }
        if let Some(bytes) = all.number("max.partition.fetch.bytes", 0..)? {
            c.max_partition_fetch_bytes = bytes;
        }
        if let Some(check) = all.flag("check.crcs")? {
            c.check_crcs = check;
        }
        if let Some(rack) = all.text("client.rack") {
            c.client_rack = rack;
        }
        if let Some(level) = all.text("isolation.level") {
            c.isolation_level = match level.as_str() {
                "read_uncommitted" => IsolationLevel::ReadUncommitted,
                "read_committed" => IsolationLevel::ReadCommitted,
                _ => {
                    return Err(Error::Config(format!(
                        "isolation.level is {level:?}, and not read_uncommitted or read_committed"
                    )));
                }
            };
        }
        Ok(c)
    }
}

/// A place in a partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Position {
    /// Of the next record.
    pub offset: i64,
    /// The epoch of the leader that has written the record before it, if it is known. With it, one can find out whether the
    /// log is still the same (KIP-320).
    pub epoch: Option<i32>,
}

impl From<i64> for Position {
    fn from(offset: i64) -> Self {
        Position {
            offset,
            epoch: None,
        }
    }
}

/// What one fetch returned for a partition. Not decoded yet, so that this work happens in the task of the reader.
#[derive(Debug, Clone)]
pub struct Fetched {
    records: Bytes,
    check_crcs: bool,
    /// `Some` when reading committed data only.
    aborted: Option<Vec<(i64, i64)>>,
    /// What was asked for. The first batch can have records before it, which have to be skipped.
    pub start: Position,
    /// Where the next chunk starts.
    pub next: Position,
    /// The offset of `next`.
    pub next_offset: i64,
    /// Where the partition ended for this reader at the time of the fetch.
    pub end_offset: i64,
    /// After the last record that all replicas have.
    pub high_watermark: Option<i64>,
    /// The first record of the first transaction that is still open, or the high watermark.
    pub last_stable_offset: Option<i64>,
    /// Records before that are deleted.
    pub log_start_offset: Option<i64>,
}

impl Fetched {
    /// Bytes that came from the broker, which may be compressed.
    pub fn size(&self) -> usize {
        self.records.len()
    }

    /// Everything, with the markers that end transactions, see [`Batch::marker`].
    pub fn with_markers(&self) -> Result<Vec<Batch>> {
        records::batches_with(self.records.clone(), self.check_crcs)
    }

    /// Everything, with what has become of it. If it was not fetched with `read_committed`, all data counts as committed.
    pub fn fates(&self) -> Result<Vec<(Batch, records::Fate)>> {
        let aborted = self.aborted.as_deref().unwrap_or_default();
        records::fates(self.with_markers()?, aborted)
    }

    pub fn batches(&self) -> Result<Vec<Batch>> {
        let batches = self.with_markers()?;
        match &self.aborted {
            Some(aborted) => records::committed(batches, aborted),
            None => Ok(batches.into_iter().filter(|b| !b.is_control()).collect()),
        }
    }

    /// Deliver the valid prefix before reporting a bad record, batch or control marker.
    pub(crate) fn for_poll(&self, mut take: impl FnMut(Batch) -> Result<()>) -> Result<Position> {
        let mut batches = Vec::new();
        let decoded = records::read_batches(
            self.records.clone(),
            self.check_crcs,
            self.start.offset,
            &mut batches,
        );
        match &self.aborted {
            Some(aborted) => records::classify(batches, aborted, |batch, fate| {
                if fate == records::Fate::Committed {
                    take(batch)?;
                }
                Ok(())
            })?,
            None => {
                for batch in batches.into_iter().filter(|b| !b.is_control()) {
                    take(batch)?;
                }
            }
        }
        decoded.map(|()| self.next)
    }
}

struct Shared {
    plan: Mutex<Plan>,
    /// There may be something new to ask.
    wake: Notify,
    /// The last handle is gone.
    closed: std::sync::atomic::AtomicBool,
}

/// All handles have it, and the last one ends the fetcher.
struct Handle(Arc<Shared>);

impl Drop for Handle {
    fn drop(&mut self) {
        let closed = &self.0.closed;
        closed.store(true, std::sync::atomic::Ordering::Relaxed);
        self.0.wake.notify_one();
    }
}

impl Handle {
    /// Changes something, and lets the driver look at it.
    fn with<T>(&self, f: impl FnOnce(&mut Plan) -> T) -> T {
        let result = f(&mut self.0.plan.lock());
        self.0.wake.notify_one();
        result
    }
}

pub struct Fetcher {
    handle: Arc<Handle>,
}

impl Fetcher {
    pub fn new(client: Client, config: FetchConfig) -> Self {
        let shared = Arc::new(Shared {
            plan: Mutex::new(driver::plan(&client, config)),
            wake: Notify::new(),
            closed: Default::default(),
        });
        tokio::spawn(driver::run(client, shared.clone()));
        let handle = Arc::new(Handle(shared));
        Fetcher { handle }
    }

    /// From the next request on, `max.partition.fetch.bytes` and `fetch.max.bytes`.
    pub fn limit(&self, partition: i32, all: i32) {
        self.handle.with(|plan| plan.limit(partition, all));
    }

    /// Reads a partition from here on. A stream or a place in the queue that there was for the same one is over.
    ///
    /// If the epoch of the position is known, the leader is asked first whether its log still has it.
    pub fn subscribe(
        &self,
        topic: &str,
        partition: i32,
        position: impl Into<Position>,
    ) -> PartitionStream {
        let key: Key = (topic.into(), partition);
        let wake = Arc::new(Notify::new());
        let reader = Reader::Stream(wake.clone());
        let id = self
            .handle
            .with(|plan| plan.assign(key.clone(), position.into(), reader, false));
        PartitionStream {
            key,
            id,
            wake,
            handle: self.handle.clone(),
        }
    }

    /// One place for the data of many partitions. There is one queue, so what one handle returns no other one does.
    pub fn queue(&self) -> Queue {
        Queue {
            wake: self.handle.0.plan.lock().queue.clone(),
            handle: self.handle.clone(),
        }
    }
}

/// Data of one partition, in order. Dropping it ends the subscription.
///
/// After [`Error::OffsetOutOfRange`], [`Error::LogTruncated`] and data that cannot be read, nothing comes any more. After
/// other errors, the broker is asked again.
pub struct PartitionStream {
    key: Key,
    id: u64,
    wake: Arc<Notify>,
    handle: Arc<Handle>,
}

impl PartitionStream {
    /// If the wait is given up, nothing is lost.
    pub async fn recv(&mut self) -> Result<Fetched> {
        loop {
            if let Some(item) = self.try_recv() {
                return item;
            }
            self.wake.notified().await;
        }
    }

    /// Like `recv`, but does not wait for something that is not there yet: `None` means that the broker has been asked
    /// for `offset`, and had nothing. That has to be the offset where the last chunk ended.
    pub async fn recv_now(&mut self, offset: i64) -> Option<Result<Fetched>> {
        loop {
            if let Some(item) = self.try_recv() {
                return Some(item);
            }
            let plan = &self.handle.0.plan;
            if plan.lock().is_at_end(&self.key, self.id, offset) {
                return None;
            }
            // An answer without anything wakes it up as well.
            self.wake.notified().await;
        }
    }

    /// Like `recv`, but `None` each time that the broker answers that there is nothing. While it cannot be reached, this
    /// waits: that it says nothing does not mean that nothing is there.
    pub async fn recv_or_nothing(&mut self) -> Option<Result<Fetched>> {
        let answers = |s: &Self| s.handle.0.plan.lock().empty_answers(&s.key, s.id);
        let before = answers(self);
        loop {
            if let Some(item) = self.try_recv() {
                return Some(item);
            }
            if answers(self) != before {
                return None;
            }
            self.wake.notified().await;
        }
    }

    /// Only what has arrived already.
    pub fn try_recv(&mut self) -> Option<Result<Fetched>> {
        let now = Instant::now();
        let item = self.handle.0.plan.lock().take(&self.key, self.id, now);
        match item {
            None => Some(Err(Error::Closed)),
            Some(None) => None,
            Some(item) => {
                // There is room for more.
                self.handle.0.wake.notify_one();
                item
            }
        }
    }
}

impl Drop for PartitionStream {
    fn drop(&mut self) {
        self.handle
            .with(|plan| plan.remove(&self.key, Some(self.id)));
    }
}

/// The data of all partitions that were [assigned](Queue::assign) to it. Each partition is in order, and they take turns.
pub struct Queue {
    wake: Arc<Notify>,
    handle: Arc<Handle>,
}

/// An item of a [`Queue`]: topic, partition, and what has come.
pub type QueueItem = (Arc<str>, i32, Result<Fetched>);

impl Queue {
    /// Reads a partition from here on. If it is here already, this moves it, and what has not been taken yet is dropped.
    ///
    /// If the epoch of the position is known, the leader is asked first whether its log still has it. Nothing comes until then,
    /// nor while a new leader is asked.
    pub fn assign(&self, topic: &str, partition: i32, position: impl Into<Position>) {
        let key = (topic.into(), partition);
        self.handle.with(|plan| {
            let paused = plan.is_paused(&key);
            plan.assign(key, position.into(), Reader::Queue, paused)
        });
    }

    pub fn remove(&self, topic: &str, partition: i32) {
        let key = (topic.into(), partition);
        self.handle.with(|plan| plan.remove(&key, None));
    }

    /// Nothing comes and nothing is fetched until it is resumed. What is here already is kept.
    pub fn pause(&self, topic: &str, partition: i32) {
        let key = (topic.into(), partition);
        self.handle.with(|plan| plan.pause(&key, true));
    }

    pub fn resume(&self, topic: &str, partition: i32) {
        let key = (topic.into(), partition);
        self.handle.with(|plan| plan.pause(&key, false));
    }

    /// The next chunk of any partition, or an error of one. If the wait is given up, nothing is lost.
    ///
    /// After [`Error::OffsetOutOfRange`], [`Error::LogTruncated`] and data that cannot be read, the partition waits until it
    /// is assigned again. After other errors, the broker is asked again.
    pub async fn recv(&mut self) -> QueueItem {
        loop {
            if let Some(item) = self.try_recv() {
                return item;
            }
            self.wake.notified().await;
        }
    }

    /// Only what has arrived already.
    pub fn try_recv(&mut self) -> Option<QueueItem> {
        let ((topic, partition), item) = self.handle.0.plan.lock().take_any(Instant::now())?;
        self.handle.0.wake.notify_one();
        Some((topic, partition, item))
    }
}
