//! Exactly-once delivery into another system, after the Kafka commit (O-16).

use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::Duration;

use anyhow::{Context, ensure};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use futures::future::BoxFuture;
use tokio::sync::{Notify, mpsc};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::app::{Shared, Stats};
use crate::state::{SinkStorage, TaskDb};
use crate::{Key, Result, TaskId, Timestamp, Value, ValueSchema};

/// The outcome of comparing the progress and writing a batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Written {
    Applied,
    /// Nothing was written because the position was not `from`.
    Stale,
}

/// What a sink gets when a task starts.
#[derive(Clone)]
pub struct SinkTask {
    pub application: Arc<str>,
    /// The name in `to_sink`.
    pub sink: Arc<str>,
    pub id: TaskId,
    pub storage: SinkStorage,
}

/// A durable destination (O-16 in `docs/spec`). It makes a writer for each task.
pub trait ExactlyOnceSink: Send + Sync + 'static {
    type Item: Value;
    type Writer: SinkWriter<Item = Self::Item>;

    /// A task starts. The writer is dropped when the task ends or moves to another instance.
    fn open(&self, task: SinkTask) -> impl Future<Output = Result<Self::Writer>> + Send;

    /// A connector may check that its own durable identity and write mode match the topology.
    fn validate_binding(&self, _application: &str, _name: &str, _table: bool) -> Result<()> {
        Ok(())
    }

    /// Target size in encoded bytes. The engine never splits a checkpoint to stay below it.
    fn batch_bytes(&self) -> usize {
        4 << 20
    }

    /// How long `open`, `position` and initially `write` may take. After that, their futures are dropped.
    /// A retry of a single checkpoint can take longer (O-32).
    fn timeout(&self) -> Duration {
        Duration::from_secs(10)
    }
}

/// Writes what a task sends to a sink.
///
/// `position` and `write` must see the same progress, also when several owners of the task are writing at once. A
/// successful write changes both rows and progress in one step. If a future is dropped or returns an error, nobody
/// knows whether the write has happened, so `position` is called next.
pub trait SinkWriter: Send + 'static {
    type Item: Value;

    /// The last position written for this task, or zero if it has no progress yet.
    fn position(&mut self) -> impl Future<Output = Result<u64>> + Send;

    /// If the position is `from`, writes all items and the position `to` in one step. `to > from`.
    /// Otherwise does nothing and returns `Stale`.
    fn write(
        &mut self,
        from: u64,
        to: u64,
        items: &[Self::Item],
    ) -> impl Future<Output = Result<Written>> + Send;

    /// Waits until it is a good time for a batch, if each write is expensive. It is called when there is something to
    /// write, and the batch takes what is there when it returns, up to its limits. If a lot is waiting, the
    /// future is dropped and `write` is called anyway.
    fn ready(&mut self) -> impl Future<Output = ()> + Send {
        std::future::ready(())
    }
}

/// A typed item of a stream or table sink. `None` is a table deletion.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SinkRecord<K, V> {
    pub key: K,
    pub value: Option<V>,
    pub timestamp: Timestamp,
}

impl<K: Key, V: Value> Value for SinkRecord<K, V> {
    fn write(&self, out: &mut BytesMut) {
        let at = out.len();
        out.put_u32(0);
        self.key.write(out);
        let key_end = out.len();
        out[at..at + 4].copy_from_slice(&((key_end - at - 4) as u32).to_be_bytes());
        out.put_i64(self.timestamp.as_millis());
        out.put_u8(u8::from(self.value.is_some()));
        if let Some(value) = &self.value {
            value.write(out);
        }
    }

    fn read(bytes: &[u8]) -> Result<Self> {
        let EncodedRecord {
            key,
            timestamp,
            value,
        } = encoded_record(bytes)?;
        Ok(Self {
            key: K::read(key)?,
            value: value.map(V::read).transpose()?,
            timestamp: Timestamp::from_millis(timestamp),
        })
    }

    fn schema() -> ValueSchema {
        ValueSchema::Other("sink record".into())
    }
}

pub(crate) fn stage_record(out: &mut BytesMut, key: &[u8], at: i64, value: Option<&[u8]>) {
    out.put_u32((13 + key.len() + value.map_or(0, <[u8]>::len)) as u32);
    out.put_u32(key.len() as u32);
    out.put_slice(key);
    out.put_i64(at);
    out.put_u8(u8::from(value.is_some()));
    if let Some(value) = value {
        out.put_slice(value);
    }
}

struct EncodedRecord<'a> {
    key: &'a [u8],
    timestamp: i64,
    value: Option<&'a [u8]>,
}

fn encoded_record(mut row: &[u8]) -> Result<EncodedRecord<'_>> {
    let len = row.try_get_u32()? as usize;
    let (key, mut rest) = row.split_at_checked(len).context("truncated sink key")?;
    let timestamp = rest.try_get_i64()?;
    let live = rest.try_get_u8()?;
    ensure!(
        live == 1 || live == 0 && rest.is_empty(),
        "invalid sink value flag"
    );
    Ok(EncodedRecord {
        key,
        timestamp,
        value: (live == 1).then_some(rest),
    })
}

fn rows(batches: &[Pending], table: bool) -> Result<Vec<&[u8]>> {
    let mut stream = Vec::new();
    let mut latest = BTreeMap::new();
    for batch in batches {
        let mut data = batch.data.as_ref();
        while !data.is_empty() {
            let len = data.try_get_u32()? as usize;
            let (row, rest) = data
                .split_at_checked(len)
                .context("truncated sink record")?;
            data = rest;
            if table {
                latest.insert(encoded_record(row)?.key, row);
            } else {
                stream.push(row);
            }
        }
    }
    if table {
        stream.extend(latest.into_values());
    }
    Ok(stream)
}

pub(crate) fn decode<K: Key, V: Value>(
    batches: &[Pending],
    table: bool,
) -> Result<Vec<SinkRecord<K, V>>> {
    rows(batches, table)?
        .into_iter()
        .map(SinkRecord::read)
        .collect()
}

trait Destination: Send + Sync {
    fn open(&self, task: SinkTask) -> BoxFuture<'_, Result<Box<dyn Delivery>>>;
    fn batch_bytes(&self) -> usize;
    fn timeout(&self) -> Duration;
}

/// A [`SinkWriter`] without its types.
trait Delivery: Send {
    fn position(&mut self) -> BoxFuture<'_, Result<u64>>;
    fn write<'a>(
        &'a mut self,
        from: u64,
        to: u64,
        batches: &'a [Pending],
    ) -> BoxFuture<'a, Result<Written>>;
    fn ready(&mut self) -> BoxFuture<'_, ()>;
}

/// A sink or a writer, and whether only the last value of each key counts.
struct Typed<K, V, S>(S, bool, std::marker::PhantomData<fn() -> (K, V)>);

impl<K: Key, V: Value, S: ExactlyOnceSink<Item = SinkRecord<K, V>>> Destination for Typed<K, V, S> {
    fn open(&self, task: SinkTask) -> BoxFuture<'_, Result<Box<dyn Delivery>>> {
        Box::pin(async move {
            let writer = self.0.open(task).await?;
            let typed: Typed<K, V, _> = Typed(writer, self.1, std::marker::PhantomData);
            Ok(Box::new(typed) as Box<dyn Delivery>)
        })
    }

    fn batch_bytes(&self) -> usize {
        self.0.batch_bytes()
    }

    fn timeout(&self) -> Duration {
        self.0.timeout()
    }
}

impl<K: Key, V: Value, W: SinkWriter<Item = SinkRecord<K, V>>> Delivery for Typed<K, V, W> {
    fn position(&mut self) -> BoxFuture<'_, Result<u64>> {
        Box::pin(self.0.position())
    }

    fn write<'a>(
        &'a mut self,
        from: u64,
        to: u64,
        batches: &'a [Pending],
    ) -> BoxFuture<'a, Result<Written>> {
        Box::pin(async move { self.0.write(from, to, &decode(batches, self.1)?).await })
    }

    fn ready(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(self.0.ready())
    }
}

#[derive(Clone)]
#[doc(hidden)]
pub struct Binding {
    pub name: Arc<str>,
    destination: Arc<dyn Destination>,
    pub table: bool,
}

impl Binding {
    pub fn new<K: Key, V: Value>(
        name: &str,
        table: bool,
        sink: impl ExactlyOnceSink<Item = SinkRecord<K, V>>,
    ) -> Self {
        Self {
            name: Arc::from(name),
            destination: Arc::new(Typed(sink, table, std::marker::PhantomData)),
            table,
        }
    }
}

#[derive(Debug)]
pub(crate) struct Pending {
    pub epoch: u64,
    pub data: Bytes,
}

/// The task and the writer share only this byte count and the queue of committed output.
pub(crate) struct Backlog {
    pub bytes: AtomicUsize,
    pub changed: Notify,
    more: Notify,
    /// From here on, sinks do not wait for a good time any more.
    urgent: usize,
    stats: Arc<Stats>,
}

impl Backlog {
    pub fn add(&self, n: usize) {
        self.bytes.fetch_add(n, Relaxed);
        self.stats.sink_backlog_bytes.fetch_add(n as u64, Relaxed);
        self.more.notify_waiters();
    }

    /// Waits until so much is there that it has to be written.
    async fn urgent(&self) {
        loop {
            let mut more = std::pin::pin!(self.more.notified());
            more.as_mut().enable();
            if self.bytes.load(Relaxed) >= self.urgent {
                return;
            }
            more.await;
        }
    }

    fn remove(&self, n: usize) {
        self.bytes.fetch_sub(n, Relaxed);
        self.stats.sink_backlog_bytes.fetch_sub(n as u64, Relaxed);
        self.changed.notify_one();
    }
}

impl Drop for Backlog {
    fn drop(&mut self) {
        self.stats
            .sink_backlog_bytes
            .fetch_sub(*self.bytes.get_mut() as u64, Relaxed);
    }
}

pub(crate) struct Writer {
    join: Option<JoinHandle<Result<()>>>,
    pub(crate) backlog: Arc<Backlog>,
    send: Arc<[mpsc::UnboundedSender<Pending>]>,
}

impl Writer {
    pub fn start(
        db: TaskDb,
        id: TaskId,
        committed: u64,
        sinks: Vec<Binding>,
        mut saved: BTreeMap<String, Vec<Pending>>,
        cx: &Shared,
    ) -> Result<Self> {
        let backlog = Arc::new(Backlog {
            bytes: AtomicUsize::new(0),
            changed: Notify::new(),
            more: Notify::new(),
            urgent: cx.world.sink_backlog_bytes / 2,
            stats: cx.stats.clone(),
        });
        let mut send = Vec::new();
        let mut writes = Vec::new();
        for binding in sinks {
            let queue = saved.remove(binding.name.as_ref()).unwrap_or_default();
            backlog.add(queue.iter().map(|p| p.data.len()).sum());
            let (tx, rx) = mpsc::unbounded_channel();
            send.push(tx);
            let task = SinkTask {
                application: cx.app_id.as_str().into(),
                sink: binding.name.clone(),
                id: id.clone(),
                storage: SinkStorage::new(db.clone(), &binding.name),
            };
            writes.push(deliver(
                db.clone(),
                task,
                committed,
                binding,
                VecDeque::from(queue),
                rx,
                backlog.clone(),
            ));
        }
        ensure!(
            saved.is_empty(),
            "{id}: pending output for sinks not in the topology: {:?}",
            saved.keys().collect::<Vec<_>>()
        );
        let join = cx.sinks.spawn(async move {
            futures::future::try_join_all(writes).await?;
            Ok(())
        });
        Ok(Self {
            join: Some(join),
            backlog,
            send: send.into(),
        })
    }

    pub fn senders(&self) -> Arc<[mpsc::UnboundedSender<Pending>]> {
        self.send.clone()
    }

    pub async fn wait(&mut self) -> Result<()> {
        let result = self.join.as_mut().expect("writer started").await;
        self.join = None;
        result?
    }

    pub async fn stop(&mut self) {
        if let Some(join) = self.join.take() {
            join.abort();
            let _ = join.await;
        }
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        if let Some(join) = &self.join {
            join.abort();
        }
    }
}

fn batch_size(queue: &VecDeque<Pending>, limit: usize, checkpoints: usize) -> usize {
    let mut bytes = 0usize;
    queue
        .iter()
        .take(checkpoints)
        .take_while(|p| {
            let fits = bytes == 0 || bytes.saturating_add(p.data.len()) <= limit;
            bytes += p.data.len();
            fits
        })
        .count()
}

/// A write encodes up to some ten megabytes, which is fine.
const BLOCKS: Duration = Duration::from_secs(1);

/// Runs what a sink does, and says so if it blocks the thread: all sinks share a few of them (P-8).
async fn unblocked<T>(
    warned: &mut bool,
    id: &TaskId,
    name: &str,
    work: impl Future<Output = T>,
) -> T {
    let mut work = std::pin::pin!(work);
    std::future::poll_fn(|cx| {
        let started = Instant::now();
        let result = work.as_mut().poll(cx);
        let took = started.elapsed();
        if took >= BLOCKS && !*warned {
            *warned = true;
            tracing::warn!(
                "{id}: sink {name:?} has blocked its thread for {took:?}. Other sinks cannot write meanwhile. Use \
                 `tokio::task::spawn_blocking` for what cannot be awaited"
            );
        }
        result
    })
    .await
}

async fn deliver(
    db: TaskDb,
    task: SinkTask,
    committed: u64,
    sink: Binding,
    mut queue: VecDeque<Pending>,
    mut incoming: mpsc::UnboundedReceiver<Pending>,
    backlog: Arc<Backlog>,
) -> Result<()> {
    let (id, name) = (task.id.clone(), sink.name.clone());
    let limit = sink.destination.timeout();
    let max_write_limit = limit.max(Duration::from_secs(600));
    let mut write_limit = limit;
    let mut checkpoint_limit = usize::MAX;
    // It is tried again after a while, unless there is another owner by now.
    let failed = async |what: String| -> Result<()> {
        tracing::warn!("{id}: sink {name:?}: {what}");
        ensure!(!db.is_closed(), "{id}: the state is closed");
        tokio::time::sleep(crate::task::RESTART_DELAY).await;
        Ok(())
    };
    let mut writer = loop {
        match tokio::time::timeout(limit, sink.destination.open(task.clone())).await {
            Ok(Ok(writer)) => break writer,
            Ok(Err(e)) => failed(format!("cannot open: {e:#}")).await?,
            Err(e) => failed(format!("cannot open: {e}")).await?,
        }
    };
    let mut known = None;
    let mut checked = false;
    let mut warned = false;
    loop {
        while let Ok(p) = incoming.try_recv() {
            queue.push_back(p);
        }
        let from = match known {
            Some(n) => n,
            None => match tokio::time::timeout(limit, writer.position()).await {
                Ok(Ok(n)) => n,
                error => {
                    failed(format!("no position: {error:?}")).await?;
                    continue;
                }
            },
        };
        // Otherwise everything up to there would count as written, and get lost.
        ensure!(
            checked || from <= committed,
            "{id}: the sink {name:?} is at checkpoint {from}, but the task has only committed {committed}. If the \
             state of the application was reset, reset the destination too, or give the sink a new name"
        );
        checked = true;
        while let Ok(p) = incoming.try_recv() {
            queue.push_back(p);
        }
        let mut freed = 0;
        while queue.front().is_some_and(|p| p.epoch <= from) {
            let p = queue.pop_front().expect("front exists");
            db.forget_output(&name, &p)
                .await
                .with_context(|| format!("{id}: clean up sink {name:?}"))?;
            freed += p.data.len();
        }
        if freed != 0 {
            backlog.remove(freed);
        }
        known = Some(from);
        if queue.is_empty() {
            match incoming.recv().await {
                Some(p) => queue.push_back(p),
                None => return Ok(()),
            }
            // It may be from before the position.
            continue;
        }
        tokio::select! {
            biased;
            () = backlog.urgent() => {}
            () = writer.ready() => {}
        }
        while let Ok(p) = incoming.try_recv() {
            queue.push_back(p);
        }
        let next = batch_size(
            &queue,
            sink.destination.batch_bytes(),
            checkpoint_limit.saturating_add(1),
        );
        let capped = next > checkpoint_limit;
        let n = next.min(checkpoint_limit);
        let batches = &queue.make_contiguous()[..n];
        let to = batches.last().expect("one checkpoint").epoch;
        let started = Instant::now();
        let write = unblocked(&mut warned, &id, &name, writer.write(from, to, batches));
        match tokio::time::timeout(write_limit, write).await {
            Ok(Ok(Written::Applied)) => {
                known = Some(to);
                let elapsed = started.elapsed();
                if elapsed < write_limit / 2 {
                    checkpoint_limit = checkpoint_limit.saturating_mul(2);
                    if elapsed < limit / 2 {
                        write_limit = limit;
                    }
                } else if capped {
                    write_limit = write_limit.saturating_mul(2).min(max_write_limit);
                }
            }
            Ok(Ok(Written::Stale)) => known = None,
            Ok(Err(error)) => {
                known = None;
                failed(format!("{from} -> {to}: {error:#}")).await?;
            }
            Err(error) => {
                known = None;
                checkpoint_limit = (n / 2).max(1);
                if n == 1 {
                    write_limit = write_limit.saturating_mul(2).min(max_write_limit);
                }
                failed(format!(
                    "{from} -> {to}: {error}; next write at most {checkpoint_limit} checkpoints in {write_limit:?}"
                )).await?;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[expect(clippy::disallowed_methods, reason = "a sink that blocks")]
    async fn a_sink_that_blocks_is_noticed() {
        let id = TaskId {
            sub: "in".into(),
            partition: 0,
        };
        let mut warned = false;
        let waits = tokio::time::sleep(BLOCKS + Duration::from_millis(10));
        unblocked(&mut warned, &id, "a", waits).await;
        assert!(!warned);
        let blocks = async { std::thread::sleep(BLOCKS) };
        unblocked(&mut warned, &id, "a", blocks).await;
        assert!(warned);
    }

    #[test]
    fn whole_checkpoints_and_latest_table_values() {
        let batch = |epoch, data: &[(&str, Option<u64>)]| {
            let mut buf = BytesMut::new();
            for (key, value) in data {
                let value = value.map(u64::to_be_bytes);
                stage_record(
                    &mut buf,
                    key.as_bytes(),
                    epoch as i64,
                    value.as_ref().map(|v| &v[..]),
                );
            }
            Pending {
                epoch,
                data: buf.freeze(),
            }
        };
        let batches = [
            batch(20, &[("a", Some(1)), ("b", Some(2))]),
            batch(25, &[("a", None), ("b", Some(3))]),
        ];
        let table = decode::<String, u64>(&batches, true).unwrap();
        assert_eq!(
            table.iter().map(|r| r.value).collect::<Vec<_>>(),
            [None, Some(3)]
        );
        assert_eq!(decode::<String, u64>(&batches, false).unwrap().len(), 4);
        let limit = batches.iter().map(|b| b.data.len()).sum::<usize>();
        let queue = VecDeque::from(batches);
        assert_eq!(batch_size(&queue, 0, usize::MAX), 1);
        assert_eq!(batch_size(&queue, limit - 1, usize::MAX), 1);
        assert_eq!(batch_size(&queue, limit, usize::MAX), 2);
        assert_eq!(batch_size(&queue, limit, 1), 1);
    }
}
