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

use crate::app::Stats;
use crate::state::TaskDb;
use crate::{Key, Result, TaskId, Timestamp, Value, ValueSchema};

/// The outcome of comparing the progress and writing a batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Written {
    Applied,
    /// Nothing was written because the position was not `from`.
    Stale,
}

/// A durable destination. `position` and `write` must see the same progress, including when many
/// owners are trying to write at once. A successful write atomically changes both rows and progress.
/// Dropping the future or getting an error does not imply the write did not happen.
pub trait ExactlyOnceSink: Send + Sync + 'static {
    type Item: Value;

    /// The last position written for this task, or zero if it has no progress yet.
    fn position(&self, task: &TaskId) -> impl Future<Output = Result<u64>> + Send;

    /// If the position is `from`, writes all items and the position `to` in one step. `to > from`.
    /// Otherwise does nothing and returns `Stale`.
    fn write(
        &self,
        task: &TaskId,
        from: u64,
        to: u64,
        items: &[Self::Item],
    ) -> impl Future<Output = Result<Written>> + Send;

    /// A connector may check that its own durable identity and write mode match the topology.
    fn validate_binding(&self, _application: &str, _name: &str, _table: bool) -> Result<()> {
        Ok(())
    }

    /// Target size in encoded bytes. The engine never splits a checkpoint to stay below it.
    fn batch_bytes(&self) -> usize {
        4 << 20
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
    fn position<'a>(&'a self, task: &'a TaskId) -> BoxFuture<'a, Result<u64>>;
    fn write<'a>(
        &'a self,
        task: &'a TaskId,
        from: u64,
        to: u64,
        batches: &'a [Pending],
    ) -> BoxFuture<'a, Result<Written>>;
    fn batch_bytes(&self) -> usize;
}

struct Typed<K, V, S>(S, bool, std::marker::PhantomData<fn() -> (K, V)>);

impl<K: Key, V: Value, S: ExactlyOnceSink<Item = SinkRecord<K, V>>> Destination for Typed<K, V, S> {
    fn position<'a>(&'a self, task: &'a TaskId) -> BoxFuture<'a, Result<u64>> {
        Box::pin(self.0.position(task))
    }

    fn write<'a>(
        &'a self,
        task: &'a TaskId,
        from: u64,
        to: u64,
        batches: &'a [Pending],
    ) -> BoxFuture<'a, Result<Written>> {
        Box::pin(async move {
            self.0
                .write(task, from, to, &decode(batches, self.1)?)
                .await
        })
    }

    fn batch_bytes(&self) -> usize {
        self.0.batch_bytes()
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
    stats: Arc<Stats>,
}

impl Backlog {
    pub fn add(&self, n: usize) {
        self.bytes.fetch_add(n, Relaxed);
        self.stats.sink_backlog_bytes.fetch_add(n as u64, Relaxed);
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
        io: &tokio::runtime::Handle,
        db: TaskDb,
        id: TaskId,
        committed: u64,
        sinks: Vec<Binding>,
        mut saved: BTreeMap<String, Vec<Pending>>,
        stats: Arc<Stats>,
    ) -> Result<Self> {
        let backlog = Arc::new(Backlog {
            bytes: AtomicUsize::new(0),
            changed: Notify::new(),
            stats,
        });
        let mut send = Vec::new();
        let mut writes = Vec::new();
        for binding in sinks {
            let queue = saved.remove(binding.name.as_ref()).unwrap_or_default();
            backlog.add(queue.iter().map(|p| p.data.len()).sum());
            let (tx, rx) = mpsc::unbounded_channel();
            send.push(tx);
            writes.push(deliver(
                db.clone(),
                id.clone(),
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
        let join = io.spawn(async move {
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

fn batch_size(queue: &VecDeque<Pending>, limit: usize) -> usize {
    let mut bytes = 0usize;
    queue
        .iter()
        .take_while(|p| {
            let fits = bytes == 0 || bytes.saturating_add(p.data.len()) <= limit;
            bytes += p.data.len();
            fits
        })
        .count()
}

async fn deliver(
    db: TaskDb,
    id: TaskId,
    committed: u64,
    sink: Binding,
    mut queue: VecDeque<Pending>,
    mut incoming: mpsc::UnboundedReceiver<Pending>,
    backlog: Arc<Backlog>,
) -> Result<()> {
    const TIMEOUT: Duration = Duration::from_secs(10);
    let mut known = None;
    let mut checked = false;
    loop {
        while let Ok(p) = incoming.try_recv() {
            queue.push_back(p);
        }
        let from = match known {
            Some(n) => n,
            None => match tokio::time::timeout(TIMEOUT, sink.destination.position(&id)).await {
                Ok(Ok(n)) => n,
                failed => {
                    tracing::warn!("{id}: position of sink {:?}: {failed:?}", sink.name);
                    tokio::time::sleep(crate::task::RESTART_DELAY).await;
                    continue;
                }
            },
        };
        // Otherwise everything up to there would count as written, and get lost.
        ensure!(
            checked || from <= committed,
            "{id}: the sink {:?} is at checkpoint {from}, but the task has only committed {committed}. If the \
             state of the application was reset, reset the destination too, or give the sink a new name",
            sink.name
        );
        checked = true;
        while let Ok(p) = incoming.try_recv() {
            queue.push_back(p);
        }
        let mut freed = 0;
        while queue.front().is_some_and(|p| p.epoch <= from) {
            let p = queue.pop_front().expect("front exists");
            db.forget_output(&sink.name, &p)
                .await
                .with_context(|| format!("{id}: clean up sink {:?}", sink.name))?;
            freed += p.data.len();
        }
        if freed != 0 {
            backlog.remove(freed);
        }
        known = Some(from);
        if queue.is_empty() {
            match incoming.recv().await {
                Some(p) => {
                    queue.push_back(p);
                    continue;
                }
                None => return Ok(()),
            }
        }
        let n = batch_size(&queue, sink.destination.batch_bytes());
        let batches = &queue.make_contiguous()[..n];
        let to = batches.last().expect("one checkpoint").epoch;
        match tokio::time::timeout(TIMEOUT, sink.destination.write(&id, from, to, batches)).await {
            Ok(Ok(Written::Applied)) => known = Some(to),
            Ok(Ok(Written::Stale)) => known = None,
            failed => {
                let name = &sink.name;
                tracing::warn!("{id}: sink {name:?} {from} -> {to}: {failed:?}");
                known = None;
                tokio::time::sleep(crate::task::RESTART_DELAY).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
        assert_eq!(batch_size(&queue, 0), 1);
        assert_eq!(batch_size(&queue, limit - 1), 1);
        assert_eq!(batch_size(&queue, limit), 2);
    }
}
