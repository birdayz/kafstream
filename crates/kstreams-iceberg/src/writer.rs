//! Writes what one task sends to a table.

use std::marker::PhantomData;
use std::sync::Arc;

use anyhow::{Result, bail};
use arrow_array::RecordBatch;
use kstreams::bytes::BytesMut;
use kstreams::{Key, SinkRecord, SinkTask, SinkWriter, Value, Written};

use crate::committer::{Data, Handle, Outcome, Request, Ticket};
use crate::files::{BATCH_ROWS, close, write};
use crate::index::Index;
use crate::rows::{Origin, Rows};
use crate::unique;

/// A batch from this size on becomes a file of its own, which the task encodes itself.
const OWN_FILE: usize = 8 << 20;

pub struct IcebergWriter<K, V> {
    committer: Arc<Handle>,
    /// Sub-topology and partition.
    name: String,
    partition: i32,
    rows: Rows,
    /// If the table has one row per key.
    index: Option<Index>,
    checkpoint: Option<u64>,
    /// The committer waits for us.
    ticket: Option<Ticket>,
    in_time: bool,
    types: PhantomData<fn() -> (K, V)>,
}

impl<K: Key, V: Value> IcebergWriter<K, V> {
    pub(crate) fn new(
        committer: Arc<Handle>,
        task: SinkTask,
        rows: Rows,
        cached_keys: Option<usize>,
    ) -> Self {
        IcebergWriter {
            committer,
            name: task.id.to_string(),
            partition: task.id.partition,
            rows,
            index: cached_keys.map(|n| Index::new(task.storage, task.id.partition, n)),
            ticket: None,
            checkpoint: None,
            in_time: false,
            types: PhantomData,
        }
    }

    /// All values, with places in this order. A row without a value is only there in a history.
    async fn encode(&mut self, to: u64, items: &[SinkRecord<K, V>]) -> Result<Data> {
        let table = self.committer.table()?;
        // What an attempt that was dropped has left behind.
        let _ = self.rows.finish()?;
        let (mut key, mut value) = (BytesMut::new(), BytesMut::new());
        let (mut writer, mut batches, mut size) = (None, Vec::new(), 0);
        let own_file = self.index.is_some();
        for (row, item) in (0..).zip(items) {
            if own_file && item.value.is_none() {
                continue;
            }
            key.clear();
            value.clear();
            item.key.write(&mut key);
            if let Some(v) = &item.value {
                v.write(&mut value);
            }
            let from = Origin {
                partition: self.partition,
                checkpoint: to,
                row,
            };
            let value = item.value.as_ref().map(|_| &value[..]);
            self.rows
                .push(from, item.timestamp.as_millis(), &key, value)?;
            if self.rows.len() >= BATCH_ROWS {
                batches.push(self.rows.finish()?);
                size += batches.last().map_or(0, RecordBatch::get_array_memory_size);
            }
            if own_file || size >= OWN_FILE {
                for batch in batches.drain(..) {
                    write(&mut writer, &table, batch).await?;
                }
            }
        }
        batches.push(self.rows.finish()?);
        if writer.is_none() && !own_file {
            batches.retain(|b| b.num_rows() > 0);
            return Ok(Data::Rows(batches));
        }
        for batch in batches {
            write(&mut writer, &table, batch).await?;
        }
        Ok(Data::Files {
            added: close(writer).await?,
            deleted: Default::default(),
            removed: Default::default(),
        })
    }
}

impl<K: Key, V: Value> SinkWriter for IcebergWriter<K, V> {
    type Item = SinkRecord<K, V>;

    async fn position(&mut self) -> Result<u64> {
        (self.ticket, self.in_time) = (None, false);
        self.checkpoint = None;
        let found = self.committer.find(&self.name).await?;
        self.rows
            .use_table(found.table.metadata().current_schema())?;
        if let Some(index) = &mut self.index {
            index.follow(&found).await?;
        }
        self.checkpoint = Some(found.position.checkpoint);
        Ok(found.position.checkpoint)
    }

    async fn ready(&mut self) {
        if self.ticket.is_none() {
            self.ticket = Some(self.committer.ticket());
        }
        self.committer.due().await;
        self.in_time = true;
    }

    async fn write(&mut self, from: u64, to: u64, items: &[Self::Item]) -> Result<Written> {
        let ticket = self.ticket.take();
        let urgent = !std::mem::take(&mut self.in_time);
        // Never save an attempt for a checkpoint other than the one the index follows.
        if self.checkpoint != Some(from) {
            return Ok(Written::Stale);
        }
        self.checkpoint = None;
        let attempt = unique().simple().to_string();
        let mut data = self.encode(to, items).await?;
        let mut saved = None;
        if let (Some(index), Data::Files { added, .. }) = (&mut self.index, &mut data) {
            let mut key = BytesMut::new();
            let keys = items.iter().map(|item| {
                item.key.write(&mut key);
                (key.split().freeze(), item.value.is_some())
            });
            let (rows, table) = (&self.rows, self.committer.table()?);
            let (mut changes, all) = index
                .prepare(
                    keys.collect(),
                    std::mem::take(added),
                    &table,
                    rows,
                    &self.committer,
                )
                .await?;
            index.save(&attempt, from, &mut changes).await?;
            saved = Some(changes);
            data = all;
        }
        let request = Request {
            task: self.name.clone(),
            from,
            to,
            attempt: attempt.clone(),
            base: self.index.as_ref().map(Index::base),
            data,
            urgent,
        };
        match self.committer.commit(request, ticket).await? {
            Outcome::Applied => {
                if let (Some(index), Some(saved)) = (&mut self.index, saved) {
                    index.finish(&attempt, saved).await?;
                }
                self.checkpoint = Some(to);
                Ok(Written::Applied)
            }
            Outcome::Stale => Ok(Written::Stale),
            Outcome::WrongIndex => {
                if let Some(index) = &mut self.index {
                    index.distrust().await?;
                }
                bail!("the index does not fit to the table, and will be built again")
            }
        }
    }
}
