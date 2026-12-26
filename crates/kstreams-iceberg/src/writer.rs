//! Writes what one task sends to a table.

use std::marker::PhantomData;
use std::sync::Arc;

use anyhow::{Result, bail};
use arrow_array::RecordBatch;
use futures::future::BoxFuture;
use kstreams::bytes::BytesMut;
use kstreams::{Key, SinkRecord, SinkTask, SinkWriter, Value, Written};

use crate::committer::{Data, Found, Handle, Outcome, Request, Shape, Ticket, shape};
use crate::files::{BATCH_BYTES, BATCH_ROWS, close, write};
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
    /// A cancelled position call leaves the index here. Dropping the writer stops it.
    following: Option<BoxFuture<'static, (Index, Result<Found>)>>,
    checkpoint: Option<u64>,
    shape: Option<Shape>,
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
            committer: committer.clone(),
            name: task.id.to_string(),
            partition: task.id.partition,
            rows,
            index: cached_keys.map(|n| {
                Index::new(
                    task.storage,
                    &task.id,
                    n,
                    #[cfg(feature = "simulation")]
                    committer.simulation.clone(),
                )
            }),
            following: None,
            ticket: None,
            checkpoint: None,
            shape: None,
            in_time: false,
            types: PhantomData,
        }
    }

    async fn follow(&mut self) -> Result<Found> {
        loop {
            let resumed = self.following.is_some();
            if !resumed {
                let found =
                    waiting(&self.name, "the committer", self.committer.find(&self.name)).await?;
                self.rows
                    .use_table(found.table.metadata().current_schema())?;
                let Some(mut index) = self.index.take() else {
                    return Ok(found);
                };
                let committer = self.committer.clone();
                self.following = Some(Box::pin(async move {
                    let result = index.follow(&found, &committer.rebuilds).await;
                    (index, result.map(|()| found))
                }));
            }
            let following = self.following.as_mut().expect("following the table");
            let (index, result) = waiting(&self.name, "the index", following).await;
            self.index = Some(index);
            self.following = None;
            let found = result?;
            if !resumed {
                return Ok(found);
            }
            // A previous position call saw this table. Ask again for the current one;
            // follow will only rebuild if the attempt or base has changed.
        }
    }

    /// All values, with places in this order. A row without a value is only there in a history.
    async fn encode(
        &mut self,
        table: &iceberg::table::Table,
        to: u64,
        items: &[SinkRecord<K, V>],
    ) -> Result<Data> {
        // What an attempt that was dropped has left behind.
        let _ = self.rows.finish()?;
        let (mut key, mut value) = (BytesMut::new(), BytesMut::new());
        let (mut writer, mut batches, mut size) = (None, Vec::new(), 0);
        let own_file = self.index.is_some();
        let mut batch_bytes = 0;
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
            batch_bytes += key.len() + value.len();
            let value = item.value.as_ref().map(|_| &value[..]);
            self.rows
                .push(from, item.timestamp.as_millis(), &key, value)?;
            if self.rows.len() >= BATCH_ROWS || batch_bytes >= BATCH_BYTES {
                batch_bytes = 0;
                batches.push(self.rows.finish()?);
                size += batches.last().map_or(0, RecordBatch::get_array_memory_size);
            }
            if own_file || size >= OWN_FILE {
                for batch in batches.drain(..) {
                    write(&mut writer, table, batch).await?;
                }
            }
        }
        batches.push(self.rows.finish()?);
        if writer.is_none() && !own_file {
            batches.retain(|b| b.num_rows() > 0);
            return Ok(Data::Rows(batches));
        }
        for batch in batches {
            write(&mut writer, table, batch).await?;
        }
        Ok(Data::Files {
            added: close(writer).await?,
            deleted: Default::default(),
            removed: Default::default(),
        })
    }
}

/// Explain long waits before the engine reports its timeout.
async fn waiting<T>(task: &str, what: &str, work: impl Future<Output = T>) -> T {
    tokio::pin!(work);
    tokio::select! {
        biased;
        value = &mut work => value,
        () = tokio::time::sleep(crate::REQUEST_TIMEOUT) => {
            tracing::info!("{task}: Iceberg position still waiting for {what}; work continues across timeouts");
            work.await
        }
    }
}

impl<K: Key, V: Value> SinkWriter for IcebergWriter<K, V> {
    type Item = SinkRecord<K, V>;

    async fn position(&mut self) -> Result<u64> {
        (self.ticket, self.in_time) = (None, false);
        self.checkpoint = None;
        let found = self.follow().await?;
        self.shape = Some(shape(&found.table));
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
        let table = self.committer.table()?;
        if self.shape != Some(shape(&table)) {
            return Ok(Written::Stale);
        }
        let mut data = self.encode(&table, to, items).await?;
        let mut saved = None;
        #[cfg(not(feature = "simulation"))]
        let save_before = true;
        #[cfg(feature = "simulation")]
        let save_before = !self
            .committer
            .simulation
            .as_ref()
            .is_some_and(|s| s.bug == Some(crate::simulation::Bug::SaveAfterCommit));
        if let (Some(index), Data::Files { added, .. }) = (&mut self.index, &mut data) {
            let mut key = BytesMut::new();
            let keys = items.iter().map(|item| {
                item.key.write(&mut key);
                (key.split().freeze(), item.value.is_some())
            });
            let Some((mut changes, all)) = index
                .prepare(
                    keys.collect(),
                    std::mem::take(added),
                    &table,
                    &self.rows,
                    &self.committer,
                )
                .await?
            else {
                return Ok(Written::Stale);
            };
            if save_before {
                index.save(&attempt, from, &mut changes).await?;
                tracing::trace!(name: "iceberg-staged", %attempt, from, to);
            }
            saved = Some(changes);
            data = all;
        }
        let request = Request {
            task: self.name.clone(),
            shape: shape(&table),
            from,
            to,
            attempt: attempt.clone(),
            base: self.index.as_ref().map(Index::base),
            data,
            urgent,
        };
        match self.committer.commit(request, ticket).await? {
            Outcome::Applied => {
                if let (Some(index), Some(mut saved)) = (&mut self.index, saved) {
                    if !save_before {
                        index.save(&attempt, from, &mut saved).await?;
                    }
                    index.finish(&attempt, saved).await?;
                    tracing::trace!(name: "iceberg-applied", %attempt, to);
                }
                self.checkpoint = Some(to);
                Ok(Written::Applied)
            }
            Outcome::Stale => Ok(Written::Stale),
            Outcome::WrongIndex => {
                #[cfg(feature = "simulation")]
                if let Some(sim) = &self.committer.simulation {
                    let (task, what) = (self.name.clone(), "the commit refuses it".to_string());
                    (sim.observe)(crate::simulation::Event::LostTrack { task, what });
                }
                if let Some(index) = &mut self.index {
                    index.distrust().await?;
                }
                bail!("the index does not fit to the table, and will be built again")
            }
        }
    }
}
