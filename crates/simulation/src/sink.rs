//! A sink on the other side of a connection: rows and progress change in the same step.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Result, ensure};
use kafstream::{
    AtLeastOnceSink, Delivery, ExactlyOnceSink, Failed, SinkRecord, SinkTask, SinkWriter, TaskId,
    Written,
};

use crate::kafka::Seen;
use crate::{Cluster, Host, Sim};

#[derive(Default)]
pub(crate) struct Sinks(
    Mutex<BTreeMap<(String, TaskId), Progress>>,
    /// Everything that has arrived at a system without progress, see [`LooseSink`].
    Mutex<BTreeMap<String, Vec<Arrived>>>,
);

/// ID, version, key and value.
type Arrived = (String, u64, String, u64);

#[derive(Default)]
struct Progress {
    position: u64,
    rows: Vec<(String, u64)>,
}

impl Sinks {
    /// What a system has that ignores an ID that it knows, or for a table, versions that are not newer.
    pub(crate) fn read_loose(&self, name: &str, table: bool) -> Result<Vec<Seen>> {
        let all = self.1.lock().unwrap();
        let mut ids = BTreeMap::new();
        let mut newest = BTreeMap::new();
        let mut rows = Vec::new();
        for (id, version, key, value) in all.get(name).into_iter().flatten() {
            let row = (*version, key.clone(), *value);
            let known = ids.entry(id).or_insert_with(|| row.clone());
            ensure!(*known == row, "{id} is {known:?}, and then {row:?}");
            if table {
                let old = newest.entry(key).or_insert((*version, *value));
                *old = (*old).max((*version, *value));
            } else if known.0 == *version && !rows.contains(&(id, key, value)) {
                rows.push((id, key, value));
            }
        }
        let table = newest.iter().map(|(key, (_, value))| (*key, value));
        let rows = rows.iter().map(|(_, key, value)| (*key, *value));
        let seen = |(i, (key, value)): (usize, (&String, &u64))| Seen {
            offset: i as i64,
            key: Some(key.as_bytes().into()),
            value: Some(value.to_be_bytes().into()),
        };
        Ok(rows.chain(table).enumerate().map(seen).collect())
    }

    pub(crate) fn read(&self, name: &str, part: Option<i32>) -> Vec<Seen> {
        let all = self.0.lock().unwrap();
        all.iter()
            .filter(|((sink, task), _)| sink == name && part.is_none_or(|p| task.partition == p))
            .flat_map(|(_, data)| &data.rows)
            .enumerate()
            .map(|(i, (key, value))| Seen {
                offset: i as i64,
                key: Some(key.as_bytes().into()),
                value: Some(value.to_be_bytes().into()),
            })
            .collect()
    }
}

#[derive(Clone)]
pub(crate) struct SimSink {
    pub host: Arc<Host>,
    pub sim: Arc<Sim>,
    pub cluster: Arc<Cluster>,
    pub sinks: Arc<Sinks>,
    pub name: String,
    pub table: bool,
}

/// A system that only takes items. Some requests fail in part, and some answers get lost.
pub(crate) struct LooseSink(pub SimSink);

impl AtLeastOnceSink for LooseSink {
    type Item = SinkRecord<String, u64>;

    async fn write(&self, items: &[Delivery<Self::Item>]) -> Result<Vec<Failed>> {
        let LooseSink(sink) = self;
        sink.request().await?;
        let keys: BTreeSet<_> = items.iter().map(|i| &i.item.key).collect();
        if keys.len() != items.len() {
            sink.sim
                .fail(format!("{}: a key twice in one batch", sink.name));
        }
        let mut failed = Vec::new();
        let broken = sink.sim.fault(0.1);
        for (index, i) in items.iter().enumerate() {
            if broken && sink.sim.dice().bool() {
                let error = anyhow::anyhow!("not this one");
                failed.push(Failed { index, error });
                continue;
            }
            let value = i.item.value.expect("no deletions in this topology");
            let row = (i.id.clone(), i.version, i.item.key.clone(), value);
            let mut all = sink.sinks.1.lock().unwrap();
            all.entry(sink.name.clone()).or_default().push(row);
        }
        if sink.sim.fault(0.05) {
            std::future::pending::<()>().await;
        }
        sink.host.pass().await;
        Ok(failed)
    }

    fn batch_items(&self) -> usize {
        // Always the same for the same instance.
        1 + self.0.host.name.len() % 5
    }
}

impl SimSink {
    async fn request(&self) -> Result<()> {
        self.host.pass().await;
        tokio::time::sleep(self.sim.delay(Duration::from_millis(40))).await;
        self.host.pass().await;
        ensure!(
            !self.sim.fault(0.03),
            "{}: request to sink failed",
            self.host.name
        );
        Ok(())
    }
}

pub(crate) struct SimWriter {
    sink: SimSink,
    task: TaskId,
}

impl ExactlyOnceSink for SimSink {
    type Item = SinkRecord<String, u64>;
    type Writer = SimWriter;

    async fn open(&self, task: SinkTask) -> Result<SimWriter> {
        self.request().await?;
        Ok(SimWriter {
            sink: self.clone(),
            task: task.id,
        })
    }
}

impl SinkWriter for SimWriter {
    type Item = SinkRecord<String, u64>;

    async fn position(&mut self) -> Result<u64> {
        self.sink.request().await?;
        self.sink.position(&self.task)
    }

    async fn ready(&mut self) {
        let wait = self.sink.sim.dice().u64(0..500);
        tokio::time::sleep(Duration::from_millis(wait)).await;
    }

    async fn write(&mut self, from: u64, to: u64, items: &[Self::Item]) -> Result<Written> {
        self.sink.write(&self.task, from, to, items).await
    }
}

impl SimSink {
    fn position(&self, task: &TaskId) -> Result<u64> {
        let map = self.sinks.0.lock().unwrap();
        Ok(map
            .get(&(self.name.clone(), task.clone()))
            .map_or(0, |p| p.position))
    }

    async fn write(
        &self,
        task: &TaskId,
        from: u64,
        to: u64,
        items: &[SinkRecord<String, u64>],
    ) -> Result<Written> {
        self.request().await?;
        {
            let mut map = self.sinks.0.lock().unwrap();
            let progress = map.entry((self.name.clone(), task.clone())).or_default();
            if progress.position != from {
                return Ok(Written::Stale);
            }
            let committed = self
                .cluster
                .decided_checkpoint("app", &task.sub, task.partition);
            if to > committed {
                self.sim.fail(format!(
                    "{}: sink {} wrote checkpoint {to} before Kafka (at {committed})",
                    task, self.name
                ));
            }
            if self.table {
                let keys: BTreeSet<_> = items.iter().map(|i| &i.key).collect();
                if keys.len() != items.len() {
                    self.sim.fail(format!(
                        "{}: table sink {} got repeated keys in one batch",
                        task, self.name
                    ));
                }
            }
            progress.rows.extend(items.iter().map(|i| {
                (
                    i.key.clone(),
                    i.value.expect("no deletions in this topology"),
                )
            }));
            progress.position = to;
        }
        self.sim.log(format_args!(
            "{}: sink {} {task} {from} -> {to} ({} items)",
            self.host.name,
            self.name,
            items.len()
        ));
        if self.sim.fault(0.05) {
            self.sim
                .log(format_args!("{}: sink answer lost", self.host.name));
            std::future::pending::<()>().await;
        }
        self.host.pass().await;
        Ok(Written::Applied)
    }
}
