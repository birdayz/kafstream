//! A sink on the other side of a connection: rows and progress change in the same step.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Result, ensure};
use kstreams::{ExactlyOnceSink, SinkRecord, SinkTask, SinkWriter, TaskId, Written};

use crate::kafka::Seen;
use crate::{Cluster, Host, Sim};

#[derive(Default)]
pub(crate) struct Sinks(Mutex<BTreeMap<(String, TaskId), Progress>>);

#[derive(Default)]
struct Progress {
    position: u64,
    rows: Vec<(String, u64)>,
}

impl Sinks {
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
