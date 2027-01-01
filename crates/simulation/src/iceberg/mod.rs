//! Iceberg sinks, other writers, and an independent snapshot observer.

mod catalog;
mod files;
mod oracle;

use std::collections::BTreeMap;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Result;
use iceberg::TableIdent;
use kafstream::row::Mapped;
use kafstream::{ExactlyOnceSink, Row, SinkRecord, SinkTask, SinkWriter, TaskId, Written};
use kafstream_iceberg::simulation::{Bug, Event, Settings, external_snapshot};
use kafstream_iceberg::{Catalog, Iceberg, IcebergSink, IcebergWriter};

use crate::{Cluster, Host, Sim};
use catalog::Server;
use oracle::Oracle;

pub(crate) const ENDPOINTS: i32 = catalog::FILES + 1;
const NAMESPACE: &str = "output";

#[derive(Row)]
pub(crate) struct Old {
    count: i64,
}

impl Old {
    fn of(n: &u64) -> Self {
        let count = i64::try_from(*n).expect("simulated values fit in i64");
        Old { count }
    }
}

/// The row of another version of the program.
#[derive(Row)]
pub(crate) struct New {
    count: i64,
    twice: Option<i64>,
}

impl New {
    fn of(n: &u64) -> Self {
        let Old { count } = Old::of(n);
        New {
            count,
            twice: Some(2 * count),
        }
    }
}

type Shaped<R> = IcebergSink<String, u64, Mapped<fn(&u64) -> R, R>>;

enum Sink {
    Old(Shaped<Old>),
    New(Shaped<New>),
}

type Lost = (BTreeMap<String, u64>, BTreeMap<(String, TaskId), u64>);

pub(crate) struct Lake {
    sim: Arc<Sim>,
    catalog: Arc<Server>,
    oracle: Arc<Oracle>,
    /// A loss requested for this sink, and the losses already seen by each task.
    lost: Mutex<Lost>,
    freshness: Duration,
    cached_keys: usize,
    small_files: usize,
    bug: Option<Bug>,
}

impl Lake {
    pub fn new(sim: Arc<Sim>, cluster: Arc<Cluster>, bug: Option<Bug>) -> Arc<Self> {
        cluster.keep_decided();
        let oracle = Arc::new(Oracle::new(sim.clone(), cluster));
        let reader = oracle.clone();
        let (freshness, cached_keys, small_files) = {
            let mut dice = sim.dice();
            (
                Duration::from_millis(dice.u64(0..1800)),
                dice.usize(0..15),
                dice.usize(2..6),
            )
        };
        sim.log(format_args!("Iceberg freshness {freshness:?}, cache {cached_keys}, merge at {small_files} small files"));
        Arc::new(Self {
            sim,
            catalog: Arc::new(Server::new(move |table| reader.published(table))),
            oracle,
            lost: Mutex::default(),
            freshness,
            cached_keys,
            small_files,
            bug,
        })
    }

    pub fn sink(self: &Arc<Self>, host: Arc<Host>, name: &str, table: bool) -> Target {
        let catalog = Arc::new(self.catalog.client(self.sim.clone(), host));
        let oracle = self.oracle.clone();
        let (sim, lake, name) = (self.sim.clone(), self.clone(), name.to_string());
        let ident = format!("{NAMESPACE}.{name}");
        let iceberg = Iceberg::with_catalog(catalog)
            .freshness(self.freshness)
            .cached_keys(self.cached_keys)
            .simulation(Settings {
                bug: self.bug,
                small_files: self.small_files,
                observe: Arc::new(move |event| match event {
                    Event::Saved(attempt) => oracle.saved(attempt),
                    Event::LostTrack { task, what } => {
                        // With the index, the saved attempts are gone, and an old owner can still commit one of them.
                        let lost = lake.lost.lock().unwrap();
                        let mut gone = lost.1.keys();
                        if !gone.any(|(s, id)| *s == name && id.to_string() == task) {
                            sim.fail(format!("the index of {name} {task} has lost track: {what}"));
                        }
                    }
                }),
            });
        let sink = if table {
            iceberg.table(&ident)
        } else {
            iceberg.stream(&ident)
        };
        // The next version may have one more column, and the one after that may go back.
        let sink = match self.sim.dice().bool() {
            true => Sink::New(sink.row(New::of as fn(&u64) -> New)),
            false => Sink::Old(sink.row(Old::of as fn(&u64) -> Old)),
        };
        Target {
            lake: self.clone(),
            sink,
            upsert: table,
        }
    }

    pub async fn external(&self, name: &str, compact: bool) -> Result<()> {
        let name = TableIdent::from_strs([NAMESPACE, name])?;
        let Ok(found) = self.catalog.memory.load(&name).await else {
            return Ok(());
        };
        if found.metadata().current_snapshot().is_none() {
            return Ok(());
        }
        let (requirements, updates) = external_snapshot(&found, compact).await?;
        tokio::time::sleep(self.sim.delay(Duration::from_millis(70))).await;
        match self.catalog.publish(&name, requirements, updates).await {
            Ok(table) => self.sim.log(format_args!(
                "external compact={compact} {name} snapshot {:?}",
                table.metadata().current_snapshot_id()
            )),
            Err(e) => self
                .sim
                .log(format_args!("external {name} conflicted: {e:#}")),
        }
        Ok(())
    }

    pub fn lose(&self, name: &str) {
        *self
            .lost
            .lock()
            .unwrap()
            .0
            .entry(name.to_string())
            .or_default() += 1;
        self.sim
            .log(format_args!("lose the local Iceberg index of {name}"));
    }

    pub async fn check(&self) -> Result<()> {
        self.oracle.check().await
    }

    pub async fn check_last(&self) -> Result<()> {
        self.oracle.check_last().await
    }

    pub fn caught_up(&self, names: impl Iterator<Item = String>) -> bool {
        self.catalog.pending.load(Relaxed) == 0
            && names.into_iter().all(|n| self.oracle.caught_up(&n))
    }
}

pub(crate) struct Target {
    lake: Arc<Lake>,
    sink: Sink,
    upsert: bool,
}

pub(crate) struct Writer {
    lake: Arc<Lake>,
    writer: IcebergWriter<String, u64>,
    task: SinkTask,
    upsert: bool,
}

impl ExactlyOnceSink for Target {
    type Item = SinkRecord<String, u64>;
    type Writer = Writer;

    async fn open(&self, task: SinkTask) -> Result<Writer> {
        let writer = match &self.sink {
            Sink::Old(sink) => sink.open(task.clone()).await?,
            Sink::New(sink) => sink.open(task.clone()).await?,
        };
        Ok(Writer {
            lake: self.lake.clone(),
            writer,
            task,
            upsert: self.upsert,
        })
    }

    fn timeout(&self) -> Duration {
        match &self.sink {
            Sink::Old(sink) => sink.timeout(),
            Sink::New(sink) => sink.timeout(),
        }
    }
}

impl SinkWriter for Writer {
    type Item = SinkRecord<String, u64>;

    async fn position(&mut self) -> Result<u64> {
        if self.upsert {
            let name = &*self.task.sink;
            let key = (name.to_string(), self.task.id.clone());
            let erase = {
                let lost = self.lake.lost.lock().unwrap();
                let request = lost.0.get(name).copied().unwrap_or_default();
                let done = lost.1.get(&key).copied().unwrap_or_default();
                (request > done).then_some(request)
            };
            if let Some(erase) = erase {
                let storage = &self.task.storage;
                let mut scan = storage.scan(b"").await?;
                let mut old = Vec::new();
                while let Some((key, _)) = scan.next().await? {
                    old.push((key, None));
                }
                storage.write(old).await?;
                storage.flush().await?;
                self.lake.lost.lock().unwrap().1.insert(key, erase);
                self.lake
                    .sim
                    .log(format_args!("erased Iceberg index {name} {}", self.task.id));
            }
        }
        self.writer.position().await
    }

    async fn ready(&mut self) {
        self.writer.ready().await
    }

    async fn write(&mut self, from: u64, to: u64, items: &[Self::Item]) -> Result<Written> {
        self.writer.write(from, to, items).await
    }
}
