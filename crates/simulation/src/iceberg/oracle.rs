//! Check the real reader against the Kafka decisions at each catalog publication.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result, ensure};
use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use futures::TryStreamExt;
use iceberg::table::Table;
use serde::Deserialize;

use crate::{Cluster, Sim};

type Record = (String, Option<u64>);
type Ordered = (i32, i64, i64);
type Positions = BTreeMap<i32, u64>;

#[derive(Default, Deserialize)]
struct Progress {
    snapshot: i64,
    base: i64,
    tasks: BTreeMap<String, Position>,
}

#[derive(Deserialize)]
struct Position {
    checkpoint: u64,
    attempt: String,
}

struct Publication {
    table: Table,
    upsert: bool,
    wanted: BTreeMap<i32, Vec<Record>>,
}

#[derive(Default)]
struct Seen {
    count: u64,
    positions: Positions,
    external: i64,
    snapshot: i64,
}

#[derive(Default)]
struct State {
    tables: BTreeMap<String, Seen>,
    unchecked: VecDeque<Publication>,
    /// Not read yet, because there are many.
    last: BTreeMap<String, Publication>,
    saved: BTreeSet<String>,
}

pub(crate) struct Oracle {
    sim: Arc<Sim>,
    cluster: Arc<Cluster>,
    state: Mutex<State>,
}

impl Oracle {
    pub fn new(sim: Arc<Sim>, cluster: Arc<Cluster>) -> Self {
        Self {
            sim,
            cluster,
            state: Mutex::default(),
        }
    }

    pub fn saved(&self, attempt: String) {
        self.state.lock().unwrap().saved.insert(attempt);
    }

    pub fn published(&self, table: Table) {
        let name = table.identifier();
        let id = table.metadata().current_snapshot_id();
        if let Err(e) = self.record(&table) {
            self.sim.fail(format!("{name} snapshot {id:?}: {e:#}"));
        }
    }

    fn record(&self, table: &Table) -> Result<()> {
        let name = table.identifier().name();
        // A commit that only adds columns publishes no rows.
        let Some(id) = table.metadata().current_snapshot_id() else {
            return Ok(());
        };
        let property = format!("kstreams.app.{name}");
        let props = table.metadata().properties();
        let progress: Progress = props
            .get(&property)
            .map(|p| serde_json::from_str(p))
            .transpose()?
            .unwrap_or_default();
        let upsert = table
            .metadata()
            .current_schema()
            .field_by_name("_tombstone")
            .is_none();
        let mut state = self.state.lock().unwrap();
        if state.tables.get(name).is_some_and(|t| t.snapshot == id) {
            return Ok(());
        }
        let mut seen = state.tables.remove(name).unwrap_or_default();
        let owned = id == progress.snapshot;
        if !owned {
            seen.external = id;
        } else {
            ensure!(
                progress.base == seen.external,
                "ignored external change: progress uses {}, latest external snapshot is {}",
                progress.base,
                seen.external
            );
        }
        let mut now = Positions::new();
        let mut wanted = BTreeMap::new();
        for (task, position) in progress.tasks {
            let (sub, part) = task.rsplit_once('/').context("task partition")?;
            let part = part.parse()?;
            let to = position.checkpoint;
            let before = seen.positions.get(&part).copied().unwrap_or_default();
            ensure!(
                to >= before,
                "{task}: position went back from {before} to {to}"
            );
            let decided = self.cluster.decided_checkpoint("app", sub, part);
            ensure!(
                to <= decided,
                "{task}: published checkpoint {to} before Kafka (at {decided})"
            );
            if upsert && to > before {
                ensure!(
                    state.saved.contains(&position.attempt),
                    "{task}: committed attempt {} before saving it",
                    position.attempt
                );
            }
            let checkpoints = self.cluster.decided_rows(name, part, to);
            ensure!(
                checkpoints.last().is_some_and(|(at, _)| *at == to),
                "{task}: position {to} did not end at a Kafka checkpoint with rows"
            );
            let mut rows = Vec::new();
            for (_, batch) in checkpoints {
                for r in &*batch {
                    let key =
                        String::from_utf8(r.key.clone().context("Kafka output with no key")?)?;
                    let value = r
                        .value
                        .as_deref()
                        .map(<u64 as kafstream::Value>::read)
                        .transpose()?;
                    rows.push((key, value));
                }
            }
            if upsert {
                let mut last = BTreeMap::new();
                for (key, value) in rows {
                    match value {
                        Some(value) => {
                            last.insert(key, Some(value));
                        }
                        None => {
                            last.remove(&key);
                        }
                    }
                }
                rows = last.into_iter().collect();
            }
            wanted.insert(part, rows);
            now.insert(part, to);
        }
        ensure!(
            seen.positions.keys().all(|p| now.contains_key(p)),
            "a task's position disappeared"
        );
        seen.positions = now;
        seen.snapshot = id;
        seen.count += 1;
        // Each has all rows of the ones before. The last one is always checked, see `check_last`.
        let read = seen.count <= 100 || seen.count.is_multiple_of(10);
        state.tables.insert(name.to_string(), seen);
        let publication = Publication {
            table: table.clone(),
            upsert,
            wanted,
        };
        match read {
            true => state.unchecked.push_back(publication),
            false => drop(state.last.insert(name.to_string(), publication)),
        }
        Ok(())
    }

    pub async fn check(&self) -> Result<()> {
        loop {
            let next = self.state.lock().unwrap().unchecked.pop_front();
            let Some(publication) = next else {
                return Ok(());
            };
            publication.check().await?;
        }
    }

    pub async fn check_last(&self) -> Result<()> {
        let last = std::mem::take(&mut self.state.lock().unwrap().last);
        for publication in last.into_values() {
            publication.check().await?;
        }
        Ok(())
    }

    pub fn caught_up(&self, name: &str) -> bool {
        let state = self.state.lock().unwrap();
        let seen = state.tables.get(name);
        (0..self.cluster.partitions(name)).all(|p| {
            let last = self
                .cluster
                .decided_rows(name, p, u64::MAX)
                .last()
                .map_or(0, |(at, _)| *at);
            let found = seen.and_then(|s| s.positions.get(&p)).copied().unwrap_or(0);
            last == found
        })
    }
}

impl Publication {
    async fn check(self) -> Result<()> {
        let table = self.table;
        let name = table.identifier();
        let at = table.metadata().current_snapshot_id();
        let rows = read(&table)
            .await
            .with_context(|| format!("read {name} snapshot {at:?}"))?;
        ensure!(
            rows.windows(2).all(|pair| pair[0].0 < pair[1].0),
            "{name} snapshot {at:?}: repeated row position: {rows:?}"
        );
        let mut got = BTreeMap::<i32, Vec<_>>::new();
        let mut keys = BTreeSet::new();
        for ((part, _, _), row) in rows {
            if self.upsert {
                ensure!(
                    keys.insert(row.0.clone()),
                    "{name} snapshot {at:?}: duplicate key {:?}",
                    row.0
                );
            }
            got.entry(part).or_default().push(row);
        }
        let mut wanted = self.wanted;
        wanted.retain(|_, rows| !rows.is_empty());
        if self.upsert {
            got.values_mut().for_each(|rows| rows.sort_unstable());
        }
        ensure!(
            got == wanted,
            "{name} snapshot {at:?}: wanted {wanted:?}, got {got:?}"
        );
        Ok(())
    }
}

async fn read(table: &Table) -> Result<Vec<(Ordered, Record)>> {
    let mut scan = table
        .scan()
        .with_concurrency_limit(1)
        .build()?
        .to_arrow()
        .await?;
    let mut rows = Vec::new();
    while let Some(batch) = scan.try_next().await? {
        let column = |name| {
            batch
                .column_by_name(name)
                .with_context(|| format!("no column {name}"))
        };
        let keys = column("key")?.as_string::<i32>();
        let parts = column("_task")?.as_primitive::<Int32Type>();
        let checkpoints = column("_checkpoint")?.as_primitive::<Int64Type>();
        let order = column("_row")?.as_primitive::<Int64Type>();
        let values = column("count")?.as_primitive::<Int64Type>();
        let deleted = batch
            .column_by_name("_tombstone")
            .map(|column| column.as_boolean());
        let twice = batch.column_by_name("twice");
        let twice = twice.map(|column| column.as_primitive::<Int64Type>());
        for i in 0..batch.num_rows() {
            // Only some versions of the program have this column.
            if let Some(twice) = twice.filter(|t| t.is_valid(i)) {
                ensure!(twice.value(i) == 2 * values.value(i), "wrong new column");
            }
            let key = keys.value(i).to_string();
            let value = if deleted.is_some_and(|d| d.value(i)) {
                None
            } else {
                Some(values.value(i).try_into()?)
            };
            let order = (parts.value(i), checkpoints.value(i), order.value(i));
            rows.push((order, (key, value)));
        }
    }
    rows.sort_unstable_by_key(|r| r.0);
    Ok(rows)
}
