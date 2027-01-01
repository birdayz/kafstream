//! One commit for all tasks of an instance that write to a table (O-7 in `docs/spec`).
//!
//! Proven in `proofs/KStreams/SharedSink.lean`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail, ensure};
use arrow_array::RecordBatch;
use iceberg::TableIdent;
use iceberg::spec::{DataFile, FormatVersion, Schema};
use iceberg::table::Table;
use iceberg::{TableRequirement, TableUpdate};
use roaring::RoaringTreemap;
use serde::{Deserialize, Serialize};
use tokio::sync::{Notify, mpsc, oneshot, watch};
use tokio::time::Instant;

use crate::catalog::Catalog;
use crate::commit::{Change, Content, Snapshots, new_snapshot_id};
use crate::files::{close, write};
use crate::request;
use crate::schema::Columns;

const PREFIX: &str = "kstreams.";
const MAX_TRIES: u32 = 6;

/// Where a table is, and what it has to look like.
#[derive(Clone)]
pub(crate) struct Target {
    pub catalog: Arc<dyn Catalog>,
    pub table: TableIdent,
    pub columns: Columns,
    pub upsert: bool,
    pub freshness: Duration,
    #[cfg(feature = "simulation")]
    pub simulation: Option<Arc<crate::simulation::Settings>>,
}

/// A property of the table, for each sink.
#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct Progress {
    /// Our last snapshot. If the current one is another, somebody else has changed the table.
    snapshot: i64,
    /// Nobody else has changed the table after this snapshot, or at all if it is 0.
    base: i64,
    tasks: BTreeMap<String, Position>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Position {
    pub checkpoint: u64,
    /// The last attempt that has worked. Empty if there was none.
    pub attempt: String,
}

impl Progress {
    fn of(table: &Table, property: &str, notice_external: bool) -> Result<Self> {
        let properties = table.metadata().properties();
        let mut progress: Progress = match properties.get(property) {
            None => Self::default(),
            Some(json) => serde_json::from_str(json).context("progress in the table property")?,
        };
        let current = table.metadata().current_snapshot_id().unwrap_or(0);
        if notice_external && current != progress.snapshot {
            progress.base = current;
        }
        Ok(progress)
    }
}

/// The table, and how far a task is in it.
pub(crate) struct Found {
    pub table: Table,
    pub position: Position,
    pub base: i64,
}

pub(crate) type Shape = (uuid::Uuid, i32);

pub(crate) fn shape(table: &Table) -> Shape {
    let meta = table.metadata();
    (meta.uuid(), meta.current_schema_id())
}

pub(crate) enum Data {
    Rows(Vec<RecordBatch>),
    Files {
        added: Vec<DataFile>,
        deleted: BTreeMap<String, RoaringTreemap>,
        /// How many rows the merge left out of each file, including this batch.
        removed: BTreeMap<String, u64>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Outcome {
    Applied,
    Stale,
    /// The index of the task does not fit to the table, although it should.
    WrongIndex,
}

pub(crate) struct Request {
    pub task: String,
    pub shape: Shape,
    pub from: u64,
    pub to: u64,
    pub attempt: String,
    /// What the index was made for, if there is one.
    pub base: Option<i64>,
    pub data: Data,
    /// Does not want to wait until a commit is due.
    pub urgent: bool,
}

type Deleted = HashMap<String, Arc<RoaringTreemap>>;

struct Merge {
    task: String,
    attempt: String,
    base: i64,
    paths: Vec<String>,
}

enum Message {
    Find(String, Instant, oneshot::Sender<Result<Found>>),
    Deleted(Merge, oneshot::Sender<Result<Option<Deleted>>>),
    Commit(Waiting),
}

type Waiting = (Request, oneshot::Sender<Result<Outcome>>);

/// When the next commit is due.
#[derive(Clone, Copy)]
struct Gate {
    due: Instant,
    busy: bool,
}

/// How many writers are about to send something.
#[derive(Default)]
struct Preparing {
    count: AtomicUsize,
    changed: Notify,
}

/// The committer does not commit before this is dropped, or some time has passed.
pub(crate) struct Ticket(Arc<Preparing>);

impl Drop for Ticket {
    fn drop(&mut self) {
        self.0.count.fetch_sub(1, SeqCst);
        self.0.changed.notify_one();
    }
}

/// The connection of the writers to the committer. It ends when all of them are gone.
pub(crate) struct Handle {
    pub property: String,
    pub rebuilds: tokio::sync::Semaphore,
    #[cfg(feature = "simulation")]
    pub simulation: Option<Arc<crate::simulation::Settings>>,
    send: mpsc::UnboundedSender<Message>,
    gate: watch::Receiver<Gate>,
    /// Last loaded, possibly *before* our last commit. Supplies credentials and locations;
    /// the writer checks the schema and the committer checks it again before committing.
    /// Never use it to decide the position of a task or which rows to merge.
    table: watch::Receiver<Option<Table>>,
    preparing: Arc<Preparing>,
}

impl Handle {
    /// `property` is the one that says how far the tasks are.
    pub fn start(target: Target, property: String) -> Self {
        let (send, receive) = mpsc::unbounded_channel();
        let due = Instant::now();
        let (gate, gate_) = watch::channel(Gate { due, busy: false });
        let (table, table_) = watch::channel(None);
        let preparing = Arc::<Preparing>::default();
        #[cfg(feature = "simulation")]
        let simulation = target.simulation.clone();
        let snapshots = Snapshots::default();
        #[cfg(feature = "simulation")]
        let snapshots = snapshots.with_bug(simulation.as_ref().and_then(|s| s.bug));
        let committer = Committer {
            target,
            property: property.clone(),
            exists: false,
            fits: None,
            loaded: None,
            table,
            gate,
            preparing: preparing.clone(),
            snapshots,
        };
        tokio::spawn(committer.run(receive));
        Handle {
            property,
            rebuilds: tokio::sync::Semaphore::new(2),
            #[cfg(feature = "simulation")]
            simulation,
            send,
            gate: gate_,
            table: table_,
            preparing,
        }
    }

    pub fn is_gone(&self) -> bool {
        self.send.is_closed()
    }

    pub async fn find(&self, task: &str) -> Result<Found> {
        self.ask(|reply| Message::Find(task.to_string(), Instant::now(), reply))
            .await?
    }

    /// Which rows of these data files are deleted.
    pub async fn deleted(
        &self,
        task: &str,
        attempt: &str,
        base: i64,
        paths: Vec<String>,
    ) -> Result<Option<Deleted>> {
        let merge = Merge {
            task: task.to_string(),
            attempt: attempt.to_string(),
            base,
            paths,
        };
        self.ask(|reply| Message::Deleted(merge, reply)).await?
    }

    /// The ticket is given back when the request is on its way.
    pub async fn commit(&self, request: Request, ticket: Option<Ticket>) -> Result<Outcome> {
        let answer = self.ask(|reply| Message::Commit((request, reply)));
        drop(ticket);
        answer.await?
    }

    fn ask<T>(
        &self,
        message: impl FnOnce(oneshot::Sender<T>) -> Message,
    ) -> impl Future<Output = Result<T>> {
        let (reply, answer) = oneshot::channel();
        // If it fails, so does the answer.
        let _ = self.send.send(message(reply));
        async move { answer.await.context("the committer has ended") }
    }

    /// The table as it was last seen. It has the credentials for the files.
    pub fn table(&self) -> Result<Table> {
        self.table.borrow().clone().context("no table yet")
    }

    pub fn ticket(&self) -> Ticket {
        self.preparing.count.fetch_add(1, SeqCst);
        Ticket(self.preparing.clone())
    }

    /// Waits until the next commit is due.
    pub async fn due(&self) {
        let mut gate = self.gate.clone();
        loop {
            let now = *gate.borrow_and_update();
            tokio::select! {
                biased;
                () = tokio::time::sleep_until(now.due), if !now.busy => return,
                changed = gate.changed() => if changed.is_err() {
                    return;
                }
            }
        }
    }
}

struct Committer {
    target: Target,
    property: String,
    exists: bool,
    /// The last version of the columns that has all of ours.
    fits: Option<Shape>,
    /// When the table was asked for.
    loaded: Option<Instant>,
    table: watch::Sender<Option<Table>>,
    gate: watch::Sender<Gate>,
    preparing: Arc<Preparing>,
    snapshots: Snapshots,
}

impl Committer {
    #[cfg(feature = "simulation")]
    fn bug(&self, bug: crate::simulation::Bug) -> bool {
        self.target
            .simulation
            .as_ref()
            .is_some_and(|s| s.bug == Some(bug))
    }

    fn notice_external(&self) -> bool {
        #[cfg(feature = "simulation")]
        if self.bug(crate::simulation::Bug::IgnoreExternal) {
            return false;
        }
        true
    }

    async fn run(mut self, mut receive: mpsc::UnboundedReceiver<Message>) {
        while let Some(message) = receive.recv().await {
            if let Some(first) = self.answer(message).await {
                let group = self.collect(first, &mut receive).await;
                let started = Instant::now();
                let due = started + self.target.freshness;
                self.gate.send_replace(Gate { due, busy: true });
                let mut group = group;
                self.commit(&mut group).await;
                self.gate.send_replace(Gate { due, busy: false });
            }
        }
    }

    /// Answers questions, and returns what has to be committed.
    async fn answer(&mut self, message: Message) -> Option<Waiting> {
        match message {
            Message::Commit(waiting) => return Some(waiting),
            Message::Find(task, since, reply) => {
                if !reply.is_closed() {
                    let _ = reply.send(self.find(&task, since).await);
                }
            }
            Message::Deleted(merge, reply) => {
                if !reply.is_closed() {
                    let _ = reply.send(self.deleted(merge).await);
                }
            }
        }
        None
    }

    async fn find(&mut self, task: &str, since: Instant) -> Result<Found> {
        // All tasks ask when the instance starts, and one answer is enough for them.
        if self.loaded.is_none_or(|at| at <= since) {
            self.load().await?;
        }
        let table = self.table()?;
        let mut progress = Progress::of(&table, &self.property, self.notice_external())?;
        Ok(Found {
            position: progress.tasks.remove(task).unwrap_or_default(),
            base: progress.base,
            table,
        })
    }

    async fn deleted(&mut self, merge: Merge) -> Result<Option<Deleted>> {
        // A task owns every row in the files it merges. So its attempt and the base
        // determine their deletion vectors, even if other tasks have committed since.
        let notice = self.notice_external();
        let fits = |table: &Table, property: &str| -> Result<bool> {
            let progress = Progress::of(table, property, notice)?;
            let attempt = progress.tasks.get(&merge.task).map_or("", |p| &p.attempt);
            Ok(progress.base == merge.base && attempt == merge.attempt)
        };
        let mut table = self.table()?;
        #[cfg(not(feature = "simulation"))]
        let check_base = true;
        #[cfg(feature = "simulation")]
        let check_base = !self.bug(crate::simulation::Bug::OutdatedMerge);
        if check_base && !fits(&table, &self.property)? {
            self.load().await?;
            table = self.table()?;
            if !fits(&table, &self.property)? {
                return Ok(None);
            }
        }
        let content = self.snapshots.content(&table).await?;
        let mut found = HashMap::new();
        for path in merge.paths {
            let rows = self.snapshots.deleted(&table, &content, &path).await?;
            found.insert(path, rows);
        }
        Ok(Some(found))
    }

    fn table(&self) -> Result<Table> {
        self.table.borrow().clone().context("no table yet")
    }

    async fn load(&mut self) -> Result<()> {
        let Target {
            catalog,
            table: name,
            columns,
            upsert,
            ..
        } = &self.target;
        if !self.exists {
            let version = match upsert {
                true => FormatVersion::V3,
                false => FormatVersion::V2,
            };
            request(
                "creating the table timed out",
                catalog.create(name, columns.schema()?, version),
            )
            .await?;
            self.exists = true;
        }
        let mut tries = 0;
        let (now, table) = loop {
            let now = Instant::now();
            let table = request("loading the table timed out", catalog.load(name)).await?;
            if self.fits == Some(shape(&table)) {
                break (now, table);
            }
            let metadata = table.metadata();
            let missing = columns.missing(metadata.current_schema(), metadata.last_column_id());
            let Some(schema) = missing.with_context(|| name.to_string())? else {
                self.fits = Some(shape(&table));
                break (now, table);
            };
            tracing::info!("{name}: adding new columns");
            let (requirements, updates) = add_columns(&table, schema);
            let commit = catalog.commit(name, requirements, updates);
            if let Err(e) = request("adding columns timed out", commit).await {
                tries += 1;
                // Another instance may have added them.
                ensure!(tries < MAX_TRIES, "{name}: cannot add columns: {e:#}");
                tokio::time::sleep(Duration::from_millis(50 << tries)).await;
            }
        };
        let metadata = table.metadata();
        ensure!(
            metadata.default_partition_spec().is_unpartitioned(),
            "{name}: partitioned tables are not supported yet"
        );
        if *upsert {
            ensure!(
                metadata.format_version() == FormatVersion::V3,
                "{name}: one row per key needs a table with format version 3"
            );
            // They would take the rows of each other for changes by others, forever.
            if let Some(other) = metadata
                .properties()
                .keys()
                .filter(|k| k.starts_with(PREFIX) && **k != self.property)
                .min()
            {
                let (app, sink) = other[PREFIX.len()..].split_once('.').unwrap_or((other, ""));
                let app = app.replace("%2E", ".").replace("%25", "%");
                bail!(
                    "{name}: application {app:?}, sink {sink:?} already writes to this table. Use another table, or remove property {other:?} if that sink is gone for good"
                );
            }
        }
        self.table.send_replace(Some(table));
        self.loaded = Some(now);
        Ok(())
    }

    /// Waits until a commit is due, and for those who have something to add.
    async fn collect(
        &mut self,
        first: Waiting,
        receive: &mut mpsc::UnboundedReceiver<Message>,
    ) -> Vec<Waiting> {
        let mut group = vec![first];
        let due = self.gate.borrow().due;
        while !group.iter().any(|(r, _)| r.urgent) && Instant::now() < due {
            tokio::select! {
                biased;
                message = receive.recv() => match message {
                    Some(m) => group.extend(self.answer(m).await),
                    None => return group,
                },
                () = tokio::time::sleep_until(due) => {}
            }
        }
        // Now is a good time for everybody.
        let now = Instant::now();
        self.gate.send_replace(Gate {
            due: now,
            busy: false,
        });
        let patience =
            (self.target.freshness / 2).clamp(Duration::from_millis(100), Duration::from_secs(5));
        while self.preparing.count.load(SeqCst) > 0 {
            tokio::select! {
                biased;
                message = receive.recv() => match message {
                    Some(m) => group.extend(self.answer(m).await),
                    None => return group,
                },
                () = self.preparing.changed.notified() => {}
                () = tokio::time::sleep_until(now + patience) => break,
            }
        }
        while let Ok(m) = receive.try_recv() {
            group.extend(self.answer(m).await);
        }
        group
    }

    async fn commit(&mut self, group: &mut Vec<Waiting>) {
        let mut written = None;
        let mut tries = 0;
        loop {
            match self.try_commit(group, &mut written).await {
                Ok(()) => return,
                Err(e) => {
                    // A slow group keeps going across caller timeouts and conflicts. A
                    // hung request, though, need not be retried for a caller who has gone.
                    if e.is::<tokio::time::error::Elapsed>() {
                        group.retain(|(_, reply)| !reply.is_closed());
                        if group.is_empty() {
                            return;
                        }
                    }
                    tries += 1;
                    let table = &self.target.table;
                    if tries == MAX_TRIES {
                        for (_, reply) in group.drain(..) {
                            let _ = reply.send(Err(anyhow!("cannot commit to {table}: {e:#}")));
                        }
                        return;
                    }
                    // Usually another instance was faster.
                    tracing::info!("committing to {table} again after: {e:#}");
                    let pause = (50 << tries) + fastrand::u64(..100);
                    tokio::time::sleep(Duration::from_millis(pause)).await;
                }
            }
        }
    }

    /// An unreadable deletion vector blocks only the tasks that need it.
    async fn fits(&mut self, table: &Table, content: &Content, data: &Data) -> Result<bool> {
        if let Data::Files {
            deleted, removed, ..
        } = data
        {
            for (path, count) in removed {
                if !content.data.contains_key(path) {
                    return Ok(false);
                }
                #[cfg(feature = "simulation")]
                if self.bug(crate::simulation::Bug::OutdatedMerge)
                    || self.bug(crate::simulation::Bug::NoMergeCountCheck)
                {
                    continue;
                }
                let old = self.snapshots.deleted(table, content, path).await?;
                if old.len() + deleted.get(path).map_or(0, RoaringTreemap::len) != *count {
                    return Ok(false);
                }
            }
            for (path, rows) in deleted {
                let old = self.snapshots.deleted(table, content, path).await?;
                if !old.is_disjoint(rows)
                    || !content
                        .data
                        .get(path)
                        .is_some_and(|f| rows.max() < Some(f.record_count()))
                {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    /// Those that are done are removed from the group, whatever happens to the others.
    async fn try_commit(
        &mut self,
        group: &mut Vec<Waiting>,
        written: &mut Option<(Vec<String>, Vec<DataFile>)>,
    ) -> Result<()> {
        self.load().await?;
        let table = self.table()?;
        let mut progress = Progress::of(&table, &self.property, self.notice_external())?;
        // Keep one request per task. If two owners raced, the later request gets a turn.
        let mut tasks = HashSet::new();
        for (r, reply) in std::mem::take(group).into_iter().rev() {
            let at = progress.tasks.get(&r.task).cloned().unwrap_or_default();
            let answer = if at.attempt == r.attempt {
                Ok(Outcome::Applied)
            } else if shape(&table) != r.shape
                || at.checkpoint != r.from
                || r.base.is_some_and(|b| b != progress.base)
            {
                Ok(Outcome::Stale)
            } else if !tasks.insert(r.task.clone()) {
                Err(anyhow!("another writer has a request for {}", r.task))
            } else {
                group.push((r, reply));
                continue;
            };
            let _ = reply.send(answer);
        }
        if group.is_empty() {
            return Ok(());
        }
        group.reverse();
        let content = self.snapshots.content(&table).await?;
        for (request, reply) in std::mem::take(group) {
            match self.fits(&table, &content, &request.data).await {
                Ok(true) => group.push((request, reply)),
                Ok(false) => drop(reply.send(Ok(Outcome::WrongIndex))),
                Err(e) => drop(reply.send(Err(e))),
            }
        }
        if group.is_empty() {
            return Ok(());
        }

        let mut change = Change::default();
        let mut batches = Vec::new();
        let mut sources = Vec::new();
        for (r, _) in &*group {
            match &r.data {
                Data::Rows(rows) => {
                    batches.extend(rows);
                    sources.push(r.attempt.clone());
                }
                Data::Files {
                    added,
                    deleted,
                    removed,
                } => {
                    change.added.extend(added.iter().cloned());
                    change.removed.extend(removed.keys().cloned());
                    for (path, rows) in deleted {
                        *change.deleted.entry(path.clone()).or_default() |= rows;
                    }
                }
            }
            progress.tasks.insert(
                r.task.clone(),
                Position {
                    checkpoint: r.to,
                    attempt: r.attempt.clone(),
                },
            );
        }
        // The file of the last try has the right rows, if nobody has left the group.
        if written.as_ref().is_none_or(|(of, _)| *of != sources) {
            let mut writer = None;
            for batch in batches {
                write(&mut writer, &table, batch.clone()).await?;
            }
            *written = Some((sources, close(writer).await?));
        }
        let shared = written.iter().flat_map(|(_, files)| files);
        change.added.extend(shared.cloned());
        let id = new_snapshot_id(&table);
        progress.snapshot = id;
        change
            .properties
            .insert(self.property.clone(), serde_json::to_string(&progress)?);
        let (files, removed) = (change.added.len(), change.removed.len());
        let (requirements, updates) =
            (self.snapshots.prepare(&table, &content, id, change)).await?;
        let name = &self.target.table;
        // Even a lost response may have advanced the table. The next find must reload.
        self.loaded = None;
        request(
            "catalog commit timed out",
            self.target.catalog.commit(name, requirements, updates),
        )
        .await?;
        tracing::trace!(name: "iceberg-committed", table = %name, snapshot = id);
        tracing::debug!(
            "{name}: committed {} tasks with {files} files, {removed} files merged",
            group.len()
        );
        for (_, reply) in group.drain(..) {
            let _ = reply.send(Ok(Outcome::Applied));
        }
        Ok(())
    }
}

/// Only if nobody else has changed the columns.
pub(crate) fn add_columns(
    table: &Table,
    schema: Schema,
) -> (Vec<TableRequirement>, Vec<TableUpdate>) {
    let metadata = table.metadata();
    (
        vec![
            TableRequirement::UuidMatch {
                uuid: metadata.uuid(),
            },
            TableRequirement::CurrentSchemaIdMatch {
                current_schema_id: metadata.current_schema_id(),
            },
            TableRequirement::LastAssignedFieldIdMatch {
                last_assigned_field_id: metadata.last_column_id(),
            },
        ],
        vec![
            TableUpdate::AddSchema { schema },
            // The one that was added last.
            TableUpdate::SetCurrentSchema { schema_id: -1 },
        ],
    )
}

pub(crate) fn property(application: &str, sink: &str) -> String {
    // A dot in either name should not let two sinks share their progress.
    let application = application.replace('%', "%25").replace('.', "%2E");
    format!("{PREFIX}{application}.{sink}")
}
