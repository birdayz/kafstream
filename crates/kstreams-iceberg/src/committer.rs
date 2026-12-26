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
use roaring::RoaringTreemap;
use serde::{Deserialize, Serialize};
use tokio::sync::{Notify, mpsc, oneshot, watch};
use tokio::time::Instant;

use crate::catalog::Catalog;
use crate::commit::{Change, Content, Snapshots, new_snapshot_id};
use crate::files::{close, write};

const PREFIX: &str = "kstreams.";
const MAX_TRIES: u32 = 6;
// The engine drops a writer call on timeout, not the shared committer.
const TIMEOUT: Duration = Duration::from_secs(30);

/// Where a table is, and what it has to look like.
#[derive(Clone)]
pub(crate) struct Target {
    pub catalog: Arc<dyn Catalog>,
    pub table: TableIdent,
    pub schema: Schema,
    pub upsert: bool,
    pub freshness: Duration,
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
    fn of(table: &Table, property: &str) -> Result<Self> {
        let properties = table.metadata().properties();
        let mut progress: Progress = match properties.get(property) {
            None => Self::default(),
            Some(json) => serde_json::from_str(json).context("progress in the table property")?,
        };
        let current = table.metadata().current_snapshot_id().unwrap_or(0);
        if current != progress.snapshot {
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

pub(crate) enum Data {
    Rows(Vec<RecordBatch>),
    Files {
        added: Vec<DataFile>,
        deleted: BTreeMap<String, RoaringTreemap>,
        removed: HashSet<String>,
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
    pub from: u64,
    pub to: u64,
    pub attempt: String,
    /// What the index was made for, if there is one.
    pub base: Option<i64>,
    pub data: Data,
    /// Does not want to wait until a commit is due.
    pub urgent: bool,
}

enum Message {
    Find(String, Instant, oneshot::Sender<Result<Found>>),
    Deleted(
        Vec<String>,
        oneshot::Sender<Result<HashMap<String, Arc<RoaringTreemap>>>>,
    ),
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
    send: mpsc::UnboundedSender<Message>,
    gate: watch::Receiver<Gate>,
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
        let committer = Committer {
            target,
            property: property.clone(),
            exists: false,
            loaded: None,
            table,
            gate,
            preparing: preparing.clone(),
            snapshots: Snapshots::default(),
        };
        tokio::spawn(committer.run(receive));
        Handle {
            property,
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
        paths: Vec<String>,
    ) -> Result<HashMap<String, Arc<RoaringTreemap>>> {
        self.ask(|reply| Message::Deleted(paths, reply)).await?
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
    /// When the table was asked for.
    loaded: Option<Instant>,
    table: watch::Sender<Option<Table>>,
    gate: watch::Sender<Gate>,
    preparing: Arc<Preparing>,
    snapshots: Snapshots,
}

impl Committer {
    async fn run(mut self, mut receive: mpsc::UnboundedReceiver<Message>) {
        while let Some(message) = receive.recv().await {
            if let Some(first) = self.answer(message).await {
                let group = self.collect(first, &mut receive).await;
                let started = Instant::now();
                let due = started + self.target.freshness;
                self.gate.send_replace(Gate { due, busy: true });
                let mut group = group;
                if tokio::time::timeout(TIMEOUT, self.commit(&mut group))
                    .await
                    .is_err()
                {
                    for (_, reply) in group {
                        let _ = reply.send(Err(anyhow!("commit timed out")));
                    }
                }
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
                    let result = tokio::time::timeout(TIMEOUT, self.find(&task, since)).await;
                    let _ = reply.send(result.context("loading the table timed out").flatten());
                }
            }
            Message::Deleted(paths, reply) => {
                if !reply.is_closed() {
                    let result = tokio::time::timeout(TIMEOUT, self.deleted(paths)).await;
                    let _ = reply.send(
                        result
                            .context("loading deletion vectors timed out")
                            .flatten(),
                    );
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
        let mut progress = Progress::of(&table, &self.property)?;
        Ok(Found {
            position: progress.tasks.remove(task).unwrap_or_default(),
            base: progress.base,
            table,
        })
    }

    async fn deleted(
        &mut self,
        paths: Vec<String>,
    ) -> Result<HashMap<String, Arc<RoaringTreemap>>> {
        let table = self.table()?;
        let content = self.snapshots.content(&table).await?;
        let mut found = HashMap::new();
        for path in paths {
            let rows = self.snapshots.deleted(&table, &content, &path).await?;
            found.insert(path, rows);
        }
        Ok(found)
    }

    fn table(&self) -> Result<Table> {
        self.table.borrow().clone().context("no table yet")
    }

    async fn load(&mut self) -> Result<()> {
        let Target {
            catalog,
            table: name,
            schema,
            upsert,
            ..
        } = &self.target;
        if !self.exists {
            let version = match upsert {
                true => FormatVersion::V3,
                false => FormatVersion::V2,
            };
            catalog.create(name, schema.clone(), version).await?;
            self.exists = true;
        }
        let now = Instant::now();
        let table = catalog.load(name).await?;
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
                .find(|k| k.starts_with(PREFIX) && **k != self.property)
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
            if !removed.iter().all(|path| content.data.contains_key(path)) {
                return Ok(false);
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
        let mut progress = Progress::of(&table, &self.property)?;
        // Keep one request per task. If two owners raced, the later request gets a turn.
        let mut tasks = HashSet::new();
        for (r, reply) in std::mem::take(group).into_iter().rev() {
            if reply.is_closed() {
                continue;
            }
            let at = progress.tasks.get(&r.task).cloned().unwrap_or_default();
            let answer = if at.attempt == r.attempt {
                Ok(Outcome::Applied)
            } else if at.checkpoint != r.from || r.base.is_some_and(|b| b != progress.base) {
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
                    change.removed.extend(removed.iter().cloned());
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
        self.target
            .catalog
            .commit(name, requirements, updates)
            .await?;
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

pub(crate) fn property(application: &str, sink: &str) -> String {
    // A dot in either name should not let two sinks share their progress.
    let application = application.replace('%', "%25").replace('.', "%2E");
    format!("{PREFIX}{application}.{sink}")
}
