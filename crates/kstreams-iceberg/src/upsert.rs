//! Keeps one row per key.
//!
//! To replace a row, its old version has to be marked as deleted, by file and position. The sink knows
//! where that is from an index in its own database. The index is kept in step with the table the same
//! way as other state is kept in step with Kafka (see [`kstreams::state`]): the changes are staged, then
//! the table commits and thereby decides that they count, then they are applied.
//!
//! Each commit adds a file with the new rows. Small files, and those where most rows are deleted, are
//! rewritten as part of a later commit.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use anyhow::{Context, Result, bail, ensure};
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{BooleanArray, RecordBatch};
use iceberg::spec::{DataContentType, DataFile};
use iceberg::table::Table;
use iceberg::writer::IcebergWriter;
use kstreams::runtime::{Cache, CustomTask, RawRecord as Record, StateStore, failpoint};
use kstreams::state::{Changes, FIRST_STORE, TaskDb};
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use roaring::RoaringTreemap;

use crate::commit::{Change, current_manifests};
use crate::rows::Rows;
use crate::{
    BATCH_ROWS, IcebergSink, Input, Offsets, Target, Writer, close, deletes, new_writer, stopped,
    write,
};

const INDEX: u8 = FIRST_STORE;
const FILES: u8 = FIRST_STORE + 1;
/// In the store `FILES`, next to the numbers of the files.
const SNAPSHOT: &[u8] = b"snapshot";

/// Files below this size are merged when there are enough of them.
const SMALL_FILE: u64 = 32 << 20;
const MAX_SMALL_FILES: usize = 8;
/// Commits between two times that the index is written to the actual keys of the database.
const APPLY_EVERY: u64 = 10;

/// Where the current row of a key is.
#[derive(Clone, Copy, PartialEq, Eq, prost::Message)]
struct Location {
    #[prost(uint32, tag = "1")]
    file: u32,
    #[prost(uint64, tag = "2")]
    row: u64,
}

#[derive(Clone, PartialEq, prost::Message)]
struct FileRecord {
    #[prost(string, tag = "1")]
    path: String,
    #[prost(uint64, tag = "2")]
    rows: u64,
    #[prost(uint64, tag = "3")]
    bytes: u64,
    #[prost(bytes = "vec", tag = "4")]
    deleted: Vec<u8>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct SnapshotRecord {
    #[prost(int64, tag = "1")]
    id: i64,
}

macro_rules! named {
    ($($t:ident),*) => {$(
        impl prost::Name for $t {
            const NAME: &'static str = stringify!($t);
            const PACKAGE: &'static str = "kstreams.iceberg";
        }
    )*};
}
named!(Location, FileRecord, SnapshotRecord);

/// A data file of the table.
struct File {
    path: String,
    rows: u64,
    bytes: u64,
    deleted: RoaringTreemap,
    /// The table has a deletion vector for this file.
    has_vector: bool,
    /// Changed since the last commit.
    changed: bool,
}

impl File {
    fn new(f: &DataFile) -> Self {
        File {
            path: f.file_path().to_string(),
            rows: f.record_count(),
            bytes: f.file_size_in_bytes(),
            deleted: RoaringTreemap::new(),
            has_vector: false,
            changed: true,
        }
    }

    fn record(&self) -> Result<FileRecord> {
        Ok(FileRecord {
            path: self.path.clone(),
            rows: self.rows,
            bytes: self.bytes,
            deleted: deletes::encode(&self.deleted)?,
        })
    }

    fn live_bytes(&self) -> u64 {
        let live = self.rows - self.deleted.len();
        (self.bytes as f64 * live as f64 / self.rows.max(1) as f64) as u64
    }
}

/// The newest version of a row since the last commit.
struct Pending {
    partition: i32,
    offset: i64,
    timestamp: i64,
    value: Option<Vec<u8>>,
}

struct Upserts {
    db: TaskDb,
    epoch: u64,
    index: Cache<Location>,
    files: BTreeMap<u32, File>,
    /// The whole index is in memory, so a missing key does not exist.
    complete: bool,
    parallel_loads: usize,
}

pub(crate) async fn run(sink: &IcebergSink, task: CustomTask, mut rows: Rows) -> Result<()> {
    // First the database, then the table: see the comment about the order in `kstreams::task`.
    let db = task.open_db().await?;
    let result = async {
        let target = Target::open(sink, &mut rows).await?;
        run_with(sink, task, rows, target, db.clone()).await
    }
    .await;
    // Also after an error, to end its background work.
    let closed = db.close().await;
    result.and(closed)
}

async fn run_with(
    sink: &IcebergSink,
    mut task: CustomTask,
    mut rows: Rows,
    mut target: Target,
    db: TaskDb,
) -> Result<()> {
    let topic = task.sources[0].clone();
    let config = task.config();
    let capacity = config.cached_entries;
    let mut upserts =
        Upserts::open(db, &target.table, &topic, capacity, config.parallel_loads).await?;
    let mut input = Input::start(&task, Offsets::of(&target.table, &topic)?).await?;
    tracing::info!("{}: started with {} files", task.id, upserts.files.len());

    let mut pending: HashMap<Box<[u8]>, Pending> = HashMap::new();
    let mut buf = Vec::new();
    let mut timer =
        tokio::time::interval_at(tokio::time::Instant::now() + sink.interval, sink.interval);
    loop {
        let stop = tokio::select! {
            biased;
            () = stopped(&mut task) => true,
            _ = timer.tick() => false,
            chunk = input.next() => {
                let (partition, from, fetched) = chunk?;
                for batch in fetched.batches()? {
                    for r in batch.records(&mut buf)? {
                        let r = r?;
                        if r.offset < from {
                            continue;
                        }
                        let new = Pending {
                            partition,
                            offset: r.offset,
                            timestamp: r.timestamp,
                            value: r.value.map(<[u8]>::to_vec),
                        };
                        let key = r.key.unwrap_or_default();
                        // All records of a key are in one partition, so the last one is the newest.
                        match pending.get_mut(key) {
                            Some(p) => *p = new,
                            None => drop(pending.insert(key.into(), new)),
                        }
                    }
                }
                continue;
            }
        };
        if !pending.is_empty() {
            let changes = std::mem::take(&mut pending);
            let count = changes.len();
            let started = std::time::Instant::now();
            let compacted = upserts
                .commit(
                    &mut target,
                    &mut rows,
                    &topic,
                    changes,
                    &input.offsets,
                    stop,
                )
                .await?;
            tracing::info!(
                "{}: committed {count} rows in {:?}, {} files, {compacted} compacted",
                task.id,
                started.elapsed(),
                upserts.files.len(),
            );
        }
        if stop {
            return Ok(());
        }
    }
}

fn checkpoint_property(topic: &str) -> String {
    format!("kstreams.checkpoint.{topic}")
}

impl Upserts {
    async fn open(
        db: TaskDb,
        table: &Table,
        topic: &str,
        capacity: usize,
        parallel_loads: usize,
    ) -> Result<Self> {
        let property = table
            .metadata()
            .properties()
            .get(&checkpoint_property(topic));
        let epoch = property
            .map_or(Ok(0), |p| p.parse())
            .context("checkpoint of the table")?;
        let recovered = db.recover(epoch).await;
        let mut index = Cache::new();
        index.set_capacity(capacity);
        let files = BTreeMap::new();
        let mut this = Upserts {
            db,
            epoch,
            index,
            files,
            complete: true,
            parallel_loads,
        };
        let known = match recovered {
            Ok(_) => this.load_files().await?,
            Err(e) => {
                tracing::warn!("{}: the index is not usable: {e:#}", table.identifier());
                None
            }
        };
        if known != table.metadata().current_snapshot_id() {
            this.rebuild(table).await?;
        } else {
            let mut entries = this.db.scan(INDEX).await?;
            while let Some(kv) = entries.next().await? {
                if !this.index.preload(&kv.key[1..], &kv.value)? {
                    this.complete = false;
                    break;
                }
            }
        }
        Ok(this)
    }

    /// Returns the snapshot that the index belongs to.
    async fn load_files(&mut self) -> Result<Option<i64>> {
        use prost::Message;
        let mut snapshot = None;
        let mut entries = self.db.scan(FILES).await?;
        while let Some(kv) = entries.next().await? {
            if kv.key[1..] == *SNAPSHOT {
                snapshot = Some(SnapshotRecord::decode(&*kv.value)?.id);
                continue;
            }
            let number = u32::from_be_bytes(kv.key[1..].try_into().context("number of a file")?);
            let r = FileRecord::decode(&*kv.value)?;
            let deleted = deletes::decode(&r.deleted)?;
            self.files.insert(
                number,
                File {
                    path: r.path,
                    rows: r.rows,
                    bytes: r.bytes,
                    has_vector: !deleted.is_empty(),
                    deleted,
                    changed: false,
                },
            );
        }
        Ok(snapshot)
    }

    /// Builds the index from the table, if it is lost or another program has changed the table.
    async fn rebuild(&mut self, table: &Table) -> Result<()> {
        tracing::warn!("{}: building the index from the table", table.identifier());
        self.db.reset(self.epoch).await?;
        self.files.clear();
        let mut vectors = HashMap::new();
        let mut next = 0;
        for file in current_manifests(table).await? {
            let manifest = table.manifest_reader().read(&file).await?;
            for e in manifest.entries().iter().filter(|e| e.is_alive()) {
                let f = e.data_file();
                match f.content_type() {
                    DataContentType::Data => {
                        self.files.insert(next, File::new(f));
                        next += 1;
                    }
                    DataContentType::PositionDeletes => {
                        let target = f.referenced_data_file().context("no data file")?;
                        vectors.insert(target, deletes::read(table, f).await?);
                    }
                    DataContentType::EqualityDeletes => bail!("equality deletes are not supported"),
                }
            }
        }
        // If another program added a key twice, the newest row counts.
        let mut newest: HashMap<String, (i64, Location)> = HashMap::new();
        let mut surplus = Vec::new();
        for (&number, file) in &mut self.files {
            if let Some(deleted) = vectors.remove(&file.path) {
                (file.deleted, file.has_vector) = (deleted, true);
            }
            let mut row = 0;
            for batch in read_file(table, &file.path, Some(&["_key", "_offset"])).await? {
                let batch = batch?;
                let keys = column(&batch, "_key")?.as_string::<i32>();
                let offsets = column(&batch, "_offset")?.as_primitive::<Int64Type>();
                for i in 0..batch.num_rows() {
                    if !file.deleted.contains(row) {
                        let new = (offsets.value(i), Location { file: number, row });
                        let old = newest.get(keys.value(i)).copied();
                        match old {
                            Some(old) if old.0 >= new.0 => surplus.push(new.1),
                            old => {
                                surplus.extend(old.map(|o| o.1));
                                newest.insert(keys.value(i).to_string(), new);
                            }
                        }
                    }
                    row += 1;
                }
            }
        }
        for l in surplus {
            self.mark_deleted(l)?;
        }
        let count = newest.len();
        let mut changes = Changes::default();
        for (key, (_, location)) in newest {
            changes.push(INDEX, key.as_bytes(), Some(&location));
            if changes.len() >= 100_000 {
                self.db
                    .apply(self.epoch, &std::mem::take(&mut changes).freeze())
                    .await?;
            }
        }
        for (number, file) in &self.files {
            changes.push(FILES, &number.to_be_bytes(), Some(&file.record()?));
        }
        // Last, so that an incomplete index does not look like a complete one.
        if let Some(id) = table.metadata().current_snapshot_id() {
            changes.push(FILES, SNAPSHOT, Some(&SnapshotRecord { id }));
        }
        self.db.apply(self.epoch, &changes.freeze()).await?;
        self.db.flush().await?;
        self.complete = count == 0;
        tracing::info!(
            "{}: {count} keys in {} files",
            table.identifier(),
            self.files.len()
        );
        Ok(())
    }

    fn mark_deleted(&mut self, l: Location) -> Result<()> {
        let file = self
            .files
            .get_mut(&l.file)
            .context("the index points to an unknown file")?;
        ensure!(
            file.deleted.insert(l.row),
            "the index points to a deleted row"
        );
        file.changed = true;
        Ok(())
    }

    fn add_file(&mut self, f: &DataFile) -> u32 {
        let number = self.files.last_key_value().map_or(0, |(n, _)| n + 1);
        self.files.insert(number, File::new(f));
        number
    }

    /// Writes the changes to the table. Returns the number of files that were compacted.
    async fn commit(
        &mut self,
        target: &mut Target,
        rows: &mut Rows,
        topic: &str,
        pending: HashMap<Box<[u8]>, Pending>,
        offsets: &Offsets,
        last: bool,
    ) -> Result<usize> {
        let table = &target.table;
        // In the order of the keys, which makes lookups by key faster.
        let mut pending: Vec<_> = pending.into_iter().collect();
        pending.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        let slots: Vec<_> = pending
            .iter()
            .map(|(key, _)| self.index.want(key))
            .collect();
        if self.complete {
            self.index.take_wanted();
        } else {
            self.db
                .load_wanted(INDEX, &mut self.index, self.parallel_loads)
                .await?;
        }

        let mut change = Change::new(table);
        let mut writer = None;
        for (key, p) in &pending {
            let Pending {
                partition,
                offset,
                timestamp,
                value,
            } = p;
            if value.is_some() {
                let (offset, timestamp) = (*offset, *timestamp);
                let record = Record {
                    headers: Default::default(),
                    offset,
                    timestamp,
                    key: Some(key),
                    value: value.as_deref(),
                };
                rows.push(*partition, &record)?;
            }
            if rows.len() >= BATCH_ROWS {
                write(&mut writer, table, rows).await?;
            }
        }
        write(&mut writer, table, rows).await?;
        let mut places = Places::default();
        for f in close(writer).await? {
            places.push(self.add_file(&f), f.record_count());
            change.added.push(f);
        }
        for ((_, p), slot) in pending.iter().zip(slots) {
            if let Some(old) = self.index.get(slot).copied() {
                self.mark_deleted(old)?;
            }
            let new = p.value.as_ref().map(|_| places.next()).transpose()?;
            if new.is_some() || self.index.get(slot).is_some() {
                *self.index.get_mut(slot) = new;
            }
        }

        let compact = self.choose_files_to_compact(&change.added);
        if !compact.is_empty() {
            let added = self.compact(table, rows, &compact).await?;
            change.added.extend(added);
        }
        let mut changes = Changes::default();
        for number in &compact {
            let file = self.files.remove(number).context("unknown file")?;
            changes.push(FILES, &number.to_be_bytes(), None::<&FileRecord>);
            change.removed.insert(file.path);
        }
        let new: HashSet<String> = change
            .added
            .iter()
            .map(|f| f.file_path().to_string())
            .collect();
        let mut vectors = Vec::new();
        for (number, file) in self.files.iter_mut().filter(|(_, f)| f.changed) {
            changes.push(FILES, &number.to_be_bytes(), Some(&file.record()?));
            file.changed = false;
            if !file.deleted.is_empty() {
                ensure!(!new.contains(&file.path), "a new file has deleted rows");
                vectors.push((file.path.as_str(), &file.deleted));
                if std::mem::replace(&mut file.has_vector, true) {
                    change.replaced_deletes.insert(file.path.clone());
                }
            }
        }
        change.added_deletes = deletes::write(table, &vectors).await?;

        self.epoch += 1;
        self.index.collect_changes(self.epoch, INDEX, &mut changes);
        let snapshot = SnapshotRecord {
            id: change.snapshot_id,
        };
        changes.push(FILES, SNAPSHOT, Some(&snapshot));
        self.db.stage(self.epoch, &changes.freeze()).await?;
        failpoint("iceberg-staged");
        let mut properties = offsets.properties(topic)?;
        properties.insert(checkpoint_property(topic), self.epoch.to_string());
        let result = target.committer.commit(table, change, properties).await;
        target.reload().await?;
        if target.table.metadata().current_snapshot_id() != Some(snapshot.id) {
            result?;
            bail!("another program has changed {}", target.table.identifier());
        }
        failpoint("iceberg-committed");
        if last || self.epoch.is_multiple_of(APPLY_EVERY) {
            self.apply(snapshot).await?;
            failpoint("iceberg-applied");
        }
        Ok(compact.len())
    }

    async fn apply(&mut self, snapshot: SnapshotRecord) -> Result<()> {
        let mut all = Changes::default();
        self.index.collect_unapplied(INDEX, &mut all);
        let mut stale: HashSet<Vec<u8>> = HashSet::new();
        let mut stored = self.db.scan(FILES).await?;
        while let Some(kv) = stored.next().await? {
            stale.insert(kv.key[1..].to_vec());
        }
        stale.remove(SNAPSHOT);
        for (number, file) in &self.files {
            stale.remove(&number.to_be_bytes()[..]);
            all.push(FILES, &number.to_be_bytes(), Some(&file.record()?));
        }
        for number in stale {
            all.push(FILES, &number, None::<&FileRecord>);
        }
        all.push(FILES, SNAPSHOT, Some(&snapshot));
        self.db.apply(self.epoch, &all.freeze()).await?;
        if self.index.evict(self.epoch) {
            self.complete = false;
        }
        Ok(())
    }

    fn choose_files_to_compact(&self, added: &[DataFile]) -> Vec<u32> {
        let old = || {
            let is_new = |f: &File| added.iter().any(|a| a.file_path() == f.path);
            self.files.iter().filter(move |(_, f)| !is_new(f))
        };
        let small: Vec<u32> = old()
            .filter(|(_, f)| f.live_bytes() < SMALL_FILE)
            .map(|(n, _)| *n)
            .collect();
        if small.len() >= MAX_SMALL_FILES {
            return small;
        }
        old()
            .filter(|(_, f)| f.deleted.len() * 2 > f.rows)
            .map(|(n, _)| *n)
            .collect()
    }

    /// Copies the rows that still exist to new files, and points the index to them.
    async fn compact(
        &mut self,
        table: &Table,
        rows: &Rows,
        numbers: &[u32],
    ) -> Result<Vec<DataFile>> {
        let mut writer: Option<Writer> = None;
        let mut keys: Vec<Box<[u8]>> = Vec::new();
        for number in numbers {
            let file = &self.files[number];
            if file.deleted.len() == file.rows {
                continue;
            }
            let mut row = 0;
            for batch in read_file(table, &file.path, None).await? {
                let batch = batch?;
                let n = batch.num_rows() as u64;
                let live: BooleanArray = (row..row + n)
                    .map(|r| Some(!file.deleted.contains(r)))
                    .collect();
                row += n;
                let batch = arrow_select::filter::filter_record_batch(&batch, &live)?;
                keys.extend(
                    column(&batch, "_key")?
                        .as_string::<i32>()
                        .iter()
                        .flatten()
                        .map(|k| k.as_bytes().into()),
                );
                // The reader does not have the field IDs, and may name the time zone differently.
                let columns = batch.columns().iter().zip(rows.schema().fields());
                let columns = columns
                    .map(|(c, f)| arrow_cast::cast(c, f.data_type()))
                    .collect::<std::result::Result<Vec<_>, _>>()?;
                let batch = RecordBatch::try_new(rows.schema().clone(), columns)?;
                let writer = match &mut writer {
                    Some(w) => w,
                    None => writer.insert(new_writer(table, 128 << 20).await?),
                };
                writer.write(batch).await?;
            }
            ensure!(
                row == file.rows,
                "{} has {row} rows, not {}",
                file.path,
                file.rows
            );
        }
        let files = close(writer).await?;
        let mut places = Places::default();
        for f in &files {
            places.push(self.add_file(f), f.record_count());
        }
        for key in keys {
            self.index.put(&key, Some(places.next()?));
        }
        Ok(files)
    }
}

/// Hands out the positions of rows that were written one after the other, maybe to several files.
#[derive(Default)]
struct Places {
    files: std::collections::VecDeque<(u32, u64)>,
    row: u64,
}

impl Places {
    fn push(&mut self, file: u32, rows: u64) {
        self.files.push_back((file, rows));
    }

    fn next(&mut self) -> Result<Location> {
        while let Some(&(file, rows)) = self.files.front() {
            if self.row < rows {
                self.row += 1;
                return Ok(Location {
                    file,
                    row: self.row - 1,
                });
            }
            self.files.pop_front();
            self.row = 0;
        }
        bail!("more rows than the files have")
    }
}

fn column<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a Arc<dyn arrow_array::Array>> {
    batch
        .column_by_name(name)
        .with_context(|| format!("no column {name}"))
}

/// All rows, also the deleted ones.
async fn read_file(
    table: &Table,
    path: &str,
    columns: Option<&[&str]>,
) -> Result<parquet::arrow::arrow_reader::ParquetRecordBatchReader> {
    let data = table.file_io().new_input(path)?.read().await?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(data)?.with_batch_size(BATCH_ROWS);
    let projection = match columns {
        None => ProjectionMask::all(),
        Some(names) => ProjectionMask::columns(builder.parquet_schema(), names.iter().copied()),
    };
    Ok(builder.with_projection(projection).build()?)
}
