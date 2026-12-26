//! Where the rows of a task are, in a table with one row per key (O-11 in `docs/spec`).
//!
//! Proven in `proofs/KStreams/SharedSink.lean`.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};

use anyhow::{Context, Result, bail, ensure};
use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use arrow_array::{BooleanArray, RecordBatch};
use futures::{StreamExt, TryStreamExt};
use iceberg::spec::{DataFile, PrimitiveLiteral};
use iceberg::table::Table;
use kstreams::SinkStorage;
use kstreams::bytes::Bytes;
use prost::Message;
use roaring::RoaringTreemap;

use crate::commit::Snapshots;
use crate::committer::{Data, Found, Handle};
use crate::files::{close, column, read, write};
use crate::rows::Rows;

/// Files below this size are merged when there are enough of them.
const SMALL_FILE: u64 = 32 << 20;
const MAX_SMALL_FILES: usize = 8;
const PARALLEL_LOADS: usize = 64;
/// Larger values are split.
const CHUNK: usize = 1 << 20;

// What is in the storage, by the first byte of the key.
const STATE: &[u8] = b"s";
const ATTEMPT: u8 = b'a';
const FILE: u8 = b'f';
const ROW: u8 = b'i';

/// Where the current row of a key is.
#[derive(Clone, Copy, PartialEq, Eq, Message)]
struct Location {
    #[prost(uint32, tag = "1")]
    file: u32,
    #[prost(uint64, tag = "2")]
    row: u64,
}

/// A data file with rows of this task.
#[derive(Clone, PartialEq, Eq, Message)]
struct File {
    #[prost(string, tag = "1")]
    path: String,
    #[prost(uint64, tag = "2")]
    rows: u64,
    #[prost(uint64, tag = "3")]
    bytes: u64,
    /// Rows that do not exist any more.
    #[prost(uint64, tag = "4")]
    deleted: u64,
    /// Other tasks have rows in it, too.
    #[prost(bool, tag = "5")]
    shared: bool,
}

impl File {
    fn new(f: &DataFile) -> Self {
        File {
            path: f.file_path().to_string(),
            rows: f.record_count(),
            bytes: f.file_size_in_bytes(),
            deleted: 0,
            shared: false,
        }
    }

    fn live_bytes(&self) -> u64 {
        let live = self.rows.saturating_sub(self.deleted);
        (self.bytes as f64 * live as f64 / self.rows.max(1) as f64) as u64
    }
}

/// What the index fits to.
#[derive(Clone, PartialEq, Eq, Message)]
struct State {
    /// The last attempt that is in the table and here.
    #[prost(string, tag = "1")]
    attempt: String,
    #[prost(int64, tag = "2")]
    base: i64,
    /// Older rows of keys that another program has added twice. The next commit deletes them.
    #[prost(message, repeated, tag = "3")]
    surplus: Vec<Location>,
}

/// What an attempt changes, if it works.
#[derive(Clone, PartialEq, Message)]
pub(crate) struct Changes {
    /// The position that the attempt expects.
    #[prost(uint64, tag = "1")]
    from: u64,
    /// The attempt after which the index was as it was used for this one.
    #[prost(string, tag = "2")]
    after: String,
    #[prost(int64, tag = "3")]
    base: i64,
    #[prost(message, repeated, tag = "4")]
    rows: Vec<RowChange>,
    #[prost(message, repeated, tag = "5")]
    files: Vec<FileChange>,
}

#[derive(Clone, PartialEq, Message)]
struct RowChange {
    #[prost(bytes = "bytes", tag = "1")]
    key: Bytes,
    /// Nowhere if it is deleted.
    #[prost(message, optional, tag = "2")]
    now: Option<Location>,
}

#[derive(Clone, PartialEq, Message)]
struct FileChange {
    #[prost(uint32, tag = "1")]
    number: u32,
    /// `None` if it is removed.
    #[prost(message, optional, tag = "2")]
    now: Option<File>,
}

pub(crate) struct Index {
    storage: SinkStorage,
    task: String,
    partition: i32,
    #[cfg(feature = "simulation")]
    simulation: Option<std::sync::Arc<crate::simulation::Settings>>,
    /// What the memory fits to. `None` if nobody knows.
    state: Option<State>,
    files: BTreeMap<u32, File>,
    recent: Recent,
    /// All rows are in memory, so a missing key does not exist.
    complete: bool,
}

fn key(kind: u8, rest: &[u8]) -> Bytes {
    [&[kind], rest].concat().into()
}

fn attempt_key(attempt: &str, chunk: usize) -> Bytes {
    let chunk = (chunk as u32).to_be_bytes();
    [&[ATTEMPT], attempt.as_bytes(), &[0], &chunk]
        .concat()
        .into()
}

impl Index {
    pub fn new(
        storage: SinkStorage,
        id: &kstreams::TaskId,
        capacity: usize,
        #[cfg(feature = "simulation")] simulation: Option<
            std::sync::Arc<crate::simulation::Settings>,
        >,
    ) -> Self {
        Index {
            storage,
            task: id.to_string(),
            partition: id.partition,
            #[cfg(feature = "simulation")]
            simulation,
            state: None,
            files: BTreeMap::new(),
            recent: Recent::new(capacity),
            complete: false,
        }
    }

    /// What the index was built for. Only after `follow`.
    pub fn base(&self) -> i64 {
        self.state.as_ref().map_or(-1, |s| s.base)
    }

    /// Makes the index fit to the table.
    pub async fn follow(&mut self, found: &Found, rebuilds: &tokio::sync::Semaphore) -> Result<()> {
        let (at, base) = (&found.position, found.base);
        let mut state = match self.storage.get(STATE).await? {
            None => None,
            Some(b) => Some(State::decode(b)?),
        };
        for (attempt, (keys, bytes)) in self.saved().await? {
            let done = |k: &Bytes| (k.clone(), None);
            if attempt == at.attempt {
                let changes = Changes::decode(bytes)?;
                let fits = |s: &State| s.attempt == changes.after && s.base == changes.base;
                if state.as_ref().is_some_and(fits) {
                    let new = self.apply(&attempt, &changes, &keys).await?;
                    state = Some(new);
                } else {
                    self.storage.write(keys.iter().map(done)).await?;
                }
            } else {
                let from = Changes::decode(bytes)?.from;
                #[cfg(feature = "simulation")]
                if let Some(sim) = &self.simulation
                    && sim.bug == Some(crate::simulation::Bug::ForgetAttempts)
                    && from >= at.checkpoint
                {
                    self.storage.write(keys.iter().map(done)).await?;
                    continue;
                }
                if from < at.checkpoint {
                    // It cannot work any more. Any other one still can, even if its owner is long gone.
                    self.storage.write(keys.iter().map(done)).await?;
                }
            }
        }
        let fits = |s: &State| s.attempt == at.attempt && s.base == base;
        #[cfg(feature = "simulation")]
        let lost_track = state
            .as_ref()
            .filter(|s| s.base == base && !fits(s))
            .map(|s| format!("it is at {:?}, the table at {at:?}", s.attempt));
        let state = match state.filter(fits) {
            Some(state) => state,
            None => {
                // An old owner that wakes up does not have to read the table: it cannot use the index any more.
                self.distrust().await?;
                self.storage.flush().await?;
                #[cfg(feature = "simulation")]
                if let (Some(sim), Some(what)) = (&self.simulation, lost_track) {
                    let task = self.task.clone();
                    (sim.observe)(crate::simulation::Event::LostTrack { task, what });
                }
                let _permit = rebuilds.acquire().await?;
                self.rebuild(found).await?
            }
        };
        if self.state.as_ref() != Some(&state) {
            self.load(state).await?;
        }
        Ok(())
    }

    /// Forgets what the index fits to, so that it is built again.
    pub async fn distrust(&mut self) -> Result<()> {
        self.state = None;
        let gone = (Bytes::from_static(STATE), None);
        self.storage.write([gone]).await
    }

    /// The attempts that may be in the table, with their keys in the storage.
    async fn saved(&self) -> Result<BTreeMap<String, (Vec<Bytes>, Bytes)>> {
        let mut found: BTreeMap<String, (Vec<Bytes>, Vec<u8>)> = BTreeMap::new();
        let mut entries = self.storage.scan(&[ATTEMPT]).await?;
        while let Some((key, value)) = entries.next().await? {
            let name = key[1..].split(|b| *b == 0).next().unwrap_or_default();
            let attempt = found.entry(String::from_utf8(name.to_vec())?).or_default();
            attempt.0.push(key);
            attempt.1.extend_from_slice(&value);
        }
        let all = found.into_iter();
        Ok(all.map(|(k, (keys, v))| (k, (keys, v.into()))).collect())
    }

    /// Has to be done before anybody can commit the attempt.
    pub async fn save(&self, attempt: &str, from: u64, changes: &mut Changes) -> Result<()> {
        changes.from = from;
        let bytes = Bytes::from(changes.encode_to_vec());
        let chunks = (0..bytes.len().div_ceil(CHUNK)).map(|i| {
            let at = i * CHUNK;
            let chunk = bytes.slice(at..bytes.len().min(at + CHUNK));
            (attempt_key(attempt, i), Some(chunk))
        });
        self.storage.write(chunks).await?;
        self.storage.flush().await?;
        #[cfg(feature = "simulation")]
        if let Some(sim) = &self.simulation {
            (sim.observe)(crate::simulation::Event::Saved(attempt.to_string()));
        }
        Ok(())
    }

    /// The attempt is in the table, and it was made from the current index. In one step, so it does not have to be durable:
    /// otherwise the attempt is still there.
    async fn apply(&self, attempt: &str, changes: &Changes, keys: &[Bytes]) -> Result<State> {
        let state = State {
            attempt: attempt.to_string(),
            base: changes.base,
            surplus: Vec::new(),
        };
        let encode = |m: &Location| Bytes::from(m.encode_to_vec());
        let rows = changes
            .rows
            .iter()
            .map(|r| (key(ROW, &r.key), r.now.as_ref().map(encode)));
        let files = changes.files.iter().map(|f| {
            let now = f.now.as_ref().map(|now| now.encode_to_vec().into());
            (key(FILE, &f.number.to_be_bytes()), now)
        });
        let done = keys.iter().map(|k| (k.clone(), None));
        let new = (
            Bytes::from_static(STATE),
            Some(state.encode_to_vec().into()),
        );
        let all = rows.chain(files).chain(done).chain([new]);
        self.storage.write(all).await?;
        Ok(state)
    }

    /// The attempt has worked.
    pub async fn finish(&mut self, attempt: &str, changes: Changes) -> Result<()> {
        // If this is dropped in the middle, the memory does not fit to the storage any more.
        self.state = None;
        let chunks = changes.encoded_len().div_ceil(CHUNK);
        let keys: Vec<_> = (0..chunks).map(|i| attempt_key(attempt, i)).collect();
        let state = self.apply(attempt, &changes, &keys).await?;
        for f in changes.files {
            match f.now {
                Some(file) => drop(self.files.insert(f.number, file)),
                None => drop(self.files.remove(&f.number)),
            }
        }
        for r in changes.rows {
            self.complete &= !self.recent.put(r.key, r.now);
        }
        self.state = Some(state);
        Ok(())
    }

    /// From the storage to the memory.
    async fn load(&mut self, state: State) -> Result<()> {
        self.state = None;
        self.files.clear();
        self.recent.clear();
        let mut files = self.storage.scan(&[FILE]).await?;
        while let Some((key, value)) = files.next().await? {
            let number = u32::from_be_bytes(key[1..].try_into().context("number of a file")?);
            self.files.insert(number, File::decode(value)?);
        }
        self.complete = true;
        let mut rows = self.storage.scan(&[ROW]).await?;
        while let Some((key, value)) = rows.next().await? {
            if self.recent.is_half_full() {
                self.complete = false;
                break;
            }
            self.recent
                .put(key.slice(1..), Some(Location::decode(value)?));
        }
        self.state = Some(state);
        Ok(())
    }

    async fn locations(&mut self, keys: &[Bytes]) -> Result<Vec<Option<Location>>> {
        let mut found = vec![None; keys.len()];
        let mut missing = Vec::new();
        for (i, key) in keys.iter().enumerate() {
            match self.recent.get(key) {
                Some(location) => found[i] = location,
                None if self.complete => {}
                None => missing.push(i),
            }
        }
        let storage = &self.storage;
        let mut loads = futures::stream::iter(missing)
            .map(|i| async move { anyhow::Ok((i, storage.get(&key(ROW, &keys[i])).await?)) })
            .buffer_unordered(PARALLEL_LOADS);
        while let Some((i, value)) = loads.try_next().await? {
            found[i] = value.map(Location::decode).transpose()?;
        }
        Ok(found)
    }

    /// What a commit has to do to replace the rows of these keys by those in the new files. The keys that have a value
    /// are in the files in the same order.
    pub async fn prepare(
        &mut self,
        items: Vec<(Bytes, bool)>,
        added: Vec<DataFile>,
        table: &Table,
        rows: &Rows,
        committer: &Handle,
    ) -> Result<Option<(Changes, Data)>> {
        let state = self.state.clone().context("no index yet")?;
        let (keys, values): (Vec<_>, Vec<_>) = items.into_iter().unzip();
        let mut old = self.locations(&keys).await?;
        old.extend(state.surplus.iter().copied().map(Some));
        let mut deleted: BTreeMap<u32, RoaringTreemap> = BTreeMap::new();
        for l in old.into_iter().flatten() {
            deleted.entry(l.file).or_default().insert(l.row);
        }
        let mut files = self.files.clone();
        for (number, rows) in &deleted {
            let file = files
                .get_mut(number)
                .context("the index points to an unknown file")?;
            file.deleted += rows.len();
        }
        let limit = MAX_SMALL_FILES;
        #[cfg(feature = "simulation")]
        let limit = self.simulation.as_ref().map_or(limit, |s| s.small_files);
        let merged = choose_files_to_merge(&files, limit);

        let mut next = files.last_key_value().map_or(0, |(n, _)| n + 1);
        let mut add = |files: &mut BTreeMap<u32, File>, new: &[DataFile]| {
            let mut places = Places::default();
            for f in new {
                files.insert(next, File::new(f));
                places.0.push_back((next, 0, f.record_count()));
                next += 1;
            }
            places
        };
        let mut places = add(&mut files, &added);
        let mut changes = Vec::with_capacity(keys.len());
        for (key, has_value) in keys.into_iter().zip(values) {
            let now = has_value.then(|| places.next()).transpose()?;
            changes.push(RowChange { key, now });
        }

        let mut added = added;
        let deleted: BTreeMap<_, _> = deleted
            .into_iter()
            .map(|(number, rows)| (files[&number].path.clone(), rows))
            .collect();
        let mut removed = BTreeMap::new();
        if !merged.is_empty() {
            let paths = merged.iter().map(|n| files[n].path.clone()).collect();
            let Some(gone) = committer
                .deleted(&self.task, &state.attempt, state.base, paths)
                .await?
            else {
                return Ok(None);
            };
            let mut writer = None;
            let mut keys = Vec::new();
            for number in &merged {
                let file = files.remove(number).context("unknown file")?;
                let mut gone = (*gone[&file.path]).clone();
                if let Some(new) = deleted.get(&file.path) {
                    gone |= new;
                }
                if gone.len() != file.rows {
                    let mut row = 0;
                    let mut batches = read(table, &file.path, file.bytes, None).await?;
                    while let Some(batch) = batches.try_next().await? {
                        let batch = live_rows(batch, &mut row, &gone, rows)?;
                        let names = column(&batch, "_key")?.as_string::<i32>();
                        let names = names.iter().flatten();
                        keys.extend(names.map(|k| Bytes::copy_from_slice(k.as_bytes())));
                        write(&mut writer, table, batch).await?;
                    }
                    ensure!(
                        row == file.rows,
                        "{} has {row} rows, not {}",
                        file.path,
                        file.rows
                    );
                }
                removed.insert(file.path, gone.len());
            }
            let new = close(writer).await?;
            let mut places = add(&mut files, &new);
            for key in keys {
                let now = Some(places.next()?);
                changes.push(RowChange { key, now });
            }
            added.extend(new);
        }
        let data = Data::Files {
            added,
            deleted,
            removed,
        };
        let numbers: BTreeSet<u32> = files.keys().chain(self.files.keys()).copied().collect();
        let changed = numbers
            .into_iter()
            .filter(|n| files.get(n) != self.files.get(n));
        let changes = Changes {
            from: 0,
            after: state.attempt,
            base: state.base,
            rows: changes,
            files: changed
                .map(|number| FileChange {
                    number,
                    now: files.get(&number).cloned(),
                })
                .collect(),
        };
        Ok(Some((changes, data)))
    }

    /// Builds the index from the rows of this partition, if it is lost or somebody else has changed the table.
    async fn rebuild(&mut self, found: &Found) -> Result<State> {
        for kind in [FILE, ROW] {
            let mut entries = self.storage.scan(&[kind]).await?;
            let mut old = Vec::new();
            while let Some((key, _)) = entries.next().await? {
                old.push((key, None));
                if old.len() >= 10_000 {
                    self.storage.write(old.drain(..)).await?;
                }
            }
            self.storage.write(old).await?;
        }
        let mut state = State {
            attempt: found.position.attempt.clone(),
            base: found.base,
            surplus: Vec::new(),
        };
        // Otherwise all rows in the table are from other tasks.
        if !found.position.attempt.is_empty() || found.base != 0 {
            tracing::warn!(
                "{}: building the index of partition {} from the table",
                found.table.identifier(),
                self.partition
            );
            state.surplus = self.read_table(&found.table).await?;
        }
        let new = Some(state.encode_to_vec().into());
        // Last, so that an incomplete index does not look like a complete one.
        self.storage
            .write([(Bytes::from_static(STATE), new)])
            .await?;
        Ok(state)
    }

    /// Returns rows that have to go, because there is a newer one with the same key.
    async fn read_table(&self, table: &Table) -> Result<Vec<Location>> {
        let schema = table.metadata().current_schema();
        let partition = schema.field_id_by_name("_task").context("no column")?;
        let mut snapshots = Snapshots::default();
        let content = snapshots.content(table).await?;
        // Checkpoint and row, and where it is.
        let mut newest: BTreeMap<Bytes, ((i64, i64), Location)> = BTreeMap::new();
        let mut surplus = Vec::new();
        let mut files = Vec::new();
        for f in content.data.values() {
            if !may_have(f, partition, self.partition) {
                continue;
            }
            let number = files.len() as u32;
            let deleted = snapshots.deleted(table, &content, f.file_path()).await?;
            let mut file = File::new(f);
            file.deleted = deleted.len();
            let (mut row, mut own) = (0, 0);
            let columns = ["_key", "_task", "_checkpoint", "_row"];
            let mut batches =
                read(table, f.file_path(), f.file_size_in_bytes(), Some(&columns)).await?;
            while let Some(batch) = batches.try_next().await? {
                let keys = column(&batch, "_key")?.as_string::<i32>();
                let partitions = column(&batch, "_task")?.as_primitive::<Int32Type>();
                let checkpoints = column(&batch, "_checkpoint")?.as_primitive::<Int64Type>();
                let rows = column(&batch, "_row")?.as_primitive::<Int64Type>();
                for i in 0..batch.num_rows() {
                    let place = Location { file: number, row };
                    row += 1;
                    if deleted.contains(place.row) {
                        continue;
                    }
                    if partitions.value(i) != self.partition {
                        file.shared = true;
                        continue;
                    }
                    own += 1;
                    let new = ((checkpoints.value(i), rows.value(i)), place);
                    let key = Bytes::copy_from_slice(keys.value(i).as_bytes());
                    match newest.entry(key) {
                        std::collections::btree_map::Entry::Vacant(e) => {
                            e.insert(new);
                        }
                        std::collections::btree_map::Entry::Occupied(mut e) => {
                            let old = match e.get().0 >= new.0 {
                                true => new,
                                false => e.insert(new),
                            };
                            surplus.push(old.1);
                        }
                    }
                }
            }
            if own > 0 {
                files.push(file);
            } else {
                ensure!(
                    !newest.values().any(|n| n.1.file == number),
                    "no rows of its own"
                );
            }
        }
        tracing::info!(
            "{}: partition {} has {} keys in {} files",
            table.identifier(),
            self.partition,
            newest.len(),
            files.len()
        );
        let files = (0u32..).zip(files).map(|(n, f)| {
            let value = f.encode_to_vec();
            (key(FILE, &n.to_be_bytes()), Some(value.into()))
        });
        self.storage.write(files).await?;
        let rows = newest.into_iter();
        let mut rows =
            rows.map(|(k, (_, place))| (key(ROW, &k), Some(place.encode_to_vec().into())));
        loop {
            let some: Vec<_> = rows.by_ref().take(10_000).collect();
            if some.is_empty() {
                break;
            }
            self.storage.write(some).await?;
        }
        Ok(surplus)
    }
}

/// Whether a file can have rows with this partition.
fn may_have(f: &DataFile, field: i32, partition: i32) -> bool {
    let bound = |b: &HashMap<i32, iceberg::spec::Datum>| match b.get(&field)?.literal() {
        PrimitiveLiteral::Int(n) => Some(*n),
        _ => None,
    };
    bound(f.lower_bounds()).is_none_or(|n| n <= partition)
        && bound(f.upper_bounds()).is_none_or(|n| n >= partition)
}

/// Small ones if there are many, and those where most rows are deleted.
fn choose_files_to_merge(files: &BTreeMap<u32, File>, small_limit: usize) -> Vec<u32> {
    let own = || files.iter().filter(|(_, f)| !f.shared);
    let small: Vec<u32> = own()
        .filter(|(_, f)| f.live_bytes() < SMALL_FILE)
        .map(|(n, _)| *n)
        .collect();
    if small.len() >= small_limit {
        return small;
    }
    own()
        .filter(|(_, f)| f.deleted * 2 > f.rows)
        .map(|(n, _)| *n)
        .collect()
}

/// The rows of a batch that still exist.
fn live_rows(
    batch: RecordBatch,
    row: &mut u64,
    deleted: &RoaringTreemap,
    rows: &Rows,
) -> Result<RecordBatch> {
    let n = batch.num_rows() as u64;
    let live: BooleanArray = (*row..*row + n)
        .map(|r| Some(!deleted.contains(r)))
        .collect();
    *row += n;
    let batch = arrow_select::filter::filter_record_batch(&batch, &live)?;
    // The reader does not have the field IDs, and may name the time zone differently.
    let columns = batch.columns().iter().zip(rows.schema().fields());
    let columns = columns
        .map(|(c, f)| arrow_cast::cast(c, f.data_type()))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(RecordBatch::try_new(rows.schema().clone(), columns)?)
}

/// Hands out the positions of rows that were written one after the other, maybe to several files: number of the file,
/// next row, and number of rows.
#[derive(Default)]
struct Places(VecDeque<(u32, u64, u64)>);

impl Places {
    fn next(&mut self) -> Result<Location> {
        while let Some((file, next, rows)) = self.0.front_mut() {
            if next < rows {
                *next += 1;
                let (file, row) = (*file, *next - 1);
                return Ok(Location { file, row });
            }
            self.0.pop_front();
        }
        bail!("more rows than the files have")
    }
}

/// The places that were used last. The older half is dropped when it is full.
struct Recent {
    new: HashMap<Bytes, Option<Location>>,
    old: HashMap<Bytes, Option<Location>>,
    half: usize,
}

impl Recent {
    fn new(capacity: usize) -> Self {
        Recent {
            new: HashMap::new(),
            old: HashMap::new(),
            half: (capacity / 2).max(1),
        }
    }

    fn clear(&mut self) {
        self.new.clear();
        self.old.clear();
    }

    fn is_half_full(&self) -> bool {
        self.new.len() + self.old.len() >= self.half
    }

    fn get(&mut self, key: &Bytes) -> Option<Option<Location>> {
        if let Some(found) = self.new.get(key) {
            return Some(*found);
        }
        self.old.get(key).copied()
    }

    /// Returns whether others were dropped.
    fn put(&mut self, key: Bytes, at: Option<Location>) -> bool {
        let mut dropped = false;
        if self.new.len() >= self.half && !self.new.contains_key(&key) {
            self.old = std::mem::take(&mut self.new);
            dropped = true;
        }
        self.old.remove(&key);
        self.new.insert(key, at);
        dropped
    }
}
