use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::time::Duration;

use anyhow::{Result, bail};
use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type, TimestampMicrosecondType};
use async_trait::async_trait;
use futures::TryStreamExt;
use iceberg::io::FileIO;
use iceberg::spec::{FormatVersion, Schema};
use iceberg::table::Table;
use iceberg::{Runtime, TableIdent, TableRequirement, TableUpdate};
use kafstream::testing::{TestTask, check_sink};
use kafstream::{ExactlyOnceSink, SinkRecord, SinkWriter, TaskId, Timestamp, Written};
use prost_reflect::DescriptorPool;
use prost_reflect::prost_types::Timestamp as Value;
use tokio::sync::Notify;

use crate::commit::{Change, Snapshots, new_snapshot_id};
use crate::committer::property;
use crate::{Catalog, Iceberg, IcebergSink, IcebergWriter, MemoryCatalog, Protobuf, files};

type Item = SinkRecord<String, Value>;
type Sink = IcebergSink<String, Value, Protobuf>;
type Writer = IcebergWriter<String, Value>;
const NAME: &str = "shop.orders";

fn sink(catalog: Arc<dyn Catalog>, upsert: bool) -> Sink {
    let lake = Iceberg::with_catalog(catalog)
        .cached_keys(2)
        .freshness(Duration::ZERO);
    let descriptors = DescriptorPool::global().encode_to_vec();
    match upsert {
        true => lake.table(NAME),
        false => lake.stream(NAME),
    }
    .protobuf(&descriptors)
    .unwrap()
}

fn task(partition: i32) -> TestTask {
    TestTask::new(
        "app",
        "orders",
        TaskId {
            sub: "input".into(),
            partition,
        },
    )
}

async fn open(sink: &Sink, task: &TestTask, at: u64) -> Result<Writer> {
    let mut w = sink.open(task.owner().await?).await?;
    assert_eq!(w.position().await?, at);
    Ok(w)
}

fn row(key: &str, n: i64) -> Item {
    Item {
        key: key.to_string(),
        value: (n != 0).then_some(Value {
            seconds: n,
            nanos: 0,
        }),
        timestamp: Timestamp::from_millis(n + 11),
    }
}

async fn table(c: &MemoryCatalog) -> Result<Table> {
    c.load(&TableIdent::from_strs(NAME.split('.'))?).await
}

// Project by name. A scan of all columns by ID hides clashes with metadata columns.
async fn project(table: &Table) -> Result<iceberg::scan::ArrowRecordBatchStream> {
    let schema = table.metadata().current_schema();
    let columns = schema.as_struct().fields().iter().map(|f| f.name.clone());
    Ok(table.scan().select(columns).build()?.to_arrow().await?)
}

// Read through iceberg-rust, including its own implementation of deletion vectors.
async fn scan(c: &MemoryCatalog) -> Result<Vec<((i32, i64, i64), Item)>> {
    let table = table(c).await?;
    let mut batches = project(&table).await?;
    let mut rows = Vec::new();
    while let Some(batch) = batches.try_next().await? {
        let col = |name| batch.column_by_name(name).unwrap();
        assert_eq!(col("_task").data_type(), &arrow_schema::DataType::Int32);
        for i in 0..batch.num_rows() {
            let int = |name| col(name).as_primitive::<Int32Type>().value(i);
            let long = |name| col(name).as_primitive::<Int64Type>().value(i);
            let deleted = batch
                .column_by_name("_tombstone")
                .is_some_and(|d| d.as_boolean().value(i));
            let time = col("_timestamp")
                .as_primitive::<TimestampMicrosecondType>()
                .value(i);
            let item = Item {
                key: col("key").as_string::<i32>().value(i).to_string(),
                value: (!deleted).then(|| Value {
                    seconds: long("seconds"),
                    nanos: int("nanos"),
                }),
                timestamp: Timestamp::from_millis(time / 1000),
            };
            rows.push(((int("_task"), long("_checkpoint"), long("_row")), item));
        }
    }
    rows.sort_unstable_by_key(|r| r.0);
    assert!(rows.windows(2).all(|pair| pair[0].0 < pair[1].0));
    Ok(rows)
}

async fn items(c: &MemoryCatalog) -> Result<Vec<Item>> {
    Ok(scan(c).await?.into_iter().map(|(_, item)| item).collect())
}

async fn counts(c: &MemoryCatalog) -> Result<(usize, usize)> {
    let table = table(c).await?;
    let files = table
        .scan()
        .build()?
        .plan_files()
        .await?
        .try_collect::<Vec<_>>()
        .await?;
    Ok((table.metadata().snapshots().count(), files.len()))
}

#[cfg(feature = "simulation")]
#[tokio::test(start_paused = true)]
async fn simulated_scans_do_not_cache_manifests() -> Result<()> {
    let c = Arc::new(MemoryCatalog::default());
    let mut w = open(&sink(c.clone(), false), &task(0), 0).await?;
    assert_eq!(w.write(0, 1, &[row("a", 7)]).await?, Written::Applied);
    let table = table(&c).await?;
    let list = table.metadata().current_snapshot().unwrap().manifest_list();
    // Detect a cache hit without waiting for the wall clock to trigger maintenance.
    assert!(project(&table).await?.try_next().await?.is_some());
    table.file_io().delete(list).await?;
    assert!(project(&table).await.is_err());
    Ok(())
}

#[tokio::test]
async fn reserved_column_names() -> Result<()> {
    use prost::Message;
    use prost_reflect::prost_types::FileDescriptorSet;

    // Reuse the encoding of Timestamp with different names for its fields.
    let mut file = DescriptorPool::global()
        .get_file_by_name("google/protobuf/timestamp.proto")
        .unwrap()
        .file_descriptor_proto()
        .clone();
    let mut descriptors = |first: &str| {
        let fields = &mut file.message_type[0].field;
        fields[0].name = Some(first.into());
        fields[1].name = Some("file_path".into());
        FileDescriptorSet {
            file: vec![file.clone()],
        }
        .encode_to_vec()
    };
    let c = Arc::new(MemoryCatalog::default());
    let lake = Iceberg::with_catalog(c.clone()).freshness(Duration::ZERO);
    for name in [
        "_task",
        "_checkpoint",
        "_row",
        "_timestamp",
        "_tombstone",
        "_file",
        "_pos",
        "_deleted",
        "_spec_id",
        "_partition",
        "_change_type",
        "_change_ordinal",
        "_commit_snapshot_id",
        "_row_id",
        "_last_updated_sequence_number",
    ] {
        let bytes = descriptors(name);
        for (upsert, sink) in [(true, lake.table(NAME)), (false, lake.stream(NAME))] {
            let sink: Sink = sink.protobuf(&bytes)?;
            let result = sink.validate_binding("app", "orders", upsert);
            let error = format!("{:#}", result.expect_err("reserved column"));
            assert!(
                error.contains(name) && error.contains("reserved"),
                "{error}"
            );
        }
    }
    let sink = lake.table(NAME).protobuf(&descriptors("pos"))?;
    let mut w = open(&sink, &task(0), 0).await?;
    assert_eq!(w.write(0, 1, &[row("a", 7)]).await?, Written::Applied);
    let mut batches = project(&table(&c).await?).await?;
    let batch = batches.try_next().await?.unwrap();
    assert_eq!(
        batch
            .column_by_name("pos")
            .unwrap()
            .as_primitive::<Int64Type>()
            .value(0),
        7
    );
    assert_eq!(
        batch
            .column_by_name("file_path")
            .unwrap()
            .as_primitive::<Int32Type>()
            .value(0),
        0
    );
    Ok(())
}

#[tokio::test]
async fn exactly_once_in_both_modes() -> Result<()> {
    for upsert in [false, true] {
        let c = Arc::new(MemoryCatalog::default());
        let sink = sink(c.clone(), upsert);
        let last = if upsert { row("d", 4) } else { row("a", 0) };
        let first = [row("a", 1), row("b", 2)];
        let second = [row("c", 3), last];
        check_sink(&sink, &task(9), &first, &second, || items(&c)).await?;
        let order: Vec<_> = scan(&c).await?.into_iter().map(|x| x.0).collect();
        assert_eq!(order, [(9, 3, 0), (9, 3, 1), (9, 10, 0), (9, 10, 1)]);
    }
    Ok(())
}

#[tokio::test]
async fn one_commit_for_all_tasks() -> Result<()> {
    for upsert in [false, true] {
        let c = Arc::new(MemoryCatalog::default());
        let sink = sink(c.clone(), upsert);
        let mut a = open(&sink, &task(0), 0).await?;
        let mut b = open(&sink, &task(1), 0).await?;
        let mut gone = open(&sink, &task(2), 0).await?;
        tokio::join!(biased; a.ready(), b.ready(), gone.ready());
        let first = [row("a", 1), row("b", 2)];
        let second = [row("c", 3)];
        let (x, y, ()) =
            tokio::join!(biased; a.write(0,5,&first), b.write(0,2,&second),async {drop(gone)});
        assert_eq!((x?, y?), (Written::Applied, Written::Applied));
        assert_eq!(counts(&c).await?, (1, if upsert { 2 } else { 1 }));
        assert_eq!(
            scan(&c).await?,
            [
                ((0, 5, 0), row("a", 1)),
                ((0, 5, 1), row("b", 2)),
                ((1, 2, 0), row("c", 3))
            ]
        );
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_large_history_batch_has_its_own_file() -> Result<()> {
    let c = Arc::new(MemoryCatalog::default());
    let sink = sink(c.clone(), false);
    let mut a = open(&sink, &task(0), 0).await?;
    let mut b = open(&sink, &task(1), 0).await?;
    tokio::join!(biased; a.ready(), b.ready());
    let mut large = vec![row(&"a".repeat(256), 1); files::BATCH_ROWS];
    let small = [row("b", 2)];
    let (x, y) = tokio::join!(biased; a.write(0,1,&large), b.write(0,2,&small));
    assert_eq!((x?, y?), (Written::Applied, Written::Applied));
    assert_eq!(counts(&c).await?, (1, 2));
    large.extend(small);
    assert_eq!(items(&c).await?, large);
    Ok(())
}

#[tokio::test]
async fn deleting_and_reinserting_beyond_the_cache() -> Result<()> {
    beyond_the_cache(true).await?;
    beyond_the_cache(false).await
}

async fn beyond_the_cache(refresh: bool) -> Result<()> {
    let c = Arc::new(MemoryCatalog::default());
    let sink = sink(c.clone(), true);
    let mut w = open(&sink, &task(0), 0).await?;
    for (from, batch, files, expected) in [
        (0, vec![row("x", 0)], 0, vec![]),
        (
            1,
            vec![row("a", 1), row("b", 2), row("c", 3), row("d", 4)],
            1,
            vec![row("a", 1), row("b", 2), row("c", 3), row("d", 4)],
        ),
        (
            2,
            vec![row("a", 0), row("x", 0)],
            1,
            vec![row("b", 2), row("c", 3), row("d", 4)],
        ),
        (
            3,
            vec![row("b", 5)],
            2,
            vec![row("c", 3), row("d", 4), row("b", 5)],
        ),
        // More than half the rows of the first file deleted. Copy d, not a, b or c.
        (
            4,
            vec![row("c", 6), row("a", 7)],
            3,
            vec![row("d", 4), row("b", 5), row("c", 6), row("a", 7)],
        ),
        (
            5,
            vec![row("d", 0)],
            2,
            vec![row("b", 5), row("c", 6), row("a", 7)],
        ),
    ] {
        assert_eq!(w.write(from, from + 1, &batch).await?, Written::Applied);
        if refresh {
            assert_eq!(w.position().await?, from + 1);
        }
        assert_eq!(counts(&c).await?, ((from + 1) as usize, files));
        assert_eq!(items(&c).await?, expected);
    }
    // Lose the storage after writing deletion vectors.
    let mut new = open(&sink, &task(0), 6).await?;
    assert_eq!(
        new.write(6, 7, &[row("a", 8), row("b", 0)]).await?,
        Written::Applied
    );
    assert_eq!(items(&c).await?, [row("c", 6), row("a", 8)]);
    Ok(())
}

#[tokio::test]
async fn a_merge_sees_the_last_commit() -> Result<()> {
    let c = Arc::new(MemoryCatalog::default());
    let sink = sink(c.clone(), true);
    let mut w = open(&sink, &task(0), 0).await?;
    // Like the engine, do not call position() between successful writes.
    let first = [row("a", 1), row("b", 2), row("c", 3), row("d", 4)];
    assert_eq!(w.write(0, 1, &first).await?, Written::Applied);
    assert_eq!(w.write(1, 2, &[row("a", 5)]).await?, Written::Applied);
    let next = [row("b", 6), row("c", 7)];
    assert_eq!(w.write(2, 3, &next).await?, Written::Applied);
    assert_eq!(counts(&c).await?, (3, 3));
    assert_eq!(
        items(&c).await?,
        [row("d", 4), row("a", 5), row("b", 6), row("c", 7)]
    );
    assert_eq!(w.write(3, 4, &[row("a", 0)]).await?, Written::Applied);
    assert_eq!(items(&c).await?, [row("d", 4), row("b", 6), row("c", 7)]);
    Ok(())
}

#[tokio::test]
async fn a_merge_needs_matching_deletions() -> Result<()> {
    use crate::committer::{Data, Outcome, Request, shape};
    let c = Arc::new(MemoryCatalog::default());
    let sink = sink(c.clone(), true);
    let owner = task(0).owner().await?;
    let mut w = sink.open(owner.clone()).await?;
    assert_eq!(w.position().await?, 0);
    let first = [row("a", 1), row("b", 2), row("c", 3), row("d", 4)];
    assert_eq!(w.write(0, 1, &first).await?, Written::Applied);
    let first_file = Snapshots::default()
        .content(&table(&c).await?)
        .await?
        .data
        .into_keys()
        .next()
        .unwrap();
    assert_eq!(w.write(1, 2, &[row("a", 5)]).await?, Written::Applied);
    external(&c, true).await?;
    let next = [row("b", 6), row("c", 7)];
    // The cached table is behind the index, and the current table has another base.
    assert_eq!(w.write(2, 3, &next).await?, Written::Stale);
    assert!(owner.storage.scan(b"a").await?.next().await?.is_none());
    assert_eq!(w.position().await?, 2);
    let current = table(&c).await?;
    let merged = Snapshots::default()
        .content(&current)
        .await?
        .data
        .into_keys()
        .next()
        .unwrap();
    assert_ne!(merged, first_file);
    // Even if preparation failed to notice a wrong vector, the commit must reject it.
    let request = Request {
        task: owner.id.to_string(),
        from: 2,
        to: 3,
        shape: shape(&current),
        base: current.metadata().current_snapshot_id(),
        attempt: "bad".to_string(),
        urgent: true,
        data: Data::Files {
            added: Vec::new(),
            deleted: [(merged.clone(), [1_u64].into_iter().collect())].into(),
            removed: [(merged, 2)].into(),
        },
    };
    let handle = sink.committer.lock().unwrap().upgrade().unwrap();
    assert_eq!(handle.commit(request, None).await?, Outcome::WrongIndex);
    assert_eq!(counts(&c).await?, (3, 1));
    assert_eq!(w.write(2, 3, &next).await?, Written::Applied);
    assert_eq!(
        items(&c).await?,
        [row("d", 4), row("a", 5), row("b", 6), row("c", 7)]
    );
    Ok(())
}

#[tokio::test]
async fn merging_small_files_keeps_the_order() -> Result<()> {
    let c = Arc::new(MemoryCatalog::default());
    let sink = sink(c.clone(), true);
    let mut w = open(&sink, &task(0), 0).await?;
    for i in 1..=8 {
        let item = row(&i.to_string(), i as i64);
        assert_eq!(w.write(i - 1, i, &[item]).await?, Written::Applied);
    }
    assert_eq!(counts(&c).await?, (8, 8));
    assert_eq!(
        w.write(8, 9, &[row("1", 11), row("2", 0)]).await?,
        Written::Applied
    );
    assert_eq!(counts(&c).await?, (9, 2));
    let mut expected = (3..=8)
        .map(|i| ((0, i, 0), row(&i.to_string(), i)))
        .collect::<Vec<_>>();
    expected.push(((0, 9, 0), row("1", 11)));
    assert_eq!(scan(&c).await?, expected);
    assert_eq!(w.write(9, 10, &[row("4", 0)]).await?, Written::Applied);
    expected.remove(1);
    assert_eq!(scan(&c).await?, expected);
    Ok(())
}

struct Pending {
    requirements: Vec<TableRequirement>,
    updates: Vec<TableUpdate>,
}

thread_local! {
    static MANIFEST_DELAY: std::cell::Cell<Duration> = const { std::cell::Cell::new(Duration::ZERO) };
}

pub(crate) async fn delay_manifest() {
    let delay = MANIFEST_DELAY.get();
    if !delay.is_zero() {
        tokio::time::sleep(delay).await;
    }
}

/// The first commit can be held after the attempt was saved, or lose its answer.
#[derive(Default)]
struct Control {
    catalog: Arc<MemoryCatalog>,
    hold: AtomicBool,
    arrived: Notify,
    release: Notify,
    lose: AtomicBool,
    conflict: AtomicBool,
    hide_files: AtomicBool,
    defer: AtomicBool,
    reject: AtomicBool,
    pending: std::sync::Mutex<Option<Pending>>,
}

#[async_trait]
impl Catalog for Control {
    async fn create(
        &self,
        name: &TableIdent,
        schema: Schema,
        version: FormatVersion,
    ) -> Result<()> {
        self.catalog.create(name, schema, version).await
    }

    async fn load(&self, name: &TableIdent) -> Result<Table> {
        let table = self.catalog.load(name).await?;
        if !self.hide_files.load(SeqCst) {
            return Ok(table);
        }
        Ok(Table::builder()
            .identifier(name.clone())
            .metadata(table.metadata_ref())
            .file_io(FileIO::new_with_memory())
            .runtime(Runtime::current())
            .build()?)
    }

    async fn commit(
        &self,
        name: &TableIdent,
        requirements: Vec<TableRequirement>,
        updates: Vec<TableUpdate>,
    ) -> Result<()> {
        let defer = self.defer.swap(false, SeqCst);
        if defer || self.reject.swap(false, SeqCst) {
            *self.pending.lock().unwrap() = Some(Pending {
                requirements,
                updates,
            });
            self.arrived.notify_one();
            if defer {
                futures::future::pending::<()>().await;
            }
            bail!("commit refused");
        }
        if self.hold.swap(false, SeqCst) {
            self.arrived.notify_one();
            self.release.notified().await;
        }
        if let Err(e) = self.catalog.commit(name, requirements, updates).await {
            self.conflict.store(true, SeqCst);
            return Err(e);
        }
        if self.lose.swap(false, SeqCst) {
            bail!("answer lost")
        }
        Ok(())
    }
}

impl Control {
    async fn commit_late(&self) -> Result<()> {
        let pending = self.pending.lock().unwrap().take().unwrap();
        let name = TableIdent::from_strs(NAME.split('.'))?;
        self.catalog
            .commit(&name, pending.requirements, pending.updates)
            .await
    }
}

/// The catalog keeps a request even though the writer stopped waiting for it.
async fn defer(c: &Control, w: &mut Writer) -> Result<()> {
    c.defer.store(true, SeqCst);
    let first = [row("a", 1), row("b", 2)];
    tokio::select! {
        biased;
        () = c.arrived.notified() => {},
        x = w.write(0, 2, &first) => panic!("the commit should be held: {x:?}"),
    }
    assert_eq!(w.position().await?, 0);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn saved_until_the_table_passes_from() -> Result<()> {
    let c = Arc::new(Control::default());
    let sink = sink(c.clone(), true);
    let task = task(0);
    let owner = task.owner().await?;
    let mut old = sink.open(owner.clone()).await?;
    assert_eq!(old.position().await?, 0);
    defer(&c, &mut old).await?;
    let saved = owner.storage.scan(b"a").await?.next().await?.unwrap();
    drop((owner, old));
    for _ in 0..3 {
        let owner = task.owner().await?;
        let mut next = sink.open(owner.clone()).await?;
        assert_eq!(next.position().await?, 0);
        assert_eq!(
            owner.storage.scan(b"a").await?.next().await?,
            Some(saved.clone())
        );
    }
    let mut winner = open(&sink, &task, 0).await?;
    assert_eq!(winner.write(0, 1, &[row("a", 1)]).await?, Written::Applied);
    assert!(c.commit_late().await.is_err());
    let owner = task.owner().await?;
    let mut next = sink.open(owner.clone()).await?;
    assert_eq!(next.position().await?, 1);
    assert!(owner.storage.scan(b"a").await?.next().await?.is_none());
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_late_commit_can_win_or_lose() -> Result<()> {
    for late_wins in [false, true] {
        let c = Arc::new(Control::default());
        let sink = sink(c.clone(), true);
        let mut w = open(&sink, &task(0), 0).await?;
        defer(&c, &mut w).await?;
        let retry = [row("a", 1)];
        let at = if late_wins {
            c.hold.store(true, SeqCst);
            let (now, old) = tokio::join!(biased; w.write(0, 1, &retry), async {
                c.arrived.notified().await;
                let result = c.commit_late().await;
                c.release.notify_one();
                result
            });
            old?;
            assert_eq!(now?, Written::Stale);
            2
        } else {
            assert_eq!(w.write(0, 1, &retry).await?, Written::Applied);
            assert!(c.commit_late().await.is_err());
            1
        };
        c.hide_files.store(true, SeqCst);
        assert_eq!(w.position().await?, at);
        c.hide_files.store(false, SeqCst);
        assert_eq!(w.position().await?, at);
        assert_eq!(counts(&c.catalog).await?, (1, 1));
        assert_eq!(
            w.write(at, 3, &[row("a", 3), row("b", 0)]).await?,
            Written::Applied
        );
        assert_eq!(items(&c.catalog).await?, [row("a", 3)]);
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn slow_commits_and_rebuilds_finish() -> Result<()> {
    use tokio::time::{Instant, timeout};
    for upsert in [false, true] {
        let c = Arc::new(Control::default());
        let seed = sink(c.clone(), upsert);
        let mut expected = Vec::new();
        for p in 0..31 {
            let mut w = open(&seed, &task(p), 0).await?;
            let item = row(&p.to_string(), p as i64 + 1);
            assert_eq!(
                w.write(0, 1, std::slice::from_ref(&item)).await?,
                Written::Applied
            );
            expected.push(item);
        }
        let fresh = sink(c.clone(), upsert);
        let limit = fresh.timeout();
        let mut w = fresh.open(task(0).owner().await?).await?;
        let start = Instant::now();
        MANIFEST_DELAY.set(Duration::from_secs(20));
        let at = if upsert {
            1 // Lost index, 31 uncached manifests to rebuild it.
        } else {
            assert_eq!(w.position().await?, 1);
            // Commit reads all 31 manifests, then the catalog rejects the first try.
            let more = [row("again", 32)];
            c.reject.store(true, SeqCst);
            assert!(timeout(limit, w.write(1, 2, &more)).await.is_err());
            expected.insert(1, more[0].clone());
            2
        };
        let actual = timeout(12 * limit, async {
            loop {
                if let Ok(result) = timeout(limit, w.position()).await {
                    return result;
                }
            }
        })
        .await??;
        MANIFEST_DELAY.set(Duration::ZERO);
        assert!(start.elapsed() >= 10 * limit);
        assert_eq!(actual, at);
        if upsert {
            assert_eq!(w.write(1, 2, &[row("0", 32)]).await?, Written::Applied);
            expected[0] = row("0", 32);
        } else {
            // Compare the manifests of the failed try with the files in the table.
            let failed = c.pending.lock().unwrap().take().unwrap();
            let current = table(&c.catalog).await?;
            let mut snapshots = Snapshots::default();
            let actual = snapshots.content(&current).await?;
            let snapshot = failed
                .updates
                .into_iter()
                .find_map(|u| match u {
                    TableUpdate::AddSnapshot { snapshot } => Some(snapshot),
                    _ => None,
                })
                .unwrap();
            let list = current
                .manifest_list_reader(&Arc::new(snapshot))
                .load()
                .await?;
            let mut failed_paths = std::collections::BTreeSet::new();
            for manifest in list.consume_entries() {
                let file = current.manifest_reader().read(&manifest).await?;
                for entry in file.entries() {
                    failed_paths.insert(entry.data_file().file_path().to_string());
                }
            }
            assert_eq!(failed_paths, actual.data.into_keys().collect());
        }
        assert_eq!(items(&c.catalog).await?, expected);
    }
    Ok(())
}

#[tokio::test]
async fn saved_attempt_can_win_after_takeover() -> Result<()> {
    let c = Arc::new(Control::default());
    let task = task(0);
    let mut old = open(&sink(c.clone(), true), &task, 0).await?;
    c.hold.store(true, SeqCst);
    let next = sink(c.clone(), true);
    let take_over = async {
        c.arrived.notified().await;
        let new = open(&next, &task, 0).await?;
        c.release.notify_one();
        anyhow::Ok(new)
    };
    let batch = [row("a", 1)];
    let (result, new) = tokio::join!(biased; old.write(0,1,&batch),take_over);
    // Applying the index in the old storage may fail: it is fenced now.
    assert!(!matches!(result, Ok(Written::Stale)));
    let mut new = new?;
    c.hide_files.store(true, SeqCst);
    // A rebuild cannot possibly succeed now.
    assert_eq!(new.position().await?, 1);
    c.hide_files.store(false, SeqCst);
    assert_eq!(new.position().await?, 1);
    c.lose.store(true, SeqCst);
    assert_eq!(new.write(1, 2, &[row("a", 2)]).await?, Written::Applied);
    assert!(!c.lose.load(SeqCst));
    assert_eq!(counts(&c.catalog).await?, (2, 1));
    assert_eq!(items(&c.catalog).await?, [row("a", 2)]);
    Ok(())
}

#[tokio::test]
async fn two_instances_compare_again_after_conflict() -> Result<()> {
    for upsert in [false, true] {
        let c = Arc::new(Control::default());
        let mut a = open(&sink(c.clone(), upsert), &task(0), 0).await?;
        let mut b = open(&sink(c.catalog.clone(), upsert), &task(1), 0).await?;
        c.hold.store(true, SeqCst);
        let batch = [row("a", 1)];
        let (x, y) = tokio::join!(biased; a.write(0,1,&batch), async {
            c.arrived.notified().await;
            let result = b.write(0,2,&[row("b",2)]).await;
            c.release.notify_one();
            result
        });
        assert_eq!((x?, y?), (Written::Applied, Written::Applied));
        assert!(c.conflict.load(SeqCst));
        assert_eq!((a.position().await?, b.position().await?), (1, 2));
        assert_eq!(items(&c.catalog).await?, [row("a", 1), row("b", 2)]);
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_cancelled_write_cannot_block_the_committer() -> Result<()> {
    let c = Arc::new(Control::default());
    let sink = sink(c.clone(), true);
    let mut a = open(&sink, &task(0), 0).await?;
    let mut b = open(&sink, &task(1), 0).await?;
    c.hold.store(true, SeqCst);
    let first = [row("a", 1)];
    tokio::select! {
        biased;
        () = c.arrived.notified() => {},
        x = a.write(0,1,&first) => panic!("the commit should be held: {x:?}"),
    }
    // The catalog never answers. The next group must still get a turn.
    let second = [row("b", 2)];
    let result = tokio::time::timeout(sink.timeout(), async {
        b.ready().await;
        b.write(0, 2, &second).await
    })
    .await??;
    assert_eq!(result, Written::Applied);
    assert_eq!(a.position().await?, 0);
    assert_eq!(a.write(0, 1, &first).await?, Written::Applied);
    assert_eq!(items(&c.catalog).await?, [row("a", 1), row("b", 2)]);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn writes_when_due_or_urgent_and_only_with_data() -> Result<()> {
    let c = Arc::new(MemoryCatalog::default());
    let lake = Iceberg::with_catalog(c.clone());
    let descriptors = DescriptorPool::global().encode_to_vec();
    let sink: Sink = lake.stream(NAME).protobuf(&descriptors)?;
    let mut a = open(&sink, &task(0), 0).await?;
    let mut b = open(&sink, &task(1), 0).await?;
    a.ready().await;
    assert_eq!(a.write(0, 1, &[row("a", 1)]).await?, Written::Applied);
    assert!(futures::poll!(Box::pin(a.ready())).is_pending());
    let first = [row("a", 2)];
    let second = [row("b", 3)];
    let start = tokio::time::Instant::now();
    let (a2, b3) = tokio::join!(biased; async {a.ready().await; a.write(1,2,&first).await},b.write(0,3,&second));
    assert_eq!((a2?, b3?), (Written::Applied, Written::Applied));
    assert!(start.elapsed() < Duration::from_secs(10));
    a.ready().await;
    assert!(start.elapsed() >= Duration::from_secs(10));
    tokio::time::advance(Duration::from_secs(30)).await;
    assert_eq!(counts(&c).await?, (2, 2));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn another_sink_is_refused_even_after_a_race() -> Result<()> {
    let c = Arc::new(Control::default());
    let other = TestTask::new(
        "new",
        "result",
        TaskId {
            sub: "input".into(),
            partition: 0,
        },
    );
    let next = sink(c.clone(), true);
    let mut loser = open(&next, &other, 0).await?;
    let mut winner = open(&sink(c.catalog.clone(), true), &task(0), 0).await?;
    c.hold.store(true, SeqCst);
    let batch = [row("a", 1)];
    let (x, y) = tokio::join!(biased; loser.write(0,1,&batch), async {
        c.arrived.notified().await;
        let result = winner.write(0,2,&[row("a",2)]).await;
        c.release.notify_one();
        result
    });
    assert_eq!(y?, Written::Applied);
    assert!(c.conflict.load(SeqCst));
    let refused = |e: anyhow::Error| {
        let message = format!("{e:#}");
        for part in [
            NAME,
            "app",
            "orders",
            "another table",
            "remove",
            "kstreams.app.orders",
        ] {
            assert!(message.contains(part), "{message}");
        }
    };
    refused(x.unwrap_err());
    drop((winner, loser));
    let owner = TestTask::new(
        "also",
        "orders",
        TaskId {
            sub: "input".into(),
            partition: 1,
        },
    )
    .owner()
    .await?;
    let mut late = next.open(owner.clone()).await?;
    refused(late.position().await.unwrap_err());
    assert!(owner.storage.scan(b"").await?.next().await?.is_none());
    assert_eq!(counts(&c.catalog).await?, (1, 1));
    let table = table(&c.catalog).await?;
    let props = table.metadata().properties();
    assert!(!props.contains_key(&property("new", "result")));
    assert!(!props.contains_key(&property("also", "orders")));
    assert_eq!(items(&c.catalog).await?, [row("a", 2)]);
    drop(late);
    // The old application is gone for good. A renamed sink takes over.
    c.catalog
        .commit(
            table.identifier(),
            vec![],
            vec![TableUpdate::RemoveProperties {
                removals: vec![property("app", "orders")],
            }],
        )
        .await?;
    let mut new = open(&next, &other, 0).await?;
    assert_eq!(new.write(0, 1, &[row("a", 3)]).await?, Written::Applied);
    assert_eq!(items(&c.catalog).await?, [row("a", 3)]);
    Ok(())
}

/// A snapshot made by another program, leaving the properties untouched.
async fn external(c: &MemoryCatalog, compact: bool) -> Result<()> {
    let table = table(c).await?;
    let mut snapshots = Snapshots::default();
    let content = snapshots.content(&table).await?;
    let mut change = Change::default();
    if compact {
        let mut batches = project(&table).await?;
        let mut writer = None;
        while let Some(batch) = batches.try_next().await? {
            files::write(&mut writer, &table, batch).await?;
        }
        change.added = files::close(writer).await?;
        change.removed.extend(content.data.keys().cloned());
    }
    let (requires, updates) = snapshots
        .prepare(&table, &content, new_snapshot_id(&table), change)
        .await?;
    c.commit(table.identifier(), requires, updates).await
}

#[tokio::test]
async fn both_tasks_delete_in_a_shared_file() -> Result<()> {
    let c = Arc::new(MemoryCatalog::default());
    let sink = sink(c.clone(), true);
    let mut a = open(&sink, &task(0), 0).await?;
    let mut b = open(&sink, &task(1), 0).await?;
    assert_eq!(
        a.write(0, 1, &[row("a", 1), row("b", 2)]).await?,
        Written::Applied
    );
    assert_eq!(
        b.write(0, 1, &[row("c", 3), row("d", 4)]).await?,
        Written::Applied
    );
    let before = scan(&c).await?;
    external(&c, true).await?;
    assert_eq!(scan(&c).await?, before);
    assert_eq!(counts(&c).await?, (3, 1));
    let left = [row("a", 5), row("b", 0)];
    let right = [row("c", 6)];
    assert_eq!(a.write(1, 2, &left).await?, Written::Stale);
    assert_eq!((a.position().await?, b.position().await?), (1, 1));
    tokio::join!(biased; a.ready(), b.ready());
    let (x, y) = tokio::join!(biased; a.write(1,2,&left), b.write(1,2,&right));
    assert_eq!((x?, y?), (Written::Applied, Written::Applied));
    assert_eq!(counts(&c).await?, (4, 3));
    assert_eq!(items(&c).await?, [row("a", 5), row("d", 4), row("c", 6)]);
    external(&c, false).await?;
    let last = [row("d", 7)];
    assert_eq!(b.write(2, 3, &last).await?, Written::Stale);
    assert_eq!(b.position().await?, 2);
    assert_eq!(b.write(2, 3, &last).await?, Written::Applied);
    assert_eq!(items(&c).await?, [row("a", 5), row("c", 6), row("d", 7)]);
    Ok(())
}
