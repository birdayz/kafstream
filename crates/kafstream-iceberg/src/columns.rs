//! Tests: which columns a table has, and how it changes.

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use anyhow::Result;
use arrow_array::RecordBatch;
use arrow_cast::display::array_value_to_string;
use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, Utc};
use futures::TryStreamExt;
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::spec::{FormatVersion, NestedField, PrimitiveType, Schema, Type};
use iceberg::table::Table;
use iceberg::{TableIdent, TableUpdate};
use kafstream::testing::TestTask;
use kafstream::{
    ExactlyOnceSink, Json, Key, Row, SinkRecord, SinkWriter, TaskId, Timestamp, Windowed, Written,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::commit::Snapshots;
use crate::{Catalog, Iceberg, IcebergWriter, MemoryCatalog, files};

const NAME: &str = "shop.t";

#[derive(Key, Row, Clone)]
struct Place {
    country: String,
    #[row(as = "i64")]
    shop: u32,
}

#[derive(Row, Serialize, Deserialize, Clone)]
struct Price(i64);

#[derive(Row, Serialize, Deserialize, Clone)]
struct Item {
    name: String,
    prices: Vec<Price>,
    note: Option<String>,
}

#[derive(Json, Row, Serialize, Deserialize, Clone)]
struct Everything {
    yes: bool,
    small: i32,
    #[row(name = "long")]
    renamed: u32,
    float: f32,
    double: f64,
    text: Option<String>,
    raw: Vec<u8>,
    id: Uuid,
    at: DateTime<Utc>,
    system: SystemTime,
    local: NaiveDateTime,
    day: NaiveDate,
    time: NaiveTime,
    items: Vec<Item>,
    best: Option<Item>,
    #[row(json)]
    any: Vec<Vec<u64>>,
    #[row(skip)]
    internal: u64,
}

fn everything(n: i32) -> Everything {
    let at = DateTime::from_timestamp_millis(1_700_000_000_123).unwrap();
    let item = |name: &str, note: Option<&str>| Item {
        name: name.into(),
        prices: vec![Price(1), Price(i64::from(n))],
        note: note.map(Into::into),
    };
    Everything {
        yes: true,
        small: n,
        renamed: u32::MAX,
        float: 0.5,
        double: 0.25,
        text: (n > 1).then(|| "x".to_string()),
        raw: vec![1, 2],
        id: Uuid::from_u128(5),
        at,
        system: SystemTime::UNIX_EPOCH - Duration::from_millis(1),
        local: at.naive_utc(),
        day: at.date_naive(),
        time: at.time(),
        items: match n {
            1 => vec![],
            _ => vec![item("a", None), item("b", Some("c"))],
        },
        best: (n > 1).then(|| item("d", None)),
        any: vec![vec![1], vec![]],
        internal: 1,
    }
}

fn row<K, V>(key: K, value: Option<V>) -> SinkRecord<K, V> {
    let timestamp = Timestamp::from_millis(1000);
    SinkRecord {
        key,
        value,
        timestamp,
    }
}

fn lake(c: &Arc<MemoryCatalog>) -> Iceberg {
    Iceberg::with_catalog(c.clone())
        .freshness(Duration::ZERO)
        .cached_keys(2)
}

fn task() -> TestTask {
    let id = TaskId {
        sub: "input".into(),
        partition: 0,
    };
    TestTask::new("app", "t", id)
}

async fn open<S: ExactlyOnceSink>(sink: &S, task: &TestTask, at: u64) -> Result<S::Writer> {
    let mut w = sink.open(task.owner().await?).await?;
    assert_eq!(w.position().await?, at);
    Ok(w)
}

async fn load(c: &MemoryCatalog) -> Result<Table> {
    c.load(&TableIdent::from_strs(NAME.split('.'))?).await
}

/// The rows as text, without the columns that start with `_`, sorted.
async fn read(c: &MemoryCatalog) -> Result<Vec<String>> {
    let table = load(c).await?;
    let fields = table.metadata().current_schema().as_struct().fields();
    let names: Vec<_> = fields.iter().map(|f| f.name.clone()).collect();
    let names = names.into_iter().filter(|n| !n.starts_with('_'));
    let scan = table.scan().select(names).build()?;
    let batches: Vec<RecordBatch> = scan.to_arrow().await?.try_collect().await?;
    let mut rows = Vec::new();
    for b in batches {
        rows.extend(as_text(&b)?);
    }
    rows.sort();
    Ok(rows)
}

/// The same with our own reader. The one of iceberg-rust cannot read a struct that has got another field.
async fn read_files(c: &MemoryCatalog) -> Result<Vec<String>> {
    let table = load(c).await?;
    let wanted = Arc::new(schema_to_arrow_schema(table.metadata().current_schema())?);
    let mut snapshots = Snapshots::default();
    let content = snapshots.content(&table).await?;
    let mut rows = Vec::new();
    for (path, file) in &content.data {
        let deleted = snapshots.deleted(&table, &content, path).await?;
        let batches = files::read(&table, path, file.file_size_in_bytes(), &wanted).await?;
        let mut all = Vec::new();
        for b in batches.try_collect::<Vec<_>>().await? {
            all.extend(as_text(&b)?);
        }
        let live = (0..).zip(all).filter(|(i, _)| !deleted.contains(*i));
        rows.extend(live.map(|(_, row)| row));
    }
    rows.sort();
    Ok(rows)
}

fn as_text(b: &RecordBatch) -> Result<Vec<String>> {
    let schema = b.schema();
    let columns = schema.fields().iter().zip(b.columns());
    let columns: Vec<_> = columns
        .filter(|(f, _)| !f.name().starts_with('_'))
        .collect();
    let row = |i| {
        let cells = columns.iter().map(|(_, c)| array_value_to_string(c, i));
        Ok(cells.collect::<Result<Vec<_>, _>>()?.join("|"))
    };
    (0..b.num_rows()).map(row).collect()
}

#[tokio::test]
async fn values_have_their_own_types_also_in_lists() -> Result<()> {
    let c = Arc::new(MemoryCatalog::default());
    let sink = lake(&c).table::<Place, Everything>(NAME);
    let task = task();
    let mut w = open(&sink, &task, 0).await?;
    let key = |country: &str, shop| Place {
        country: country.into(),
        shop,
    };
    let first = [
        row(key("de", 1), Some(everything(1))),
        row(key("de", 2), Some(everything(2))),
        // The parts of a key are not just put together.
        row(key("d", 1), Some(everything(3))),
    ];
    assert_eq!(w.write(0, 1, &first).await?, Written::Applied);
    let common = "4294967295|0.5|0.25";
    let times = "2023-11-14T22:13:20.123Z|1969-12-31T23:59:59.999Z|2023-11-14T22:13:20.123|\
                 2023-11-14|22:13:20.123";
    let id = "00000000000000000000000000000005";
    let full = |key: &str, n| {
        let items = format!(
            "[{{name: a, prices: [1, {n}], note: }}, {{name: b, prices: [1, {n}], note: c}}]"
        );
        let best = format!("{{name: d, prices: [1, {n}], note: }}");
        format!("{key}|true|{n}|{common}|x|0102|{id}|{times}|{items}|{best}|[[1],[]]")
    };
    let empty = format!("de|1|true|1|{common}||0102|{id}|{times}|[]||[[1],[]]");
    // In the order of the text: a `|` is behind all letters.
    assert_eq!(read(&c).await?, [empty, full("de|2", 2), full("d|1", 3)]);

    // One row per key, also after the index was built from the table.
    let schema = load(&c).await?.metadata().current_schema().clone();
    let names: Vec<_> = schema
        .identifier_field_ids()
        .map(|id| schema.name_by_field_id(id).unwrap())
        .collect();
    assert_eq!(names.len(), 2, "{names:?}");
    let next = [
        row(key("de", 1), None),
        row(key("de", 2), Some(everything(4))),
    ];
    assert_eq!(w.write(1, 2, &next).await?, Written::Applied);
    assert_eq!(read(&c).await?, [full("de|2", 4), full("d|1", 3)]);
    let mut w = open(&sink, &self::task(), 2).await?;
    let next = [row(key("d", 1), Some(everything(5)))];
    assert_eq!(w.write(2, 3, &next).await?, Written::Applied);
    assert_eq!(read(&c).await?, [full("de|2", 4), full("d|1", 5)]);
    Ok(())
}

#[derive(Json, Row, Serialize, Deserialize)]
struct Old {
    cents: i64,
    last: OldItem,
}

#[derive(Row, Serialize, Deserialize)]
struct OldItem {
    name: String,
}

#[derive(Json, Row, Serialize, Deserialize)]
struct New {
    tags: Vec<String>,
    cents: i64,
    last: NewItem,
    vip: bool,
}

#[derive(Row, Serialize, Deserialize)]
struct NewItem {
    color: Option<String>,
    name: String,
}

fn old(cents: i64) -> Old {
    let last = OldItem { name: "o".into() };
    Old { cents, last }
}

fn new(cents: i64) -> New {
    New {
        tags: vec!["t".into()],
        cents,
        last: NewItem {
            color: Some("red".into()),
            name: "n".into(),
        },
        vip: true,
    }
}

/// Two versions of a program run at the same time, and then the old one comes back.
#[tokio::test(start_paused = true)]
async fn new_fields_are_added_to_the_table() -> Result<()> {
    let c = Arc::new(MemoryCatalog::default());
    let before = lake(&c).table::<String, Old>(NAME);
    let after = lake(&c).table::<String, New>(NAME);
    let (one, two) = (task(), TestTask::new("app", "t", other()));
    let k = |k: &str| k.to_string();
    let mut a = open(&before, &one, 0).await?;
    let first = [row(k("a"), Some(old(1))), row(k("b"), Some(old(2)))];
    assert_eq!(a.write(0, 1, &first).await?, Written::Applied);
    let id = load(&c).await?.metadata().current_schema_id();

    let mut b = open(&after, &two, 0).await?;
    assert_ne!(load(&c).await?.metadata().current_schema_id(), id);
    let second = [row(k("c"), Some(new(3)))];
    assert_eq!(b.write(0, 1, &second).await?, Written::Applied);
    let new_row = |key: &str, cents| format!("{key}|{cents}|{{name: n, color: red}}|[t]|true");
    let old_row = |key: &str, cents| format!("{key}|{cents}|{{name: o, color: }}||");
    let expected = [old_row("a", 1), old_row("b", 2), new_row("c", 3)];
    assert_eq!(read_files(&c).await?, expected);

    // What the old version has in its hands was made for the old columns. After that, it leaves the new ones empty.
    let next = [row(k("a"), Some(old(4)))];
    assert_eq!(a.write(1, 2, &next).await?, Written::Stale);
    assert_eq!(a.position().await?, 1);
    assert_eq!(a.write(1, 2, &next).await?, Written::Applied);
    let expected = [old_row("a", 4), old_row("b", 2), new_row("c", 3)];
    assert_eq!(read_files(&c).await?, expected);

    // The new version takes over, and merges files from before.
    let mut a = open(&after, &one, 2).await?;
    for n in 3..12 {
        let next = [row(k("a"), Some(new(n as i64)))];
        assert_eq!(a.write(n - 1, n, &next).await?, Written::Applied);
    }
    let expected = [new_row("a", 11), old_row("b", 2), new_row("c", 3)];
    assert_eq!(read_files(&c).await?, expected);
    assert_eq!(load(&c).await?.metadata().schemas_iter().count(), 2);
    Ok(())
}

fn other() -> TaskId {
    TaskId {
        sub: "input".into(),
        partition: 1,
    }
}

/// Somebody renames a column that we do not write any more. Its values are still there after our files are merged.
#[tokio::test(start_paused = true)]
async fn merging_finds_columns_by_their_id() -> Result<()> {
    let c = Arc::new(MemoryCatalog::default());
    let task = task();
    let k = |k: &str| k.to_string();
    let mut w = open(&lake(&c).table::<String, New>(NAME), &task, 0).await?;
    let first = [row(k("a"), Some(new(1))), row(k("b"), Some(new(2)))];
    assert_eq!(w.write(0, 1, &first).await?, Written::Applied);

    let table = load(&c).await?;
    let schema = table.metadata().current_schema();
    let fields = schema.as_struct().fields().iter().map(|f| {
        let mut f = (**f).clone();
        if f.name == "vip" {
            f.name = "important".into();
        }
        Arc::new(f)
    });
    let schema = Schema::builder()
        .with_schema_id(1)
        .with_fields(fields)
        .with_identifier_field_ids(schema.identifier_field_ids())
        .build()?;
    let updates = vec![
        TableUpdate::AddSchema { schema },
        TableUpdate::SetCurrentSchema { schema_id: -1 },
    ];
    c.commit(table.identifier(), vec![], updates).await?;

    let mut w = open(&lake(&c).table::<String, Old>(NAME), &task, 1).await?;
    for n in 2..12 {
        let next = [row(k("a"), Some(old(n as i64)))];
        assert_eq!(w.write(n - 1, n, &next).await?, Written::Applied);
    }
    let files = load(&c).await?.scan().build()?.plan_files().await?;
    let files: Vec<_> = files.try_collect().await?;
    assert!(files.len() < 5, "{} files", files.len());
    let b = "b|[t]|2|{color: red, name: n}|true";
    assert_eq!(read(&c).await?, ["a||11|{color: , name: o}|", b]);
    Ok(())
}

#[tokio::test]
async fn columns_that_cannot_work_are_refused() -> Result<()> {
    #[derive(Json, Row, Serialize, Deserialize)]
    struct Customer {
        customer: String,
    }
    #[derive(Key, Row)]
    struct Partial {
        a: String,
        #[row(skip)]
        b: String,
    }
    let c = Arc::new(MemoryCatalog::default());
    let l = lake(&c);
    fn refused<S: ExactlyOnceSink>(sink: S, why: &str) {
        let error = sink.validate_binding("app", "t", true).unwrap_err();
        assert!(format!("{error:#}").contains(why), "{error:#}");
    }
    let named = l.table::<String, Customer>(NAME).key("customer");
    refused(named, "two columns are called \"customer\"");
    refused(
        l.table::<String, Customer>(NAME).value("x"),
        "its fields are the names of the columns",
    );
    refused(
        l.table::<Partial, i64>(NAME),
        "all fields of the key have to be columns",
    );
    refused(l.table::<String, i64>(""), "is not `namespace.table`");

    // A table that somebody else has made.
    let own = [
        ("_task", PrimitiveType::Int),
        ("_checkpoint", PrimitiveType::Long),
        ("_row", PrimitiveType::Long),
        ("_timestamp", PrimitiveType::Timestamptz),
    ];
    for (extra, why) in [
        (vec![], "no column \"key\""),
        (
            vec![("key", PrimitiveType::Long, true)],
            "\"key\" is a long, and a string does not fit",
        ),
        (
            vec![
                ("key", PrimitiveType::String, true),
                ("vip", PrimitiveType::Boolean, true),
            ],
            "\"vip\" is required, but we have no value for it",
        ),
        (
            vec![
                ("key", PrimitiveType::String, true),
                ("note", PrimitiveType::String, true),
            ],
            "\"note\" is required, but there may be no value for it",
        ),
    ] {
        let c = Arc::new(MemoryCatalog::default());
        let own = own.iter().map(|(n, t)| (*n, t.clone(), true));
        let fields = (1..)
            .zip(own.chain(extra))
            .map(|(id, (name, t, required))| {
                Arc::new(NestedField::new(id, name, Type::Primitive(t), required))
            });
        let schema = Schema::builder().with_fields(fields).build()?;
        let name = TableIdent::from_strs(NAME.split('.'))?;
        c.create(&name, schema, FormatVersion::V3).await?;
        #[derive(Row)]
        struct Note {
            note: Option<String>,
        }
        let sink = lake(&c)
            .table::<String, i64>(NAME)
            .row(|_| Note { note: None });
        let mut w: IcebergWriter<String, i64> = sink.open(task().owner().await?).await?;
        let error = format!("{:#}", w.position().await.unwrap_err());
        assert!(error.contains(why), "{error}");
    }
    Ok(())
}

/// Another program reads what we write, also after new columns and deletions.
#[cfg(feature = "containers")]
#[tokio::test]
async fn duckdb_reads_nested_and_new_columns() -> Result<()> {
    let now = SystemTime::UNIX_EPOCH.elapsed()?.as_millis();
    let lake = Iceberg::new("http://127.0.0.1:18181/catalog", "dev").freshness(Duration::ZERO);
    let k = |k: &str| k.to_string();
    let (all, changed) = (format!("test.all_{now}"), format!("test.new_{now}"));

    let mut w = open(&lake.table::<String, Everything>(&all), &task(), 0).await?;
    let rows = [
        row(k("a"), Some(everything(1))),
        row(k("b"), Some(everything(2))),
    ];
    assert_eq!(w.write(0, 1, &rows).await?, Written::Applied);
    let rows = [row(k("a"), Some(everything(3)))];
    assert_eq!(w.write(1, 2, &rows).await?, Written::Applied);

    let mut w = open(&lake.table::<String, Old>(&changed), &task(), 0).await?;
    let rows = [row(k("a"), Some(old(1))), row(k("b"), Some(old(2)))];
    assert_eq!(w.write(0, 1, &rows).await?, Written::Applied);
    drop(w);
    let mut w = open(&lake.table::<String, New>(&changed), &task(), 1).await?;
    let rows = [row(k("a"), Some(new(3)))];
    assert_eq!(w.write(1, 2, &rows).await?, Written::Applied);

    let script = r#"
import duckdb, sys, uuid
db = duckdb.connect()
db.execute('INSTALL iceberg; LOAD iceberg; INSTALL httpfs; LOAD httpfs')
db.execute("ATTACH 'dev' AS lake (TYPE iceberg, ENDPOINT 'http://127.0.0.1:18181/catalog', AUTHORIZATION_TYPE 'none')")
q = lambda sql: db.sql(sql).fetchall()
t = sys.argv[1]
assert q(f'SELECT key, small, long, raw, "any" FROM lake.{t} ORDER BY key') == [
    ('a', 3, 4294967295, b'\x01\x02', '[[1],[]]'), ('b', 2, 4294967295, b'\x01\x02', '[[1],[]]')]
assert q(f"SELECT id, epoch_ms(\"at\"), epoch_ms(\"system\"), \"day\"::text, \"time\"::text FROM lake.{t} WHERE key = 'b'") == [
    (uuid.UUID(int=5), 1700000000123, -1, '2023-11-14', '22:13:20.123')]
assert q(f"SELECT i.name, i.prices, i.note FROM (SELECT unnest(items) i FROM lake.{t} WHERE key = 'a') ORDER BY 1") == [
    ('a', [1, 3], None), ('b', [1, 3], 'c')]
assert q(f"SELECT best.name FROM lake.{t} WHERE key = 'b'") == [('d',)]
assert q(f'SELECT key, cents, last.name, last.color, tags, vip FROM lake.{sys.argv[2]} ORDER BY key') == [
    ('a', 3, 'n', 'red', ['t'], True), ('b', 2, 'o', None, None, None)]
"#;
    let run = [
        "run",
        "--no-project",
        "--with",
        "duckdb==2.0.1",
        "python",
        "-c",
        script,
        &all,
        &changed,
    ];
    let status = std::process::Command::new("uv").args(run).status()?;
    assert!(status.success());
    Ok(())
}

#[tokio::test]
async fn a_window_is_part_of_the_key() -> Result<()> {
    let c = Arc::new(MemoryCatalog::default());
    let sink = lake(&c).table::<Windowed<String>, i64>(NAME).key("page");
    let task = task();
    let mut w = open(&sink, &task, 0).await?;
    let key = |page: &str, minute: i64| {
        let time = |minute| Timestamp::from_millis(minute * 60_000);
        Windowed::new(page, time(minute), time(minute + 1))
    };
    let first = [
        row(key("/", 0), Some(1)),
        row(key("/", 1), Some(2)),
        row(key("/a", 0), Some(3)),
    ];
    assert_eq!(w.write(0, 1, &first).await?, Written::Applied);
    let next = [row(key("/", 1), Some(5)), row(key("/a", 0), None)];
    assert_eq!(w.write(1, 2, &next).await?, Written::Applied);
    let times = [
        "1970-01-01T00:00:00Z",
        "1970-01-01T00:01:00Z",
        "1970-01-01T00:02:00Z",
    ];
    let row = |page: &str, i: usize, n: i64| format!("{page}|{}|{}|{n}", times[i], times[i + 1]);
    assert_eq!(read_files(&c).await?, [row("/", 0, 1), row("/", 1, 5)]);
    Ok(())
}
