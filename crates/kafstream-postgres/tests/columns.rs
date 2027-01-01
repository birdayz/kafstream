//! Which columns a value has, and which tables fit (O-28, O-34, O-35, O-36).

use chrono::{DateTime, Utc};
use kafstream::testing::TestTask;
use kafstream::{
    ExactlyOnceSink, Json, Key, Result, Row, SinkRecord, SinkWriter, TaskId, Timestamp, Windowed,
    Written,
};
use kafstream_postgres::{Postgres, PostgresSink};
use postgres_types::ToSql;
use serde::{Deserialize, Serialize};
use testcontainers_modules::postgres::Postgres as Image;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::{ContainerAsync, ImageExt};
use tokio_postgres::{Client, NoTls};

#[derive(Key, Row, Clone)]
struct Place {
    country: String,
    #[row(name = "no")]
    shop: i64,
}

#[derive(Debug, Clone, Copy, ToSql, Serialize, Deserialize)]
#[postgres(name = "order_state")]
enum State {
    #[postgres(name = "open")]
    Open,
    #[postgres(name = "paid")]
    Paid,
}

#[derive(Json, Row, Clone, Serialize, Deserialize)]
struct Total {
    amount_cents: i64,
    #[row(as = "i64")]
    orders: u64,
    share: f64,
    updated_at: DateTime<Utc>,
    note: Option<String>,
    state: State,
    #[row(json)]
    items: Vec<String>,
    #[row(json)]
    last: Option<Vec<u32>>,
    #[row(skip)]
    internal: u32,
    r#type: bool,
}

fn total(cents: i64, note: Option<&str>) -> Total {
    Total {
        amount_cents: cents,
        orders: 3,
        share: 0.25,
        updated_at: DateTime::from_timestamp_millis(1_700_000_000_123).unwrap(),
        note: note.map(str::to_string),
        state: State::Paid,
        items: vec!["a \"b\"".into(), "c".into()],
        last: note.map(|_| vec![1]),
        internal: 7,
        r#type: true,
    }
}

fn row<K, V>(key: K, value: Option<V>, at: i64) -> SinkRecord<K, V> {
    let timestamp = Timestamp::from_millis(at);
    SinkRecord {
        key,
        value,
        timestamp,
    }
}

async fn start() -> Result<(ContainerAsync<Image>, Postgres, Client)> {
    let pg = Image::default().with_tag("17-alpine").start().await?;
    let port = pg.get_host_port_ipv4(5432).await?;
    let url = format!("postgres://postgres:postgres@127.0.0.1:{port}/postgres");
    let (client, connection) = tokio_postgres::connect(&url, NoTls).await?;
    tokio::spawn(connection);
    Ok((pg, Postgres::new(&url, "test")?, client))
}

async fn writer<S: ExactlyOnceSink>(sink: &S, name: &str) -> Result<S::Writer> {
    let id = TaskId {
        sub: "input".into(),
        partition: 0,
    };
    sink.open(TestTask::new("test", name, id).owner().await?)
        .await
}

/// The rows as text.
async fn rows(client: &Client, sql: &str) -> Result<Vec<String>> {
    let sql = format!("SELECT r::text FROM ({sql}) r");
    let rows = client.query(&sql, &[]).await?;
    Ok(rows.iter().map(|r| r.get(0)).collect())
}

fn refused<K, V>(sink: Result<PostgresSink<K, V>>, why: &str) {
    let error = format!("{:#}", sink.err().expect("refused"));
    assert!(error.contains(why), "{error}");
}

#[tokio::test]
async fn a_new_table_has_a_column_for_each_field() -> Result<()> {
    let (_pg, db, client) = start().await?;
    let open = || db.table::<Place, Total>("totals");
    // The driver cannot know what the enum is called.
    refused(open().await, "no usual column type for \"state\"");
    client
        .batch_execute("CREATE TYPE order_state AS ENUM ('open', 'paid'); SET timezone = 'UTC'")
        .await?;
    let sink = open().column_type("state", "order_state").await?;
    let columns = rows(
        &client,
        "SELECT attname, format_type(atttypid, atttypmod), attnotnull FROM pg_attribute
         WHERE attrelid = 'totals'::regclass AND attnum > 0 ORDER BY attnum",
    );
    assert_eq!(
        columns.await?,
        [
            "(country,text,t)",
            "(no,bigint,t)",
            "(amount_cents,bigint,f)",
            "(orders,bigint,f)",
            "(share,\"double precision\",f)",
            "(updated_at,\"timestamp with time zone\",f)",
            "(note,text,f)",
            "(state,order_state,f)",
            "(items,jsonb,f)",
            "(last,jsonb,f)",
            "(type,boolean,f)",
            "(event_time,\"timestamp with time zone\",t)",
        ]
    );

    let mut to = writer(&sink, "totals").await?;
    let key = |country: &str, shop| Place {
        country: country.into(),
        shop,
    };
    let first = [
        row(key("de", 1), Some(total(5, None)), 1000),
        row(key("de", 2), Some(total(6, Some("x"))), 2001),
        row(key("at", 1), Some(total(7, None)), i64::MAX),
    ];
    assert_eq!(to.write(0, 1, &first).await?, Written::Applied);
    let all = "SELECT * FROM totals ORDER BY country, no";
    let time = "\"2023-11-14 22:13:20.123+00\"";
    let items = r#""[""a \\""b\\"""", ""c""]""#;
    let at = format!("(at,1,7,3,0.25,{time},,paid,{items},,t,infinity)");
    let de1 = format!("(de,1,5,3,0.25,{time},,paid,{items},,t,\"1970-01-01 00:00:01+00\")");
    let de2 = format!("(de,2,6,3,0.25,{time},x,paid,{items},[1],t,\"1970-01-01 00:00:02.001+00\")");
    assert_eq!(rows(&client, all).await?, [at.clone(), de1, de2.clone()]);

    // Another version of the program finds the table as it is. A deletion needs the whole key.
    let sink = open().await?;
    let mut to = writer(&sink, "totals").await?;
    let next = [row(key("de", 1), None, 3000)];
    assert_eq!(to.write(1, 2, &next).await?, Written::Applied);
    assert_eq!(rows(&client, all).await?, [at, de2]);
    Ok(())
}

#[derive(Row)]
struct Summary {
    euros: f64,
    event_time: DateTime<Utc>,
}

#[tokio::test]
async fn a_table_of_the_user_is_checked_and_never_changed() -> Result<()> {
    let (_pg, db, client) = start().await?;
    let open = || {
        let row = |t: &Total| Summary {
            euros: t.amount_cents as f64 / 100.0,
            event_time: t.updated_at,
        };
        db.table::<String, Total>("mine").key("customer").row(row)
    };
    let create = async |columns: &str| {
        let sql = format!("DROP TABLE IF EXISTS mine; CREATE TABLE mine ({columns})");
        client.batch_execute(&sql).await
    };
    let good = "customer text PRIMARY KEY, euros float8, event_time timestamptz";
    for (columns, why) in [
        (
            "customer text PRIMARY KEY, event_time timestamptz",
            "ALTER TABLE \"mine\" ADD COLUMN \"euros\" float8;",
        ),
        (
            "customer text PRIMARY KEY, euros numeric, event_time timestamptz",
            "\"euros\" is a numeric, and a f64 does not fit",
        ),
        (
            "customer text, euros float8, event_time timestamptz",
            "has to be exactly (\"customer\")",
        ),
        (
            "customer text, euros float8, event_time timestamptz, UNIQUE (customer, euros)",
            "has to be exactly (\"customer\")",
        ),
        (
            "customer char(5) PRIMARY KEY, euros float8, event_time timestamptz",
            "two different keys can be equal",
        ),
        (
            "customer text PRIMARY KEY, euros float8, event_time timestamptz, vip bool NOT NULL",
            "\"vip\" needs a value",
        ),
        (
            "customer text PRIMARY KEY, euros float8 GENERATED ALWAYS AS (1) STORED, event_time timestamptz",
            "makes the values of the column \"euros\"",
        ),
    ] {
        create(columns).await?;
        refused(open().await, why);
    }

    create(&format!(
        "id bigint GENERATED ALWAYS AS IDENTITY, {good}, vip bool NOT NULL DEFAULT false, extra text"
    ))
    .await?;
    client
        .batch_execute("CREATE INDEX ON mine (euros); SET timezone = 'UTC'")
        .await?;
    let sink = open().await?;
    let mut to = writer(&sink, "mine").await?;
    let a = [row("a".to_string(), Some(total(150, None)), 1)];
    assert_eq!(to.write(0, 1, &a).await?, Written::Applied);
    client.batch_execute("UPDATE mine SET extra = 'x'").await?;
    let a = [row("a".to_string(), Some(total(250, None)), 1)];
    assert_eq!(to.write(1, 2, &a).await?, Written::Applied);
    let found = rows(
        &client,
        "SELECT customer, euros, event_time, vip, extra FROM mine",
    );
    let expected = "(a,2.5,\"2023-11-14 22:13:20.123+00\",f,x)";
    assert_eq!(found.await?, [expected]);

    // A stream does not need the columns of the sink, but then has no order.
    client
        .batch_execute("CREATE TABLE log (key text, value bigint)")
        .await?;
    let sink = db.stream::<String, i64>("log").await?;
    let mut to = writer(&sink, "log").await?;
    let two = [row("a".into(), Some(1), 1), row("a".into(), Some(2), 1)];
    assert_eq!(to.write(0, 1, &two).await?, Written::Applied);
    assert_eq!(
        rows(&client, "SELECT * FROM log ORDER BY value").await?,
        ["(a,1)", "(a,2)"]
    );
    Ok(())
}

#[derive(Json, Row, Serialize, Deserialize)]
struct Customer {
    customer: String,
    #[row(name = "checkpoint")]
    visits: i64,
}

#[derive(Key, Row)]
struct Partial {
    a: String,
    #[row(skip)]
    b: String,
}

#[tokio::test]
async fn names_and_types_that_cannot_work_are_refused() -> Result<()> {
    let (_pg, db, client) = start().await?;
    let table = || db.table::<String, Customer>("t");
    refused(
        table().key("customer").await,
        "two columns are called \"customer\"",
    );
    refused(
        table().value("x").await,
        "its fields are the names of the columns",
    );
    refused(
        table().column_type("x", "text").await,
        "there is no column \"x\"",
    );
    let stream = db.stream::<String, Customer>("t");
    refused(
        stream.await,
        "the sink uses the column \"checkpoint\" itself",
    );
    let partial = db.table::<Partial, i64>("t").await;
    refused(partial, "all fields of the key have to be columns");
    refused(
        db.table::<String, u32>("t").row(|n| Wrong { n: *n }).await,
        "no usual column type for \"n\", which is a u32",
    );
    // Nothing is left behind.
    let none = "SELECT to_regclass('t') IS NULL AS none";
    assert_eq!(rows(&client, none).await?, ["(t)"]);
    client
        .batch_execute("CREATE TABLE t (key text PRIMARY KEY, list text[])")
        .await?;
    refused(
        db.table::<String, Json1>("t").await,
        "lists and composite types are not supported",
    );
    Ok(())
}

#[derive(Row)]
struct Wrong {
    n: u32,
}

#[derive(Json, Row, Serialize, Deserialize)]
struct Json1 {
    list: Vec<String>,
}

#[tokio::test]
async fn own_sql_happens_exactly_once() -> Result<()> {
    let (_pg, db, client) = start().await?;
    client
        .batch_execute(
            "CREATE TABLE accounts (id text PRIMARY KEY, balance bigint CHECK (balance < 100));
             INSERT INTO accounts VALUES ('a', 0), ('b', 0)",
        )
        .await?;
    let sink = db.with("balance", |tx, records| {
        Box::pin(async move {
            let sql = "UPDATE accounts SET balance = balance + $2 WHERE id = $1";
            for r in records {
                tx.execute(sql, &[&r.key, &r.value]).await?;
            }
            Ok(())
        })
    });
    let sink: PostgresSink<String, i64> = sink.await?;
    let mut to = writer(&sink, "balance").await?;
    let mut old = writer(&sink, "balance").await?;
    let items = [
        row("a".to_string(), Some(5), 1),
        row("b".into(), Some(7), 1),
    ];
    assert_eq!(to.write(0, 1, &items).await?, Written::Applied);
    assert_eq!(old.write(0, 1, &items).await?, Written::Stale);
    // The second statement fails, so the first one and the progress are undone.
    let bad = [
        row("a".to_string(), Some(1), 1),
        row("b".into(), Some(93), 1),
    ];
    assert!(to.write(1, 2, &bad).await.is_err());
    assert_eq!(to.position().await?, 1);
    assert_eq!(
        rows(&client, "SELECT * FROM accounts ORDER BY id").await?,
        ["(a,5)", "(b,7)"]
    );
    Ok(())
}

#[tokio::test]
async fn a_window_is_part_of_the_key() -> Result<()> {
    let (_pg, db, client) = start().await?;
    client.batch_execute("SET timezone = 'UTC'").await?;
    let sink = db
        .table::<Windowed<String>, i64>("views")
        .key("page")
        .value("views");
    let sink = sink.await?;
    let mut to = writer(&sink, "views").await?;
    let key = |minute: i64| {
        let time = |minute| Timestamp::from_millis(minute * 60_000);
        Windowed::<String>::new("/", time(minute), time(minute + 1))
    };
    let first = [row(key(0), Some(1), 1), row(key(1), Some(2), 60_001)];
    assert_eq!(to.write(0, 1, &first).await?, Written::Applied);
    let next = [row(key(1), Some(5), 60_002), row(key(0), None, 60_002)];
    assert_eq!(to.write(1, 2, &next).await?, Written::Applied);
    let sql = "SELECT page, window_start, window_end, views FROM views";
    assert_eq!(
        rows(&client, sql).await?,
        ["(/,\"1970-01-01 00:01:00+00\",\"1970-01-01 00:02:00+00\",5)"]
    );
    Ok(())
}
