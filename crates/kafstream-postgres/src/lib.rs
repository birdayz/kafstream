//! Postgres destinations with one transaction for data and progress (O-21).
//!
//! Keys and values are written as columns. The compiler checks that Postgres can store each field, and opening
//! a destination checks that it fits the column of the table. Use a separate table per destination.
//! Connections are encrypted if the server can do it, see [`Postgres::new`].
//!
//! ```no_run
//! use kafstream::{Json, Row, Topic, Topology};
//! use kafstream_postgres::Postgres;
//! use serde::{Deserialize, Serialize};
//!
//! #[derive(Json, Row, Serialize, Deserialize, Default)]
//! struct Total {
//!     amount_cents: i64,
//!     last_item: Option<String>,
//! }
//!
//! # async fn run() -> kafstream::Result<()> {
//! let db = Postgres::new("postgres://localhost/shop", "shop")?;
//! let t = Topology::new("shop");
//! let paid = t.stream(Topic::<String, i64>::new("paid"));
//! let totals = paid.aggregate("totals", |t: &mut Total, cents| t.amount_cents += cents);
//! // Columns: customer, amount_cents, last_item, event_time.
//! totals.to_sink("totals", db.table("totals").key("customer").await?);
//! # Ok(())
//! # }
//! ```
//!
//! Postgres has no unsigned numbers. So this does not compile, and `#[row(as = "i64")]` would help:
//!
//! ```compile_fail,E0277
//! #[derive(kafstream::Json, kafstream::Row, serde::Serialize, serde::Deserialize)]
//! struct Total {
//!     orders: u64,
//! }
//!
//! # async fn run(db: kafstream_postgres::Postgres) -> kafstream::Result<()> {
//! let sink: kafstream_postgres::PostgresSink<String, Total> = db.table("totals").await?;
//! # Ok(())
//! # }
//! ```

mod columns;
mod table;

use std::collections::BTreeMap;
use std::sync::Arc;

use anyhow::{Context, ensure};
use deadpool_postgres::{Manager, Pool, Runtime};
use futures::future::BoxFuture;
use kafstream::bytes::BytesMut;
use kafstream::opentelemetry::KeyValue;
use kafstream::{
    ExactlyOnceSink, Key, Result, SinkRecord, SinkTask, SinkWriter, TaskId, Tls, Value, Written,
};
use opentelemetry_semantic_conventions::attribute::{DB_COLLECTION_NAME, DB_SYSTEM_NAME};
use tokio_postgres::NoTls;
use tokio_postgres::config::SslMode;
use tokio_postgres_rustls::MakeRustlsConnect;

pub use columns::Pg;
/// Like that of `tokio_postgres`, with a cache for statements.
pub use deadpool_postgres::Transaction;
pub use table::Destination;
/// The version that this crate uses. Its features add types, such as `with-uuid-1`.
pub use tokio_postgres;

use table::Table;

const PROGRESS: &str = "kstreams_progress";

/// Connections to a database. Construction does not open a connection.
#[derive(Clone)]
pub struct Postgres {
    pool: Pool,
    application: String,
}

impl Postgres {
    /// Encrypts the connections if the server can do it, and always with `sslmode=require` in the URL. The
    /// certificate must be from somebody whom the operating system trusts, and for the host in the URL. So
    /// `require` is as strict as `verify-full`. For another authority, see [`with_tls`](Self::with_tls), and
    /// `sslmode=disable` never encrypts.
    pub fn new(url: &str, application: impl Into<String>) -> Result<Self> {
        let config = config(url)?;
        let manager = match config.get_ssl_mode() {
            SslMode::Disable => Manager::new(config, NoTls),
            _ => {
                let tls = Tls::system().context("use `with_tls` or sslmode=disable");
                Manager::new(config, encrypted(&tls?))
            }
        };
        Self::connect(manager, application.into())
    }

    /// Always encrypted, with your own choice of whom to trust.
    pub fn with_tls(url: &str, application: impl Into<String>, tls: &Tls) -> Result<Self> {
        let mut config = config(url)?;
        config.ssl_mode(SslMode::Require);
        Self::connect(Manager::new(config, encrypted(tls)), application.into())
    }

    fn connect(manager: Manager, application: String) -> Result<Self> {
        let pool = Pool::builder(manager)
            .runtime(Runtime::Tokio1)
            .max_size(32)
            .build()?;
        Ok(Self { pool, application })
    }

    /// One row per key, with the newest value. `await` it to open it.
    ///
    /// A table that does not exist is created. One that exists is only checked, never changed.
    pub fn table<K: Key, V: Value>(&self, name: &str) -> Destination<K, V> {
        Destination::new(self.clone(), name, true)
    }

    /// One row per record. `await` it to open it.
    ///
    /// A table that does not exist is created. One that exists is only checked, never changed.
    pub fn stream<K: Key, V: Value>(&self, name: &str) -> Destination<K, V> {
        Destination::new(self.clone(), name, false)
    }

    /// Writes with your own SQL, in the transaction that also saves the progress. So what it does in the
    /// database happens exactly once.
    ///
    /// A table gives the newest value of each key, and `None` if the key was deleted. A stream gives all of its
    /// records. The function may be called again for records whose transaction did not commit. So it must not do
    /// anything outside of the transaction, and not end it. The records of one key always come from the same
    /// task, but several tasks write at the same time.
    ///
    /// `name` stands for the progress in the database. It must be the same as in `to_sink`.
    ///
    /// ```no_run
    /// # async fn run(t: &kafstream::Topology, db: kafstream_postgres::Postgres) -> kafstream::Result<()> {
    /// # let paid = t.stream(kafstream::Topic::<String, i64>::new("paid"));
    /// let sink = db.with("balance", |tx, records| Box::pin(async move {
    ///     for r in records {
    ///         let sql = "UPDATE accounts SET balance = balance + $2 WHERE id = $1";
    ///         tx.execute(sql, &[&r.key, &r.value]).await?;
    ///     }
    ///     Ok(())
    /// })).await?;
    /// paid.to_sink("balance", sink);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn with<K: Key, V: Value, F>(
        &self,
        name: &str,
        write: F,
    ) -> Result<PostgresSink<K, V>>
    where
        F: for<'a> Fn(&'a Transaction<'a>, &'a [SinkRecord<K, V>]) -> BoxFuture<'a, Result<()>>
            + Send
            + Sync
            + 'static,
    {
        relation(name)?;
        let mut client = self.pool.get().await?;
        let tx = client.transaction().await?;
        create_progress(&tx).await?;
        tx.commit().await?;
        Ok(PostgresSink::new(self, name, Write::With(Box::new(write))))
    }
}

/// The client only knows `require`, which is as strict for us.
fn config(url: &str) -> Result<tokio_postgres::Config> {
    let url = url.replace("sslmode=verify-full", "sslmode=require");
    Ok(url
        .replace("sslmode=verify-ca", "sslmode=require")
        .parse()?)
}

fn encrypted(tls: &Tls) -> MakeRustlsConnect {
    let mut config = (**tls.config()).clone();
    // Needed for `sslnegotiation=direct`.
    config.alpn_protocols = vec![b"postgresql".to_vec()];
    MakeRustlsConnect::new(config)
}

async fn create_progress(tx: &Transaction<'_>) -> Result<()> {
    // CREATE IF NOT EXISTS is not sufficient with two simultaneous catalog inserts.
    tx.query_one("SELECT pg_advisory_xact_lock(1535547973, 773498)", &[])
        .await?;
    tx.batch_execute(&format!(
        "CREATE TABLE IF NOT EXISTS {PROGRESS} (
            application text NOT NULL, destination text NOT NULL, task text NOT NULL,
            partition int NOT NULL, checkpoint bigint NOT NULL,
            writer int GENERATED ALWAYS AS IDENTITY (NO CYCLE) UNIQUE,
            PRIMARY KEY (application, destination, task, partition)
        );"
    ))
    .await?;
    Ok(())
}

/// An open destination, for `to_sink`.
pub struct PostgresSink<K, V> {
    target: Arc<Target<K, V>>,
}

/// Writes what one task sends.
pub struct PostgresWriter<K, V> {
    target: Arc<Target<K, V>>,
    task: TaskId,
}

struct Target<K, V> {
    db: Postgres,
    name: String,
    write: Write<K, V>,
}

type With<K, V> = dyn for<'a> Fn(&'a Transaction<'a>, &'a [SinkRecord<K, V>]) -> BoxFuture<'a, Result<()>>
    + Send
    + Sync;

enum Write<K, V> {
    Table(Table<K, V>),
    With(Box<With<K, V>>),
}

impl<K, V> PostgresSink<K, V> {
    fn new(db: &Postgres, name: &str, write: Write<K, V>) -> Self {
        Self {
            target: Arc::new(Target {
                db: db.clone(),
                name: name.into(),
                write,
            }),
        }
    }
}

impl<K: Key, V: Value> ExactlyOnceSink for PostgresSink<K, V> {
    type Item = SinkRecord<K, V>;
    type Writer = PostgresWriter<K, V>;

    async fn open(&self, task: SinkTask) -> Result<Self::Writer> {
        Ok(PostgresWriter {
            target: self.target.clone(),
            task: task.id,
        })
    }

    fn attributes(&self) -> Vec<KeyValue> {
        let mut all = vec![KeyValue::new(DB_SYSTEM_NAME, "postgresql")];
        if let Write::Table(_) = self.target.write {
            all.push(KeyValue::new(DB_COLLECTION_NAME, self.target.name.clone()));
        }
        all
    }

    fn validate_binding(&self, application: &str, name: &str, table: bool) -> Result<()> {
        let Target {
            db,
            name: destination,
            write,
        } = &*self.target;
        ensure!(
            application == db.application,
            "the Postgres application must be {application:?}"
        );
        ensure!(
            name == destination,
            "the Postgres destination is {destination:?}"
        );
        if let Write::Table(t) = write {
            ensure!(
                table == t.upsert,
                "bind a Postgres table to a table, or a Postgres stream to a stream"
            );
        }
        Ok(())
    }
}

impl<K: Key, V: Value> SinkWriter for PostgresWriter<K, V> {
    type Item = SinkRecord<K, V>;

    async fn position(&mut self) -> Result<u64> {
        let (to, task) = (&*self.target, &self.task);
        let client = to.db.pool.get().await?;
        let row = client.query_opt(&format!(
            "SELECT checkpoint FROM {PROGRESS} WHERE application=$1 AND destination=$2 AND task=$3 AND partition=$4"
        ), &[&to.db.application, &to.name, &task.sub, &task.partition]).await?;
        Ok(row.map_or(0, |row| row.get::<_, i64>(0)).try_into()?)
    }

    async fn write(&mut self, from: u64, to: u64, items: &[Self::Item]) -> Result<Written> {
        let (target, task) = (&*self.target, &self.task);
        ensure!(from < to, "sink checkpoint must advance: {from} -> {to}");
        let from: i64 = from
            .try_into()
            .context("sink checkpoint does not fit in bigint")?;
        let to: i64 = to
            .try_into()
            .context("sink checkpoint does not fit in bigint")?;
        // Nobody waits for this work: there is no connection or transaction yet.
        let batch = match &target.write {
            Write::Table(table) => Some((table, table.batch(items)?)),
            Write::With(_) => None,
        };
        let mut client = target.db.pool.get().await?;
        let tx = client.transaction().await?;
        let args: &[&(dyn tokio_postgres::types::ToSql + Sync)] = &[
            &target.db.application,
            &target.name,
            &task.sub,
            &task.partition,
        ];
        if from == 0 {
            tx.execute(
                &format!(
                    "INSERT INTO {PROGRESS} (application, destination, task, partition, checkpoint)
                     VALUES ($1, $2, $3, $4, 0) ON CONFLICT (application, destination, task, partition) DO NOTHING"
                ),
                args,
            )
            .await?;
        }
        let matched = tx.query_opt(&format!(
            "UPDATE {PROGRESS} SET checkpoint=$6 WHERE application=$1 AND destination=$2 AND task=$3 AND partition=$4 AND checkpoint=$5 RETURNING writer"
        ), &[args[0], args[1], args[2], args[3], &from, &to]).await?;
        let Some(matched) = matched else {
            tx.rollback().await?;
            return Ok(Written::Stale);
        };
        match (&target.write, batch) {
            (Write::With(write), _) => write(&tx, items).await?,
            (Write::Table(_), Some((table, batch))) => {
                table.write(&tx, matched.get(0), to, &batch).await?;
            }
            (Write::Table(_), None) => unreachable!("made above"),
        }
        tx.commit().await?;
        Ok(Written::Applied)
    }
}

/// The newest item of each key. Direct users of the contract may supply more than one change of a key.
fn newest<K: Key, V>(items: &[SinkRecord<K, V>]) -> impl Iterator<Item = &SinkRecord<K, V>> {
    let mut encoded = BytesMut::new();
    let mut rows = BTreeMap::new();
    for row in items {
        row.key.write(&mut encoded);
        rows.insert(encoded.split().freeze(), row);
    }
    rows.into_values()
}

fn relation(name: &str) -> Result<String> {
    ensure!(
        !name.is_empty()
            && name.len() <= 63
            && name != PROGRESS
            && name
                .bytes()
                .enumerate()
                .all(|(i, b)| b.is_ascii_lowercase() || b == b'_' || i != 0 && b.is_ascii_digit()),
        "invalid Postgres destination name {name:?}: use a lowercase identifier up to 63 bytes"
    );
    Ok(format!("\"{name}\""))
}
