//! Postgres destinations with one transaction for data and progress (O-21).
//!
//! The connector uses the types of its stream or table. Postgres stores the bytes of their kstreams
//! encoding, alongside the Kafka record time in milliseconds. Use a separate table per destination.
//! Connections use `NoTls`: use a local server or a trusted transport. `sslmode=require` is not supported.

use std::collections::BTreeMap;
use std::marker::PhantomData;
use std::sync::Arc;

use anyhow::{Context, ensure};
use deadpool_postgres::{Manager, Pool, Runtime};
use kstreams::bytes::BytesMut;
use kstreams::{
    ExactlyOnceSink, Key, Result, SinkRecord, SinkTask, SinkWriter, TaskId, Value, Written,
};
use tokio_postgres::NoTls;

const PROGRESS: &str = "kstreams_progress";

/// Connections to a database. Construction does not open a connection until `table` or `stream` is called.
#[derive(Clone)]
pub struct Postgres {
    pool: Pool,
    application: String,
}

impl Postgres {
    pub fn new(url: &str, application: impl Into<String>) -> Result<Self> {
        let manager = Manager::new(url.parse()?, NoTls);
        let pool = Pool::builder(manager)
            .runtime(Runtime::Tokio1)
            .max_size(32)
            .build()?;
        Ok(Self {
            pool,
            application: application.into(),
        })
    }

    pub async fn table<K: Key, V: Value>(&self, name: &str) -> Result<PostgresSink<K, V>> {
        self.sink(name, true).await
    }

    pub async fn stream<K: Key, V: Value>(&self, name: &str) -> Result<PostgresSink<K, V>> {
        self.sink(name, false).await
    }

    async fn sink<K: Key, V: Value>(&self, name: &str, table: bool) -> Result<PostgresSink<K, V>> {
        let relation = relation(name)?;
        let mut client = self.pool.get().await?;
        let tx = client.transaction().await?;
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
        let columns = if table {
            "key bytea PRIMARY KEY, value bytea NOT NULL, event_time bigint NOT NULL"
        } else {
            "writer int NOT NULL, checkpoint bigint NOT NULL, ordinal bigint NOT NULL,
             key bytea NOT NULL, value bytea NOT NULL, event_time bigint NOT NULL,
             PRIMARY KEY (writer, checkpoint, ordinal)"
        };
        tx.batch_execute(&format!(
            "CREATE TABLE IF NOT EXISTS {relation} ({columns})"
        ))
        .await?;
        tx.commit().await?;
        let append = format!(
            "INSERT INTO {relation} (writer, checkpoint, ordinal, key, value, event_time)
             SELECT $1, $2, ordinal, key, value, event_time
             FROM UNNEST($3::bytea[], $4::bytea[], $5::bigint[]) WITH ORDINALITY AS r(key, value, event_time, ordinal)"
        );
        let upsert = format!(
            "INSERT INTO {relation} (key, value, event_time)
             SELECT key, value, event_time FROM UNNEST($1::bytea[], $2::bytea[], $3::bigint[]) AS r(key, value, event_time)
             ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, event_time = EXCLUDED.event_time"
        );
        let delete = format!("DELETE FROM {relation} WHERE key = ANY($1::bytea[])");
        Ok(PostgresSink {
            target: Arc::new(Target {
                db: self.clone(),
                name: name.into(),
                table,
                append,
                upsert,
                delete,
            }),
            types: PhantomData,
        })
    }
}

/// A typed destination, created by [`Postgres::table`] or [`Postgres::stream`].
pub struct PostgresSink<K, V> {
    target: Arc<Target>,
    types: PhantomData<fn() -> (K, V)>,
}

/// Writes what one task sends.
pub struct PostgresWriter<K, V> {
    target: Arc<Target>,
    task: TaskId,
    types: PhantomData<fn() -> (K, V)>,
}

struct Target {
    db: Postgres,
    name: String,
    table: bool,
    append: String,
    upsert: String,
    delete: String,
}

impl<K: Key, V: Value> ExactlyOnceSink for PostgresSink<K, V> {
    type Item = SinkRecord<K, V>;
    type Writer = PostgresWriter<K, V>;

    async fn open(&self, task: SinkTask) -> Result<Self::Writer> {
        Ok(PostgresWriter {
            target: self.target.clone(),
            task: task.id,
            types: PhantomData,
        })
    }

    fn validate_binding(&self, application: &str, name: &str, table: bool) -> Result<()> {
        let Target {
            db,
            name: destination,
            table: is_table,
            ..
        } = &*self.target;
        ensure!(
            application == db.application,
            "the Postgres application must be {application:?}"
        );
        ensure!(
            name == destination,
            "the Postgres destination is {destination:?}"
        );
        ensure!(
            table == *is_table,
            "bind a Postgres table to a table, or a Postgres stream to a stream"
        );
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
        let (mut keys, mut values, mut times, mut deletes) =
            (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        let mut encoded = BytesMut::new();
        if target.table {
            // Direct users of the contract may supply more than one change of a key.
            let mut rows = BTreeMap::new();
            for row in items {
                row.key.write(&mut encoded);
                rows.insert(encoded.split().freeze(), row);
            }
            for (key, row) in rows {
                if let Some(value) = &row.value {
                    value.write(&mut encoded);
                    keys.push(key);
                    values.push(encoded.split().freeze());
                    times.push(row.timestamp.as_millis());
                } else {
                    deletes.push(key);
                }
            }
            if !deletes.is_empty() {
                let deleted: Vec<&[u8]> = deletes.iter().map(|b| &b[..]).collect();
                let sql = tx.prepare_cached(&target.delete).await?;
                tx.execute(&sql, &[&deleted]).await?;
            }
        } else {
            for row in items {
                row.key.write(&mut encoded);
                keys.push(encoded.split().freeze());
                row.value
                    .as_ref()
                    .context("an append row has no value")?
                    .write(&mut encoded);
                values.push(encoded.split().freeze());
                times.push(row.timestamp.as_millis());
            }
        }
        if !keys.is_empty() {
            let keys: Vec<&[u8]> = keys.iter().map(|b| &b[..]).collect();
            let values: Vec<&[u8]> = values.iter().map(|b| &b[..]).collect();
            if target.table {
                let sql = tx.prepare_cached(&target.upsert).await?;
                tx.execute(&sql, &[&keys, &values, &times]).await?;
            } else {
                let sql = tx.prepare_cached(&target.append).await?;
                let writer: i32 = matched.get(0);
                tx.execute(&sql, &[&writer, &to, &keys, &values, &times])
                    .await?;
            }
        }
        tx.commit().await?;
        Ok(Written::Applied)
    }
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
