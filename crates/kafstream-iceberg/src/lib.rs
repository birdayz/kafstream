//! Writes streams and tables to Iceberg, exactly once.
//!
//! ```no_run
//! use kafstream::{Json, Row, Topic, Topology};
//! use kafstream_iceberg::Iceberg;
//! use serde::{Deserialize, Serialize};
//!
//! #[derive(Json, Row, Serialize, Deserialize)]
//! struct Item {
//!     name: String,
//!     quantity: i32,
//! }
//!
//! #[derive(Json, Row, Serialize, Deserialize)]
//! struct Order {
//!     cents: i64,
//!     items: Vec<Item>,
//! }
//!
//! const ORDERS: Topic<String, Order> = Topic::new("orders");
//!
//! let lake = Iceberg::new("http://localhost:8181/catalog", "warehouse");
//! let t = Topology::new("shop");
//! // Each order is a row, with the columns `customer`, `cents` and `items`, which is a list of structs.
//! t.stream(ORDERS).to_sink("orders", lake.stream("shop.orders").key("customer"));
//! ```
//!
//! Iceberg has no unsigned numbers. So this does not compile, and `#[row(as = "i64")]` would help:
//!
//! ```compile_fail,E0277
//! # use kafstream::{Json, Row, Topic, Topology};
//! #[derive(Json, Row, serde::Serialize, serde::Deserialize)]
//! struct Order {
//!     cents: u64,
//! }
//!
//! # let lake = kafstream_iceberg::Iceberg::new("", "");
//! # let t = Topology::new("shop");
//! t.stream(Topic::<String, Order>::new("orders")).to_sink("orders", lake.stream("shop.orders"));
//! ```
//!
//! There are two kinds of tables:
//!
//! - [`Iceberg::stream`] has one row per record. Rows are only ever added. With `table.changes()`, that is the history
//!   of the state.
//! - [`Iceberg::table`] has one row per key, with the newest value. Readers see the current state without any extra
//!   work. This needs format version 3, because it uses deletion vectors.
//!
//! How far each task is, is saved in a property of the table, in the same commit as the data. So the table itself knows
//! what it contains, and nothing else decides about that. See `docs/spec/08-outputs.md`.

#![warn(clippy::disallowed_methods, clippy::iter_over_hash_type)]

mod catalog;
mod cells;
#[cfg(test)]
mod columns;
mod commit;
mod committer;
#[cfg(test)]
mod conformance;
mod deletes;
mod files;
mod index;
mod memory;
mod protobuf;
mod rows;
mod schema;
#[cfg(feature = "simulation")]
pub mod simulation;
#[cfg(test)]
mod tests;
mod writer;

use std::collections::HashMap;
use std::marker::PhantomData;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use iceberg::TableIdent;
use iceberg_catalog_rest::{REST_CATALOG_PROP_URI, REST_CATALOG_PROP_WAREHOUSE};
use kafstream::opentelemetry::KeyValue;
use kafstream::row::{AsItIs, Mapped, Shape};
use kafstream::{ExactlyOnceSink, Key, Row, SinkRecord, SinkTask, Value};
use opentelemetry_semantic_conventions::attribute::{DB_COLLECTION_NAME, DB_SYSTEM_NAME};
use uuid::Uuid;

pub use crate::catalog::Catalog;
use crate::catalog::Rest;
pub use crate::cells::Lake;
use crate::committer::{Handle, Target, property};
pub use crate::memory::MemoryCatalog;
pub use crate::protobuf::Protobuf;
use crate::rows::Rows;
pub use crate::writer::IcebergWriter;

/// A catalog and its warehouse, and how to write to its tables.
#[derive(Clone)]
pub struct Iceberg {
    properties: HashMap<String, String>,
    catalog: Option<Arc<dyn Catalog>>,
    freshness: Duration,
    cached_keys: usize,
    #[cfg(feature = "simulation")]
    simulation: Option<Arc<simulation::Settings>>,
}

impl Iceberg {
    /// `url` is that of the REST catalog.
    pub fn new(url: &str, warehouse: &str) -> Self {
        let properties = [
            (REST_CATALOG_PROP_URI, url),
            (REST_CATALOG_PROP_WAREHOUSE, warehouse),
            // The catalog hands out credentials for the data files.
            ("header.X-Iceberg-Access-Delegation", "vended-credentials"),
        ];
        Iceberg {
            properties: properties.map(|(k, v)| (k.into(), v.into())).into(),
            catalog: None,
            freshness: Duration::from_secs(10),
            cached_keys: 100_000,
            #[cfg(feature = "simulation")]
            simulation: None,
        }
    }

    /// Uses another catalog, such as a [`MemoryCatalog`] in tests.
    pub fn with_catalog(catalog: Arc<dyn Catalog>) -> Self {
        Iceberg {
            catalog: Some(catalog),
            ..Self::new("", "")
        }
    }

    /// Sets another catalog property. For authentication there is `token`; other methods are not
    /// supported yet.
    pub fn property(mut self, key: &str, value: &str) -> Self {
        self.properties.insert(key.to_string(), value.to_string());
        self
    }

    /// How old a table may get, 10 s by default. Each commit adds a snapshot, which makes queries slower to plan until
    /// it expires.
    pub fn freshness(mut self, freshness: Duration) -> Self {
        self.freshness = freshness;
        self
    }

    /// For tables with one row per key, the places of so many rows are kept in memory for each task, 100,000 by default.
    /// Others are loaded when they are needed.
    pub fn cached_keys(mut self, keys: usize) -> Self {
        self.cached_keys = keys;
        self
    }

    #[cfg(feature = "simulation")]
    pub fn simulation(mut self, settings: simulation::Settings) -> Self {
        self.simulation = Some(Arc::new(settings));
        self
    }

    /// A table with one row per key, for a [`Table`](kafstream::Table).
    ///
    /// `name` is `namespace.table`. Both are created if they do not exist. If a table does not have all columns, they
    /// are added. Nothing else about it is changed.
    pub fn table<K: Key, V: Value>(&self, name: &str) -> IcebergSink<K, V> {
        self.sink(name, true)
    }

    /// A table with one row per record, for a [`Stream`](kafstream::Stream). See [`table`](Self::table).
    pub fn stream<K: Key, V: Value>(&self, name: &str) -> IcebergSink<K, V> {
        self.sink(name, false)
    }

    fn sink<K: Key, V: Value>(&self, name: &str, upsert: bool) -> IcebergSink<K, V> {
        let catalog = match &self.catalog {
            Some(catalog) => catalog.clone(),
            None => Arc::new(Rest::new(self.properties.clone())),
        };
        IcebergSink {
            lake: self.clone(),
            catalog,
            name: name.into(),
            upsert,
            key: None,
            value: None,
            shape: Arc::new(AsItIs),
            committer: Mutex::default(),
            types: PhantomData,
        }
    }
}

/// A table, made by [`Iceberg::table`] or [`Iceberg::stream`].
///
/// Each field of the key and of the value is a column. For that, both have to be a [`Row`], or `S` says how to make
/// one.
pub struct IcebergSink<K, V, S = AsItIs> {
    lake: Iceberg,
    catalog: Arc<dyn Catalog>,
    name: String,
    upsert: bool,
    key: Option<String>,
    value: Option<String>,
    shape: Arc<S>,
    /// Shared by the writers of all tasks.
    committer: Mutex<Weak<Handle>>,
    types: PhantomData<fn() -> (K, V)>,
}

impl<K, V> IcebergSink<K, V> {
    /// Makes the row from the value, for a table that looks different, or a value that is not a [`Row`]. The columns
    /// of the key are not part of it.
    pub fn row<R, F>(self, make: F) -> IcebergSink<K, V, Mapped<F, R>>
    where
        R: Row<Lake> + 'static,
        F: Fn(&V) -> R + Send + Sync + 'static,
    {
        self.shaped(Mapped::new(make))
    }

    /// Takes the columns from the descriptor of a protobuf message. `file_descriptor_set` is what `protoc` or `protox`
    /// produce. The names of enum values are text, and unsigned numbers become `long`. For nested and repeated fields,
    /// derive [`Row`] for the generated types instead.
    pub fn protobuf(self, file_descriptor_set: &[u8]) -> Result<IcebergSink<K, V, Protobuf>>
    where
        V: prost::Name,
    {
        let shape = Protobuf::new::<V>(file_descriptor_set)?;
        Ok(self.shaped(shape))
    }

    fn shaped<S>(self, shape: S) -> IcebergSink<K, V, S> {
        IcebergSink {
            lake: self.lake,
            catalog: self.catalog,
            name: self.name,
            upsert: self.upsert,
            key: self.key,
            value: self.value,
            shape: Arc::new(shape),
            committer: self.committer,
            types: PhantomData,
        }
    }
}

impl<K, V, S> IcebergSink<K, V, S> {
    /// The column of a key such as a `String`, `key` by default. A struct has the names of its fields.
    pub fn key(mut self, column: &str) -> Self {
        self.key = Some(column.into());
        self
    }

    /// The column of a value such as a `String`, `value` by default. A struct has the names of its fields.
    pub fn value(mut self, column: &str) -> Self {
        self.value = Some(column.into());
        self
    }
}

impl<K, V, S> IcebergSink<K, V, S>
where
    K: Key + Row<Lake>,
    V: Value,
    S: Shape<V, Lake>,
{
    /// Fails if the columns cannot work.
    fn rows(&self) -> Result<Rows<K, V>> {
        let (key, value) = (self.key.as_deref(), self.value.as_deref());
        Rows::new(key, value, self.shape.clone(), self.upsert).with_context(|| self.name.clone())
    }

    fn table(&self) -> Result<TableIdent> {
        let table = TableIdent::from_strs(self.name.split('.'));
        table.with_context(|| format!("{:?} is not `namespace.table`", self.name))
    }
}

impl<K, V, S> ExactlyOnceSink for IcebergSink<K, V, S>
where
    K: Key + Row<Lake>,
    V: Value,
    S: Shape<V, Lake>,
{
    type Item = SinkRecord<K, V>;
    type Writer = IcebergWriter<K, V>;

    async fn open(&self, task: SinkTask) -> Result<Self::Writer> {
        let property = property(&task.application, &task.sink);
        let (rows, table) = (self.rows()?, self.table()?);
        let committer = {
            let mut current = self.committer.lock().expect("nothing panics");
            match current.upgrade().filter(|c| !c.is_gone()) {
                Some(committer) => {
                    ensure!(
                        committer.property == property,
                        "the same Iceberg sink is open for {}",
                        committer.property
                    );
                    committer
                }
                None => {
                    let target = Target {
                        catalog: self.catalog.clone(),
                        table,
                        columns: rows.columns().clone(),
                        upsert: self.upsert,
                        freshness: self.lake.freshness,
                        #[cfg(feature = "simulation")]
                        simulation: self.lake.simulation.clone(),
                    };
                    let new = Arc::new(Handle::start(target, property));
                    *current = Arc::downgrade(&new);
                    new
                }
            }
        };
        let cached = self.upsert.then_some(self.lake.cached_keys);
        Ok(IcebergWriter::new(committer, task, rows, cached))
    }

    fn attributes(&self) -> Vec<KeyValue> {
        vec![
            KeyValue::new(DB_SYSTEM_NAME, "iceberg"),
            KeyValue::new(DB_COLLECTION_NAME, self.name.clone()),
        ]
    }

    fn validate_binding(&self, _: &str, _: &str, table: bool) -> Result<()> {
        ensure!(
            table == self.upsert,
            "use `Iceberg::table` for a table, and `Iceberg::stream` for a stream"
        );
        self.rows()?;
        self.table()?;
        Ok(())
    }

    fn batch_bytes(&self) -> usize {
        64 << 20
    }

    fn timeout(&self) -> Duration {
        self.lake.freshness + Duration::from_secs(60)
    }
}

/// The deadline is for one request, never a sequence of files (O-33).
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

async fn request<T, E: Into<anyhow::Error>>(
    what: &'static str,
    call: impl Future<Output = Result<T, E>>,
) -> Result<T> {
    tokio::time::timeout(REQUEST_TIMEOUT, call)
        .await
        .context(what)?
        .map_err(Into::into)
}

/// For names that nobody has used before.
fn unique() -> Uuid {
    match cfg!(feature = "simulation") {
        true => Uuid::from_u128(fastrand::u128(..)),
        false => Uuid::new_v4(),
    }
}
