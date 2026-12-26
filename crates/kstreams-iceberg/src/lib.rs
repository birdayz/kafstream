//! Writes streams and tables to Iceberg, exactly once.
//!
//! ```no_run
//! use kstreams::{Topic, Topology};
//! use kstreams_iceberg::Iceberg;
//! # use prost::Message;
//! # #[derive(Clone, PartialEq, Message)]
//! # struct Order {}
//! # impl prost::Name for Order { const NAME: &'static str = "Order"; const PACKAGE: &'static str = "shop"; }
//! # const DESCRIPTORS: &[u8] = &[];
//! const ORDERS: Topic<String, Order> = Topic::new("orders");
//!
//! # fn main() -> kstreams::Result<()> {
//! let lake = Iceberg::new("http://localhost:8181/catalog", "warehouse");
//! let t = Topology::new("shop");
//! // Each order is a row.
//! t.stream(ORDERS).to_sink("orders", lake.stream("shop.orders", DESCRIPTORS)?);
//! # Ok(())
//! # }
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
mod commit;
mod committer;
#[cfg(test)]
mod conformance;
mod deletes;
mod files;
mod index;
mod memory;
mod rows;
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
use kstreams::{ExactlyOnceSink, Key, KeySchema, SinkRecord, SinkTask, Value};
use prost_reflect::{DescriptorPool, MessageDescriptor};
use uuid::Uuid;

pub use crate::catalog::Catalog;
use crate::catalog::Rest;
use crate::committer::{Handle, Target, property};
pub use crate::memory::MemoryCatalog;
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

    /// A table with one row per key, for a [`Table`](kstreams::Table).
    ///
    /// `name` is `namespace.table`. Both are created if they do not exist. `file_descriptor_set` is what `protoc` or
    /// `protox` produce for the message type `V`.
    pub fn table<K: Key, V: Value + prost::Name>(
        &self,
        name: &str,
        file_descriptor_set: &[u8],
    ) -> Result<IcebergSink<K, V>> {
        self.sink(name, file_descriptor_set, true)
    }

    /// A table with one row per record, for a [`Stream`](kstreams::Stream). See [`table`](Self::table).
    pub fn stream<K: Key, V: Value + prost::Name>(
        &self,
        name: &str,
        file_descriptor_set: &[u8],
    ) -> Result<IcebergSink<K, V>> {
        self.sink(name, file_descriptor_set, false)
    }

    fn sink<K: Key, V: Value + prost::Name>(
        &self,
        name: &str,
        file_descriptor_set: &[u8],
        upsert: bool,
    ) -> Result<IcebergSink<K, V>> {
        let message = DescriptorPool::decode(file_descriptor_set)?
            .get_message_by_name(&V::full_name())
            .with_context(|| format!("no descriptor for {}", V::full_name()))?;
        ensure!(
            K::schema() == KeySchema::Text,
            "{name}: only keys that are text are supported yet, and not {:?}",
            K::schema()
        );
        let catalog = match &self.catalog {
            Some(catalog) => catalog.clone(),
            None => Arc::new(Rest::new(self.properties.clone())),
        };
        let target = Target {
            catalog,
            table: TableIdent::from_strs(name.split('.'))?,
            // Fails now rather than in the running task if a type is not supported.
            schema: Rows::new(&message, upsert)?.iceberg_schema()?,
            upsert,
            freshness: self.freshness,
            #[cfg(feature = "simulation")]
            simulation: self.simulation.clone(),
        };
        Ok(IcebergSink {
            target,
            message,
            cached_keys: self.cached_keys,
            committer: Mutex::default(),
            types: PhantomData,
        })
    }
}

/// A table, made by [`Iceberg::table`] or [`Iceberg::stream`].
pub struct IcebergSink<K, V> {
    target: Target,
    message: MessageDescriptor,
    cached_keys: usize,
    /// Shared by the writers of all tasks.
    committer: Mutex<Weak<Handle>>,
    types: PhantomData<fn() -> (K, V)>,
}

impl<K: Key, V: Value + prost::Name> ExactlyOnceSink for IcebergSink<K, V> {
    type Item = SinkRecord<K, V>;
    type Writer = IcebergWriter<K, V>;

    async fn open(&self, task: SinkTask) -> Result<Self::Writer> {
        let property = property(&task.application, &task.sink);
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
                    let new = Arc::new(Handle::start(self.target.clone(), property));
                    *current = Arc::downgrade(&new);
                    new
                }
            }
        };
        let rows = Rows::new(&self.message, self.target.upsert)?;
        let cached = self.target.upsert.then_some(self.cached_keys);
        Ok(IcebergWriter::new(committer, task, rows, cached))
    }

    fn validate_binding(&self, _: &str, _: &str, table: bool) -> Result<()> {
        ensure!(
            table == self.target.upsert,
            "use `Iceberg::table` for a table, and `Iceberg::stream` for a stream"
        );
        Ok(())
    }

    fn batch_bytes(&self) -> usize {
        64 << 20
    }

    fn timeout(&self) -> Duration {
        self.target.freshness + Duration::from_secs(60)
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
