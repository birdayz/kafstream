//! Writes a topic of protobuf messages to an Iceberg table, exactly once.
//!
//! There are two kinds of tables:
//!
//! - **One row per change** ([`IcebergSink::new`]). Rows are only ever added. If the topic is the output
//!   of an aggregation, the table has the history of the state.
//! - **One row per key** ([`IcebergSink::upsert`]). New values replace old ones, and a record without a
//!   value deletes the row. Readers see the current state without any extra work. This needs format
//!   version 3, because it uses deletion vectors.
//!
//! The offsets are saved in a table property, in the same commit as the data. So the table itself knows
//! what it contains, and nothing else decides about that.

mod commit;
mod deletes;
mod rows;
mod upsert;

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use futures::StreamExt;
use futures::stream::FuturesUnordered;
use iceberg::spec::{DataFile, DataFileFormat, FormatVersion};
use iceberg::table::Table;
use iceberg::writer::base_writer::data_file_writer::{DataFileWriter, DataFileWriterBuilder};
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{Catalog, CatalogBuilder, ErrorKind, TableCreation, TableIdent};
use iceberg_catalog_rest::{
    REST_CATALOG_PROP_URI, REST_CATALOG_PROP_WAREHOUSE, RestCatalog, RestCatalogBuilder,
};
use iceberg_storage_opendal::OpenDalResolvingStorageFactory;
use kafka_client::client::EARLIEST;
use kafka_client::fetcher::{Fetched, PartitionStream};
use kstreams::runtime::{CustomTask, SubTopology, Work};
use kstreams::{Key, Topic, Value};
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use prost_reflect::DescriptorPool;

use crate::commit::{Change, Committer};
use crate::rows::Rows;

/// Rows to collect before they are encoded as Parquet.
const BATCH_ROWS: usize = 32 << 10;

#[derive(Debug, Clone)]
pub struct IcebergSink {
    properties: HashMap<String, String>,
    table: String,
    interval: Duration,
    upsert: bool,
}

impl IcebergSink {
    /// `table` is `namespace.table`. Both are created if they do not exist.
    pub fn new(catalog_url: &str, warehouse: &str, table: &str) -> Self {
        let properties = HashMap::from([
            (REST_CATALOG_PROP_URI.to_string(), catalog_url.to_string()),
            (
                REST_CATALOG_PROP_WAREHOUSE.to_string(),
                warehouse.to_string(),
            ),
            // The catalog hands out credentials for the data files.
            (
                "header.X-Iceberg-Access-Delegation".to_string(),
                "vended-credentials".to_string(),
            ),
        ]);
        IcebergSink {
            properties,
            table: table.to_string(),
            interval: Duration::from_secs(60),
            upsert: false,
        }
    }

    /// Keeps one row per key, with the newest value.
    pub fn upsert(mut self) -> Self {
        self.upsert = true;
        self
    }

    /// Sets another catalog property. For authentication there is `token`; other methods are not
    /// supported yet.
    pub fn property(mut self, key: &str, value: &str) -> Self {
        self.properties.insert(key.to_string(), value.to_string());
        self
    }

    /// Time between two commits. Each one adds a snapshot to the table.
    pub fn interval(mut self, interval: Duration) -> Self {
        self.interval = interval;
        self
    }

    /// A sub-topology that writes all records of the topic to the table.
    ///
    /// `file_descriptor_set` is what `protoc` or `protox` produce for the message type `V`.
    pub fn from_topic<K: Key, V: Value + prost::Name>(
        self,
        topic: Topic<K, V>,
        file_descriptor_set: &[u8],
    ) -> Result<SubTopology> {
        let message = DescriptorPool::decode(file_descriptor_set)?
            .get_message_by_name(&V::full_name())
            .with_context(|| format!("no descriptor for {}", V::full_name()))?;
        // Fails now rather than in the running task if a type is not supported.
        Rows::new(&message, self.upsert)?;
        let sink = Arc::new(self);
        Ok(SubTopology {
            name: format!("iceberg-{}", sink.table),
            sources: vec![topic.name().to_string()],
            sinks: Vec::new(),
            stores: Vec::new(),
            work: Work::Custom(Arc::new(move |task| {
                let (sink, message) = (sink.clone(), message.clone());
                Box::pin(async move {
                    let rows = Rows::new(&message, sink.upsert)?;
                    match sink.upsert {
                        true => upsert::run(&sink, task, rows).await,
                        false => sink.append(task, rows).await,
                    }
                })
            })),
        })
    }

    async fn append(&self, mut task: CustomTask, mut rows: Rows) -> Result<()> {
        let topic = task.sources[0].clone();
        let mut target = Target::open(self, &mut rows).await?;
        let mut input = Input::start(&task, Offsets::of(&target.table, &topic)?).await?;
        tracing::info!("{}: started", task.id);
        let mut committed = input.offsets.clone();
        let mut writer = None;
        let mut unwritten = 0u64;
        let mut buf = Vec::new();
        let mut timer =
            tokio::time::interval_at(tokio::time::Instant::now() + self.interval, self.interval);
        loop {
            let stop = tokio::select! {
                biased;
                () = stopped(&mut task) => true,
                _ = timer.tick() => false,
                chunk = input.next() => {
                    let (p, from, fetched) = chunk?;
                    for batch in fetched.batches()? {
                        for r in batch.records(&mut buf)? {
                            let r = r?;
                            if r.offset >= from {
                                rows.push(p, &r)?;
                                unwritten += 1;
                            }
                        }
                    }
                    if rows.len() >= BATCH_ROWS {
                        write(&mut writer, &target.table, &mut rows).await?;
                    }
                    continue;
                }
            };
            if unwritten > 0 {
                write(&mut writer, &target.table, &mut rows).await?;
                let added = close(writer.take()).await?;
                target
                    .append(&topic, added, &committed, &input.offsets)
                    .await?;
                tracing::info!("{}: committed {unwritten} rows", task.id);
                committed = input.offsets.clone();
                unwritten = 0;
            }
            if stop {
                return Ok(());
            }
        }
    }
}

async fn stopped(task: &mut CustomTask) {
    // An error means that the sender is gone, which is a stop as well.
    let _ = task.stop.wait_for(|s| *s).await;
}

/// The table and the connections to its catalog.
struct Target {
    catalog: RestCatalog,
    committer: Committer,
    table: Table,
}

impl Target {
    async fn open(sink: &IcebergSink, rows: &mut Rows) -> Result<Self> {
        let catalog = RestCatalogBuilder::default()
            .with_storage_factory(Arc::new(OpenDalResolvingStorageFactory::new()))
            .load("kstreams", sink.properties.clone())
            .await?;
        let ident = TableIdent::from_strs(sink.table.split('.'))?;
        let namespace = ident.namespace();
        if !catalog.namespace_exists(namespace).await? {
            ignore(catalog.create_namespace(namespace, HashMap::new()).await)?;
        }
        if !catalog.table_exists(&ident).await? {
            let version = if sink.upsert { "3" } else { "2" };
            let creation = TableCreation::builder()
                .name(ident.name().to_string())
                .schema(rows.iceberg_schema()?)
                // `TableCreation` has a field for this, but iceberg-rust does not send it.
                .properties([("format-version".to_string(), version.to_string())])
                .build();
            ignore(catalog.create_table(namespace, creation).await)?;
        }
        let table = catalog.load_table(&ident).await?;
        rows.use_table(table.metadata().current_schema())
            .with_context(|| sink.table.clone())?;
        ensure!(
            table.metadata().default_partition_spec().is_unpartitioned(),
            "{}: partitioned tables are not supported yet",
            sink.table
        );
        ensure!(
            !sink.upsert || table.metadata().format_version() == FormatVersion::V3,
            "{}: upserts need a table with format version 3",
            sink.table
        );
        let committer = Committer::connect(&sink.properties).await?;
        Ok(Target {
            catalog,
            committer,
            table,
        })
    }

    /// Also gets new credentials for the storage.
    async fn reload(&mut self) -> Result<()> {
        self.table = self.catalog.load_table(self.table.identifier()).await?;
        Ok(())
    }

    /// Adds the files and moves the offsets, if the table is still at the offsets where we started. If
    /// another instance wrote the same records in the meantime, we must not add them again.
    async fn append(
        &mut self,
        topic: &str,
        added: Vec<DataFile>,
        from: &Offsets,
        to: &Offsets,
    ) -> Result<()> {
        for attempt in 1..=5 {
            let change = Change {
                added: added.clone(),
                ..Change::new(&self.table)
            };
            let result = self
                .committer
                .commit(&self.table, change, to.properties(topic)?)
                .await;
            self.reload().await?;
            let found = Offsets::of(&self.table, topic)?;
            let error = match result {
                Ok(()) => return Ok(()),
                // The commit worked and only the answer got lost.
                Err(_) if found == *to => return Ok(()),
                Err(e) => e,
            };
            ensure!(
                found == *from || found == Offsets::default(),
                "another instance writes to {}",
                self.table.identifier()
            );
            // Somebody changed the table in another way, such as a compaction.
            tracing::warn!(
                "committing to {} again after: {error:#}",
                self.table.identifier()
            );
            tokio::time::sleep(Duration::from_millis(100 << attempt)).await;
        }
        bail!("cannot commit to {}", self.table.identifier())
    }
}

/// Somebody else may have created it at the same time.
fn ignore<T>(created: iceberg::Result<T>) -> Result<()> {
    match created {
        Err(e)
            if !matches!(
                e.kind(),
                ErrorKind::NamespaceAlreadyExists | ErrorKind::TableAlreadyExists
            ) =>
        {
            Err(e.into())
        }
        _ => Ok(()),
    }
}

type Next =
    futures::future::BoxFuture<'static, (i32, PartitionStream, kafka_client::Result<Fetched>)>;

/// All partitions of the topic.
struct Input {
    streams: FuturesUnordered<Next>,
    /// Next offset of each partition.
    offsets: Offsets,
}

impl Input {
    async fn start(task: &CustomTask, mut offsets: Offsets) -> Result<Self> {
        let topic = &task.sources[0];
        let partitions = task
            .client
            .partition_count(topic)
            .await?
            .context("no such topic")?;
        let streams = FuturesUnordered::new();
        for p in 0..partitions {
            let at = match offsets.0.get(&p) {
                Some(at) => *at,
                None => task.client.list_offset(topic, p, EARLIEST, true).await?,
            };
            offsets.0.insert(p, at);
            streams.push(Self::fetch(p, task.fetcher.subscribe(topic, p, at)));
        }
        Ok(Input { streams, offsets })
    }

    fn fetch(partition: i32, mut stream: PartitionStream) -> Next {
        Box::pin(async move {
            let fetched = stream.recv().await;
            (partition, stream, fetched)
        })
    }

    /// The next chunk of a partition, and the offset where it starts.
    async fn next(&mut self) -> Result<(i32, i64, Fetched)> {
        let (p, stream, fetched) = self.streams.next().await.context("no partitions")?;
        let fetched = fetched?;
        let from = self
            .offsets
            .0
            .insert(p, fetched.next_offset)
            .unwrap_or_default();
        self.streams.push(Self::fetch(p, stream));
        Ok((p, from, fetched))
    }
}

type Writer =
    DataFileWriter<ParquetWriterBuilder, DefaultLocationGenerator, DefaultFileNameGenerator>;

async fn new_writer(table: &Table, max_bytes: usize) -> Result<Writer> {
    let properties = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .build();
    let files = RollingFileWriterBuilder::new(
        ParquetWriterBuilder::new(properties, table.metadata().current_schema().clone()),
        max_bytes,
        table.file_io().clone(),
        DefaultLocationGenerator::new(table.metadata())?,
        DefaultFileNameGenerator::new(
            uuid::Uuid::new_v4().to_string(),
            None,
            DataFileFormat::Parquet,
        ),
    );
    Ok(DataFileWriterBuilder::new(files).build(None).await?)
}

async fn write(writer: &mut Option<Writer>, table: &Table, rows: &mut Rows) -> Result<()> {
    if rows.len() == 0 {
        return Ok(());
    }
    let writer = match writer {
        Some(w) => w,
        None => writer.insert(new_writer(table, 512 << 20).await?),
    };
    Ok(writer.write(rows.finish()?).await?)
}

async fn close(writer: Option<Writer>) -> Result<Vec<DataFile>> {
    match writer {
        Some(mut w) => Ok(w.close().await?),
        None => Ok(Vec::new()),
    }
}

/// Next offset per partition.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
struct Offsets(BTreeMap<i32, i64>);

impl Offsets {
    fn property(topic: &str) -> String {
        format!("kstreams.offsets.{topic}")
    }

    fn of(table: &Table, topic: &str) -> Result<Self> {
        match table.metadata().properties().get(&Self::property(topic)) {
            None => Ok(Self::default()),
            Some(json) => Ok(Offsets(
                serde_json::from_str(json).context("offsets in the table property")?,
            )),
        }
    }

    fn properties(&self, topic: &str) -> Result<HashMap<String, String>> {
        Ok(HashMap::from([(
            Self::property(topic),
            serde_json::to_string(&self.0)?,
        )]))
    }
}
