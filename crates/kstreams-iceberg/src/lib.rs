//! Writes a topic of protobuf messages to an Iceberg table, exactly once.
//!
//! The offsets are saved in a table property, in the same commit as the data. So the table itself knows
//! what it contains, and nothing else has to be kept in step with it.
//!
//! The rows are the records of the topic. If that is the output of an aggregation, the table has the
//! history of the state, and the newest row of each key is its current value:
//!
//! ```sql
//! SELECT * FROM t QUALIFY row_number() OVER (PARTITION BY _key ORDER BY _offset DESC) = 1
//! ```

mod rows;

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use futures::StreamExt;
use futures::stream::FuturesUnordered;
use iceberg::spec::{DataFile, DataFileFormat};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::{DataFileWriter, DataFileWriterBuilder};
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{
    Catalog, CatalogBuilder, ErrorKind, Namespace, NamespaceIdent, TableCommit, TableCreation,
    TableIdent,
};
use iceberg_catalog_rest::{
    REST_CATALOG_PROP_URI, REST_CATALOG_PROP_WAREHOUSE, RestCatalog, RestCatalogBuilder,
};
use iceberg_storage_opendal::OpenDalResolvingStorageFactory;
use kafka_client::client::EARLIEST;
use kafka_client::fetcher::{Fetched, PartitionStream};
use kstreams::{CustomTask, SubTopology, Work};
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use prost_reflect::DescriptorPool;

use crate::rows::Rows;

/// Rows to collect before they are encoded as Parquet.
const BATCH_ROWS: usize = 32 << 10;
const COMMIT_ATTEMPTS: usize = 5;

#[derive(Debug, Clone)]
pub struct IcebergSink {
    properties: HashMap<String, String>,
    table: String,
    interval: Duration,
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
        }
    }

    /// Sets another catalog property.
    pub fn property(mut self, key: &str, value: &str) -> Self {
        self.properties.insert(key.to_string(), value.to_string());
        self
    }

    /// Time between two commits. Each one adds a file and a snapshot to the table.
    pub fn interval(mut self, interval: Duration) -> Self {
        self.interval = interval;
        self
    }

    /// A sub-topology that writes all records of the topic to the table.
    pub fn from_topic<V: prost::Name>(
        self,
        topic: &str,
        file_descriptor_set: &[u8],
    ) -> Result<SubTopology> {
        let message = DescriptorPool::decode(file_descriptor_set)?
            .get_message_by_name(&V::full_name())
            .with_context(|| format!("no descriptor for {}", V::full_name()))?;
        // Fails now rather than in the running task if a type is not supported.
        Rows::new(&message)?;
        let sink = Arc::new(self);
        Ok(SubTopology {
            name: format!("iceberg-{}", sink.table),
            sources: vec![topic.to_string()],
            sinks: Vec::new(),
            stores: Vec::new(),
            work: Work::Custom(Arc::new(move |task| {
                let (sink, message) = (sink.clone(), message.clone());
                Box::pin(async move { sink.run(task, Rows::new(&message)?).await })
            })),
        })
    }

    async fn run(&self, mut task: CustomTask, mut rows: Rows) -> Result<()> {
        let topic = task.sources[0].clone();
        let catalog = RestCatalogBuilder::default()
            .with_storage_factory(Arc::new(OpenDalResolvingStorageFactory::new()))
            .load("kstreams", self.properties.clone())
            .await?;
        let mut table = self.open_table(&catalog, &mut rows).await?;
        let mut offsets = Offsets::of(&table, &topic)?;
        let partitions = task
            .client
            .partition_count(&topic)
            .await?
            .context("no such topic")?;
        let mut streams = FuturesUnordered::new();
        for p in 0..partitions {
            let at = match offsets.0.get(&p) {
                Some(at) => *at,
                None => task.client.list_offset(&topic, p, EARLIEST, true).await?,
            };
            offsets.0.insert(p, at);
            streams.push(next(p, task.fetcher.subscribe(&topic, p, at)));
        }
        tracing::info!("{}: started", task.id);

        let mut committed = offsets.clone();
        let mut writer = None;
        let mut unwritten = 0u64;
        let mut buf = Vec::new();
        let mut timer =
            tokio::time::interval_at(tokio::time::Instant::now() + self.interval, self.interval);
        loop {
            let stop = tokio::select! {
                biased;
                _ = async { let _ = task.stop.wait_for(|s| *s).await; } => true,
                _ = timer.tick() => false,
                Some((p, stream, fetched)) = streams.next() => {
                    let fetched: Fetched = fetched?;
                    let from = offsets.0[&p];
                    for batch in fetched.batches()? {
                        for r in batch.records(&mut buf)? {
                            let r = r?;
                            if r.offset >= from {
                                rows.push(p, &r)?;
                                unwritten += 1;
                            }
                        }
                    }
                    offsets.0.insert(p, fetched.next_offset);
                    if rows.len() >= BATCH_ROWS {
                        write(&mut writer, &table, &mut rows).await?;
                    }
                    streams.push(next(p, stream));
                    continue;
                }
            };
            if unwritten > 0 {
                write(&mut writer, &table, &mut rows).await?;
                let files = match writer.take() {
                    Some(mut w) => w.close().await?,
                    None => Vec::new(),
                };
                table = commit(&catalog, table, &topic, files, &committed, &offsets).await?;
                tracing::info!("{}: committed {unwritten} rows", task.id);
                committed = offsets.clone();
                unwritten = 0;
            }
            if stop {
                return Ok(());
            }
        }
    }

    async fn open_table(&self, catalog: &RestCatalog, rows: &mut Rows) -> Result<Table> {
        let ident = TableIdent::from_strs(self.table.split('.'))?;
        let namespace = ident.namespace();
        if !catalog.namespace_exists(namespace).await? {
            ignore(catalog.create_namespace(namespace, HashMap::new()).await)?;
        }
        if !catalog.table_exists(&ident).await? {
            let creation = TableCreation::builder()
                .name(ident.name().to_string())
                .schema(rows.iceberg_schema()?)
                .build();
            ignore(catalog.create_table(namespace, creation).await)?;
        }
        let table = catalog.load_table(&ident).await?;
        rows.use_table(table.metadata().current_schema())
            .with_context(|| self.table.clone())?;
        Ok(table)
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

async fn next(
    partition: i32,
    mut stream: PartitionStream,
) -> (i32, PartitionStream, kafka_client::Result<Fetched>) {
    let fetched = stream.recv().await;
    (partition, stream, fetched)
}

type Writer =
    DataFileWriter<ParquetWriterBuilder, DefaultLocationGenerator, DefaultFileNameGenerator>;

async fn write(writer: &mut Option<Writer>, table: &Table, rows: &mut Rows) -> Result<()> {
    if rows.len() == 0 {
        return Ok(());
    }
    let writer = match writer {
        Some(w) => w,
        None => {
            let properties = WriterProperties::builder()
                .set_compression(Compression::ZSTD(ZstdLevel::default()))
                .build();
            let schema = table.metadata().current_schema().clone();
            let files = RollingFileWriterBuilder::new_with_default_file_size(
                ParquetWriterBuilder::new(properties, schema),
                table.file_io().clone(),
                DefaultLocationGenerator::new(table.metadata())?,
                DefaultFileNameGenerator::new(
                    uuid::Uuid::new_v4().to_string(),
                    None,
                    DataFileFormat::Parquet,
                ),
            );
            writer.insert(DataFileWriterBuilder::new(files).build(None).await?)
        }
    };
    Ok(writer.write(rows.finish()?).await?)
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
}

/// Adds the files and moves the offsets, if the table is still at the offsets where we started.
async fn commit(
    catalog: &RestCatalog,
    mut table: Table,
    topic: &str,
    files: Vec<DataFile>,
    from: &Offsets,
    to: &Offsets,
) -> Result<Table> {
    for attempt in 1.. {
        let tx = Transaction::new(&table);
        let tx = tx.fast_append().add_data_files(files.clone()).apply(tx)?;
        let offsets = serde_json::to_string(&to.0)?;
        let tx = tx
            .update_table_properties()
            .set(Offsets::property(topic), offsets)
            .apply(tx)?;
        // `commit` would load the table again and append to whatever it finds. If another instance has
        // written the same records in the meantime, we would write them a second time.
        let error = match tx
            .commit(&Pinned {
                catalog,
                table: table.clone(),
            })
            .await
        {
            // The answer to a commit comes without the credentials and settings for the storage.
            Ok(table) => return Ok(catalog.load_table(table.identifier()).await?),
            Err(e) => e,
        };
        table = catalog.load_table(table.identifier()).await?;
        let found = Offsets::of(&table, topic)?;
        if found == *to {
            // The commit worked and only the answer got lost.
            return Ok(table);
        }
        ensure!(
            found == *from || found == Offsets::default(),
            "another instance writes to {}",
            table.identifier()
        );
        if attempt == COMMIT_ATTEMPTS {
            return Err(error.into());
        }
        // Somebody changed the table in another way, such as a compaction.
        tracing::warn!("committing to {} again after: {error}", table.identifier());
        tokio::time::sleep(Duration::from_millis(100 << attempt)).await;
    }
    unreachable!()
}

/// A catalog that always knows the same version of one table, so that a commit is based on that version
/// or fails.
#[derive(Debug)]
struct Pinned<'a> {
    catalog: &'a RestCatalog,
    table: Table,
}

fn unsupported<T>() -> iceberg::Result<T> {
    Err(iceberg::Error::new(
        ErrorKind::FeatureUnsupported,
        "only for commits",
    ))
}

#[async_trait]
impl Catalog for Pinned<'_> {
    async fn load_table(&self, _: &TableIdent) -> iceberg::Result<Table> {
        Ok(self.table.clone())
    }

    async fn update_table(&self, commit: TableCommit) -> iceberg::Result<Table> {
        self.catalog
            .update_table(commit)
            .await
            .map_err(|e| e.with_retryable(false))
    }

    async fn list_namespaces(
        &self,
        _: Option<&NamespaceIdent>,
    ) -> iceberg::Result<Vec<NamespaceIdent>> {
        unsupported()
    }
    async fn create_namespace(
        &self,
        _: &NamespaceIdent,
        _: HashMap<String, String>,
    ) -> iceberg::Result<Namespace> {
        unsupported()
    }
    async fn get_namespace(&self, _: &NamespaceIdent) -> iceberg::Result<Namespace> {
        unsupported()
    }
    async fn namespace_exists(&self, _: &NamespaceIdent) -> iceberg::Result<bool> {
        unsupported()
    }
    async fn update_namespace(
        &self,
        _: &NamespaceIdent,
        _: HashMap<String, String>,
    ) -> iceberg::Result<()> {
        unsupported()
    }
    async fn drop_namespace(&self, _: &NamespaceIdent) -> iceberg::Result<()> {
        unsupported()
    }
    async fn list_tables(&self, _: &NamespaceIdent) -> iceberg::Result<Vec<TableIdent>> {
        unsupported()
    }
    async fn create_table(&self, _: &NamespaceIdent, _: TableCreation) -> iceberg::Result<Table> {
        unsupported()
    }
    async fn drop_table(&self, _: &TableIdent) -> iceberg::Result<()> {
        unsupported()
    }
    async fn purge_table(&self, _: &TableIdent) -> iceberg::Result<()> {
        unsupported()
    }
    async fn table_exists(&self, _: &TableIdent) -> iceberg::Result<bool> {
        unsupported()
    }
    async fn rename_table(&self, _: &TableIdent, _: &TableIdent) -> iceberg::Result<()> {
        unsupported()
    }
    async fn register_table(&self, _: &TableIdent, _: String) -> iceberg::Result<Table> {
        unsupported()
    }
}
