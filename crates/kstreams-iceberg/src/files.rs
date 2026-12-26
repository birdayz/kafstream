//! Data files of a table.

use anyhow::{Context, Result};
use arrow_array::{Array, RecordBatch};
use iceberg::arrow::ArrowFileReader;
use iceberg::io::{FileMetadata, FileRead};
use iceberg::spec::{DataFile, DataFileFormat};
use iceberg::table::Table;
use iceberg::writer::base_writer::data_file_writer::{DataFileWriter, DataFileWriterBuilder};
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use parquet::arrow::async_reader::ParquetRecordBatchStream;
use parquet::arrow::{ParquetRecordBatchStreamBuilder, ProjectionMask};
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use std::sync::Arc;

use crate::{REQUEST_TIMEOUT, request, unique};

/// Rows that are encoded at once.
pub(crate) const BATCH_ROWS: usize = 32 << 10;
const MAX_BYTES: usize = 128 << 20;

pub(crate) type Writer =
    DataFileWriter<ParquetWriterBuilder, DefaultLocationGenerator, DefaultFileNameGenerator>;

async fn new_writer(table: &Table) -> Result<Writer> {
    let properties = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .build();
    let files = RollingFileWriterBuilder::new(
        ParquetWriterBuilder::new(properties, table.metadata().current_schema().clone()),
        MAX_BYTES,
        table.file_io().clone(),
        DefaultLocationGenerator::new(table.metadata())?,
        DefaultFileNameGenerator::new(unique().to_string(), None, DataFileFormat::Parquet),
    );
    Ok(DataFileWriterBuilder::new(files).build(None).await?)
}

pub(crate) async fn write(
    writer: &mut Option<Writer>,
    table: &Table,
    rows: RecordBatch,
) -> Result<()> {
    if rows.num_rows() == 0 {
        return Ok(());
    }
    let writer = match writer {
        Some(w) => w,
        None => writer.insert(new_writer(table).await?),
    };
    request("writing a Parquet batch timed out", writer.write(rows)).await
}

pub(crate) async fn close(writer: Option<Writer>) -> Result<Vec<DataFile>> {
    match writer {
        Some(mut w) => request("closing a Parquet file timed out", w.close()).await,
        None => Ok(Vec::new()),
    }
}

pub(crate) fn column<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a Arc<dyn Array>> {
    batch
        .column_by_name(name)
        .with_context(|| format!("no column {name}"))
}

/// Limit each range request, not the time to read a whole row group.
struct Ranges(Box<dyn FileRead>);

#[async_trait::async_trait]
impl FileRead for Ranges {
    async fn read(&self, range: std::ops::Range<u64>) -> iceberg::Result<bytes::Bytes> {
        tokio::time::timeout(REQUEST_TIMEOUT, self.0.read(range))
            .await
            .map_err(|_| {
                iceberg::Error::new(
                    iceberg::ErrorKind::Unexpected,
                    "Parquet range request timed out",
                )
            })?
    }
}

/// All rows, also the deleted ones.
pub(crate) async fn read(
    table: &Table,
    path: &str,
    size: u64,
    columns: Option<&[&str]>,
) -> Result<ParquetRecordBatchStream<ArrowFileReader>> {
    let ranges = request(
        "opening a Parquet file timed out",
        table.file_io().new_input(path)?.reader(),
    )
    .await?;
    let file = ArrowFileReader::new(FileMetadata { size }, Box::new(Ranges(ranges)));
    let builder = ParquetRecordBatchStreamBuilder::new(file)
        .await?
        .with_batch_size(BATCH_ROWS);
    let projection = match columns {
        None => ProjectionMask::all(),
        Some(names) => ProjectionMask::columns(builder.parquet_schema(), names.iter().copied()),
    };
    Ok(builder.with_projection(projection).build()?)
}
