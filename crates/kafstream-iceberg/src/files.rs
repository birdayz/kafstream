//! Data files of a table.

use anyhow::{Context, Result};
use arrow_array::{Array, RecordBatch};
use arrow_schema::SchemaRef;
use futures::StreamExt;
use futures::stream::BoxStream;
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
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::arrow::{ParquetRecordBatchStreamBuilder, ProjectionMask};
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use std::sync::Arc;

use crate::schema::{conform, needed};
use crate::{REQUEST_TIMEOUT, request, unique};

/// Rows that are encoded at once.
pub(crate) const BATCH_ROWS: usize = 32 << 10;
const MAX_BYTES: usize = 128 << 20;
const ROW_GROUP_BYTES: usize = 15 << 20;
pub(crate) const BATCH_BYTES: usize = 4 << 20;

pub(crate) type Writer =
    DataFileWriter<ParquetWriterBuilder, DefaultLocationGenerator, DefaultFileNameGenerator>;

fn properties() -> WriterProperties {
    WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .set_max_row_group_bytes(Some(ROW_GROUP_BYTES))
        .build()
}

// Parquet can overshoot its target by the size of one input batch. A merge can read
// a batch of very wide rows, so limit the bytes as well as the number of rows.
fn pieces(batch: RecordBatch) -> Result<Vec<RecordBatch>> {
    if batch.get_array_memory_size() <= BATCH_BYTES {
        return Ok(vec![batch]);
    }
    let mut parts = Vec::new();
    let mut at = 0;
    while at < batch.num_rows() {
        let mut n = batch.num_rows() - at;
        loop {
            let part = batch.slice(at, n);
            let sizes = part
                .columns()
                .iter()
                .map(|c| c.to_data().get_slice_memory_size());
            let size = sizes.sum::<Result<usize, _>>()?;
            if n == 1 || size <= BATCH_BYTES {
                parts.push(part);
                at += n;
                break;
            }
            n = n.div_ceil(2);
        }
    }
    Ok(parts)
}

async fn new_writer(table: &Table) -> Result<Writer> {
    let files = RollingFileWriterBuilder::new(
        ParquetWriterBuilder::new(properties(), table.metadata().current_schema().clone()),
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
    // A write or close can send more than one part. OpenDAL's TimeoutLayer limits
    // each part separately, inside RetryLayer. Do not time out the entire operation.
    for batch in pieces(rows)? {
        writer.write(batch).await?;
    }
    Ok(())
}

pub(crate) async fn close(writer: Option<Writer>) -> Result<Vec<DataFile>> {
    match writer {
        Some(mut w) => Ok(w.close().await?),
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

/// All rows, also the deleted ones, with the columns that are wanted.
pub(crate) async fn read(
    table: &Table,
    path: &str,
    size: u64,
    wanted: &SchemaRef,
) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    let ranges = request(
        "opening a Parquet file timed out",
        table.file_io().new_input(path)?.reader(),
    )
    .await?;
    let file = ArrowFileReader::new(FileMetadata { size }, Box::new(Ranges(ranges)));
    // The Arrow schema that a writer may have added hides the IDs of the columns.
    let options = ArrowReaderOptions::new().with_skip_arrow_metadata(true);
    let builder = ParquetRecordBatchStreamBuilder::new_with_options(file, options)
        .await?
        .with_batch_size(BATCH_ROWS);
    let roots = needed(builder.schema().fields(), wanted.fields());
    let projection = ProjectionMask::roots(builder.parquet_schema(), roots);
    let wanted = wanted.clone();
    let rows = builder.with_projection(projection).build()?;
    Ok(rows.map(move |batch| conform(&batch?, &wanted)).boxed())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ArrayRef, BinaryArray};
    use futures::future::BoxFuture;
    use parquet::arrow::{AsyncArrowWriter, async_writer::AsyncFileWriter};

    #[derive(Default)]
    struct Uploads(Vec<usize>);

    impl AsyncFileWriter for Uploads {
        fn write(&mut self, data: bytes::Bytes) -> BoxFuture<'_, parquet::errors::Result<()>> {
            self.0.push(data.len());
            Box::pin(async { Ok(()) })
        }

        fn complete(&mut self) -> BoxFuture<'_, parquet::errors::Result<()>> {
            Box::pin(async { Ok(()) })
        }
    }

    #[tokio::test]
    async fn large_files_upload_as_they_grow() -> Result<()> {
        let mut rng = fastrand::Rng::with_seed(1);
        let values = BinaryArray::from_iter_values((0..BATCH_ROWS).map(|_| {
            let mut value = [0; 1024];
            rng.fill(&mut value);
            value
        }));
        let batch = RecordBatch::try_from_iter([("payload", Arc::new(values) as ArrayRef)])?;
        let mut writer =
            AsyncArrowWriter::try_new(Uploads::default(), batch.schema(), Some(properties()))?;
        for _ in 0..4 {
            for part in pieces(batch.clone())? {
                writer.write(&part).await?;
            }
        }
        writer.finish().await?;
        let sizes = writer.into_inner().0;
        let (last, parts) = sizes.split_last().unwrap();
        // S3 can keep the previous part until it has more data. Closing may send both.
        let close = last + parts.last().unwrap();
        println!("Parquet writes: {sizes:?}, at most {close} bytes at close");
        assert!(parts.iter().sum::<usize>() > 96 << 20);
        assert!(parts.iter().all(|n| *n <= 32 << 20));
        assert!(close <= 32 << 20);
        Ok(())
    }
}
