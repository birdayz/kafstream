//! Deletion vectors: which rows of a data file do not exist anymore. They are bitmaps in Puffin files.

use std::collections::HashMap;

use anyhow::{Context, Result, ensure};
use iceberg::compression::CompressionCodec;
use iceberg::puffin::{Blob, DELETION_VECTOR_V1, PuffinWriter};
use iceberg::spec::{DataContentType, DataFile, DataFileBuilder, DataFileFormat};
use iceberg::table::Table;
use roaring::RoaringTreemap;

use crate::request;

const MAGIC: [u8; 4] = [0xd1, 0xd3, 0x39, 0x64];
/// Every Puffin file starts with these bytes, blobs follow without gaps.
const PUFFIN_HEADER: usize = 4;
/// Reserved field ID of the row position.
const POSITION_FIELD: i32 = 2_147_483_645;

/// Length of magic and bitmap, magic, bitmap, CRC of magic and bitmap.
pub(crate) fn encode(rows: &RoaringTreemap) -> Result<Vec<u8>> {
    let mut out = vec![0; 4];
    out.extend_from_slice(&MAGIC);
    rows.serialize_into(&mut out)?;
    let len = (out.len() - 4) as u32;
    out[..4].copy_from_slice(&len.to_be_bytes());
    let crc = crc32fast::hash(&out[4..]);
    out.extend_from_slice(&crc.to_be_bytes());
    Ok(out)
}

pub(crate) fn decode(blob: &[u8]) -> Result<RoaringTreemap> {
    let (len, rest) = blob
        .split_first_chunk::<4>()
        .context("deletion vector is too short")?;
    let (body, crc) = rest
        .split_last_chunk::<4>()
        .context("deletion vector is too short")?;
    ensure!(
        u32::from_be_bytes(*len) as usize == body.len(),
        "deletion vector has a wrong length"
    );
    ensure!(
        crc32fast::hash(body) == u32::from_be_bytes(*crc),
        "deletion vector has a bad CRC"
    );
    let bitmap = body
        .strip_prefix(&MAGIC)
        .context("deletion vector has a wrong magic number")?;
    Ok(RoaringTreemap::deserialize_from(bitmap)?)
}

/// Writes the deletion vectors of several data files to one Puffin file.
pub(crate) async fn write(
    table: &Table,
    vectors: &[(&str, RoaringTreemap)],
) -> Result<Vec<DataFile>> {
    if vectors.is_empty() {
        return Ok(Vec::new());
    }
    let dir = table.metadata().location().trim_end_matches('/');
    let path = format!("{dir}/data/{}-deletes.puffin", crate::unique());
    let output = table.file_io().new_output(&path)?;
    let mut puffin = request(
        "opening a Puffin file timed out",
        PuffinWriter::new(&output, HashMap::new(), false),
    )
    .await?;
    let mut at = PUFFIN_HEADER;
    let mut places = Vec::with_capacity(vectors.len());
    for (data_file, rows) in vectors {
        let data = encode(rows)?;
        places.push((at, data.len()));
        at += data.len();
        let properties = HashMap::from([
            ("referenced-data-file".to_string(), data_file.to_string()),
            ("cardinality".to_string(), rows.len().to_string()),
        ]);
        let blob = Blob::builder()
            .r#type(DELETION_VECTOR_V1.to_string())
            .fields(vec![POSITION_FIELD])
            // Unknown until the commit, and inherited from the manifest.
            .snapshot_id(-1)
            .sequence_number(-1)
            .data(data)
            .properties(properties)
            .build();
        request(
            "writing a deletion vector timed out",
            puffin.add(blob, CompressionCodec::None),
        )
        .await?;
    }
    let size = request("closing a Puffin file timed out", puffin.close())
        .await?
        .size;
    let entry = |((data_file, rows), (at, len)): (&(&str, RoaringTreemap), (usize, usize))| {
        DataFileBuilder::default()
            .content(DataContentType::PositionDeletes)
            .file_path(path.clone())
            .file_format(DataFileFormat::Puffin)
            .file_size_in_bytes(size)
            .record_count(rows.len())
            .partition_spec_id(table.metadata().default_partition_spec_id())
            .referenced_data_file(Some(data_file.to_string()))
            .content_offset(Some(at as i64))
            .content_size_in_bytes(Some(len as i64))
            .build()
            .context("incomplete entry for a deletion vector")
    };
    vectors.iter().zip(places).map(entry).collect()
}

/// Reads the deletion vector that a manifest entry points to.
pub(crate) async fn read(table: &Table, entry: &DataFile) -> Result<RoaringTreemap> {
    ensure!(
        entry.file_format() == DataFileFormat::Puffin,
        "{}: only deletion vectors are supported, no other delete files",
        entry.file_path()
    );
    let file = request(
        "reading a Puffin file timed out",
        table.file_io().new_input(entry.file_path())?.read(),
    )
    .await?;
    let at = entry.content_offset().context("no offset")? as usize;
    let len = entry.content_size_in_bytes().context("no size")? as usize;
    decode(
        file.get(at..at + len)
            .context("deletion vector is outside of the file")?,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_and_corruption() {
        for rows in [
            vec![],
            vec![0],
            vec![1, 5, 70_000, 5_000_000_000],
            (0..200_000).collect(),
        ] {
            let rows: RoaringTreemap = rows.into_iter().collect();
            let blob = encode(&rows).unwrap();
            assert_eq!(decode(&blob).unwrap(), rows);
            for i in [0, 5, blob.len() - 1] {
                let mut bad = blob.clone();
                bad[i] ^= 1;
                assert!(decode(&bad).is_err());
            }
            assert!(decode(&blob[..blob.len() - 1]).is_err());
        }
    }

    /// Big-endian length and CRC around a little-endian bitmap.
    #[test]
    fn framing() {
        let blob = encode(&[3u64].into_iter().collect()).unwrap();
        assert_eq!(blob[..4], ((blob.len() - 8) as u32).to_be_bytes());
        assert_eq!(blob[4..8], MAGIC);
        // One 32-bit bitmap, for the high bits 0.
        assert_eq!(blob[8..20], [1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
    }
}
