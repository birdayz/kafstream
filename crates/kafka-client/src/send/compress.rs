//! Compression of batches.

use bytes::Bytes;

use super::config::ProducerConfig;
use crate::compression::{CompressFlag, CompressionCodecConfig, Compressor, KafkaCompression};
use crate::{Error, Result};

pub(super) enum Compress {
    None,
    /// With the default level, which is by far the most frequent one. Contains memory for a block.
    Lz4(Vec<u8>),
    Other(Compressor),
}

/// Blocks do not depend on each other, are at most 64 KB large, and have no checksum: Kafka has one for the whole batch. The
/// last byte is a checksum of the two before it.
const LZ4_FRAME: [u8; 7] = [0x04, 0x22, 0x4d, 0x18, 0x60, 0x40, 0x82];
const LZ4_BLOCK: usize = 64 << 10;
/// In front of a block that is not compressed, because that would make it larger.
const LZ4_RAW: u32 = 1 << 31;
const LZ4_DEFAULT_LEVEL: i32 = 9;

impl Compress {
    pub fn new(config: &ProducerConfig) -> Result<Self> {
        let (codec, level) = match config.compression {
            KafkaCompression::None => return Ok(Compress::None),
            KafkaCompression::Lz4
                if config.compression_lz4_level.unwrap_or(LZ4_DEFAULT_LEVEL)
                    == LZ4_DEFAULT_LEVEL =>
            {
                let room = lz4_flex::block::get_maximum_output_size(LZ4_BLOCK);
                return Ok(Compress::Lz4(vec![0; room]));
            }
            KafkaCompression::Gzip => (
                CompressionCodecConfig::gzip(),
                config.compression_gzip_level,
            ),
            KafkaCompression::Snappy => (CompressionCodecConfig::snappy(), None),
            KafkaCompression::Lz4 => (CompressionCodecConfig::lz4(), config.compression_lz4_level),
            KafkaCompression::Zstd => (
                CompressionCodecConfig::zstd(),
                config.compression_zstd_level,
            ),
        };
        let bad = |e: anyhow::Error| Error::Config(e.to_string());
        let codec = match level {
            Some(level) => codec.with_kafka_level(level).map_err(bad)?,
            None => codec,
        };
        let compressor = Compressor::new(&[codec]).map_err(bad)?;
        Ok(compressor.map_or(Compress::None, Compress::Other))
    }

    /// The number of the codec, and the records. They come in pieces, so that nothing has to be copied without need.
    pub fn run(&mut self, raw: Vec<Vec<u8>>) -> Result<(i16, Vec<Bytes>)> {
        match self {
            Compress::None => Ok((0, raw.into_iter().map(Bytes::from).collect())),
            Compress::Lz4(room) => {
                let packed = lz4_frame(&raw, room)?;
                Ok((KafkaCompression::Lz4.to_protocol() as i16, vec![packed]))
            }
            Compress::Other(compressor) => {
                let all = raw.concat();
                let (packed, codec) = compressor
                    .compress(&all, CompressFlag::NONE)
                    .map_err(Error::protocol)?;
                Ok((codec.to_protocol() as i16, vec![packed.into()]))
            }
        }
    }
}

fn lz4_frame(raw: &[Vec<u8>], room: &mut [u8]) -> Result<Bytes> {
    let size: usize = raw.iter().map(Vec::len).sum();
    // Mostly enough, and it can grow.
    let mut out = Vec::with_capacity(size.min(4 * LZ4_BLOCK) / 2 + 32);
    out.extend_from_slice(&LZ4_FRAME);
    for block in raw.iter().flat_map(|piece| piece.chunks(LZ4_BLOCK)) {
        let n = lz4_flex::block::compress_into(block, room).map_err(Error::protocol)?;
        let (size, block) = match n < block.len() {
            true => (n as u32, &room[..n]),
            false => (block.len() as u32 | LZ4_RAW, block),
        };
        out.extend_from_slice(&size.to_le_bytes());
        out.extend_from_slice(block);
    }
    // The end.
    out.extend_from_slice(&[0; 4]);
    Ok(out.into())
}
