// SPDX-License-Identifier: (MIT OR Apache-2.0) AND BSD-3-Clause
//! Kafka RecordBatch compression & decompression codecs (None, Gzip, Snappy/Xerial, LZ4, Zstd).
//!
//! Ported from github.com/twmb/franz-go/pkg/kgo/compression.go
//! and Apache Kafka RecordBatch compression spec.

use std::cell::RefCell;
use std::io::{Read, Write};
use std::str::FromStr;

use anyhow::{Context, Result, bail};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use flate2::read::MultiGzDecoder;
use flate2::write::GzEncoder;
use kafka_protocol::records::Compression;
use lz4_flex::frame::{BlockMode, FrameDecoder, FrameEncoder, FrameInfo};
use thiserror::Error;

const XERIAL_MAGIC: &[u8; 8] = b"\x82SNAPPY\x00";

const SNAPPY_COMP_BUF_RETAIN_BYTES: usize = 2 * 1024 * 1024;
const ZSTD_WINDOW_MAX: u64 = 1 << 27;

/// Maximum decompressed size permitted for a single Kafka RecordBatch (`256 MiB`),
/// protecting against Snappy varint bombs and Gzip/LZ4/Zstd zip bombs.
pub const MAX_DECOMPRESSED_KAFKA_BATCH_BYTES: usize = 256 * 1024 * 1024;

#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum CompressionError {
    #[error("decompressed Kafka batch exceeds limit of {limit} bytes")]
    DecompressedSizeExceeded { limit: usize },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum KafkaCompression {
    #[default]
    None,
    Gzip,
    Snappy,
    Lz4,
    Zstd,
}

impl KafkaCompression {
    /// Kafka added Zstandard in Produce v7 (KIP-110).
    pub(crate) fn oldest_produce(self) -> i16 {
        if self == Self::Zstd { 7 } else { 3 }
    }

    pub fn to_protocol(self) -> Compression {
        match self {
            KafkaCompression::None => Compression::None,
            KafkaCompression::Gzip => Compression::Gzip,
            KafkaCompression::Snappy => Compression::Snappy,
            KafkaCompression::Lz4 => Compression::Lz4,
            KafkaCompression::Zstd => Compression::Zstd,
        }
    }

    pub fn from_protocol(c: Compression) -> Self {
        match c {
            Compression::None => KafkaCompression::None,
            Compression::Gzip => KafkaCompression::Gzip,
            Compression::Snappy => KafkaCompression::Snappy,
            Compression::Lz4 => KafkaCompression::Lz4,
            Compression::Zstd => KafkaCompression::Zstd,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            KafkaCompression::None => "none",
            KafkaCompression::Gzip => "gzip",
            KafkaCompression::Snappy => "snappy",
            KafkaCompression::Lz4 => "lz4",
            KafkaCompression::Zstd => "zstd",
        }
    }
}

impl FromStr for KafkaCompression {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self> {
        match s.to_ascii_lowercase().as_str() {
            "" | "none" => Ok(KafkaCompression::None),
            "gzip" => Ok(KafkaCompression::Gzip),
            "snappy" => Ok(KafkaCompression::Snappy),
            "lz4" => Ok(KafkaCompression::Lz4),
            "zstd" => Ok(KafkaCompression::Zstd),
            other => bail!("unknown Kafka compression codec: {other:?}"),
        }
    }
}

/// Custom compressor callback for `kafka_protocol::records::RecordBatchEncoder::encode_with_custom_compression`.
pub fn compress_record_batch(
    uncompressed: &mut BytesMut,
    out: &mut BytesMut,
    compression: Compression,
) -> Result<()> {
    match compression {
        Compression::None => {
            out.extend_from_slice(uncompressed);
            Ok(())
        }
        Compression::Gzip => {
            let mut encoder = GzEncoder::new(out.writer(), flate2::Compression::default());
            encoder
                .write_all(uncompressed)
                .context("gzip compress record batch")?;
            encoder.finish().context("gzip finish record batch")?;
            Ok(())
        }
        Compression::Snappy => {
            let max_len = snap::raw::max_compress_len(uncompressed.len());
            SNAPPY_COMP_BUF.with(|buf| -> Result<()> {
                let mut scratch = buf.borrow_mut();
                if scratch.len() < max_len {
                    scratch.resize(max_len, 0);
                }
                let actual = SNAPPY_ENCODER
                    .with(|enc| {
                        enc.borrow_mut()
                            .compress(uncompressed, &mut scratch[..max_len])
                    })
                    .context("snappy compress record batch")?;
                out.extend_from_slice(&scratch[..actual]);
                if scratch.capacity() > SNAPPY_COMP_BUF_RETAIN_BYTES {
                    *scratch = Vec::new();
                }
                Ok(())
            })
        }
        Compression::Lz4 => {
            let mut frame_info = FrameInfo::new();
            frame_info.block_mode = BlockMode::Independent;
            let mut encoder = FrameEncoder::with_frame_info(frame_info, out.writer());
            encoder
                .write_all(uncompressed)
                .context("lz4 compress record batch")?;
            encoder.finish().context("lz4 finish record batch")?;
            Ok(())
        }
        Compression::Zstd => {
            zstd::stream::copy_encode(&uncompressed[..], out.writer(), 3)
                .context("zstd compress record batch")?;
            Ok(())
        }
    }
}

/// Custom decompressor callback for `kafka_protocol::records::RecordBatchDecoder::decode_with_custom_compression`.
pub fn decompress_record_batch(compressed: &mut Bytes, compression: Compression) -> Result<Bytes> {
    decompress_record_batch_with_limit(compressed, compression, MAX_DECOMPRESSED_KAFKA_BATCH_BYTES)
}

/// Decompresses a Kafka RecordBatch payload while enforcing `max_bytes` as a hard upper bound on
/// the decompressed output size before allocating large buffers.
pub fn decompress_record_batch_with_limit(
    compressed: &mut Bytes,
    compression: Compression,
    max_bytes: usize,
) -> Result<Bytes> {
    let raw = compressed.copy_to_bytes(compressed.remaining());
    match compression {
        Compression::None => {
            if raw.len() > max_bytes {
                return Err(CompressionError::DecompressedSizeExceeded { limit: max_bytes }.into());
            }
            Ok(raw)
        }
        Compression::Gzip => {
            let cap = raw
                .len()
                .saturating_mul(4)
                .min(4 * 1024 * 1024)
                .min(max_bytes);
            let mut out = Vec::with_capacity(cap);
            read_bounded(MultiGzDecoder::new(&raw[..]), max_bytes, &mut out, "gzip")?;
            Ok(Bytes::from(out))
        }
        Compression::Snappy => decompress_snappy(&raw, max_bytes),
        Compression::Lz4 => {
            let cap = raw
                .len()
                .saturating_mul(4)
                .min(4 * 1024 * 1024)
                .min(max_bytes);
            let mut out = Vec::with_capacity(cap);
            decompress_lz4(&raw, max_bytes, &mut out)?;
            Ok(Bytes::from(out))
        }
        Compression::Zstd => decompress_zstd(&raw, max_bytes),
    }
}

pub(crate) fn read_bounded<R: Read>(
    reader: R,
    max_bytes: usize,
    out: &mut Vec<u8>,
    codec: &str,
) -> Result<()> {
    let start = out.len();
    let remaining = max_bytes.saturating_sub(start);
    let mut limited = reader.take((remaining as u64).saturating_add(1));
    limited
        .read_to_end(out)
        .with_context(|| format!("{codec} decompress record batch"))?;
    if out.len() - start > remaining {
        return Err(CompressionError::DecompressedSizeExceeded { limit: max_bytes }.into());
    }
    Ok(())
}

fn decompress_lz4(src: &[u8], max_bytes: usize, out: &mut Vec<u8>) -> Result<()> {
    read_bounded(FrameDecoder::new(lz4_frame(src)?), max_bytes, out, "lz4")
}

pub(crate) fn lz4_frame(src: &[u8]) -> Result<&[u8]> {
    // Kafka uses one frame, with independent blocks and no external dictionary. FrameDecoder alone
    // accepts a missing end mark, so locate it before decoding.
    let [0x04, 0x22, 0x4d, 0x18, flg, bd, ..] = *src else {
        bail!("invalid LZ4 frame header");
    };
    if flg & 0xe3 != 0x60 {
        bail!("unsupported LZ4 frame flags");
    }
    let block_size = match bd {
        0x40 => 64 << 10,
        0x50 => 256 << 10,
        0x60 => 1 << 20,
        0x70 => 4 << 20,
        _ => bail!("invalid LZ4 maximum block size"),
    };
    let mut pos = 7 + if flg & 8 == 0 { 0 } else { 8 };
    let block_checksum_len = if flg & 16 == 0 { 0 } else { 4 };
    loop {
        let len = src
            .get(pos..)
            .and_then(|b| b.first_chunk::<4>())
            .ok_or_else(|| anyhow::anyhow!("truncated LZ4 frame"))?;
        let len = u32::from_le_bytes(*len) & 0x7fff_ffff;
        pos += 4;
        if len == 0 {
            pos += if flg & 4 == 0 { 0 } else { 4 };
            break;
        }
        if len > block_size {
            bail!("invalid LZ4 block size");
        }
        pos = pos
            .checked_add(len as usize + block_checksum_len)
            .ok_or_else(|| anyhow::anyhow!("invalid LZ4 block size"))?;
    }
    src.get(..pos)
        .ok_or_else(|| anyhow::anyhow!("truncated LZ4 frame"))
}

thread_local! {
    static SNAPPY_DECODER: RefCell<snap::raw::Decoder> =
        RefCell::new(snap::raw::Decoder::new());
    static SNAPPY_ENCODER: RefCell<snap::raw::Encoder> =
        RefCell::new(snap::raw::Encoder::new());
    static SNAPPY_COMP_BUF: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
    static ZSTD_DCTX: RefCell<zstd::zstd_safe::DCtx<'static>> =
        RefCell::new(zstd::zstd_safe::DCtx::create());
}

fn decompress_zstd_into(mut raw: &[u8], max_bytes: usize, out: &mut Vec<u8>) -> Result<()> {
    use zstd::zstd_safe::{find_frame_compressed_size, get_error_name, get_frame_content_size};

    let error = || CompressionError::DecompressedSizeExceeded { limit: max_bytes };
    let mut remaining = max_bytes;
    ZSTD_DCTX.with(|cell| {
        let mut dctx = cell.borrow_mut();
        while !raw.is_empty() {
            let declared = get_frame_content_size(raw)
                .map_err(|_| anyhow::anyhow!("invalid zstd frame header"))?;
            if declared.is_some_and(|size| size > remaining as u64) {
                return Err(error().into());
            }
            let size = find_frame_compressed_size(raw)
                .map_err(|code| anyhow::anyhow!("invalid zstd frame: {}", get_error_name(code)))?;
            let (frame, tail) = raw
                .split_at_checked(size)
                .ok_or_else(|| anyhow::anyhow!("truncated zstd frame"))?;
            raw = tail;
            if !frame.starts_with(&[0x28, 0xb5, 0x2f, 0xfd]) {
                // Zstd also permits skippable frames, which carry no output.
                continue;
            }
            let window = if frame[4] & 0x20 != 0 {
                // A single-segment frame uses its content size as the window.
                declared.unwrap_or(0)
            } else {
                let desc = frame[5];
                let base = 1_u64 << (10 + (desc >> 3));
                base + (base >> 3) * u64::from(desc & 7)
            };
            if window > ZSTD_WINDOW_MAX {
                bail!("zstd frame window exceeds 128 MiB");
            }
            let start = out.len();
            // Bulk decoding uses the output for its window, not a separately allocated window
            // of the size named by the frame. Only grow the output when the decoder needs it.
            let mut size = (declared.unwrap_or(64 * 1024) as usize)
                .min(64 * 1024)
                .min(remaining);
            loop {
                if size > out.capacity() - start {
                    let reserve = out
                        .capacity()
                        .saturating_mul(2)
                        .saturating_sub(start)
                        .max(size)
                        .min(remaining);
                    out.try_reserve_exact(reserve)
                        .context("zstd output buffer")?;
                }
                let spare = out.capacity() - start;
                let (decoded, capacity) = if spare > remaining {
                    // A reused buffer can have room from a previous call with a higher limit.
                    out.resize(start + size, 0);
                    let decoded = dctx.decompress(&mut out[start..], frame);
                    out.truncate(start + decoded.unwrap_or(0));
                    (decoded, size)
                } else {
                    let mut dst = std::io::Cursor::new(&mut *out);
                    dst.set_position(start as u64);
                    (dctx.decompress(&mut dst, frame), spare)
                };
                match decoded {
                    Ok(written) => {
                        remaining -= written;
                        break;
                    }
                    Err(code) if get_error_name(code) == "Destination buffer is too small" => {
                        if capacity >= remaining {
                            return Err(error().into());
                        }
                        size = capacity.saturating_mul(2).max(1).min(remaining);
                    }
                    Err(code) => bail!("zstd decompress record batch: {}", get_error_name(code)),
                }
            }
        }
        Ok(())
    })
}

/// Max theoretical expansion ratio for valid Snappy blocks (3-byte copy tag -> 64 bytes < 22x).
/// Using 32x as a safe upper bound prevents a 5-byte corrupt varint header from pre-allocating 256 MiB.
const SNAPPY_MAX_EXPANSION_RATIO: usize = 32;
const INITIAL_DECOMPRESS_CAP: usize = 4 * 1024 * 1024;

fn snappy_raw_decompress_into(src: &[u8], max_bytes: usize, out: &mut Vec<u8>) -> Result<()> {
    let dec_len = snap::raw::decompress_len(src).context("snappy raw decompress_len")?;
    if dec_len > max_bytes {
        return Err(CompressionError::DecompressedSizeExceeded { limit: max_bytes }.into());
    }
    let start = out.len();
    let new_len = start
        .checked_add(dec_len)
        .ok_or(CompressionError::DecompressedSizeExceeded { limit: max_bytes })?;
    if new_len > max_bytes {
        return Err(CompressionError::DecompressedSizeExceeded { limit: max_bytes }.into());
    }
    if dec_len > src.len().saturating_mul(SNAPPY_MAX_EXPANSION_RATIO) {
        bail!(
            "corrupt snappy block: declared length {dec_len} exceeds maximum expansion of {} input bytes",
            src.len()
        );
    }
    out.resize(new_len, 0);
    let actual = SNAPPY_DECODER
        .with(|dec| dec.borrow_mut().decompress(src, &mut out[start..]))
        .context("snappy raw decompress")?;
    out.truncate(start + actual);
    Ok(())
}

fn decompress_zstd(raw: &[u8], max_bytes: usize) -> Result<Bytes> {
    let cap = raw
        .len()
        .saturating_mul(4)
        .min(INITIAL_DECOMPRESS_CAP)
        .min(max_bytes);
    let mut out = Vec::with_capacity(cap);
    decompress_zstd_into(raw, max_bytes, &mut out)?;
    Ok(Bytes::from(out))
}

fn decompress_snappy(src: &[u8], max_bytes: usize) -> Result<Bytes> {
    let cap = src
        .len()
        .saturating_mul(4)
        .min(INITIAL_DECOMPRESS_CAP)
        .min(max_bytes);
    let mut out = Vec::with_capacity(cap);
    if src.len() >= 16 && &src[..8] == XERIAL_MAGIC {
        xerial_decode_into(&mut out, src, max_bytes)?;
    } else {
        snappy_raw_decompress_into(src, max_bytes, &mut out)?;
    }
    Ok(Bytes::from(out))
}

/// Ported from `kgo.CompressionCodec` / `kgo.CompressionCodecType`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompressionCodecConfig {
    pub codec: i8,
    pub level: i32,
}

impl CompressionCodecConfig {
    pub fn none() -> Self {
        Self { codec: 0, level: 0 }
    }
    pub fn gzip() -> Self {
        Self {
            codec: 1,
            level: -1,
        }
    }
    pub fn snappy() -> Self {
        Self { codec: 2, level: 0 }
    }
    pub fn lz4() -> Self {
        Self { codec: 3, level: 9 }
    }
    pub fn zstd() -> Self {
        Self { codec: 4, level: 3 }
    }
    pub fn with_level(mut self, level: i32) -> Self {
        self.level = level;
        self
    }
    /// Set a compression level with Kafka's producer configuration bounds (KIP-390).
    pub fn with_kafka_level(self, level: i32) -> Result<Self> {
        let valid = match self.codec_type() {
            Some(KafkaCompression::Gzip) => level == -1 || (1..=9).contains(&level),
            Some(KafkaCompression::Lz4) => (1..=17).contains(&level),
            Some(KafkaCompression::Zstd) => (-131_072..=22).contains(&level),
            _ => false,
        };
        if !valid {
            bail!(
                "invalid Kafka compression level {level} for codec {}",
                self.codec
            );
        }
        Ok(self.with_level(level))
    }

    pub fn codec_type(self) -> Option<KafkaCompression> {
        match self.codec {
            0 => Some(KafkaCompression::None),
            1 => Some(KafkaCompression::Gzip),
            2 => Some(KafkaCompression::Snappy),
            3 => Some(KafkaCompression::Lz4),
            4 => Some(KafkaCompression::Zstd),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CompressFlag(pub u8);

impl CompressFlag {
    pub const NONE: Self = Self(0);
    pub const DISABLE_ZSTD: Self = Self(1);
}

#[derive(Debug, Clone)]
enum CompiledCodec {
    None,
    Gzip(flate2::Compression),
    Snappy,
    Lz4(u32),
    Zstd(i32),
}

/// Ported from `kgo.DefaultCompressor`.
#[derive(Debug, Clone)]
pub struct Compressor {
    codecs: Vec<CompiledCodec>,
}

impl Compressor {
    pub fn new(codecs: &[CompressionCodecConfig]) -> Result<Option<Self>> {
        if codecs.is_empty() {
            return Ok(None);
        }
        let mut compiled = Vec::with_capacity(codecs.len());
        for c in codecs {
            let kt = c
                .codec_type()
                .ok_or_else(|| anyhow::anyhow!("unknown compression codec {}", c.codec))?;
            match kt {
                KafkaCompression::None => {
                    // Matches franz-go: CodecNone stops considering further codecs.
                    if compiled.is_empty() {
                        return Ok(None);
                    }
                    compiled.push(CompiledCodec::None);
                    break;
                }
                KafkaCompression::Gzip => {
                    let lvl = if (1..=9).contains(&c.level) {
                        flate2::Compression::new(c.level as u32)
                    } else {
                        flate2::Compression::default()
                    };
                    compiled.push(CompiledCodec::Gzip(lvl));
                }
                KafkaCompression::Snappy => {
                    compiled.push(CompiledCodec::Snappy);
                }
                KafkaCompression::Lz4 => {
                    let lvl = if (1..=17).contains(&c.level) {
                        c.level as u32
                    } else {
                        9
                    };
                    compiled.push(CompiledCodec::Lz4(lvl));
                }
                KafkaCompression::Zstd => {
                    let lvl = if (-131_072..=22).contains(&c.level) {
                        c.level
                    } else {
                        3
                    };
                    compiled.push(CompiledCodec::Zstd(lvl));
                }
            }
        }
        Ok(Some(Self { codecs: compiled }))
    }

    pub fn compress(&self, src: &[u8], flags: CompressFlag) -> Result<(Vec<u8>, KafkaCompression)> {
        for c in &self.codecs {
            match c {
                CompiledCodec::None => return Ok((src.to_vec(), KafkaCompression::None)),
                CompiledCodec::Gzip(lvl) => {
                    let mut out = Vec::new();
                    let mut enc = GzEncoder::new(&mut out, *lvl);
                    enc.write_all(src).context("gzip compress")?;
                    enc.finish().context("gzip finish")?;
                    return Ok((out, KafkaCompression::Gzip));
                }
                CompiledCodec::Snappy => {
                    let max_len = snap::raw::max_compress_len(src.len());
                    let mut out = vec![0u8; max_len];
                    let n = SNAPPY_ENCODER
                        .with(|enc| enc.borrow_mut().compress(src, &mut out))
                        .context("snappy compress")?;
                    out.truncate(n);
                    return Ok((out, KafkaCompression::Snappy));
                }
                CompiledCodec::Lz4(level) if *level != 9 => {
                    let mut out = Vec::new();
                    // Kafka uses fast compression at its default (9), and HC otherwise.
                    // The native HC implementation has its own internal ceiling.
                    let mut enc = lz4::EncoderBuilder::new()
                        .block_mode(lz4::BlockMode::Independent)
                        .checksum(lz4::ContentChecksum::NoChecksum)
                        .level((*level).max(3))
                        .build(&mut out)
                        .context("lz4 start record batch")?;
                    enc.write_all(src).context("lz4 compress")?;
                    enc.finish().1.context("lz4 finish")?;
                    return Ok((out, KafkaCompression::Lz4));
                }
                CompiledCodec::Lz4(_) => {
                    let mut frame_info = FrameInfo::new();
                    frame_info.block_mode = BlockMode::Independent;
                    let mut out = Vec::new();
                    let mut enc = FrameEncoder::with_frame_info(frame_info, &mut out);
                    enc.write_all(src).context("lz4 compress")?;
                    enc.finish().context("lz4 finish")?;
                    return Ok((out, KafkaCompression::Lz4));
                }
                CompiledCodec::Zstd(lvl) => {
                    if (flags.0 & CompressFlag::DISABLE_ZSTD.0) != 0 {
                        continue;
                    }
                    let mut out = Vec::new();
                    zstd::stream::copy_encode(src, &mut out, *lvl).context("zstd compress")?;
                    return Ok((out, KafkaCompression::Zstd));
                }
            }
        }
        Ok((src.to_vec(), KafkaCompression::None))
    }
}

/// Ported from `kgo.PoolDecompressBytes`.
pub trait DecompressPool: Send + Sync {
    fn get_decompress_bytes(&self, compressed: &[u8], codec: KafkaCompression) -> Vec<u8>;
    fn put_decompress_bytes(&self, buf: Vec<u8>);
}

/// Ported from `kgo.DefaultDecompressor`.
#[derive(Debug, Default, Clone, Copy)]
pub struct Decompressor;

impl Decompressor {
    pub fn decompress(&self, src: &[u8], codec: KafkaCompression) -> Result<Vec<u8>> {
        self.decompress_with_limit(src, codec, MAX_DECOMPRESSED_KAFKA_BATCH_BYTES, None)
    }

    pub fn decompress_with_limit(
        &self,
        src: &[u8],
        codec: KafkaCompression,
        max_bytes: usize,
        pool: Option<&dyn DecompressPool>,
    ) -> Result<Vec<u8>> {
        if let Some(p) = pool {
            let mut buf = p.get_decompress_bytes(src, codec);
            let orig_len = buf.len();
            let orig_cap = buf.capacity();
            buf.clear();
            let res = decompress_into(src, codec, max_bytes, &mut buf);
            match res {
                Ok(()) => Ok(buf),
                Err(e) => {
                    // Zero the pool's slice through its original capacity before returning it.
                    let zero_len = orig_cap.max(buf.capacity());
                    buf.resize(zero_len, 0);
                    buf.fill(0);
                    buf.truncate(orig_len);
                    p.put_decompress_bytes(buf);
                    Err(e)
                }
            }
        } else {
            let mut b = Bytes::copy_from_slice(src);
            let out = decompress_record_batch_with_limit(&mut b, codec.to_protocol(), max_bytes)?;
            Ok(out.to_vec())
        }
    }
}

pub(crate) fn decompress_into(
    src: &[u8],
    codec: KafkaCompression,
    max_bytes: usize,
    out: &mut Vec<u8>,
) -> Result<()> {
    match codec {
        KafkaCompression::None => {
            if src.len() > max_bytes {
                return Err(CompressionError::DecompressedSizeExceeded { limit: max_bytes }.into());
            }
            out.extend_from_slice(src);
            Ok(())
        }
        KafkaCompression::Gzip => read_bounded(MultiGzDecoder::new(src), max_bytes, out, "gzip"),
        KafkaCompression::Snappy => {
            if src.len() >= 16 && &src[..8] == XERIAL_MAGIC {
                xerial_decode_into(out, src, max_bytes)
            } else {
                snappy_raw_decompress_into(src, max_bytes, out)
            }
        }
        KafkaCompression::Lz4 => decompress_lz4(src, max_bytes, out),
        KafkaCompression::Zstd => decompress_zstd_into(src, max_bytes, out),
    }
}

/// Ported from `kgo.xerialDecode`.
pub fn xerial_decode(dst: Option<Vec<u8>>, src: &[u8], max_bytes: usize) -> Result<Vec<u8>> {
    let mut out = dst.unwrap_or_default();
    out.clear();
    xerial_decode_into(&mut out, src, max_bytes)?;
    Ok(out)
}

fn xerial_decode_into(out: &mut Vec<u8>, src: &[u8], max_bytes: usize) -> Result<()> {
    if src.len() < 16 || &src[..8] != XERIAL_MAGIC {
        bail!("invalid xerial snappy header");
    }
    let mut rem = &src[16..];
    if rem.is_empty() {
        bail!("xerial snappy stream has no chunks");
    }
    SNAPPY_DECODER.with(|dec| {
        let mut dec = dec.borrow_mut();
        while !rem.is_empty() {
            if rem.len() < 4 {
                bail!("malformed xerial snappy chunk header");
            }
            let size = u32::from_be_bytes([rem[0], rem[1], rem[2], rem[3]]) as usize;
            rem = &rem[4..];
            if rem.len() < size {
                bail!(
                    "truncated xerial snappy chunk: expected {size}, got {}",
                    rem.len()
                );
            }
            let chunk = &rem[..size];
            rem = &rem[size..];
            let dec_len = snap::raw::decompress_len(chunk).context("snappy xerial chunk len")?;
            let start = out.len();
            let new_len = start
                .checked_add(dec_len)
                .ok_or(CompressionError::DecompressedSizeExceeded { limit: max_bytes })?;
            if new_len > max_bytes {
                return Err(CompressionError::DecompressedSizeExceeded { limit: max_bytes }.into());
            }
            if dec_len > chunk.len().saturating_mul(SNAPPY_MAX_EXPANSION_RATIO) {
                bail!(
                    "corrupt xerial snappy chunk: declared length {dec_len} exceeds maximum expansion of {} input bytes",
                    chunk.len()
                );
            }
            out.resize(new_len, 0);
            let actual = dec
                .decompress(chunk, &mut out[start..])
                .context("snappy xerial chunk decompress")?;
            out.truncate(start + actual);
        }
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Java: GzipCompressionTest.testCompressionDecompression, NoCompressionTest.testCompressionDecompression, SnappyCompressionTest.testCompressionDecompression, ZstdCompressionTest.testCompressionDecompression
    #[test]
    fn kafka_compression_roundtrips() {
        let data = b"data".repeat(256);
        for codec in [
            Compression::None,
            Compression::Gzip,
            Compression::Snappy,
            Compression::Zstd,
        ] {
            let mut raw = BytesMut::from(data.as_slice());
            let mut wire = BytesMut::new();
            compress_record_batch(&mut raw, &mut wire, codec).unwrap();
            if codec == Compression::Zstd {
                assert!(matches!(
                    zstd::zstd_safe::get_frame_content_size(&wire),
                    Ok(None)
                ));
            }
            assert_eq!(
                decompress_record_batch(&mut wire.freeze(), codec).unwrap(),
                data
            );
        }
    }

    /// Java: GzipCompressionTest.testLevelValidator, Lz4CompressionTest.testCompressionLevels, ZstdCompressionTest.testCompressionLevels
    #[test]
    fn kafka_level_bounds() {
        for (c, allowed, denied) in [
            (
                CompressionCodecConfig::gzip(),
                &[-1, 1, 9][..],
                &[-2, 0, 10][..],
            ),
            (CompressionCodecConfig::lz4(), &[1, 9, 17], &[0, 18]),
            (
                CompressionCodecConfig::zstd(),
                &[-131_072, 0, 3, 22],
                &[-131_073, 23],
            ),
        ] {
            for level in allowed {
                assert_eq!(c.with_kafka_level(*level).unwrap().level, *level);
            }
            for level in denied {
                assert!(c.with_kafka_level(*level).is_err());
            }
        }
    }

    /// Java: Lz4CompressionTest.testCompressionDecompression, GzipCompressionTest.testCompressionLevels
    #[test]
    fn kafka_compression_levels_roundtrip() {
        let data = b"data".repeat(32_768);
        for (c, levels) in [
            (CompressionCodecConfig::gzip(), &[-1, 1, 9][..]),
            (CompressionCodecConfig::lz4(), &[1, 9, 17]),
            (CompressionCodecConfig::zstd(), &[-7, 3, 22]),
        ] {
            for level in levels {
                let c = c.with_kafka_level(*level).unwrap();
                let (wire, codec) = Compressor::new(&[c])
                    .unwrap()
                    .unwrap()
                    .compress(&data, CompressFlag::NONE)
                    .unwrap();
                assert_eq!(Some(codec), c.codec_type());
                assert_eq!(Decompressor.decompress(&wire, codec).unwrap(), data);
            }
        }
    }

    /// Java: Lz4CompressionTest.testHeaderPrematureEnd, Lz4CompressionTest.testNotSupported, Lz4CompressionTest.testBadFrameChecksum, Lz4CompressionTest.testBadBlockSize
    #[test]
    fn lz4_rejects_bad_frames() {
        let mut frame_info = FrameInfo::new();
        frame_info.block_checksums = true;
        let mut encoder = FrameEncoder::with_frame_info(frame_info, Vec::new());
        let data = b"data".repeat(256);
        encoder.write_all(&data).unwrap();
        let good = encoder.finish().unwrap();
        let mut out = Vec::new();
        decompress_lz4(&good, usize::MAX, &mut out).unwrap();
        assert_eq!(out, data);
        for (offset, value) in [
            (0, 0),
            (4, good[4] | 1),
            (6, good[6] ^ 0xff),
            (10, 0x40),
            (good.len() - 5, good[good.len() - 5] ^ 1),
        ] {
            let mut bad = good.clone();
            bad[offset] = value;
            assert!(
                decompress_lz4(&bad, usize::MAX, &mut Vec::new()).is_err(),
                "byte {offset}"
            );
        }
        for len in [2, good.len() - 4, good.len() - 1] {
            assert!(
                decompress_lz4(&good[..len], usize::MAX, &mut Vec::new()).is_err(),
                "length {len}"
            );
        }
    }

    #[test]
    fn test_roundtrip_all_codecs() {
        let payload = b"hello kafka record batch compression test payload repeated repeated";
        for codec in [
            Compression::None,
            Compression::Gzip,
            Compression::Snappy,
            Compression::Lz4,
            Compression::Zstd,
        ] {
            let mut src = BytesMut::from(&payload[..]);
            let mut compressed = BytesMut::new();
            compress_record_batch(&mut src, &mut compressed, codec).unwrap();

            let mut comp_bytes = compressed.freeze();
            let decompressed = decompress_record_batch(&mut comp_bytes, codec).unwrap();
            assert_eq!(decompressed.as_ref(), &payload[..], "codec {codec:?}");
        }
    }

    #[test]
    fn test_xerial_snappy_decode() {
        let chunk1 = snap::raw::Encoder::new().compress_vec(b"hello ").unwrap();
        let chunk2 = snap::raw::Encoder::new().compress_vec(b"xerial").unwrap();
        let mut xerial = Vec::new();
        xerial.extend_from_slice(XERIAL_MAGIC);
        xerial.extend_from_slice(&1u32.to_be_bytes());
        xerial.extend_from_slice(&1u32.to_be_bytes());
        xerial.extend_from_slice(&(chunk1.len() as u32).to_be_bytes());
        xerial.extend_from_slice(&chunk1);
        xerial.extend_from_slice(&(chunk2.len() as u32).to_be_bytes());
        xerial.extend_from_slice(&chunk2);

        let mut buf = Bytes::from(xerial);
        let dec = decompress_record_batch(&mut buf, Compression::Snappy).unwrap();
        assert_eq!(dec.as_ref(), b"hello xerial");
    }

    #[test]
    fn test_snappy_4gib_varint_bomb_rejected() {
        // 5-byte Snappy header claiming u32::MAX (4 GiB) decompressed length.
        let bomb = Bytes::from_static(&[0xff, 0xff, 0xff, 0xff, 0x0f]);
        let mut buf = bomb.clone();
        let err = decompress_record_batch(&mut buf, Compression::Snappy).unwrap_err();
        assert_eq!(
            err.downcast_ref::<CompressionError>(),
            Some(&CompressionError::DecompressedSizeExceeded {
                limit: MAX_DECOMPRESSED_KAFKA_BATCH_BYTES
            })
        );

        // Same bomb wrapped inside a Xerial Snappy chunk.
        let mut xerial = Vec::new();
        xerial.extend_from_slice(XERIAL_MAGIC);
        xerial.extend_from_slice(&1u32.to_be_bytes());
        xerial.extend_from_slice(&1u32.to_be_bytes());
        xerial.extend_from_slice(&(bomb.len() as u32).to_be_bytes());
        xerial.extend_from_slice(&bomb);
        let mut xbuf = Bytes::from(xerial);
        let err = decompress_record_batch(&mut xbuf, Compression::Snappy).unwrap_err();
        assert_eq!(
            err.downcast_ref::<CompressionError>(),
            Some(&CompressionError::DecompressedSizeExceeded {
                limit: MAX_DECOMPRESSED_KAFKA_BATCH_BYTES
            })
        );
    }

    #[test]
    fn test_xerial_snappy_cumulative_size_limit() {
        let chunk1 = snap::raw::Encoder::new()
            .compress_vec(&vec![b'a'; 600])
            .unwrap();
        let chunk2 = snap::raw::Encoder::new()
            .compress_vec(&vec![b'b'; 600])
            .unwrap();
        let mut xerial = Vec::new();
        xerial.extend_from_slice(XERIAL_MAGIC);
        xerial.extend_from_slice(&1u32.to_be_bytes());
        xerial.extend_from_slice(&1u32.to_be_bytes());
        xerial.extend_from_slice(&(chunk1.len() as u32).to_be_bytes());
        xerial.extend_from_slice(&chunk1);
        xerial.extend_from_slice(&(chunk2.len() as u32).to_be_bytes());
        xerial.extend_from_slice(&chunk2);

        let mut buf = Bytes::from(xerial);
        let err =
            decompress_record_batch_with_limit(&mut buf, Compression::Snappy, 1024).unwrap_err();
        assert_eq!(
            err.downcast_ref::<CompressionError>(),
            Some(&CompressionError::DecompressedSizeExceeded { limit: 1024 })
        );
    }

    #[test]
    fn test_gzip_lz4_zstd_zip_bombs_rejected() {
        let zeros = vec![0u8; 64 * 1024];
        for codec in [Compression::Gzip, Compression::Lz4, Compression::Zstd] {
            let mut src = BytesMut::from(&zeros[..]);
            let mut compressed = BytesMut::new();
            compress_record_batch(&mut src, &mut compressed, codec).unwrap();
            let comp = compressed.freeze();

            let mut buf = comp.clone();
            let err = decompress_record_batch_with_limit(&mut buf, codec, 1024).unwrap_err();
            assert_eq!(
                err.downcast_ref::<CompressionError>(),
                Some(&CompressionError::DecompressedSizeExceeded { limit: 1024 }),
                "codec {codec:?}"
            );
        }

        // Real Zstd frame claiming > 256 MiB content size is rejected by default limit before allocation.
        let mut frame = Vec::new();
        // Zstd magic (0xFD2FB528 LE), Frame_Header_Descriptor (0xE0: FCS_Flag=3 -> 8-byte FCS, single segment),
        // Frame_Content_Size = MAX_DECOMPRESSED_KAFKA_BATCH_BYTES + 1
        frame.extend_from_slice(&0xFD2F_B528u32.to_le_bytes());
        frame.push(0xE0);
        frame.extend_from_slice(&((MAX_DECOMPRESSED_KAFKA_BATCH_BYTES as u64) + 1).to_le_bytes());
        let mut zbuf = Bytes::from(frame);
        let err = decompress_record_batch(&mut zbuf, Compression::Zstd).unwrap_err();
        assert_eq!(
            err.downcast_ref::<CompressionError>(),
            Some(&CompressionError::DecompressedSizeExceeded {
                limit: MAX_DECOMPRESSED_KAFKA_BATCH_BYTES
            })
        );
    }

    #[test]
    fn test_gzip_multi_member_decode_and_limit() {
        let mut m1 = GzEncoder::new(Vec::new(), flate2::Compression::default());
        m1.write_all(b"hello ").unwrap();
        let b1 = m1.finish().unwrap();

        let mut m2 = GzEncoder::new(Vec::new(), flate2::Compression::default());
        m2.write_all(b"multi-member gzip").unwrap();
        let b2 = m2.finish().unwrap();

        let mut combined = Vec::with_capacity(b1.len() + b2.len());
        combined.extend_from_slice(&b1);
        combined.extend_from_slice(&b2);

        let mut buf = Bytes::from(combined.clone());
        let dec = decompress_record_batch(&mut buf, Compression::Gzip).unwrap();
        assert_eq!(dec.as_ref(), b"hello multi-member gzip");

        let mut limited_buf = Bytes::from(combined);
        let err = decompress_record_batch_with_limit(&mut limited_buf, Compression::Gzip, 10)
            .unwrap_err();
        assert_eq!(
            err.downcast_ref::<CompressionError>(),
            Some(&CompressionError::DecompressedSizeExceeded { limit: 10 })
        );
    }

    #[test]
    fn zstd_does_not_allocate_the_window_named_by_a_small_frame() {
        // Streaming Zstd, no content size, a 128 MiB window, one four-byte raw block.
        let mut frame = vec![0x28, 0xb5, 0x2f, 0xfd, 0, (27 - 10) << 3, 0x21, 0, 0];
        frame.extend_from_slice(b"data");
        let mut out = Vec::new();
        decompress_zstd_into(&frame, 16, &mut out).unwrap();
        assert_eq!(out, b"data");
        assert!(out.capacity() <= 16);
        let mut reused = Vec::with_capacity(4096);
        let error = decompress_zstd_into(&frame, 3, &mut reused).unwrap_err();
        assert_eq!(
            error.downcast_ref::<CompressionError>(),
            Some(&CompressionError::DecompressedSizeExceeded { limit: 3 })
        );
        assert!(reused.is_empty());
        frame[5] += 1;
        assert!(decompress_zstd_into(&frame, usize::MAX, &mut Vec::new()).is_err());

        // The size in a single-segment header cannot cause a large reservation either.
        let mut bogus = vec![0x28, 0xb5, 0x2f, 0xfd, 0xa0];
        bogus.extend_from_slice(&(128_u32 * 1024 * 1024).to_le_bytes());
        bogus.extend_from_slice(&frame[6..]);
        let mut out = Vec::new();
        assert!(decompress_zstd_into(&bogus, 256 << 20, &mut out).is_err());
        assert!(out.capacity() <= 64 * 1024);
    }

    #[test]
    fn zstd_dctx_reuse_preserves_max_bytes_and_multiframe() {
        let f1 = zstd::bulk::compress(b"first-frame-payload-", 1).unwrap();
        let f2 = zstd::bulk::compress(b"second-frame-payload!", 1).unwrap();
        let mut combined = Vec::with_capacity(f1.len() + f2.len());
        combined.extend_from_slice(&f1);
        combined.extend_from_slice(&f2);

        for _ in 0..5 {
            let mut b = Bytes::from(combined.clone());
            let out = decompress_record_batch(&mut b, Compression::Zstd).unwrap();
            assert_eq!(out.as_ref(), b"first-frame-payload-second-frame-payload!");
        }

        let exact_len = b"first-frame-payload-second-frame-payload!".len();
        let mut b_ok = Bytes::from(combined.clone());
        let ok =
            decompress_record_batch_with_limit(&mut b_ok, Compression::Zstd, exact_len).unwrap();
        assert_eq!(ok.len(), exact_len);

        let mut b_err = Bytes::from(combined);
        let err = decompress_record_batch_with_limit(&mut b_err, Compression::Zstd, exact_len - 1)
            .unwrap_err();
        assert_eq!(
            err.downcast_ref::<CompressionError>(),
            Some(&CompressionError::DecompressedSizeExceeded {
                limit: exact_len - 1
            })
        );

        let mut b_after = Bytes::from(f1);
        let after = decompress_record_batch(&mut b_after, Compression::Zstd).unwrap();
        assert_eq!(after.as_ref(), b"first-frame-payload-");
    }
}
