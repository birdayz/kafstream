//! Read-only support for Kafka's old message sets (magic 0 and 1).

use bytes::{Buf, Bytes};
use lz4_flex::frame::FrameDecoder;
use std::io::Read;
use twox_hash::XxHash32;

use super::{Batch, BatchBuilder, HeadersRef, LOG_APPEND_TIME, PREFIX};
use crate::compression::{
    KafkaCompression, MAX_DECOMPRESSED_KAFKA_BATCH_BYTES, decompress_into, lz4_frame, read_bounded,
};
use crate::{Error, Result};

// CRC, magic, attributes, key size, value size. Magic 1 adds an eight-byte timestamp.
pub(super) const MIN_RECORD_SIZE: usize = 14;

struct Message<'a> {
    magic: u8,
    codec: KafkaCompression,
    append_time: bool,
    timestamp: i64,
    key: Option<&'a [u8]>,
    value: Option<&'a [u8]>,
}

fn nullable<'a>(data: &mut &'a [u8]) -> Option<Option<&'a [u8]>> {
    let (&size, tail) = data.split_first_chunk::<4>()?;
    let size = i32::from_be_bytes(size);
    if size < 0 {
        *data = tail;
        return Some(None);
    }
    let (value, rest) = tail.split_at_checked(size as usize)?;
    *data = rest;
    Some(Some(value))
}

impl<'a> Message<'a> {
    fn read(data: &'a [u8]) -> Result<Self> {
        fn invalid() -> Error {
            Error::protocol("malformed legacy record")
        }
        let (&crc, data) = data.split_first_chunk::<4>().ok_or_else(invalid)?;
        if crc32fast::hash(data) != u32::from_be_bytes(crc) {
            return Err(Error::protocol("legacy record has a bad CRC"));
        }
        let (&[magic, attributes], mut fields) =
            data.split_first_chunk::<2>().ok_or_else(invalid)?;
        let timestamp = match magic {
            0 => -1,
            1 if fields.len() >= 8 => fields.get_i64(),
            _ => return Err(invalid()),
        };
        let codec = match attributes & 7 {
            0 => KafkaCompression::None,
            1 => KafkaCompression::Gzip,
            2 => KafkaCompression::Snappy,
            3 => KafkaCompression::Lz4,
            _ => return Err(Error::protocol("unsupported legacy record compression")),
        };
        let key = nullable(&mut fields).ok_or_else(invalid)?;
        let value = nullable(&mut fields).ok_or_else(invalid)?;
        if !fields.is_empty() {
            return Err(invalid());
        }
        Ok(Self {
            magic,
            codec,
            append_time: magic == 1 && i16::from(attributes) & LOG_APPEND_TIME != 0,
            timestamp,
            key,
            value,
        })
    }
}

fn next_entry<'a>(data: &mut &'a [u8]) -> Result<Option<(i64, &'a [u8])>> {
    let Some((mut header, tail)) = data.split_at_checked(PREFIX) else {
        return Ok(None);
    };
    let offset = header.get_i64();
    let len = header.get_i32();
    if len < MIN_RECORD_SIZE as i32 {
        return Err(Error::protocol("legacy record is too short"));
    }
    let Some((entry, rest)) = tail.split_at_checked(len as usize) else {
        return Ok(None);
    };
    *data = rest;
    Ok(Some((offset, entry)))
}

pub(super) fn read_batch(data: &[u8], out: &mut Vec<Batch>) -> Result<()> {
    let last_offset = (&data[..8]).get_i64();
    let wrapper = Message::read(&data[PREFIX..])?;
    let mut batch = Normalized::new(wrapper.timestamp);
    if wrapper.codec == KafkaCompression::None {
        batch.push(last_offset, wrapper.timestamp, &wrapper, out);
    } else {
        let compressed = wrapper
            .value
            .ok_or_else(|| Error::protocol("null compressed legacy record set"))?;
        let mut buf = Vec::new();
        let limit = MAX_DECOMPRESSED_KAFKA_BATCH_BYTES;
        if wrapper.magic == 0 && wrapper.codec == KafkaCompression::Lz4 {
            let frame = lz4_frame(compressed).map_err(Error::protocol)?;
            // v0 brokers and producers historically disagreed on which bytes to include in the
            // descriptor checksum. Java ignores it. Give the normal decoder a corrected header.
            let checksum_at = if frame[4] & 8 == 0 { 6 } else { 14 };
            let hash = XxHash32::oneshot(0, &frame[4..checksum_at]);
            let checksum = [(hash >> 8) as u8];
            let input =
                Read::chain(&frame[..checksum_at], &checksum[..]).chain(&frame[checksum_at + 1..]);
            read_bounded(FrameDecoder::new(input), limit, &mut buf, "lz4")
                .map_err(Error::protocol)?;
        } else {
            decompress_into(compressed, wrapper.codec, limit, &mut buf).map_err(Error::protocol)?;
        }
        let mut entries = &buf[..];
        let base = if wrapper.magic == 1 && last_offset != 0 {
            let mut last_inner = None;
            while let Some((offset, _)) = next_entry(&mut entries)? {
                last_inner = Some(offset);
            }
            let last_inner =
                last_inner.ok_or_else(|| Error::protocol("empty compressed legacy record set"))?;
            entries = &buf;
            last_offset
                .checked_sub(last_inner)
                .filter(|base| *base >= 0)
                .ok_or_else(|| Error::protocol("invalid legacy wrapper offset"))?
        } else {
            0 // v0 stores absolute offsets. v1 with zero wrapper offset is also accepted.
        };
        while let Some((offset, data)) = next_entry(&mut entries)? {
            let inner = Message::read(data)?;
            if inner.codec != KafkaCompression::None {
                return Err(Error::protocol("nested legacy record compression"));
            }
            let offset = offset
                .checked_add(base)
                .ok_or_else(|| Error::protocol("legacy record offset overflow"))?;
            let time = if inner.magic == 1 && wrapper.append_time {
                wrapper.timestamp
            } else {
                inner.timestamp
            };
            batch.push(offset, time, &inner, out);
        }
        if batch.builder.is_empty() {
            return Err(Error::protocol("empty compressed legacy record set"));
        }
    }
    out.push(batch.take(last_offset));
    Ok(())
}

// Normalize only legacy records. The normal iterator keeps its zero-copy v2 path and the same
// per-record layout. A gap too wide for a v2 delta starts another internal batch.
struct Normalized {
    builder: BatchBuilder,
    base_offset: i64,
    previous_offset: i64,
    max_timestamp: i64,
}

impl Normalized {
    fn new(max_timestamp: i64) -> Self {
        Self {
            builder: BatchBuilder::default(),
            base_offset: 0,
            previous_offset: 0,
            max_timestamp,
        }
    }

    fn take(&mut self, last_offset: i64) -> Batch {
        let builder = std::mem::take(&mut self.builder);
        Batch {
            base_offset: self.base_offset,
            last_offset,
            base_timestamp: builder.base_timestamp,
            max_timestamp: self.max_timestamp,
            producer_id: -1,
            producer_epoch: -1,
            count: builder.count as usize,
            leader_epoch: None,
            attributes: 0,
            records: Bytes::from(builder.records),
        }
    }

    fn push(&mut self, offset: i64, timestamp: i64, message: &Message<'_>, out: &mut Vec<Batch>) {
        let delta = offset
            .checked_sub(self.base_offset)
            .and_then(|d| i32::try_from(d).ok());
        let delta = match (self.builder.is_empty(), delta) {
            (false, Some(delta)) => i64::from(delta),
            (false, None) => {
                out.push(self.take(self.previous_offset));
                self.base_offset = offset;
                0
            }
            (true, _) => {
                self.base_offset = offset;
                0
            }
        };
        self.previous_offset = offset;
        self.builder.push_at(
            delta,
            timestamp,
            message.key,
            message.value,
            HeadersRef::default(),
        );
    }
}

#[cfg(test)]
mod tests {
    use bytes::{BufMut, Bytes, BytesMut};

    use super::*;
    use crate::compression::compress_record_batch;
    use crate::records::{Stamp, batches, checked_next_offset};

    fn record(
        offset: i64,
        magic: u8,
        attr: u8,
        timestamp: i64,
        key: Option<&[u8]>,
        value: Option<&[u8]>,
    ) -> BytesMut {
        let mut out = BytesMut::new();
        out.put_i64(offset);
        out.put_i32(0);
        out.put_u32(0);
        out.put_u8(magic);
        out.put_u8(attr);
        if magic != 0 {
            out.put_i64(timestamp);
        }
        for field in [key, value] {
            if let Some(field) = field {
                out.put_i32(field.len().try_into().unwrap());
                out.extend_from_slice(field);
            } else {
                out.put_i32(-1);
            }
        }
        let len = (out.len() - PREFIX) as i32;
        out[8..12].copy_from_slice(&len.to_be_bytes());
        let crc = crc32fast::hash(&out[16..]);
        out[12..16].copy_from_slice(&crc.to_be_bytes());
        out
    }

    fn wrapper(
        magic: u8,
        last: i64,
        codec: KafkaCompression,
        append_time: bool,
        wrong_lz4_crc: bool,
    ) -> Bytes {
        let mut raw = BytesMut::new();
        for (i, key) in (*b"abc").into_iter().enumerate() {
            let offset = if magic == 0 && last >= 2 {
                last - 2 + i as i64
            } else {
                i as i64
            };
            raw.extend_from_slice(&record(offset, magic, 0, i as i64 + 1, Some(&[key]), None));
        }
        let mut wire = BytesMut::new();
        compress_record_batch(&mut raw, &mut wire, codec.to_protocol()).unwrap();
        if wrong_lz4_crc {
            wire[6] ^= 0xff;
        }
        record(
            last,
            magic,
            codec.to_protocol() as u8 | if append_time { 8 } else { 0 },
            15,
            None,
            Some(&wire),
        )
        .freeze()
    }

    /// Java: LegacyRecordTest.testFields, LegacyRecordTest.testChecksum
    #[test]
    fn legacy_field_and_checksum_vectors() {
        for (magic, checksum) in [(0, 1_978_725_405), (1, 109_425_508)] {
            let wire = record(23, magic, 0, 283843, Some(b"key1"), Some(b"value1"));
            assert_eq!(
                u32::from_be_bytes(wire[12..16].try_into().unwrap()),
                checksum
            );
            let batch = batches(wire.freeze()).unwrap().pop().unwrap();
            let mut buf = Vec::new();
            let got = batch.records(&mut buf).unwrap().next().unwrap().unwrap();
            assert_eq!(got.offset, 23);
            assert_eq!(got.timestamp, if magic == 0 { -1 } else { 283843 });
            assert_eq!(got.key, Some(&b"key1"[..]));
            assert_eq!(got.value, Some(&b"value1"[..]));
            assert!(got.headers.is_empty());
            assert_eq!(batch.producer_id, -1);
            assert_eq!(batch.producer_epoch, -1);

            let wire = record(24, magic, 0, 0, Some(b""), None);
            let batch = batches(wire.freeze()).unwrap().pop().unwrap();
            let got = batch.records(&mut buf).unwrap().next().unwrap().unwrap();
            assert_eq!(got.key, Some(&b""[..]));
            assert_eq!(got.value, None);
        }
    }

    /// Java: AbstractLegacyRecordBatchTest.testSetLastOffsetCompressed, AbstractLegacyRecordBatchTest.testIterateCompressedRecordWithWrapperOffsetZero
    #[test]
    fn compressed_legacy_offsets() {
        for magic in 0..=1 {
            for last in [0, 102] {
                for codec in [
                    KafkaCompression::Gzip,
                    KafkaCompression::Snappy,
                    KafkaCompression::Lz4,
                ] {
                    let wire = wrapper(magic, last, codec, false, false);
                    assert_eq!(checked_next_offset(&wire).unwrap(), Some(last + 1));
                    let batch = batches(wire).unwrap().pop().unwrap();
                    assert_eq!(batch.last_offset, last);
                    let base = if last == 0 { 0 } else { 100 };
                    assert_eq!(batch.base_offset, base);
                    let mut buf = Vec::new();
                    let got = batch
                        .records(&mut buf)
                        .unwrap()
                        .map(|r| r.unwrap().offset)
                        .collect::<Vec<_>>();
                    assert_eq!(got, [base, base + 1, base + 2], "{magic} {codec:?}");
                }
            }
        }
    }

    /// Java: AbstractLegacyRecordBatchTest.testSetCreateTimeV1, AbstractLegacyRecordBatchTest.testSetLogAppendTimeV1
    #[test]
    fn legacy_wrapper_timestamp() {
        for (attr, expected) in [(false, [1, 2, 3]), (true, [15; 3])] {
            let wire = wrapper(1, 2, KafkaCompression::Gzip, attr, false);
            let batch = batches(wire).unwrap().pop().unwrap();
            assert_eq!(batch.max_timestamp, 15);
            let mut buf = Vec::new();
            assert_eq!(
                batch
                    .records(&mut buf)
                    .unwrap()
                    .map(|r| r.unwrap().timestamp)
                    .collect::<Vec<_>>(),
                expected
            );
        }
    }

    /// Java: Lz4CompressionTest.testLz4FramingMagicV0, Lz4CompressionTest.testLz4FramingMagicV1
    #[test]
    fn legacy_lz4_descriptor_checksum() {
        assert!(batches(wrapper(0, 2, KafkaCompression::Lz4, false, true)).is_ok());
        assert!(batches(wrapper(1, 2, KafkaCompression::Lz4, false, true)).is_err());
    }

    /// Java: AbstractLegacyRecordBatchTest.testInvalidWrapperOffsetV1, AbstractLegacyRecordBatchTest.testZStdCompressionTypeWithV0OrV1
    #[test]
    fn rejects_invalid_legacy_wrappers() {
        assert!(batches(wrapper(1, 1, KafkaCompression::Gzip, false, false)).is_err());
        for magic in 0..=1 {
            assert!(batches(wrapper(magic, 2, KafkaCompression::Zstd, false, false)).is_err());
            let mut corrupt = record(0, magic, 0, 0, None, Some(b"data"));
            corrupt[12] ^= 1;
            assert!(batches(corrupt.freeze()).is_err());
            let nested = wrapper(magic, 2, KafkaCompression::Gzip, false, false);
            let mut nested = BytesMut::from(nested.as_ref());
            let mut compressed = BytesMut::new();
            compress_record_batch(
                &mut nested,
                &mut compressed,
                KafkaCompression::Gzip.to_protocol(),
            )
            .unwrap();
            assert!(batches(record(2, magic, 1, 15, None, Some(&compressed)).freeze()).is_err());
        }
    }

    #[test]
    fn legacy_offsets_are_not_limited_to_a_v2_delta() {
        let last = i64::from(i32::MAX) + 10;
        let mut raw = record(0, 0, 0, 0, None, Some(b"first"));
        raw.extend_from_slice(&record(last, 0, 0, 0, None, Some(b"last")));
        let mut wire = BytesMut::new();
        let codec = KafkaCompression::Gzip.to_protocol();
        compress_record_batch(&mut raw, &mut wire, codec).unwrap();
        let wire = record(last, 0, codec as u8, 0, None, Some(&wire));
        let batches = batches(wire.freeze()).unwrap();
        assert_eq!(batches.len(), 2);
        for (index, expected) in [(0, 0), (1, last)] {
            let mut buf = Vec::new();
            let got = batches[index]
                .records(&mut buf)
                .unwrap()
                .next()
                .unwrap()
                .unwrap();
            assert_eq!(got.offset, expected);
        }
    }

    #[test]
    fn mixed_formats_ignore_only_the_partial_trailing_batch() {
        let mut wire = record(0, 0, 0, 42, None, Some(b"v0"));
        wire.extend_from_slice(&record(1, 1, 0, 42, None, Some(b"v1")));
        let mut b = BatchBuilder::default();
        b.push(42, None, Some(b"v2"));
        let mut v2 = BytesMut::from(
            b.finish(KafkaCompression::None, Stamp::NONE)
                .unwrap()
                .as_ref(),
        );
        v2[..8].copy_from_slice(&2_i64.to_be_bytes());
        wire.extend_from_slice(&v2);
        wire.extend_from_slice(&record(3, 0, 0, 42, None, Some(b"truncated"))[..21]);
        assert_eq!(checked_next_offset(&wire).unwrap(), Some(3));
        let batches = batches(wire.freeze()).unwrap();
        let mut buf = Vec::new();
        assert_eq!(batches.len(), 3);
        for (offset, batch) in batches.iter().enumerate() {
            let got = batch.records(&mut buf).unwrap().next().unwrap().unwrap();
            assert_eq!(got.offset, offset as i64);
            assert_eq!(got.value.unwrap(), &[b'v', b'0' + offset as u8]);
        }
    }
}
