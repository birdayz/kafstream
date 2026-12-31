//! Record batches (message format v2).
//!
//! Reading borrows keys and values from the decompressed batch instead of allocating per record.

use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::compression::{KafkaCompression, MAX_DECOMPRESSED_KAFKA_BATCH_BYTES, decompress_into};
use crate::{Error, Result};

/// Everything in front of the records.
const HEADER: usize = 61;
/// Base offset and length, which the length field does not count.
const PREFIX: usize = 12;
/// The CRC covers everything after itself.
const CRC_END: usize = 21;

const TRANSACTIONAL: i16 = 1 << 4;
const CONTROL: i16 = 1 << 5;

/// One batch as it came from the broker, records still compressed.
#[derive(Debug, Clone)]
pub struct Batch {
    pub base_offset: i64,
    pub last_offset: i64,
    pub base_timestamp: i64,
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub count: usize,
    attributes: i16,
    records: Bytes,
}

impl Batch {
    pub fn is_transactional(&self) -> bool {
        self.attributes & TRANSACTIONAL != 0
    }

    /// Control batches mark the end of a transaction and carry no user data.
    pub fn is_control(&self) -> bool {
        self.attributes & CONTROL != 0
    }

    /// Decompresses into `buf`, which can be reused, and iterates over the records.
    pub fn records<'a>(&'a self, buf: &'a mut Vec<u8>) -> Result<Records<'a>> {
        let codec = match self.attributes & 7 {
            0 => KafkaCompression::None,
            1 => KafkaCompression::Gzip,
            2 => KafkaCompression::Snappy,
            3 => KafkaCompression::Lz4,
            4 => KafkaCompression::Zstd,
            c => return Err(Error::protocol(format!("unknown compression {c}"))),
        };
        let data = if codec == KafkaCompression::None {
            &self.records[..]
        } else {
            buf.clear();
            decompress_into(
                &self.records,
                codec,
                MAX_DECOMPRESSED_KAFKA_BATCH_BYTES,
                buf,
            )
            .map_err(Error::protocol)?;
            &buf[..]
        };
        Ok(Records {
            data,
            left: self.count,
            base_offset: self.base_offset,
            base_timestamp: self.base_timestamp,
        })
    }

    /// If this ends a transaction of its producer: whether it commits it.
    pub fn marker(&self) -> Result<Option<bool>> {
        self.is_control()
            .then(|| self.is_commit_marker())
            .transpose()
    }

    /// For a control batch: true if it commits, false if it aborts.
    fn is_commit_marker(&self) -> Result<bool> {
        let mut buf = Vec::new();
        let record = self.records(&mut buf)?.next();
        let key = record.transpose()?.and_then(|r| r.key).unwrap_or_default();
        // Key: version i16, type i16 (0 abort, 1 commit).
        match key {
            [_, _, 0, kind, ..] => Ok(*kind == 1),
            _ => Err(Error::protocol("malformed control record")),
        }
    }
}

/// Offset after the last complete batch, from the headers alone.
pub fn next_offset(data: &[u8]) -> Option<i64> {
    let mut rest = data;
    let mut next = None;
    while rest.len() >= HEADER {
        let len = PREFIX + (&rest[8..]).get_i32().max(0) as usize;
        if rest.len() < len {
            break;
        }
        next = Some((&rest[..]).get_i64() + (&rest[23..]).get_i32() as i64 + 1);
        rest = &rest[len..];
    }
    next
}

/// Splits fetched data into batches and checks their CRC. Brokers may cut off the last batch, which is
/// ignored.
pub fn batches(mut data: Bytes) -> Result<Vec<Batch>> {
    let mut out = Vec::new();
    while data.len() >= PREFIX {
        let len = PREFIX + (&data[8..]).get_i32().max(0) as usize;
        if data.len() < len {
            break;
        }
        if len < HEADER {
            return Err(Error::protocol("record batch too short"));
        }
        let batch = data.split_to(len);
        let magic = batch[16];
        if magic != 2 {
            return Err(Error::protocol(format!(
                "unsupported message format {magic}"
            )));
        }
        if crc32c::crc32c(&batch[CRC_END..]) != (&batch[17..]).get_u32() {
            return Err(Error::protocol("record batch has a bad CRC"));
        }
        let mut h = &batch[CRC_END..HEADER];
        let base_offset = (&batch[..]).get_i64();
        out.push(Batch {
            base_offset,
            attributes: h.get_i16(),
            last_offset: base_offset + h.get_i32() as i64,
            base_timestamp: h.get_i64(),
            producer_id: {
                h.advance(8);
                h.get_i64()
            },
            producer_epoch: h.get_i16(),
            count: {
                h.advance(4);
                h.get_i32().max(0) as usize
            },
            records: batch.slice(HEADER..),
        });
    }
    Ok(out)
}

/// What has become of a batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fate {
    Committed,
    Aborted,
    /// It is no data, but ends a transaction. Whether it commits it.
    End(bool),
}

/// `aborted` is the list of (producer ID, first offset) from the fetch response.
pub fn fates(batches: Vec<Batch>, aborted: &[(i64, i64)]) -> Result<Vec<(Batch, Fate)>> {
    let mut pending = aborted.to_vec();
    pending.sort_by_key(|(_, first)| std::cmp::Reverse(*first));
    let mut active = Vec::new();
    let mut out = Vec::with_capacity(batches.len());
    for b in batches {
        while pending
            .last()
            .is_some_and(|(_, first)| *first <= b.last_offset)
        {
            active.extend(pending.pop().map(|(id, _)| id));
        }
        let fate = if let Some(commits) = b.marker()? {
            if !commits {
                active.retain(|id| *id != b.producer_id);
            }
            Fate::End(commits)
        } else if b.is_transactional() && active.contains(&b.producer_id) {
            Fate::Aborted
        } else {
            Fate::Committed
        };
        out.push((b, fate));
    }
    Ok(out)
}

/// Removes control batches and the batches of aborted transactions.
pub fn committed(batches: Vec<Batch>, aborted: &[(i64, i64)]) -> Result<Vec<Batch>> {
    let all = fates(batches, aborted)?.into_iter();
    let committed = all.filter(|(_, fate)| *fate == Fate::Committed);
    Ok(committed.map(|(b, _)| b).collect())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Record<'a> {
    pub offset: i64,
    pub timestamp: i64,
    pub key: Option<&'a [u8]>,
    pub value: Option<&'a [u8]>,
    pub headers: HeadersRef<'a>,
}

/// Headers of a record, as they are in the batch. They are only read when somebody looks at them.
#[derive(Clone, Copy, Default)]
pub struct HeadersRef<'a> {
    /// Number of headers, or `UNREAD` if it is still at the start of the data.
    count: i64,
    data: &'a [u8],
}

const UNREAD: i64 = -1;

impl<'a> HeadersRef<'a> {
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.count == 0 || self.count == UNREAD && matches!(self.data, [] | [0])
    }

    /// Name and value of each header, in order. Ends early if the data is malformed.
    pub fn iter(&self) -> impl Iterator<Item = (&'a str, &'a [u8])> + use<'a> {
        self.fields().map(|(name, value, _)| (name, value))
    }

    fn parts(&self) -> (i64, &'a [u8]) {
        let mut data = self.data;
        let count = if self.count == UNREAD {
            varint(&mut data).unwrap_or(0)
        } else {
            self.count
        };
        // Even an empty name and value need two length prefixes.
        if count <= 0 || count > (data.len() / 2) as i64 {
            return (0, &[]);
        }
        (count, data)
    }

    /// Keep the original encoding too: the slice returned by iter cannot distinguish null from empty.
    fn fields(&self) -> impl Iterator<Item = (&'a str, &'a [u8], &'a [u8])> + use<'a> {
        let (count, mut data) = self.parts();
        (0..count).map_while(move |_| {
            let before = data;
            let name = str::from_utf8(nullable(&mut data)??).ok()?;
            let value = nullable(&mut data)?.unwrap_or_default();
            Some((name, value, &before[..before.len() - data.len()]))
        })
    }

    /// The first header with that name.
    pub fn get(&self, name: &str) -> Option<&'a [u8]> {
        self.iter().find(|h| h.0 == name).map(|h| h.1)
    }
}

impl PartialEq for HeadersRef<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.iter().eq(other.iter())
    }
}

impl Eq for HeadersRef<'_> {}

impl std::fmt::Debug for HeadersRef<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let text = |v: &[u8]| String::from_utf8_lossy(v).into_owned();
        f.debug_map()
            .entries(self.iter().map(|(n, v)| (n, text(v))))
            .finish()
    }
}

/// Headers of a record that can be changed. Without any, this takes no memory on the heap.
#[derive(Clone, PartialEq, Eq, Default)]
pub struct Headers {
    count: i64,
    data: Vec<u8>,
}

impl Headers {
    pub fn new() -> Self {
        Self::default()
    }

    /// The first header with that name.
    pub fn get(&self, name: &str) -> Option<&[u8]> {
        self.as_ref().get(name)
    }

    /// The first header with that name, if it is valid UTF-8.
    pub fn text(&self, name: &str) -> Option<&str> {
        str::from_utf8(self.get(name)?).ok()
    }

    /// Sets a header, and removes others with the same name.
    pub fn insert(&mut self, name: &str, value: impl AsRef<[u8]>) {
        self.remove(name);
        self.append(name, value);
    }

    /// Adds a header. There may be several with the same name.
    pub fn append(&mut self, name: &str, value: impl AsRef<[u8]>) {
        let mut buf = BytesMut::new();
        for field in [name.as_bytes(), value.as_ref()] {
            put_varint(&mut buf, field.len() as i64);
            buf.extend_from_slice(field);
        }
        self.data.extend_from_slice(&buf);
        self.count += 1;
    }

    pub fn remove(&mut self, name: &str) {
        if self.get(name).is_some() {
            let old = std::mem::take(self);
            for (_, _, raw) in old.as_ref().fields().filter(|h| h.0 != name) {
                self.data.extend_from_slice(raw);
                self.count += 1;
            }
        }
    }

    pub fn iter(&self) -> impl Iterator<Item = (&str, &[u8])> {
        self.as_ref().iter()
    }

    /// Encoded bytes of the names and values, including their length prefixes.
    pub fn encoded_len(&self) -> usize {
        self.data.len()
    }

    pub fn len(&self) -> usize {
        self.count as usize
    }

    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    pub fn as_ref(&self) -> HeadersRef<'_> {
        HeadersRef {
            count: self.count,
            data: &self.data,
        }
    }
}

impl std::fmt::Debug for Headers {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.as_ref().fmt(f)
    }
}

impl From<HeadersRef<'_>> for Headers {
    #[inline]
    fn from(h: HeadersRef<'_>) -> Self {
        let (count, data) = h.parts();
        Headers {
            count,
            data: data.to_vec(),
        }
    }
}
#[derive(Clone)]
pub struct Records<'a> {
    data: &'a [u8],
    left: usize,
    base_offset: i64,
    base_timestamp: i64,
}

impl<'a> Iterator for Records<'a> {
    type Item = Result<Record<'a>>;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        self.left = self.left.checked_sub(1)?;
        let record = self.read();
        if record.is_none() {
            self.left = 0;
        }
        Some(record.ok_or_else(|| Error::protocol("malformed record")))
    }
}

impl<'a> Records<'a> {
    #[inline]
    fn read(&mut self) -> Option<Record<'a>> {
        let len = varint(&mut self.data)?;
        let mut r = take(&mut self.data, len)?;
        take(&mut r, 1)?; // attributes, unused
        let timestamp = self.base_timestamp.wrapping_add(varint(&mut r)?);
        let offset = self.base_offset + varint(&mut r)?;
        let key = nullable(&mut r)?;
        let value = nullable(&mut r)?;
        // The number of headers is read later, but it has to be there.
        if r.is_empty() {
            return None;
        }
        Some(Record {
            offset,
            timestamp,
            key,
            value,
            headers: HeadersRef {
                count: UNREAD,
                data: r,
            },
        })
    }
}

#[inline]
fn take<'a>(b: &mut &'a [u8], n: i64) -> Option<&'a [u8]> {
    let (head, tail) = b.split_at_checked(usize::try_from(n).ok()?)?;
    *b = tail;
    Some(head)
}

/// A length and that many bytes. The outer `None` means malformed.
#[inline]
fn nullable<'a>(b: &mut &'a [u8]) -> Option<Option<&'a [u8]>> {
    match varint(b)? {
        -1 => Some(None),
        n => take(b, n).map(Some),
    }
}

#[inline]
fn varint(b: &mut &[u8]) -> Option<i64> {
    let mut v = 0u64;
    for (i, &byte) in b.iter().enumerate().take(10) {
        v |= u64::from(byte & 0x7f) << (7 * i);
        if byte < 0x80 {
            *b = &b[i + 1..];
            return Some((v >> 1) as i64 ^ -((v & 1) as i64));
        }
    }
    None
}

#[inline]
fn put_varint(buf: &mut BytesMut, v: i64) {
    let mut v = ((v << 1) ^ (v >> 63)) as u64;
    while v >= 0x80 {
        buf.put_u8(v as u8 | 0x80);
        v >>= 7;
    }
    buf.put_u8(v as u8);
}

#[inline]
fn varint_len(v: i64) -> usize {
    let v = ((v << 1) ^ (v >> 63)) as u64;
    (64 - (v | 1).leading_zeros() as usize).div_ceil(7)
}

/// Identity and position of a producer, stamped on each batch.
#[derive(Debug, Clone, Copy)]
pub struct Stamp {
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub base_sequence: i32,
    pub transactional: bool,
}

impl Stamp {
    pub const NONE: Stamp = Stamp {
        producer_id: -1,
        producer_epoch: -1,
        base_sequence: -1,
        transactional: false,
    };
}

/// Collects records for one batch. The buffer is kept between batches.
#[derive(Debug, Default)]
pub struct BatchBuilder {
    records: BytesMut,
    count: i32,
    base_timestamp: i64,
    max_timestamp: i64,
}

impl BatchBuilder {
    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    pub fn count(&self) -> i32 {
        self.count
    }

    /// Size before compression.
    pub fn size(&self) -> usize {
        self.records.len()
    }

    pub fn push(&mut self, timestamp: i64, key: Option<&[u8]>, value: Option<&[u8]>) {
        self.push_with(timestamp, key, value, HeadersRef::default());
    }

    #[inline]
    pub fn push_with(
        &mut self,
        timestamp: i64,
        key: Option<&[u8]>,
        value: Option<&[u8]>,
        headers: HeadersRef<'_>,
    ) {
        if self.count == 0 {
            self.base_timestamp = timestamp;
            self.max_timestamp = timestamp;
        }
        self.max_timestamp = self.max_timestamp.max(timestamp);
        // Like in Java, where the reader gets the same time back even if this is too large.
        let ts = timestamp.wrapping_sub(self.base_timestamp);
        let offset = i64::from(self.count);
        let field = |f: Option<&[u8]>| f.map_or(1, |b| varint_len(b.len() as i64) + b.len());
        // The attributes take one byte.
        let count = (headers.count != UNREAD).then_some(headers.count);
        let headers_len = count.map_or(0, varint_len) + headers.data.len();
        let len = 1 + varint_len(ts) + varint_len(offset) + field(key) + field(value) + headers_len;
        let buf = &mut self.records;
        put_varint(buf, len as i64);
        buf.put_u8(0);
        put_varint(buf, ts);
        put_varint(buf, offset);
        for f in [key, value] {
            match f {
                None => put_varint(buf, -1),
                Some(b) => {
                    put_varint(buf, b.len() as i64);
                    buf.extend_from_slice(b);
                }
            }
        }
        if let Some(count) = count {
            put_varint(buf, count);
        }
        buf.extend_from_slice(headers.data);
        self.count += 1;
    }

    /// Encodes the batch and starts a new one.
    pub fn finish(&mut self, codec: KafkaCompression, stamp: Stamp) -> Result<Bytes> {
        let mut out = BytesMut::with_capacity(HEADER + self.records.len());
        out.put_i64(0); // base offset, assigned by the broker
        out.put_i32(0); // length
        out.put_i32(-1); // partition leader epoch
        out.put_u8(2);
        out.put_u32(0); // CRC
        let transactional = if stamp.transactional {
            TRANSACTIONAL
        } else {
            0
        };
        out.put_i16(codec.to_protocol() as i16 | transactional);
        out.put_i32(self.count - 1);
        out.put_i64(self.base_timestamp);
        out.put_i64(self.max_timestamp);
        out.put_i64(stamp.producer_id);
        out.put_i16(stamp.producer_epoch);
        out.put_i32(stamp.base_sequence);
        out.put_i32(self.count);
        crate::compression::compress_record_batch(&mut self.records, &mut out, codec.to_protocol())
            .map_err(Error::protocol)?;
        let len = (out.len() - PREFIX) as i32;
        out[8..12].copy_from_slice(&len.to_be_bytes());
        let crc = crc32c::crc32c(&out[CRC_END..]);
        out[17..21].copy_from_slice(&crc.to_be_bytes());
        self.records.clear();
        self.count = 0;
        Ok(out.freeze())
    }
}

#[cfg(test)]
mod tests {
    use kafka_protocol::records::RecordBatchDecoder;

    use super::*;

    const CODECS: [KafkaCompression; 5] = [
        KafkaCompression::None,
        KafkaCompression::Gzip,
        KafkaCompression::Snappy,
        KafkaCompression::Lz4,
        KafkaCompression::Zstd,
    ];

    type Row = (i64, Option<Vec<u8>>, Option<Vec<u8>>);

    fn rows() -> Vec<Row> {
        let mut rows: Vec<Row> = (0..500)
            .map(|i| {
                let value = format!("value {i} ").repeat(i % 40).into_bytes();
                (
                    1_700_000_000_000 + (i as i64 * 37) % 1000,
                    Some(format!("k{i}").into_bytes()),
                    Some(value),
                )
            })
            .collect();
        rows.push((1_700_000_000_000 - 5, None, Some(vec![1])));
        rows.push((1_700_000_000_000, Some(vec![]), None));

        rows
    }

    fn encode(rows: &[Row], codec: KafkaCompression, stamp: Stamp) -> Bytes {
        let mut b = BatchBuilder::default();
        for (ts, k, v) in rows {
            b.push(*ts, k.as_deref(), v.as_deref());
        }
        b.finish(codec, stamp).unwrap()
    }

    #[test]
    fn roundtrip() {
        for codec in CODECS {
            let mut rows = rows();
            // The difference between them does not fit into the number for it.
            rows.extend([i64::MAX, i64::MIN].map(|time| (time, None, None)));
            let data = encode(&rows, codec, Stamp::NONE);
            assert_eq!(next_offset(&data), Some(rows.len() as i64));
            let batches = batches(data).unwrap();
            assert_eq!(batches.len(), 1);
            let mut buf = Vec::new();
            let got: Vec<_> = batches[0]
                .records(&mut buf)
                .unwrap()
                .map(|r| r.unwrap())
                .collect();
            assert_eq!(got.len(), rows.len());
            for (i, (r, (ts, k, v))) in got.iter().zip(&rows).enumerate() {
                assert_eq!(
                    *r,
                    Record {
                        offset: i as i64,
                        timestamp: *ts,
                        key: k.as_deref(),
                        value: v.as_deref(),
                        headers: HeadersRef::default(),
                    }
                );
            }
        }
    }

    /// An independent decoder reads what we write.
    #[test]
    fn kafka_protocol_reads_our_batches() {
        let rows = rows();
        let stamp = Stamp {
            producer_id: 7,
            producer_epoch: 3,
            base_sequence: 40,
            transactional: true,
        };
        let mut data = encode(&rows, KafkaCompression::None, stamp);
        let set = RecordBatchDecoder::decode(&mut data).unwrap();
        assert_eq!(set.records.len(), rows.len());
        for (i, (r, (ts, k, v))) in set.records.iter().zip(&rows).enumerate() {
            assert_eq!((r.offset, r.timestamp), (i as i64, *ts));
            assert_eq!(r.key.as_deref(), k.as_deref());
            assert_eq!(r.value.as_deref(), v.as_deref());
            assert_eq!(
                (r.producer_id, r.producer_epoch, r.transactional),
                (7, 3, true)
            );
            assert_eq!(r.sequence, 40 + i as i32);
        }
    }

    #[test]
    fn headers_survive() {
        let mut headers = Headers::new();
        headers.insert("trace", "abc");
        headers.append("tag", "1");
        headers.append("tag", [0xff, 0]);
        headers.insert("trace", "xyz");
        assert_eq!(headers.len(), 3);
        assert_eq!(headers.text("trace"), Some("xyz"));
        assert_eq!(
            (headers.get("tag"), headers.get("no")),
            (Some(&b"1"[..]), None)
        );
        let mut b = BatchBuilder::default();
        b.push(1, None, Some(b"plain"));
        b.push_with(2, Some(b"k"), None, headers.as_ref());
        let data = b.finish(KafkaCompression::None, Stamp::NONE).unwrap();
        let mut buf = Vec::new();
        let ours = batches(data.clone()).unwrap();
        let got: Vec<_> = ours[0]
            .records(&mut buf)
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert!(got[0].headers.is_empty());
        assert_eq!(Headers::from(got[1].headers), headers);
        // An independent decoder sees the same.
        let set = RecordBatchDecoder::decode(&mut data.clone()).unwrap();
        assert_eq!(set.records[1].headers.len(), 2); // by name
        let trace = set.records[1]
            .headers
            .iter()
            .find(|h| h.0.as_str() == "trace");
        assert_eq!(trace.unwrap().1.as_deref(), Some(&b"xyz"[..]));
    }

    #[test]
    fn partial_batch_is_ignored_and_corruption_is_not() {
        let one = encode(&rows(), KafkaCompression::Lz4, Stamp::NONE);
        let mut two = BytesMut::from(&one[..]);
        two.extend_from_slice(&one[..one.len() - 1]);
        assert_eq!(batches(two.freeze()).unwrap().len(), 1);
        let mut bad = BytesMut::from(&one[..]);
        bad[HEADER + 5] ^= 1;
        assert!(batches(bad.freeze()).is_err());
    }

    #[test]
    fn malformed_records_do_not_panic() {
        let good = encode(&rows()[..20], KafkaCompression::None, Stamp::NONE);
        for i in HEADER..good.len() {
            for flip in [0x01, 0x80, 0xff] {
                let mut bad = BytesMut::from(&good[..]);
                bad[i] ^= flip;
                let crc = crc32c::crc32c(&bad[CRC_END..]);
                bad[17..21].copy_from_slice(&crc.to_be_bytes());
                for b in batches(bad.freeze()).unwrap() {
                    b.records(&mut Vec::new()).unwrap().for_each(drop);
                }
            }
        }
    }

    fn txn_batch(base: i64, pid: i64, control: Option<bool>) -> Batch {
        let mut b = BatchBuilder::default();
        match control {
            Some(commit) => b.push(0, Some(&[0, 0, 0, commit as u8]), Some(&[0; 6])),
            None => b.push(0, None, Some(b"x")),
        }
        let stamp = Stamp {
            producer_id: pid,
            producer_epoch: 0,
            base_sequence: 0,
            transactional: true,
        };
        let data = b.finish(KafkaCompression::None, stamp).unwrap();
        let mut b = batches(data).unwrap().remove(0);
        (b.base_offset, b.last_offset) = (base, base);
        if control.is_some() {
            b.attributes |= CONTROL;
        }
        b
    }

    #[test]
    fn aborted_transactions_are_hidden() {
        let data = vec![
            txn_batch(0, 1, None),
            txn_batch(1, 2, None),
            txn_batch(2, 1, Some(false)), // producer 1 aborts offset 0
            txn_batch(3, 1, None),
            txn_batch(4, 2, Some(true)),
            txn_batch(5, 1, Some(true)),
            txn_batch(6, 1, None),
            txn_batch(7, 1, Some(false)), // and offset 6
        ];
        let got = committed(data, &[(1, 0), (1, 6)]).unwrap();
        assert_eq!(
            got.iter().map(|b| b.base_offset).collect::<Vec<_>>(),
            [1, 3]
        );
    }
}
