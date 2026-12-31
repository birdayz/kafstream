//! Kafka record batches. Producers write v2; consumers also read v0 and v1.
//!
//! Reading borrows keys and values from the decompressed batch instead of allocating per record.

mod legacy;

use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::compression::{KafkaCompression, MAX_DECOMPRESSED_KAFKA_BATCH_BYTES, decompress_into};
use crate::{Error, Result};

/// Everything in front of the records.
const HEADER: usize = 61;
/// Base offset and length, which the length field does not count.
const PREFIX: usize = 12;
/// The CRC covers everything after itself.
const CRC_END: usize = 21;

const LOG_APPEND_TIME: i16 = 1 << 3;
const TRANSACTIONAL: i16 = 1 << 4;
const CONTROL: i16 = 1 << 5;
const DELETE_HORIZON: i16 = 1 << 6;

/// One batch as it came from the broker, records still compressed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Batch {
    pub base_offset: i64,
    pub last_offset: i64,
    pub base_timestamp: i64,
    pub max_timestamp: i64,
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub count: usize,
    /// The epoch of the leader that has written it, if it is known.
    pub leader_epoch: Option<i32>,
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

    /// If this batch was compacted with a delete horizon, the header stores it as the base timestamp.
    pub fn delete_horizon_ms(&self) -> Option<i64> {
        (self.attributes & DELETE_HORIZON != 0).then_some(self.base_timestamp)
    }

    /// Decompresses into `buf`, which can be reused, and iterates over the records.
    pub fn records<'a>(&'a self, buf: &'a mut Vec<u8>) -> Result<Records<'a>> {
        let codec = match if self.count == 0 {
            0
        } else {
            self.attributes & 7
        } {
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
        Ok(self.read(data))
    }

    fn read<'a>(&self, data: &'a [u8]) -> Records<'a> {
        Records {
            data,
            left: self.count,
            base_offset: self.base_offset,
            base_timestamp: self.base_timestamp,
            log_append_time: (self.attributes & LOG_APPEND_TIME != 0).then_some(self.max_timestamp),
        }
    }

    /// The same batch without compression. Its records can be read many times then, see [`Self::plain`].
    pub(crate) fn unpacked(mut self) -> Result<Self> {
        let mut buf = Vec::new();
        self.records(&mut buf)?;
        if self.count > 0 && self.attributes & 7 != 0 {
            self.records = buf.into();
            self.attributes &= !7;
        }
        Ok(self)
    }

    /// The records of a batch that is [`unpacked`](Self::unpacked).
    pub(crate) fn plain(&self) -> Records<'_> {
        debug_assert!(self.count == 0 || self.attributes & 7 == 0);
        self.read(&self.records)
    }

    /// Takes a prefix of an unpacked batch for one poll, skipping records before a seek.
    /// Both slices keep the original bases: offsets and timestamps on the wire are deltas.
    pub(crate) fn take_visible(&mut self, start: i64, limit: usize) -> Result<Option<Self>> {
        let mut records = self.plain();
        let mut skip = 0;
        let mut count = 0;
        let mut last_offset = None;
        let mut left = self.count;
        let mut end = 0;
        while count < limit {
            let offset = match records.next() {
                Some(Ok(record)) => record.offset,
                // The iterator stops on a decoding error. Keep its bytes to report on the next poll.
                Some(Err(_)) if count > 0 => break,
                Some(Err(error)) => return Err(error),
                None => break,
            };
            if offset == i64::MAX
                || offset > self.last_offset
                || last_offset.is_some_and(|last| offset <= last)
            {
                return Err(Error::protocol("invalid record offset in batch"));
            }
            end = self.records.len() - records.data.len();
            left = records.left;
            if offset < start {
                skip = end;
            } else {
                last_offset = Some(offset);
                count += 1;
            }
        }
        self.count = left;
        let bytes = self.records.split_to(end);
        Ok(last_offset.map(|last_offset| Self {
            records: bytes.slice(skip..),
            count,
            last_offset,
            ..self.clone()
        }))
    }

    /// If this ends a transaction of its producer: whether it commits it.
    pub fn marker(&self) -> Result<Option<bool>> {
        if !self.is_control() || self.count == 0 {
            return Ok(None);
        }
        let mut buf = Vec::new();
        let record = self.records(&mut buf)?.next();
        let mut key = record.transpose()?.and_then(|r| r.key).unwrap_or_default();
        // Future versions keep these two fields. Other control types do not end transactions.
        if key.len() < 4 || key.get_i16() < 0 {
            return Err(Error::protocol("malformed control record key"));
        }
        match key.get_i16() {
            0 => Ok(Some(false)),
            1 => Ok(Some(true)),
            _ => Ok(None),
        }
    }
}

/// Offset after the last complete batch, from the headers alone.
pub fn next_offset(data: &[u8]) -> Option<i64> {
    checked_next_offset(data).ok().flatten()
}

pub(crate) fn checked_next_offset(data: &[u8]) -> Result<Option<i64>> {
    Ok(end_of(data, false)?.map(|(next, _)| next))
}

/// Offset after the last complete batch, and the epoch of the leader that has written it.
/// A queue can deliver the prefix and report a bad trailing header on the following poll.
pub(crate) fn end_of(mut data: &[u8], allow_prefix: bool) -> Result<Option<(i64, Option<i32>)>> {
    let mut next = None;
    loop {
        let len = match complete_batch_len(data) {
            Ok(Some(len)) => len,
            Ok(None) => break,
            Err(_) if allow_prefix && next.is_some() => break,
            Err(e) => return Err(e),
        };
        let delta = if data[16] == 2 {
            i64::from((&data[23..]).get_i32())
        } else {
            0
        };
        let offset = (&data[..8])
            .get_i64()
            .checked_add(delta + 1)
            .ok_or_else(|| Error::protocol("record batch offsets overflow"))?;
        let epoch = if data[16] == 2 {
            Some((&data[12..]).get_i32()).filter(|e| *e >= 0)
        } else {
            None
        };
        next = Some((offset, epoch));
        data = &data[len..];
    }
    Ok(next)
}

fn complete_batch_len(data: &[u8]) -> Result<Option<usize>> {
    if data.len() < PREFIX {
        return Ok(None);
    }
    let len = (&data[8..]).get_i32();
    if len < legacy::MIN_RECORD_SIZE as i32 {
        return Err(Error::protocol("record batch too short"));
    }
    let Some(&magic) = data.get(16) else {
        return Ok(None);
    };
    let min_size = match magic {
        2 => HEADER,
        0 => PREFIX + legacy::MIN_RECORD_SIZE,
        1 => PREFIX + legacy::MIN_RECORD_SIZE + 8,
        _ => {
            return Err(Error::protocol(format!(
                "unsupported message format {magic}"
            )));
        }
    };
    let len = len as usize + PREFIX;
    if len < min_size {
        return Err(Error::protocol("record batch too short"));
    }
    Ok((len <= data.len()).then_some(len))
}

/// Splits fetched data into batches and checks their CRC. Brokers may cut off the last batch, which is
/// ignored.
pub fn batches(data: Bytes) -> Result<Vec<Batch>> {
    batches_with(data, true)
}

/// Without `check_crcs`, broken data may come out as records.
pub(crate) fn batches_with(data: Bytes, check_crcs: bool) -> Result<Vec<Batch>> {
    let mut out = Vec::new();
    read_batches(data, check_crcs, i64::MIN, &mut out)?;
    Ok(out)
}

/// Leaves all complete batches before the first error in `out`.
pub(crate) fn read_batches(
    mut data: Bytes,
    check_crcs: bool,
    start: i64,
    out: &mut Vec<Batch>,
) -> Result<()> {
    while let Some(len) = complete_batch_len(&data)? {
        let batch = data.split_to(len);
        if batch[16] != 2 {
            // A legacy record has its own checksum. A seek can skip it, but only if
            // we know its complete length and it is not a compressed message set.
            if batch[17] & 7 == 0 && (&batch[..8]).get_i64() < start {
                continue;
            }
            legacy::read_batch(&batch, out)?;
            continue;
        }
        if check_crcs && crc32c::crc32c(&batch[CRC_END..]) != (&batch[17..]).get_u32() {
            return Err(Error::protocol("record batch has a bad CRC"));
        }
        let mut h = &batch[CRC_END..HEADER];
        let base_offset = (&batch[..]).get_i64();
        let attributes = h.get_i16();
        let last_offset = base_offset
            .checked_add(i64::from(h.get_i32()))
            .ok_or_else(|| Error::protocol("record batch offsets overflow"))?;
        let count = usize::try_from((&batch[57..]).get_i32())
            .map_err(|_| Error::protocol("negative record count"))?;
        out.push(Batch {
            base_offset,
            attributes,
            last_offset,
            base_timestamp: h.get_i64(),
            max_timestamp: h.get_i64(),
            producer_id: h.get_i64(),
            producer_epoch: h.get_i16(),
            count,
            leader_epoch: Some((&batch[12..]).get_i32()).filter(|e| *e >= 0),
            records: batch.slice(HEADER..),
        });
    }
    Ok(())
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
    let mut out = Vec::with_capacity(batches.len());
    classify(batches, aborted, |b, fate| {
        out.push((b, fate));
        Ok(())
    })?;
    Ok(out)
}

/// The consumer may already have records to return when a later marker is corrupt.
pub(crate) fn classify(
    batches: Vec<Batch>,
    aborted: &[(i64, i64)],
    mut visit: impl FnMut(Batch, Fate) -> Result<()>,
) -> Result<()> {
    let mut pending = aborted.to_vec();
    pending.sort_by_key(|(_, first)| std::cmp::Reverse(*first));
    let mut active = Vec::new();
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
        } else if b.is_control() {
            continue;
        } else if b.is_transactional() && active.contains(&b.producer_id) {
            Fate::Aborted
        } else {
            Fate::Committed
        };
        visit(b, fate)?;
    }
    Ok(())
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

    /// Name and value of each header, in order. A null value appears as an empty slice.
    pub fn iter(&self) -> impl Iterator<Item = (&'a str, &'a [u8])> + use<'a> {
        self.iter_nullable()
            .map(|(name, value)| (name, value.unwrap_or_default()))
    }

    /// Name and value of each header, distinguishing null from an empty value.
    pub fn iter_nullable(&self) -> impl Iterator<Item = (&'a str, Option<&'a [u8]>)> + use<'a> {
        self.fields().map(|(name, value, _)| (name, value))
    }

    fn parts(&self) -> (i64, &'a [u8]) {
        let mut data = self.data;
        let count = if self.count == UNREAD {
            varint::<5>(&mut data).unwrap_or(0)
        } else {
            self.count
        };
        if count <= 0 || count > (data.len() / 2) as i64 {
            return (0, &[]);
        }
        (count, data)
    }

    fn fields(&self) -> impl Iterator<Item = (&'a str, Option<&'a [u8]>, &'a [u8])> + use<'a> {
        let (count, mut data) = self.parts();
        (0..count).map_while(move |_| {
            let before = data;
            let (name, value) = read_header(&mut data)?;
            let raw = &before[..before.len() - data.len()];
            Some((str::from_utf8(name).ok()?, value, raw))
        })
    }

    /// The last header with that name. `Some(None)` means its value is null.
    pub fn last(&self, name: &str) -> Option<Option<&'a [u8]>> {
        self.iter_nullable()
            .filter(|h| h.0 == name)
            .map(|h| h.1)
            .last()
    }

    /// The first header with that name.
    pub fn get(&self, name: &str) -> Option<&'a [u8]> {
        let (mut count, mut data) = (self.count, self.data);
        if count == UNREAD {
            count = varint::<5>(&mut data)?;
        }
        for _ in 0..count {
            let (key, value) = read_header(&mut data)?;
            if key == name.as_bytes() {
                return Some(value.unwrap_or_default());
            }
        }
        None
    }
}

impl PartialEq for HeadersRef<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.iter_nullable().eq(other.iter_nullable())
    }
}

impl Eq for HeadersRef<'_> {}

impl std::fmt::Debug for HeadersRef<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let text = |v: &[u8]| String::from_utf8_lossy(v).into_owned();
        f.debug_map()
            .entries(self.iter_nullable().map(|(n, v)| (n, v.map(text))))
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
        self.append_nullable(name, Some(value.as_ref()));
    }

    pub fn append_nullable(&mut self, name: &str, value: Option<&[u8]>) {
        put_varint(&mut self.data, name.len() as i64);
        self.data.extend_from_slice(name.as_bytes());
        if let Some(value) = value {
            put_varint(&mut self.data, value.len() as i64);
            self.data.extend_from_slice(value);
        } else {
            put_varint(&mut self.data, -1);
        }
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

    pub fn iter_nullable(&self) -> impl Iterator<Item = (&str, Option<&[u8]>)> {
        self.as_ref().iter_nullable()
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
    log_append_time: Option<i64>,
}

impl<'a> Iterator for Records<'a> {
    type Item = Result<Record<'a>>;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        self.left = self.left.checked_sub(1)?;
        if let Some(record) = self.read()
            && (self.left != 0 || self.data.is_empty())
        {
            return Some(Ok(record));
        }
        self.left = 0;
        Some(Err(Error::protocol(
            "malformed record or incorrect batch count",
        )))
    }
}

impl<'a> Records<'a> {
    #[inline]
    fn read(&mut self) -> Option<Record<'a>> {
        let len = varint::<5>(&mut self.data)?;
        let mut r = take(&mut self.data, len)?;
        take(&mut r, 1)?; // attributes, unused
        let delta = varint::<10>(&mut r)?;
        let timestamp = self
            .log_append_time
            .unwrap_or(self.base_timestamp.wrapping_add(delta));
        let offset = self.base_offset.checked_add(varint::<5>(&mut r)?)?;
        let key = nullable(&mut r)?;
        let value = nullable(&mut r)?;
        let headers = if r == [0] {
            HeadersRef::default()
        } else {
            let count = varint::<5>(&mut r)?;
            if !valid_headers(r, count) {
                return None;
            }
            HeadersRef { count, data: r }
        };
        Some(Record {
            offset,
            timestamp,
            key,
            value,
            headers,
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
    match varint::<5>(b)? {
        n if n < 0 => Some(None),
        n => take(b, n).map(Some),
    }
}

#[inline(never)]
fn valid_headers(data: &[u8], count: i64) -> bool {
    if count as u64 > (data.len() / 2) as u64 {
        return false;
    }
    let mut pos = 0;
    for _ in 0..count {
        let Some(&key) = data.get(pos) else {
            return false;
        };
        if key & 0x81 == 0 {
            let val_pos = pos + 1 + usize::from(key >> 1);
            let Some(&val) = data.get(val_pos) else {
                return false;
            };
            if val < 0x80 {
                // A negative ZigZag length is null and takes no bytes beyond the length.
                let size = usize::from(if val & 1 == 0 { val >> 1 } else { 0 });
                pos = val_pos + 1 + size;
                continue;
            }
        }
        let mut tail = &data[pos..];
        if read_header_long(&mut tail).is_none() {
            return false;
        }
        pos = data.len() - tail.len();
    }
    pos == data.len()
}

#[inline(always)]
fn read_header<'a>(data: &mut &'a [u8]) -> Option<(&'a [u8], Option<&'a [u8]>)> {
    // Usually both ZigZag lengths fit in one byte. Skip each field with one bounds check.
    let key = *data.first()?;
    if key & 0x81 == 0 {
        let key_end = 1 + usize::from(key >> 1);
        let value = *data.get(key_end)?;
        if value < 0x80 {
            let value_start = key_end + 1;
            let value_len = if value & 1 == 0 {
                usize::from(value >> 1)
            } else {
                0
            };
            let (header, tail) = data.split_at_checked(value_start + value_len)?;
            *data = tail;
            return Some((
                &header[1..key_end],
                (value & 1 == 0).then_some(&header[value_start..]),
            ));
        }
    }
    read_header_long(data)
}

#[cold]
fn read_header_long<'a>(data: &mut &'a [u8]) -> Option<(&'a [u8], Option<&'a [u8]>)> {
    let length = varint::<5>(data)?;
    let key = take(data, length)?;
    let value = nullable(data)?;
    Some((key, value))
}

#[inline]
fn varint<const N: usize>(b: &mut &[u8]) -> Option<i64> {
    let (&first, tail) = b.split_first()?;
    let decode = |v: u64| (v >> 1) as i64 ^ -((v & 1) as i64);
    if first < 0x80 {
        *b = tail;
        return Some(decode(u64::from(first)));
    }
    let mut v = u64::from(first & 0x7f);
    for (i, &byte) in tail.iter().enumerate().take(N - 1) {
        let shift = 7 * (i + 1);
        v |= u64::from(byte & 0x7f) << shift;
        if byte < 0x80 {
            if i == N - 2 && byte > if N == 5 { 0x0f } else { 0x01 } {
                return None;
            }
            *b = &tail[i + 1..];
            return Some(decode(v));
        }
    }
    None
}

#[inline]
fn put_varint(buf: &mut impl BufMut, v: i64) {
    let mut v = ((v << 1) ^ (v >> 63)) as u64;
    while v >= 0x80 {
        buf.put_u8(v as u8 | 0x80);
        v >>= 7;
    }
    buf.put_u8(v as u8);
}

#[inline]
pub(crate) fn varint_len(v: i64) -> usize {
    let v = ((v << 1) ^ (v >> 63)) as u64;
    (64 - (v | 1).leading_zeros() as usize).div_ceil(7)
}

/// Size of a record, without the number in front that says it.
#[inline]
pub(crate) fn record_size(
    time: i64,
    offset: i64,
    key: Option<&[u8]>,
    value: Option<&[u8]>,
    headers: HeadersRef<'_>,
) -> usize {
    let field = |f: Option<&[u8]>| f.map_or(1, |b| varint_len(b.len() as i64) + b.len());
    let count = (headers.count != UNREAD).then_some(headers.count);
    let headers = count.map_or(0, varint_len) + headers.data.len();
    // The attributes take one byte.
    1 + varint_len(time) + varint_len(offset) + field(key) + field(value) + headers
}

/// Appends a record. `size` is that of [`record_size`], and time and offset count from the first record of the batch.
#[inline]
pub(crate) fn put_record(
    buf: &mut Vec<u8>,
    size: usize,
    time: i64,
    offset: i64,
    key: Option<&[u8]>,
    value: Option<&[u8]>,
    headers: HeadersRef<'_>,
) {
    /// Small numbers are collected here, because each write to a vector has a price.
    struct Small([u8; 32], usize);
    impl Small {
        #[inline]
        fn put(&mut self, v: i64) {
            let mut v = ((v << 1) ^ (v >> 63)) as u64;
            while v >= 0x80 {
                self.byte(v as u8 | 0x80);
                v >>= 7;
            }
            self.byte(v as u8);
        }
        #[inline]
        fn byte(&mut self, b: u8) {
            self.0[self.1] = b;
            self.1 += 1;
        }
    }
    buf.reserve(size + 5);
    let mut small = Small([0; 32], 0);
    small.put(size as i64);
    small.byte(0);
    small.put(time);
    small.put(offset);
    for f in [key, value] {
        small.put(f.map_or(-1, |b| b.len() as i64));
        if let Some(b) = f {
            buf.extend_from_slice(&small.0[..small.1]);
            small.1 = 0;
            buf.extend_from_slice(b);
        }
    }
    if headers.count != UNREAD {
        small.put(headers.count);
    }
    buf.extend_from_slice(&small.0[..small.1]);
    buf.extend_from_slice(headers.data);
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
        self.push_at(i64::from(self.count), timestamp, key, value, headers);
    }

    #[inline]
    fn push_at(
        &mut self,
        offset: i64,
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
        if self.is_empty() {
            return Ok(Bytes::new());
        }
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
        let len = i32::try_from(out.len() - PREFIX)
            .map_err(|_| Error::protocol("record batch too large"))?;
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

    /// Java: DefaultRecordBatchTest.testInvalidCrc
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

    /// Java: MemoryRecordsBuilderTest.testWriteEmptyRecordSet
    #[test]
    fn an_empty_builder_writes_no_batch() {
        let mut b = BatchBuilder::default();
        for codec in CODECS {
            assert!(b.finish(codec, Stamp::NONE).unwrap().is_empty());
        }
        b.push(5, None, None);
        assert!(
            !b.finish(KafkaCompression::None, Stamp::NONE)
                .unwrap()
                .is_empty()
        );
        assert!(
            b.finish(KafkaCompression::None, Stamp::NONE)
                .unwrap()
                .is_empty()
        );
    }

    /// Java: Crc32CTest.testValue, MemoryRecordsTest.testChecksum
    #[test]
    fn crc32c_matches_kafka_vectors() {
        assert_eq!(crc32c::crc32c(b"Some String"), 608_512_271);
        let mut b = BatchBuilder::default();
        b.push(283843, Some(b"key1"), Some(b"value1"));
        b.push(1234, Some(b"key2"), Some(b"value2"));
        let bytes = b.finish(KafkaCompression::None, Stamp::NONE).unwrap();
        assert_eq!((&bytes[17..]).get_u32(), 3_851_219_455);
    }

    #[test]
    fn poll_returns_good_records_before_an_unreadable_one() {
        let mut builder = BatchBuilder::default();
        builder.push(0, None, Some(b"first"));
        builder.push(1, None, Some(b"second"));
        let bytes = builder.finish(KafkaCompression::None, Stamp::NONE).unwrap();
        let mut batch = batches(bytes).unwrap().remove(0);
        batch.records.truncate(batch.records.len() - 1);
        let good = batch.take_visible(0, 10).unwrap().unwrap();
        assert_eq!((good.count, good.last_offset), (1, 0));
        assert_eq!(
            good.plain().next().unwrap().unwrap().value,
            Some(&b"first"[..])
        );
        for _ in 0..2 {
            assert!(batch.take_visible(1, 10).is_err());
            assert_eq!(batch.count, 1);
        }
    }

    #[test]
    fn poll_limit_uses_record_offsets_not_their_index() {
        let mut builder = BatchBuilder::default();
        for i in 0..4 {
            builder.push(i, None, None);
        }
        let bytes = builder.finish(KafkaCompression::None, Stamp::NONE).unwrap();
        let mut batch = batches(bytes).unwrap().remove(0);
        // Four records with gaps after compaction. All the deltas here are single-byte varints.
        let mut data = BytesMut::from(batch.records.as_ref());
        let size = data.len() / 4;
        for (i, offset) in [0, 3, 10, 15].into_iter().enumerate() {
            data[i * size + 3] = 2 * offset;
        }
        batch.records = data.freeze();
        batch.last_offset = 20;
        let first = batch.take_visible(2, 2).unwrap().unwrap();
        assert_eq!((first.count, first.last_offset), (2, 10));
        assert_eq!(
            first.plain().map(|r| r.unwrap().offset).collect::<Vec<_>>(),
            [3, 10]
        );
        let last = batch.take_visible(11, 2).unwrap().unwrap();
        assert_eq!((last.count, last.last_offset), (1, 15));
        assert_eq!(last.plain().next().unwrap().unwrap().timestamp, 3);
        assert_eq!(batch.count, 0);
    }

    /// Java: DefaultRecordBatchTest.buildDefaultRecordBatch, DefaultRecordBatchTest.buildDefaultRecordBatchWithProducerId
    #[test]
    fn batch_offsets_timestamps_and_producer_stamp() {
        for (producer_id, producer_epoch, sequence) in [(-1, -1, -1), (23423, 145, 983)] {
            let mut b = BatchBuilder::default();
            b.push(1, Some(b"a"), Some(b"v"));
            b.push(2, Some(b"b"), Some(b"v"));
            let stamp = Stamp {
                producer_id,
                producer_epoch,
                base_sequence: sequence,
                transactional: false,
            };
            let data = patch_batch(b.finish(KafkaCompression::None, stamp).unwrap(), |data| {
                // The broker writes the offset, which is not covered by the CRC.
                data[..8].copy_from_slice(&1234567_i64.to_be_bytes());
            });
            assert_eq!(next_offset(&data), Some(1234569));
            assert_eq!((&data[53..]).get_i32(), sequence);
            let batch = batches(data).unwrap().pop().unwrap();
            assert_eq!((batch.base_offset, batch.last_offset), (1234567, 1234568));
            assert_eq!(batch.max_timestamp, 2);
            assert_eq!(
                (batch.producer_id, batch.producer_epoch),
                (producer_id, producer_epoch)
            );
            let mut buf = Vec::new();
            let mut records = batch.records(&mut buf).unwrap();
            for (offset, t, key) in [(1234567, 1, &b"a"[..]), (1234568, 2, &b"b"[..])] {
                let record = records.next().unwrap().unwrap();
                assert_eq!(
                    (record.offset, record.timestamp, record.key, record.value),
                    (offset, t, Some(key), Some(&b"v"[..]))
                );
            }
            assert!(records.next().is_none());
        }
    }

    /// Java: DefaultRecordTest.testInvalidKeySize, DefaultRecordTest.testInvalidValueSize, DefaultRecordTest.testInvalidHeaderKey, DefaultRecordTest.testInvalidHeaderValue, DefaultRecordTest.testInvalidSizeOfBodyInBytes, DefaultRecordTest.testUnderflowReadingTimestamp, DefaultRecordTest.testUnderflowReadingVarlong, DefaultRecordTest.testInvalidVarlong
    #[test]
    fn truncated_fields_do_not_borrow_from_the_next_record() {
        let good = [0, 0, 0, 1, 1, 0];
        let invalid = [
            (&[0, 0, 0, 104][..], 4),        // key extends past the body
            (&[0, 0, 0, 1, 104], 5),         // value extends past the body
            (&[0, 0, 0, 1, 1, 2, 20], 7),    // header key extends past the body
            (&[0, 0, 0, 1, 1, 2, 0, 20], 8), // header value extends past the body
            (&good[..], 5),                  // body size is shorter than its fields
            (&[0], 1),                       // no timestamp
            (&[0, 0x80], 2),                 // truncated varlong
            (
                &[
                    0, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80,
                ],
                11,
            ),
        ];
        for (body, len) in invalid {
            let mut wire = BytesMut::new();
            put_varint(&mut wire, len);
            wire.extend_from_slice(body);
            put_varint(&mut wire, good.len() as i64);
            wire.extend_from_slice(&good);
            let mut records = Records {
                data: &wire,
                left: 2,
                base_offset: 0,
                base_timestamp: 0,
                log_append_time: None,
            };
            assert!(records.next().unwrap().is_err(), "{body:?}");
        }
    }

    fn patch_batch(data: Bytes, patch: impl FnOnce(&mut [u8])) -> Bytes {
        let mut data = BytesMut::from(data.as_ref());
        patch(&mut data);
        let crc = crc32c::crc32c(&data[CRC_END..]);
        data[17..21].copy_from_slice(&crc.to_be_bytes());
        data.freeze()
    }

    /// Java: DefaultRecordBatchTest.testInvalidRecordCountTooLittleCompressedV2, DefaultRecordBatchTest.testInvalidRecordCountTooLittleNonCompressedV2
    #[test]
    fn declared_count_too_small() {
        for codec in CODECS {
            let data = patch_batch(encode(&rows(), codec, Stamp::NONE), |data| {
                data[57..61].copy_from_slice(&1_i32.to_be_bytes());
            });
            let batch = batches(data).unwrap().pop().unwrap();
            assert!(
                batch
                    .records(&mut Vec::new())
                    .unwrap()
                    .next()
                    .unwrap()
                    .is_err(),
                "{codec:?}"
            );
        }
    }

    /// Java: DefaultRecordBatchTest.testInvalidRecordCountTooManyCompressedV2, DefaultRecordBatchTest.testInvalidRecordCountTooManyNonCompressedV2
    #[test]
    fn declared_count_too_large() {
        let rows = rows();
        for codec in CODECS {
            let data = patch_batch(encode(&rows, codec, Stamp::NONE), |data| {
                data[57..61].copy_from_slice(&(rows.len() as i32 + 1).to_be_bytes());
            });
            let batch = batches(data).unwrap().pop().unwrap();
            let mut buf = Vec::new();
            let mut records = batch.records(&mut buf).unwrap();
            for _ in &rows {
                assert!(records.next().unwrap().is_ok());
            }
            assert!(records.next().unwrap().is_err(), "{codec:?}");
            assert!(records.next().is_none());
        }
    }

    /// Java: DefaultRecordBatchTest.testSetLogAppendTime
    #[test]
    fn log_append_time_overrides_record_timestamps() {
        let rows = rows();
        for codec in CODECS {
            let data = patch_batch(encode(&rows, codec, Stamp::NONE), |data| {
                data[22] |= 8;
                data[35..43].copy_from_slice(&25_i64.to_be_bytes());
            });
            let batch = batches(data).unwrap().pop().unwrap();
            let mut buf = Vec::new();
            assert_eq!(
                batch
                    .records(&mut buf)
                    .unwrap()
                    .map(|r| r.unwrap().timestamp)
                    .collect::<Vec<_>>(),
                vec![25; rows.len()]
            );
        }
    }

    /// Java: DefaultRecordTest.testBasicSerdeInvalidHeaderCountTooHigh, DefaultRecordTest.testBasicSerdeInvalidHeaderCountTooLow, DefaultRecordTest.testInvalidNumHeaders, DefaultRecordTest.testNullHeaderKey
    #[test]
    fn malformed_headers_invalidate_record() {
        for data in [&[0, 0, 0][..], &[4, 0, 0], &[1], &[2, 1, 0]] {
            let mut builder = BatchBuilder::default();
            builder.push_with(
                0,
                None,
                None,
                HeadersRef {
                    count: UNREAD,
                    data,
                },
            );
            let batch = batches(builder.finish(KafkaCompression::None, Stamp::NONE).unwrap())
                .unwrap()
                .pop()
                .unwrap();
            assert!(
                batch
                    .records(&mut Vec::new())
                    .unwrap()
                    .next()
                    .unwrap()
                    .is_err()
            );
        }
    }

    #[test]
    fn a_bad_fetch_header_is_not_a_dry_fetch() {
        let data = encode(&rows()[..1], KafkaCompression::None, Stamp::NONE);
        assert_eq!(checked_next_offset(&data[..HEADER]).unwrap(), None);
        for (index, bad) in [(16, 10), (11, 0)] {
            let mut corrupted = BytesMut::from(data.as_ref());
            corrupted[index] = bad;
            assert!(checked_next_offset(&corrupted).is_err());
        }
        assert_eq!(checked_next_offset(&data).unwrap(), Some(1));
    }

    #[test]
    fn network_offsets_do_not_overflow() {
        let data = patch_batch(
            encode(&rows(), KafkaCompression::None, Stamp::NONE),
            |data| {
                data[..8].copy_from_slice(&i64::MAX.to_be_bytes());
            },
        );
        assert_eq!(next_offset(&data), None);
        assert!(checked_next_offset(&data).is_err());
        assert!(batches(data).is_err());
    }

    /// Java: RecordHeadersTest.testNew, RecordHeadersTest.testAdd, RecordHeadersTest.testLastHeader, RecordHeadersTest.testRemove, RecordHeadersTest.testAddRemoveInterleaved
    #[test]
    fn duplicate_and_nullable_headers() {
        let mut headers = Headers::new();
        assert!(headers.is_empty());
        assert_eq!(headers.as_ref().last("x"), None);
        headers.append("x", b"first");
        headers.append("y", b"other");
        headers.append_nullable("x", None);
        assert_eq!(headers.as_ref().last("x"), Some(None));
        headers.remove("y");
        headers.append("x", b"");
        let expected = [
            ("x", Some(&b"first"[..])),
            ("x", None),
            ("x", Some(&b""[..])),
        ];
        assert_eq!(headers.iter_nullable().collect::<Vec<_>>(), expected);
        let mut b = BatchBuilder::default();
        b.push_with(50, None, None, headers.as_ref());
        let batch = batches(b.finish(KafkaCompression::None, Stamp::NONE).unwrap())
            .unwrap()
            .pop()
            .unwrap();
        let mut buf = Vec::new();
        let record = batch.records(&mut buf).unwrap().next().unwrap().unwrap();
        assert_eq!(record.headers.iter_nullable().collect::<Vec<_>>(), expected);
        let mut owned = Headers::from(record.headers);
        assert_eq!(owned.encoded_len(), headers.encoded_len());
        assert_eq!(owned.iter_nullable().collect::<Vec<_>>(), expected);
        owned.remove("x");
        assert!(owned.is_empty());
    }

    #[test]
    fn headers_with_multibyte_lengths() {
        let name = "n".repeat(128);
        let value = b"v".repeat(128);
        let mut headers = Headers::new();
        headers.append(&name, b"value");
        headers.append("name", &value);
        headers.append_nullable("null", None);
        let mut b = BatchBuilder::default();
        b.push_with(50, None, None, headers.as_ref());
        let batch = batches(b.finish(KafkaCompression::None, Stamp::NONE).unwrap())
            .unwrap()
            .pop()
            .unwrap();
        let mut buf = Vec::new();
        let record = batch.records(&mut buf).unwrap().next().unwrap().unwrap();
        assert_eq!(Headers::from(record.headers), headers);
    }

    /// Java: MemoryRecordsBuilderTest.testRecordTimestampsWithDeleteHorizon
    #[test]
    fn delete_horizon_is_the_base_timestamp() {
        for codec in CODECS {
            let mut b = BatchBuilder::default();
            b.push(100, Some(b"0"), Some(b"0"));
            b.push(150, Some(b"1"), None);
            b.push(200, Some(b"2"), Some(b"2"));
            let data = patch_batch(b.finish(codec, Stamp::NONE).unwrap(), |data| {
                data[22] |= DELETE_HORIZON as u8;
                data[27..35].copy_from_slice(&50_i64.to_be_bytes());
                data[35..43].copy_from_slice(&150_i64.to_be_bytes());
            });
            let batch = batches(data).unwrap().pop().unwrap();
            let mut buf = Vec::new();
            assert_eq!(batch.delete_horizon_ms(), Some(50));
            assert_eq!(batch.max_timestamp, 150);
            assert_eq!(
                batch
                    .records(&mut buf)
                    .unwrap()
                    .map(|r| r.unwrap().timestamp)
                    .collect::<Vec<_>>(),
                [50, 100, 150]
            );
        }
    }

    /// Java: ControlRecordTypeTest.testParseUnknownType, ControlRecordTypeTest.testParseUnknownVersion
    #[test]
    fn marker_type_and_version() {
        for (key, expected) in [
            (&[0, 0, 1, 81][..], None),
            (&[0, 5, 0, 0, 0, 0, 91, 136], Some(false)),
            (&[0, 0, 0, 1], Some(true)),
        ] {
            let mut b = BatchBuilder::default();
            b.push(0, Some(key), None);
            let data = patch_batch(
                b.finish(KafkaCompression::None, Stamp::NONE).unwrap(),
                |data| {
                    data[22] |= CONTROL as u8;
                },
            );
            let batch = batches(data).unwrap().pop().unwrap();
            assert_eq!(batch.marker().unwrap(), expected);
            assert!(committed(vec![batch], &[]).unwrap().is_empty());
        }
    }

    /// Java: ByteUtilsTest.testVarintSerde, ByteUtilsTest.testVarlongSerde, ByteUtilsTest.testSizeOfVarlong
    #[test]
    fn signed_varints_at_width_boundaries() {
        let mut values = vec![i64::MIN, i64::MAX, 0, -1, 1];
        for shift in (6..63).step_by(7) {
            let edge = 1_i64 << shift;
            values.extend([edge - 1, edge, -edge, -edge - 1]);
        }
        for value in values {
            let mut wire = BytesMut::new();
            put_varint(&mut wire, value);
            assert_eq!(wire.len(), varint_len(value));
            assert_eq!(varint::<10>(&mut &wire[..]), Some(value));
            if i32::try_from(value).is_ok() {
                assert_eq!(varint::<5>(&mut &wire[..]), Some(value));
            }
        }
    }

    /// Java: ByteUtilsTest.testInvalidVarint, ByteUtilsTest.testInvalidVarlong
    #[test]
    fn varints_cannot_exceed_their_wire_width() {
        assert_eq!(varint::<5>(&mut &[0x80; 6][..]), None);
        assert_eq!(varint::<10>(&mut &[0x80; 11][..]), None);
        assert_eq!(varint::<5>(&mut &[0x80, 0x80, 0x80, 0x80, 0x10][..]), None);
        assert_eq!(
            varint::<10>(&mut &[0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 2][..]),
            None
        );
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

    /// Java: FetcherTest.testEmptyControlBatch, FetchRequestManagerTest.testEmptyControlBatch
    #[test]
    fn an_empty_control_batch_does_not_hide_committed_records() {
        let mut empty = txn_batch(0, 1, Some(false));
        empty.count = 0;
        empty.records = Bytes::new();
        let got = committed(
            vec![
                empty,
                txn_batch(1, 1, None),
                txn_batch(2, 1, None),
                txn_batch(3, 1, Some(true)),
            ],
            &[],
        )
        .unwrap();
        assert_eq!(
            got.iter().map(|b| b.base_offset).collect::<Vec<_>>(),
            [1, 2]
        );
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
