//! A batch of records for one partition.

use std::sync::Arc;

use bytes::{BufMut, Bytes, BytesMut};
use tokio::time::{Duration, Instant};

use super::outcome::{Done, NOWHERE, Outcome, Sent};
use super::queues::Grant;
use super::transactions::Identity;
use crate::records::{HeadersRef, put_record, record_size, varint_len};
use crate::{Error, Result};

/// Everything in front of the records.
pub(super) const HEADER: usize = 61;
/// The most that a record needs in addition when it is not the first one, and later or earlier than that.
const RECORD_OVERHEAD: usize = 18;
/// Memory for records comes in pieces of this size. They fit into the cache of a processor, and into a block of lz4.
const PIECE: usize = 64 << 10;
/// Batches turn out larger than what the last ones make us expect.
const SAFETY: f32 = 1.05;

/// The bytes of a record.
#[derive(Clone, Copy)]
pub(super) struct Row<'a> {
    pub timestamp: i64,
    pub key: Option<&'a [u8]>,
    pub value: Option<&'a [u8]>,
    pub headers: HeadersRef<'a>,
}

impl Row<'_> {
    /// How much a batch needs for this record alone, at most and without compression.
    #[inline]
    pub fn upper_bound(&self) -> usize {
        HEADER + RECORD_OVERHEAD + record_size(0, 0, self.key, self.value, self.headers)
    }
}

/// How the sender has numbered a batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Stamp {
    pub by: Identity,
    pub sequence: i32,
    pub transactional: bool,
}

pub(super) struct Batch {
    pub outcome: Arc<Outcome>,
    pub created: Instant,
    /// The transaction that was open when it was begun.
    pub transaction: u64,
    pub count: u32,
    base_timestamp: i64,
    max_timestamp: i64,
    /// Not compressed yet, in pieces of which only the last one has room.
    raw: Vec<Vec<u8>>,
    last: Vec<u8>,
    raw_size: usize,
    /// What is sent, and its size. That is known when the batch is closed.
    packed: Option<Vec<Bytes>>,
    packed_size: usize,
    codec: i16,
    /// It takes no more records when it has this size.
    limit: usize,
    /// How well it is expected to be compressed, or `None` without compression. Later, how well it was.
    pub ratio: Option<f32>,
    sealed: bool,
    memory: Option<Grant>,

    // From here on for the sender.
    /// The number of the batch, which its requests know it by.
    pub id: u64,
    pub stamp: Option<Stamp>,
    /// How often it was sent and has failed.
    pub attempts: u32,
    /// A transactional attempt may be in the log even though it failed (K-8).
    pub may_be_written: bool,
    /// It is not sent again before that, except if there is a new leader.
    pub not_before: Option<Instant>,
    /// The newest leader that was known when it was tried, and the number of the attempt that was the first with it.
    pub leader_epoch: Option<i32>,
    pub leader_since: u32,
    /// A request with it has no answer yet.
    pub in_flight: bool,
    /// Its sequence number has changed since it was sent.
    pub renumbered: bool,
}

impl Batch {
    /// `size` is that of `batch.size`, or of the first record if that is larger.
    pub fn new(
        outcome: Arc<Outcome>,
        created: Instant,
        transaction: u64,
        size: usize,
        ratio: Option<f32>,
        memory: Option<Grant>,
    ) -> Self {
        Batch {
            outcome,
            created,
            transaction,
            count: 0,
            base_timestamp: 0,
            max_timestamp: 0,
            raw: Vec::new(),
            last: warm(size.saturating_sub(HEADER).min(PIECE)),
            raw_size: 0,
            packed: None,
            packed_size: 0,
            codec: 0,
            limit: size,
            ratio,
            sealed: false,
            memory,
            id: 0,
            stamp: None,
            attempts: 0,
            may_be_written: false,
            not_before: None,
            leader_epoch: None,
            leader_since: 0,
            in_flight: false,
            renumbered: false,
        }
    }

    /// Its size when it is sent, as far as that is known.
    #[inline]
    pub fn size(&self) -> usize {
        match (&self.packed, self.ratio) {
            (Some(_), _) => HEADER + self.packed_size,
            (None, None) => HEADER + self.raw_size,
            (None, Some(ratio)) => HEADER + (self.raw_size as f32 * ratio * SAFETY) as usize,
        }
    }

    #[inline]
    pub fn is_full(&self) -> bool {
        self.sealed || self.count > 0 && self.limit <= self.size()
    }

    /// No more records.
    pub fn seal(&mut self) {
        self.sealed = true;
    }

    /// Adds a record if there is room. There is always room for the first one.
    #[inline(always)]
    pub fn push(&mut self, row: &Row<'_>) -> Option<Sent> {
        if self.is_full() {
            return None;
        }
        if self.count == 0 {
            self.base_timestamp = row.timestamp;
            self.max_timestamp = row.timestamp;
        }
        let time = row.timestamp.wrapping_sub(self.base_timestamp);
        let len = record_size(time, i64::from(self.count), row.key, row.value, row.headers);
        let size = varint_len(len as i64) + len;
        // This does not count on the compression of the new record.
        if self.count > 0 && self.limit < self.size() + size {
            return None;
        }
        // Compressed records can take a lot more room before they are compressed.
        if self.ratio.is_some() && self.count > 0 {
            let memory = self.memory.as_mut();
            if memory.is_some_and(|m| !m.grow_to(self.raw_size + size)) {
                return None;
            }
        }
        let room = self.last.capacity();
        if self.last.len() + size > room && room >= PIECE {
            let next = warm(PIECE.max(size));
            self.raw.push(std::mem::replace(&mut self.last, next));
        }
        self.raw_size += size;
        put_record(
            &mut self.last,
            len,
            time,
            i64::from(self.count),
            row.key,
            row.value,
            row.headers,
        );
        self.max_timestamp = self.max_timestamp.max(row.timestamp);
        let index = self.count;
        self.count += 1;
        Some(Sent {
            outcome: self.outcome.clone(),
            index,
            timestamp: row.timestamp,
            slot: NOWHERE,
        })
    }

    /// Compresses the records. Returns how much smaller they have become, if they were not compressed before.
    pub fn pack(
        &mut self,
        compress: impl FnOnce(Vec<Vec<u8>>) -> Result<(i16, Vec<Bytes>)>,
    ) -> Result<Option<f32>> {
        self.sealed = true;
        if self.packed.is_some() {
            return Ok(None);
        }
        let mut raw = std::mem::take(&mut self.raw);
        raw.push(std::mem::take(&mut self.last));
        let (codec, packed) = compress(raw)?;
        self.packed_size = packed.iter().map(Bytes::len).sum();
        let ratio = self.packed_size as f32 / self.raw_size as f32;
        if let Some(memory) = &mut self.memory {
            memory.shrink_to(HEADER + self.packed_size);
        }
        self.ratio = self.ratio.map(|_| ratio);
        (self.codec, self.packed) = (codec, Some(packed));
        Ok(Some(ratio))
    }

    pub fn is_compressed(&self) -> bool {
        self.codec != 0
    }

    /// Writes everything in front of the records, and returns those.
    pub fn encode(&self, out: &mut BytesMut) -> &[Bytes] {
        let records = self.packed.as_deref().unwrap_or_default();
        let start = out.len();
        out.put_i64(0); // the broker decides the offset
        out.put_i32((self.size() - 12) as i32);
        out.put_i32(-1); // epoch of the leader
        out.put_u8(2);
        out.put_u32(0);
        let stamp = self.stamp.unwrap_or(Stamp {
            by: Identity::NONE,
            sequence: -1,
            transactional: false,
        });
        out.put_i16(self.codec | i16::from(stamp.transactional) << 4);
        out.put_i32(self.count as i32 - 1);
        out.put_i64(self.base_timestamp);
        out.put_i64(self.max_timestamp);
        out.put_i64(stamp.by.id);
        out.put_i16(stamp.by.epoch);
        out.put_i32(stamp.sequence);
        out.put_i32(self.count as i32);
        // The checksum is for everything behind itself.
        let crc = crc32c::crc32c(&out[start + 21..]);
        let crc = records
            .iter()
            .fold(crc, |crc, r| crc32c::crc32c_append(crc, r));
        out[start + 17..start + 21].copy_from_slice(&crc.to_be_bytes());
        records
    }

    /// The sequence number of its last record.
    pub fn last_sequence(&self) -> Option<i32> {
        Some(add_sequence(self.stamp?.sequence, self.count - 1))
    }

    pub fn is_older_than(&self, timeout: Duration, now: Instant) -> bool {
        now.saturating_duration_since(self.created) >= timeout
    }

    /// The first attempt with a new leader does not have to wait.
    pub fn has_new_leader(&self) -> bool {
        self.attempts > 0 && self.attempts == self.leader_since
    }

    pub fn see_leader(&mut self, epoch: Option<i32>) {
        if epoch.is_some() && epoch > self.leader_epoch {
            (self.leader_epoch, self.leader_since) = (epoch, self.attempts);
        }
    }

    pub fn finish(self, done: Done) {
        // The memory is free before anybody hears of it.
        drop(self.memory);
        self.outcome.finish(done);
    }

    pub fn fail(self, e: Error) {
        self.finish(Done::Failed(e, Default::default()));
    }

    /// Several smaller ones with the same records, if the broker says that it is too large. They have this size, or less if all
    /// records would be in one batch again.
    pub fn split(self, mut size: usize, ratio: Option<f32>) -> Result<Vec<Batch>> {
        let mut header = BytesMut::with_capacity(HEADER);
        let records = self.encode(&mut header);
        records.iter().for_each(|r| header.extend_from_slice(r));
        let all = crate::records::batches(header.freeze())?;
        let mut buf = Vec::new();
        let records = all[0].records(&mut buf)?;
        let mut parts: Vec<(u32, Batch)>;
        loop {
            parts = Vec::new();
            for (i, r) in records.clone().enumerate() {
                let r = r?;
                let row = Row {
                    timestamp: r.timestamp,
                    key: r.key,
                    value: r.value,
                    headers: r.headers,
                };
                let fits = parts
                    .last_mut()
                    .is_some_and(|(_, b)| b.push(&row).is_some());
                if !fits {
                    let outcome = Outcome::new(self.outcome.topic.clone(), self.outcome.partition);
                    let (created, transaction) = (self.created, self.transaction);
                    let mut next = Batch::new(outcome, created, transaction, size, ratio, None);
                    let _ = next.push(&row);
                    parts.push((i as u32, next));
                }
            }
            if parts.len() > 1 || self.count < 2 {
                break;
            }
            // With 1, each record is alone.
            size = size.min(parts[0].1.size()) / 2;
        }
        for (first, part) in &mut parts {
            part.seal();
            part.stamp = self.stamp.map(|s| Stamp {
                sequence: add_sequence(s.sequence, *first),
                ..s
            });
        }
        let split = parts.iter().map(|(i, b)| (*i, b.outcome.clone())).collect();
        self.finish(Done::Split(split));
        Ok(parts.into_iter().map(|(_, b)| b).collect())
    }
}

/// Memory that is in the cache of this processor. Most of the time it was used by another one before, and then each record would
/// wait until its few lines have arrived. All at once is a lot faster.
#[expect(
    clippy::slow_vector_initialization,
    reason = "`vec![0; size]` does nothing if the memory is zero already"
)]
fn warm(size: usize) -> Vec<u8> {
    let mut memory = Vec::with_capacity(size);
    memory.resize(size, 0);
    memory.clear();
    memory
}

/// Sequence numbers go on with 0 after `i32::MAX`.
pub(super) fn add_sequence(sequence: i32, n: u32) -> i32 {
    ((i64::from(sequence) + i64::from(n)) & 0x7fff_ffff) as i32
}
