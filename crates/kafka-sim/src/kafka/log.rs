//! Partitions.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use kafka_client::compression::KafkaCompression;
use kafka_client::records::{BatchBuilder, Stamp, batches};
use kafka_protocol::error::ResponseError as E;
use tokio::time::Instant;

const CONTROL: u8 = 0x20;
const TRANSACTIONAL: u8 = 0x10;

/// The header fields of a batch that matter to a broker.
pub struct Header {
    pub last_offset_delta: i32,
    pub producer_id: i64,
    pub epoch: i16,
    pub sequence: i32,
    pub transactional: bool,
}

impl Header {
    pub fn checksum_matches(batch: &[u8]) -> bool {
        let Some(expected) = batch.get(17..21).and_then(|b| b.first_chunk()) else {
            return false;
        };
        u32::from_be_bytes(*expected) == crc32c::crc32c(&batch[21..])
    }

    pub fn read(batch: &[u8]) -> Option<Header> {
        (batch.len() >= 61 && batch[16] == 2).then_some(())?;
        let i32_at = |at: usize| Some(i32::from_be_bytes(*batch.get(at..)?.first_chunk()?));
        (usize::try_from(i32_at(8)?).ok()?.checked_add(12)? == batch.len()).then_some(())?;
        let last_offset_delta = i32_at(23)?;
        (last_offset_delta >= 0).then_some(())?;
        Some(Header {
            last_offset_delta,
            producer_id: i64::from_be_bytes(*batch.get(43..)?.first_chunk()?),
            epoch: i16::from_be_bytes(*batch.get(51..)?.first_chunk()?),
            sequence: i32_at(53)?,
            transactional: batch[22] & TRANSACTIONAL != 0,
        })
    }
}

pub struct Stored {
    pub base: i64,
    pub last: i64,
    pub data: Bytes,
    marker: Option<bool>,
}

struct ProducerState {
    epoch: i16,
    /// Sequence number that the next batch has to have.
    next: Option<i32>,
    /// Sequence number and offset of the last ones that were stored.
    last: VecDeque<(i32, i32, i64)>,
}

impl Default for ProducerState {
    fn default() -> Self {
        Self {
            epoch: -1,
            next: None,
            last: VecDeque::new(),
        }
    }
}

impl ProducerState {
    fn bump(&mut self, epoch: i16) {
        if epoch > self.epoch {
            *self = Self {
                epoch,
                ..Default::default()
            };
        }
    }

    fn track(&mut self, header: &Header, offset: i64) {
        let following = header
            .sequence
            .wrapping_add(header.last_offset_delta)
            .wrapping_add(1);
        self.next = Some(following & i32::MAX);
        self.last
            .push_back((header.sequence, header.last_offset_delta, offset));
        if self.last.len() > REMEMBERED {
            self.last.pop_front();
        }
    }
}

/// So many batches of a producer does a broker recognize when they come again.
const REMEMBERED: usize = 5;
const VERIFICATION_LIFETIME: Duration = Duration::from_secs(86_400);

struct Verification {
    epoch: i16,
    lowest: i32,
    v2: bool,
    started: Instant,
}

impl Verification {
    fn active(&self) -> bool {
        self.started.elapsed() < VERIFICATION_LIFETIME
    }
}

#[derive(Default)]
pub struct Partition {
    pub leader: i32,
    pub replicas: Option<BTreeSet<i32>>,
    pub start: i64,
    pub epoch: i32,
    /// A leader epoch and the offset it started at, oldest first.
    epochs: Vec<(i32, i64)>,
    /// The leader refuses everything until then.
    pub ready_at: Option<Instant>,
    pub batches: Vec<Stored>,
    /// End of the log, with records of open transactions.
    pub end: i64,
    producers: BTreeMap<i64, ProducerState>,
    verification: BTreeMap<i64, Verification>,
    /// First offset of each open transaction, by producer.
    open: BTreeMap<i64, i64>,
    /// Producer, first offset, and offset of the marker.
    aborted: Vec<(i64, i64, i64)>,
}

impl Partition {
    pub fn new(leader: i32) -> Self {
        Partition {
            leader,
            epochs: vec![(0, 0)],
            ..Default::default()
        }
    }

    pub fn elect(&mut self, leader: i32) {
        if self.leader != leader {
            self.leader = leader;
            self.epoch += 1;
            self.verification.clear();
            if self
                .epochs
                .last()
                .is_some_and(|(_, start)| *start == self.end)
            {
                self.epochs.pop();
            }
            self.epochs.push((self.epoch, self.end));
        }
    }

    pub fn check_epoch(&self, current: i32) -> Result<(), E> {
        use std::cmp::Ordering;
        match current.cmp(&self.epoch) {
            _ if current == -1 => Ok(()),
            Ordering::Less => Err(E::FencedLeaderEpoch),
            Ordering::Greater => Err(E::UnknownLeaderEpoch),
            Ordering::Equal => Ok(()),
        }
    }

    pub fn check_leader(&self, broker: i32, current: i32) -> Result<(), E> {
        self.check_read(broker, current, false)
    }

    pub fn has_replica(&self, broker: i32) -> bool {
        self.replicas.as_ref().is_none_or(|r| r.contains(&broker))
    }

    pub fn check_read(&self, broker: i32, current: i32, follows: bool) -> Result<(), E> {
        if !self.has_replica(broker) {
            return Err(E::NotLeaderOrFollower);
        }
        self.check_epoch(current)?;
        if self.is_led_by(broker) || follows && broker != self.leader {
            Ok(())
        } else {
            Err(E::NotLeaderOrFollower)
        }
    }

    pub fn epoch_at(&self, offset: i64) -> i32 {
        self.epochs
            .iter()
            .rev()
            .find(|(_, start)| *start <= offset)
            .map_or(-1, |(epoch, _)| *epoch)
    }

    /// Offset, timestamp and leader epoch of a matching record, in the retained log.
    pub(super) fn offset_by_timestamp(
        &self,
        time: i64,
        max: bool,
    ) -> Result<Option<(i64, i64, i32)>, E> {
        let mut best = None;
        let mut buf = Vec::new();
        let first = self
            .batches
            .partition_point(|batch| batch.last < self.start);
        for stored in &self.batches[first..] {
            for batch in batches(stored.data.clone()).map_err(|_| E::CorruptMessage)? {
                if !max && batch.max_timestamp < time {
                    continue;
                }
                for record in batch.records(&mut buf).map_err(|_| E::CorruptMessage)? {
                    let record = record.map_err(|_| E::CorruptMessage)?;
                    if record.offset < self.start {
                        continue;
                    }
                    if max {
                        if best.is_none_or(|(_, stamp, _)| record.timestamp > stamp) {
                            best = Some((
                                record.offset,
                                record.timestamp,
                                self.epoch_at(record.offset),
                            ));
                        }
                    } else if record.timestamp >= time {
                        return Ok(Some((
                            record.offset,
                            record.timestamp,
                            self.epoch_at(record.offset),
                        )));
                    }
                }
            }
        }
        Ok(best)
    }

    pub fn epoch_end(&self, epoch: i32) -> (i32, i64) {
        if epoch < 0 || epoch > self.epoch {
            return (-1, -1);
        }
        let next = self.epochs.partition_point(|(e, _)| *e <= epoch);
        let found = self
            .epochs
            .get(next.wrapping_sub(1))
            .map_or(epoch, |(e, _)| *e);
        let end = self.epochs.get(next).map_or(self.end, |(_, start)| *start);
        (found, end)
    }

    /// Drops whole batches, then reconstructs the state that would result from appending the prefix.
    pub fn rewind(&mut self, before: i64) {
        let keep = self.batches.partition_point(|b| b.last < before);
        let Some(first_lost) = self.batches.get(keep) else {
            return;
        };
        self.end = first_lost.base.max(self.start);
        self.batches.truncate(keep);
        self.epochs.retain(|(_, start)| *start < self.end);
        self.producers.clear();
        self.verification.clear();
        self.open.clear();
        self.aborted.clear();
        for b in &self.batches {
            let h = Header::read(&b.data).expect("stored batch was checked before appending");
            if h.producer_id < 0 {
                continue;
            }
            let state = self.producers.entry(h.producer_id).or_default();
            state.bump(h.epoch);
            if let Some(commit) = b.marker {
                if let Some(first) = self.open.remove(&h.producer_id)
                    && !commit
                {
                    self.aborted.push((h.producer_id, first, b.base));
                }
            } else {
                state.track(&h, b.base);
                if h.transactional {
                    self.open.entry(h.producer_id).or_insert(b.base);
                }
            }
        }
    }

    pub fn is_led_by(&self, broker: i32) -> bool {
        self.leader == broker && self.ready_at.is_none_or(|at| at <= Instant::now())
    }

    pub fn open_start(&self, producer: i64) -> Option<i64> {
        self.open.get(&producer).copied()
    }

    /// Records before this offset are committed or aborted.
    pub fn stable_end(&self) -> i64 {
        self.open
            .values()
            .copied()
            .min()
            .unwrap_or(self.end)
            .max(self.start)
    }

    pub fn delete_records(&mut self, offset: i64) -> Result<i64, E> {
        let offset = if offset == -1 { self.end } else { offset };
        if offset < 0 || offset > self.end {
            return Err(E::OffsetOutOfRange);
        }
        if offset > self.start {
            self.start = offset;
            let n = self.epochs.partition_point(|(_, start)| *start <= offset);
            self.epochs.drain(..n.saturating_sub(1));
            if let Some((_, start)) = self.epochs.first_mut() {
                *start = offset;
            }
        }
        Ok(self.start)
    }

    fn store(&mut self, data: &[u8], last_offset_delta: i32, marker: Option<bool>) -> i64 {
        let base = self.end;
        let mut data = BytesMut::from(data);
        // Neither the offset nor the leader epoch is part of the checksum.
        data[..8].copy_from_slice(&base.to_be_bytes());
        data[12..16].copy_from_slice(&self.epoch.to_be_bytes());
        let last = base + i64::from(last_offset_delta);
        self.batches.push(Stored {
            base,
            last,
            data: data.freeze(),
            marker,
        });
        self.end = last + 1;
        base
    }

    /// The leader remembers this attempt before asking the transaction coordinator.
    pub fn start_verification(&mut self, h: &Header, v2: bool) -> Result<(), E> {
        if let Some(p) = self.producers.get(&h.producer_id) {
            if h.epoch < p.epoch {
                return Err(E::InvalidProducerEpoch);
            }
            if h.epoch == p.epoch && self.open.contains_key(&h.producer_id) {
                return Ok(());
            }
        }
        let new = || Verification {
            epoch: h.epoch,
            lowest: h.sequence,
            v2,
            started: Instant::now(),
        };
        let guard = self.verification.entry(h.producer_id).or_insert_with(new);
        if !guard.active() {
            *guard = new();
        } else if h.epoch > guard.epoch {
            (guard.epoch, guard.lowest) = (h.epoch, h.sequence);
        } else if h.epoch == guard.epoch {
            guard.lowest = guard.lowest.min(h.sequence);
        }
        Ok(())
    }

    /// Stores a batch of a producer, and returns its offset.
    pub fn produce(
        &mut self,
        data: &[u8],
        h: &Header,
        sentinel_is_uninitialized: bool,
    ) -> Result<i64, E> {
        if h.producer_id < 0 {
            return Ok(self.store(data, h.last_offset_delta, None));
        }
        if h.sequence < 0 {
            return Err(E::InvalidRecord);
        }
        let mut next = None;
        let producer = self.producers.get(&h.producer_id);
        if let Some(p) = producer {
            if h.epoch < p.epoch {
                return Err(E::InvalidProducerEpoch);
            }
            let initialized = !sentinel_is_uninitialized || p.epoch != -1;
            next = initialized.then_some(0);
            if h.epoch == p.epoch {
                if let Some((_, _, offset)) = p
                    .last
                    .iter()
                    .find(|(first, delta, _)| *first == h.sequence && *delta == h.last_offset_delta)
                {
                    return Ok(*offset);
                }
                if initialized {
                    next = p.next.or(next);
                }
            }
        }
        if let Some(guard) = self.verification.get(&h.producer_id).filter(|v| v.active())
            && (h.sequence > guard.lowest
                || (guard.v2 && producer.is_none_or(|p| p.last.is_empty()) && h.sequence != 0))
        {
            return Err(E::OutOfOrderSequenceNumber);
        }
        if next.is_some_and(|expected| expected != h.sequence) {
            return Err(E::OutOfOrderSequenceNumber);
        }
        let p = self.producers.entry(h.producer_id).or_default();
        p.bump(h.epoch);
        p.track(h, self.end);
        if h.transactional {
            self.verification.remove(&h.producer_id);
            self.open.entry(h.producer_id).or_insert(self.end);
        }
        Ok(self.store(data, h.last_offset_delta, None))
    }

    /// Ends the transaction of a producer.
    pub fn mark(&mut self, producer_id: i64, epoch: i16, commit: bool, now: i64) {
        if !self
            .verification
            .get(&producer_id)
            .is_some_and(|v| v.v2 && v.epoch == epoch && v.active())
        {
            self.verification.remove(&producer_id);
        }
        let p = self.producers.entry(producer_id).or_default();
        p.bump(epoch);
        if let Some(first) = self.open.remove(&producer_id)
            && !commit
        {
            self.aborted.push((producer_id, first, self.end));
        }
        self.store(&marker(producer_id, epoch, commit, now), 0, Some(commit));
    }

    /// Aborted transactions that a reader of these offsets has to know.
    pub fn aborted(&self, from: i64, to: i64) -> Vec<(i64, i64)> {
        let overlaps = |(_, first, marker): &&(i64, i64, i64)| *marker >= from && *first < to;
        let all = self.aborted.iter().filter(overlaps);
        all.map(|(id, first, _)| (*id, *first)).collect()
    }
}

fn marker(producer_id: i64, producer_epoch: i16, commit: bool, now: i64) -> Bytes {
    let mut b = BatchBuilder::default();
    b.push(now, Some(&[0, 0, 0, u8::from(commit)]), Some(&[0; 6]));
    let stamp = Stamp {
        producer_id,
        producer_epoch,
        base_sequence: -1,
        transactional: true,
    };
    let data = b
        .finish(KafkaCompression::None, stamp)
        .expect("nothing to compress");
    let mut data = BytesMut::from(&data[..]);
    data[22] |= CONTROL;
    let crc = crc32c::crc32c(&data[21..]);
    data[17..21].copy_from_slice(&crc.to_be_bytes());
    data.freeze()
}
