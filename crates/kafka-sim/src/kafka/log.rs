//! Partitions.

use std::collections::{BTreeMap, VecDeque};

use bytes::{Bytes, BytesMut};
use kafka_client::compression::KafkaCompression;
use kafka_client::records::{BatchBuilder, Stamp};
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
    pub fn read(batch: &[u8]) -> Option<Header> {
        let i32_at = |at: usize| Some(i32::from_be_bytes(*batch.get(at..)?.first_chunk()?));
        (i32_at(8)? as usize + 12 == batch.len()).then_some(())?;
        Some(Header {
            last_offset_delta: i32_at(23)?,
            producer_id: i64::from_be_bytes(*batch.get(43..)?.first_chunk()?),
            epoch: i16::from_be_bytes(*batch.get(51..)?.first_chunk()?),
            sequence: i32_at(53)?,
            transactional: batch[22] & TRANSACTIONAL != 0,
        })
    }
}

pub struct Stored {
    pub last: i64,
    pub data: Bytes,
}

#[derive(Default)]
struct ProducerState {
    epoch: i16,
    /// Sequence number that the next batch has to have.
    next: Option<i32>,
    /// Sequence number and offset of the last ones that were stored.
    last: VecDeque<(i32, i64)>,
}

/// So many batches of a producer does a broker recognize when they come again.
const REMEMBERED: usize = 5;

#[derive(Default)]
pub struct Partition {
    pub leader: i32,
    /// The leader refuses everything until then.
    pub ready_at: Option<Instant>,
    pub batches: Vec<Stored>,
    /// End of the log, with records of open transactions.
    pub end: i64,
    producers: BTreeMap<i64, ProducerState>,
    /// First offset of each open transaction, by producer.
    open: BTreeMap<i64, i64>,
    /// Producer, first offset, and offset of the marker.
    aborted: Vec<(i64, i64, i64)>,
}

impl Partition {
    pub fn new(leader: i32) -> Self {
        Partition {
            leader,
            ..Default::default()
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
        self.open.values().copied().min().unwrap_or(self.end)
    }

    fn store(&mut self, data: &[u8], last_offset_delta: i32) -> i64 {
        let base = self.end;
        let mut data = BytesMut::from(data);
        // Neither the offset nor the leader epoch is part of the checksum.
        data[..8].copy_from_slice(&base.to_be_bytes());
        data[12..16].copy_from_slice(&0i32.to_be_bytes());
        let last = base + i64::from(last_offset_delta);
        self.batches.push(Stored {
            last,
            data: data.freeze(),
        });
        self.end = last + 1;
        base
    }

    /// Stores a batch of a producer, and returns its offset.
    pub fn produce(&mut self, data: &[u8], h: &Header) -> Result<i64, E> {
        if h.producer_id < 0 {
            return Ok(self.store(data, h.last_offset_delta));
        }
        let p = self.producers.entry(h.producer_id).or_default();
        if h.epoch < p.epoch {
            return Err(E::InvalidProducerEpoch);
        }
        if h.epoch > p.epoch {
            *p = ProducerState {
                epoch: h.epoch,
                ..Default::default()
            };
        }
        if let Some((_, offset)) = p.last.iter().find(|(s, _)| *s == h.sequence) {
            return Ok(*offset);
        }
        if h.sequence != p.next.unwrap_or(0) {
            return Err(E::OutOfOrderSequenceNumber);
        }
        p.next = Some((h.sequence + h.last_offset_delta + 1) & 0x7fff_ffff);
        p.last.push_back((h.sequence, self.end));
        if p.last.len() > REMEMBERED {
            p.last.pop_front();
        }
        if h.transactional {
            self.open.entry(h.producer_id).or_insert(self.end);
        }
        Ok(self.store(data, h.last_offset_delta))
    }

    /// Ends the transaction of a producer.
    pub fn mark(&mut self, producer_id: i64, epoch: i16, commit: bool, now: i64) {
        let p = self.producers.entry(producer_id).or_default();
        if epoch > p.epoch {
            *p = ProducerState {
                epoch,
                ..Default::default()
            };
        }
        if let Some(first) = self.open.remove(&producer_id)
            && !commit
        {
            self.aborted.push((producer_id, first, self.end));
        }
        self.store(&marker(producer_id, epoch, commit, now), 0);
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
