//! The batches of a partition that were given to a broker at least once, and their sequence numbers.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;

use super::batch::{Batch, Stamp, add_sequence};
use super::queues::Partition;
use super::transactions::Identity;

/// What the sender knows about a partition.
pub(super) struct Part {
    pub partition: Arc<Partition>,
    /// From the oldest to the newest. Each has a request on its way, or waits to be sent again.
    pub sent: Vec<Batch>,
    /// For which producer ID and epoch the numbers count.
    pub owner: Identity,
    pub next_sequence: i32,
    /// Of the last record that is acknowledged.
    pub last_acked: Option<i32>,
    pub last_offset: Option<i64>,
    /// We gave up on a batch that a broker may have, and this is the number that comes after it. Until it is clear what
    /// has become of it, nothing new is sent.
    pub unresolved: Option<i32>,
    /// Its numbers start again with the next epoch, also those of the batches that were sent.
    pub renumber: bool,
}

impl Part {
    pub fn new(partition: Arc<Partition>) -> Self {
        Part {
            partition,
            sent: Vec::new(),
            owner: Identity::NONE,
            next_sequence: 0,
            last_acked: None,
            last_offset: None,
            unresolved: None,
            renumber: false,
        }
    }

    pub fn has_waiting(&self) -> bool {
        self.sent.iter().any(|b| !b.in_flight)
    }

    pub fn in_flight(&self) -> usize {
        self.sent.iter().filter(|b| b.in_flight).count()
    }

    /// Takes a batch out.
    pub fn take(&mut self, id: u64) -> Option<Batch> {
        let i = self.sent.iter().position(|b| b.id == id)?;
        if !self.sent[i].in_flight {
            self.partition.waiting.fetch_sub(1, Relaxed);
        }
        Some(self.sent.remove(i))
    }

    /// The numbers for the next batch.
    pub fn stamp(&mut self, by: Identity, count: u32, transactional: bool) -> Stamp {
        if self.owner != by && self.sent.is_empty() {
            self.start_again(by);
        }
        let sequence = self.next_sequence;
        self.next_sequence = add_sequence(sequence, count);
        Stamp {
            by,
            sequence,
            transactional,
        }
    }

    /// Numbers everything from 0 on.
    pub fn start_again(&mut self, by: Identity) {
        self.next_sequence = 0;
        for b in &mut self.sent {
            if let Some(stamp) = &mut b.stamp {
                (stamp.by, stamp.sequence) = (by, self.next_sequence);
                b.renumbered = true;
                self.next_sequence = add_sequence(self.next_sequence, b.count);
            }
        }
        self.owner = by;
        self.last_acked = None;
    }

    /// Forgets all numbers, because the broker has forgotten them.
    pub fn forget(&mut self) {
        self.owner = Identity::NONE;
        self.next_sequence = 0;
        self.last_acked = None;
        self.last_offset = None;
        self.unresolved = None;
    }

    pub fn acknowledge(&mut self, last_sequence: i32, last_offset: Option<i64>) {
        if self
            .last_acked
            .is_none_or(|old| is_later(last_sequence, old))
        {
            self.last_acked = Some(last_sequence);
        }
        self.last_offset = self.last_offset.max(last_offset);
    }

    /// Whether everything before this number is acknowledged.
    pub fn is_next(&self, sequence: i32) -> bool {
        self.last_acked.map_or(0, |last| add_sequence(last, 1)) == sequence
    }

    pub fn was_overtaken(&self, batch: &Batch) -> bool {
        !batch.renumbered
            && batch.stamp.is_some_and(|stamp| stamp.by == self.owner)
            && self
                .last_acked
                .zip(batch.last_sequence())
                .is_some_and(|(acked, last)| is_later(acked, last))
    }

    pub fn mark_unresolved(&mut self, last_sequence: i32) {
        let next = add_sequence(last_sequence, 1);
        if self.unresolved.is_none_or(|old| is_later(next, old)) {
            self.unresolved = Some(next);
        }
    }

    /// The broker has refused a batch for good, so its numbers are free. Those behind it move up.
    pub fn close_gap(&mut self, failed: Stamp, count: u32) {
        if self.owner != failed.by {
            return;
        }
        let less = |sequence: i32| sequence.wrapping_sub(count as i32) & i32::MAX;
        self.next_sequence = less(self.next_sequence);
        for b in &mut self.sent {
            if let Some(stamp) = &mut b.stamp
                && is_later(stamp.sequence, failed.sequence)
            {
                stamp.sequence = less(stamp.sequence);
                b.renumbered = true;
            }
        }
    }
}

/// Sequence numbers go around, so the one that is less than half of all numbers ahead is the later one.
fn is_later(a: i32, b: i32) -> bool {
    a != b && (a.wrapping_sub(b) & 0x7fff_ffff) < 1 << 30
}

/// By the number of the partition.
pub(super) type Parts = BTreeMap<u32, Part>;
