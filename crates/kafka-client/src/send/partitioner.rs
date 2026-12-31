//! Which partition a record goes to: the one that its key says, or the same one for a whole batch (KIP-480, KIP-794).

use std::cell::Cell;
use std::sync::atomic::{
    AtomicU64, Ordering::AcqRel, Ordering::Acquire, Ordering::Relaxed, Ordering::Release,
};

use super::queues::{NOBODY, Queues, Topic};
use crate::partitioner::murmur2_kafka;

/// The same key always goes to the same partition, and also with all other clients that do it like Java.
#[inline]
pub(super) fn partition_for_key(key: &[u8], partitions: u32) -> u32 {
    (murmur2_kafka(key) & 0x7fff_ffff) % partitions
}

/// Random numbers that follow from a seed, without a lock (SplitMix64).
pub(super) struct Dice(AtomicU64);

impl Dice {
    pub fn new(seed: u64) -> Self {
        Dice(AtomicU64::new(seed))
    }

    pub fn roll(&self) -> u64 {
        const STEP: u64 = 0x9e37_79b9_7f4a_7c15;
        let z = self.0.fetch_add(STEP, Relaxed).wrapping_add(STEP);
        let z = (z ^ z >> 30).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        let z = (z ^ z >> 27).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ z >> 31
    }
}

/// The partition that records without a key go to until it has got about a batch.
#[derive(Default)]
pub(super) struct Sticky(
    /// The number of the partition plus one, and in the lower half the bytes that it has got. Only who has the lock of this
    /// partition may change it.
    AtomicU64,
);

/// Several of them, if threads get in each other's way: all of them add records to the same partition, and only one at a time
/// can do that. As soon as a thread finds that partition locked, it goes on to the next place, and tries the first one again
/// after a batch. With a single thread, only the first place is ever used, and it is as in Java.
#[derive(Default)]
pub(super) struct Stickies([Place; 16]);

/// Each has cache lines of its own.
#[derive(Default)]
#[repr(align(128))]
struct Place(Sticky);

thread_local! {
    static PLACE: Cell<usize> = const { Cell::new(0) };
}

impl Stickies {
    /// The place of this thread.
    #[inline]
    pub fn mine(&self) -> (usize, &Sticky) {
        let place = PLACE.get();
        (place, &self.0[place].0)
    }

    /// The partition of this place is locked.
    #[cold]
    pub fn next_place(&self) {
        PLACE.set((PLACE.get() + 1) % self.0.len());
    }

    /// All batches of a partition were taken, so nobody has to stay there. Its lock is needed for this.
    pub fn is_empty(&self, partition: u32) {
        for Place(sticky) in &self.0[1..] {
            let v = sticky.0.load(Relaxed);
            if v != 0 && split(v).0 == partition {
                sticky.0.store(0, Release);
            }
        }
    }

    /// Whether another place has this partition.
    fn is_taken(&self, partition: u32, place: usize) -> bool {
        let others = self.0.iter().enumerate().filter(|(i, _)| *i != place);
        let mut others = others.map(|(_, Place(s))| s.0.load(Relaxed));
        others.any(|v| v != 0 && split(v).0 == partition)
    }
}

fn split(v: u64) -> (u32, u32) {
    (((v >> 32) as u32).wrapping_sub(1), v as u32)
}

fn join(partition: u32, bytes: u32) -> u64 {
    u64::from(partition + 1) << 32 | u64::from(bytes)
}

impl Sticky {
    #[inline]
    pub fn current(&self, place: usize, topic: &Topic, queues: &Queues) -> u32 {
        let v = self.0.load(Acquire);
        if v != 0 {
            return split(v).0;
        }
        let first = join(next(topic, queues, place), 0);
        match self.0.compare_exchange(0, first, AcqRel, Acquire) {
            Ok(_) => split(first).0,
            Err(other) => split(other).0,
        }
    }

    /// This partition does not exist any more.
    #[cold]
    pub fn leave(&self, partition: u32) {
        let v = self.0.load(Acquire);
        if v != 0 && split(v).0 == partition {
            // If somebody else was faster, that is fine as well.
            let _ = self.0.compare_exchange(v, 0, AcqRel, Acquire);
        }
    }

    /// Whether a record can go there, for who has the lock of the partition. `full` says that it has no batch with room.
    #[inline]
    pub fn is_still(
        &self,
        partition: u32,
        place: usize,
        topic: &Topic,
        queues: &Queues,
        full: impl FnOnce() -> bool,
    ) -> bool {
        let (current, bytes) = split(self.0.load(Acquire));
        if current != partition {
            return false;
        }
        // It has got enough, and only stayed because its last batch was not full.
        if bytes >= queues.sticky_size() && full() {
            self.0.store(join(next(topic, queues, place), 0), Relaxed);
            return split(self.0.load(Relaxed)).0 == partition;
        }
        true
    }

    /// Counts what the partition has got, and chooses the next one when it is enough. If its last batch is not full, that
    /// can wait a bit: otherwise a small batch would stay behind each time.
    #[inline]
    pub fn add(
        &self,
        bytes: u32,
        place: usize,
        topic: &Topic,
        queues: &Queues,
        full: impl FnOnce() -> bool,
    ) {
        let (partition, before) = split(self.0.load(Relaxed));
        let bytes = before.saturating_add(bytes);
        let enough = queues.sticky_size();
        let v = match bytes >= enough && (bytes >= enough.saturating_mul(2) || full()) {
            true if place > 0 => {
                PLACE.set(0);
                0
            }
            true => join(next(topic, queues, place), 0),
            false => join(partition, bytes),
        };
        self.0.store(v, Release);
    }
}

/// The next partition. Only those that have a leader are considered, if there are any.
#[cold]
fn next(topic: &Topic, queues: &Queues, place: usize) -> u32 {
    let dice = (queues.dice.roll() >> 33) as u32;
    let all = topic.partitions.iter();
    let load = all.map(|p| Load {
        partition: p.index as u32,
        available: p.leader.load(Relaxed) != NOBODY,
        waiting: p.waiting.load(Relaxed),
        slow: p.is_slow.load(Relaxed) || topic.stickies.is_taken(p.index as u32, place),
    });
    // Others change the numbers meanwhile, so each is read only once.
    let load: Vec<Load> = load.collect();
    pick(
        dice,
        load.iter().copied(),
        queues.config.partitioner_adaptive_partitioning,
    )
}

#[derive(Debug, Clone, Copy)]
pub(super) struct Load {
    pub partition: u32,
    pub available: bool,
    /// So many batches wait for it.
    pub waiting: u32,
    pub slow: bool,
}

/// Chooses with a random number. With `adaptive`, a partition is the more likely the fewer batches wait for it: the longest
/// queue gets the weight 1, and each batch less is worth 1 more.
pub(super) fn pick(dice: u32, load: impl Iterator<Item = Load> + Clone, adaptive: bool) -> u32 {
    let available = load.clone().filter(|p| p.available);
    let good = available.clone().filter(|p| !p.slow);
    let most = good.clone().map(|p| p.waiting).max();
    if let (true, Some(most)) = (adaptive, most) {
        let weight = |p: &Load| u64::from(most - p.waiting + 1);
        let total: u64 = good.clone().map(|p| weight(&p)).sum();
        let mut left = u64::from(dice) % total;
        for p in good {
            match left.checked_sub(weight(&p)) {
                Some(rest) => left = rest,
                None => return p.partition,
            }
        }
    }
    let nth = |mut of: Box<dyn Iterator<Item = Load> + '_>, n: usize| {
        let p = of.nth(dice as usize % n);
        p.map_or(0, |p| p.partition)
    };
    match (available.clone().count(), load.clone().count()) {
        (0, 0) => 0,
        (0, n) => nth(Box::new(load), n),
        (n, _) => nth(Box::new(available), n),
    }
}
