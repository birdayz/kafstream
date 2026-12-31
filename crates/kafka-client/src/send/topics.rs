//! Finds topics and partitions without a lock.

use std::sync::atomic::{AtomicU32, Ordering::Acquire, Ordering::Release};
use std::sync::{Arc, OnceLock};

use super::queues::{Partition, Topic};

/// Topics by their name, as a tree in which each level uses two bits of the hash. Nothing is ever removed from it.
#[derive(Default)]
pub(super) struct Topics {
    root: OnceLock<Box<Node>>,
}

struct Node {
    topic: Arc<Topic>,
    next: [OnceLock<Box<Node>>; 4],
}

impl Topics {
    #[inline]
    pub fn get(&self, name: &str) -> Option<&Arc<Topic>> {
        let mut hash = hash(name.as_bytes());
        let mut node = self.root.get()?;
        while *node.topic.name != *name {
            node = node.next[(hash & 3) as usize].get()?;
            hash >>= 2;
        }
        Some(&node.topic)
    }

    pub fn insert(&self, topic: Arc<Topic>) -> &Arc<Topic> {
        let mut hash = hash(topic.name.as_bytes());
        let mut slot = &self.root;
        loop {
            let new = || {
                Box::new(Node {
                    topic: topic.clone(),
                    next: Default::default(),
                })
            };
            let node = slot.get_or_init(new);
            if node.topic.name == topic.name {
                return &node.topic;
            }
            slot = &node.next[(hash & 3) as usize];
            hash >>= 2;
        }
    }
}

fn hash(name: &[u8]) -> u64 {
    let mix = |h: u64, v: u64| (h.rotate_left(5) ^ v).wrapping_mul(0x517c_c1b7_2722_0a95);
    let (chunks, rest) = name.as_chunks();
    let h = chunks
        .iter()
        .fold(name.len() as u64, |h, c| mix(h, u64::from_be_bytes(*c)));
    let h = mix(h, rest.iter().fold(0, |v, b| v << 8 | u64::from(*b)));
    h ^ h >> 32
}

/// Partitions by their number. There can be more of them later, and those that are there stay where they are: the first
/// piece has room for one, and each other one for twice as many as the one before.
#[derive(Default)]
pub(super) struct Partitions {
    count: AtomicU32,
    pieces: [OnceLock<Box<[Arc<Partition>]>>; 32],
}

impl Partitions {
    pub fn len(&self) -> u32 {
        self.count.load(Acquire)
    }

    #[inline]
    pub fn get(&self, index: u32) -> Option<&Arc<Partition>> {
        if index >= self.len() {
            return None;
        }
        let piece = (index + 1).ilog2();
        let piece = self.pieces[piece as usize].get()?;
        piece.get(index as usize + 1 - (piece.len()))
    }

    pub fn iter(&self) -> impl Iterator<Item = &Arc<Partition>> + Clone {
        (0..self.len()).filter_map(|i| self.get(i))
    }

    /// `new` makes the partition with that number, if it was never there before.
    pub fn resize(&self, count: u32, mut new: impl FnMut(u32) -> Partition) {
        for piece in 0..=count.ilog2() {
            let first = (1u32 << piece) - 1;
            self.pieces[piece as usize].get_or_init(|| {
                let all = first..first + (1 << piece);
                all.map(|i| Arc::new(new(i))).collect()
            });
        }
        self.count.store(count, Release);
    }
}
