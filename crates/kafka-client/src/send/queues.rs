//! Records that wait to be sent, for each partition. Many tasks add to them, and the sender takes from them.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{
    AtomicBool, AtomicI32, AtomicU32, AtomicU64, Ordering::Acquire, Ordering::Relaxed,
    Ordering::Release,
};
use std::time::Duration;

use parking_lot::{Mutex, MutexGuard};
use tokio::sync::{Notify, Semaphore};
use tokio::time::Instant;

use super::batch::{Batch, Row};
use super::config::ProducerConfig;
use super::outcome::{Outcome, Sent};
use super::partitioner::{Dice, Stickies};
use super::topics::{Partitions, Topics};
use crate::compression::KafkaCompression;
use crate::{ClientConfig, Error, Result};

pub(super) struct Topic {
    pub name: Arc<str>,
    pub partitions: Partitions,
    pub stickies: Arc<Stickies>,
    pub metadata_known: AtomicBool,
    /// How well batches are compressed: the size after it, divided by that before it, as an `f32`.
    ratio: AtomicU32,
}

/// The leader is not known.
pub(super) const NOBODY: i32 = -1;

pub(super) struct Partition {
    /// A number that it has only in this producer.
    pub id: u32,
    pub topic: Arc<str>,
    pub index: i32,
    queue: Mutex<VecDeque<Batch>>,
    /// So many batches wait, also those that are sent again. For the choice of a partition.
    pub waiting: AtomicU32,
    pub leader: AtomicI32,
    pub leader_epoch: AtomicI32,
    /// Its broker has not taken anything for some time.
    pub is_slow: AtomicBool,
    pub stickies: Arc<Stickies>,
}

impl Partition {
    /// The partition with its topic, for errors and logs.
    pub fn name(&self) -> String {
        format!("{}-{}", self.topic, self.index)
    }

    pub fn queue(&self) -> MutexGuard<'_, VecDeque<Batch>> {
        self.queue.lock()
    }
}

pub(super) struct Queues {
    pub config: ProducerConfig,
    pub request_timeout: Duration,
    pub delivery_timeout: Duration,
    pub retry_backoff: Duration,
    pub retry_backoff_max: Duration,
    topics: Topics,
    ids: AtomicU32,
    pub dice: Dice,
    pub memory: Arc<Memory>,
    pub gate: Gate,
    /// Partitions that had nothing before. The sender takes them from here.
    fresh: Mutex<Vec<Arc<Partition>>>,
    /// So many calls of `flush` wait. Until they are done, no batch waits for more records.
    pub flushing: AtomicU32,
    /// Wakes the sender.
    pub wake: Notify,
}

/// Why a record could not be added. In a box, because a large result is copied in a slow way each time.
#[derive(Debug)]
pub(super) enum Refusal {
    /// So much memory is needed for a new batch.
    Memory(usize),
    /// A transaction ended during append. It must not be retried in the next one.
    Ended,
    Error(Error),
}

impl Queues {
    pub fn new(config: ProducerConfig, client: &ClientConfig, seed: u64) -> Self {
        Queues {
            request_timeout: client.request_timeout,
            delivery_timeout: config.delivery_timeout(client),
            retry_backoff: client.retry_backoff,
            retry_backoff_max: client.retry_backoff_max,
            topics: Topics::default(),
            ids: AtomicU32::new(0),
            dice: Dice::new(seed),
            memory: Arc::new(Memory::new(config.buffer_memory)),
            gate: Gate::default(),
            fresh: Mutex::default(),
            flushing: AtomicU32::new(0),
            wake: Notify::new(),
            config,
        }
    }

    #[inline]
    pub fn topic(&self, name: &str) -> Option<&Arc<Topic>> {
        self.topics.get(name)
    }

    pub fn topic_or_new(&self, name: &str) -> &Arc<Topic> {
        if let Some(topic) = self.topics.get(name) {
            return topic;
        }
        self.topics.insert(Arc::new(Topic {
            name: name.into(),
            partitions: Partitions::default(),
            stickies: Arc::default(),
            metadata_known: AtomicBool::new(false),
            ratio: AtomicU32::new(1f32.to_bits()),
        }))
    }

    /// There may be more partitions than before, or fewer if somebody has made the topic again.
    pub fn set_partitions(&self, topic: &Topic, count: u32) {
        topic.partitions.resize(count, |index| Partition {
            id: self.ids.fetch_add(1, Relaxed),
            topic: topic.name.clone(),
            index: index as i32,
            queue: Mutex::default(),
            waiting: AtomicU32::new(0),
            leader: AtomicI32::new(NOBODY),
            leader_epoch: AtomicI32::new(NOBODY),
            is_slow: AtomicBool::new(false),
            stickies: topic.stickies.clone(),
        });
    }

    pub fn ratio(&self, topic: &Topic) -> Option<f32> {
        let compressed = self.config.compression != KafkaCompression::None;
        compressed.then(|| f32::from_bits(topic.ratio.load(Relaxed)))
    }

    /// Learns from a batch how large the next ones will be. Expects quickly that they get larger, and slowly that they
    /// get smaller.
    pub fn learn_ratio(&self, topic: &str, seen: f32) {
        if let Some(topic) = self.topic(topic) {
            let old = f32::from_bits(topic.ratio.load(Relaxed));
            let new = match () {
                () if seen > old => seen.max(old + 0.05),
                () if seen < old => seen.max(old - 0.005),
                () => old,
            };
            topic.ratio.store(new.to_bits(), Relaxed);
        }
    }

    /// After a batch that was too large: the most careful guess.
    pub fn reset_ratio(&self, topic: &str, seen: f32) -> Option<f32> {
        let topic = self.topic(topic)?;
        topic.ratio.store(seen.max(1.0).to_bits(), Relaxed);
        self.ratio(topic)
    }

    /// `batch.size`, where 0 means that each record is sent alone.
    fn batch_size(&self) -> usize {
        self.config.batch_size.max(1)
    }

    /// Adds a record to a batch, without waiting. `grant` is memory for a new batch, if one is needed.
    #[inline(always)]
    pub fn append(
        &self,
        topic: &Topic,
        partition: Option<u32>,
        row: &Row<'_>,
        now: impl Fn() -> Instant,
        grant: &mut Option<Grant>,
    ) -> Result<Sent, Box<Refusal>> {
        let mut attempts = 4;
        loop {
            let (place, sticky) = topic.stickies.mine();
            let index = partition.unwrap_or_else(|| sticky.current(place, topic, self));
            let Some(part) = topic.partitions.get(index) else {
                if partition.is_none() {
                    sticky.leave(index);
                    continue;
                }
                let e = Error::State(format!("{} has no partition {index}", topic.name));
                return Err(Refusal::Error(e).into());
            };
            let mut queue = match part.queue.try_lock() {
                Some(queue) => queue,
                None if partition.is_none() && attempts > 0 => {
                    attempts -= 1;
                    topic.stickies.next_place();
                    continue;
                }
                None => part.queue.lock(),
            };
            let is_full = |q: &VecDeque<Batch>| q.back().is_none_or(Batch::is_full);
            // Only who has the lock of the current partition may choose another one.
            if partition.is_none()
                && !sticky.is_still(index, place, topic, self, || is_full(&queue))
            {
                continue;
            }
            // Inside of the lock, so that the sender can close the gate and then knows that nothing more comes.
            let transaction = self.gate.pass().map_err(|e| Box::new(Refusal::Error(e)))?;
            let mut before = 0;
            let mut wake = false;
            let last = queue.back_mut();
            let sent = last.and_then(|last| {
                before = last.size();
                if last.is_full() || last.transaction != transaction {
                    return None;
                }
                let sent = last.push(row);
                if sent.is_none() {
                    last.seal();
                }
                // It has become full right now.
                wake = last.is_full();
                sent
            });
            let sent = match sent {
                Some(sent) => sent,
                None => {
                    // The last batch is complete now, which may have been all that kept the records here.
                    if partition.is_none() && !sticky.is_still(index, place, topic, self, || true) {
                        drop(queue);
                        if wake {
                            self.wake.notify_one();
                        }
                        continue;
                    }
                    let size = self.batch_size().max(row.upper_bound());
                    let memory = grant.take().or_else(|| Memory::try_get(&self.memory, size));
                    let Some(memory) = memory else {
                        drop(queue);
                        if wake {
                            self.wake.notify_one();
                        }
                        return Err(Refusal::Memory(size).into());
                    };
                    let outcome = Outcome::new(part.topic.clone(), part.index);
                    let mut batch = Batch::new(
                        outcome,
                        now(),
                        transaction,
                        size,
                        self.ratio(topic),
                        Some(memory),
                    );
                    before = 0;
                    let sent = batch.push(row).expect("there is room for the first one");
                    wake |= batch.is_full();
                    if queue.is_empty() {
                        let mut fresh = self.fresh.lock();
                        // Commit closes the gate before taking this list. Either it sees this
                        // queue, or we see that the gate has closed. Keep the queue locked
                        // until the batch is visible to the sender.
                        if self.gate.open.load(Acquire) != transaction {
                            return Err(Box::new(Refusal::Ended));
                        }
                        fresh.push(part.clone());
                        wake = true;
                    }
                    queue.push_back(batch);
                    part.waiting.fetch_add(1, Relaxed);
                    sent
                }
            };
            if partition.is_none() {
                let size = queue.back().map_or(0, Batch::size);
                let more = size.saturating_sub(before) as u32;
                sticky.add(more, place, topic, self, || is_full(&queue));
            }
            drop(queue);
            if wake {
                self.wake.notify_one();
            }
            return Ok(sent);
        }
    }

    pub fn take_fresh(&self) -> Vec<Arc<Partition>> {
        std::mem::take(&mut *self.fresh.lock())
    }

    /// `batch.size` for the partitioner.
    pub fn sticky_size(&self) -> u32 {
        self.batch_size() as u32
    }

    pub fn is_flushing(&self) -> bool {
        self.flushing.load(Acquire) > 0
    }
}

/// Says whether records can be added now. Everybody who adds one looks here, so the normal case is a single number.
#[derive(Default)]
pub(super) struct Gate {
    /// 0 if it is closed. Otherwise it is open, and with transactions this is the number of the current one.
    open: AtomicU64,
    why: Mutex<Option<Error>>,
}

impl Gate {
    #[inline]
    pub(super) fn pass(&self) -> Result<u64> {
        match self.open.load(Acquire) {
            0 => Err(self.why()),
            n => Ok(n),
        }
    }

    #[cold]
    fn why(&self) -> Error {
        let why = self.why.lock().clone();
        why.unwrap_or_else(|| Error::State("the producer is not ready".into()))
    }

    pub fn open(&self, transaction: u64) {
        self.open.store(transaction, Release);
    }

    pub fn close(&self, why: Error) {
        *self.why.lock() = Some(why);
        self.open.store(0, Release);
    }
}

/// `buffer.memory`. Those who wait for it get it in the order in which they came.
pub(super) struct Memory {
    free: Semaphore,
    total: usize,
    /// So many calls wait for memory.
    waiting: AtomicU32,
}

impl Memory {
    fn new(total: usize) -> Self {
        let total = total.min(Semaphore::MAX_PERMITS);
        Memory {
            free: Semaphore::new(total),
            total,
            waiting: AtomicU32::new(0),
        }
    }

    pub fn is_closed(&self) -> bool {
        self.free.is_closed()
    }

    pub fn total(&self) -> usize {
        self.total
    }

    #[cfg(test)]
    pub fn free(&self) -> usize {
        self.free.available_permits()
    }

    /// Somebody waits, so nothing should wait for more records.
    pub fn is_exhausted(&self) -> bool {
        self.waiting.load(Acquire) > 0
    }

    pub fn try_get(this: &Arc<Self>, size: usize) -> Option<Grant> {
        let permits = u32::try_from(size).ok()?;
        this.free.try_acquire_many(permits).ok()?.forget();
        Some(Grant {
            memory: this.clone(),
            size,
        })
    }

    /// `wake` is called when it has to wait.
    pub async fn get(this: &Arc<Self>, size: usize, wake: impl Fn()) -> Result<Grant> {
        struct Waiting<'a>(&'a Memory);
        impl Drop for Waiting<'_> {
            fn drop(&mut self) {
                self.0.waiting.fetch_sub(1, Release);
            }
        }
        if let Some(grant) = Self::try_get(this, size) {
            return Ok(grant);
        }
        if size > this.total {
            let total = this.total;
            let e = format!("{size} bytes do not fit into buffer.memory={total}");
            return Err(Error::TooLarge(e));
        }
        // Until there is room for several batches. Otherwise the caller would be woken for each single one.
        let more = (this.total / 8).min(size.saturating_mul(16)).max(size);
        this.waiting.fetch_add(1, Release);
        let waiting = Waiting(this);
        wake();
        let permits = this.free.acquire_many(more as u32);
        let permits = permits.await;
        drop(waiting);
        permits.map_err(|_| closed())?.forget();
        let mut grant = Grant {
            memory: this.clone(),
            size: more,
        };
        grant.shrink_to(size);
        Ok(grant)
    }

    /// Nobody gets anything any more.
    pub fn close(&self) {
        self.free.close();
    }
}

pub(super) fn closed() -> Error {
    Error::State("the producer is closed".into())
}

/// Memory that somebody has. It is free again when this is dropped.
pub(super) struct Grant {
    memory: Arc<Memory>,
    size: usize,
}

impl Grant {
    /// Gets more if there is some right now.
    #[inline]
    pub fn grow_to(&mut self, size: usize) -> bool {
        if size <= self.size {
            return true;
        }
        // Not each time a bit, except if there is not more.
        let least = size - self.size;
        for more in [least.max(self.size.min(1 << 20)), least] {
            if let Some(grant) = Memory::try_get(&self.memory, more) {
                self.size += grant.size;
                std::mem::forget(grant);
                return true;
            }
        }
        false
    }

    pub fn shrink_to(&mut self, size: usize) {
        if size < self.size {
            self.memory.free.add_permits(self.size - size);
            self.size = size;
        }
    }
}

impl Drop for Grant {
    fn drop(&mut self) {
        self.memory.free.add_permits(self.size);
    }
}
