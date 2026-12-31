//! From chunks of partitions to what the application gets, and the positions that go with it.

use std::collections::{BTreeMap, VecDeque};
use std::ops::Deref;
use std::sync::Arc;

use kafka_protocol::error::ResponseError;

use super::ConsumerError;
use super::core::Core;
use super::subscription::Subscriptions;
use crate::assignor::TopicPartition;
use crate::fetcher::{Fetched, Position, Queue, QueueItem};
use crate::records::{Batch, Record};
use crate::{Error, Result};

/// Records of one or more partitions, in order within each partition.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Records {
    partitions: Vec<PartitionRecords>,
    count: usize,
}

/// Those of one partition, in order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionRecords {
    pub topic: Arc<str>,
    pub partition: i32,
    batches: Vec<Batch>,
    /// What to commit when all of them are processed.
    pub next: Position,
}

/// A record and where it comes from. It is also a [`Record`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConsumerRecord<'a> {
    pub topic: &'a str,
    pub partition: i32,
    /// Of the leader that has written it, if the broker says so.
    pub leader_epoch: Option<i32>,
    pub record: Record<'a>,
}

impl<'a> Deref for ConsumerRecord<'a> {
    type Target = Record<'a>;

    fn deref(&self) -> &Record<'a> {
        &self.record
    }
}

impl Records {
    /// All records, one partition after the other.
    pub fn iter(&self) -> impl Iterator<Item = Result<ConsumerRecord<'_>>> {
        self.partitions.iter().flat_map(PartitionRecords::iter)
    }

    pub fn partitions(&self) -> &[PartitionRecords] {
        &self.partitions
    }

    /// The number of records returned by this poll.
    pub fn len(&self) -> usize {
        self.count
    }

    pub fn is_empty(&self) -> bool {
        self.count == 0
    }
}

impl PartitionRecords {
    pub fn iter(&self) -> impl Iterator<Item = Result<ConsumerRecord<'_>>> {
        self.batches.iter().flat_map(move |batch| {
            batch.plain().map(move |r| {
                r.map(|record| ConsumerRecord {
                    topic: &self.topic,
                    partition: self.partition,
                    leader_epoch: batch.leader_epoch,
                    record,
                })
            })
        })
    }
}

/// A chunk that the application has not got yet, or not all of it: it did not want more at once, or it is paused.
struct Rest {
    topic: Arc<str>,
    partition: i32,
    jumps: u64,
    chunk: Result<Open>,
}

struct Open {
    batches: VecDeque<Batch>,
    end: Result<Position>,
}

impl Rest {
    fn is_of(&self, topic: &str, partition: i32) -> bool {
        &*self.topic == topic && self.partition == partition
    }
}

/// Hands the positions to the fetcher, and takes data from it.
pub(super) struct Reader {
    queue: Queue,
    max_records: usize,
    /// What the fetcher knows: since which jump, and whether it is paused.
    followed: BTreeMap<TopicPartition, (u64, bool)>,
    /// [`Subscriptions::changes`] of then.
    seen: Option<u64>,
    /// Those of a partition are in order, and everything in the queue comes after them.
    rests: VecDeque<Rest>,
    /// Taken from the queue, and not looked at yet.
    arrived: Option<QueueItem>,
    /// The number of the jump before it was taken.
    arrived_since: u64,
}

impl Reader {
    pub fn new(queue: Queue, max_records: usize) -> Self {
        Reader {
            queue,
            max_records,
            followed: BTreeMap::new(),
            seen: None,
            rests: VecDeque::new(),
            arrived: None,
            arrived_since: 0,
        }
    }

    /// The fetcher fetches what the application wants now.
    pub fn follow(&mut self, subscriptions: &Subscriptions) {
        if self.seen == Some(subscriptions.changes()) {
            return;
        }
        self.seen = Some(subscriptions.changes());
        let mut before = std::mem::take(&mut self.followed);
        for (tp, target) in subscriptions.targets() {
            let old = before.remove(tp);
            if old.is_none_or(|(jumps, _)| jumps != target.jumps) {
                self.queue.assign(&tp.0, tp.1, target.position);
            }
            let was_paused = old.is_some_and(|(_, paused)| paused);
            match (was_paused, target.paused) {
                (false, true) => self.queue.pause(&tp.0, tp.1),
                (true, false) => self.queue.resume(&tp.0, tp.1),
                _ => {}
            }
            self.followed
                .insert(tp.clone(), (target.jumps, target.paused));
        }
        for (topic, partition) in before.into_keys() {
            self.queue.remove(&topic, partition);
        }
        let is_current = |topic: &str, partition: i32, since: u64| {
            let tp = (topic.to_string(), partition);
            self.followed.get(&tp).is_some_and(|f| f.0 == since)
        };
        self.rests
            .retain(|r| is_current(&r.topic, r.partition, r.jumps));
        if let Some((topic, partition, _)) = &self.arrived
            && !is_current(topic, *partition, self.arrived_since)
        {
            self.arrived = None;
        }
    }

    /// Waits until there may be something to [take](Self::take).
    pub async fn wait(&mut self) {
        if self.arrived.is_none() {
            let (topic, partition, item) = self.queue.recv().await;
            let followed = self.followed.get(&(topic.to_string(), partition));
            self.arrived_since = followed.map_or(0, |f| f.0);
            self.arrived = Some((topic, partition, item));
        }
    }

    /// What is there, up to `max.poll.records`. The positions are behind it then. After [`Reader::follow`].
    pub fn take(&mut self, core: &mut Core) -> Result<Option<Records>> {
        let mut all = Records::default();
        let mut later: VecDeque<Rest> = VecDeque::new();
        // When something does not fit, nothing else may overtake it.
        let mut full = false;
        for rest in std::mem::take(&mut self.rests) {
            let paused = {
                let tp = (rest.topic.to_string(), rest.partition);
                self.followed.get(&tp).is_some_and(|f| f.1)
            };
            let behind = later.iter().any(|l| l.is_of(&rest.topic, rest.partition));
            if full || paused || behind {
                later.push_back(rest);
                continue;
            }
            let left = self.add(rest, &mut all, core)?;
            full = left.is_some() || self.is_over(&all, core);
            later.extend(left);
        }
        while !full {
            let Some((topic, partition, item)) =
                self.arrived.take().or_else(|| self.queue.try_recv())
            else {
                break;
            };
            let tp = (topic.to_string(), partition);
            let Some(&(jumps, paused)) = self.followed.get(&tp) else {
                continue;
            };
            let chunk = item.map(|chunk| {
                core.subscriptions.update_ends(
                    &tp,
                    chunk.high_watermark,
                    chunk.last_stable_offset,
                    chunk.log_start_offset,
                );
                open(&chunk)
            });
            let rest = Rest {
                topic,
                partition,
                jumps,
                chunk,
            };
            if paused || later.iter().any(|l| l.is_of(&rest.topic, partition)) {
                later.push_back(rest);
                continue;
            }
            let left = self.add(rest, &mut all, core)?;
            full = left.is_some() || self.is_over(&all, core);
            later.extend(left);
        }
        self.rests = later;
        if all.count == 0 {
            return Ok(None);
        }
        core.polling = false;
        Ok(Some(all))
    }

    /// There is enough, or there is an error, which comes after what there is.
    fn is_over(&self, all: &Records, core: &Core) -> bool {
        all.count >= self.max_records || !core.failures.is_empty()
    }

    /// Adds as many records as fit in this poll, and returns the rest.
    fn add(&mut self, rest: Rest, all: &mut Records, core: &mut Core) -> Result<Option<Rest>> {
        let tp = (rest.topic.to_string(), rest.partition);
        let mut open = match rest.chunk {
            Ok(open) => open,
            Err(error @ Error::Protocol(_)) => Open {
                batches: VecDeque::new(),
                end: Err(error),
            },
            Err(error) => {
                if core.on_fetch_error(&tp, error)? {
                    // The next call asks at the same place again.
                    self.followed.remove(&tp);
                    self.seen = None;
                }
                return Ok(None);
            }
        };
        let Some(start) = core.subscriptions.position(&tp)? else {
            return Ok(None);
        };
        let mut taken = Vec::new();
        let mut next = start;
        while all.count < self.max_records
            && let Some(batch) = open.batches.front_mut()
        {
            let room = self.max_records - all.count;
            let part = match batch.take_visible(next.offset, room) {
                Ok(part) => part,
                Err(error) => {
                    open.batches.clear();
                    open.end = Err(error);
                    break;
                }
            };
            if batch.count == 0 {
                open.batches.pop_front();
            }
            if let Some(part) = part {
                next = Position {
                    offset: part.last_offset + 1,
                    epoch: part.leader_epoch,
                };
                all.count += part.count;
                taken.push(part);
            }
        }
        if open.batches.is_empty() && all.count < self.max_records {
            // Compaction, control records or aborted batches may have left a gap at the end.
            match &open.end {
                Ok(end) => next = *end,
                Err(error) if all.is_empty() => {
                    core.on_fetch_error(&tp, error.clone())?;
                }
                Err(_) => {}
            }
        }
        core.subscriptions.advance(&tp, next)?;
        if !taken.is_empty() {
            all.partitions.push(PartitionRecords {
                topic: rest.topic.clone(),
                partition: rest.partition,
                batches: taken,
                next,
            });
        }
        let more =
            !open.batches.is_empty() || !matches!(open.end, Ok(end) if next.offset >= end.offset);
        Ok(more.then_some(Rest {
            chunk: Ok(open),
            ..rest
        }))
    }
}

fn open(chunk: &Fetched) -> Open {
    let mut batches = VecDeque::new();
    let end = chunk.for_poll(|batch| {
        if batch.count > 0 {
            batches.push_back(batch.unpacked()?);
        }
        Ok(())
    });
    Open { batches, end }
}

impl Core {
    /// Something is wrong with a partition. Says whether the fetcher has stopped there.
    fn on_fetch_error(&mut self, tp: &TopicPartition, error: Error) -> Result<bool> {
        self.positions_lost = true;
        let has_policy = self.subscriptions.has_default_reset();
        let (failure, stopped) = match error {
            Error::OffsetOutOfRange { .. } if has_policy => {
                tracing::info!("{}-{}: {error}, starting again", tp.0, tp.1);
                self.subscriptions.request_default_reset(tp)?;
                return Ok(false);
            }
            Error::LogTruncated { diverged, .. } if has_policy => {
                tracing::info!("{}-{}: {error}, going on from there", tp.0, tp.1);
                match diverged {
                    Some(position) => self.subscriptions.seek(tp, position)?,
                    None => self.subscriptions.request_default_reset(tp)?,
                }
                return Ok(false);
            }
            Error::OffsetOutOfRange { offset } => {
                let error = ConsumerError::OffsetOutOfRange {
                    partition: tp.clone(),
                    offset,
                };
                (error.into(), true)
            }
            Error::LogTruncated { offset, diverged } => {
                let error = ConsumerError::LogTruncated {
                    partition: tp.clone(),
                    offset,
                    diverged,
                };
                (error.into(), true)
            }
            Error::Protocol(text) => {
                let error = ConsumerError::Unreadable {
                    partition: tp.clone(),
                    offset: self.subscriptions.position(tp)?.map_or(-1, |p| p.offset),
                    text,
                };
                (error.into(), true)
            }
            Error::Broker {
                error: ResponseError::TopicAuthorizationFailed,
                ..
            } => {
                let error = ConsumerError::TopicAuthorization(vec![tp.0.clone()]);
                (error.into(), false)
            }
            error => (error, false),
        };
        self.failures.push_back(failure);
        Ok(stopped)
    }
}
