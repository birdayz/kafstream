//! What becomes of a batch, and the futures that wait for it.

use std::collections::BTreeMap;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll, Waker};

use parking_lot::Mutex;
use tokio::sync::Notify;

use crate::{Error, Result};

/// Where a record is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordMetadata {
    pub topic: Arc<str>,
    pub partition: i32,
    /// Not known with `acks=0`, or if the broker only knows that it has the record already.
    pub offset: Option<i64>,
    /// Milliseconds since 1970: that of the record, or that of the broker if the topic wants it so.
    pub timestamp: i64,
}

pub(super) enum Done {
    /// The offset of the first record, and the time of the broker if the topic uses that.
    Written {
        base: Option<i64>,
        time: Option<i64>,
    },
    /// The error of all records, except for those that have one of their own.
    Failed(Error, BTreeMap<u32, Error>),
    /// It was too large. The records are in these now, each with the number of its first one.
    Split(Vec<(u32, Arc<Outcome>)>),
}

/// Shared by a batch and the futures of its records, so that a record needs no memory of its own.
pub(super) struct Outcome {
    pub topic: Arc<str>,
    pub partition: i32,
    done: OnceLock<Done>,
    waiting: Mutex<Vec<Waker>>,
}

impl Outcome {
    pub fn new(topic: Arc<str>, partition: i32) -> Arc<Self> {
        Arc::new(Outcome {
            topic,
            partition,
            done: OnceLock::new(),
            waiting: Mutex::default(),
        })
    }

    /// The first one counts.
    pub fn finish(&self, done: Done) {
        if self.done.set(done).is_ok() {
            let waiting = std::mem::take(&mut *self.waiting.lock());
            waiting.into_iter().for_each(Waker::wake);
        }
    }

    fn poll(&self, slot: &mut u32, cx: &Context<'_>) -> Poll<&Done> {
        if let Some(done) = self.done.get() {
            return Poll::Ready(done);
        }
        let mut waiting = self.waiting.lock();
        // It may be done since the first look, and then nobody wakes us any more.
        if let Some(done) = self.done.get() {
            return Poll::Ready(done);
        }
        if let Some(waker) = waiting.get_mut(*slot as usize) {
            waker.clone_from(cx.waker());
        } else {
            *slot = waiting.len() as u32;
            waiting.push(cx.waker().clone());
        }
        Poll::Pending
    }

    /// Waits until each of the records is written or has failed.
    pub async fn finished(self: Arc<Self>) {
        let mut left = vec![self];
        while let Some(outcome) = left.pop() {
            let mut slot = NOWHERE;
            let split = std::future::poll_fn(|cx| {
                outcome.poll(&mut slot, cx).map(|done| match done {
                    Done::Split(parts) => parts.iter().map(|(_, o)| o.clone()).collect(),
                    _ => Vec::new(),
                })
            });
            let split: Vec<_> = split.await;
            left.extend(split);
        }
    }
}

/// A record that is on its way: the future says where it is, or why it is not written. The record is sent as well if
/// nobody waits for it.
#[must_use = "only the future knows whether the record was written"]
pub struct Sent {
    pub(super) outcome: Arc<Outcome>,
    pub(super) index: u32,
    /// Where its waker is in the list of the outcome.
    pub(super) slot: u32,
    pub(super) timestamp: i64,
}

/// No waker is in the list yet.
pub(super) const NOWHERE: u32 = u32::MAX;

impl Sent {
    pub fn topic(&self) -> &str {
        &self.outcome.topic
    }

    /// The partition that was chosen for it.
    pub fn partition(&self) -> i32 {
        self.outcome.partition
    }

    /// Whether the result is there.
    pub fn is_done(&self) -> bool {
        let (mut outcome, mut index) = (&self.outcome, self.index);
        loop {
            match outcome.done.get() {
                None => return false,
                Some(Done::Split(parts)) => (outcome, index) = part_of(parts, index),
                Some(_) => return true,
            }
        }
    }
}

fn part_of(parts: &[(u32, Arc<Outcome>)], index: u32) -> (&Arc<Outcome>, u32) {
    let next = parts.partition_point(|(first, _)| *first <= index);
    let (first, outcome) = &parts[next - 1];
    (outcome, index - first)
}

impl Future for Sent {
    type Output = Result<RecordMetadata>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        loop {
            let me = &mut *self;
            let index = me.index;
            let Poll::Ready(done) = me.outcome.poll(&mut me.slot, cx) else {
                return Poll::Pending;
            };
            let next = match done {
                Done::Written { base, time } => {
                    return Poll::Ready(Ok(RecordMetadata {
                        topic: me.outcome.topic.clone(),
                        partition: me.outcome.partition,
                        offset: base.map(|base| base + i64::from(index)),
                        timestamp: time.unwrap_or(me.timestamp),
                    }));
                }
                Done::Failed(all, each) => {
                    return Poll::Ready(Err(each.get(&index).unwrap_or(all).clone()));
                }
                Done::Split(parts) => {
                    let (outcome, index) = part_of(parts, index);
                    (outcome.clone(), index)
                }
            };
            (me.outcome, me.index) = next;
            me.slot = NOWHERE;
        }
    }
}

/// The result of a call that the task of the producer works on. It stays there if the caller stops waiting, and the next
/// call of the same kind gets it.
#[derive(Clone, Default)]
pub(super) struct Promise(Arc<Inner>);

#[derive(Default)]
struct Inner {
    result: OnceLock<Result<()>>,
    seen: AtomicBool,
    changed: Notify,
}

impl Promise {
    pub fn done(&self) {
        self.set(Ok(()));
    }

    pub fn fail(&self, e: Error) {
        self.set(Err(e));
    }

    fn set(&self, result: Result<()>) {
        if self.0.result.set(result).is_ok() {
            self.0.changed.notify_waiters();
        }
    }

    pub fn get(&self) -> Option<&Result<()>> {
        self.0.result.get()
    }

    /// Whether a caller has got the result.
    pub fn is_seen(&self) -> bool {
        self.0.seen.load(Relaxed)
    }

    /// The result, as a caller gets it.
    pub fn take(&self) -> Option<Result<()>> {
        let result = self.get()?.clone();
        self.0.seen.store(true, Relaxed);
        Some(result)
    }

    pub async fn wait(&self) -> Result<()> {
        loop {
            let changed = self.0.changed.notified();
            if let Some(result) = self.take() {
                return result;
            }
            changed.await;
        }
    }
}
