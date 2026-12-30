//! Functions for several records at the same time (F-6 in `docs/spec`).
//!
//! While a function waits, those for the next records can start. They begin and end in the order of the records: what each of
//! them sends is held back until all before it are done. Two for the same key never overlap.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashSet};
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker, ready};

use bytes::Bytes;
use futures::stream::{FuturesUnordered, StreamExt};
use futures::{Future, FutureExt};

use crate::Result;

/// Which record is the first one that is not done.
#[derive(Default)]
struct Turns {
    first: Cell<u64>,
    waiting: RefCell<BTreeMap<u64, Waker>>,
}

/// The place of a record in the order.
pub(crate) struct Lane {
    number: u64,
    turns: Rc<Turns>,
}

impl Lane {
    /// Waits until all records before this one are done.
    pub fn turn(&self) -> impl Future<Output = ()> {
        std::future::poll_fn(|cx| {
            if self.turns.first.get() == self.number {
                return Poll::Ready(());
            }
            let mut waiting = self.turns.waiting.borrow_mut();
            waiting.insert(self.number, cx.waker().clone());
            Poll::Pending
        })
    }
}

type Work<T> = Pin<Box<dyn Future<Output = Result<T>>>>;

struct One<T> {
    number: u64,
    key: Option<Bytes>,
    work: Work<T>,
}

impl<T> Future for One<T> {
    type Output = (u64, Option<Bytes>, Result<T>);

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let result = ready!(self.work.poll_unpin(cx));
        Poll::Ready((self.number, self.key.take(), result))
    }
}

pub(crate) struct Lanes<T> {
    turns: Rc<Turns>,
    /// The number of the next one.
    next: u64,
    open: FuturesUnordered<One<T>>,
    /// The keys of those.
    busy: HashSet<Bytes>,
    /// They only wait for others before them.
    done: BTreeMap<u64, T>,
}

impl<T> Default for Lanes<T> {
    fn default() -> Self {
        Lanes {
            turns: Rc::default(),
            next: 0,
            open: FuturesUnordered::new(),
            busy: HashSet::new(),
            done: BTreeMap::new(),
        }
    }
}

impl<T> Lanes<T> {
    /// Whether another one can start, if there are `most` at the same time.
    pub fn has_room(&self, key: Option<&[u8]>, most: usize) -> bool {
        self.open.len() + self.done.len() < most && key.is_none_or(|key| !self.busy.contains(key))
    }

    /// It begins with the next `poll_next`.
    pub fn start<F: Future<Output = Result<T>> + 'static>(
        &mut self,
        key: Option<&[u8]>,
        work: impl FnOnce(Lane) -> F,
    ) {
        let (number, turns) = (self.next, self.turns.clone());
        self.next += 1;
        let key = key.map(Bytes::copy_from_slice);
        self.busy.extend(key.clone());
        self.open.push(One {
            number,
            key,
            work: Box::pin(work(Lane { number, turns })),
        });
    }

    /// The result of the first one, when it is done. `None` if there are none.
    pub fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<T>>> {
        loop {
            let first = self.turns.first.get();
            if let Some(done) = self.done.remove(&first) {
                self.turns.first.set(first + 1);
                if let Some(next) = self.turns.waiting.borrow_mut().remove(&(first + 1)) {
                    next.wake();
                }
                return Poll::Ready(Some(Ok(done)));
            }
            let Some((number, key, result)) = ready!(self.open.poll_next_unpin(cx)) else {
                return Poll::Ready(None);
            };
            if let Some(key) = key {
                self.busy.remove(&key);
            }
            match result {
                Ok(done) => self.done.insert(number, done),
                Err(e) => return Poll::Ready(Some(Err(e))),
            };
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::time::sleep;

    use super::*;

    async fn next(lanes: &mut Lanes<u64>) -> Option<Result<u64>> {
        std::future::poll_fn(|cx| lanes.poll_next(cx)).await
    }

    #[tokio::test(start_paused = true)]
    async fn they_overlap_and_end_in_their_order() {
        let mut lanes = Lanes::default();
        let log = Rc::new(RefCell::new(Vec::new()));
        let started = tokio::time::Instant::now();
        // The first ones take longest. Every third one needs everybody before it to be done.
        for n in 0..10u64 {
            let log = log.clone();
            lanes.start(None, |lane| async move {
                sleep(Duration::from_millis(100 - n)).await;
                if n % 3 == 0 {
                    lane.turn().await;
                }
                log.borrow_mut().push(n);
                Ok(n)
            });
        }
        assert!(lanes.has_room(None, 11) && !lanes.has_room(None, 10));
        let mut done = Vec::new();
        while let Some(n) = next(&mut lanes).await {
            done.push(n.unwrap());
        }
        assert_eq!(done, (0..10).collect::<Vec<_>>());
        assert_eq!(*log.borrow(), [8, 7, 5, 4, 2, 1, 0, 3, 6, 9]);
        assert!(started.elapsed() < Duration::from_millis(110));
    }

    #[tokio::test]
    async fn a_key_has_one_at_a_time() {
        let mut lanes = Lanes::default();
        lanes.start(Some(b"a"), |_| async { Ok(1) });
        lanes.start(Some(b"b"), |_| async { anyhow::bail!("wrong") });
        assert!(!lanes.has_room(Some(b"a"), 9) && lanes.has_room(Some(b"c"), 9));
        assert_eq!(next(&mut lanes).await.unwrap().unwrap(), 1);
        assert!(lanes.has_room(Some(b"a"), 9));
        assert!(next(&mut lanes).await.unwrap().is_err());
    }
}
