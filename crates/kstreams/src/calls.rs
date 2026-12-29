//! Calls to other services between two steps (A-52).
//!
//! They are part of the slice in which they begin. So before a checkpoint, or before a tick, all of them are done.

use std::collections::VecDeque;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use futures::future::BoxFuture;
use futures::stream::{FuturesOrdered, StreamExt};
use kafka_client::records::{HeadersRef, Record as RawRecord};
use tokio::time::Instant;

use crate::graph::{Cx, Item};
use crate::telemetry::Traced;
use crate::{Headers, Result};

/// Passes the result on to the next step. If it may be needed again, it is copied.
pub(crate) type Finish = Box<dyn FnMut(&mut Cx<'_>, Item<'_, ()>, bool) -> Result<()> + Send>;

pub(crate) type Work = BoxFuture<'static, Result<Finish>>;

#[derive(Debug, Clone, Copy)]
pub(crate) struct Limits {
    /// After that, nothing is tried again.
    pub until: Instant,
    /// For each attempt.
    pub attempt: Duration,
}

/// The record that a call is for.
pub(crate) struct Origin {
    pub source: usize,
    pub offset: i64,
    timestamp: i64,
    /// Key, value and headers, if they may be needed again.
    raw: Option<(Option<Bytes>, Option<Bytes>, Headers)>,
}

impl Origin {
    pub fn new(source: usize, r: &RawRecord<'_>, keep: bool) -> Self {
        let copy = |b: Option<&[u8]>| b.map(Bytes::copy_from_slice);
        Origin {
            source,
            offset: r.offset,
            timestamp: r.timestamp,
            raw: keep.then(|| (copy(r.key), copy(r.value), r.headers.into())),
        }
    }

    pub fn record(&self) -> RawRecord<'_> {
        let (key, value, headers) = match &self.raw {
            Some((key, value, headers)) => (key.as_deref(), value.as_deref(), headers.as_ref()),
            None => (None, None, HeadersRef::default()),
        };
        RawRecord {
            offset: self.offset,
            timestamp: self.timestamp,
            key,
            value,
            headers,
        }
    }
}

/// What has to be known to go on after a call.
pub(crate) struct Call {
    pub key: Option<Bytes>,
    pub timestamp: i64,
    pub headers: Headers,
    /// Where the state of its key is.
    pub at: usize,
    /// It had another key than that of the record.
    pub scope: Option<usize>,
    /// The time of the task when it began.
    pub time: i64,
    /// See `Cx::behind`.
    pub behind: Option<i64>,
    /// `None` if it comes from a tick.
    pub origin: Option<Origin>,
    pub trace: Option<Arc<Traced>>,
}

pub(crate) struct Answered {
    pub call: Call,
    /// An error is taken out when it is handled.
    pub result: Result<Finish, Option<crate::Error>>,
}

type Open = BoxFuture<'static, Answered>;

struct Step {
    max: usize,
    /// Their results come in the order in which they were added.
    open: FuturesOrdered<Open>,
    waiting: VecDeque<Open>,
}

pub(crate) struct Calls {
    steps: Vec<Step>,
    pub limits: Limits,
}

impl Calls {
    pub fn new(max: &[usize]) -> Self {
        let step = |max: &usize| Step {
            max: *max,
            open: FuturesOrdered::new(),
            waiting: VecDeque::new(),
        };
        Calls {
            steps: max.iter().map(step).collect(),
            // For the test driver, where a call that fails is an error at once.
            limits: Limits {
                until: Instant::now(),
                attempt: Duration::from_secs(30),
            },
        }
    }

    pub fn has_steps(&self) -> bool {
        !self.steps.is_empty()
    }

    pub fn is_empty(&self) -> bool {
        let empty = |s: &Step| s.open.is_empty() && s.waiting.is_empty();
        self.steps.iter().all(empty)
    }

    /// The step with the fewest open calls decides how fast it goes.
    pub fn parallel(&self) -> usize {
        self.steps.iter().map(|s| s.max).min().unwrap_or(1)
    }

    pub fn add(&mut self, step: usize, call: Call, work: Work) {
        let open = async move {
            let result = work.await.map_err(Some);
            Answered { call, result }
        };
        self.steps[step].waiting.push_back(Box::pin(open));
    }

    /// Calls that are added from here on can be forgotten again, until the next `poll_next`.
    pub fn mark(&self) -> Vec<usize> {
        self.steps.iter().map(|s| s.waiting.len()).collect()
    }

    pub fn forget(&mut self, mark: &[usize]) {
        let steps = self.steps.iter_mut().zip(mark);
        steps.for_each(|(s, len)| s.waiting.truncate(*len));
    }

    /// The next result. Those of each step are in order. `None` if there are no calls.
    pub fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<Answered>> {
        let mut pending = false;
        for s in &mut self.steps {
            while s.open.len() < s.max
                && let Some(next) = s.waiting.pop_front()
            {
                s.open.push_back(next);
            }
            match s.open.poll_next_unpin(cx) {
                Poll::Ready(Some(answered)) => return Poll::Ready(Some(answered)),
                Poll::Ready(None) => {}
                Poll::Pending => pending = true,
            }
        }
        match pending {
            true => Poll::Pending,
            false => Poll::Ready(None),
        }
    }
}

/// Calls a function until it works or time is up.
pub(crate) async fn repeat<W, Fut: Future<Output = Result<W>>>(
    limits: Limits,
    mut call: impl FnMut() -> Fut,
) -> Result<W> {
    let mut pause = Duration::from_millis(50);
    loop {
        let error = match tokio::time::timeout(limits.attempt, call()).await {
            Ok(Ok(result)) => return Ok(result),
            Ok(Err(e)) => e,
            Err(_) => anyhow::anyhow!("no answer in {:?}", limits.attempt),
        };
        if Instant::now() + pause >= limits.until {
            return Err(error.context("map_async"));
        }
        tracing::debug!("calling again in {pause:?}: {error:#}");
        tokio::time::sleep(pause).await;
        pause = (pause * 2).min(Duration::from_secs(5));
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

    use super::*;

    fn call(offset: i64) -> Call {
        let record = RawRecord {
            offset,
            timestamp: 0,
            key: None,
            value: None,
            headers: HeadersRef::default(),
        };
        Call {
            key: None,
            timestamp: 0,
            headers: Headers::default(),
            at: 1,
            scope: None,
            time: 0,
            behind: None,
            origin: Some(Origin::new(0, &record, false)),
            trace: None,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn results_are_in_order_and_not_too_many_calls_are_open() {
        let (now, most) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let mut calls = Calls::new(&[3]);
        for n in 0..20u64 {
            let (now, most) = (now.clone(), most.clone());
            let work: Work = Box::pin(async move {
                most.fetch_max(now.fetch_add(1, SeqCst) + 1, SeqCst);
                // The first ones take longest.
                tokio::time::sleep(Duration::from_millis(100 - 5 * n)).await;
                now.fetch_sub(1, SeqCst);
                Ok(Box::new(|_: &mut Cx<'_>, _: Item<'_, ()>, _: bool| Ok(())) as Finish)
            });
            calls.add(0, call(n as i64), work);
        }
        let mark = calls.mark();
        calls.add(0, call(99), Box::pin(std::future::pending()));
        calls.forget(&mark);
        let mut seen = Vec::new();
        while let Some(a) = std::future::poll_fn(|cx| calls.poll_next(cx)).await {
            seen.push(a.call.origin.unwrap().offset);
        }
        assert_eq!(seen, (0..20).collect::<Vec<_>>());
        assert_eq!(most.load(SeqCst), 3);
        assert!(calls.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn calls_are_repeated_until_time_is_up() {
        let limits = || Limits {
            until: Instant::now() + Duration::from_secs(30),
            attempt: Duration::from_secs(10),
        };
        let tries = Cell::new(0);
        let third = repeat(limits(), || {
            tries.set(tries.get() + 1);
            let n = tries.get();
            async move {
                match n {
                    1 => anyhow::bail!("broken"),
                    2 => std::future::pending().await,
                    _ => Ok(n),
                }
            }
        });
        assert_eq!(third.await.unwrap(), 3);

        let started = Instant::now();
        let never = repeat(limits(), || async {
            Err::<(), _>(anyhow::anyhow!("broken"))
        });
        let error = format!("{:#}", never.await.unwrap_err());
        assert_eq!(error, "map_async: broken");
        let took = started.elapsed().as_secs();
        assert!((20..=30).contains(&took), "{took} s");
    }
}
