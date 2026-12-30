//! Decides which task of the application runs next (`docs/spec/23-threads.md`).
//!
//! Everything runs on the tokio runtime that the application is started on. Tokio has the threads, the sockets and the timers.
//! This only adds an order: some [workers](Scheduler::start), which are ordinary tokio tasks, always take the task that
//! matters most right now, and run it until it waits for something or lets others go first. Whatever it waits for wakes it
//! as any other future, and then it is in the line again.

use std::collections::BTreeMap;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use futures::FutureExt;
use parking_lot::Mutex;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::Result;
use crate::activity::Spent;

type Work = Pin<Box<dyn Future<Output = ()> + Send>>;

/// How much a task has to do, as far as it knows. The task says it, and the scheduler looks at it.
#[derive(Default)]
pub(crate) struct Backlog(AtomicU64);

impl Backlog {
    /// So many records are there and not processed yet. Zero if they do not take long.
    pub fn set(&self, records: u64) {
        self.0.store(records, Relaxed);
    }
}

pub(crate) struct Scheduler(Mutex<Tasks>);

#[derive(Default)]
struct Tasks {
    /// So many run at the same time, at most.
    limit: usize,
    running: usize,
    all: BTreeMap<u64, Task>,
    next: u64,
    /// Those that could run.
    ready: Vec<Ready>,
    /// What the last one had used that was chosen.
    now: f64,
    /// Workers with nothing to do, by their number.
    idle: BTreeMap<usize, Waker>,
}

struct Task {
    /// `None` while a worker has it.
    work: Option<Work>,
    /// It was woken since it began to run, so it is in the line, or gets there right after.
    again: bool,
    waker: Waker,
    spent: Arc<Spent>,
    backlog: Arc<Backlog>,
    /// How many seconds it has run. They count more if it has less to do than others.
    used: f64,
}

struct Ready {
    id: u64,
    used: f64,
}

/// Whoever is far behind gets at most so many times as much as the others.
const MOST: f64 = 16.0;
/// Seconds that somebody who comes back is ahead of those who could run all the time. So what is done in a moment does not
/// wait for them.
const AHEAD: f64 = 0.005;

impl Tasks {
    /// Whoever has had the least time so far, measured against how much it has to do.
    fn choose(&mut self) -> Option<Ready> {
        let all = self.ready.iter().enumerate();
        let (i, _) = all.min_by(|(_, a), (_, b)| a.used.total_cmp(&b.used))?;
        let next = self.ready.remove(i);
        self.now = self.now.max(next.used);
        Some(next)
    }

    /// A task that could run is in the line from here on.
    fn is_ready(&mut self, id: u64) {
        let Some(task) = self.all.get_mut(&id) else {
            return;
        };
        // Nobody can save up time by doing nothing.
        task.used = task.used.max(self.now - AHEAD);
        let used = task.used;
        self.ready.push(Ready { id, used });
    }

    /// It has run for so long.
    fn has_used(&mut self, id: u64, time: Duration) {
        let of = |t: &Task| t.backlog.0.load(Relaxed) as f64;
        let most = self.all.values().map(of).fold(1.0, f64::max);
        if let Some(task) = self.all.get_mut(&id) {
            let share = match of(task) {
                // It is not behind at all.
                0.0 => 1.0,
                behind => (behind / most).max(1.0 / MOST),
            };
            task.used += time.as_secs_f64() / share;
        }
    }

    /// A worker that has to be woken, without the lock.
    fn helper(&mut self) -> Option<Waker> {
        let needed = !self.ready.is_empty() && self.running < self.limit;
        needed.then(|| self.idle.pop_first())?.map(|(_, w)| w)
    }
}

/// Wakes a task.
struct Bell {
    scheduler: Arc<Scheduler>,
    id: u64,
}

impl Wake for Bell {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.scheduler.wake(self.id);
    }
}

/// A task that a worker runs right now.
struct Turn {
    id: u64,
    work: Work,
    waker: Waker,
    spent: Arc<Spent>,
}

impl Scheduler {
    pub fn new(limit: usize) -> Arc<Self> {
        let limit = limit.max(1);
        Arc::new(Scheduler(Mutex::new(Tasks {
            limit,
            ..Default::default()
        })))
    }

    /// Starts the workers. When the result is dropped, they end, and so do all tasks.
    pub fn start(self: &Arc<Self>, workers: usize) -> Workers {
        let work = |n| tokio::spawn(self.clone().work(n));
        Workers {
            scheduler: self.clone(),
            all: (0..workers.max(1)).map(work).collect(),
        }
    }

    /// Lets so many tasks run at the same time from now on, but not more than there are workers (E-12).
    pub fn limit(&self, tasks: usize) {
        let mut all = self.0.lock();
        all.limit = tasks.max(1);
        let idle = std::mem::take(&mut all.idle);
        drop(all);
        idle.into_values().for_each(Waker::wake);
    }

    /// The result comes from `work`, also if it panics.
    pub fn spawn<T: Send + 'static>(
        self: &Arc<Self>,
        work: impl Future<Output = T> + Send + 'static,
        backlog: Arc<Backlog>,
        spent: Arc<Spent>,
    ) -> impl Future<Output = Result<T>> + Send + 'static {
        let (done, result) = oneshot::channel();
        let work = AssertUnwindSafe(work).catch_unwind();
        let work = async move {
            let _ = done.send(work.await);
        };
        let helper = {
            let mut all = self.0.lock();
            let id = all.next;
            all.next += 1;
            let bell = Bell {
                scheduler: self.clone(),
                id,
            };
            let task = Task {
                work: Some(Box::pin(work)),
                again: true,
                waker: Arc::new(bell).into(),
                spent,
                backlog,
                used: 0.0,
            };
            all.all.insert(id, task);
            all.is_ready(id);
            all.helper()
        };
        helper.into_iter().for_each(Waker::wake);
        async move {
            match result.await {
                Ok(Ok(result)) => Ok(result),
                Ok(Err(panic)) => Err(anyhow::anyhow!("panic: {}", message(&*panic))),
                Err(_) => Err(anyhow::anyhow!("the application has ended")),
            }
        }
    }

    fn wake(&self, id: u64) {
        let helper = {
            let mut all = self.0.lock();
            let Some(task) = all.all.get_mut(&id) else {
                return;
            };
            if task.again {
                return;
            }
            task.again = true;
            if task.work.is_none() {
                return;
            }
            task.spent.waits_for_a_turn();
            all.is_ready(id);
            all.helper()
        };
        helper.into_iter().for_each(Waker::wake);
    }

    async fn work(self: Arc<Self>, number: usize) {
        loop {
            let turn = std::future::poll_fn(|cx| self.next(number, cx)).await;
            self.run(turn);
            // Sockets, timers and everything else on this thread come first.
            tokio::task::yield_now().await;
        }
    }

    fn next(&self, worker: usize, cx: &mut Context<'_>) -> Poll<Turn> {
        let mut all = self.0.lock();
        if all.running < all.limit
            && let Some(Ready { id, .. }) = all.choose()
        {
            all.running += 1;
            let task = all
                .all
                .get_mut(&id)
                .expect("only those that exist are ready");
            task.again = false;
            return Poll::Ready(Turn {
                id,
                work: task.work.take().expect("nobody else has it"),
                waker: task.waker.clone(),
                spent: task.spent.clone(),
            });
        }
        all.idle.insert(worker, cx.waker().clone());
        Poll::Pending
    }

    /// Until it waits for something. This does not wait itself.
    fn run(&self, turn: Turn) {
        let Turn {
            id,
            mut work,
            waker,
            spent,
        } = turn;
        spent.runs();
        let started = Instant::now();
        let done = work.as_mut().poll(&mut Context::from_waker(&waker));
        let took = started.elapsed();
        let mut all = self.0.lock();
        all.running -= 1;
        all.has_used(id, took);
        let Some(task) = all.all.get_mut(&id) else {
            // Everything ends.
            drop(all);
            spent.ends();
            return drop(work);
        };
        if done.is_ready() {
            let task = all.all.remove(&id);
            drop(all);
            spent.ends();
            return drop((task, work));
        }
        task.work = Some(work);
        spent.stops(task.again);
        if task.again {
            all.is_ready(id);
        }
        // This worker is about to look for the next one, but there can be more than one.
        let helper = (all.ready.len() > 1).then(|| all.helper()).flatten();
        drop(all);
        helper.into_iter().for_each(Waker::wake);
    }
}

fn message(panic: &(dyn std::any::Any + Send)) -> &str {
    let text = panic.downcast_ref::<String>().map(|s| &s[..]);
    text.or_else(|| panic.downcast_ref::<&str>().copied())
        .unwrap_or("unknown")
}

pub(crate) struct Workers {
    scheduler: Arc<Scheduler>,
    all: Vec<JoinHandle<()>>,
}

impl Drop for Workers {
    fn drop(&mut self) {
        self.all.iter().for_each(JoinHandle::abort);
        // They know the scheduler too, so nothing else would ever drop them.
        let tasks = {
            let mut all = self.scheduler.0.lock();
            all.ready.clear();
            std::mem::take(&mut all.all)
        };
        tasks.values().for_each(|t| t.spent.ends());
    }
}

/// Lets others go first, if they matter more.
pub(crate) async fn pass_turn() {
    let mut passed = false;
    std::future::poll_fn(|cx| {
        if std::mem::replace(&mut passed, true) {
            return Poll::Ready(());
        }
        cx.waker().wake_by_ref();
        Poll::Pending
    })
    .await
}

#[cfg(test)]
#[expect(clippy::disallowed_methods, reason = "this is about threads")]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use super::*;

    const MS: Duration = Duration::from_millis(1);

    fn runtime(threads: usize) -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(threads)
            .enable_all()
            .build()
            .unwrap()
    }

    /// Only so many work at the same time, also if that changes. Everybody gets on, whatever they wait for.
    #[test]
    fn cpus_come_and_go() {
        let runtime = runtime(8);
        let _here = runtime.enter();
        let scheduler = Scheduler::new(8);
        let workers = scheduler.start(8);
        let (now, most) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let counts: Vec<_> = (0..12).map(|_| Arc::new(AtomicUsize::new(0))).collect();
        for (i, count) in counts.iter().cloned().enumerate() {
            let (now, most) = (now.clone(), most.clone());
            let backlog = Arc::<Backlog>::default();
            backlog.set(i as u64 / 4 * 100);
            let work = async move {
                loop {
                    most.fetch_max(now.fetch_add(1, Relaxed) + 1, Relaxed);
                    std::thread::sleep(MS / 5);
                    now.fetch_sub(1, Relaxed);
                    count.fetch_add(1, Relaxed);
                    match i % 4 {
                        0 => tokio::time::sleep(MS / 10).await,
                        1 => tokio::spawn(async {}).await.unwrap(),
                        2 => tokio::task::yield_now().await,
                        _ => pass_turn().await,
                    }
                }
            };
            drop(scheduler.spawn(work, backlog, Arc::default()));
        }
        for n in [3, 1, 2, 8, 1, 3, 1, 5, 100] {
            scheduler.limit(n);
            // Whoever has a turn ends it first.
            std::thread::sleep(50 * MS);
            most.store(0, Relaxed);
            let before: Vec<_> = counts.iter().map(|c| c.load(Relaxed)).collect();
            std::thread::sleep(200 * MS);
            let (most, n) = (most.load(Relaxed), n.min(8));
            assert!(most <= n, "{most} of {n}");
            for (i, c) in counts.iter().enumerate() {
                assert!(
                    c.load(Relaxed) > before[i],
                    "number {i} stands still with {n}"
                );
            }
        }
        // Then nothing goes on, and nothing is left.
        drop(workers);
        std::thread::sleep(20 * MS);
        let before = counts[0].load(Relaxed);
        std::thread::sleep(20 * MS);
        assert_eq!(counts[0].load(Relaxed), before);
        assert!(counts.iter().all(|c| Arc::strong_count(c) == 1));
    }

    /// The one that is far behind gets more, but not everything, and whoever has little to do does not wait at all.
    #[tokio::test]
    async fn those_that_are_behind_get_more() {
        let scheduler = Scheduler::new(1);
        let log = Arc::new(Mutex::new(Vec::new()));
        for (name, behind) in [("a", 100), ("b", 100), ("far", 1000)] {
            let (log, backlog) = (log.clone(), Arc::<Backlog>::default());
            backlog.set(behind);
            let work = async move {
                loop {
                    log.lock().push(name);
                    std::thread::sleep(MS / 10);
                    pass_turn().await;
                }
            };
            drop(scheduler.spawn(work, backlog, Arc::default()));
        }
        let _workers = scheduler.start(1);
        tokio::time::sleep(100 * MS).await;
        let little = scheduler.spawn(
            {
                let log = log.clone();
                async move { log.lock().push("little") }
            },
            Arc::default(),
            Arc::default(),
        );
        let before = log.lock().len();
        little.await.unwrap();
        let log = log.lock();
        let at = log.iter().position(|l| *l == "little").unwrap();
        assert!(at - before <= 2, "others came first: {:?}", &log[before..]);
        let count = |name| log.iter().filter(|l| **l == name).count();
        assert!(
            count("far") > 3 * count("a"),
            "{} {}",
            count("far"),
            count("a")
        );
        assert!(count("a") > 10 && count("b") > 10);
    }

    #[tokio::test]
    async fn a_panic_is_an_error_and_nothing_else_stops() {
        let scheduler = Scheduler::new(2);
        let _workers = scheduler.start(2);
        let run = |fails: bool| {
            let work = async move {
                pass_turn().await;
                assert!(!fails, "a mistake of the user");
                7
            };
            scheduler.spawn(work, Arc::default(), Arc::default())
        };
        for _ in 0..5 {
            let error = run(true).await.unwrap_err().to_string();
            assert!(error.contains("a mistake of the user"), "{error}");
        }
        assert_eq!(run(false).await.unwrap(), 7);
    }
}
