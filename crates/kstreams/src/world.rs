//! Everything that comes from outside of the process, so that a simulation can replace it (V-10 in
//! `docs/spec/12-correctness.md`). Object storage is separate, as it is replaceable anyway.

use std::collections::{BTreeSet, VecDeque};
use std::pin::Pin;
use std::sync::Arc;
#[cfg(feature = "simulation")]
use std::sync::atomic::AtomicI64;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use chrono::Utc;
use kafka_client::network::{Network, Tcp};
use parking_lot::Mutex;
use slatedb_common::clock::{DefaultSystemClock, SystemClock};
use tokio::runtime::{Handle, Runtime};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use crate::Result;
use crate::activity::{Bell, Spent};
use crate::fiber::Stays;
use crate::machine::Machine;
use crate::output::BATCH_BYTES;
use crate::task::EARLY_REQUESTS;

#[cfg(feature = "simulation")]
type Observer = Arc<dyn Fn(&str, i32, i64, i64) + Send + Sync>;

#[cfg(feature = "simulation")]
/// The time, and the key and value of a record in a stream.
pub(crate) type Advances = Vec<(i64, Option<(Vec<u8>, Option<Vec<u8>>)>)>;
#[cfg(feature = "simulation")]
type CheckpointObserver = Arc<dyn Fn((i64, i16), i32, &str, Advances) + Send + Sync>;

#[derive(Clone)]
pub struct World {
    pub(crate) network: Arc<dyn Network>,
    /// For databases. It never goes back, and does not notice when somebody sets the time.
    pub(crate) clock: Arc<dyn SystemClock>,
    /// The time that the system says it is, in milliseconds since 1970.
    wall: Arc<dyn Fn() -> i64 + Send + Sync>,
    /// The last seed that was handed out, if this is a simulation.
    seeds: Option<Arc<AtomicU64>>,
    pub(crate) bug: Option<Bug>,
    #[cfg(feature = "simulation")]
    pub(crate) observe_time: Option<Observer>,
    /// Quiet topics do not get past it, so that an application with ticks comes to rest.
    #[cfg(feature = "simulation")]
    pub(crate) end_of_time: Arc<AtomicI64>,
    #[cfg(feature = "simulation")]
    pub(crate) observe_checkpoint: Option<CheckpointObserver>,
    /// How long the functions of the user take for each record. Simulated time stands still while code runs.
    slow: Duration,
    /// See `Output`.
    pub(crate) batch_bytes: usize,
    pub(crate) sink_backlog_bytes: usize,
    /// How often tables are written between two checkpoints.
    pub table_interval: Duration,
    /// How many requests with early results an instance sends per second at most.
    pub early_requests: u32,
    /// How many windows are closed at once.
    pub(crate) round: usize,
    pub(crate) files: Files,
    /// How long the scan of the state rests after each piece.
    pub(crate) scan_pause: Duration,
    /// Instead of the one that this runs on.
    pub machine: Option<Arc<dyn Machine>>,
}

/// How databases write their files, and when they clean up.
#[derive(Clone, Debug)]
pub struct Files {
    /// How much is collected in memory until it becomes a file.
    pub bytes: usize,
    pub compact_every: Duration,
    pub delete_every: Duration,
    /// Nothing is deleted that is younger.
    pub keep: Duration,
    /// The same for the objects of our own log. Whoever has not committed after half of it gives up.
    pub keep_wal: Duration,
    /// How long changes are only in the log and in memory, at most. Until then, others do not see them.
    pub flush_every: Duration,
}

impl Default for Files {
    fn default() -> Self {
        Files {
            // Each task has buffers of this size, so the defaults of SlateDB would add up.
            bytes: 16 << 20,
            compact_every: Duration::from_secs(5),
            delete_every: Duration::from_secs(600),
            keep: Duration::from_secs(300),
            keep_wal: Duration::from_secs(3600),
            flush_every: Duration::from_secs(60),
        }
    }
}

/// Bugs that the simulation has to find (V-20).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Bug {
    /// A commit does not name a place any more, although its changes are not in a file yet.
    ForgetPlaces,
    /// Objects of the log are deleted without asking which ones the commits name.
    DeleteNamed,
    /// The transaction is committed before the changes are durable.
    CommitBeforeStage,
    /// Input of transactions that were aborted is processed too.
    ReadUncommitted,
    /// Entries are dropped from memory although the database does not have them yet.
    EvictEarly,
    /// Functions with state of the whole partition do not wait for the records before theirs.
    OutOfTurn,
    /// Functions for the same key are in the middle at the same time.
    SameKey,
    /// State that is not in memory looks as if it did not exist.
    IgnoreMissing,
    /// What is loaded in the background replaces what is in memory.
    LoadOver,
    /// A checkpoint has to wait until a whole chunk is processed.
    WholeChunks,
    /// A sink sees a batch before the Kafka checkpoint commits.
    SinkBeforeCommit,
    /// Asks for partition ends before the writers' committed times.
    EndFirst,
    /// Uses the clock when the answer arrives instead of when the question was sent.
    OwnClock,
    /// Time advances without input but no tick runs.
    ForgetIdleTick,
    /// A tick that has more to do does not go on after a restart.
    ForgetUnfinished,
    /// A checkpoint covers records whose calls are still open.
    OpenCalls,
    /// A late record changes the result of a window that has not been sent yet, although it is due.
    CloseLate,
    /// Steps behind `closed` have the time of the task.
    IgnoreGates,
    /// Records are forgotten although others that belong to them can still come.
    ForgetPairs,
    /// A task with several sources reads whatever comes first.
    AnySource,
    /// After a crash, records that were taken back stay in the topics of tables.
    ForgetRepair,
    /// What a table has not sent early is not sent with the checkpoint either.
    ForgetUnsent,
    /// The old value of a key stays in its group.
    KeepOld,
    /// A schema that one node of the registry does not have yet counts as missing.
    MissingAtOnce,
    /// While the registry is away, all schemas count as missing.
    AwayIsMissing,
    /// The ID of its schema stays with a record whose value has changed.
    KeepSchemaId,
    /// A window is deleted before its last change was written to the topic of the table.
    DeleteEarly,
    /// Entries are dropped while others are being loaded, and come back as they were before.
    DropWhileLoading,
    /// While the memory is almost full, nobody processes anything.
    WaitForMemory,
}

impl World {
    pub fn real() -> Self {
        World {
            network: Arc::new(Tcp),
            clock: Arc::new(DefaultSystemClock::new()),
            wall: Arc::new(|| Utc::now().timestamp_millis()),
            seeds: None,
            #[cfg(feature = "simulation")]
            observe_time: None,
            #[cfg(feature = "simulation")]
            end_of_time: Arc::new(AtomicI64::new(i64::MAX)),
            #[cfg(feature = "simulation")]
            observe_checkpoint: None,
            bug: None,
            slow: Duration::ZERO,
            batch_bytes: BATCH_BYTES,
            sink_backlog_bytes: 32 << 20,
            table_interval: Duration::from_secs(1),
            early_requests: EARLY_REQUESTS,
            round: 1000,
            files: Files::default(),
            scan_pause: Duration::ZERO,
            machine: None,
        }
    }

    /// Everything runs on the current runtime, which has to have simulated time.
    #[cfg(feature = "simulation")]
    pub fn simulated(network: Arc<dyn Network>, clock: Arc<dyn SystemClock>, seed: u64) -> Self {
        let same = clock.clone();
        World {
            network,
            clock,
            wall: Arc::new(move || same.now().timestamp_millis()),
            seeds: Some(Arc::new(AtomicU64::new(seed))),
            observe_time: None,
            #[cfg(feature = "simulation")]
            end_of_time: Arc::new(AtomicI64::new(i64::MAX)),
            #[cfg(feature = "simulation")]
            observe_checkpoint: None,
            bug: None,
            slow: Duration::ZERO,
            batch_bytes: BATCH_BYTES,
            sink_backlog_bytes: 32 << 20,
            table_interval: Duration::from_secs(1),
            early_requests: EARLY_REQUESTS,
            round: 1000,
            files: Files::default(),
            scan_pause: Duration::ZERO,
            machine: None,
        }
    }

    /// Somebody can set the time while the application runs.
    #[cfg(feature = "simulation")]
    pub fn with_wall(mut self, wall: Arc<dyn Fn() -> i64 + Send + Sync>) -> Self {
        self.wall = wall;
        self
    }

    /// Observes an input topic, partition, processed position and task time at every advance.
    #[cfg(feature = "simulation")]
    pub fn with_time_observer(mut self, observe: Observer) -> Self {
        self.observe_time = Some(observe);
        self
    }

    /// Associates the advances since the last snapshot with this transaction.
    #[cfg(feature = "simulation")]
    pub fn with_checkpoint_observer(mut self, observe: CheckpointObserver) -> Self {
        self.observe_checkpoint = Some(observe);
        self
    }

    /// Milliseconds since 1970, shared by all instances.
    #[cfg(feature = "simulation")]
    pub fn with_end_of_time(mut self, end: Arc<AtomicI64>) -> Self {
        self.end_of_time = end;
        self
    }

    /// Switches on a known bug.
    #[cfg(feature = "simulation")]
    pub fn with_bug(mut self, bug: Option<Bug>) -> Self {
        self.bug = bug;
        self
    }

    /// Makes the functions of the user slow.
    #[cfg(feature = "simulation")]
    pub fn with_slow(mut self, per_record: Duration) -> Self {
        self.slow = per_record;
        self
    }

    /// Sends output early, so that transactions are open between two checkpoints without a lot of data.
    #[cfg(feature = "simulation")]
    pub fn with_batch_bytes(mut self, bytes: usize) -> Self {
        self.batch_bytes = bytes;
        self
    }

    /// Writes tables more often than once per second.
    #[cfg(feature = "simulation")]
    pub fn with_table_interval(mut self, interval: Duration) -> Self {
        self.table_interval = interval;
        self
    }

    /// The scan of the state takes long, as if there was a lot.
    #[cfg(feature = "simulation")]
    pub fn with_scan_pause(mut self, pause: Duration) -> Self {
        self.scan_pause = pause;
        self
    }

    /// Writes small files, so that there are compactions without a lot of data.
    #[cfg(feature = "simulation")]
    pub fn with_files(mut self, files: Files) -> Self {
        self.files = files;
        self
    }

    /// Closes windows in small steps.
    #[cfg(feature = "simulation")]
    pub fn with_round(mut self, windows: usize) -> Self {
        self.round = windows.max(1);
        self
    }

    /// Use a small outbox in a simulation without sending large records.
    #[cfg(feature = "simulation")]
    pub fn with_sink_backlog_bytes(mut self, bytes: usize) -> Self {
        self.sink_backlog_bytes = bytes.max(1);
        self
    }

    /// What the system says, in milliseconds since 1970. A clock that is corrected can go back.
    pub(crate) fn now(&self) -> i64 {
        (self.wall)()
    }

    /// Takes the time that the functions of the user need. Nothing outside of simulations.
    #[inline]
    pub(crate) async fn work(&self, records: usize) {
        if !self.slow.is_zero() {
            tokio::time::sleep(self.slow * records as u32).await;
        }
    }

    /// Never true outside of simulations.
    #[inline]
    pub(crate) fn has(&self, bug: Bug) -> bool {
        self.bug == Some(bug)
    }

    /// For things that need randomness of their own.
    pub(crate) fn seed(&self) -> u64 {
        match &self.seeds {
            None => fastrand::u64(..),
            // An odd number, so that all seeds are different.
            Some(last) => last.fetch_add(0x9e37_79b9_7f4a_7c15, Relaxed),
        }
    }

    /// Threads for the tasks.
    pub(crate) fn workers(&self, count: usize) -> Result<(Workers, Ends)> {
        let worker = |handle| Worker {
            handle,
            tasks: Arc::default(),
        };
        if self.seeds.is_some() {
            return Ok((Workers(vec![worker(Handle::current())]), Ends(Vec::new())));
        }
        let (mut workers, mut ends) = (Vec::new(), Vec::new());
        for _ in 0..count {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?;
            workers.push(worker(runtime.handle().clone()));
            let (end, ended) = oneshot::channel();
            ends.push(end);
            let run = move || drop(runtime.block_on(ended));
            std::thread::Builder::new()
                .name("kstreams-work".into())
                .spawn(run)?;
        }
        Ok((Workers(workers), Ends(ends)))
    }

    /// Threads for work that must not get in the way of others.
    pub(crate) fn threads(&self, name: &str, threads: usize) -> Result<Background> {
        if self.seeds.is_some() {
            return Ok(Background {
                handle: Handle::current(),
                runtime: None,
            });
        }
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(threads)
            .thread_name(name)
            .enable_all()
            .build()?;
        Ok(Background {
            handle: runtime.handle().clone(),
            runtime: Some(runtime),
        })
    }
}

/// Threads that run the tasks. Each of them keeps those that it was given (F-8).
pub(crate) struct Workers(Vec<Worker>);

struct Worker {
    handle: Handle,
    tasks: Arc<AtomicUsize>,
}

/// The threads end with it, and drop whatever still runs there.
pub(crate) struct Ends(
    #[expect(dead_code, reason = "only to be dropped")] Vec<oneshot::Sender<()>>,
);

impl Workers {
    /// `make` runs on the thread that has the fewest tasks right now, and so does what it returns.
    pub fn spawn<T: Send + 'static, F: Future<Output = T> + 'static>(
        &self,
        make: impl FnOnce() -> F + Send + 'static,
    ) -> JoinHandle<T> {
        struct One(Arc<AtomicUsize>);
        impl Drop for One {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Relaxed);
            }
        }
        let least = self.0.iter().min_by_key(|w| w.tasks.load(Relaxed));
        let worker = least.expect("there is at least one");
        worker.tasks.fetch_add(1, Relaxed);
        let one = One(worker.tasks.clone());
        worker.handle.spawn(async move {
            let _one = one;
            Stays::new(make()).await
        })
    }
}

/// A small runtime next to the one that does the processing.
pub(crate) struct Background {
    pub handle: Handle,
    runtime: Option<Runtime>,
}

/// How many tasks may process at the same time, so that they do not need more CPUs than there are (E-12).
///
/// It is not the threads that wait, but the tasks: tokio has things that only one thread knows, and they would be stuck
/// together with it.
pub(crate) struct Cpus {
    /// As many as there are threads.
    all: usize,
    now: Mutex<Turns>,
}

struct Turns {
    limit: usize,
    running: usize,
    /// Those who came first are first. Each of them has a number.
    waiting: VecDeque<(u64, Waker)>,
    /// It is their turn, and they count as running already.
    called: BTreeSet<u64>,
    next: u64,
}

impl Turns {
    /// Whoever is called has to be woken without the lock.
    fn call(&mut self) -> Vec<Waker> {
        let mut wake = Vec::new();
        while self.running < self.limit
            && let Some((n, waker)) = self.waiting.pop_front()
        {
            self.running += 1;
            self.called.insert(n);
            wake.push(waker);
        }
        wake
    }
}

impl Cpus {
    pub fn new(all: usize) -> Arc<Self> {
        let now = Turns {
            limit: all,
            running: 0,
            waiting: VecDeque::new(),
            called: BTreeSet::new(),
            next: 0,
        };
        let now = Mutex::new(now);
        Arc::new(Cpus { all, now })
    }

    /// Returns how many it are from now on, if that is another number than before.
    pub fn limit(&self, cpus: usize) -> Option<usize> {
        let limit = cpus.clamp(1, self.all);
        self.change(|now| (std::mem::replace(&mut now.limit, limit) != limit).then_some(limit))
    }

    fn change<T>(&self, change: impl FnOnce(&mut Turns) -> T) -> T {
        let mut now = self.now.lock();
        let result = change(&mut now);
        let wake = now.call();
        drop(now);
        wake.into_iter().for_each(Waker::wake);
        result
    }

    /// `work` only gets on when it has a turn. A turn ends when it waits for something.
    pub fn share<F: Future>(self: &Arc<Self>, work: F, spent: Arc<Spent>) -> Sharing<F> {
        let n = {
            let mut now = self.now.lock();
            now.next += 1;
            now.next
        };
        let place = Seat {
            cpus: self.clone(),
            n,
        };
        Sharing {
            // It is dropped first, because it can take its time.
            work: Box::pin(work),
            place,
            bell: Bell::new(spent),
        }
    }
}

pub(crate) struct Sharing<F> {
    work: Pin<Box<F>>,
    place: Seat,
    bell: Bell,
}

struct Seat {
    cpus: Arc<Cpus>,
    n: u64,
}

impl Seat {
    /// Whether it may run now. Otherwise it is woken when it may.
    fn enter(&self, waker: &Waker) -> bool {
        let mut now = self.cpus.now.lock();
        if now.called.remove(&self.n) {
            return true;
        }
        if let Some(at) = now.waiting.iter().position(|(n, _)| *n == self.n) {
            // Something else has woken it.
            now.waiting[at].1.clone_from(waker);
            return false;
        }
        // Nobody waits if there is room.
        if now.running < now.limit {
            now.running += 1;
            return true;
        }
        now.waiting.push_back((self.n, waker.clone()));
        false
    }
}

impl Drop for Seat {
    fn drop(&mut self) {
        self.cpus.change(|now| {
            now.waiting.retain(|(n, _)| *n != self.n);
            if now.called.remove(&self.n) {
                now.running -= 1;
            }
        });
    }
}

/// Also if there is a panic.
struct Turn<'a>(&'a Cpus);

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        self.0.change(|now| now.running -= 1);
    }
}

impl<F: Future> Future for Sharing<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        if !self.place.enter(cx.waker()) {
            self.bell.waits_for_a_cpu();
            return Poll::Pending;
        }
        let cpus = self.place.cpus.clone();
        let _turn = Turn(&cpus);
        let waker = self.bell.starts(cx.waker());
        let result = self.work.as_mut().poll(&mut Context::from_waker(&waker));
        if result.is_pending() {
            self.bell.pauses();
        }
        result
    }
}

impl Drop for Background {
    fn drop(&mut self) {
        // A runtime must not be dropped the normal way inside of another one.
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Only so many work at the same time, also if that changes. Everybody gets on, whatever they wait for, and also if
    /// others give up while they wait, or panic.
    #[test]
    #[expect(clippy::disallowed_methods, reason = "this is about threads")]
    fn cpus_come_and_go() {
        use std::sync::atomic::AtomicUsize;
        let work = World::real().threads("test", 8).unwrap();
        let cpus = Cpus::new(8);
        let (now, most) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let counts: Vec<_> = (0..12).map(|_| Arc::new(AtomicUsize::new(0))).collect();
        let busy = {
            let (now, most) = (now.clone(), most.clone());
            move || {
                most.fetch_max(now.fetch_add(1, Relaxed) + 1, Relaxed);
                std::thread::sleep(Duration::from_micros(200));
                now.fetch_sub(1, Relaxed);
            }
        };
        for (i, count) in counts.iter().cloned().enumerate() {
            let busy = busy.clone();
            work.handle.spawn(cpus.share(
                async move {
                    loop {
                        busy();
                        count.fetch_add(1, Relaxed);
                        match i % 3 {
                            0 => tokio::time::sleep(Duration::from_micros(100)).await,
                            // Tokio has a list for these in each thread.
                            _ => tokio::task::yield_now().await,
                        }
                    }
                },
                Default::default(),
            ));
        }
        let others = {
            let (cpus, busy) = (cpus.clone(), busy.clone());
            work.handle.spawn(async move {
                for i in 0..u64::MAX {
                    let busy = busy.clone();
                    let other = tokio::spawn(cpus.share(
                        async move {
                            busy();
                            tokio::task::yield_now().await;
                            assert!(i % 50 != 0, "a mistake of the user");
                        },
                        Default::default(),
                    ));
                    tokio::time::sleep(Duration::from_micros(i % 7 * 100)).await;
                    other.abort();
                }
            })
        };
        for n in [3, 1, 2, 8, 1, 3, 1, 5, 100] {
            cpus.limit(n);
            // Whoever has a turn ends it first.
            std::thread::sleep(Duration::from_millis(50));
            most.store(0, Relaxed);
            let before: Vec<_> = counts.iter().map(|c| c.load(Relaxed)).collect();
            std::thread::sleep(Duration::from_millis(200));
            assert!(most.load(Relaxed) <= n.min(8), "too many for {n}");
            let left = (0..12).filter(|i| counts[*i].load(Relaxed) == before[*i]);
            assert_eq!(left.count(), 0, "left behind with {n}");
        }
        others.abort();
    }
}
