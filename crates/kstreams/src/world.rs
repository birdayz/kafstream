//! Everything that comes from outside of the process, so that a simulation can replace it (V-10 in
//! `docs/spec/12-correctness.md`). Object storage is separate, as it is replaceable anyway.

use std::sync::Arc;
#[cfg(feature = "simulation")]
use std::sync::atomic::AtomicI64;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;

use chrono::Utc;
use kafka_client::network::{Network, Tcp};
use slatedb_common::clock::{DefaultSystemClock, SystemClock};
use tokio::runtime::{Handle, Runtime};

use crate::Result;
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
}

impl Default for Files {
    fn default() -> Self {
        Files {
            // Each task has buffers of this size, so the defaults of SlateDB would add up.
            bytes: 16 << 20,
            compact_every: Duration::from_secs(5),
            delete_every: Duration::from_secs(600),
            keep: Duration::from_secs(300),
        }
    }
}

/// Bugs that the simulation has to find (V-20).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Bug {
    /// A new owner takes the producer before it opens the database.
    ProducerFirst,
    /// The transaction is committed before the changes are durable.
    CommitBeforeStage,
    /// Input of transactions that were aborted is processed too.
    ReadUncommitted,
    /// Entries are dropped from memory although the database does not have them yet.
    EvictEarly,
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

/// A small runtime next to the one that does the processing.
pub(crate) struct Background {
    pub handle: Handle,
    runtime: Option<Runtime>,
}

/// Stops some of the threads of a runtime, so that not more of them run than there are CPUs (E-12). A thread that sleeps in a
/// task cannot do anything else, and costs nothing.
pub(crate) struct Threads {
    handle: Handle,
    all: usize,
    stopped: Arc<(parking_lot::Mutex<usize>, parking_lot::Condvar)>,
    /// How many of them have been told to sleep.
    sleeping: usize,
}

impl Threads {
    pub fn new(handle: Handle, all: usize) -> Self {
        Threads {
            handle,
            all,
            stopped: Arc::default(),
            sleeping: 0,
        }
    }

    /// Returns how many run from now on, if that is another number than before.
    pub fn run(&mut self, threads: usize) -> Option<usize> {
        let wanted = self.all - threads.clamp(1, self.all);
        if wanted == self.sleeping {
            return None;
        }
        *self.stopped.0.lock() = wanted;
        self.stopped.1.notify_all();
        for n in self.sleeping..wanted {
            let stopped = self.stopped.clone();
            self.handle.spawn(async move {
                // One task of a thread cannot be taken over by others: the one that it would run next. This takes its place,
                // so that nobody is left behind here.
                tokio::spawn(async {});
                let mut wanted = stopped.0.lock();
                while *wanted > n {
                    stopped.1.wait(&mut wanted);
                }
            });
        }
        self.sleeping = wanted;
        Some(self.all - wanted)
    }
}

impl Drop for Threads {
    fn drop(&mut self) {
        // Otherwise the runtime could not end.
        *self.stopped.0.lock() = 0;
        self.stopped.1.notify_all();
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

    /// Only so many threads work at the same time, also if that changes, and no task is left behind.
    #[test]
    #[expect(clippy::disallowed_methods, reason = "this is about threads")]
    fn threads_come_and_go() {
        use std::sync::atomic::AtomicUsize;
        let work = World::real().threads("test", 8).unwrap();
        let mut threads = Threads::new(work.handle.clone(), 8);
        for n in [3, 1, 8, 2, 100, 1, 5] {
            threads.run(n);
            // Whoever has something to do ends that first.
            std::thread::sleep(Duration::from_millis(50));
            let (now, most) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
            let (tx, rx) = std::sync::mpsc::channel();
            for _ in 0..40 {
                let (now, most, tx) = (now.clone(), most.clone(), tx.clone());
                work.handle.spawn(async move {
                    for _ in 0..5 {
                        most.fetch_max(now.fetch_add(1, Relaxed) + 1, Relaxed);
                        std::thread::sleep(Duration::from_millis(1));
                        now.fetch_sub(1, Relaxed);
                        // Wakes up on whatever thread is free.
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                    tx.send(()).unwrap();
                });
            }
            for _ in 0..40 {
                rx.recv_timeout(Duration::from_secs(20)).unwrap();
            }
            assert_eq!(most.load(Relaxed), n.min(8));
        }
    }
}
