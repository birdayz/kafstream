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

use crate::machine::{self, Container, CpuUse, Machine, Room};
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
    /// A replaced owner extends its right to send without asking the coordinator.
    LocalRenewal,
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

/// For simulations without a machine of their own.
struct Fixed(u64);

const SIMULATED_CPUS: usize = 4;

impl Machine for Fixed {
    fn memory(&self, held: u64) -> Room {
        Room {
            limit: self.0,
            used: held,
        }
    }

    fn cpu_use(&self) -> Option<CpuUse> {
        // Simulated time stands still while code runs.
        Some(CpuUse {
            used: 0.0,
            throttled: 0.0,
            limit: SIMULATED_CPUS as f64,
        })
    }
}

impl World {
    /// Resolve the defaults here, not in `Config::new`: only now do we know which machine it is.
    pub(crate) fn resources(
        &self,
        memory: Option<u64>,
        threads: usize,
    ) -> (Arc<dyn Machine>, usize) {
        let simulated = self.seeds.is_some();
        let machine: Arc<dyn Machine> = match &self.machine {
            Some(machine) => machine.clone(),
            None if simulated => Arc::new(Fixed(memory.unwrap_or(2 << 30))),
            None => Arc::new(Container::new(memory)),
        };
        let workers = match threads {
            0 if simulated => SIMULATED_CPUS,
            0 => machine::all_cpus(),
            n => n,
        };
        (machine, workers)
    }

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
}

#[cfg(all(test, feature = "simulation"))]
mod tests {
    use super::*;

    #[test]
    fn a_simulation_never_asks_the_real_machine() {
        let world = World::simulated(Arc::new(Tcp), Arc::new(DefaultSystemClock::new()), 1);
        let config = crate::Config::new("unused", "unused");
        let (machine, workers) = world.resources(config.memory, config.threads);
        assert_eq!(config.threads, 0);
        assert_eq!(workers, 4);
        assert_eq!(
            machine.memory(123),
            Room {
                limit: 2 << 30,
                used: 123
            }
        );
        let (machine, workers) = world.resources(Some(1024), 7);
        assert_eq!(workers, 7);
        assert_eq!(
            machine.memory(456),
            Room {
                limit: 1024,
                used: 456
            }
        );
    }
}
