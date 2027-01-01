//! One run: an application, its instances, input and faults, all from one seed.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::io::Write;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use kafstream::runtime::{Bug, Files, Machine, World, partition_for};
use kafstream::{
    App, Assignment, Assignor, Codec, Compression, Config, Guarantee, SchemaRegistry, TaskAssignor,
    TaskId,
};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::app::{Destination, INPUTS, Sent, Shape};
use crate::clock::Clocks;
use crate::host::Health;
use crate::iceberg::{ENDPOINTS, Lake};
use crate::joins;
use crate::kafka::BROKERS;
use crate::network::Wire;
use crate::objects::{Objects, Storage};
use crate::outside::Outside;
use crate::registry::{Link, Registry};
use crate::sales::{self, Writers};
use crate::sink::{LooseSink, SimSink, Sinks};
use crate::{Cluster, Host, Sim};
pub use kafstream_iceberg::simulation::Bug as IcebergBug;

/// All input has to be processed so long after the faults have ended.
const PATIENCE: Duration = Duration::from_secs(1800);

pub const BUGS: [Bug; 26] = [
    Bug::OutOfTurn,
    Bug::SameKey,
    Bug::MissingAtOnce,
    Bug::AwayIsMissing,
    Bug::KeepSchemaId,
    Bug::ForgetRepair,
    Bug::ForgetUnsent,
    Bug::KeepOld,
    Bug::ForgetPairs,
    Bug::CloseLate,
    Bug::IgnoreGates,
    Bug::DeleteEarly,
    Bug::ForgetIdleTick,
    Bug::OpenCalls,
    Bug::EndFirst,
    Bug::OwnClock,
    Bug::ForgetPlaces,
    Bug::DeleteNamed,
    Bug::CommitBeforeStage,
    Bug::ReadUncommitted,
    Bug::EvictEarly,
    Bug::LoadOver,
    Bug::DropWhileLoading,
    Bug::WaitForMemory,
    Bug::IgnoreMissing,
    Bug::SinkBeforeCommit,
];

#[derive(Debug, Clone, Default)]
pub struct Options {
    pub bug: Option<Bug>,
    pub without_faults: bool,
    pub iceberg: bool,
    pub iceberg_bug: Option<IcebergBug>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Report {
    /// Number of steps, and their hash.
    pub trace: (u64, u64),
    pub simulated: Duration,
    pub records: usize,
    pub shape: String,
}

thread_local! {
    static PANICS: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
}

/// Panics become errors of a task, and it would start again as if nothing had happened.
pub fn catch_panics() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        let before = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            PANICS.with_borrow_mut(|p| p.push(info.to_string()));
            before(info);
        }));
    });
}

/// If a loop does not wait for anything, simulated time stands still and the run never ends. Then nobody would see why.
struct Watchdog(std::sync::mpsc::Sender<()>);

impl Watchdog {
    fn new(seed: u64) -> Self {
        /// Most runs take some seconds. With a planted bug that stops everything, it can be some minutes on a busy machine.
        const SECONDS: u32 = 1200;
        let (done, wait) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            // One by one: if somebody stops the process for an hour, that is not our time.
            for _ in 0..SECONDS {
                match wait.recv_timeout(Duration::from_secs(1)) {
                    Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
                    _ => return,
                }
            }
            // Not with `eprintln`: a test would keep that for itself.
            let _ = writeln!(
                std::io::stderr(),
                "seed {seed}: has not ended after {SECONDS} s. Does something loop without waiting?"
            );
            std::process::exit(3);
        });
        Watchdog(done)
    }
}

impl Drop for Watchdog {
    fn drop(&mut self) {
        let _ = self.0.send(());
    }
}

pub fn run(seed: u64, options: &Options) -> Result<Report> {
    let _watchdog = Watchdog::new(seed);
    catch_panics();
    PANICS.with_borrow_mut(Vec::clear);
    // Some libraries use the generator of the thread.
    fastrand::seed(seed);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .rng_seed(tokio::runtime::RngSeed::from_bytes(&seed.to_be_bytes()))
        .build()?;
    let result = runtime.block_on(async {
        // It is a failure anyway, and the rest can take minutes.
        let panicked = async {
            while PANICS.with_borrow(Vec::is_empty) {
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        };
        tokio::select! {
            biased;
            result = simulate(seed, options) => result,
            () = panicked => bail!("ended early"),
        }
    });
    runtime.shutdown_background();
    let panics = PANICS.with_borrow_mut(std::mem::take);
    ensure!(panics.is_empty(), "something has panicked: {}", panics[0]);
    result
}

/// The highest time reached at each processed position, including work lost in a crash. We can only
/// check this after the run: some of the transactions in the log have not decided yet.
#[derive(Default)]
struct Monitor {
    times: Mutex<BTreeMap<(String, i32), BTreeMap<i64, i64>>>,
}

impl Monitor {
    fn note(&self, topic: &str, p: i32, pos: i64, time: i64) {
        let mut times = self.times.lock().unwrap();
        let high = times
            .entry((topic.to_string(), p))
            .or_default()
            .entry(pos)
            .or_default();
        *high = (*high).max(time);
    }

    fn check(&self, cluster: &Cluster, shape: &Shape) -> Result<()> {
        let times = self.times.lock().unwrap();
        for topic in shape.sources() {
            for p in 0..cluster.partitions(&topic) {
                let at = times
                    .get(&(topic.clone(), p))
                    .context("no time observations")?;
                let mut high = 0;
                let mut observations = at.iter().peekable();
                // Input timestamps increase per partition. The repartition topic preserves them,
                // but the writers can interleave them in any order. No record should be late.
                for (offset, timestamp) in
                    cluster.records(&topic, p, |r| (r.offset, r.timestamp))?
                {
                    while let Some((_, time)) = observations.next_if(|(pos, _)| **pos <= offset) {
                        high = high.max(*time);
                    }
                    ensure!(
                        high <= timestamp,
                        "{topic}/{p}: advancing to {high} made a record late at offset {offset}, timestamp {timestamp}"
                    );
                }
            }
        }
        Ok(())
    }
}

pub(crate) fn time_went_back(old: &str, new: &str) -> bool {
    let source = |meta: &str| {
        meta.split_once(' ')
            .unwrap()
            .0
            .split(':')
            .nth(3)
            .unwrap()
            .parse::<i64>()
            .unwrap()
    };
    committed_time(new) < committed_time(old)
        || source(new) < source(old)
        || sent_time(new) < sent_time(old)
}

/// What readers of the output may use.
pub(crate) fn sent_time(meta: &str) -> i64 {
    let numbers = meta.split_once(' ').unwrap().0;
    numbers.split(':').nth(4).unwrap().parse().unwrap()
}

pub(crate) fn committed_time(meta: &str) -> i64 {
    meta.strip_prefix("t2:")
        .or_else(|| meta.strip_prefix("t3:"))
        .unwrap()
        .split(':')
        .nth(1)
        .unwrap()
        .parse()
        .unwrap()
}

struct Runner {
    sim: Arc<Sim>,
    cluster: Arc<Cluster>,
    objects: Arc<Objects>,
    shape: Shape,
    sinks: Arc<Sinks>,
    lake: Option<Arc<Lake>>,
    /// If there is a schema registry.
    writers: Option<Arc<Writers>>,
    times: Arc<Monitor>,
    end_of_time: Arc<AtomicI64>,
    config: Config,
    bug: Option<Bug>,
    /// What the functions of the user take for a record.
    slow: Duration,
    /// Output that is sent before the next checkpoint.
    batch_bytes: usize,
    /// How often tables are written.
    table_interval: Duration,
    /// How many windows are closed at once.
    round: usize,
    files: Files,
    scan_pause: Duration,
    /// Some of the input has values that nobody can read, or impossible times.
    strange: bool,
    /// How far the clocks of the hosts can be from the real time, in milliseconds.
    skew: i64,
    /// For new slots.
    slots: AtomicUsize,
}

/// The memory of a host: how much there is, and what is used by others than the stores. Both change at any time.
struct Room {
    sim: Arc<Sim>,
    now: Mutex<RoomNow>,
}

struct RoomNow {
    limit: u64,
    rest: u64,
    /// Memory that was given back is still counted for a while.
    late: Vec<(Instant, u64)>,
    lag: Duration,
}

impl Room {
    fn new(sim: Arc<Sim>) -> Self {
        let now = Mutex::new(RoomNow {
            limit: 0,
            rest: 0,
            late: Vec::new(),
            lag: Duration::ZERO,
        });
        let room = Room { sim, now };
        room.change();
        room
    }

    /// There can be too little for any state, too.
    fn change(&self) -> (u64, u64) {
        let mut dice = self.sim.dice();
        let limit = match dice.u8(..4) {
            0 => dice.u64(1..4_000),
            1 => 1 << 40,
            _ => dice.u64(4_000..40_000),
        };
        let rest = match dice.u8(..4) {
            0 => dice.u64(..limit * 2),
            _ => dice.u64(..limit.min(20_000) / 3 + 1),
        };
        let mut now = self.now.lock().unwrap();
        (now.limit, now.rest) = (limit, rest);
        now.lag = Duration::from_millis([0, 0, 1000, 20_000][dice.usize(..4)]);
        (limit, rest)
    }

    fn calm(&self, plenty: bool) {
        let mut now = self.now.lock().unwrap();
        if plenty {
            now.limit = 1 << 40;
        }
    }
}

impl Machine for Room {
    fn memory(&self, held: u64) -> kafstream::runtime::Room {
        let mut now = self.now.lock().unwrap();
        let (at, lag) = (Instant::now(), now.lag);
        now.late.push((at, held));
        now.late.retain(|(then, _)| at - *then <= lag);
        let held = now.late.iter().map(|(_, h)| *h).max().unwrap_or(held);
        kafstream::runtime::Room {
            limit: now.limit,
            used: now.rest + held,
        }
    }
}

struct Instance {
    room: Arc<Room>,
    /// Stays the same when it is started again, like its instance ID.
    slot: usize,
    /// There is another one in its place. If it ends, nobody starts it again.
    replaced: Arc<AtomicBool>,
    host: Arc<Host>,
    /// How far the clock is ahead, in milliseconds. It can be set at any time.
    ahead: Arc<AtomicI64>,
    stop: watch::Sender<bool>,
    run: JoinHandle<()>,
}

impl Runner {
    fn start(&self, slot: usize) -> Instance {
        let (n, seed) = {
            let mut dice = self.sim.dice();
            (dice.u32(..), dice.u64(..))
        };
        let host = Arc::new(Host::new(format!("host-{slot}-{:04x}", n & 0xffff)));
        let ahead = self.sim.dice().i64(-self.skew..=self.skew);
        let skew = self.skew;
        let wall = Arc::new(AtomicI64::new(ahead));
        let wire = Wire {
            sim: self.sim.clone(),
            host: host.clone(),
            cluster: self.cluster.clone(),
        };
        let times = self.times.clone();
        let cluster = self.cluster.clone();
        let sim = self.sim.clone();
        // Records from the future take the time up to the clock, and not further.
        let delay = match self.strange {
            true => 0,
            false => self.config.idle_after.unwrap().as_millis() as i64,
        };
        let world = World::simulated(Arc::new(wire), self.sim.clock_that_is(ahead), seed)
            .with_time_observer(Arc::new(move |t, p, pos, time| {
                // Also check empty partitions, where there is no next record to compare with.
                let outside = [sales::TOPIC]
                    .into_iter()
                    .chain(INPUTS)
                    .chain(joins::TOPICS);
                let writer = if t == sales::MOVED {
                    sales::TOPIC
                } else {
                    INPUTS[0]
                };
                let upper = if outside.into_iter().any(|o| o == t) {
                    sim.now_ms() + skew - delay
                } else {
                    (0..cluster.partitions(writer))
                        .map(|w| {
                            cluster
                                .progress("app", writer, w)
                                .0
                                .map_or(0, |(_, meta)| sent_time(&meta))
                        })
                        .min()
                        .unwrap()
                };
                if time > upper {
                    sim.fail(format!("{t}/{p}: time {time} ahead of {upper}"));
                }
                times.note(t, p, pos, time);
            }))
            .with_wall({
                let (sim, wall) = (self.sim.clone(), wall.clone());
                Arc::new(move || sim.now_ms() + wall.load(Relaxed))
            })
            .with_end_of_time(self.end_of_time.clone())
            .with_bug(self.bug)
            .with_slow(self.slow)
            .with_batch_bytes(self.batch_bytes)
            .with_round(self.round)
            .with_table_interval(self.table_interval)
            .with_files(self.files.clone())
            .with_scan_pause(self.scan_pause);
        let world = if self.shape.period.is_some() {
            let cluster = self.cluster.clone();
            world.with_checkpoint_observer(Arc::new(move |producer, partition, source, times| {
                if INPUTS.contains(&source) {
                    // The others do not get to the step with the ticks.
                    let key = |(key, value): (_, Option<Vec<u8>>)| {
                        value.filter(|v| is_number(v)).map(|_| key)
                    };
                    let times = times.into_iter();
                    let times = times.map(|(time, r)| (time, r.and_then(key))).collect();
                    crate::ticks::histories(&cluster).stage(producer, partition, times);
                }
            }))
        } else {
            world
        };
        let room = Arc::new(Room::new(self.sim.clone()));
        let mut world = world;
        world.machine = Some(room.clone());
        let storage = Storage {
            sim: self.sim.clone(),
            host: host.clone(),
            shared: self.objects.clone(),
        };
        let mut config = self.config.clone();
        // Others can have another one, and so could this one before.
        config.compression = {
            let mut dice = self.sim.dice();
            let mut codec = || [Codec::None, Codec::Lz4, Codec::Zstd][dice.usize(..3)];
            Compression {
                state: codec(),
                wal: codec(),
            }
        };
        config.schema_registry =
            self.writers
                .as_ref()
                .zip(self.shape.sales.as_ref())
                .map(|(w, sales)| {
                    let (registry, host) = (w.registry.clone(), host.clone());
                    let of = SchemaRegistry::new("http://registry").schema_id(sales.place());
                    let of = of.transport(Arc::new(Link { registry, host }));
                    of.context(if sales.context { "staging" } else { "" })
                });
        if config.instance_id.is_some() {
            config.instance_id = Some(format!("instance-{slot}"));
        }
        let (stop, mut stopped) = watch::channel(false);
        let replaced = Arc::new(AtomicBool::new(false));
        let gone = replaced.clone();
        let (sim, name, shape) = (self.sim.clone(), host.name.clone(), self.shape.clone());
        self.sim.log(format_args!(
            "{name}: starts, with a clock that is {ahead} ms ahead"
        ));
        let (sinks, cluster, for_sink) = (self.sinks.clone(), self.cluster.clone(), host.clone());
        let lake = self.lake.clone();
        let run = tokio::spawn(async move {
            while !*stopped.borrow() && !gone.load(Relaxed) {
                let app = App::new(
                    shape.topology_with_sinks(Some(&sim), |name, table| {
                        if shape.is_loose(name) {
                            return Some(Destination::Loose(LooseSink(SimSink {
                                host: for_sink.clone(),
                                sim: sim.clone(),
                                cluster: cluster.clone(),
                                sinks: sinks.clone(),
                                name: name.into(),
                                table,
                            })));
                        }
                        if let Some(lake) = &lake {
                            return Some(Destination::Iceberg(Box::new(lake.sink(
                                for_sink.clone(),
                                name,
                                table,
                            ))));
                        }
                        Some(Destination::Sim(SimSink {
                            host: for_sink.clone(),
                            sim: sim.clone(),
                            cluster: cluster.clone(),
                            sinks: sinks.clone(),
                            name: name.into(),
                            table,
                        }))
                    }),
                    config.clone(),
                )
                .world(world.clone())
                .object_store(Arc::new(storage.clone()));
                let mut until = stopped.clone();
                let stop = async move { drop(until.wait_for(|s| *s).await) };
                match app.run_until(stop).await {
                    Ok(()) => sim.log(format_args!("{name}: has stopped")),
                    Err(e) => sim.log(format_args!("{name}: ends with {e:#}")),
                }
                // Like a service manager.
                let _ =
                    tokio::time::timeout(Duration::from_secs(1), stopped.wait_for(|s| *s)).await;
            }
        });
        Instance {
            room,
            slot,
            replaced,
            host,
            ahead: wall,
            stop,
            run,
        }
    }

    /// Something happens to one of the instances, or to Kafka.
    async fn fault(&self, instances: &mut Vec<Instance>) -> Result<()> {
        if let Some(writers) = &self.writers
            && self.sim.dice().u8(..5) == 0
        {
            // Often shorter than the client tries, and sometimes longer.
            let seconds = self.sim.dice().f64() * 45.0;
            writers.registry.go_away(Duration::from_secs_f64(seconds));
            return Ok(());
        }
        if self.skew > 0 && self.sim.dice().u8(..5) == 0 {
            let (i, ahead) = {
                let mut dice = self.sim.dice();
                let ahead = dice.i64(-self.skew..=self.skew);
                (dice.usize(..instances.len()), ahead)
            };
            let name = &instances[i].host.name;
            self.sim.log(format_args!(
                "{name}: the clock is set, to {ahead} ms ahead"
            ));
            instances[i].ahead.store(ahead, Relaxed);
            return Ok(());
        }
        if self.sim.dice().u8(..5) == 0 {
            let i = self.sim.dice().usize(..instances.len());
            let (limit, rest) = instances[i].room.change();
            let name = &instances[i].host.name;
            self.sim.log(format_args!(
                "{name}: has {limit} bytes of memory now, and others need {rest}"
            ));
            return Ok(());
        }
        let (what, i, seconds, broker) = {
            let mut dice = self.sim.dice();
            let broker = dice.i32(0..BROKERS);
            (
                dice.u8(..if self.lake.is_some() { 15 } else { 12 }),
                dice.usize(..instances.len()),
                dice.f64(),
                broker,
            )
        };
        let host = instances[i].host.clone();
        let name = &host.name;
        match what {
            0..=3 => {
                let health = if what < 2 {
                    Health::Killed
                } else {
                    Health::PoweredOff
                };
                self.sim.log(format_args!("{name}: {health:?}"));
                host.set(health);
                instances[i].run.abort();
                let slot = instances[i].slot;
                tokio::time::sleep(Duration::from_secs_f64(seconds * 3.0)).await;
                instances[i] = self.start(slot);
            }
            4..=5 => {
                let pause = Duration::from_secs_f64(seconds * seconds * 30.0);
                self.sim.log(format_args!("{name}: hangs for {pause:?}"));
                host.set(Health::Hanging);
                let sim = self.sim.clone();
                tokio::spawn(async move {
                    tokio::time::sleep(pause).await;
                    if host.health() == Health::Hanging {
                        host.set(Health::Up);
                        sim.log(format_args!("{}: goes on", host.name));
                    }
                });
            }
            6 => {
                let endpoint = if self.lake.is_some() {
                    self.sim.dice().i32(0..ENDPOINTS)
                } else {
                    broker
                };
                self.sim
                    .log(format_args!("{name}: cannot reach {endpoint}"));
                host.cut(endpoint);
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_secs_f64(seconds * 20.0)).await;
                    host.mend();
                });
            }
            7 => {
                self.sim.log(format_args!("{name}: is asked to stop"));
                let _ = instances[i].stop.send(true);
                let slot = instances[i].slot;
                if seconds < 0.5 {
                    let _ =
                        tokio::time::timeout(Duration::from_secs(5), &mut instances[i].run).await;
                }
                // The old one may still be there.
                instances[i] = self.start(slot);
            }
            8 if seconds < 0.5 => self.cluster.move_leaders(),
            8 => {
                self.sim.log(format_args!("the brokers restart one by one"));
                let cluster = self.cluster.clone();
                tokio::spawn(async move {
                    for broker in 0..BROKERS {
                        cluster.stop_broker(broker);
                        tokio::time::sleep(Duration::from_secs_f64(seconds)).await;
                        cluster.start_brokers();
                        tokio::time::sleep(Duration::from_secs_f64(seconds)).await;
                    }
                });
            }
            9 => {
                self.cluster.stop_broker(broker);
                let cluster = self.cluster.clone();
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_secs_f64(seconds * 5.0)).await;
                    cluster.start_brokers();
                });
            }
            10 => {
                // Somebody thinks that it is gone, but it wakes up again.
                let pause = Duration::from_secs_f64(seconds * 30.0);
                self.sim
                    .log(format_args!("{name}: is replaced, and hangs for {pause:?}"));
                host.set(Health::Hanging);
                instances[i].replaced.store(true, Relaxed);
                instances[i] = self.start(instances[i].slot);
                let sim = self.sim.clone();
                tokio::spawn(async move {
                    tokio::time::sleep(pause).await;
                    host.set(Health::Up);
                    sim.log(format_args!("{}: goes on", host.name));
                });
            }
            12..=14 => {
                let lake = self.lake.as_ref().expect("Iceberg faults");
                let names: Vec<_> = self
                    .shape
                    .external_outputs()
                    .filter(|(_, table)| what != 14 || *table)
                    .collect();
                if !names.is_empty() {
                    let i = self.sim.dice().usize(..names.len());
                    let name = &names[i].0;
                    if what == 14 {
                        lake.lose(name);
                    } else {
                        lake.external(name, what == 12).await?;
                    }
                }
            }
            _ if instances.len() < 4 => {
                let slot = self.slots.fetch_add(1, Relaxed);
                instances.push(self.start(slot));
            }
            _ => {
                let gone = instances.remove(i);
                self.sim.log(format_args!("{name}: leaves for good"));
                let _ = gone.stop.send(true);
            }
        }
        if let Some(lake) = &self.lake {
            lake.check().await?;
        }
        Ok(())
    }

    /// The highest time that a task has committed.
    fn latest_time(&self) -> i64 {
        let of = |topic: &String| {
            let parts = 0..self.cluster.partitions(topic);
            let all = parts.filter_map(|p| self.cluster.progress("app", topic, p).0);
            all.map(|(_, meta)| committed_time(&meta)).max()
        };
        self.shape
            .sources()
            .iter()
            .filter_map(of)
            .max()
            .unwrap_or(0)
    }

    /// Records that are committed in the input of a task, but not processed.
    fn unprocessed(&self, target: i64) -> Result<Vec<String>> {
        let mut all = Vec::new();
        for topic in self.shape.sources() {
            for p in 0..self.cluster.partitions(&topic) {
                let (committed, end) = self.cluster.progress("app", &topic, p);
                let Some((at, meta)) = committed else {
                    all.push(format!("{topic}/{p}: no commit"));
                    continue;
                };
                let time = committed_time(&meta);
                if time < target {
                    all.push(format!("{topic}/{p}: time {time} < {target}"));
                }
                let left = self.cluster.read(&topic, p)?;
                let left = left.iter().filter(|r| r.offset >= at).count();
                if left > 0 {
                    all.push(format!("{topic}/{p}: {left} records from {at} to {end}"));
                }
            }
        }
        if !self.cluster.is_settled() {
            all.push("open transactions".into());
        }
        Ok(all)
    }
}

/// The time of a record, and if its value is not a number, whether there is one at all.
fn strange_input(sim: &Sim, now: i64, needs_time: bool) -> (i64, Option<bool>) {
    let mut dice = sim.dice();
    let time = match dice.u8(..40) {
        0 => now - dice.i64(0..60_000),
        1 => now + dice.i64(3_600_000..7_200_000),
        // IDs from 1970 are forgotten right away, and the reference does not know that.
        _ if needs_time => now,
        // Without a time.
        2 => -1,
        3 => 0,
        // Of somebody who counts microseconds or nanoseconds.
        4 => now * 1000,
        5 => now * 1_000_000,
        6 => i64::MAX,
        _ => now,
    };
    let broken = match dice.u8(..20) {
        0 => Some(true),
        1 => Some(false),
        _ => None,
    };
    (time, broken)
}

/// Otherwise the record is a dead letter of all steps that need the time (T-15).
fn is_possible(time: i64) -> bool {
    time < 253_402_300_800_000
}

/// For steps that need the time.
pub(crate) fn is_usable(r: &kafstream::runtime::RawRecord<'_>) -> bool {
    is_readable(r) && is_possible(r.timestamp)
}

/// Whoever reads the input has to be able to use it.
pub(crate) fn is_readable(r: &kafstream::runtime::RawRecord<'_>) -> bool {
    r.value.is_some_and(is_number)
}

fn is_number(value: &[u8]) -> bool {
    value.len() == 8
}

/// Records that nobody can read are dead letters, and those without a value are not.
fn check_unreadable(cluster: &Cluster, shape: &Shape) -> Result<()> {
    let mut want = Vec::new();
    for topic in &INPUTS[..shape.inputs] {
        for p in 0..cluster.partitions(topic) {
            let all = cluster.records(topic, p, |r| {
                let broken = r.value.is_some() && !is_readable(&r);
                broken.then(|| (topic.to_string(), p, r.offset))
            })?;
            want.extend(all.into_iter().flatten());
        }
    }
    let mut got = Vec::new();
    for p in 0..cluster.partitions("dead") {
        let all = cluster.records("dead", p, |r| {
            let headers: kafstream::Headers = r.headers.into();
            let text = |name| headers.text(name).unwrap_or_default().to_string();
            let topic = text("kstreams.topic");
            let broken = INPUTS.contains(&&topic[..]) && !is_readable(&r);
            let place = |name| text(name).parse().unwrap_or(-1);
            broken.then(|| {
                (
                    topic,
                    place("kstreams.partition") as i32,
                    place("kstreams.offset"),
                )
            })
        })?;
        got.extend(all.into_iter().flatten());
    }
    got.sort();
    if shape.guarantee == Guarantee::AtLeastOnce {
        // The source topic, partition and offset uniquely identify a record.
        got.dedup();
    }
    want.sort();
    ensure!(got == want, "dead letters for {got:?}, not for {want:?}");
    Ok(())
}

/// Application-defined round robin, starting at an offset in member ID order.
#[derive(Debug)]
struct RoundRobin(usize);

impl TaskAssignor for RoundRobin {
    fn id(&self) -> String {
        format!("round-robin-v1-{}", self.0)
    }

    fn assign(&self, tasks: &[TaskId], members: &Assignment) -> Result<Assignment> {
        let mut plan: Assignment = members.keys().map(|id| (id.clone(), Vec::new())).collect();
        let mut owners: Vec<_> = plan.values_mut().collect();
        for (i, task) in tasks.iter().enumerate() {
            owners[(self.0 + i) % members.len()].push(task.clone());
        }
        Ok(plan)
    }
}

async fn simulate(seed: u64, options: &Options) -> Result<Report> {
    let sim = Sim::new(seed);
    if options.without_faults {
        sim.calm();
    }
    let cluster = crate::cluster(sim.clone());
    let v2 = sim.dice().bool();
    cluster.set_transaction_v2(v2);
    cluster.set_min_session_timeout(Duration::from_secs(2));
    let mut shape = Shape::random(&mut sim.dice());
    if sim.dice().u8(..4) == 0 {
        shape.at_least_once();
    }
    let (partitions, records, seconds, instances, config) = {
        let mut dice = sim.dice();
        let mut config = Config::new(Cluster::address(), "unused");
        config.guarantee = shape.guarantee;
        config.assignor = match dice.u8(0..3) {
            0 if shape.joins.is_none() => Assignor::Weighted {
                weights: [(INPUTS[0].into(), dice.u32(2..10))].into(),
            },
            1 => Assignor::Custom(Arc::new(RoundRobin(dice.usize(0..3)))),
            _ => Assignor::Sticky,
        };
        config.checkpoint_interval = Duration::from_millis(dice.u64(20..1500));
        config.idle_after = Some(Duration::from_secs(2));
        config.apply_every = dice.u64(1..6);
        config.parallel_loads = dice.usize(1..8);
        config.session_timeout = Duration::from_millis(dice.u64(2000..10_000));
        config.transaction_timeout = Duration::from_millis(dice.u64(3000..60_000));
        // Replaced for each instance.
        config.instance_id = dice.bool().then(String::new);
        (
            dice.i32(1..5),
            dice.usize(1..600),
            dice.f64() * 40.0 + 1.0,
            dice.usize(1..4),
            config,
        )
    };
    // Sometimes the functions of the user are slow, and a chunk takes longer than a transaction may.
    let slow = {
        let mut dice = sim.dice();
        let most = if dice.u8(..4) == 0 { 300 } else { 0 };
        Duration::from_millis(dice.u64(0..=most))
    };
    let about = format!(
        "{shape:?}, transaction v2: {v2}, {partitions} partitions, {records} records in {seconds:.0} s, {instances} instances, \
         checkpoints every {:?}, {slow:?} per record",
        config.checkpoint_interval
    );
    sim.log(format_args!("{about}"));
    for topic in &INPUTS[..shape.inputs] {
        cluster.create_topic(topic, partitions);
    }
    if shape.sales.is_some() {
        cluster.create_topic(sales::TOPIC, partitions);
    }
    if shape.joins.is_some() {
        for topic in joins::TOPICS {
            cluster.create_topic(topic, partitions);
        }
    }
    let round = sim.dice().usize(1..6);
    let table_interval = Duration::from_millis(sim.dice().u64(5..1000));
    let files = {
        let mut dice = sim.dice();
        Files {
            bytes: dice.usize(100..4000),
            compact_every: Duration::from_millis(dice.u64(100..5000)),
            delete_every: Duration::from_millis(dice.u64(1000..20_000)),
            keep: Duration::from_millis(dice.u64(5000..60_000)),
            // It is not less than the timeout of transactions allows.
            keep_wal: Duration::ZERO,
            flush_every: Duration::from_millis(dice.u64(500..60_000)),
        }
    };
    let scan_pause = {
        let mut dice = sim.dice();
        let most = [0, 0, 100, 1000][dice.usize(..4)];
        let pause = dice.u64(0..=most);
        // Otherwise there are thousands of runs without a drop just then.
        let is_slow = options.bug == Some(Bug::DropWhileLoading);
        Duration::from_millis(if is_slow { 1000 } else { pause })
    };
    let strange = sim.dice().u8(..4) == 0;
    let skew = {
        let mut dice = sim.dice();
        let most = [0, 0, 2000, 30_000][dice.usize(..4)];
        dice.i64(0..=most)
    };
    let runner = Runner {
        sim: sim.clone(),
        cluster: cluster.clone(),
        objects: Arc::default(),
        shape: shape.clone(),
        sinks: Arc::default(),
        lake: (options.iceberg || options.iceberg_bug.is_some())
            .then(|| Lake::new(sim.clone(), cluster.clone(), options.iceberg_bug)),
        writers: shape.sales.as_ref().map(|sales| {
            Arc::new(Writers::new(
                Registry::new(sim.clone(), sales.old),
                sales.clone(),
            ))
        }),
        times: Arc::default(),
        end_of_time: Arc::new(AtomicI64::new(i64::MAX)),
        config,
        bug: options.bug,
        slow,
        batch_bytes: sim.dice().usize(1..2000),
        round,
        table_interval,
        files,
        scan_pause,
        strange,
        skew,
        slots: AtomicUsize::new(instances),
    };

    let mut input = Vec::new();
    let write = async {
        let pause = Duration::from_secs_f64(seconds / records as f64);
        while input.len() < records {
            tokio::time::sleep(sim.delay(pause)).await;
            if let Some(writers) = &runner.writers
                && sim.dice().u8(..3) == 0
            {
                let delay = runner.config.idle_after.unwrap().as_millis() as i64;
                writers.write(&sim, &cluster, sim.now_ms() + skew - delay);
                continue;
            }
            let mut dice = sim.dice();
            let topic = dice.usize(..shape.inputs);
            let (key, value) = (format!("k{}", dice.u8(..12)), dice.u64(..10_000));
            // For joins, there are changes of tables in between.
            let table = shape.joins.is_some() && dice.u8(..3) == 0;
            let (table, delete) = (table.then(|| dice.usize(..2)), dice.u8(..3) == 0);
            drop(dice);
            let partition = partition_for(key.as_bytes(), partitions as usize) as i32;
            let bytes = value.to_be_bytes();
            // Exactly on the boundary of T-3: even one millisecond too far can make a record late. The fastest clock counts.
            let delay = runner.config.idle_after.unwrap().as_millis() as i64;
            let (topic_name, now) = (INPUTS[topic], sim.now_ms() + skew - delay);
            if let Some(table) = table {
                let value = (!delete).then_some(&bytes[..]);
                let topic = joins::TOPICS[table];
                cluster.append(topic, partition, now, Some(key.as_bytes()), value);
                continue;
            }
            let (now, broken) = match runner.strange {
                true => strange_input(&sim, now, shape.uses_time_for_ids()),
                false => (now, None),
            };
            let bytes = match broken {
                None => Some(&bytes[..]),
                Some(broken) => broken.then_some(&bytes[..3]),
            };
            cluster.append(topic_name, partition, now, Some(key.as_bytes()), bytes);
            if broken.is_none() {
                input.push(Sent {
                    topic,
                    key,
                    value,
                    possible: is_possible(now),
                });
            }
        }
    };
    let mut running: Vec<_> = (0..instances).map(|slot| runner.start(slot)).collect();
    let chaos = async {
        if options.without_faults {
            return std::future::pending::<Result<()>>().await;
        }
        loop {
            let pause = Duration::from_millis(sim.dice().u64(10..4000));
            tokio::time::sleep(pause).await;
            runner.fault(&mut running).await?;
        }
    };
    let mut outside = Outside::new(sim.clone(), cluster.clone(), runner.objects.clone());
    tokio::select! {
        () = write => {}
        fault = chaos => { fault?; }
        wrong = outside.watch() => return Err(wrong.context(about.clone())),
    }

    sim.log(format_args!("no more faults"));
    sim.calm();
    cluster.start_brokers();
    if let Some(writers) = &runner.writers {
        writers.registry.come_back();
    }
    // Even if there is never enough, everything has to be processed.
    let plenty = sim.dice().bool();
    if running.is_empty() {
        running.push(runner.start(0));
    }
    for i in &mut running {
        i.room.calm(plenty);
        i.host.mend();
        if *i.stop.borrow() {
            // The faults have ended before it was started again.
            *i = runner.start(i.slot);
        }
        match i.host.health() {
            Health::Up => {}
            Health::Hanging => i.host.set(Health::Up),
            Health::Killed | Health::PoweredOff => *i = runner.start(i.slot),
        }
    }
    let calm = Instant::now();
    // Until the windows are closed, for example.
    let mut target = sim.now_ms() + skew + shape.settled_after();
    // With ticks there is always something to do, and maybe never a moment without a transaction.
    let idle = runner.config.idle_after.unwrap_or_default().as_millis() as i64;
    let end = target + idle + shape.behind();
    runner.end_of_time.store(end, Relaxed);
    // Slow calls can still be open when the time gets to its end. What they change is written at the next time, so there has
    // to be one after everything is processed.
    // A record from the future has taken it as far as the clock, which can be later than all of this.
    let every = shape.longest_every();
    let mut once_more = (every > 0 || strange).then_some(every);
    loop {
        let left = runner.unprocessed(target)?;
        if left.is_empty() {
            let Some(every) = once_more.take() else {
                break;
            };
            target = target.max(runner.latest_time()) + every;
            runner
                .end_of_time
                .store(target + idle + shape.behind(), Relaxed);
            continue;
        }
        if calm.elapsed() > PATIENCE {
            // Then this is only what came of it.
            let failures = sim.failures();
            ensure!(failures.is_empty(), "{}; {about}", failures.join("; "));
            bail!("not done after {PATIENCE:?}: {}; {about}", left.join(", "));
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    // Compare while all transaction markers (including output) are visible.
    if let Some(period) = shape.period {
        crate::ticks::check(&cluster, period).with_context(|| about.clone())?;
    }
    // Windows are closed step by step.
    while let Err(e) = shape.check_branches(&cluster, target) {
        if calm.elapsed() > PATIENCE {
            return Err(e.context(about));
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    if let Some(writers) = &runner.writers {
        while let Err(e) = writers.check(&cluster) {
            if calm.elapsed() > PATIENCE {
                return Err(e.context(about));
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }
    // Nothing more may come.
    tokio::time::sleep(Duration::from_secs(3)).await;
    while let Err(e) = outside.look_at_all().await {
        if calm.elapsed() > PATIENCE {
            return Err(e.context(about));
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let failures = sim.failures();
    ensure!(failures.is_empty(), "{}; {about}", failures.join("; "));
    let read = |topic: &str| {
        let parts = 0..cluster.partitions(topic);
        let all: Result<Vec<_>> = parts
            .map(|p| match topic {
                "dead" => crate::windows::dead_but_not_late(&cluster, p),
                _ => cluster.read(topic, p),
            })
            .collect();
        Ok(all?.concat())
    };
    while let Err(e) = shape.check(&input, read) {
        // Only tables can still get something.
        if calm.elapsed() > PATIENCE {
            return Err(e.context(about));
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    loop {
        if let Some(lake) = &runner.lake {
            lake.check().await?;
            if lake.caught_up(shape.external_outputs().map(|(name, _)| name)) {
                lake.check_last().await?;
                break;
            }
            ensure!(
                calm.elapsed() <= PATIENCE,
                "Iceberg did not catch up after {PATIENCE:?}; {about}"
            );
            tokio::time::sleep(Duration::from_millis(500)).await;
            continue;
        }
        let check = shape.check(&input, |topic| match shape.external(topic) {
            Some(table) if shape.is_loose(topic) => runner.sinks.read_loose(topic, table),
            Some(false) => {
                for p in 0..cluster.partitions(topic) {
                    let got = runner.sinks.read(topic, Some(p));
                    let kafka = cluster.read(topic, p)?;
                    ensure!(
                        got.iter()
                            .map(|r| (&r.key, &r.value))
                            .eq(kafka.iter().map(|r| (&r.key, &r.value))),
                        "sink {topic}/{p} differs from Kafka in content or order"
                    );
                }
                Ok(runner.sinks.read(topic, None))
            }
            Some(true) => Ok(runner.sinks.read(topic, None)),
            None => read(topic),
        });
        match check {
            Ok(()) => break,
            Err(e) if calm.elapsed() > PATIENCE => return Err(e.context(about)),
            Err(_) => tokio::time::sleep(Duration::from_millis(500)).await,
        }
    }
    let failures = sim.failures();
    ensure!(failures.is_empty(), "{}; {about}", failures.join("; "));
    let is_table = |topic: &str| shape.is_table(topic);
    crate::early::check(&cluster, INPUTS[0], is_table).with_context(|| about.clone())?;
    // Whether something was late does not say anything if the times are not in order.
    if !runner.strange
        && let Err(e) = runner.times.check(&cluster, &shape)
    {
        bail!("{e:#}; {about}");
    }
    check_unreadable(&cluster, &shape).with_context(|| about.clone())?;
    runner.objects.clear().await;
    Ok(Report {
        trace: sim.trace(),
        simulated: sim.elapsed(),
        records: input.len(),
        shape: about,
    })
}

/// Runs seeds on many threads until one fails, and returns the first failure.
pub fn find_failure(seeds: Range<u64>, options: &Options) -> Option<(u64, anyhow::Error)> {
    let next = AtomicU64::new(seeds.start);
    let found = Mutex::new(None);
    let threads = std::thread::available_parallelism().map_or(4, |n| n.get().min(16));
    std::thread::scope(|s| {
        for _ in 0..threads {
            s.spawn(|| {
                while found.lock().expect("no panics here").is_none() {
                    let seed = next.fetch_add(1, Relaxed);
                    if seed >= seeds.end {
                        return;
                    }
                    if let Err(e) = run(seed, options) {
                        *found.lock().expect("no panics here") = Some((seed, e));
                    }
                }
            });
        }
    });
    found.into_inner().expect("no panics here")
}
