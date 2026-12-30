//! Runs the tasks of an application that are assigned to this instance.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64};
use std::time::Duration;

use anyhow::{Context, bail, ensure};
use bytes::Bytes;
use kafka_client::fetcher::{FetchConfig, Fetcher};
use kafka_client::group::{self, Assignor, GroupConfig};
use kafka_client::{Client, Security};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use slatedb::db_cache::foyer::FoyerCache;
use slatedb::db_cache::{CachedEntry, DbCache};
use slatedb::object_store::ObjectStore;
use slatedb::object_store::limit::LimitStore;
use tokio::runtime::Handle;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::{Notify, mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::assign::assign_tasks;
use crate::avro::Schemas;
use crate::fiber::Fiber;
use crate::layout::{AppInfo, Layout, open_store};
use crate::machine::{self, Container, Machine};
use crate::memory::{self, Control, Memory};
use crate::schemas::{self, Marks};
use crate::task::{self, LONGEST_DELAY, RESTART_DELAY};
use crate::telemetry::{self, Meters, Observed, TaskStats};
use crate::time::{Poller, places};
use crate::topology::{SubTopology, Topology};
use crate::wal::Wal;
use crate::world::{Bug, Cpus, Workers, World};
use crate::{Compression, Result, SchemaRegistry, Timestamp};

/// Settings of an [`App`]. Most of them have good defaults:
///
/// ```
/// use std::time::Duration;
/// use kstreams::Config;
///
/// let config = Config {
///     checkpoint_interval: Duration::from_millis(200),
///     ..Config::new("localhost:9092", "s3://bucket/state")
/// };
/// ```
#[derive(Debug, Clone)]
pub struct Config {
    /// Addresses of some Kafka brokers, separated by commas.
    pub brokers: String,
    /// TLS and the login, by default none of both.
    pub security: Security,
    /// Where the schemas of the topics are registered that are written, so that other tools can read them. By default
    /// nowhere.
    ///
    /// ```
    /// use kstreams::{Config, SchemaRegistry};
    ///
    /// let registry = SchemaRegistry::new("http://localhost:8081").context("staging");
    /// let config = Config {
    ///     schema_registry: Some(registry),
    ///     ..Config::new("localhost:9092", "s3://bucket/state")
    /// };
    /// ```
    ///
    /// Values that are protobuf messages or JSON get the ID of their schema in the header `__value_schema_id`. Topics that
    /// are read can have it there or before the value, also without a registry.
    pub schema_registry: Option<SchemaRegistry>,
    /// Where the state is: `s3://bucket/path`, or `file:///path` for experiments. Credentials and other
    /// options come from the environment, such as `AWS_ACCESS_KEY_ID` and `AWS_ENDPOINT_URL`.
    pub state: String,
    /// How state is compressed in object storage, or [`Compression::NONE`]. It can be changed at any time, also while other
    /// instances have another one.
    pub compression: Compression,
    /// Output becomes visible and input counts as processed once per interval.
    pub checkpoint_interval: Duration,
    /// Allow this much delay before advancing time on a quiet outside topic. None disables this.
    pub idle_after: Option<Duration>,
    /// Checkpoints between two times that the changes are written to the actual keys of the database.
    /// More of them mean less work for keys that change often, but more to do after a crash.
    pub apply_every: u64,
    /// How many bytes of memory the process may use. By default, as much as its container may, also if that changes while it
    /// runs. Without a container, whatever others leave free on the machine. Some of it always stays free, and state that
    /// does not fit is loaded when it is needed. So more memory makes it faster, and nothing else.
    pub memory: Option<u64>,
    /// Reads from the database that one task has in flight.
    pub parallel_loads: usize,
    /// Requests to object storage that all tasks together have in flight. There can be twice as many
    /// connections, and many systems allow a process only 1024 open files.
    pub storage_requests: usize,
    /// Identifies this instance across restarts, so that it gets its tasks back without waiting for
    /// the session timeout. No two of them can have the same: when a second one starts, the first ends
    /// with an error.
    pub instance_id: Option<String>,
    /// An instance that is not heard of for so long is taken for dead, and others get its tasks. Slow code is
    /// no reason for that, only a process or machine that is gone or stands still.
    pub session_timeout: Duration,
    pub transaction_timeout: Duration,
    pub replication: i16,
    pub fetch: FetchConfig,
    /// How long the functions of `map_async` are tried again before it is an error of the record. It should be
    /// less than `transaction_timeout`.
    pub call_timeout: Duration,
    /// Whoever writes a record decides whether somebody follows it, and says so in its headers. This starts a trace for about
    /// one in so many records that have none, or for no others if it is 0. It costs some microseconds for each of them.
    pub trace_one_in: u64,
    /// For the functions of the topology, at most. Tasks share them. By default there is one for each CPU of the machine, but
    /// not more run at the same time than the container has CPUs, also if that changes. There are a few more for
    /// checkpoints, sinks and work in the background.
    pub threads: usize,
}

impl Config {
    pub fn new(brokers: impl Into<String>, state: impl Into<String>) -> Self {
        Config {
            brokers: brokers.into(),
            security: Security::default(),
            schema_registry: None,
            state: state.into(),
            compression: Compression::default(),
            checkpoint_interval: Duration::from_secs(1),
            idle_after: Some(Duration::from_secs(30)),
            apply_every: 10,
            memory: None,
            parallel_loads: 256,
            storage_requests: 256,
            instance_id: None,
            session_timeout: Duration::from_secs(45),
            transaction_timeout: Duration::from_secs(60),
            replication: 1,
            fetch: FetchConfig::default(),
            call_timeout: Duration::from_secs(30),
            trace_one_in: 0,
            threads: machine::all_cpus(),
        }
    }

    /// Takes the brokers from `KAFKA_BROKERS` and the location of the state from `KSTREAMS_STATE`. For TLS and the
    /// login, see [`Security::from_env`], and for the schema registry [`SchemaRegistry::from_env`].
    pub fn from_env() -> Result<Self> {
        let var = |name| std::env::var(name).with_context(|| format!("{name} is not set"));
        Ok(Config {
            security: Security::from_env()?,
            schema_registry: SchemaRegistry::from_env()?,
            ..Config::new(var("KAFKA_BROKERS")?, var("KSTREAMS_STATE")?)
        })
    }
}

/// A sub-topology and a partition.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct TaskId {
    pub sub: String,
    pub partition: i32,
}

impl fmt::Display for TaskId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.sub, self.partition)
    }
}

/// What all tasks of an instance share.
pub(crate) struct Shared {
    pub app_id: String,
    pub config: Config,
    pub client: Client,
    /// The connections of this one run on the `io` runtime.
    pub io_client: Client,
    pub fetcher: Arc<Fetcher>,
    pub store: Arc<dyn ObjectStore>,
    pub layout: Layout,
    /// Partition counts of all topics in the topology.
    pub partitions: BTreeMap<String, i32>,
    /// For checkpoints and heartbeats, which must not wait until user code is done.
    pub io: Handle,
    /// For compactions.
    pub background: Handle,
    /// For what sinks do, which may need a lot of time.
    pub sinks: Handle,
    pub block_cache: Arc<dyn DbCache>,
    pub block_cache_ids: AtomicU64,
    /// For the topics with a schema.
    pub marks: Marks,
    /// Of the topics that are read.
    pub schemas: Arc<Schemas>,
    pub world: World,
    pub stats: Arc<Stats>,
    pub meters: Meters,
    pub membership: Arc<Membership>,
    pub times: Poller,
    /// How many tasks are running.
    pub running: Arc<AtomicU32>,
    pub started: Instant,
    /// All checkpoints go through it.
    pub wal: Wal,
    /// How many tasks this instance has, running or not.
    pub assigned: AtomicU32,
    pub memory: Arc<Memory>,
    /// Where tasks run.
    pub workers: Workers,
    /// Tasks have a turn there before they process something.
    pub cpus: Arc<Cpus>,
}

impl Shared {
    /// One of so many parts of the target, divided by the tasks of this instance.
    pub fn part_of_target(&self, parts: u64) -> u64 {
        self.memory.target() / parts / u64::from(self.assigned.load(Relaxed).max(1))
    }

    /// How large the files of a task are, at most. Larger ones are cheaper, but there are several of them in memory. So they
    /// only get a part of what a process does not need anyway (E-6).
    pub fn file_bytes(&self) -> u64 {
        const NEEDED: u64 = 300 << 20;
        let spare = self.memory.target().saturating_sub(NEEDED);
        spare / 16 / u64::from(self.assigned.load(Relaxed).max(1))
    }

    /// How old an object of the log is at least when it is deleted. An open transaction must not name one that is gone
    /// before it ends.
    pub fn keep_wal(&self) -> Duration {
        let keep = self.world.files.keep_wal;
        keep.max(self.transaction_timeout() * 4)
    }

    /// It is open from the first result after a checkpoint until the next one.
    pub fn transaction_timeout(&self) -> Duration {
        let timeout = self.config.transaction_timeout;
        timeout.max(self.config.checkpoint_interval * 3)
    }

    /// Deletes objects of the log that nobody needs, from time to time.
    async fn clean_wal(&self) {
        loop {
            tokio::time::sleep(self.world.files.delete_every).await;
            match self.wal.clean(self.keep_wal(), || self.named()).await {
                Ok(0) => {}
                Ok(n) => tracing::debug!("deleted {n} objects of the log"),
                Err(e) => tracing::warn!("cannot clean up the log: {e:#}"),
            }
        }
    }

    /// The objects that the last commits name. Also those of tasks that this version does not have.
    async fn named(&self) -> Result<BTreeSet<Arc<str>>> {
        let mut named = BTreeSet::new();
        if self.world.has(Bug::DeleteNamed) {
            return Ok(named);
        }
        let committed = self.client.all_committed_offsets(&self.app_id).await?;
        for ((topic, p), c) in committed {
            let read = || format!("{topic}, partition {p}: unknown metadata {:?}", c.metadata);
            let places = places(&c.metadata).with_context(read)?;
            named.extend(places.into_iter().map(|p| p.object));
        }
        Ok(named)
    }
}

const MAX_REBALANCE: Duration = Duration::from_secs(10);

/// What tasks want to know from the consumer group.
#[derive(Default)]
pub(crate) struct Membership {
    /// When the group was asked for the last time and has said that the assignment is still right.
    confirmed: watch::Sender<Option<Instant>>,
    check: Arc<Notify>,
}

impl Membership {
    /// Waits until the group has confirmed the assignment after that time. Then nobody else has the task, unless it
    /// does not know better (R-18 in `docs/spec`).
    async fn confirmed_after(&self, time: Instant) {
        self.check.notify_one();
        let mut confirmed = self.confirmed.subscribe();
        // The sender lives as long as `self`.
        let _ = confirmed.wait_for(|c| c.is_some_and(|c| c >= time)).await;
    }
}

/// Runs a [`Topology`]. Start as many instances as you like, on any machines: they share the work, and
/// take over from each other when one ends.
/// When it is worth a warning, in milliseconds.
const CLOCK_IS_WRONG: i64 = 5000;

pub struct App {
    topology: Topology,
    config: Config,
    store: Option<Arc<dyn ObjectStore>>,
    stats: Arc<Stats>,
    world: World,
}

impl App {
    pub fn new(topology: Topology, config: Config) -> Self {
        App {
            topology,
            config,
            store: None,
            stats: Arc::default(),
            world: World::real(),
        }
    }

    /// Keeps the state in this object store, instead of the one that [`Config::state`] names.
    pub fn object_store(mut self, store: Arc<dyn ObjectStore>) -> Self {
        self.store = Some(store);
        self
    }

    /// Where time, threads and connections come from. For simulations.
    #[doc(hidden)]
    pub fn world(mut self, world: World) -> Self {
        self.world = world;
        self
    }

    pub fn stats(&self) -> Arc<Stats> {
        self.stats.clone()
    }

    /// Runs until the process is asked to stop, with Ctrl-C or SIGTERM. Then takes a last checkpoint, so
    /// that others can take over right away.
    pub async fn run(self) -> Result<()> {
        // Right now, because without a handler these signals end the process at once.
        let mut interrupt = signal(SignalKind::interrupt())?;
        let mut terminate = signal(SignalKind::terminate())?;
        self.run_until(async move {
            tokio::select! {
                _ = interrupt.recv() => {}
                _ = terminate.recv() => {}
            }
        })
        .await
    }

    /// Runs until `stop` completes, then takes a last checkpoint.
    ///
    /// The work is done on threads of its own (see [`Config::threads`]). So the current runtime stays free for the
    /// rest of the application, such as an HTTP server.
    pub async fn run_until(self, stop: impl Future<Output = ()>) -> Result<()> {
        let count = self.config.threads.max(1);
        let main = self.world.threads("kstreams-main", 2)?;
        let (workers, _end) = self.world.workers(count)?;
        let (stopping, asked) = watch::channel(false);
        let run = self.run_here(asked, workers, Cpus::new(count));
        let mut run = Aborted(main.handle.spawn(run));
        let mut stop = std::pin::pin!(stop);
        let result = tokio::select! {
            biased;
            () = &mut stop => {
                let _ = stopping.send(true);
                (&mut run.0).await
            }
            r = &mut run.0 => r,
        };
        match result {
            Ok(result) => result,
            Err(e) => match e.try_into_panic() {
                Ok(panic) => std::panic::resume_unwind(panic),
                Err(e) => Err(e.into()),
            },
        }
    }

    async fn run_here(
        self,
        mut stop: watch::Receiver<bool>,
        workers: Workers,
        cpus: Arc<Cpus>,
    ) -> Result<()> {
        let App {
            topology,
            config,
            store,
            stats,
            world,
        } = self;
        // First what can be wrong without looking at anything else.
        let (schemas, needs_schemas) = (topology.schemas(), topology.needs_schemas());
        let subs = topology.subs()?;
        let Topology {
            app_id,
            descriptors,
            ..
        } = topology;
        let registry = config.schema_registry.as_ref();
        if let (None, Some((topic, value))) = (registry, needs_schemas.first()) {
            bail!(
                "{value} in the topic {topic} can only be read with the schemas of its writers, and there is no \
                 `Config::schema_registry`"
            );
        }
        let marks = schemas::register(registry, &descriptors, schemas).await?;
        let store = match store {
            Some(store) => store,
            None => open_store(&config.state)
                .with_context(|| format!("cannot use {:?} for the state", config.state))?,
        };
        let meter = telemetry::meter(&app_id);
        let store: Arc<dyn ObjectStore> = Arc::new(LimitStore::new(
            Observed::new(store, &meter),
            config.storage_requests.max(1),
        ));
        let connect = async |on: Handle| {
            let network = world.network.clone();
            let security = config.security.clone();
            Client::connect_on(on, network, &config.brokers, &app_id, security).await
        };
        let client = connect(Handle::current()).await?;
        let partitions = prepare_topics(&client, &subs, config.replication).await?;
        let layout = Layout::new(&app_id);
        let info = AppInfo::new(&app_id, &subs, |s| partitions[&s.sources[0]]);
        let ahead = layout.save(&*store, &info, descriptors, &world).await?;
        if ahead.abs() >= CLOCK_IS_WRONG {
            let by = Duration::from_millis(ahead.unsigned_abs());
            let side = if ahead > 0 { "ahead of" } else { "behind" };
            let wait = config.idle_after;
            tracing::warn!(
                "the clock of this machine is {by:?} {side} that of the object storage. If it is ahead by more than \
                 `idle_after` ({wait:?}), records can come too late for windows and joins"
            );
        }
        let tasks: Vec<TaskId> = info
            .subs
            .iter()
            .flat_map(|s| {
                (0..s.partitions).map(|p| TaskId {
                    sub: s.name.clone(),
                    partition: p,
                })
            })
            .collect();

        let io = world.threads("kstreams-io", 2)?;
        let background = world.threads("kstreams-bg", 2)?;
        let sinks = world.threads("kstreams-sinks", 2)?;
        let io_client = connect(io.handle.clone()).await?;
        let machine: Arc<dyn Machine> = match &world.machine {
            Some(machine) => machine.clone(),
            None => Arc::new(Container::new(config.memory)),
        };
        let memory = stats.memory.clone();
        let mut control = Control::default();
        let target = memory::target(memory.step(&mut control, &*machine).unwrap_or_default());
        let blocks = foyer::CacheBuilder::new(blocks(target))
            .with_weighter(|_, v: &CachedEntry| v.size())
            // The default is the number of CPUs, and the simulation has to do the same on every machine.
            .with_shards(16)
            .build();
        let mut fetch = config.fetch.clone();
        let sources = tasks.len();
        (fetch.partition_max_bytes, fetch.max_bytes) = fetch_limits(&fetch, sources, target);
        fetch.read_committed &= !world.has(Bug::ReadUncommitted);
        let tasks_running = Arc::new(AtomicU32::new(0));
        let wal = Wal::start(
            store.clone(),
            &layout.wal(),
            config.compression.wal,
            world.seed(),
            // Tasks that are busy with a slice come a bit later.
            (config.checkpoint_interval / 10).min(Duration::from_millis(100)),
            tasks_running.clone(),
            &io.handle,
        );
        let meters = Meters::new(&meter, &stats, &world, &tasks_running, &machine);
        let shared = Arc::new(Shared {
            meters,
            started: Instant::now(),
            wal,
            app_id,
            fetcher: Arc::new(Fetcher::new(client.clone(), fetch)),
            client,
            io_client,
            store,
            layout,
            partitions,
            io: io.handle.clone(),
            background: background.handle.clone(),
            sinks: sinks.handle.clone(),
            block_cache: Arc::new(FoyerCache::new_with_cache(blocks.clone())),
            block_cache_ids: AtomicU64::new(0),
            stats,
            schemas: Arc::new(Schemas::new(config.schema_registry.clone())),
            config,
            marks,
            world,
            membership: Arc::default(),
            times: Poller::new(&info),
            running: tasks_running,
            assigned: AtomicU32::new(0),
            memory: memory.clone(),
            workers,
            cpus,
        });
        // On threads that never wait for the functions of the user.
        let fetch = (shared.config.fetch.clone(), sources);
        let fetcher = shared.fetcher.clone();
        let limits = move |target| {
            let (partition, all) = fetch_limits(&fetch.0, fetch.1, target);
            fetcher.limit(partition, all);
            blocks.resize(self::blocks(target)).map_err(Into::into)
        };
        let watch = watch_machine(machine, memory, control, limits, shared.cpus.clone());
        let _watch = Aborted(shared.io.spawn(watch));
        let mut running = Running {
            shared: shared.clone(),
            subs: Arc::new(subs),
            tasks: BTreeMap::new(),
        };
        let (assigned, mut assignments) = mpsc::unbounded_channel();
        let owned = Arc::new(Mutex::new(Vec::new()));
        let assignor = TaskAssignor {
            tasks,
            owned: owned.clone(),
            assigned,
            membership: shared.membership.clone(),
        };
        let (leave, left) = watch::channel(false);
        let mut group = tokio::spawn(join_group(shared.clone(), assignor, left));

        let mut times = std::pin::pin!(shared.times.run(&shared, &info));
        let mut clean = std::pin::pin!(shared.clean_wal());
        let result = loop {
            tokio::select! {
                biased;
                () = task::stopped(&mut stop) => break Ok(()),
                () = &mut clean => unreachable!("goes on until the application stops"),
                () = &mut times => unreachable!("polls until the application stops"),
                r = &mut group => break r?.and_then(|()| bail!("left the group")),
                Some(tasks) = assignments.recv() => {
                    *owned.lock() = tasks.clone();
                    running.update(tasks);
                }
            }
        };
        running.stop_all().await;
        let _ = leave.send(true);
        if result.is_ok() {
            let _ = group.await;
        }
        result
    }
}

/// How much memory blocks of files may take, for this target (E-6).
fn blocks(target: u64) -> usize {
    (target / 10) as usize
}

/// How much is fetched at once, of a partition and of all together. All partitions can come to this instance, with a few of
/// these pieces for each of them.
fn fetch_limits(config: &FetchConfig, tasks: usize, target: u64) -> (i32, i32) {
    let piece = target / 32 / (3 * tasks.max(1) as u64);
    let piece = piece.clamp(1 << 16, 1 << 30) as i32;
    let all = (target / 32).clamp(1 << 20, 1 << 30) as i32;
    (
        config.partition_max_bytes.min(piece),
        config.max_bytes.min(all),
    )
}

/// Follows what the container has (E-1 to E-12).
async fn watch_machine(
    machine: Arc<dyn Machine>,
    memory: Arc<Memory>,
    mut control: Control,
    buffers: impl Fn(u64) -> Result<()>,
    cpus: Arc<Cpus>,
) -> Result<()> {
    let mut timer = tokio::time::interval(memory::EVERY);
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let (mut warned, mut first) = (None::<Instant>, true);
    let mib = |bytes: u64| bytes >> 20;
    loop {
        if let Some(threads) = machine.cpus().and_then(|n| cpus.limit(n)) {
            tracing::info!(
                "processes with {threads} tasks at a time from now on, as many as there are CPUs"
            );
        }
        let changed = memory.step(&mut control, &*machine);
        let limit = memory.look.limit.load(Relaxed);
        if changed.is_some() || first {
            let target = memory::target(limit);
            tracing::info!(
                "may use {} MiB of memory, and wants to use {} of it",
                mib(limit),
                mib(target)
            );
            if let Err(e) = buffers(target) {
                tracing::warn!("the cache for blocks keeps its size: {e}");
            }
            first = false;
        }
        if memory.is_full() && warned.is_none_or(|w| w.elapsed() > Duration::from_secs(60)) {
            warned = Some(Instant::now());
            tracing::warn!(
                "the memory is almost full, so nothing new is read for now: {} of {} MiB, {} of it state",
                mib(memory.look.used.load(Relaxed)),
                mib(limit),
                mib(memory.held())
            );
        }
        timer.tick().await;
    }
}

/// Ends with whoever waits for it.
struct Aborted(JoinHandle<Result<()>>);

impl Drop for Aborted {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn join_group(
    shared: Arc<Shared>,
    assignor: TaskAssignor,
    stop: watch::Receiver<bool>,
) -> Result<()> {
    let config = GroupConfig {
        group: shared.app_id.clone(),
        protocol: "kstreams-1".into(),
        instance_id: shared.config.instance_id.clone(),
        session_timeout: shared.config.session_timeout,
        // Tasks go on during a rebalance, so whoever does not answer in time loses nothing by that.
        rebalance_timeout: shared.config.session_timeout.min(MAX_REBALANCE),
        check: shared.membership.check.clone(),
    };
    let client = shared.io_client.clone();
    let run = shared.io.spawn(async move {
        let instance = config.instance_id.clone();
        let result = group::run(client, config, assignor, stop).await;
        result.with_context(|| format!("another process has the instance ID {instance:?}"))
    });
    run.await?
}

/// Checks the source topics and creates the missing sinks.
async fn prepare_topics(
    client: &Client,
    subs: &[SubTopology],
    replication: i16,
) -> Result<BTreeMap<String, i32>> {
    let mut partitions: BTreeMap<String, i32> = BTreeMap::new();
    for sub in subs {
        ensure!(!sub.sources.is_empty(), "{}: no source topic", sub.name);
        for topic in &sub.sources {
            if !partitions.contains_key(topic) {
                let n = client.partition_count(topic).await?;
                let n = n.with_context(|| format!("source topic {topic} does not exist"))?;
                partitions.insert(topic.clone(), n);
            }
        }
        let counts: Vec<_> = sub.sources.iter().map(|t| (t, partitions[t])).collect();
        if counts.iter().any(|c| c.1 != counts[0].1) {
            bail!(
                "{}: sources need the same number of partitions: {counts:?}",
                sub.name
            );
        }
        for (topic, wanted) in sub.sinks.iter().zip(&sub.sink_partitions) {
            if partitions.contains_key(topic) {
                continue;
            }
            let n = match client.partition_count(topic).await? {
                Some(n) => {
                    if let Some(wanted) = wanted.filter(|w| *w != n) {
                        tracing::warn!(
                            "{topic} has {n} partitions, and not {wanted} as in the code. The number only counts when the \
                             topic is created"
                        );
                    }
                    n
                }
                None => {
                    let n = wanted.unwrap_or(counts[0].1);
                    client.create_topic(topic, n, replication, &[]).await?;
                    n
                }
            };
            partitions.insert(topic.clone(), n);
        }
    }
    Ok(partitions)
}

struct TaskAssignor {
    tasks: Vec<TaskId>,
    owned: Arc<Mutex<Vec<TaskId>>>,
    assigned: mpsc::UnboundedSender<Vec<TaskId>>,
    membership: Arc<Membership>,
}

impl Assignor for TaskAssignor {
    fn metadata(&mut self) -> Bytes {
        serde_json::to_vec(&*self.owned.lock())
            .expect("always serializable")
            .into()
    }

    fn assign(&mut self, members: &[(String, Bytes)]) -> Vec<(String, Bytes)> {
        let members = members
            .iter()
            .map(|(id, owned)| {
                (
                    id.clone(),
                    serde_json::from_slice(owned).unwrap_or_default(),
                )
            })
            .collect();
        assign_tasks(&self.tasks, members)
            .into_iter()
            .map(|(id, tasks)| (id, serde_json::to_vec(&tasks).expect("serializable").into()))
            .collect()
    }

    fn assigned(&mut self, assignment: Option<Bytes>) {
        let tasks = assignment.map_or(Vec::new(), |a| {
            serde_json::from_slice(&a).unwrap_or_default()
        });
        let _ = self.assigned.send(tasks);
    }

    fn confirmed(&mut self, asked: Instant) {
        self.membership.confirmed.send_replace(Some(asked));
    }
}

/// The tasks of this instance. They keep running during a rebalance, and only those that moved away
/// are stopped. If their new owner is faster, it fences them, which is just as good.
struct Running {
    shared: Arc<Shared>,
    subs: Arc<Vec<SubTopology>>,
    tasks: BTreeMap<TaskId, (watch::Sender<bool>, JoinHandle<()>)>,
}

impl Running {
    fn update(&mut self, assigned: Vec<TaskId>) {
        tracing::info!("assigned {} tasks", assigned.len());
        self.shared.assigned.store(assigned.len() as u32, Relaxed);
        self.tasks.retain(|_, (_, handle)| !handle.is_finished());
        for (id, (stop, _)) in &self.tasks {
            if !assigned.contains(id) {
                let _ = stop.send(true);
            }
        }
        for id in assigned {
            let previous = match self.tasks.remove(&id) {
                Some((stop, handle)) if !*stop.borrow() => {
                    self.tasks.insert(id, (stop, handle));
                    continue;
                }
                // Came back while it was still stopping.
                stopping => stopping.map(|(_, handle)| handle),
            };
            let (stop, stopped) = watch::channel(false);
            let task = supervise(
                self.shared.clone(),
                self.subs.clone(),
                id.clone(),
                previous,
                stopped,
            );
            self.tasks.insert(id, (stop, tokio::spawn(task)));
        }
    }

    async fn stop_all(self) {
        for (stop, _) in self.tasks.values() {
            let _ = stop.send(true);
        }
        for (_, (_, handle)) in self.tasks {
            let _ = handle.await;
        }
    }
}

/// Runs a task, and again after errors: it then continues from its last checkpoint.
async fn supervise(
    shared: Arc<Shared>,
    subs: Arc<Vec<SubTopology>>,
    id: TaskId,
    previous: Option<JoinHandle<()>>,
    mut stop: watch::Receiver<bool>,
) {
    if let Some(previous) = previous {
        let _ = previous.await;
    }
    let Some(sub) = subs.iter().find(|s| s.name == id.sub) else {
        tracing::error!("{id}: assigned by an instance with a different topology");
        return;
    };
    let mut pause = RESTART_DELAY;
    while !*stop.borrow() {
        let got_on = Arc::new(AtomicBool::new(false));
        let run = {
            let (cx, sub) = (shared.clone(), sub.clone());
            let (id, stop, got_on) = (id.clone(), stop.clone(), got_on.clone());
            let cpus = shared.cpus.clone();
            let spent = shared.stats.task(&id, &sub.sources).spent.clone();
            // A panic in user code becomes an error here.
            shared.workers.spawn(move || {
                let run = Fiber::new(async move { task::run(cx, &sub, id, stop, got_on).await });
                cpus.share(telemetry::untraced(run), spent)
            })
        };
        let error = match run.await {
            Ok(Ok(())) => return,
            Ok(Err(e)) => e,
            Err(e) => e.into(),
        };
        if *stop.borrow() {
            // Its new owner was faster.
            tracing::info!("{id}: stopped without a last checkpoint: {error:#}");
            return;
        }
        // The same record will most likely fail again, and each try has its price (O-48).
        if got_on.load(Relaxed) {
            pause = RESTART_DELAY;
        }
        tracing::warn!("{id}: restarting in {pause:?} after: {error:#}");
        shared.stats.restarts.fetch_add(1, Relaxed);
        // Somebody else may have the task by now, and would be locked out by another start.
        let confirmed = shared.membership.confirmed_after(Instant::now());
        tokio::select! {
            _ = async { tokio::join!(tokio::time::sleep(pause), confirmed) } => {}
            _ = stop.wait_for(|s| *s) => {}
        }
        pause = (pause * 2).min(LONGEST_DELAY);
    }
}

/// Durations with a precision of about 3%.
pub struct Histogram(Vec<AtomicU64>);

impl Default for Histogram {
    fn default() -> Self {
        Histogram((0..32 * 40).map(|_| AtomicU64::new(0)).collect())
    }
}

impl Histogram {
    pub fn record(&self, d: Duration) {
        // 32 buckets for each power of two, in microseconds.
        let us = (d.as_micros() as u64).max(1);
        let exp = us.ilog2() as usize;
        let sub = ((us << 5 >> exp) & 31) as usize;
        self.0[(exp * 32 + sub).min(self.0.len() - 1)].fetch_add(1, Relaxed);
    }

    /// In milliseconds.
    pub fn quantile(&self, q: f64) -> f64 {
        let counts: Vec<u64> = self.0.iter().map(|c| c.load(Relaxed)).collect();
        let mut left = (counts.iter().sum::<u64>() as f64 * q).ceil() as u64;
        for (i, c) in counts.iter().enumerate() {
            if left <= *c && *c > 0 {
                return (1u64 << (i / 32)) as f64 * (1.0 + (i % 32) as f64 / 32.0) / 1000.0;
            }
            left -= c;
        }
        0.0
    }
}

#[derive(Default)]
pub struct Stats {
    pub(crate) input: AtomicU64,
    pub(crate) output: AtomicU64,
    pub(crate) processing_nanos: AtomicU64,
    pub(crate) changed_keys: AtomicU64,
    pub(crate) applied_keys: AtomicU64,
    pub(crate) loaded: AtomicU64,
    pub(crate) preloaded: AtomicU64,
    pub(crate) restarts: AtomicU64,
    pub(crate) sink_backlog_bytes: AtomicU64,
    pub(crate) memory: Arc<Memory>,
    pub(crate) times: Mutex<BTreeMap<TaskId, Timestamp>>,
    pub(crate) ticks: AtomicU64,
    pub(crate) late: AtomicU64,
    pub(crate) corrections: AtomicU64,
    pub(crate) failed: AtomicU64,
    pub(crate) tasks: Mutex<BTreeMap<TaskId, Arc<TaskStats>>>,
    /// Until the changes of a checkpoint are durable.
    pub stage: Histogram,
    /// Until the checkpoint is committed in Kafka.
    pub checkpoint: Histogram,
    /// From getting a task to being ready to process.
    pub start: Histogram,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct StatsSnapshot {
    /// Successful calls to on_tick, including no-ops. Not a commit count.
    pub ticks: u64,
    /// Records that no window has accepted, because their time was too long ago. They are dropped.
    pub late: u64,
    /// Records that changed a window after its result was sent by [`WindowTable::closed`](crate::WindowTable::closed).
    pub corrections: u64,
    /// Records that could not be processed, and were skipped or went to the dead letters.
    pub failed: u64,
    pub input: u64,
    pub output: u64,
    pub processing: Duration,
    pub changed_keys: u64,
    pub applied_keys: u64,
    /// One by one, because they were not in memory.
    pub loaded: u64,
    /// All at once when a task started.
    pub preloaded: u64,
    pub restarts: u64,
    /// Bytes of staged or committed sink output not yet acknowledged, for local tasks.
    pub sink_backlog_bytes: u64,
    /// What the container may use, and what it does use.
    pub memory_limit: u64,
    pub memory_used: u64,
    /// How much of it is state, and how much may be.
    pub state_bytes: u64,
    pub state_budget: u64,
    /// How long the entries that were dropped last had not been used. If that is only a few seconds, more memory would help.
    pub state_age: Duration,
    /// Entries that were dropped to make room.
    pub dropped: u64,
    /// How long nothing was read because the memory was almost full.
    pub held_up: Duration,
}

impl Stats {
    /// Latest committed event time observed for each task run by this instance.
    pub fn task_times(&self) -> BTreeMap<TaskId, Timestamp> {
        self.times.lock().clone()
    }

    /// Goes on with the same numbers if the task was here before.
    pub(crate) fn task(&self, id: &TaskId, sources: &[String]) -> Arc<TaskStats> {
        let mut tasks = self.tasks.lock();
        let new = || Arc::new(TaskStats::new(sources));
        tasks.entry(id.clone()).or_insert_with(new).clone()
    }

    pub(crate) fn processed(&self, records: u64, took: Duration) {
        self.input.fetch_add(records, Relaxed);
        self.processing_nanos
            .fetch_add(took.as_nanos() as u64, Relaxed);
    }

    pub(crate) fn started(&self, took: Duration) {
        self.start.record(took);
    }

    pub fn snapshot(&self) -> StatsSnapshot {
        StatsSnapshot {
            input: self.input.load(Relaxed),
            ticks: self.ticks.load(Relaxed),
            late: self.late.load(Relaxed),
            corrections: self.corrections.load(Relaxed),
            failed: self.failed.load(Relaxed),
            output: self.output.load(Relaxed),
            processing: Duration::from_nanos(self.processing_nanos.load(Relaxed)),
            changed_keys: self.changed_keys.load(Relaxed),
            applied_keys: self.applied_keys.load(Relaxed),
            loaded: self.loaded.load(Relaxed),
            preloaded: self.preloaded.load(Relaxed),
            restarts: self.restarts.load(Relaxed),
            sink_backlog_bytes: self.sink_backlog_bytes.load(Relaxed),
            memory_limit: self.memory.look.limit.load(Relaxed),
            memory_used: self.memory.look.used.load(Relaxed),
            state_bytes: self.memory.held(),
            state_budget: self.memory.look.budget.load(Relaxed),
            state_age: Duration::from_millis(self.memory.look.age.load(Relaxed)),
            dropped: self.memory.look.dropped.load(Relaxed),
            held_up: Duration::from_millis(self.memory.look.held_up.load(Relaxed)),
        }
    }
}
