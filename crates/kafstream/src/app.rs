//! Runs the tasks of an application that are assigned to this instance.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64};
use std::task::{Poll, ready};
use std::time::Duration;

use crate::block_cache::FoyerCache;
use anyhow::{Context, bail, ensure};
use bytes::Bytes;
use futures::FutureExt;
use kafka_client::fetcher::{FetchConfig, Fetcher, IsolationLevel};
use kafka_client::group::{self, Assignor as GroupAssignor, GroupConfig};
use kafka_client::{Client, ClientConfig, Security};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use slatedb::db_cache::{CachedEntry, DbCache};
use slatedb::object_store::ObjectStore;
use slatedb::object_store::limit::LimitStore;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::{Notify, mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::assign::Assignor;
use crate::avro::Schemas;
use crate::layout::{AppInfo, Layout, open_store};
use crate::machine::Machine;
use crate::memory::{self, Control, Memory};
use crate::scheduler::{Backlog, Scheduler};
use crate::schemas::{self, Marks};
use crate::task::{self, LONGEST_DELAY, RESTART_DELAY};
use crate::telemetry::{self, Meters, Observed, TaskStats};
use crate::time::{Poller, places};
use crate::topology::{SubTopology, Topology};
use crate::wal::Wal;
use crate::world::{Bug, World};
use crate::{Compression, Result, SchemaRegistry, Timestamp};

/// How Kafka results are delivered. The task always checkpoints its state and input positions together.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Guarantee {
    /// Committed readers see each result once, at the checkpoint.
    #[default]
    ExactlyOnce,
    /// Committed readers can see results before the checkpoint, including across `repartition`.
    /// A crash or forced takeover can repeat them. Downstream counts can stay too high.
    /// `confirmed()`, table `group_by` and session tables remain transactional.
    /// A replay that writes different keys may leave old values in a table topic.
    /// Ordering across owners needs monotonic clocks within 5% and at most two seconds from the
    /// last client write check to append, including pauses and buffers. See L-4 in `docs/spec`.
    AtLeastOnce,
}

/// Settings of an [`App`]. Most of them have good defaults:
///
/// ```
/// use std::time::Duration;
/// use kafstream::Config;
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
    /// use kafstream::{Config, SchemaRegistry};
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
    /// When Kafka readers see results and whether they can see them again after a crash.
    pub guarantee: Guarantee,
    /// Input counts as processed and transactional output becomes visible once per interval.
    pub checkpoint_interval: Duration,
    /// Allow this much delay before advancing time on a quiet outside topic. None disables this.
    pub idle_after: Option<Duration>,
    /// Checkpoints between two times that the changes are written to the actual keys of the database.
    /// More of them mean less work for keys that change often, but more to do after a crash.
    pub apply_every: u64,
    /// How many bytes of memory the process may use. By default, as much as its container may, also if that changes while it
    /// runs. Without a container, whatever others leave free on the machine. Some of it always stays free, and state that
    /// does not fit is loaded when it is needed. So more memory makes it faster, and nothing else.
    /// On macOS, the budget is an estimate based on the process footprint and free and inactive pages.
    /// A positive setting caps this estimate, not the operating system allocator.
    pub memory: Option<u64>,
    /// Concurrent point reads per batch of keys. Also limits concurrent records per task, each of which can load its own
    /// batch (F-6). Both limits are at least one.
    pub parallel_loads: usize,
    /// Requests to object storage that all tasks together have in flight. There can be twice as many
    /// connections, and many systems allow a process only 1024 open files.
    pub storage_requests: usize,
    /// Identifies this instance across restarts. A replacement with the same ID and matching assignor
    /// settings gets the tasks back without waiting for the session timeout and fences the old instance.
    /// With different settings, the group rejects the replacement instead.
    pub instance_id: Option<String>,
    /// How the group divides tasks. Defaults to [`Assignor::Sticky`].
    pub assignor: Assignor,
    /// An instance that is not heard of for so long is taken for dead, and others get its tasks. This can also
    /// happen if user code blocks all Tokio threads for that long (R-17).
    pub session_timeout: Duration,
    pub transaction_timeout: Duration,
    pub replication: i16,
    /// Fetch tuning. Both guarantees read only committed records and ignore `fetch.isolation_level`.
    pub fetch: FetchConfig,
    /// How long to retry `map_async`. On timeout, [`OnError`](crate::OnError) applies to input records.
    /// For ticks and held-back results such as `closed()`, the task fails instead. Keep this below `transaction_timeout`.
    pub call_timeout: Duration,
    /// Whoever writes a record decides whether somebody follows it, and says so in its headers. This starts a trace for about
    /// one in so many records that have none, or for no others if it is 0. It costs some microseconds for each of them.
    pub trace_one_in: u64,
    /// So many partitions are processed at the same time, at most. Zero (the default) means as many as the machine has CPUs at
    /// startup. The container can lower this limit while the application runs. Tokio owns the threads.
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
            guarantee: Guarantee::default(),
            checkpoint_interval: Duration::from_secs(1),
            idle_after: Some(Duration::from_secs(30)),
            apply_every: 10,
            memory: None,
            parallel_loads: 256,
            storage_requests: 256,
            instance_id: None,
            assignor: Assignor::default(),
            session_timeout: Duration::from_secs(45),
            transaction_timeout: Duration::from_secs(60),
            replication: 1,
            fetch: FetchConfig {
                fetch_max_bytes: 32 << 20,
                isolation_level: IsolationLevel::ReadCommitted,
                ..FetchConfig::default()
            },
            call_timeout: Duration::from_secs(30),
            trace_one_in: 0,
            threads: 0,
        }
    }

    /// Takes the brokers from `KAFKA_BROKERS` and the location of the state from `KSTREAMS_STATE`. For TLS and the
    /// login, see [`Security::from_env`], and for the schema registry [`SchemaRegistry::from_env`].
    /// `KSTREAMS_ASSIGNOR` is `sticky` by default. For `weighted`, also set `KSTREAMS_ASSIGNOR_WEIGHTS`
    /// to a JSON object of positive integer costs per task, e.g. `{"catalog":20}`. See [`Assignor`].
    pub fn from_env() -> Result<Self> {
        let optional = |name| match std::env::var(name) {
            Ok(value) => Ok(Some(value)),
            Err(std::env::VarError::NotPresent) => Ok(None),
            Err(e) => Err(e).with_context(|| format!("invalid {name}")),
        };
        let var = |name| std::env::var(name).with_context(|| format!("{name} is not set"));
        Ok(Config {
            assignor: Assignor::parse(
                optional("KSTREAMS_ASSIGNOR")?.as_deref(),
                optional("KSTREAMS_ASSIGNOR_WEIGHTS")?.as_deref(),
            )?,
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
    /// Only for nontransactional results. These connections have a short TCP timeout (L-4).
    pub ordinary: Option<Client>,
    /// Only for the consumer group. A broker answers the requests of a connection in their order, and some of them wait for
    /// other instances.
    pub group_client: Client,
    pub fetcher: Arc<Fetcher>,
    pub store: Arc<dyn ObjectStore>,
    pub layout: Layout,
    /// Partition counts of all topics in the topology.
    pub partitions: BTreeMap<String, i32>,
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
    /// Runs the tasks.
    pub scheduler: Arc<Scheduler>,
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

    /// Where time, connections and the machine come from. For simulations.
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
    /// Everything runs on the current tokio runtime, next to the rest of the application, such as an HTTP server. It should have
    /// several threads. [`Config::threads`] says how many partitions are processed at the same time.
    ///
    /// Dropping the future stops processing without a last checkpoint. Database cleanup can continue in the background.
    /// A replay that fails inside SlateDB can leave its workers running (H-7).
    pub async fn run_until(self, stop: impl Future<Output = ()>) -> Result<()> {
        let (stopping, asked) = watch::channel(false);
        let mut run = Box::pin(self.run_here(asked));
        tokio::select! {
            biased;
            () = stop => {}
            result = &mut run => return result,
        }
        let _ = stopping.send(true);
        run.await
    }

    async fn run_here(self, mut stop: watch::Receiver<bool>) -> Result<()> {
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
        let protocol = config
            .assignor
            .protocol(&subs.iter().map(|s| s.name.as_str()).collect::<Vec<_>>())?;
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
        let connect = async || {
            let network = world.network.clone();
            let security = config.security.clone();
            Client::connect_on(network, &config.brokers, &app_id, security).await
        };
        let client = connect().await?;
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

        let group_client = connect().await?;
        let ordinary = match config.guarantee {
            Guarantee::ExactlyOnce => None,
            Guarantee::AtLeastOnce => Some(Client::new(ClientConfig {
                patience: Some(Duration::from_secs(2)),
                ..client.config().clone()
            })?),
        };
        let (machine, threads) = world.resources(config.memory, config.threads);
        let memory = stats.memory.clone();
        let mut control = Control::default();
        let target = memory::target(memory.step(&mut control, &*machine).unwrap_or_default());
        let blocks = foyer::CacheBuilder::new(blocks(target))
            .with_weighter(|_, v: &CachedEntry| v.size())
            // The default is the number of CPUs, and the simulation has to do the same on every machine.
            .with_shards(16)
            .build();
        let scheduler = Scheduler::new(threads);
        let mut fetch = config.fetch.clone();
        let sources = tasks.len();
        (fetch.max_partition_fetch_bytes, fetch.fetch_max_bytes) =
            fetch_limits(&fetch, sources, target);
        fetch.isolation_level = if world.has(Bug::ReadUncommitted) {
            IsolationLevel::ReadUncommitted
        } else {
            IsolationLevel::ReadCommitted
        };
        let tasks_running = Arc::new(AtomicU32::new(0));
        let wal = Wal::start(
            store.clone(),
            &layout.wal(),
            config.compression.wal,
            world.seed(),
            // Tasks that are busy with a slice come a bit later.
            (config.checkpoint_interval / 10).min(Duration::from_millis(100)),
            tasks_running.clone(),
        );
        let meters = Meters::new(&meter, &stats, &world, &tasks_running, &machine);
        let shared = Arc::new(Shared {
            meters,
            started: Instant::now(),
            wal,
            app_id,
            fetcher: Arc::new(Fetcher::new(client.clone(), fetch)),
            client,
            group_client,
            ordinary,
            store,
            layout,
            partitions,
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
            scheduler: scheduler.clone(),
        });
        let _workers = scheduler.start(threads);
        let fetch = (shared.config.fetch.clone(), sources);
        let fetcher = shared.fetcher.clone();
        let limits = move |target| {
            let (partition, all) = fetch_limits(&fetch.0, fetch.1, target);
            fetcher.limit(partition, all);
            blocks.resize(self::blocks(target)).map_err(Into::into)
        };
        let watch = watch_machine(machine, memory, control, limits, (scheduler, threads));
        let _watch = Owned(tokio::spawn(watch));
        let mut running = Running {
            shared: shared.clone(),
            subs: Arc::new(subs),
            tasks: BTreeMap::new(),
        };
        let (assigned, mut assignments) = mpsc::unbounded_channel();
        let owned = Arc::new(Mutex::new(Vec::new()));
        let assignor = GroupAssignment {
            strategy: shared.config.assignor.clone(),
            tasks,
            owned: owned.clone(),
            assigned,
            membership: shared.membership.clone(),
        };
        let (leave, left) = watch::channel(false);
        let mut group = Owned(tokio::spawn(join_group(
            shared.clone(),
            protocol,
            assignor,
            left,
        )));

        let mut times = std::pin::pin!(shared.times.run(&shared, &info));
        let mut clean = std::pin::pin!(shared.clean_wal());
        let mut group_done = false;
        let result = loop {
            tokio::select! {
                biased;
                () = task::stopped(&mut stop) => break Ok(()),
                () = &mut clean => unreachable!("goes on until the application stops"),
                () = &mut times => unreachable!("polls until the application stops"),
                r = &mut group => {
                    group_done = true;
                    break r?.and_then(|()| bail!("left the group"));
                }
                Some(assignment) = assignments.recv() => {
                    let tasks = match assignment {
                        Ok(tasks) => tasks,
                        Err(error) => break Err(error),
                    };
                    *owned.lock() = tasks.clone();
                    running.update(tasks);
                }
            }
        };
        running.stop_all().await;
        let _ = leave.send(true);
        // Even after a failed assignment, let a dynamic member send LeaveGroup.
        if !group_done {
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
        config.max_partition_fetch_bytes.min(piece),
        config.fetch_max_bytes.min(all),
    )
}

/// Follows what the container has (E-1 to E-12).
async fn watch_machine(
    machine: Arc<dyn Machine>,
    memory: Arc<Memory>,
    mut control: Control,
    buffers: impl Fn(u64) -> Result<()>,
    (scheduler, all): (Arc<Scheduler>, usize),
) -> Result<()> {
    let mut timer = tokio::time::interval(memory::EVERY);
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let (mut warned, mut first, mut threads) = (None::<Instant>, true, all);
    let mib = |bytes: u64| bytes >> 20;
    loop {
        if let Some(now) = machine
            .cpus()
            .map(|n| n.clamp(1, all))
            .filter(|n| *n != threads)
        {
            threads = now;
            scheduler.limit(threads);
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
struct Owned<T>(JoinHandle<T>);

impl<T> Future for Owned<T> {
    type Output = Result<T>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Result<T>> {
        Poll::Ready(ready!(self.0.poll_unpin(cx)).map_err(Into::into))
    }
}

impl<T> Drop for Owned<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn join_group(
    shared: Arc<Shared>,
    protocol: String,
    assignor: GroupAssignment,
    stop: watch::Receiver<bool>,
) -> Result<()> {
    let config = GroupConfig {
        group: shared.app_id.clone(),
        protocol,
        instance_id: shared.config.instance_id.clone(),
        session_timeout: shared.config.session_timeout,
        // Tasks go on during a rebalance, so whoever does not answer in time loses nothing by that.
        rebalance_timeout: shared.config.session_timeout.min(MAX_REBALANCE),
        check: shared.membership.check.clone(),
    };
    let client = shared.group_client.clone();
    let instance = config.instance_id.clone();
    let result = group::run(client, config, assignor, stop).await;
    result.with_context(|| format!("group membership failed for instance {instance:?}; check instance IDs and assignor settings"))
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

struct GroupAssignment {
    strategy: Assignor,
    tasks: Vec<TaskId>,
    owned: Arc<Mutex<Vec<TaskId>>>,
    assigned: mpsc::UnboundedSender<Result<Vec<TaskId>>>,
    membership: Arc<Membership>,
}

impl GroupAssignor for GroupAssignment {
    fn metadata(&mut self) -> Bytes {
        serde_json::to_vec(&*self.owned.lock())
            .expect("always serializable")
            .into()
    }

    fn assign(&mut self, members: &[(String, Bytes)]) -> Vec<(String, Bytes)> {
        let previous = members
            .iter()
            .map(|(id, owned)| {
                (
                    id.clone(),
                    serde_json::from_slice(owned).unwrap_or_default(),
                )
            })
            .collect();
        match self.strategy.assign(&self.tasks, &previous) {
            Ok(plan) => plan
                .into_iter()
                .map(|(id, tasks)| (id, serde_json::to_vec(&tasks).expect("serializable").into()))
                .collect(),
            Err(error) => {
                // The group callback cannot fail. Give every member an error, never a partial plan.
                // SyncGroup carries one copy per member. Bound the encoded size, including JSON escapes.
                let message = serde_json::to_vec(&format!("{error:#}")).expect("serializable");
                let error = if message.len() <= 1024 {
                    Bytes::from(message)
                } else {
                    tracing::error!("task assignment failed: {error:#}");
                    Bytes::from_static(br#""see the group leader's log for details""#)
                };
                members
                    .iter()
                    .map(|(id, _)| (id.clone(), error.clone()))
                    .collect()
            }
        }
    }

    fn assigned(&mut self, assignment: Option<Bytes>) {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Reply {
            Tasks(Vec<TaskId>),
            Error(String),
        }
        let tasks = assignment.map_or(Ok(Vec::new()), |a| {
            match serde_json::from_slice(&a).context("invalid task assignment")? {
                Reply::Tasks(tasks) => Ok(tasks),
                Reply::Error(error) => bail!("task assignment failed: {error}"),
            }
        });
        let _ = self.assigned.send(tasks);
    }

    fn confirmed(&mut self, asked: Instant) {
        self.membership.confirmed.send_replace(Some(asked));
    }
}

#[test]
fn sticky_speaks_the_original_protocol_and_bad_plans_fail_every_member() {
    let (assigned, mut answers) = mpsc::unbounded_channel();
    let task = TaskId {
        sub: "in".into(),
        partition: 0,
    };
    let mut group = GroupAssignment {
        strategy: Config::new("", "").assignor,
        tasks: vec![task.clone()],
        owned: Arc::new(Mutex::new(vec![task.clone()])),
        assigned,
        membership: Arc::default(),
    };
    let old = Bytes::from_static(br#"[{"sub":"in","partition":0}]"#);
    assert_eq!(group.metadata(), old);
    let members = vec![
        ("a".into(), Bytes::from_static(b"[]")),
        ("b".into(), old.clone()),
    ];
    assert_eq!(group.assign(&members), members);
    group.assigned(Some(old));
    assert_eq!(answers.try_recv().unwrap().unwrap(), vec![task]);

    group.assigned(None);
    assert!(answers.try_recv().unwrap().unwrap().is_empty());
    group.assigned(Some(Bytes::from_static(b"[")));
    let error = answers.try_recv().unwrap().unwrap_err();
    assert!(error.to_string().contains("invalid task assignment"));

    #[derive(Debug)]
    struct Broken;

    impl crate::TaskAssignor for Broken {
        fn id(&self) -> String {
            "broken-v1".into()
        }

        fn assign(&self, _: &[TaskId], _: &crate::Assignment) -> Result<crate::Assignment> {
            // Under 1 KiB as text, but too large once JSON escapes the newlines.
            bail!("{}", "\n".repeat(800));
        }
    }

    group.strategy = Assignor::Custom(Arc::new(Broken));
    let replies = group.assign(&members);
    assert_eq!(replies.len(), members.len());
    for ((id, reply), (expected, _)) in replies.into_iter().zip(members) {
        assert_eq!(id, expected);
        assert!(reply.len() <= 1024);
        group.assigned(Some(reply));
        let error = answers.try_recv().unwrap().unwrap_err();
        assert!(error.to_string().contains("task assignment failed"));
    }
}

/// The tasks of this instance. They keep running during a rebalance, and only those that moved away
/// are stopped. If their new owner is faster, it fences them, which is just as good.
struct Running {
    shared: Arc<Shared>,
    subs: Arc<Vec<SubTopology>>,
    tasks: BTreeMap<TaskId, (watch::Sender<bool>, Owned<()>)>,
}

impl Running {
    fn update(&mut self, assigned: Vec<TaskId>) {
        tracing::info!("assigned {} tasks", assigned.len());
        self.shared.assigned.store(assigned.len() as u32, Relaxed);
        self.tasks.retain(|_, (_, handle)| !handle.0.is_finished());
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
            self.tasks.insert(id, (stop, Owned(tokio::spawn(task))));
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
    previous: Option<Owned<()>>,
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
    let mut retry = false;
    while !*stop.borrow() {
        let got_on = Arc::new(AtomicBool::new(false));
        let run = {
            let (shared, sub) = (shared.clone(), sub.clone());
            let (id, stop, got_on) = (id.clone(), stop.clone(), got_on.clone());
            let scheduler = shared.scheduler.clone();
            let spent = shared.stats.task(&id, &sub.sources).spent.clone();
            let backlog = Arc::<Backlog>::default();
            let said = backlog.clone();
            let work = async move { task::run(shared, &sub, id, stop, got_on, said, retry).await };
            scheduler.spawn(telemetry::untraced(work), backlog, spent)
        };
        // Also a panic in the code of the user is an error here.
        let error = match run.await.flatten() {
            Ok(()) => return,
            Err(e) => e,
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
        retry = true;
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
