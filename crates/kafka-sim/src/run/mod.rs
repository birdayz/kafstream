//! Runs a plan, and writes down its history.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex, Once};
use std::task::Poll;
use std::time::Duration;

use fastrand::Rng;
use kafka_client::compression::KafkaCompression;
use kafka_client::consumer::IsolationLevel;
use kafka_client::fetcher::{FetchConfig, Fetcher};
use kafka_client::{Client, ClientConfig, Error, Result};
use kafka_protocol::messages::RequestKind;
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep, timeout};

use crate::check::{self, BOUND, Property, Violation};
use crate::faults::{self, Faults, Faulty};
use crate::history::{Content, Entry, Event, History, Logs, Outcome as End, Tp, What};
use crate::host::Health;
use crate::kafka::Raw;
use crate::network::Wire;
use crate::workload::{self, Fetch, Plan, Role};
use crate::{Cluster, Host, Sim};

mod batches;
mod consumers;
mod records;

const CODECS: [KafkaCompression; 5] = [
    KafkaCompression::None,
    KafkaCompression::Gzip,
    KafkaCompression::Snappy,
    KafkaCompression::Lz4,
    KafkaCompression::Zstd,
];

/// Tasks and connections have to be gone after this time. Requests that nobody answers are on their way until then.
const GONE: Duration = Duration::from_secs(1200);

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Stats {
    pub acknowledged: u64,
    pub refused: u64,
    pub read: u64,
    pub errors: u64,
    pub cancelled: u64,
    pub faults: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Outcome {
    pub violations: Vec<Violation>,
    pub events: Vec<Event>,
    pub logs: Logs,
    /// Steps, and a hash of every byte on the network and its time.
    pub trace: (u64, u64),
    pub simulated: Duration,
    pub stats: Stats,
}

thread_local! {
    /// Panics of tasks are not seen by anybody else.
    static PANICS: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
    static RUNNING: Cell<bool> = const { Cell::new(false) };
}

fn note_panics() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        let before = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| match RUNNING.try_with(Cell::get) {
            Ok(true) => PANICS.with(|p| p.borrow_mut().push(info.to_string())),
            _ => before(info),
        }));
    });
}

/// Runs it in simulated time, on this thread.
pub fn run(plan: &Plan) -> Outcome {
    note_panics();
    PANICS.with(|p| p.borrow_mut().clear());
    RUNNING.set(true);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .rng_seed(tokio::runtime::RngSeed::from_bytes(
            &plan.seed.to_be_bytes(),
        ))
        .build()
        .expect("a runtime");
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        runtime.block_on(simulate(plan))
    }));
    runtime.shutdown_background();
    RUNNING.set(false);
    let mut outcome = result.unwrap_or_else(|_| Outcome {
        violations: Vec::new(),
        events: Vec::new(),
        logs: Logs::default(),
        trace: (0, 0),
        simulated: Duration::ZERO,
        stats: Stats::default(),
    });
    for what in PANICS.with(|p| p.take()) {
        let property = Property::Sane;
        outcome.violations.insert(0, Violation { property, what });
    }
    outcome
}

/// The same, and makes sure that it does the same a second time.
pub fn twice(plan: &Plan) -> Outcome {
    let mut a = run(plan);
    let b = run(plan);
    if a != b {
        let differs = a.events.iter().zip(&b.events).find(|(a, b)| a != b);
        let what = match differs {
            Some((a, b)) => format!("first: {a}\nsecond: {b}"),
            None => format!(
                "the same events, but traces {:?} and {:?}",
                a.trace, b.trace
            ),
        };
        let property = Property::Repeatable;
        a.violations.insert(0, Violation { property, what });
    }
    a
}

/// Observe the sender, not the handle: a dropped producer can still append and end a transaction.
#[derive(Default)]
struct Senders(Mutex<Vec<futures::future::BoxFuture<'static, ()>>>);

impl Senders {
    fn observe(&self, host: Arc<Host>, closed: impl Future<Output = ()> + Send + 'static) {
        self.0.lock().unwrap().push(Box::pin(async move {
            // Polled after all faults end. A restart uses a different host.
            if !matches!(host.health(), Health::Killed | Health::PoweredOff) {
                closed.await;
            }
        }));
    }

    /// Called only after joining every task that can register another producer in this phase.
    async fn drain(&self) {
        let senders = std::mem::take(&mut *self.0.lock().unwrap());
        for closed in senders {
            closed.await;
        }
    }
}

#[cfg(test)]
#[tokio::test(start_paused = true)]
async fn only_live_senders_hold_the_drain() {
    use futures::{pin_mut, poll};
    let senders = Senders::default();
    for health in [Health::Killed, Health::PoweredOff] {
        let old = Arc::new(Host::new("writer".into()));
        senders.observe(old.clone(), std::future::pending());
        old.set(health);
    }
    let replacement = Arc::new(Host::new("writer".into()));
    let (tx, rx) = tokio::sync::oneshot::channel();
    senders.observe(replacement, async move { rx.await.unwrap() });
    let drain = senders.drain();
    pin_mut!(drain);
    assert!(poll!(&mut drain).is_pending());
    tx.send(()).unwrap();
    assert!(poll!(&mut drain).is_ready());
}

struct World {
    plan: Plan,
    history: Arc<History>,
    sim: Arc<Sim>,
    cluster: Arc<Cluster>,
    faults: Arc<Faults>,
    hosts: Mutex<BTreeMap<u32, Arc<Host>>>,
    /// Those that were switched off.
    off: Mutex<Vec<Arc<Host>>>,
    /// How often the process of a client was killed.
    kills: BTreeMap<u32, watch::Sender<u32>>,
    inputs: Senders,
    outputs: Senders,
    /// The ends of all partitions, when nobody writes any more.
    ends: watch::Sender<Option<BTreeMap<Tp, i64>>>,
    /// Groups have processed everything.
    processed: watch::Sender<bool>,
    replays: Mutex<consumers::replays::Replays>,
}

fn topic(t: u8) -> String {
    format!("t{t}")
}

/// What a consumer tells its group on its own, or because the application wants it.
fn commits(request: &RequestKind) -> Option<What> {
    let RequestKind::OffsetCommit(r) = request else {
        return None;
    };
    let offsets = r.topics.iter().flat_map(|t| {
        // Our topics have numbers, and get their IDs in the same order.
        let number = match t.name.0.strip_prefix('t') {
            Some(number) => number.parse().unwrap_or(u8::MAX),
            None => (t.topic_id.as_u128() as u8).wrapping_sub(1),
        };
        let parts = t.partitions.iter();
        parts.map(move |p| (Tp(number, p.partition_index), p.committed_offset))
    });
    Some(What::Commit {
        group: r.group_id.0.to_string(),
        offsets: offsets.collect(),
    })
}

fn group_name(g: u8) -> String {
    format!("group-{g}")
}

async fn simulate(plan: &Plan) -> Outcome {
    let sim = Sim::new(plan.seed);
    if !plan.chance {
        sim.calm();
    }
    let watcher = (!plan.has_faults()).then(|| {
        Arc::new(consumers::offsets::OffsetAttempts::default()) as Arc<dyn crate::kafka::Watcher>
    });
    let cluster = Cluster::start_watched(sim.clone(), watcher);
    cluster.set_transaction_v2(plan.transaction_v2);
    for (t, partitions) in plan.topics.iter().enumerate() {
        cluster.create_topic(&topic(t as u8), *partitions);
    }
    let log = {
        let sim = sim.clone();
        move |what: String| sim.log(format_args!("{what}"))
    };
    let clients = plan.clients.iter().map(|c| c.name);
    let history = Arc::new(History::default());
    let seen = {
        let history = history.clone();
        move |client: u32, request: &RequestKind| {
            if let Some(what) = commits(request) {
                history.add(client, what);
            }
        }
    };
    let w = Arc::new(World {
        plan: plan.clone(),
        history,
        faults: Arc::new(Faults::new(!plan.seed, &plan.faults, log, seen)),
        hosts: Mutex::default(),
        off: Mutex::default(),
        kills: clients.map(|c| (c, watch::Sender::new(0))).collect(),
        inputs: Senders::default(),
        outputs: Senders::default(),
        ends: watch::Sender::new(None),
        processed: watch::Sender::new(false),
        replays: Mutex::default(),
        sim: sim.clone(),
        cluster: cluster.clone(),
    });
    let tasks = || {
        tokio::runtime::Handle::current()
            .metrics()
            .num_alive_tasks()
    };
    // Let the cluster begin.
    tokio::task::yield_now().await;
    let own = tasks();
    let stuck = everybody(&w).await;
    w.history.add(0, What::Dropped);
    // Machines that were switched off are thrown away, together with the connections that nobody has closed.
    let last = w
        .hosts
        .lock()
        .expect("no panics here")
        .clone()
        .into_values();
    let before = std::mem::take(&mut *w.off.lock().expect("no panics here"));
    for h in last.chain(before) {
        if h.health() == Health::PoweredOff {
            h.set(Health::Killed);
        }
    }
    if !stuck {
        let gone = async {
            while tasks() > own || w.faults.open() > 0 {
                sleep(Duration::from_millis(100)).await;
            }
        };
        let _ = timeout(GONE, gone).await;
        let left = What::Left {
            tasks: tasks().saturating_sub(own),
            connections: w.faults.open(),
        };
        w.history.add(0, left);
    }
    let events = w.history.all();
    let logs = w.logs(stuck);
    let mut violations: Vec<_> = (sim.failures().into_iter())
        .map(|what| Violation {
            property: Property::Sane,
            what,
        })
        .collect();
    if stuck {
        // Nothing is complete.
        violations.extend(
            check::all(&events, &logs)
                .into_iter()
                .filter(|v| !matches!(v.property, Property::Groups | Property::AtMostOnce)),
        );
    } else {
        violations.extend(check::all(&events, &logs));
    }
    if !plan.has_faults() {
        violations.extend(check::no_errors(&events));
    }
    let mut stats = Stats {
        faults: w.faults.happened.load(Relaxed) as u64,
        ..Stats::default()
    };
    for e in &events {
        match &e.what {
            What::Acked(..) => stats.acknowledged += 1,
            What::Refused(_) => stats.refused += 1,
            What::Read { .. } => stats.read += 1,
            What::Returned(_, End::Err(_)) | What::Failed(_) => stats.errors += 1,
            What::Returned(_, End::Cancelled) => stats.cancelled += 1,
            _ => {}
        }
    }
    Outcome {
        violations,
        events,
        logs,
        trace: sim.trace(),
        simulated: sim.elapsed(),
        stats,
    }
}

/// From the first client to the last. Returns whether somebody waits forever.
async fn everybody(w: &Arc<World>) -> bool {
    let mut writers = JoinSet::new();
    let mut workers = JoinSet::new();
    let mut readers = JoinSet::new();
    for c in &w.plan.clients {
        let set = match c.role {
            Role::Batches(_) | Role::Records(_) => &mut writers,
            Role::Worker(_) => &mut workers,
            Role::Consumer(ref c) if c.group.is_some() => &mut workers,
            Role::Consumer(_) | Role::Reader(_) => &mut readers,
        };
        set.spawn(process(w.clone(), c.clone()));
    }
    bad_things(w).await;
    for client in w.kills.keys() {
        w.host(*client, |h| {
            h.mend();
            if h.health() == Health::Hanging {
                h.set(Health::Up);
            }
        });
    }
    w.cluster.start_brokers();
    w.faults.end();
    w.sim.calm();
    w.history.add(0, What::Calm);

    let all = async {
        while writers.join_next().await.is_some() {}
        w.inputs.drain().await;
        w.settle().await;
        let ends = w.ends();
        w.replays.lock().unwrap().start_draining();
        w.wait_for_groups(&ends).await;
        w.processed.send_replace(true);
        while workers.join_next().await.is_some() {}
        w.outputs.drain().await;
        w.settle().await;
        w.ends.send_replace(Some(w.ends()));
        while readers.join_next().await.is_some() {}
    };
    let mut count = w.history.count();
    let nothing_happens =
        async { while timeout(BOUND + BOUND / 10, count.changed()).await.is_ok() {} };
    let stuck = tokio::select! {
        biased;
        () = all => false,
        () = nothing_happens => true,
        // Something happens, but it leads to nothing.
        () = sleep(Duration::from_secs(3 * 3600)) => true,
    };
    if stuck {
        let ends = w.ends();
        let all = w.grouped().into_iter();
        let all = all.map(|((group, tp), at)| (group, tp, at, ends[&tp]));
        let behind = all.filter(|(_, _, at, end)| at < end);
        w.history.add(0, What::Stuck(behind.collect()));
    }
    stuck
}

/// Returns when they are over.
async fn bad_things(w: &Arc<World>) {
    let start = Instant::now();
    // What is over, and when.
    let mut over: Vec<(u32, faults::What)> = Vec::new();
    let mut next = w.plan.faults.iter().peekable();
    let calm = w.plan.calm_at();
    loop {
        let ends = over.iter().map(|(at, _)| *at).min().unwrap_or(calm);
        let at = next.peek().map_or(ends, |f| f.at.min(ends));
        tokio::time::sleep_until(start + Duration::from_millis(at.into())).await;
        let now = start.elapsed().as_millis() as u32;
        let mut ended = Vec::new();
        over.retain(|(at, what)| {
            let is_over = *at <= now;
            if is_over {
                ended.push(what.clone());
            }
            !is_over
        });
        for what in ended {
            match what {
                faults::What::StopBroker { .. } => w.cluster.start_brokers(),
                faults::What::Hang { client, .. } => w.host(client, |h| {
                    if h.health() == Health::Hanging {
                        h.set(Health::Up);
                    }
                }),
                faults::What::Cut { client, .. } => w.host(client, Host::mend),
                _ => {}
            }
        }
        while let Some(f) = next.next_if(|f| f.at <= now) {
            match f.what {
                faults::What::StopBroker { broker, .. } => w.cluster.stop_broker(broker),
                faults::What::MoveLeaders => w.cluster.move_leaders(),
                faults::What::Hang { client, .. } => w.host(client, |h| {
                    if h.health() == Health::Up {
                        h.set(Health::Hanging);
                    }
                }),
                faults::What::Cut { client, broker, .. } => w.host(client, |h| h.cut(broker)),
                faults::What::Kill { client, silent, .. } => {
                    let health = match silent {
                        true => Health::PoweredOff,
                        false => Health::Killed,
                    };
                    w.host(client, |h| h.set(health));
                    if let Some(kills) = w.kills.get(&client) {
                        kills.send_modify(|n| *n += 1);
                    }
                }
                faults::What::Jump { ms } => {
                    w.sim.log(format_args!("time jumps by {ms} ms"));
                    tokio::time::advance(Duration::from_millis(ms.into())).await;
                }
                faults::What::Request(_) => {}
            }
            over.push((f.end(), f.what.clone()));
        }
        if next.peek().is_none() && over.is_empty() && now >= calm {
            return;
        }
    }
}

/// The life of a client, with all of its processes.
async fn process(w: Arc<World>, c: workload::Client) {
    sleep(Duration::from_millis(c.starts.into())).await;
    let mut kills = w.kills[&c.name].subscribe();
    // A new process goes on with the next step.
    let step = AtomicUsize::new(0);
    loop {
        let killed = *kills.borrow_and_update();
        let host = Arc::new(Host::new(format!("client {}", c.name)));
        let hosts = || w.hosts.lock().expect("no panics here");
        if let Some(before) = hosts().insert(c.name, host) {
            w.off.lock().expect("no panics here").push(before);
        }
        let alive = async {
            let me = Me {
                w: w.clone(),
                name: c.name,
                rng: Arc::new(Mutex::new(Rng::with_seed(
                    w.plan.seed ^ (u64::from(c.name) << 32) ^ u64::from(killed),
                ))),
            };
            match &c.role {
                Role::Batches(b) => batches::batches(&me, b, &step).await,
                Role::Records(r) => records::records(&me, r, &step).await,
                Role::Reader(r) => batches::reader(&me, r).await,
                Role::Worker(r) => batches::worker(&me, r, &step).await,
                Role::Consumer(c) => consumers::consumer(&me, c, &step).await,
            }
        };
        tokio::select! {
            biased;
            _ = kills.changed() => {}
            () = alive => return,
        }
        w.history.add(c.name, What::Died);
        let back = w.plan.faults.iter().filter_map(|f| match f.what {
            faults::What::Kill { client, back, .. } if client == c.name => Some(back),
            _ => None,
        });
        let back = back.clone().nth(killed as usize).unwrap_or(0);
        sleep(Duration::from_millis(back.into())).await;
    }
}

impl World {
    fn host(&self, client: u32, f: impl FnOnce(&Host)) {
        let hosts = self.hosts.lock().expect("no panics here");
        if let Some(h) = hosts.get(&client) {
            f(h);
        }
    }

    fn all(&self) -> impl Iterator<Item = Tp> + '_ {
        let topics = self.plan.topics.iter().enumerate();
        topics.flat_map(|(t, n)| (0..*n).map(move |p| Tp(t as u8, p)))
    }

    /// Waits for late requests, and until all transactions have ended.
    async fn settle(&self) {
        sleep(Duration::from_secs(5)).await;
        while !self.cluster.is_settled() {
            sleep(Duration::from_millis(500)).await;
        }
    }

    fn ends(&self) -> BTreeMap<Tp, i64> {
        let end = |tp: Tp| (tp, self.cluster.progress("", &topic(tp.0), tp.1).1);
        self.all().map(end).collect()
    }

    /// The partitions that groups read.
    fn grouped(&self) -> BTreeMap<(String, Tp), i64> {
        let mut all = BTreeMap::new();
        for c in &self.plan.clients {
            let (group, topics) = match &c.role {
                Role::Worker(w) => (Some(w.group), vec![w.from]),
                Role::Consumer(c) => (c.group, c.topics.clone()),
                _ => (None, Vec::new()),
            };
            if let Some(group) = group {
                let group = group_name(group);
                for tp in self.all().filter(|tp| topics.contains(&tp.0)) {
                    let (at, end) = self.cluster.progress(&group, &topic(tp.0), tp.1);
                    if end > 0 {
                        all.insert((group.clone(), tp), at.map_or(0, |a| a.0));
                    }
                }
            }
        }
        all
    }

    async fn wait_for_groups(&self, ends: &BTreeMap<Tp, i64>) {
        while !self.replays.lock().unwrap().is_done()
            || self.grouped().iter().any(|((_, tp), at)| *at < ends[tp])
        {
            sleep(Duration::from_millis(100)).await;
        }
    }

    fn logs(&self, stuck: bool) -> Logs {
        let id = |s: &crate::kafka::Seen| Content::id(s.key.as_deref(), s.value.as_deref(), None);
        let log = |tp: Tp| {
            let raw = self
                .cluster
                .raw(&topic(tp.0), tp.1)
                .expect("it can be read");
            let read = self.cluster.read(&topic(tp.0), tp.1);
            let committed: std::collections::BTreeSet<i64> = (read.expect("it can be read").iter())
                .map(|s| s.offset)
                .collect();
            let entries = raw.into_iter().filter_map(|r| match r {
                Raw::Record(_, s) => Some(Entry {
                    offset: s.offset,
                    id: id(&s),
                    committed: committed.contains(&s.offset),
                }),
                Raw::Marker(_) => None,
            });
            (tp, entries.collect())
        };
        Logs {
            parts: self.all().map(log).collect(),
            ends: self.ends(),
            groups: if stuck {
                BTreeMap::new()
            } else {
                self.grouped()
            },
        }
    }
}

/// Polls a future at most so many times before it is dropped. That can be at any point where it waits.
async fn polled<F: Future>(f: F, times: Option<u32>) -> Option<F::Output> {
    let mut f = std::pin::pin!(f);
    let mut left = times;
    std::future::poll_fn(|cx| match f.as_mut().poll(cx) {
        Poll::Ready(r) => Poll::Ready(Some(r)),
        Poll::Pending => match &mut left {
            Some(0) => Poll::Ready(None),
            Some(n) => {
                *n -= 1;
                Poll::Pending
            }
            None => Poll::Pending,
        },
    })
    .await
}

/// A process of a client.
#[derive(Clone)]
struct Me {
    w: Arc<World>,
    name: u32,
    rng: Arc<Mutex<Rng>>,
}

/// The caller can disappear at any await, for example when a worker loses a partition.
/// Only its wait ends: the request itself may still reach the broker.
struct Call<'a> {
    me: &'a Me,
    id: u64,
    result: Option<End>,
}

impl Call<'_> {
    fn finish(mut self, result: End) {
        self.result = Some(result);
    }
}

impl Drop for Call<'_> {
    fn drop(&mut self) {
        let result = self.result.take().unwrap_or(End::Cancelled);
        self.me.add(What::Returned(self.id, result));
    }
}

impl Me {
    fn add(&self, what: What) {
        self.w.history.add(self.name, what);
    }

    fn failed(&self, what: &str, e: &Error) {
        self.add(What::Failed(format!("{what}: {e}")));
    }

    fn chance(&self, percent: u8) -> bool {
        self.rng.lock().expect("no panics here").u8(..100) < percent
    }

    fn number(&self, below: u32) -> u32 {
        self.rng.lock().expect("no panics here").u32(..below)
    }

    fn start_call(&self, name: String) -> Call<'_> {
        let call = Call {
            me: self,
            id: self.w.history.number(),
            result: None,
        };
        self.add(What::Called(call.id, name));
        call
    }

    /// `None` if it was cancelled.
    async fn call<T>(
        &self,
        name: String,
        cancel: Option<u32>,
        f: impl Future<Output = Result<T>>,
    ) -> Option<Result<T>> {
        let call = self.start_call(name);
        let result = polled(f, cancel).await;
        call.finish(outcome(&result));
        result
    }

    async fn sure<T>(&self, name: &str, f: impl Future<Output = Result<T>>) -> Result<T> {
        let result = self.call(name.into(), None, f).await;
        result.expect("nobody cancels it")
    }

    fn host(&self) -> Arc<Host> {
        self.w.hosts.lock().expect("no panics here")[&self.name].clone()
    }

    async fn connect(&self) -> Client {
        let wire = Wire {
            sim: self.w.sim.clone(),
            host: self.host(),
            cluster: self.w.cluster.clone(),
        };
        let plan = self.w.plan.clients.iter().find(|c| c.name == self.name);
        let network = Arc::new(Faulty {
            inner: Arc::new(wire),
            faults: self.w.faults.clone(),
            client: self.name,
            buffer: self.w.plan.buffer,
            clock: plan.map_or(0, |c| c.clock),
        });
        loop {
            let connect = async {
                let mut config = ClientConfig {
                    client_id: format!("client-{}", self.name),
                    network: network.clone(),
                    // Allow periodic refreshes well before the history's progress bound.
                    metadata_max_age: Duration::from_secs(30),
                    ..ClientConfig::new(&Cluster::address())
                };
                if let Some(Role::Records(records)) = plan.map(|c| &c.role) {
                    config.request_timeout =
                        Duration::from_millis(records.request_timeout_ms.into());
                }
                let client = Client::new(config)?;
                client.update_metadata(&[]).await?;
                Ok(client)
            };
            match self.sure("connect", connect).await {
                Ok(client) => return client,
                Err(_) => sleep(Duration::from_millis(200)).await,
            }
        }
    }

    fn fetcher(&self, client: &Client, f: &Fetch, read_committed: bool) -> Fetcher {
        let config = FetchConfig {
            fetch_max_wait: Duration::from_millis(f.max_wait_ms.into()),
            fetch_max_bytes: f.max_bytes,
            max_partition_fetch_bytes: f.partition_max_bytes,
            buffered: f.buffered,
            isolation_level: isolation(read_committed),
            ..FetchConfig::default()
        };
        Fetcher::new(client.clone(), config)
    }
}

fn isolation(read_committed: bool) -> IsolationLevel {
    match read_committed {
        true => IsolationLevel::ReadCommitted,
        false => IsolationLevel::ReadUncommitted,
    }
}

fn outcome<T>(result: &Option<Result<T>>) -> End {
    match result {
        Some(Ok(_)) => End::Ok,
        Some(Err(e)) => End::Err(e.to_string()),
        None => End::Cancelled,
    }
}

/// A task that ends with whoever has it.
struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}
