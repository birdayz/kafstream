//! Backpressure with a paused world and a real task, without Postgres.

use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use kafstream::runtime::World;
use kafstream::{
    App, AtLeastOnceSink, Config, Delivery, ExactlyOnceSink, Failed, Result, SinkRecord, SinkTask,
    SinkWriter, Topic, Topology, Written,
};
use simulation::network::Wire;
use simulation::{Clocks, Cluster, Host, Sim};
use slatedb::object_store::memory::InMemory;
use tokio::sync::Notify;

#[derive(Default)]
struct Destination {
    /// It never says that it is a good time to write.
    reluctant: bool,
    ready: AtomicBool,
    opened: Notify,
    state: Mutex<(u64, Vec<u64>)>,
}

#[derive(Clone)]
struct Gate(Arc<Destination>);

impl ExactlyOnceSink for Gate {
    type Item = SinkRecord<String, u64>;
    type Writer = Gate;

    async fn open(&self, _: SinkTask) -> Result<Gate> {
        Ok(self.clone())
    }
}

impl SinkWriter for Gate {
    type Item = SinkRecord<String, u64>;

    async fn position(&mut self) -> Result<u64> {
        Ok(self.0.state.lock().unwrap().0)
    }

    async fn ready(&mut self) {
        if self.0.reluctant {
            std::future::pending().await
        }
    }

    async fn write(&mut self, from: u64, to: u64, items: &[Self::Item]) -> Result<Written> {
        if !self.0.ready.load(Relaxed) {
            self.0.opened.notified().await;
        }
        let mut state = self.0.state.lock().unwrap();
        if state.0 != from {
            return Ok(Written::Stale);
        }
        state.1.extend(items.iter().map(|r| r.value.unwrap()));
        state.0 = to;
        Ok(Written::Applied)
    }
}

const INPUT: Topic<String, u64> = Topic::new("in");
const RECORDS: u64 = 200;

/// An application that has `RECORDS` to send to this destination.
fn app(gate: &Gate) -> App {
    app_with(1, |topology| {
        topology.stream(INPUT).to_sink("blocked", gate.clone());
    })
}

fn app_with(keys: u64, build: impl FnOnce(&Topology)) -> App {
    let sim = Sim::new(1);
    sim.calm();
    let cluster = simulation::cluster(sim.clone());
    cluster.create_topic(INPUT.name(), 1);
    for value in 0..RECORDS {
        let key = format!("key{}", value % keys);
        let bytes = value.to_be_bytes();
        cluster.append(INPUT.name(), 0, 0, Some(key.as_bytes()), Some(&bytes));
    }
    let wire = Wire {
        sim: sim.clone(),
        host: Arc::new(Host::new("host".into())),
        cluster,
    };
    let world = World::simulated(Arc::new(wire), sim.clock(), 1)
        .with_slow(Duration::from_millis(1))
        .with_sink_backlog_bytes(1);
    let topology = Topology::new("app");
    build(&topology);
    let mut config = Config::new(Cluster::address(), "unused");
    config.checkpoint_interval = Duration::from_millis(100);
    App::new(topology, config)
        .world(world)
        .object_store(Arc::new(InMemory::new()))
}

#[tokio::test(start_paused = true)]
async fn a_full_outbox_pauses_only_until_the_sink_catches_up() {
    let gate = Gate(Arc::default());
    let app = app(&gate);
    let stats = app.stats();
    let run = tokio::spawn(app.run_until(std::future::pending()));
    let until = |check: fn(&Destination, &kafstream::Stats) -> bool| {
        let gate = gate.clone();
        let stats = stats.clone();
        async move {
            tokio::time::timeout(Duration::from_secs(30), async {
                while !check(&gate.0, &stats) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
        }
    };
    until(|_, stats| stats.snapshot().sink_backlog_bytes > 0).await;
    let before = stats.snapshot().input;
    assert!(
        (1..RECORDS).contains(&before),
        "processed {before} records before waiting"
    );
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(stats.snapshot().input, before);
    assert_eq!(gate.0.state.lock().unwrap().1.len(), 0);

    gate.0.ready.store(true, Relaxed);
    gate.0.opened.notify_one();
    until(|gate, stats| {
        gate.state.lock().unwrap().1.len() >= RECORDS as usize
            && stats.snapshot().sink_backlog_bytes == 0
    })
    .await;
    let state = gate.0.state.lock().unwrap();
    assert!(state.1.iter().copied().eq(0..RECORDS));
    assert_eq!(stats.snapshot().input, RECORDS);
    run.abort();
}

/// The state was reset, but not the destination. Its number says that new items have already arrived.
#[tokio::test(start_paused = true)]
async fn a_sink_that_is_ahead_is_an_error() {
    let gate = Gate(Arc::default());
    gate.0.ready.store(true, Relaxed);
    gate.0.state.lock().unwrap().0 = 1_000;
    let app = app(&gate);
    let stats = app.stats();
    let run = tokio::spawn(app.run_until(std::future::pending()));
    tokio::time::sleep(Duration::from_secs(20)).await;
    assert!(stats.snapshot().restarts > 0);
    assert_eq!(*gate.0.state.lock().unwrap(), (1_000, Vec::new()));
    run.abort();
}

/// A sink can wait for a good time, but only until too much is waiting.
#[tokio::test(start_paused = true)]
async fn a_sink_cannot_wait_forever() {
    let gate = Gate(Arc::new(Destination {
        reluctant: true,
        ready: AtomicBool::new(true),
        ..Default::default()
    }));
    let run = tokio::spawn(app(&gate).run_until(std::future::pending()));
    tokio::time::sleep(Duration::from_secs(20)).await;
    assert_eq!(gate.0.state.lock().unwrap().1.len(), RECORDS as usize);
    run.abort();
}

struct TimedSink {
    ready: AtomicBool,
    attempts: Mutex<Vec<usize>>,
    state: Mutex<(u64, Vec<u64>)>,
    delay: fn(usize, usize) -> Duration,
}

#[derive(Clone)]
struct Timed(Arc<TimedSink>);

impl ExactlyOnceSink for Timed {
    type Item = SinkRecord<String, u64>;
    type Writer = Timed;

    async fn open(&self, _: SinkTask) -> Result<Timed> {
        Ok(self.clone())
    }
}

impl SinkWriter for Timed {
    type Item = SinkRecord<String, u64>;

    async fn ready(&mut self) {
        if !self.0.ready.load(Relaxed) {
            std::future::pending::<()>().await;
        }
    }

    async fn position(&mut self) -> Result<u64> {
        Ok(self.0.state.lock().unwrap().0)
    }

    async fn write(&mut self, from: u64, to: u64, items: &[Self::Item]) -> Result<Written> {
        let delay = {
            let mut attempts = self.0.attempts.lock().unwrap();
            attempts.push(items.len());
            (self.0.delay)(attempts.len(), items.len())
        };
        tokio::time::sleep(delay).await;
        let mut state = self.0.state.lock().unwrap();
        if state.0 != from {
            return Ok(Written::Stale);
        }
        state.1.extend(items.iter().map(|r| r.value.unwrap()));
        state.0 = to;
        Ok(Written::Applied)
    }
}

async fn write_checkpoints(count: u64, delay: fn(usize, usize) -> Duration) -> Vec<usize> {
    let sink = Timed(Arc::new(TimedSink {
        ready: AtomicBool::new(false),
        attempts: Mutex::default(),
        state: Mutex::default(),
        delay,
    }));
    let sim = Sim::new(1);
    sim.calm();
    let cluster = simulation::cluster(sim.clone());
    cluster.create_topic(INPUT.name(), 1);
    let world = World::simulated(
        Arc::new(Wire {
            sim: sim.clone(),
            host: Arc::new(Host::new("host".into())),
            cluster: cluster.clone(),
        }),
        sim.clock(),
        1,
    );
    let store = Arc::new(InMemory::new());
    let app = || {
        let topology = Topology::new("app");
        topology.stream(INPUT).to_sink("timed", sink.clone());
        let mut config = Config::new(Cluster::address(), "unused");
        config.checkpoint_interval = Duration::from_millis(100);
        App::new(topology, config)
            .world(world.clone())
            .object_store(store.clone())
    };
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let run = tokio::spawn(app().run_until(async {
        let _ = stopped.await;
    }));
    for value in 0..count {
        cluster.append(INPUT.name(), 0, 0, Some(b"key"), Some(&value.to_be_bytes()));
        // Do not append the next record until this one's checkpoint is committed.
        tokio::time::timeout(Duration::from_secs(5), async {
            while !cluster
                .progress("app", INPUT.name(), 0)
                .0
                .is_some_and(|(offset, _)| offset == value as i64 + 1)
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }
    stop.send(()).unwrap();
    run.await.unwrap().unwrap();
    assert!(sink.0.attempts.lock().unwrap().is_empty());
    sink.0.ready.store(true, Relaxed);
    // Open with a backlog that is already complete, without racing the last dispatch.
    let app = app();
    let stats = app.stats();
    let run = tokio::spawn(app.run_until(std::future::pending()));
    tokio::time::timeout(Duration::from_secs(180), async {
        loop {
            if sink.0.state.lock().unwrap().1.len() >= count as usize
                && stats.snapshot().sink_backlog_bytes == 0
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the committed backlog should drain");
    assert!(sink.0.state.lock().unwrap().1.iter().copied().eq(0..count));
    assert_eq!(stats.snapshot().restarts, 0);
    run.abort();
    sink.0.attempts.lock().unwrap().clone()
}

#[tokio::test(start_paused = true)]
async fn times_out_then_drains_whole_checkpoints() {
    let attempts = write_checkpoints(100, |_, n| Duration::from_secs(n as u64)).await;
    assert_eq!(attempts, [100, 50, 25, 12, 6, 6, 12, 12, 24, 24, 16]);
}

#[tokio::test(start_paused = true)]
async fn one_slow_checkpoint_gets_more_time() {
    let attempts = write_checkpoints(1, |_, _| Duration::from_secs(15)).await;
    assert_eq!(attempts, [1, 1]);
}

#[tokio::test(start_paused = true)]
async fn batches_grow_again_when_the_sink_recovers() {
    let attempts = write_checkpoints(100, |attempt, n| {
        Duration::from_secs(if attempt <= 4 { n as u64 } else { 0 })
    })
    .await;
    assert_eq!(attempts, [100, 50, 25, 12, 6, 12, 24, 48, 10]);
}

#[tokio::test(start_paused = true)]
async fn high_fixed_cost_does_not_keep_batches_small() {
    let attempts = write_checkpoints(100, |attempt, n| {
        Duration::from_secs(if attempt <= 6 { 4 * n as u64 } else { 8 })
    })
    .await;
    assert_eq!(attempts, [100, 50, 25, 12, 6, 3, 1, 1, 2, 4, 8, 16, 32, 36]);
}

type Arrived = Delivery<SinkRecord<String, u64>>;

/// A system that only takes items. Some of them fail the first times.
#[derive(Clone, Default)]
struct Loose {
    calls: Arc<Mutex<Vec<usize>>>,
    arrived: Arc<Mutex<Vec<Arrived>>>,
    tries: Arc<Mutex<u64>>,
}

impl AtLeastOnceSink for Loose {
    type Item = SinkRecord<String, u64>;

    async fn write(&self, items: &[Delivery<Self::Item>]) -> Result<Vec<Failed>> {
        tokio::time::sleep(Duration::from_millis(5)).await;
        self.calls.lock().unwrap().push(items.len());
        let keys: std::collections::BTreeSet<_> = items.iter().map(|i| &i.item.key).collect();
        assert_eq!(keys.len(), items.len());
        let mut failed = Vec::new();
        for (index, item) in items.iter().enumerate() {
            let is_bad = item.item.value.unwrap() % 50 == 7;
            let mut tries = self.tries.lock().unwrap();
            *tries += u64::from(is_bad);
            if is_bad && !tries.is_multiple_of(4) {
                let error = anyhow::anyhow!("not now");
                failed.push(Failed { index, error });
                continue;
            }
            self.arrived.lock().unwrap().push(item.clone());
        }
        Ok(failed)
    }

    fn batch_items(&self) -> usize {
        3
    }
}

#[tokio::test(start_paused = true)]
async fn a_loose_sink_gets_each_key_once_in_a_batch() {
    for direct in [true, false] {
        let sink = Loose::default();
        let app = app_with(4, |topology| {
            let to = topology.stream(INPUT);
            let to = to.to_at_least_once("loose", sink.clone());
            if direct {
                to.direct();
            }
        });
        let run = tokio::spawn(app.run_until(std::future::pending()));
        tokio::time::sleep(Duration::from_secs(60)).await;
        run.abort();
        assert!(sink.calls.lock().unwrap().iter().all(|n| *n <= 3));
        let arrived = sink.arrived.lock().unwrap();
        // Without crashes, everything comes once. What failed holds up what comes after it.
        assert_eq!(arrived.len(), RECORDS as usize);
        for key in 0..4 {
            let of_key = arrived.iter().filter(|i| i.item.key == format!("key{key}"));
            let of_key: Vec<_> = of_key.map(|i| (i.version, i.item.value.unwrap())).collect();
            let sorted = of_key.is_sorted_by(|a, b| a.0 < b.0 && a.1 < b.1);
            assert!(sorted, "{of_key:?}");
        }
        let ids: std::collections::BTreeSet<_> = arrived.iter().map(|i| &i.id).collect();
        assert_eq!(ids.len(), RECORDS as usize);
        let sub = if direct { "in" } else { "loose" };
        let start = format!("app/loose/{sub}/0/");
        assert!(arrived[0].id.starts_with(&start), "{}", arrived[0].id);
    }
}
