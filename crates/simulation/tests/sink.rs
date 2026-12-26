//! Backpressure with a paused world and a real task, without Postgres.

use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use kstreams::runtime::World;
use kstreams::{
    App, Config, ExactlyOnceSink, Result, SinkRecord, SinkTask, SinkWriter, Topic, Topology,
    Written,
};
use simulation::network::Wire;
use simulation::{Cluster, Host, Sim};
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
    let sim = Sim::new(1);
    sim.calm();
    let cluster = Cluster::start(sim.clone());
    cluster.create_topic(INPUT.name(), 1);
    for value in 0..RECORDS {
        cluster.append(INPUT.name(), 0, 0, Some(b"key"), Some(&value.to_be_bytes()));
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
    topology.stream(INPUT).to_sink("blocked", gate.clone());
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
    let until = |check: fn(&Destination, &kstreams::Stats) -> bool| {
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
