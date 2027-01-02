//! Ticks without any input, and those that need several calls.

use std::sync::Arc;
use std::time::Duration;

use kafstream::runtime::{Bug, Machine, Room, World};
use kafstream::{
    App, Config, Context, Map, PartitionOf, Processor, Record, Result, State, Stores, TickContext,
    Topic, Topology, Tumbling,
};
use simulation::host::Health;
use simulation::network::Wire;
use simulation::{Clocks, Cluster, Host, Sim};
use slatedb::object_store::memory::InMemory;

const IN: Topic<String, u64> = Topic::new("in");
const OUT: Topic<String, u64> = Topic::new("out");

#[derive(Stores)]
struct Shared {
    #[store(per_partition)]
    n: State<u64>,
}

#[derive(Clone, Copy)]
enum Idle {
    Nothing,
    Change,
    Send,
}

impl Processor for Idle {
    type State = Shared;
    type Key = String;
    type In<'a> = u64;
    type Out = u64;

    async fn process(
        &self,
        _: &mut Shared,
        _: Record<String, Self::In<'_>>,
        _: &mut Context<'_, u64>,
    ) -> Result<()> {
        unreachable!()
    }

    fn tick_every(&self) -> Option<Duration> {
        Some(Duration::from_millis(100))
    }

    async fn on_tick(
        &self,
        s: &mut PartitionOf<Shared>,
        cx: &mut TickContext<'_, String, u64>,
    ) -> Result<()> {
        match self {
            Self::Nothing => (),
            Self::Change => *s.n.get_or_insert_default() += 1,
            Self::Send => cx.send("report".into(), 1).await,
        }
        Ok(())
    }
}

fn run(mode: Idle, partitions: i32) -> (Arc<Cluster>, kafstream::StatsSnapshot, i64) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap();
    let answer = runtime.block_on(async {
        let sim = Sim::new(1);
        sim.calm();
        let cluster = simulation::cluster(sim.clone());
        cluster.create_topic("in", partitions);
        let wire = Wire {
            sim: sim.clone(),
            host: Arc::new(Host::new("host".into())),
            cluster: cluster.clone(),
        };
        let t = Topology::new("app");
        if partitions > 1 {
            t.on_error(kafstream::OnError::Skip);
        }
        t.stream(IN).process_with(mode).to(OUT);
        let mut config = Config::new(Cluster::address(), "unused");
        config.idle_after = Some(Duration::from_secs(2));
        let app = App::new(t, config)
            .world(World::simulated(Arc::new(wire), sim.clock(), 1))
            .object_store(Arc::new(InMemory::new()));
        let stats = app.stats();
        let start = sim.now_ms();
        let run = tokio::spawn(app.run_until(tokio::time::sleep(Duration::from_secs(20))));
        tokio::time::timeout(Duration::from_secs(40), run)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            while !cluster.is_settled() {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .unwrap();

        assert!(sim.failures().is_empty());
        (cluster, stats.snapshot(), start)
    });
    runtime.shutdown_background();
    answer
}

#[test]
fn a_foreign_key_stops_only_the_offending_partition() {
    let (cluster, snap, _) = run(Idle::Send, 2);
    let own = kafstream::runtime::partition_for(b"report", 2) as i32;
    assert!(snap.restarts >= 2);
    assert!(cluster.progress("app", "in", own).0.is_some());
    assert!(cluster.progress("app", "in", 1 - own).0.is_none());
    assert!(snap.output > 0);
    assert_eq!(cluster.read("out", own).unwrap().len() as u64, snap.output);
}

#[test]
fn idle_ticks_only_need_a_number_for_state_or_output() {
    for mode in [Idle::Nothing, Idle::Change, Idle::Send] {
        let (cluster, snap, start) = run(mode, 1);
        assert_eq!(snap.input, 0);
        assert_eq!(snap.restarts, 0);
        assert!(snap.ticks >= 2);
        let (position, meta) = cluster.progress("app", "in", 0).0.unwrap();
        assert_eq!(position, 0);
        let mut fields = meta.split(':').skip(1);
        let epoch = fields.next().unwrap().parse::<u64>().unwrap();
        assert!(fields.next().unwrap().parse::<i64>().unwrap() > start);
        assert_eq!(epoch == 0, matches!(mode, Idle::Nothing));
        assert_eq!(snap.changed_keys > 0, matches!(mode, Idle::Change));
        let records = cluster.read("out", 0).unwrap();
        assert_eq!(
            records.len() as u64,
            if matches!(mode, Idle::Send) {
                snap.ticks
            } else {
                0
            }
        );
    }
}

/// Each reminder is an entry, and one of them goes out per call.
struct Remind;

#[derive(Stores)]
struct Reminders {
    #[store(per_partition)]
    due: Map<u64, String>,
}

impl Processor for Remind {
    type State = Reminders;
    type Key = String;
    type In<'a> = u64;
    type Out = u64;

    async fn process(
        &self,
        state: &mut Reminders,
        r: Record<String, Self::In<'_>>,
        _: &mut Context<'_, u64>,
    ) -> Result<()> {
        state.due.put(&r.value, r.key().clone());
        Ok(())
    }

    fn tick_every(&self) -> Option<Duration> {
        Some(Duration::from_hours(1000))
    }

    async fn on_tick(
        &self,
        state: &mut PartitionOf<Reminders>,
        cx: &mut TickContext<'_, String, u64>,
    ) -> Result<()> {
        if let Some((n, key)) = state.due.drain(..).next().await {
            cx.send(key, n).await;
            cx.again();
        }
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
async fn drained_reminders_release_memory() {
    const COUNT: u64 = 1024;
    let sim = Sim::new(1);
    sim.calm();
    let cluster = simulation::cluster(sim.clone());
    cluster.create_topic("in", 1);
    cluster.create_topic("out", 1);
    for n in 0..COUNT {
        cluster.append("in", 0, 1, Some(b"ann"), Some(&n.to_be_bytes()));
    }
    let wire = Wire {
        sim: sim.clone(),
        host: Arc::new(Host::new("host".into())),
        cluster: cluster.clone(),
    };
    let t = Topology::new("app");
    t.stream(IN).process_with(Remind).to(OUT);
    let mut config = Config::new(Cluster::address(), "unused");
    config.apply_every = 1;
    config.idle_after = None;
    let app = App::new(t, config)
        .world(World::simulated(Arc::new(wire), sim.clock(), 1))
        .object_store(Arc::new(InMemory::new()));
    let stats = app.stats();
    app.run_until(async {
        tokio::time::sleep(Duration::from_secs(5)).await;
        let before = stats.snapshot();
        assert_eq!((before.input, before.output), (COUNT, 0));
        // Advance time past the first tick. Measure while the task still owns its stores.
        cluster.append(
            "in",
            0,
            sim.now_ms(),
            Some(b"ann"),
            Some(&COUNT.to_be_bytes()),
        );
        tokio::time::sleep(Duration::from_secs(10)).await;
        let after = stats.snapshot();
        assert_eq!((after.loaded, after.restarts), (0, 0));
        assert_eq!(after.output, COUNT + 1);
        assert!(
            after.state_bytes < before.state_bytes / 2,
            "{before:?} -> {after:?}"
        );
    })
    .await
    .unwrap();
    assert!(sim.failures().is_empty());
    let sent = cluster.read("out", 0).unwrap().into_iter();
    let numbers = sent.map(|r| u64::from_be_bytes(r.value.unwrap().try_into().unwrap()));
    assert!(numbers.eq(0..=COUNT));
}

/// The task gets one turn per second. There is a new time waiting on every turn.
struct Full;

impl Machine for Full {
    fn memory(&self, held: u64) -> Room {
        Room {
            limit: 1 << 30,
            used: (1 << 30) + held,
        }
    }
}

async fn without_room(t: Topology, records: u64) -> Vec<u64> {
    let sim = Sim::new(1);
    sim.calm();
    let cluster = Cluster::start(sim.clone());
    cluster.create_topic("in", 1);
    cluster.create_topic("out", 1);
    for i in 0..records {
        let key = format!("k{i}");
        cluster.append("in", 0, 1, Some(key.as_bytes()), Some(&i.to_be_bytes()));
    }
    let wire = Wire {
        sim: sim.clone(),
        host: Arc::new(Host::new("host".into())),
        cluster: cluster.clone(),
    };
    let mut world = World::simulated(Arc::new(wire), sim.clock(), 1).with_round(1);
    world.machine = Some(Arc::new(Full));
    let mut config = Config::new(Cluster::address(), "unused");
    config.checkpoint_interval = Duration::from_millis(200);
    config.idle_after = Some(Duration::from_secs(2));
    let app = App::new(t, config)
        .world(world)
        .object_store(Arc::new(InMemory::new()));
    let stats = app.stats();
    let run = app.run_until(tokio::time::sleep(Duration::from_secs(30)));
    tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .unwrap()
        .unwrap();
    assert!(sim.failures().is_empty());
    let stats = stats.snapshot();
    assert_eq!((stats.input, stats.restarts), (records, 0));
    cluster
        .read("out", 0)
        .unwrap()
        .into_iter()
        .map(|r| u64::from_be_bytes(r.value.unwrap().try_into().unwrap()))
        .collect()
}

#[tokio::test(start_paused = true)]
async fn small_batches_share_a_turn() {
    let t = Topology::new("app");
    let size = Duration::from_secs(1);
    t.stream(IN)
        .window(Tumbling::new(size))
        .keep(size)
        .count("counts")
        .closed_after(Duration::ZERO)
        .to(Topic::new("out"));
    // One window per batch. With a pause after each, they cannot all close in time.
    assert_eq!(without_room(t, 100).await, vec![1; 100]);
}

#[tokio::test(start_paused = true)]
async fn advancing_time_cannot_starve_an_unfinished_tick() {
    let t = Topology::new("app");
    // Another processor is due at every advance and needs a whole turn.
    t.stream(IN)
        .filter(|_| false)
        .process_with(Idle::Change)
        .for_each(|_| {});
    t.stream(IN).process_with(Remind).to(OUT);
    // Only the first advance after the records crosses a multiple for Remind.
    assert_eq!(without_room(t, 8).await, (0..8).collect::<Vec<_>>());
}

/// The process is killed while it sends reminders. Nothing else would call `on_tick` again for a long time.
fn reminders(bug: Option<Bug>) -> Vec<u64> {
    const COUNT: u64 = 100;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap();
    let answer = runtime.block_on(async {
        let sim = Sim::new(1);
        sim.calm();
        let cluster = simulation::cluster(sim.clone());
        cluster.create_topic("in", 1);
        cluster.create_topic("out", 1);
        let store = Arc::new(InMemory::new());
        let start = |name: &str| {
            let host = Arc::new(Host::new(name.into()));
            let wire = Wire {
                sim: sim.clone(),
                host: host.clone(),
                cluster: cluster.clone(),
            };
            let t = Topology::new("app");
            t.stream(IN)
                .process_with(Remind)
                .map_async(1, (), async |(), n| {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    Ok(n)
                })
                .to(OUT);
            let mut config = Config::new(Cluster::address(), "unused");
            config.checkpoint_interval = Duration::from_millis(200);
            config.session_timeout = Duration::from_secs(6);
            let world = World::simulated(Arc::new(wire), sim.clock(), 1).with_bug(bug);
            let app = App::new(t, config).world(world).object_store(store.clone());
            (host, tokio::spawn(app.run_until(std::future::pending())))
        };
        // The first one is the only one that crosses a multiple.
        let now = sim.now_ms();
        for n in 0..COUNT {
            cluster.append("in", 0, 1, Some(b"ann"), Some(&n.to_be_bytes()));
        }
        cluster.append("in", 0, now, Some(b"ann"), Some(&COUNT.to_be_bytes()));
        let (host, first) = start("first");
        let sent = || cluster.read("out", 0).unwrap().len();
        while sent() < 20 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        host.set(Health::Killed);
        first.abort();
        assert!(sent() < 50);
        let (_, second) = start("second");
        tokio::time::sleep(Duration::from_secs(60)).await;
        second.abort();
        assert!(sim.failures().is_empty());
        let value =
            |r: simulation::kafka::Seen| u64::from_be_bytes(r.value.unwrap().try_into().unwrap());
        cluster
            .read("out", 0)
            .unwrap()
            .into_iter()
            .map(value)
            .collect()
    });
    runtime.shutdown_background();
    answer
}

#[test]
fn a_tick_in_portions_goes_on_after_a_crash() {
    assert_eq!(reminders(None), (0..=100).collect::<Vec<_>>());
    let left = reminders(Some(Bug::ForgetUnfinished)).len();
    assert!(left < 50, "nobody has noticed the bug");
}
