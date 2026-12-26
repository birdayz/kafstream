//! No input at all: only a tick can cause a normal checkpoint.

use std::sync::Arc;
use std::time::Duration;

use kstreams::runtime::World;
use kstreams::{
    App, Config, Context, PartitionOf, Processor, Record, Result, State, Stores, TickContext,
    Topic, Topology,
};
use simulation::network::Wire;
use simulation::{Cluster, Host, Sim};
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
    type In = u64;
    type Out = u64;

    fn process(
        &self,
        _: &mut Shared,
        _: Record<String, u64>,
        _: &mut Context<'_, u64>,
    ) -> Result<()> {
        unreachable!()
    }

    fn tick_every(&self) -> Option<Duration> {
        Some(Duration::from_millis(100))
    }

    fn on_tick(
        &self,
        s: &mut PartitionOf<Shared>,
        cx: &mut TickContext<'_, String, u64>,
    ) -> Result<()> {
        match self {
            Self::Nothing => (),
            Self::Change => *s.n.get_or_insert_default() += 1,
            Self::Send => cx.send("report".into(), 1),
        }
        Ok(())
    }
}

fn run(mode: Idle, partitions: i32) -> (Arc<Cluster>, kstreams::StatsSnapshot, i64) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap();
    let answer = runtime.block_on(async {
        let sim = Sim::new(1);
        sim.calm();
        let cluster = Cluster::start(sim.clone());
        cluster.create_topic("in", partitions);
        let wire = Wire {
            sim: sim.clone(),
            host: Arc::new(Host::new("host".into())),
            cluster: cluster.clone(),
        };
        let t = Topology::new("app");
        if partitions > 1 {
            t.on_error(kstreams::OnError::Skip);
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
    let own = kstreams::runtime::partition_for(b"report", 2) as i32;
    assert!(snap.restarts >= 2);
    assert!(cluster.progress("app", "in", own).0.is_some());
    assert!(cluster.progress("app", "in", 1 - own).0.is_none());
    assert!(snap.output > 0);
    assert_eq!(cluster.read("out", own).unwrap().len() as u64, snap.output);
}

#[test]
fn idle_ticks_only_need_a_redo_number_for_state_or_output() {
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
