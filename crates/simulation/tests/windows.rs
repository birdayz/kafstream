//! Windows with real tasks: what the test driver cannot show (`docs/spec/06-windows.md`).

use std::sync::Arc;
use std::time::Duration;

use kafstream::runtime::{World, partition_for};
use kafstream::{App, Config, Key, StatsSnapshot, Topic, Topology, Tumbling, Windowed};
use simulation::network::Wire;
use simulation::{Clocks, Cluster, Host, Sim};
use slatedb::object_store::memory::InMemory;

const IN: Topic<String, u64> = Topic::new("in");
const OUT: Topic<Windowed<String>, u64> = Topic::new("out");
const PARTITIONS: i32 = 3;

fn in_world<F: Future<Output = ()>>(f: impl FnOnce(Arc<Sim>, Arc<Cluster>) -> F) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap();
    runtime.block_on(async {
        let sim = Sim::new(1);
        sim.calm();
        let cluster = simulation::cluster(sim.clone());
        cluster.create_topic("in", PARTITIONS);
        f(sim, cluster).await;
    });
    runtime.shutdown_background();
}

/// Counts for some time.
async fn count(
    sim: &Arc<Sim>,
    cluster: &Arc<Cluster>,
    objects: &Arc<InMemory>,
    size: Duration,
) -> StatsSnapshot {
    let t = Topology::new("app");
    let counts = t.stream(IN).window(Tumbling::new(size)).keep(size);
    let counts = counts.count("counts");
    counts.to(OUT);
    counts.closed_after(Duration::ZERO).for_each(|_| {});
    let wire = Wire {
        sim: sim.clone(),
        host: Arc::new(Host::new("host".into())),
        cluster: cluster.clone(),
    };
    let app = App::new(t, Config::new(Cluster::address(), "unused"))
        .world(World::simulated(Arc::new(wire), sim.clock(), 1))
        .object_store(objects.clone());
    let stats = app.stats();
    let run = app.run_until(tokio::time::sleep(Duration::from_secs(20)));
    let _ = tokio::time::timeout(Duration::from_secs(60), run).await;
    stats.snapshot()
}

fn write(cluster: &Cluster, key: &str, time: i64) {
    let p = partition_for(key.as_bytes(), PARTITIONS as usize) as i32;
    cluster.append(
        "in",
        p,
        time,
        Some(key.as_bytes()),
        Some(&1u64.to_be_bytes()),
    );
}

#[test]
fn windows_of_a_key_are_in_its_partition() {
    in_world(async |sim, cluster| {
        let now = sim.now_ms();
        for i in 0..40 {
            write(&cluster, &format!("k{}", i % 8), now - 10_000 + i * 200);
        }
        count(&sim, &cluster, &Arc::default(), Duration::from_secs(1)).await;
        let mut windows = 0;
        for p in 0..PARTITIONS {
            for r in cluster.read("out", p).unwrap() {
                let window = Windowed::<String>::read(&r.key.unwrap()).unwrap();
                let of = partition_for(window.key().as_bytes(), PARTITIONS as usize);
                assert_eq!(of as i32, p, "{window:?}");
                windows += 1;
            }
        }
        assert!(windows >= 40, "{windows}");
    });
}

#[test]
fn late_records_are_counted() {
    in_world(async |sim, cluster| {
        let start = sim.now_ms() / 1000 * 1000 - 20_000;
        // The second one is late for the result, and the third one for the window.
        for time in [0, 1500, 500, 5000, 100] {
            write(&cluster, "a", start + time);
        }
        let stats = count(&sim, &cluster, &Arc::default(), Duration::from_secs(1)).await;
        assert_eq!((stats.late, stats.corrections, stats.restarts), (1, 1, 0));
        // Only the ticks of processors count.
        assert_eq!(stats.ticks, 0);
    });
}

#[test]
fn another_kind_of_window_needs_another_store() {
    in_world(async |sim, cluster| {
        let objects = Arc::default();
        let records = || (0..PARTITIONS).map(|p| cluster.read("out", p).unwrap().len());
        for i in 0..10 {
            write(&cluster, &format!("k{i}"), sim.now_ms());
        }
        let stats = count(&sim, &cluster, &objects, Duration::from_secs(1)).await;
        assert_eq!((stats.restarts, records().sum::<usize>()), (0, 10));
        // All of these would go to the old windows.
        for i in 0..10 {
            write(&cluster, &format!("k{i}"), sim.now_ms());
        }
        let stats = count(&sim, &cluster, &objects, Duration::from_secs(2)).await;
        assert!(stats.restarts > 0);
        assert_eq!(records().sum::<usize>(), 10);
        let stats = count(&sim, &cluster, &objects, Duration::from_secs(1)).await;
        assert_eq!((stats.restarts, records().sum::<usize>()), (0, 20));
    });
}
