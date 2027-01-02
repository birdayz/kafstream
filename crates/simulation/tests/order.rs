//! In which order a task reads its sources (T-6, M-7, M-10).

use std::sync::Arc;
use std::time::Duration;

use kafstream::runtime::{Bug, World, partition_for};
use kafstream::{App, Config, Json, StatsSnapshot, Topic, Topology};
use serde::{Deserialize, Serialize};
use simulation::network::Wire;
use simulation::{Clocks, Cluster, Host, Sim};
use slatedb::object_store::memory::InMemory;

#[derive(Json, Serialize, Deserialize)]
struct Padded {
    n: u64,
    padding: String,
}

const SOURCES: [Topic<String, Padded>; 3] = [Topic::new("a"), Topic::new("b"), Topic::new("c")];
const OUT: Topic<String, u64> = Topic::new("out");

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
        f(sim, cluster).await;
    });
    runtime.shutdown_background();
}

fn write(cluster: &Cluster, topic: &str, p: i32, key: &str, time: i64, size: usize) {
    let value = Padded {
        n: time as u64,
        padding: "x".repeat(size),
    };
    let value = serde_json::to_vec(&value).unwrap();
    cluster.append(topic, p, time, Some(key.as_bytes()), Some(&value));
}

fn start(
    sim: &Arc<Sim>,
    cluster: &Arc<Cluster>,
    bug: Option<Bug>,
    stateful: bool,
    for_seconds: u64,
) -> impl Future<Output = StatsSnapshot> + use<> {
    let t = Topology::new("app");
    let [a, b, c] = SOURCES.map(|topic| t.stream(topic));
    let all = a.merge(b).merge(c).map(|v| v.n);
    match stateful {
        true => drop(all.reduce("sums", |a, b| a + b).to(OUT)),
        false => {
            all.to(OUT);
        }
    }
    run(t, sim, cluster, bug, for_seconds)
}

fn run(
    t: Topology,
    sim: &Arc<Sim>,
    cluster: &Arc<Cluster>,
    bug: Option<Bug>,
    for_seconds: u64,
) -> impl Future<Output = StatsSnapshot> + use<> {
    let wire = Wire {
        sim: sim.clone(),
        host: Arc::new(Host::new("host".into())),
        cluster: cluster.clone(),
    };
    let app = App::new(t, Config::new(Cluster::address(), "unused"))
        .world(World::simulated(Arc::new(wire), sim.clock(), 1).with_bug(bug))
        .object_store(Arc::new(InMemory::new()));
    let stats = app.stats();
    async move {
        let run = app.run_until(tokio::time::sleep(Duration::from_secs(for_seconds)));
        let _ = tokio::time::timeout(Duration::from_secs(for_seconds + 60), run).await;
        stats.snapshot()
    }
}

fn times(cluster: &Cluster) -> Vec<u64> {
    let records = cluster.read("out", 0).unwrap().into_iter();
    records
        .map(|r| u64::from_be_bytes(r.value.unwrap()[..].try_into().unwrap()))
        .collect()
}

#[test]
fn records_of_several_topics_are_in_the_order_of_their_times() {
    let run = |bug| {
        let mut all = Vec::new();
        in_world(async |sim, cluster| {
            let mut random = fastrand::Rng::with_seed(1);
            let mut written = 0;
            for topic in ["a", "b", "c"] {
                cluster.create_topic(topic, 1);
                let mut time = 0;
                // Several chunks for the first two, and different speeds.
                let (n, size, step) = match topic {
                    "a" => (300, 20_000, 20),
                    "b" => (3000, 1000, 3),
                    _ => (40, 10, 100),
                };
                for _ in 0..n {
                    time += random.i64(0..step);
                    write(&cluster, topic, 0, "key", time, size);
                }
                written += n;
            }
            start(&sim, &cluster, bug, false, 30).await;
            all = times(&cluster);
            assert_eq!(all.len(), written);
        });
        all
    };
    assert!(run(None).is_sorted());
    assert!(!run(Some(Bug::AnySource)).is_sorted());
}

#[test]
fn a_table_is_read_before_records_of_the_same_time() {
    in_world(async |sim, cluster| {
        for topic in ["a", "b"] {
            cluster.create_topic(topic, 1);
        }
        // Each record finds the change that was made in the same millisecond, and not the next one.
        for i in 0..500 {
            write(&cluster, "a", 0, "key", i, 2000);
            write(&cluster, "b", 0, "key", i, 10);
        }
        let t = Topology::new("app");
        let stream = t.stream(SOURCES[0]);
        let table = t.table("table", SOURCES[1]);
        let joined = stream.left_join(&table, |v, of| of.map_or(u64::MAX, |of| of.n - v.n));
        joined.to(OUT);
        run(t, &sim, &cluster, None, 10).await;
        assert_eq!(times(&cluster), [0; 500]);
    });
}

#[test]
fn a_quiet_topic_does_not_hold_up_others() {
    in_world(async |sim, cluster| {
        for topic in ["a", "b", "c"] {
            cluster.create_topic(topic, 1);
        }
        tokio::spawn(start(&sim, &cluster, None, false, 1000));
        tokio::time::sleep(Duration::from_secs(20)).await;
        let before = times(&cluster).len();
        // If every record had to wait for a fetch of the quiet topics, this would take 250 ms for each.
        for i in 0..400 {
            write(&cluster, "a", 0, "key", i, 10);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert_eq!(times(&cluster).len() - before, 400);
        // The others go on where they are.
        write(&cluster, "b", 0, "key", 1, 10);
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert_eq!(times(&cluster).len() - before, 401);
    });
}

#[test]
fn waiting_on_a_single_source_requires_java_partitioning() {
    for key in ["b", "d"] {
        in_world(async |sim, cluster| {
            cluster.create_topic("a", 2);
            // Go past the startup sample with correctly partitioned records.
            assert_eq!(partition_for(b"a", 2), 0);
            for _ in 0..1000 {
                write(&cluster, "a", 0, "a", 1, 0);
            }
            write(&cluster, "a", 0, key, 2, 0);
            if key == "b" {
                // Only the valid miss gets an update. Reject the other before any release.
                assert_eq!(partition_for(b"b", 2), 0);
                write(&cluster, "a", 0, key, 3, 0);
            } else {
                assert_eq!(partition_for(b"d", 2), 1);
            }
            let t = Topology::new("app");
            let events = t.stream(SOURCES[0]).map(|v| v.n);
            let orders = events
                .clone()
                .filter(|n| *n == 3)
                .reduce("orders", |_, b| b);
            events
                .filter(|n| *n == 2)
                .join(orders.wait_on_miss("pending"), |v, order| v + order)
                .to(OUT);
            let stats = run(t, &sim, &cluster, None, 10).await;
            if key == "b" {
                assert_eq!(stats.restarts, 0);
                assert_eq!(times(&cluster), [5]);
            } else {
                assert!(stats.restarts > 0);
                let (offset, end) = cluster.progress("app", "a", 0);
                assert!(offset.is_none_or(|(n, _)| n < end));
            }
        });
    }
}

#[test]
fn a_topic_with_another_partitioner_is_refused() {
    for (stateful, wrong) in [(false, true), (true, false), (true, true)] {
        in_world(async |sim, cluster| {
            for topic in ["a", "b", "c"] {
                cluster.create_topic(topic, 4);
            }
            for i in 0..40 {
                let key = format!("k{i}");
                let p = partition_for(key.as_bytes(), 4) as i32;
                write(&cluster, "a", p, &key, i, 1);
                write(
                    &cluster,
                    "b",
                    if wrong { i as i32 % 4 } else { p },
                    &key,
                    i,
                    1,
                );
            }
            let stats = start(&sim, &cluster, None, stateful, 10).await;
            assert_eq!(stats.restarts > 0, stateful && wrong);
        });
    }
}
