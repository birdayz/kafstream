//! How many partitions the topic of a `repartition_by` has (R-14).

use std::sync::Arc;
use std::time::Duration;

use kafstream::runtime::{World, partition_for};
use kafstream::{App, Config, Topic, Topology};
use simulation::network::Wire;
use simulation::{Clocks, Cluster, Host, Sim};
use slatedb::object_store::memory::InMemory;

const IN: Topic<String, u64> = Topic::new("in");
const OUT: Topic<String, u64> = Topic::new("out");
const MOVED: &str = "app-moved-repartition";

/// Returns how many partitions the topic has in the end. All counts have to be right.
fn run(before: Option<i32>, wanted: Option<u32>) -> i32 {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap();
    let partitions = runtime.block_on(async {
        let sim = Sim::new(1);
        sim.calm();
        let cluster = simulation::cluster(sim.clone());
        cluster.create_topic("in", 2);
        if let Some(n) = before {
            cluster.create_topic(MOVED, n);
        }
        for i in 0..100u64 {
            let key = i.to_string();
            let p = partition_for(key.as_bytes(), 2) as i32;
            cluster.append("in", p, 0, Some(key.as_bytes()), Some(&i.to_be_bytes()));
        }
        let t = Topology::new("app");
        let mut moved = t
            .stream(IN)
            .repartition_by("moved", |v| format!("m{}", v % 10));
        if let Some(n) = wanted {
            moved = moved.partitions(n);
        }
        moved.count("counts").to(OUT);
        let wire = Wire {
            sim: sim.clone(),
            host: Arc::new(Host::new("host".into())),
            cluster: cluster.clone(),
        };
        let app = App::new(t, Config::new(Cluster::address(), "unused"))
            .world(World::simulated(Arc::new(wire), sim.clock(), 1))
            .object_store(Arc::new(InMemory::new()));
        let run = app.run_until(tokio::time::sleep(Duration::from_secs(20)));
        tokio::time::timeout(Duration::from_secs(60), run)
            .await
            .unwrap()
            .unwrap();
        let n = cluster.partitions(MOVED);
        let mut last = std::collections::BTreeMap::new();
        for p in 0..cluster.partitions("out") {
            for r in cluster.read("out", p).unwrap() {
                let key = r.key.unwrap();
                assert_eq!(partition_for(&key, n as usize) as i32, p);
                last.insert(
                    key,
                    u64::from_be_bytes(r.value.unwrap()[..].try_into().unwrap()),
                );
            }
        }
        assert_eq!(last.into_values().collect::<Vec<_>>(), [10; 10]);
        n
    });
    runtime.shutdown_background();
    partitions
}

#[test]
fn repartition_by_sets_the_partition_count_at_creation() {
    assert_eq!(run(None, None), 2);
    assert_eq!(run(None, Some(7)), 7);
    assert_eq!(run(None, Some(1)), 1);
}

#[test]
fn an_existing_topic_stays_as_it_is() {
    assert_eq!(run(Some(3), Some(7)), 3);
}

#[test]
fn partitions_only_after_repartition_by() {
    let error = |build: &dyn Fn(&Topology)| {
        let t = Topology::new("app");
        build(&t);
        let start = std::panic::AssertUnwindSafe(|| kafstream::testing::TestDriver::new(t));
        let panic = std::panic::catch_unwind(start).err().expect("refused");
        *panic.downcast::<String>().unwrap()
    };
    let wrong = error(&|t| {
        t.stream(IN).partitions(3).to(OUT);
    });
    assert!(wrong.contains("directly after `repartition_by`"), "{wrong}");
    let wrong = error(&|t| {
        t.stream(IN)
            .repartition_by("a", |v| *v)
            .partitions(0)
            .ignore()
    });
    assert!(wrong.contains("0 partitions"), "{wrong}");
}
