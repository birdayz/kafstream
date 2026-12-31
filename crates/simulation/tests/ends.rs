//! What is left of an application that has ended.

use std::sync::Arc;
use std::time::Duration;

use kstreams::runtime::World;
use kstreams::{App, Config, Topic, Topology};
use simulation::host::Health;
use simulation::network::Wire;
use simulation::{Cluster, Host, Sim};
use slatedb::object_store::memory::InMemory;

const IN: Topic<String, u64> = Topic::new("in");
const OUT: Topic<String, u64> = Topic::new("out");

/// How many tokio tasks there are more than before, after an application has run and was stopped or dropped.
async fn left(stops: bool) -> usize {
    let alive = || {
        tokio::runtime::Handle::current()
            .metrics()
            .num_alive_tasks()
    };
    let sim = Sim::new(1);
    sim.calm();
    let cluster = Cluster::start(sim.clone());
    cluster.create_topic("in", 3);
    let host = Arc::new(Host::new("host".into()));
    let wire = Wire {
        sim: sim.clone(),
        host: host.clone(),
        cluster: cluster.clone(),
    };
    let before = alive();
    let t = Topology::new("app");
    let runtime = tokio::runtime::Handle::current().id();
    t.stream(IN)
        .map(move |v| {
            assert_eq!(tokio::runtime::Handle::current().id(), runtime);
            v
        })
        .count("counts")
        .to(OUT);
    let config = Config::new(Cluster::address(), "unused");
    let app = App::new(t, config)
        .world(World::simulated(Arc::new(wire), sim.clock(), 1))
        .object_store(Arc::new(InMemory::new()));
    let stats = app.stats();
    for p in 0..3 {
        cluster.append("in", p, sim.now_ms(), Some(b"a"), Some(&1u64.to_be_bytes()));
    }
    let some_time = Duration::from_secs(20);
    match stops {
        true => app.run_until(tokio::time::sleep(some_time)).await.unwrap(),
        false => {
            // Drop the application between staging a checkpoint and committing it.
            let staged = async {
                while stats.stage.quantile(1.0) == 0.0 {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            };
            tokio::select! {
                biased;
                result = app.run_until(std::future::pending()) => panic!("ended: {result:?}"),
                result = tokio::time::timeout(some_time, staged) => result.unwrap(),
            }
            assert_eq!(stats.checkpoint.quantile(1.0), 0.0);
        }
    }
    assert_eq!(stats.snapshot().input, 3);
    // Give detached checkpoints time to finish, with all connections intact.
    tokio::time::sleep(Duration::from_secs(1)).await;
    if !stops {
        assert_eq!(stats.checkpoint.quantile(1.0), 0.0, "committed after drop");
    }
    // The simulated cables stay until then.
    host.set(Health::Killed);
    tokio::time::sleep(Duration::from_secs(1)).await;
    alive().saturating_sub(before)
}

#[tokio::test(start_paused = true)]
async fn nothing_is_left_after_a_clean_stop() {
    assert_eq!(left(true).await, 0);
}

#[tokio::test(start_paused = true)]
async fn nothing_is_left_when_it_is_dropped() {
    assert_eq!(left(false).await, 0);
}
