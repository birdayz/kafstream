//! Whole applications in the simulated world. What a seed does changes with the code, so nothing here depends on
//! what is in a certain one. To look into a failure: `cargo run -p simulation -- --seed N`, with `SIM_TRACE=1` for
//! every step.

use std::sync::Arc;
use std::time::Duration;

use kstreams::runtime::{Bug, World};
use kstreams::{App, Config, Topic, Topology};
use simulation::network::Wire;
use simulation::run::{Options, find_failure, run};
use simulation::{Cluster, Host, Sim};
use slatedb::object_store::memory::InMemory;

#[test]
fn output_is_correct_after_any_faults() {
    if let Some((seed, e)) = find_failure(0..150, &Options::default()) {
        panic!("seed {seed}: {e:#}");
    }
}

#[test]
fn output_is_correct_without_faults() {
    let options = Options {
        without_faults: true,
        ..Default::default()
    };
    if let Some((seed, e)) = find_failure(0..50, &options) {
        panic!("seed {seed}: {e:#}");
    }
}

#[test]
fn the_same_seed_does_the_same() {
    for seed in 0..10 {
        let [a, b] = [(); 2].map(|()| run(seed, &Options::default()).unwrap());
        assert_eq!(a, b, "seed {seed}");
    }
    let [a, b] = [1, 2].map(|seed| run(seed, &Options::default()).unwrap());
    assert_ne!(a.trace, b.trace);
}

/// Without this, no failures could as well mean that the simulation does not see any.
fn is_found(bug: Bug, seeds: u64) {
    let options = Options {
        bug: Some(bug),
        ..Default::default()
    };
    assert!(find_failure(0..seeds, &options).is_some(), "{bug:?}");
}

#[test]
fn a_commit_before_the_redo_record_is_found() {
    is_found(Bug::CommitBeforeStage, 500);
}

#[test]
fn reading_aborted_records_is_found() {
    is_found(Bug::ReadUncommitted, 500);
}

#[test]
fn dropping_entries_too_early_is_found() {
    is_found(Bug::EvictEarly, 500);
}

#[test]
fn state_that_is_missing_without_a_word_is_found() {
    is_found(Bug::IgnoreMissing, 500);
}

#[test]
fn writing_before_kafka_commits_is_found() {
    let options = Options {
        bug: Some(Bug::SinkBeforeCommit),
        without_faults: true,
        ..Default::default()
    };
    let (_, error) =
        find_failure(0..50, &options).expect("the sink must not see an uncommitted checkpoint");
    assert!(error.to_string().contains("before Kafka"), "{error:#}");
}

#[test]
#[ignore = "takes many seeds, see dev/simulate.sh"]
fn taking_over_in_the_wrong_order_is_found() {
    is_found(Bug::ProducerFirst, 10_000);
}

/// The longest time between two commits, if the functions of the user need a second for each of 200 records.
fn longest_wait(bug: Option<Bug>) -> Duration {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap();
    let longest = runtime.block_on(async {
        const IN: Topic<String, u64> = Topic::new("in");
        const OUT: Topic<String, u64> = Topic::new("out");
        let sim = Sim::new(1);
        sim.calm();
        let cluster = Cluster::start(sim.clone());
        cluster.create_topic("in", 1);
        for i in 0..200u64 {
            cluster.append("in", 0, 0, Some(b"key"), Some(&i.to_be_bytes()));
        }
        let wire = Wire {
            sim: sim.clone(),
            host: Arc::new(Host::new("host".into())),
            cluster: cluster.clone(),
        };
        let world = World::simulated(Arc::new(wire), sim.clock(), 1)
            .with_bug(bug)
            .with_slow(Duration::from_secs(1));
        let t = Topology::new("app");
        t.stream(IN).count("count").to(OUT);
        let app = App::new(t, Config::new(Cluster::address(), "unused"))
            .world(world)
            .object_store(Arc::new(InMemory::new()));
        tokio::spawn(app.run_until(std::future::pending()));
        let (mut at, mut since, mut longest) = (0, sim.elapsed(), Duration::ZERO);
        while at < 200 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            let now = cluster.progress("app", "in", 0).0.map_or(0, |c| c.0);
            if now > at {
                longest = longest.max(sim.elapsed() - since);
                (at, since) = (now, sim.elapsed());
            }
            assert!(sim.elapsed() < Duration::from_secs(600), "stuck at {at}");
        }
        longest
    });
    runtime.shutdown_background();
    longest
}

/// The first slice is a guess. After that, there is a checkpoint after every few records.
#[test]
fn slow_code_still_takes_checkpoints() {
    let (slices, whole) = (longest_wait(None), longest_wait(Some(Bug::WholeChunks)));
    println!("{slices:?} instead of {whole:?}");
    assert!(slices * 2 < whole, "{slices:?} instead of {whole:?}");
}
