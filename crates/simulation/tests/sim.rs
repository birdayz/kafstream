//! Whole applications in the simulated world. What a seed does changes with the code, so nothing here depends on
//! what is in a certain one. To look into a failure: `cargo run -p simulation -- --seed N`, with `SIM_TRACE=1` for
//! every step.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::Duration;

use kstreams::runtime::{Bug, World};
use kstreams::{App, Config, Topic, Topology};
use simulation::network::Wire;
use simulation::run::{Options, find_failure, run};
use simulation::{Clocks, Cluster, Host, Sim};
use slatedb::object_store::memory::InMemory;

#[test]
fn output_is_correct_after_any_faults() {
    if let Some((seed, e)) = find_failure(0..150, &Options::default()) {
        panic!("seed {seed}: {e:#}");
    }
}

#[tokio::test(start_paused = true)]
async fn static_restart_cannot_change_the_assignor() {
    use kstreams::Assignor;
    let sim = Sim::new(1);
    sim.calm();
    let cluster = simulation::cluster(sim.clone());
    cluster.create_topic("in", 1);
    let store = Arc::new(InMemory::new());
    let app = |assignor| {
        let t = Topology::new("app");
        t.stream(Topic::<String, u64>::new("in")).count("counts");
        let wire = Wire {
            sim: sim.clone(),
            host: Arc::new(Host::new("host".into())),
            cluster: cluster.clone(),
        };
        let mut config = Config::new(Cluster::address(), "unused");
        config.instance_id = Some("static".into());
        config.assignor = assignor;
        App::new(t, config)
            .world(World::simulated(Arc::new(wire), sim.clock(), 1))
            .object_store(store.clone())
    };
    let weighted = |weight| Assignor::Weighted {
        weights: [("in".into(), weight)].into(),
    };
    let timeout = Duration::from_secs(5);
    for value in 0..2u64 {
        cluster.append(
            "in",
            0,
            sim.now_ms(),
            Some(b"k"),
            Some(&value.to_be_bytes()),
        );
        let member = app(weighted(2));
        let stats = member.stats();
        member.run_until(tokio::time::sleep(timeout)).await.unwrap();
        assert_eq!(stats.snapshot().input, 1);
        for other in [Assignor::Sticky, weighted(3)] {
            let error = app(other)
                .run_until(tokio::time::sleep(timeout))
                .await
                .unwrap_err();
            assert!(
                format!("{error:#}").contains("InconsistentGroupProtocol"),
                "{error:#}"
            );
        }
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

/// SlateDB holds itself in memory until somebody closes it, and goes on with its work in the background.
#[test]
fn a_function_that_panics_leaves_no_database_behind() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap();
    runtime.block_on(async {
        let sim = Sim::new(1);
        sim.calm();
        let cluster = simulation::cluster(sim.clone());
        cluster.create_topic("in", 1);
        let tries = Arc::new(AtomicUsize::new(0));
        let t = Topology::new("app");
        let count = tries.clone();
        t.stream(Topic::<String, u64>::new("in"))
            .map(move |v| {
                count.fetch_add(1, Relaxed);
                assert_ne!(v, 1, "a mistake of the user");
                v
            })
            .count("counts")
            .to(Topic::new("out"));
        let wire = Wire {
            sim: sim.clone(),
            host: Arc::new(Host::new("host".into())),
            cluster: cluster.clone(),
        };
        // Each database has the clock.
        let clock = sim.clock();
        let app = App::new(t, Config::new(Cluster::address(), "unused"))
            .world(World::simulated(Arc::new(wire), clock.clone(), 1))
            .object_store(Arc::new(InMemory::new()));
        cluster.append("in", 0, 0, Some(b"k"), Some(&1u64.to_be_bytes()));
        let app = tokio::spawn(app.run_until(std::future::pending()));
        let mut users = Vec::new();
        for _ in 0..4 {
            tokio::time::sleep(Duration::from_secs(60)).await;
            users.push(Arc::strong_count(&clock));
        }
        // The pause gets longer (O-48).
        assert!((15..35).contains(&tries.load(Relaxed)), "{tries:?}");
        let (least, most) = (users.iter().min().unwrap(), users.iter().max().unwrap());
        assert!(most - least < 10, "{users:?}");
        app.abort();
    });
}

#[test]
fn out_of_turn_is_found() {
    is_found(Bug::OutOfTurn, 500);
}

#[test]
fn same_key_overlap_is_found() {
    is_found(Bug::SameKey, 500);
}

#[test]
fn a_commit_before_the_changes_is_found() {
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
fn old_state_that_replaces_new_is_found() {
    is_found(Bug::LoadOver, 500);
}

#[test]
fn entries_that_are_dropped_while_others_are_loaded_are_found() {
    is_found(Bug::DropWhileLoading, 2000);
}

#[test]
fn a_task_that_waits_for_memory_forever_is_found() {
    is_found(Bug::WaitForMemory, 500);
}

#[test]
fn a_checkpoint_with_open_calls_is_found() {
    let options = Options {
        bug: Some(Bug::OpenCalls),
        ..Default::default()
    };
    find_failure(0..200, &options).expect("must lose a result");
}

#[test]
fn a_late_record_in_a_result_is_found() {
    is_found(Bug::CloseLate, 200);
}

#[test]
fn forgetting_partners_too_early_is_found() {
    is_found(Bug::ForgetPairs, 200);
}

#[test]
fn values_that_were_taken_back_and_stay_are_found() {
    is_found(Bug::ForgetRepair, 200);
}

#[test]
fn a_table_that_forgets_what_it_has_not_sent_is_found() {
    is_found(Bug::ForgetUnsent, 200);
}

#[test]
fn an_old_value_that_stays_in_its_group_is_found() {
    is_found(Bug::KeepOld, 200);
}

#[test]
fn deleting_a_window_too_early_is_found() {
    is_found(Bug::DeleteEarly, 200);
}

/// A record is often faster than its schema, which has to get to all nodes of the registry.
#[test]
fn a_schema_that_is_not_everywhere_yet_and_counts_as_missing_is_found() {
    is_found(Bug::MissingAtOnce, 500);
}

#[test]
fn a_registry_that_is_away_and_counts_as_empty_is_found() {
    is_found(Bug::AwayIsMissing, 500);
}

#[test]
fn an_id_that_stays_with_another_value_is_found() {
    is_found(Bug::KeepSchemaId, 200);
}

#[test]
fn forgetting_the_time_of_a_gate_is_found() {
    is_found(Bug::IgnoreGates, 200);
}

#[test]
fn a_forgotten_idle_tick_is_found() {
    let options = Options {
        bug: Some(Bug::ForgetIdleTick),
        ..Default::default()
    };
    // It shows in ticks, windows, joins and tables that are sent less often, so there is no single message.
    let (seed, e) = find_failure(0..500, &options).expect("must miss a tick");
    let fixed = run(seed, &Options::default());
    assert!(
        fixed.is_ok(),
        "seed {seed} also fails without the bug: {e:#}"
    );
}

#[test]
fn asking_for_the_end_first_is_found() {
    time_bug(Bug::EndFirst);
}

#[test]
fn advancing_by_the_own_clock_is_found() {
    time_bug(Bug::OwnClock);
}

fn time_bug(bug: Bug) {
    let options = Options {
        bug: Some(bug),
        ..Default::default()
    };
    // A record that is late is missing in ticks, windows and joins, so there is no single message.
    let (seed, e) = find_failure(0..500, &options).expect("time must skip an unread record");
    let fixed = run(seed, &Options::default());
    assert!(
        fixed.is_ok(),
        "seed {seed} also fails without the bug: {e:#}"
    );
}

#[test]
fn an_empty_partition_commits_its_first_position_and_releases_all_readers() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap();
    runtime.block_on(async {
        const IN: Topic<String, u64> = Topic::new("in");
        let sim = Sim::new(1);
        sim.calm();
        let start = sim.now_ms();
        let cluster = simulation::cluster(sim.clone());
        cluster.create_topic("in", 32);
        for p in 0..31 {
            cluster.append("in", p, start, Some(b"key"), Some(&1u64.to_be_bytes()));
        }
        let wire = Wire {
            sim: sim.clone(),
            host: Arc::new(Host::new("host".into())),
            cluster: cluster.clone(),
        };
        let world = World::simulated(Arc::new(wire), sim.clock(), 1);
        let t = Topology::new("app");
        t.stream(IN)
            .key_by("moved", |_| "key".to_string())
            .count("counts");
        let app = App::new(t, Config::new(Cluster::address(), "unused"))
            .world(world)
            .object_store(Arc::new(InMemory::new()));
        let stats = app.stats();
        tokio::spawn(app.run_until(std::future::pending()));
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let times = stats.task_times();
            if times.len() == 64 && times.values().all(|t| t.as_millis() > start) {
                break;
            }
            assert!(sim.elapsed() < Duration::from_secs(100), "stuck: {times:?}");
        }
        let (offset, metadata) = cluster.progress("app", "in", 31).0.unwrap();
        assert_eq!(offset, 0);
        assert!(metadata.starts_with("t2:0:"), "{metadata}");
        assert_eq!(stats.snapshot().input, 62);
        assert!(sim.failures().is_empty());
    });
    runtime.shutdown_background();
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
fn forgetting_where_changes_are_is_found() {
    is_found(Bug::ForgetPlaces, 1000);
}

#[test]
#[ignore = "takes many seeds, see dev/simulate.sh"]
fn deleting_what_is_named_is_found() {
    is_found(Bug::DeleteNamed, 1000);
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
        let cluster = simulation::cluster(sim.clone());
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
                // The first slice is a guess, so it is as long as what the first request has found.
                if at > 0 {
                    longest = longest.max(sim.elapsed() - since);
                }
                (at, since) = (now, sim.elapsed());
            }
            assert!(sim.elapsed() < Duration::from_secs(600), "stuck at {at}");
        }
        longest
    });
    runtime.shutdown_background();
    longest
}

/// After the first slice, there is a checkpoint after every few records.
#[test]
fn slow_code_still_takes_checkpoints() {
    let (slices, whole) = (longest_wait(None), longest_wait(Some(Bug::WholeChunks)));
    println!("{slices:?} instead of {whole:?}");
    assert!(slices * 2 < whole, "{slices:?} instead of {whole:?}");
}
