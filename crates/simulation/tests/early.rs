//! Results can be read before the checkpoint that confirms them (O-41 to O-47 in `docs/spec`).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::time::Duration;

use kafstream::runtime::{World, partition_for};
use kafstream::{App, Config, OnError, Session, Stream, Topic, Topology, Tumbling, Windowed};
use simulation::host::Health;
use simulation::network::Wire;
use simulation::{Clocks, Cluster, Host, Raw, Sim};
use slatedb::object_store::memory::InMemory;

const IN: Topic<String, u64> = Topic::new("in");
const OUT: Topic<String, u64> = Topic::new("out");
const WINDOWS: Topic<Windowed<String>, u64> = Topic::new("windows");

const CHECKPOINT: Duration = Duration::from_secs(10);

/// Runs an application, and `test` meanwhile.
fn run<F: Future<Output = ()>>(
    build: impl Fn(&Topology),
    prepare: impl Fn(&Cluster),
    test: impl FnOnce(Arc<Cluster>) -> F,
) {
    run_with(1, true, build, prepare, test);
}

fn run_with<F: Future<Output = ()>>(
    seed: u64,
    calm: bool,
    build: impl Fn(&Topology),
    prepare: impl Fn(&Cluster),
    test: impl FnOnce(Arc<Cluster>) -> F,
) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .rng_seed(tokio::runtime::RngSeed::from_bytes(&seed.to_be_bytes()))
        .build()
        .unwrap();
    runtime.block_on(async {
        let sim = Sim::new(seed);
        if calm {
            sim.calm();
        }
        let cluster = simulation::cluster(sim.clone());
        cluster.create_topic("in", 2);
        prepare(&cluster);
        let t = Topology::new("app");
        build(&t);
        let wire = Wire {
            sim: sim.clone(),
            host: Arc::new(Host::new("host".into())),
            cluster: cluster.clone(),
        };
        let config = Config {
            checkpoint_interval: CHECKPOINT,
            ..Config::new(Cluster::address(), "unused")
        };
        let app = App::new(t, config)
            .world(World::simulated(Arc::new(wire), sim.clock(), seed))
            .object_store(Arc::new(InMemory::new()));
        app.run_until(test(cluster)).await.unwrap();
    });
    runtime.shutdown_background();
}

fn send(cluster: &Cluster, key: &str, value: u64) {
    let p = partition_for(key.as_bytes(), 2) as i32;
    let key = Some(key.as_bytes());
    cluster.append("in", p, 0, key, Some(&value.to_be_bytes()));
}

/// All values in the topic, also those that are not committed.
fn early(cluster: &Cluster) -> Vec<u64> {
    let mut all = Vec::new();
    for p in 0..cluster.partitions("out") {
        for raw in cluster.raw("out", p).unwrap() {
            if let Raw::Record(_, r) = raw {
                all.push(u64::from_be_bytes(r.value.unwrap()[..].try_into().unwrap()));
            }
        }
    }
    all
}

fn committed(cluster: &Cluster) -> usize {
    let parts = 0..cluster.partitions("out");
    parts.map(|p| cluster.read("out", p).unwrap().len()).sum()
}

/// The tasks have started, and none of them has just taken a checkpoint.
async fn started(cluster: &Cluster) {
    send(cluster, "k", 0);
    while committed(cluster) == 0 {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::sleep(Duration::from_millis(1500)).await;
}

#[test]
fn a_stream_is_sent_at_once() {
    let build = |t: &Topology| {
        t.stream(IN).map(|v| v * 2).to(OUT);
    };
    run(
        build,
        |_| {},
        async |c| {
            started(&c).await;
            for i in 1..=5 {
                send(&c, "k", i);
                tokio::time::sleep(Duration::from_millis(300)).await;
                assert_eq!(early(&c).last(), Some(&(2 * i)));
            }
            assert_eq!(committed(&c), 1);
            tokio::time::sleep(CHECKPOINT).await;
            assert_eq!(committed(&c), 6);
        },
    );
}

/// The first change at once, and then the newest value once per second.
#[test]
fn a_table_is_sent_once_per_second() {
    let build = |t: &Topology| drop(t.stream(IN).count("counts").to(OUT));
    run(
        build,
        |_| {},
        async |c| {
            started(&c).await;
            send(&c, "k", 0);
            tokio::time::sleep(Duration::from_millis(300)).await;
            assert_eq!(early(&c), [1, 2]);
            for _ in 0..30 {
                send(&c, "k", 0);
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            tokio::time::sleep(Duration::from_millis(1200)).await;
            let seen = early(&c);
            assert_eq!(seen.last(), Some(&32));
            assert!((5..=7).contains(&seen.len()), "{seen:?}");
            tokio::time::sleep(CHECKPOINT).await;
            // The checkpoint has nothing to add.
            assert_eq!(early(&c), seen);
            assert_eq!(committed(&c), seen.len());
        },
    );
}

/// Many tasks write to the same partitions. An open transaction would hold up all readers.
#[test]
fn output_waits_where_others_would_have_to() {
    let build = |t: &Topology| {
        t.stream(IN).to(OUT);
    };
    let other = |c: &Cluster| c.create_topic("out", 3);
    run(build, other, async |c| {
        started(&c).await;
        send(&c, "k", 1);
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert_eq!(early(&c), [0]);
        tokio::time::sleep(CHECKPOINT).await;
        assert_eq!(early(&c), [0, 1]);
    });
}

/// The same if there are as many partitions, but the keys are not those of the tasks.
#[test]
fn output_with_other_keys_waits_too() {
    let build = |t: &Topology| {
        t.stream(IN).to(OUT.with_key(|v| format!("other {v}")));
    };
    run(
        build,
        |_| {},
        async |c| {
            started(&c).await;
            let before = early(&c).len();
            // Some of the new keys are in the partition of the task.
            for i in 1..=10 {
                send(&c, "k", i);
            }
            tokio::time::sleep(Duration::from_secs(3)).await;
            assert_eq!(early(&c).len(), before);
            tokio::time::sleep(CHECKPOINT).await;
            assert_eq!(early(&c).len(), before + 10);
        },
    );
}

/// So nobody else writes to the partition of a task.
#[test]
fn records_without_a_key_stay_in_their_partition() {
    let build = |t: &Topology| {
        t.stream(IN).to(OUT);
    };
    run(
        build,
        |_| {},
        async |c| {
            started(&c).await;
            for i in 0..10u64 {
                c.append("in", 1, 0, None, Some(&i.to_be_bytes()));
            }
            tokio::time::sleep(CHECKPOINT * 2).await;
            let without = |p| {
                let all = c.read("out", p).unwrap().into_iter();
                all.filter(|r| r.key.is_none()).count()
            };
            assert_eq!((without(0), without(1)), (0, 10));
        },
    );
}

/// 10 is confirmed, 15 and 22 are not. After the crash, a reader that knows nothing of transactions gets the 10 back.
#[test]
fn after_a_crash_the_saved_value_comes_back() {
    crash(None);
}

/// The new owner has just taken over when it cannot reach any broker for a while. It must not take that for a topic without
/// anything to repair.
#[test]
fn the_saved_value_also_comes_back_without_a_network() {
    (0..60).for_each(|ms| crash(Some(Duration::from_millis(ms))));
}

/// `cut` is how long after the takeover.
fn crash(cut: Option<Duration>) {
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
        let store = Arc::new(InMemory::new());
        let start = |name: &str| {
            let t = Topology::new("app");
            t.stream(IN)
                .aggregate("totals", |sum: &mut u64, v| *sum += v)
                .to(OUT);
            let host = Arc::new(Host::new(name.into()));
            let wire = Wire {
                sim: sim.clone(),
                host: host.clone(),
                cluster: cluster.clone(),
            };
            let config = Config {
                checkpoint_interval: CHECKPOINT,
                session_timeout: Duration::from_secs(6),
                ..Config::new(Cluster::address(), "unused")
            };
            let app = App::new(t, config)
                .world(World::simulated(Arc::new(wire), sim.clock(), 1))
                .object_store(store.clone());
            (host, tokio::spawn(app.run_until(std::future::pending())))
        };
        let (host, first) = start("first");
        cluster.append("in", 0, 0, Some(b"ann"), Some(&10u64.to_be_bytes()));
        while committed(&cluster) == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        tokio::time::sleep(Duration::from_millis(1500)).await;
        for v in [5u64, 7] {
            cluster.append("in", 0, 0, Some(b"ann"), Some(&v.to_be_bytes()));
            tokio::time::sleep(Duration::from_millis(1500)).await;
        }
        assert_eq!(early(&cluster), [10, 15, 22]);
        host.set(Health::Killed);
        first.abort();
        let (host, second) = start("second");
        if let Some(after) = cut {
            let taken_back = || {
                matches!(
                    cluster.raw("out", 0).unwrap().last(),
                    Some(Raw::Marker(false))
                )
            };
            while !taken_back() {
                tokio::time::sleep(Duration::from_micros(100)).await;
            }
            tokio::time::sleep(after).await;
            (0..3).for_each(|broker| host.cut(broker));
            tokio::time::sleep(Duration::from_secs(8)).await;
            host.mend();
        }
        tokio::time::sleep(Duration::from_secs(20)).await;
        // First the saved value, and then both records are processed again.
        let all = early(&cluster);
        assert_eq!(all[..4], [10, 15, 22, 10]);
        assert_eq!(all.last(), Some(&22));
        let sure = cluster.read("out", 0).unwrap();
        let sure: Vec<_> = sure.iter().map(|r| r.value.as_ref().unwrap()[7]).collect();
        // They never notice the crash.
        assert!(sure == [10, 15, 22] || sure == [10, 22], "{sure:?}");
        second.abort();
    });
    runtime.shutdown_background();
}

/// The simulation has found it: after the second crash, the result of a window that was not in the state any more was
/// deleted for readers that do not wait.
#[test]
fn a_window_that_is_forgotten_keeps_its_result() {
    const KEEP: Duration = Duration::from_secs(5);
    const SIZE: Duration = Duration::from_secs(1);
    forgotten(|s| {
        let table = s.window(Tumbling::new(SIZE)).keep(KEEP).count("counts");
        table.to(WINDOWS);
    });
    forgotten(|s| {
        let table = s.window(Session::new(SIZE)).keep(KEEP).count("counts");
        table.to(WINDOWS);
    });
}

fn forgotten(table: fn(Stream<'_, String, u64>)) {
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
        let store = Arc::new(InMemory::new());
        // Something from outside, so the second try is not like the first.
        let broken = Arc::new(AtomicBool::new(false));
        let start = |name: &str| {
            let t = Topology::new("app");
            t.on_error(OnError::Skip);
            let broken = broken.clone();
            let s = t.stream(IN).try_map(move |v| {
                anyhow::ensure!(v != 2 || !broken.load(Relaxed), "not now");
                Ok(v)
            });
            // The others only take the time further.
            table(s.filter(|v| *v < 10));
            let host = Arc::new(Host::new(name.into()));
            let wire = Wire {
                sim: sim.clone(),
                host: host.clone(),
                cluster: cluster.clone(),
            };
            let config = Config {
                checkpoint_interval: CHECKPOINT,
                session_timeout: Duration::from_secs(6),
                // Only the records take the time further.
                idle_after: None,
                ..Config::new(Cluster::address(), "unused")
            };
            let app = App::new(t, config)
                .world(World::simulated(Arc::new(wire), sim.clock(), 1))
                .object_store(store.clone());
            (host, tokio::spawn(app.run_until(std::future::pending())))
        };
        let send = |time: i64, v: u64| {
            cluster.append("in", 0, time, Some(b"ann"), Some(&v.to_be_bytes()));
        };
        let wait = || tokio::time::sleep(CHECKPOINT * 3);
        let results = || {
            if cluster.partitions(WINDOWS.name()) == 0 {
                return Vec::new();
            }
            let all = cluster.raw(WINDOWS.name(), 0).unwrap().into_iter();
            let all = all.filter_map(|r| match r {
                Raw::Record(_, r) => Some(r.value.map(|v| v[7])),
                Raw::Marker(_) => None,
            });
            all.collect::<Vec<_>>()
        };
        let now = sim.now_ms() / 1000 * 1000 - 20_000;
        let (host, first) = start("first");
        send(now, 1);
        wait().await;
        assert_eq!(results(), [Some(1)]);
        // The transaction gets as far as the topic, and no further.
        send(now, 2);
        let sent = async {
            while results().len() == 1 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        let sent = tokio::time::timeout(CHECKPOINT * 3, sent).await;
        sent.expect("a second result");
        host.set(Health::Killed);
        first.abort();
        broken.store(true, Relaxed);
        let (host, second) = start("second");
        wait().await;
        assert_eq!(results().last(), Some(&Some(1)));
        send(now + 15_000, 10);
        wait().await;
        host.set(Health::Killed);
        second.abort();
        let (_, third) = start("third");
        wait().await;
        assert_eq!(results().last(), Some(&Some(1)), "{:?}", results());
        third.abort();
    });
    runtime.shutdown_background();
}

/// For readers that cannot deal with values that are taken back: nothing is sent before the checkpoint.
#[test]
fn confirmed_output_waits_for_the_checkpoint() {
    let build = |t: &Topology| {
        let numbers = t.stream(IN);
        numbers.clone().to(OUT).confirmed();
        let table = numbers.count("counts");
        table.to(Topic::new("counts")).confirmed();
        table.to(Topic::new("counts-early"));
    };
    run(
        build,
        |_| {},
        async |c| {
            started(&c).await;
            send(&c, "k", 1);
            tokio::time::sleep(Duration::from_secs(3)).await;
            let records = |topic: &str| {
                let parts = 0..c.partitions(topic);
                let all = parts.flat_map(|p| c.raw(topic, p).unwrap());
                all.filter(|r| matches!(r, Raw::Record(..))).count()
            };
            assert_eq!(["out", "counts", "counts-early"].map(records), [1, 1, 2]);
            tokio::time::sleep(CHECKPOINT).await;
            assert_eq!(["out", "counts", "counts-early"].map(records), [2, 2, 2]);
        },
    );
}

/// Brokers restart one after the other, leaders move, connections break and answers get lost. For the readers, nothing
/// of that happens: no result is taken back (K-8).
#[test]
fn a_moving_cluster_takes_nothing_back() {
    for seed in 1..=100 {
        let build = |t: &Topology| {
            t.stream(IN).map(|v| v * 2).to(OUT);
        };
        run_with(
            seed,
            false,
            build,
            |_| {},
            async |c| {
                started(&c).await;
                for i in 1..=100 {
                    match i % 10 {
                        3 => c.stop_broker(i as i32 / 10 % 3),
                        6 => c.start_brokers(),
                        8 => c.move_leaders(),
                        _ => {}
                    }
                    send(&c, "k", i);
                    send(&c, "other", i);
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                tokio::time::sleep(2 * CHECKPOINT).await;
                for p in 0..2 {
                    let mut open = 0;
                    for raw in c.raw("out", p).unwrap() {
                        match raw {
                            Raw::Record(..) => open += 1,
                            Raw::Marker(true) => open = 0,
                            // A late copy of an old request can start a transaction, which is empty.
                            Raw::Marker(false) => assert_eq!(open, 0, "seed {seed}: taken back"),
                        }
                    }
                }
                let mut want: Vec<_> = (1..=100).flat_map(|i| [2 * i, 2 * i]).collect();
                want.insert(0, 0);
                let mut got = early(&c);
                got.sort_unstable();
                assert_eq!(got, want, "seed {seed}");
                assert_eq!(committed(&c), want.len(), "seed {seed}");
            },
        );
    }
}
