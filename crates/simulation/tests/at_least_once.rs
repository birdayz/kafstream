//! Ordinary topics are visible before input progress. The transaction still owns state and confirmed results.

use std::sync::Arc;
use std::time::Duration;

use kafka_client::compression::KafkaCompression;
use kafka_client::fetcher::FetchConfig;
use kafka_client::producer::Producer;
use kafka_client::records::BatchBuilder;
use kafka_client::{Client, Security};
use kafstream::runtime::{Bug, World};
use kafstream::{App, Config, Guarantee, Session, Topic, Topology, Windowed};
use simulation::host::Health;
use simulation::network::Wire;
use simulation::{Clocks, Cluster, Host, Sim};
use slatedb::object_store::memory::InMemory;
use tokio::sync::Notify;
use tokio::time::{sleep, timeout};

const IN: Topic<String, u64> = Topic::new("in");
const OUT: Topic<String, u64> = Topic::new("out");
const SURE: Topic<String, u64> = Topic::new("sure");
const SECOND: Duration = Duration::from_secs(1);

struct Setup {
    seed: u64,
    sim: Arc<Sim>,
    cluster: Arc<Cluster>,
    state: Arc<InMemory>,
    apply_every: u64,
    bug: Option<Bug>,
}

impl Setup {
    fn new() -> Self {
        let s = Self::with_seed(1);
        s.sim.calm();
        s
    }

    fn with_seed(seed: u64) -> Self {
        let sim = Sim::new(seed);
        let cluster = simulation::cluster(sim.clone());
        cluster.create_topic("in", 1);
        Self {
            sim,
            seed,
            cluster,
            state: Arc::new(InMemory::new()),
            apply_every: 10,
            bug: None,
        }
    }

    fn start(&self, t: Topology, guarantee: Guarantee) -> (Arc<Host>, App) {
        let host = Arc::new(Host::new("host".into()));
        let wire = Wire {
            sim: self.sim.clone(),
            host: host.clone(),
            cluster: self.cluster.clone(),
        };
        let config = Config {
            guarantee,
            fetch: FetchConfig {
                buffered: 4,
                ..FetchConfig::default()
            },
            apply_every: self.apply_every,
            checkpoint_interval: 20 * SECOND,
            session_timeout: 6 * SECOND,
            instance_id: Some("one".into()),
            ..Config::new(Cluster::address(), "unused")
        };
        let app = App::new(t, config)
            .world(World::simulated(Arc::new(wire), self.sim.clock(), self.seed).with_bug(self.bug))
            .object_store(self.state.clone());
        (host, app)
    }

    fn send(&self, n: u64) {
        self.cluster.append(
            "in",
            0,
            self.sim.now_ms(),
            Some(b"k"),
            Some(&n.to_be_bytes()),
        );
    }

    fn values(&self, topic: &str) -> Vec<u64> {
        (0..self.cluster.partitions(topic))
            .flat_map(|p| self.cluster.read(topic, p).unwrap())
            .map(|r| u64::from_be_bytes(r.value.unwrap().try_into().unwrap()))
            .collect()
    }

    // EndTxn can return before the group and the output partitions have their markers.
    async fn settled(&self) {
        timeout(SECOND, async {
            while !self.cluster.is_settled() {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }

    fn progress(&self) -> (i64, String) {
        self.cluster.progress("app", "in", 0).0.unwrap()
    }
}

#[tokio::test(start_paused = true)]
async fn custom_fetch_still_skips_aborted_records() {
    for guarantee in [Guarantee::ExactlyOnce, Guarantee::AtLeastOnce] {
        let s = Setup::new();
        let wire = Wire {
            sim: s.sim.clone(),
            host: Arc::new(Host::new("writer".into())),
            cluster: s.cluster.clone(),
        };
        let client = Client::connect_on(
            Arc::new(wire),
            &Cluster::address(),
            "writer",
            Security::default(),
        )
        .await
        .unwrap();
        let mut writer =
            Producer::transactional(client, "writer", 60 * SECOND, KafkaCompression::None)
                .await
                .unwrap();
        let mut batch = BatchBuilder::default();
        batch.push(s.sim.now_ms(), Some(b"k"), Some(&0u64.to_be_bytes()));
        writer
            .send([(&Arc::from("in"), 0, &mut batch)])
            .await
            .unwrap();
        writer.abort().await.unwrap();
        s.settled().await;
        s.send(1);
        let (_, app) = s.start(counts(), guarantee);
        app.run_until(sleep(5 * SECOND)).await.unwrap();
        s.settled().await;
        assert_eq!(s.values("sure"), [1], "{guarantee:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn through_repartition_by_before_the_checkpoint() {
    let s = Setup::new();
    let t = Topology::new("app");
    let input = t.stream(IN);
    input
        .clone()
        .repartition_by("move", |v| v.to_string())
        .partitions(3)
        .to(OUT.with_key(|v| format!("new{v}")));
    input.clone().to(SURE).confirmed();
    input
        .clone()
        .window(Session::new(SECOND))
        .keep(10 * SECOND)
        .count("sessions")
        .to(Topic::<Windowed<String>, u64>::new("sessions"));
    input
        .count("counts")
        .group_by("groups", |k, _| k.clone())
        .count("per-group")
        .to(Topic::new("per-group"));
    let (_, app) = s.start(t, Guarantee::AtLeastOnce);
    s.send(7);
    app.run_until(async {
        sleep(5 * SECOND).await;
        assert_eq!(s.values("out"), [7]);
        let (offset, metadata) = s.progress();
        assert_eq!(offset, 0);
        assert!(metadata.starts_with("t3:0:"), "{metadata}");
        for topic in ["sure", "sessions", "app-groups-repartition"] {
            assert!(s.cluster.raw(topic, 0).unwrap().is_empty(), "{topic}");
        }
    })
    .await
    .unwrap();
    s.settled().await;
    assert_eq!(s.values("sure"), [7]);
    assert_eq!(s.values("sessions"), [1]);
    assert_eq!(
        s.cluster.read("app-groups-repartition", 0).unwrap().len(),
        1
    );
    assert_eq!(s.values("out"), [7]);
    assert!(s.progress().1.starts_with("t2:"));
    assert!(s.sim.failures().is_empty());
}

fn on_second_broker() -> String {
    (0..100)
        .map(|i| i.to_string())
        .find(|k| kafstream::runtime::partition_for(k.as_bytes(), 2) == 1)
        .unwrap()
}

/// The broker of the output is unreachable across the first checkpoint. Input, group and
/// transaction coordinators are on the other two brokers. Sending is not acknowledgement.
#[tokio::test(start_paused = true)]
async fn offsets_wait_for_the_acknowledgement() {
    let s = Setup::new();
    s.cluster.create_topic("out", 2);
    let key = on_second_broker();
    let t = Topology::new("app");
    let input = t.stream(IN);
    input.clone().to(OUT.with_key(move |_| key.clone()));
    input.to(SURE).confirmed();
    let (host, app) = s.start(t, Guarantee::AtLeastOnce);
    s.send(1);
    app.run_until(async {
        sleep(Duration::from_millis(19_800)).await;
        assert_eq!(s.values("out"), [1]);
        host.cut(1);
        s.send(2);
        sleep(SECOND).await;
        assert_eq!(s.values("out"), [1]);
        assert_eq!(s.progress().0, 0);
        assert!(s.values("sure").is_empty());
        host.mend();
        sleep(SECOND).await;
        assert_eq!(s.progress().0, 2);
        assert_eq!(s.values("out"), [1, 2]);
        assert_eq!(s.values("sure"), [1, 2]);
    })
    .await
    .unwrap();
}

#[tokio::test(start_paused = true)]
async fn ordinary_results_continue_during_a_checkpoint() {
    let s = Setup::new();
    s.cluster.create_topic("sure", 2);
    let key = on_second_broker();
    let t = Topology::new("app");
    let input = t.stream(IN);
    input.clone().to(OUT);
    input.to(SURE.with_key(move |_| key.clone())).confirmed();
    let (host, app) = s.start(t, Guarantee::AtLeastOnce);
    app.run_until(async {
        sleep(Duration::from_millis(19_500)).await;
        s.send(1);
        sleep(Duration::from_millis(400)).await;
        assert_eq!(s.values("out"), [1]);
        host.cut(1);
        // The first checkpoint waits for `sure`. The lease still covers the second record.
        sleep(SECOND).await;
        s.send(2);
        sleep(Duration::from_millis(300)).await;
        assert_eq!(s.values("out"), [1, 2]);
        assert_eq!(s.progress().0, 0);
        assert!(s.values("sure").is_empty());
        host.mend();
        sleep(SECOND).await;
        assert_eq!(s.progress().0, 1);
        assert_eq!(s.values("sure"), [1]);
    })
    .await
    .unwrap();
    s.settled().await;
    assert_eq!(s.values("sure"), [1, 2]);
}

fn counts() -> Topology {
    let t = Topology::new("app");
    let table = t.stream(IN).count("counts");
    table.changes().to(OUT);
    table.changes().to(SURE).confirmed();
    t
}

#[tokio::test(start_paused = true)]
async fn renewal_repeats_the_last_commit_and_not_the_work_in_progress() {
    for next in [Guarantee::AtLeastOnce, Guarantee::ExactlyOnce] {
        let s = Setup::new();
        let (host, first) = s.start(counts(), Guarantee::AtLeastOnce);
        s.send(1);
        let first = tokio::spawn(first.run_until(std::future::pending()));
        sleep(25 * SECOND).await;
        let last = s.progress();
        assert_eq!(last.0, 1);
        assert!(last.1.starts_with("t3:1:"), "{last:?}");
        for n in 2..=3 {
            s.send(n);
            sleep(4 * SECOND).await;
            assert_eq!(s.progress(), last);
        }
        assert_eq!(s.values("out"), [1, 2, 3]);
        assert_eq!(s.values("sure"), [1]);
        host.set(Health::Killed);
        first.abort();
        let _ = first.await;
        let (_, second) = s.start(counts(), next);
        second
            .run_until(async {
                // Even a switch to exactly once must not send early transactional records yet.
                sleep(6 * SECOND).await;
                assert_eq!(s.cluster.raw("out", 0).unwrap().len(), 3);
                sleep(12 * SECOND).await;
            })
            .await
            .unwrap();
        s.settled().await;
        assert_eq!(s.values("out"), [1, 2, 3, 2, 3]);
        assert_eq!(s.values("sure"), [1, 2, 3]);
        assert_eq!(s.progress().0, 3);
        assert!(s.progress().1.starts_with("t2:"));
        assert!(s.sim.failures().is_empty());
    }
}

#[derive(Default)]
struct Pause {
    ready: Notify,
    resume: Notify,
    stop: Notify,
}

fn forward(pause: Option<Arc<Pause>>) -> Topology {
    let t = Topology::new("app");
    let records = t.stream(IN).map_async(1, pause, async |pause, n| {
        if n == 2
            && let Some(pause) = pause
        {
            pause.ready.notify_one();
            pause.resume.notified().await;
        }
        Ok(n)
    });
    records.clone().to(OUT);
    records.to(SURE).confirmed();
    t
}

/// The old owner sent 1, but is still processing 2 when the successor starts.
async fn paused(
    s: &Setup,
) -> (
    Arc<Host>,
    Arc<Pause>,
    tokio::task::JoinHandle<kafstream::Result<()>>,
) {
    let pause = Arc::<Pause>::default();
    let (host, app) = s.start(forward(Some(pause.clone())), Guarantee::AtLeastOnce);
    let stop = pause.clone();
    let first = tokio::spawn(app.run_until(async move { stop.stop.notified().await }));
    s.send(1);
    sleep(2 * SECOND).await;
    assert_eq!(s.values("out"), [1]);
    s.send(2);
    timeout(SECOND, pause.ready.notified()).await.unwrap();
    assert!(s.progress().1.starts_with("t3:0:"));
    (host, pause, first)
}

#[tokio::test(start_paused = true)]
async fn a_replaced_owner_cannot_renew() {
    for bug in [None, Some(Bug::LocalRenewal)] {
        let mut s = Setup::new();
        s.bug = bug;
        let (host, pause, first) = paused(&s).await;
        host.set(Health::Hanging);
        s.send(3);
        s.bug = None;
        let (_, second) = s.start(forward(None), Guarantee::AtLeastOnce);
        second
            .run_until(async {
                sleep(9 * SECOND).await;
                assert_eq!(s.values("out"), [1, 1, 2, 3]);
                assert!(!first.is_finished());
                host.set(Health::Up);
                pause.stop.notify_one();
                pause.resume.notify_one();
                // Its membership or its last checkpoint can fail. The ordinary send comes first.
                let _ = timeout(5 * SECOND, first).await.unwrap().unwrap();
                sleep(SECOND).await;
                let got = s.values("out");
                match bug {
                    None => assert_eq!(got, [1, 1, 2, 3]),
                    Some(_) => assert_eq!(got, [1, 1, 2, 3, 2]),
                }
            })
            .await
            .unwrap();
        s.settled().await;
        assert_eq!(s.values("sure"), [1, 2, 3]);
        assert!(s.sim.failures().is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn a_stopping_owner_gets_time_to_finish() {
    let s = Setup::new();
    let (_, pause, first) = paused(&s).await;
    pause.stop.notify_one();
    let (_, second) = s.start(forward(None), Guarantee::AtLeastOnce);
    second
        .run_until(async {
            sleep(SECOND).await;
            assert!(!first.is_finished());
            assert!(s.progress().1.starts_with("t3:0:"));
            pause.resume.notify_one();
            timeout(SECOND, first).await.unwrap().unwrap().unwrap();
            s.settled().await;
            assert_eq!(s.progress().0, 2);
            s.send(3);
            sleep(2 * SECOND).await;
            assert_eq!(s.values("out"), [1, 2, 3]);
        })
        .await
        .unwrap();
    s.settled().await;
    assert_eq!(s.values("sure"), [1, 2, 3]);
    assert!(s.sim.failures().is_empty());
}

/// Kill the writer near a checkpoint, including while its decision is on the way. Only the
/// confirmed branch has to match exactly. Ordinary results may rewind but cannot skip a value.
#[tokio::test(start_paused = true)]
async fn no_gaps_after_a_crash() {
    for seed in 0..36 {
        let s = Setup::with_seed(seed);
        s.cluster.set_redpanda_mode(seed % 3 == 1);
        s.cluster.set_transaction_v2(seed % 3 == 2);
        let (host, app) = s.start(counts(), Guarantee::AtLeastOnce);
        let first = tokio::spawn(app.run_until(std::future::pending()));
        sleep(18 * SECOND).await;
        for n in 1..=20 {
            s.send(n);
            sleep(Duration::from_millis(80 + seed % 12 * 4)).await;
        }
        host.set(Health::Killed);
        first.abort();
        let _ = first.await;
        s.sim.calm();
        s.send(21);
        let (_, second) = s.start(counts(), Guarantee::AtLeastOnce);
        second.run_until(sleep(45 * SECOND)).await.unwrap();
        s.settled().await;
        assert_eq!(s.progress().0, 21, "seed {seed}");
        assert_eq!(
            s.values("sure"),
            (1..=21).collect::<Vec<_>>(),
            "seed {seed}"
        );
        let values = s.values("out");
        assert_eq!(values.first(), Some(&1), "seed {seed}");
        assert_eq!(values.last(), Some(&21), "seed {seed}");
        assert!(
            values.windows(2).all(|p| p[1] <= p[0] + 1),
            "seed {seed}: {values:?}"
        );
        assert!(
            s.sim.failures().is_empty(),
            "seed {seed}: {:?}",
            s.sim.failures()
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_quiet_stop_does_not_hold_up_the_next_owner() {
    let mut s = Setup::new();
    // There is nothing to apply or checkpoint when the first owner stops.
    s.apply_every = 1;
    let (_, first) = s.start(counts(), Guarantee::AtLeastOnce);
    s.send(1);
    first.run_until(sleep(25 * SECOND)).await.unwrap();
    s.settled().await;
    assert!(s.progress().1.starts_with("t2:1:"));
    let (_, second) = s.start(counts(), Guarantee::AtLeastOnce);
    s.send(2);
    second
        .run_until(async {
            timeout(5 * SECOND, async {
                while s.values("out").len() < 2 {
                    sleep(Duration::from_millis(100)).await;
                }
            })
            .await
            .unwrap();
            assert_eq!(s.values("out"), [1, 2]);
        })
        .await
        .unwrap();
    s.settled().await;
    assert_eq!(s.values("sure"), [1, 2]);
}
