//! Functions that wait in the middle (`docs/spec/22-functions.md`).

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::Duration;

use bytes::BytesMut;
use kafstream::runtime::{Machine, Room, World};
use kafstream::{
    App, Config, Context, Key, Map, Processor, Record, Result, State, StatsSnapshot, Stores,
    Timestamp, Topic, Topology, Windowed,
};
use simulation::kafka::Raw;
use simulation::network::Wire;
use simulation::{Clocks, Cluster, Host, Sim};
use slatedb::object_store::memory::InMemory;

const IN: Topic<String, u64> = Topic::new("in");
const OUT: Topic<String, u64> = Topic::new("out");
const KEYS: u64 = 50;

struct Setup {
    sim: Arc<Sim>,
    cluster: Arc<Cluster>,
    state: Arc<InMemory>,
}

impl Setup {
    fn new() -> Self {
        let sim = Sim::new(1);
        sim.calm();
        let cluster = simulation::cluster(sim.clone());
        cluster.create_topic("in", 1);
        cluster.create_topic("out", 1);
        let state = Arc::new(InMemory::new());
        Setup {
            sim,
            cluster,
            state,
        }
    }

    fn input(&self, values: std::ops::Range<u64>) {
        for v in values {
            let key = format!("k{}", v % KEYS);
            let (now, value) = (self.sim.now_ms(), v.to_be_bytes());
            (self.cluster).append("in", 0, now, Some(key.as_bytes()), Some(&value));
        }
    }

    async fn run<P>(&self, processor: P, change: impl FnOnce(World) -> World) -> StatsSnapshot
    where
        P: for<'a> Processor<Key = String, In<'a> = u64, Out = u64>,
    {
        let t = Topology::new("app");
        t.stream(IN).process_with(processor).to(OUT);
        self.run_app(t, change).await
    }

    async fn run_app(&self, t: Topology, change: impl FnOnce(World) -> World) -> StatsSnapshot {
        self.run_with(t, change, Config::new(Cluster::address(), "unused"))
            .await
    }

    async fn run_with(
        &self,
        t: Topology,
        change: impl FnOnce(World) -> World,
        config: Config,
    ) -> StatsSnapshot {
        let wire = Wire {
            sim: self.sim.clone(),
            host: Arc::new(Host::new("host".into())),
            cluster: self.cluster.clone(),
        };
        let world = World::simulated(Arc::new(wire), self.sim.clock(), 1);
        let app = App::new(t, config)
            .world(change(world))
            .object_store(self.state.clone());
        let stats = app.stats();
        let some_time = tokio::time::sleep(Duration::from_secs(60));
        app.run_until(some_time).await.unwrap();
        assert!(self.sim.failures().is_empty());
        stats.snapshot()
    }
}

/// Its memory is full when the application starts, so the scan of the state ends at once. Then there is room again.
struct FullAtFirst(tokio::time::Instant);

impl Machine for FullAtFirst {
    fn memory(&self, _held: u64) -> Room {
        let is_full = self.0.elapsed() < Duration::from_secs(5);
        Room {
            limit: 1 << 30,
            used: if is_full { 1 << 30 } else { 100 << 20 },
        }
    }
}

/// Reads an entry, and another one that depends on it, and counts how often it is called.
struct Follow {
    calls: Arc<AtomicUsize>,
    done: Arc<AtomicUsize>,
}

#[derive(Stores)]
struct Links {
    next: Map<u64, u64>,
    seen: State<u64>,
}

impl Processor for Follow {
    type Key = String;
    type In<'a> = u64;
    type Out = u64;
    type State = Links;

    async fn process(
        &self,
        links: &mut Links,
        r: Record<String, Self::In<'_>>,
        cx: &mut Context<'_, u64>,
    ) -> Result<()> {
        self.calls.fetch_add(1, Relaxed);
        let seen = links.seen.get_or_insert_default();
        let mut sum = 0;
        for i in 0..*seen {
            sum += links.next.get(&i).await.copied().unwrap_or(0);
            cx.send(sum).await;
        }
        links.next.put(seen, r.value);
        *seen += 1;
        self.done.fetch_add(1, Relaxed);
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
async fn functions_run_once_also_if_their_state_is_not_in_memory() {
    let setup = Setup::new();
    let (calls, done) = (Arc::<AtomicUsize>::default(), Arc::<AtomicUsize>::default());
    let follow = || Follow {
        calls: calls.clone(),
        done: done.clone(),
    };
    setup.input(0..500);
    setup.run(follow(), |w| w).await;
    assert_eq!(calls.swap(0, Relaxed), 500);
    done.store(0, Relaxed);
    // The functions have to load what they need.
    setup.input(500..1000);
    let machine = Arc::new(FullAtFirst(tokio::time::Instant::now()));
    let small = |mut w: World| {
        w.machine = Some(machine);
        w.with_scan_pause(Duration::from_secs(1))
    };
    let stats = setup.run(follow(), small).await;
    assert_eq!((stats.input, stats.restarts), (500, 0));
    assert!(
        stats.loaded >= 10 * KEYS,
        "only {} were loaded",
        stats.loaded
    );
    assert_eq!((calls.load(Relaxed), done.load(Relaxed)), (500, 500));
    // As if everything had been in memory: each value of a key sends the sums of those before it.
    let mut expected = Vec::new();
    let mut all = vec![Vec::new(); KEYS as usize];
    for v in 0..1000 {
        let before = &mut all[(v % KEYS) as usize];
        expected.extend(before.iter().scan(0, |sum, v| {
            *sum += v;
            Some(*sum)
        }));
        before.push(v);
    }
    let got = setup.cluster.read("out", 0).unwrap().into_iter();
    let got: Vec<_> = got
        .map(|r| u64::from_be_bytes(r.value.unwrap().try_into().unwrap()))
        .collect();
    assert_eq!(got, expected);
}

#[tokio::test(start_paused = true)]
async fn borrowed_input_survives_cold_reads() {
    use buffa::HasMessageView;
    use buffa_types::Any;
    use kafstream::Value;

    struct Add;
    impl Processor for Add {
        type Key = String;
        type In<'a> = <Any as HasMessageView>::View<'a>;
        type State = Links;
        type Out = u64;

        async fn process(
            &self,
            links: &mut Links,
            r: Record<String, Self::In<'_>>,
            cx: &mut Context<'_, u64>,
        ) -> Result<()> {
            let index = r.value.type_url.parse::<u64>()?;
            let bytes: &[u8] = r.value.value;
            let old = links.next.get(&index).await.copied().unwrap_or_default();
            let total = old + u64::from_be_bytes(bytes.try_into()?);
            links.next.put(&index, total);
            cx.send(total).await;
            Ok(())
        }
    }

    let setup = Setup::new();
    let load = |offset: u64| {
        let t = Topology::new("borrowed");
        t.stream(Topic::<String, Any>::new("in"))
            .process_with(Add)
            .to(OUT);
        for i in 0..KEYS {
            let mut raw = BytesMut::new();
            Any {
                type_url: i.to_string(),
                value: (i + offset).to_be_bytes().to_vec().into(),
                ..Default::default()
            }
            .write(&mut raw);
            setup.cluster.append(
                "in",
                0,
                setup.sim.now_ms(),
                Some(format!("k{i}").as_bytes()),
                Some(&raw),
            );
        }
        t
    };
    setup.run_app(load(1), |w| w).await;
    let machine = Arc::new(FullAtFirst(tokio::time::Instant::now()));
    let stats = setup
        .run_app(load(100), |mut w| {
            w.machine = Some(machine);
            w.with_scan_pause(Duration::from_secs(1))
        })
        .await;
    assert_eq!((stats.input, stats.restarts), (KEYS, 0));
    assert!(stats.loaded >= KEYS);
    let got: Vec<_> = setup
        .cluster
        .read("out", 0)
        .unwrap()
        .into_iter()
        .map(|r| u64::from_be_bytes(r.value.unwrap().try_into().unwrap()))
        .collect();
    let expected: Vec<_> = (1..=KEYS).chain((0..KEYS).map(|i| 2 * i + 101)).collect();
    assert_eq!(got, expected);
}

/// Sends more than may wait, and looks how much of it has arrived before it ends.
struct Much {
    ordinary: bool,
    cluster: Arc<Cluster>,
    arrived: Arc<AtomicUsize>,
}

#[derive(Stores)]
struct Nothing {
    n: State<u64>,
}

#[test]
fn null_and_empty_headers_stay_different() -> Result<()> {
    use kafka_client::compression::KafkaCompression;
    use kafka_client::records::{BatchBuilder, Stamp, batches};
    use kafka_protocol::records::RecordBatchDecoder;
    use kafstream::testing::TestDriver;

    struct Forward;
    impl Processor for Forward {
        type Key = String;
        type In<'a> = u64;
        type Out = u64;
        type State = Nothing;

        async fn process(
            &self,
            _: &mut Nothing,
            r: Record<String, Self::In<'_>>,
            cx: &mut Context<'_, u64>,
        ) -> Result<()> {
            cx.send(r.value).await;
            Ok(())
        }
    }
    let mut batch = BatchBuilder::default();
    let mut headers = kafstream::Headers::new();
    headers.append("empty", []);
    headers.append("flag", []);
    batch.push_with(0, None, None, headers.as_ref());
    let mut raw = batch.finish(KafkaCompression::None, Stamp::NONE)?.to_vec();
    // Kafka encodes a null value as length -1 (zigzag 1), not length 0.
    *raw.last_mut().unwrap() = 1;
    let crc = crc32c::crc32c(&raw[21..]);
    raw[17..21].copy_from_slice(&crc.to_be_bytes());
    let mut r = Record::new("k", 1u64);
    r.headers = batches(raw.into())?[0]
        .records(&mut Vec::new())?
        .next()
        .unwrap()?
        .headers
        .into();
    r.headers.append("unrelated", []);
    r.headers.remove("unrelated");
    let t = Topology::new("app");
    t.stream(IN).process_with(Forward).to(OUT);
    let mut driver = TestDriver::new(t);
    driver.send_record(IN, r);
    let got = driver.received_records(OUT);
    batch.push_with(0, None, None, got[0].headers.as_ref());
    let mut data = batch.finish(KafkaCompression::None, Stamp::NONE)?;
    let decoded = RecordBatchDecoder::decode(&mut data)?;
    let fields: Vec<_> = decoded.records[0]
        .headers
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_deref()))
        .collect();
    assert_eq!(fields, [("empty", Some(&b""[..])), ("flag", None)]);
    Ok(())
}

/// Two different Kafka keys become one state slot after without_window().
#[tokio::test(start_paused = true)]
async fn windows_of_the_same_key_do_not_overlap() {
    struct Count;
    impl Processor for Count {
        type Key = String;
        type In<'a> = u64;
        type Out = u64;
        type State = Nothing;

        async fn process(
            &self,
            state: &mut Nothing,
            _: Record<String, Self::In<'_>>,
            cx: &mut Context<'_, u64>,
        ) -> Result<()> {
            let n = state.n.get_or_insert_default();
            *n += 1;
            tokio::time::sleep(Duration::from_millis(10)).await;
            cx.send(*n).await;
            Ok(())
        }
    }

    let setup = Setup::new();
    let input = |i| {
        let mut key = BytesMut::new();
        let time = Timestamp::from_millis;
        Windowed::<String>::new("k", time(i), time(i + 1)).write(&mut key);
        setup.cluster.append(
            "in",
            0,
            setup.sim.now_ms(),
            Some(&key),
            Some(&1u64.to_be_bytes()),
        );
    };
    let topology = || {
        let t = Topology::new("app");
        t.stream(Topic::<Windowed<String>, u64>::new("in"))
            .without_window()
            .process_with(Count)
            .to(OUT);
        t
    };
    input(0);
    setup.run_app(topology(), |w| w).await;
    // During the scan the task can run functions for different keys at the same time.
    (1..10).for_each(input);
    let stats = setup
        .run_app(topology(), |w| w.with_scan_pause(Duration::from_secs(10)))
        .await;
    assert_eq!((stats.input, stats.restarts), (9, 0));
    let got: Vec<_> = setup
        .cluster
        .read("out", 0)
        .unwrap()
        .into_iter()
        .map(|r| u64::from_be_bytes(r.value.unwrap().try_into().unwrap()))
        .collect();
    assert_eq!(got, (1..=10).collect::<Vec<_>>());
}

impl Processor for Much {
    type Key = String;
    type In<'a> = u64;
    type Out = u64;
    type State = Nothing;

    async fn process(
        &self,
        _: &mut Nothing,
        _: Record<String, Self::In<'_>>,
        cx: &mut Context<'_, u64>,
    ) -> Result<()> {
        for n in 0..10_000 {
            if self.ordinary && n == 5_000 {
                // The second half needs a new lease, still inside this callback.
                tokio::time::sleep(Duration::from_secs(4)).await;
            }
            cx.send(n).await;
        }
        let records = if self.ordinary {
            self.cluster.read("out", 0)?.len()
        } else {
            let sent = self.cluster.raw("out", 0)?;
            sent.iter().filter(|r| matches!(r, Raw::Record(..))).count()
        };
        self.arrived.store(records, Relaxed);
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
async fn sending_waits_if_too_much_is_on_its_way() {
    use kafstream::Guarantee;
    for guarantee in [Guarantee::ExactlyOnce, Guarantee::AtLeastOnce] {
        let setup = Setup::new();
        setup.input(0..1);
        let arrived = Arc::<AtomicUsize>::default();
        let much = Much {
            ordinary: guarantee == Guarantee::AtLeastOnce,
            cluster: setup.cluster.clone(),
            arrived: arrived.clone(),
        };
        let t = Topology::new("app");
        t.stream(IN).process_with(much).to(OUT);
        let config = Config {
            guarantee,
            ..Config::new(Cluster::address(), "unused")
        };
        let stats = setup
            .run_with(t, |w| w.with_batch_bytes(4096), config)
            .await;
        assert_eq!(stats.restarts, 0);
        let arrived = arrived.load(Relaxed);
        assert!(arrived > 5_000, "only {arrived} have arrived");
        assert_eq!(setup.cluster.read("out", 0).unwrap().len(), 10_000);
    }
}
#[tokio::test(start_paused = true)]
async fn aliases_cannot_share_a_map() {
    struct Increment;
    impl Processor for Increment {
        type Key = ();
        type In<'a> = u64;
        type Out = u64;
        type State = Links;

        async fn process(
            &self,
            state: &mut Links,
            _: Record<(), Self::In<'_>>,
            cx: &mut Context<'_, u64>,
        ) -> Result<()> {
            let n = state.next.get(&0).await.copied().unwrap_or_default();
            tokio::time::sleep(Duration::from_millis(10)).await;
            state.next.put(&0, n + 1);
            cx.send(n + 1).await;
            Ok(())
        }
    }
    let setup = Setup::new();
    let topology = || {
        let t = Topology::new("app");
        t.on_error(kafstream::OnError::Skip);
        t.stream(Topic::<(), u64>::new("in"))
            .process_with(Increment)
            .to(Topic::new("out"));
        t
    };
    let value = 1u64.to_be_bytes();
    setup
        .cluster
        .append("in", 0, setup.sim.now_ms(), Some(b""), Some(&value));
    setup.run_app(topology(), |w| w).await;
    let mut batch = kafka_client::records::BatchBuilder::default();
    for key in [&b"a"[..], b"b", b""] {
        batch.push(setup.sim.now_ms(), Some(key), Some(&value));
    }
    setup.cluster.append_batch("in", 0, batch);
    let stats = setup
        .run_app(topology(), |w| w.with_scan_pause(Duration::from_secs(10)))
        .await;
    assert_eq!((stats.failed, stats.input, stats.restarts), (2, 3, 0));
    let got: Vec<_> = setup
        .cluster
        .read("out", 0)
        .unwrap()
        .into_iter()
        .map(|r| u64::from_be_bytes(r.value.unwrap().try_into().unwrap()))
        .collect();
    assert_eq!(got, [1, 2]);
}

#[tokio::test(start_paused = true)]
async fn confirmed_batches_wait_even_on_failure() {
    struct FailOnce(Arc<Cluster>, AtomicUsize);
    impl Processor for FailOnce {
        type Key = String;
        type In<'a> = u64;
        type Out = u64;
        type State = Nothing;

        async fn process(
            &self,
            _: &mut Nothing,
            _: Record<String, Self::In<'_>>,
            cx: &mut Context<'_, u64>,
        ) -> Result<()> {
            for i in 0..2000 {
                cx.send(i).await;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert!(
                !self
                    .0
                    .raw("out", 0)?
                    .iter()
                    .any(|r| matches!(r, Raw::Record(..)))
            );
            anyhow::ensure!(self.1.fetch_add(1, Relaxed) > 0, "try again");
            Ok(())
        }
    }
    let setup = Setup::new();
    setup.input(0..1);
    let t = Topology::new("app");
    t.stream(IN)
        .process_with(FailOnce(setup.cluster.clone(), AtomicUsize::new(0)))
        .to(OUT)
        .confirmed();
    let stats = setup.run_app(t, |w| w.with_batch_bytes(4096)).await;
    assert_eq!((stats.input, stats.restarts), (1, 1));
    let rows = setup.cluster.read("out", 0).unwrap();
    let sent = rows
        .into_iter()
        .map(|r| u64::from_be_bytes(r.value.unwrap().try_into().unwrap()));
    assert!(sent.eq(0..2000));
}

#[tokio::test(start_paused = true)]
async fn dedupe_rejects_an_alias() {
    struct Delay(tokio::sync::Notify);
    impl Processor for Delay {
        type Key = ();
        type In<'a> = u64;
        type Out = u64;
        type State = Nothing;

        async fn process(
            &self,
            state: &mut Nothing,
            r: Record<(), Self::In<'_>>,
            cx: &mut Context<'_, u64>,
        ) -> Result<()> {
            if r.value == 0 {
                // Keep the scan open even after the dedupe entry expires.
                *state.n = Some(0);
            } else if r.value == 1 {
                tokio::time::timeout(Duration::from_secs(1), self.0.notified())
                    .await
                    .expect("the two records must overlap");
            }
            cx.send(r.value).await;
            if r.value == 2 {
                self.0.notify_one();
            }
            Ok(())
        }
    }
    let setup = Setup::new();
    let topology = || {
        let t = Topology::new("app");
        t.on_error(kafstream::OnError::Skip);
        t.stream(Topic::<(), u64>::new("in"))
            .process_with(Delay(Default::default()))
            .dedupe_by("ids", Duration::from_secs(30), |v| u64::from(*v != 0))
            .to(Topic::new("out"));
        t
    };
    setup
        .cluster
        .append("in", 0, 1000, Some(b""), Some(&0u64.to_be_bytes()));
    setup.run_app(topology(), |w| w).await;
    let mut batch = kafka_client::records::BatchBuilder::default();
    // Both decode as (), but only the first is canonical. The second must not claim its ID.
    batch.push(1000, Some(b""), Some(&1u64.to_be_bytes()));
    batch.push(1000, Some(b"alias"), Some(&2u64.to_be_bytes()));
    setup.cluster.append_batch("in", 0, batch);
    let stats = setup
        .run_app(topology(), |w| w.with_scan_pause(Duration::from_secs(10)))
        .await;
    assert_eq!((stats.failed, stats.input, stats.restarts), (1, 2, 0));
    let got: Vec<_> = setup
        .cluster
        .read("out", 0)
        .unwrap()
        .into_iter()
        .map(|r| u64::from_be_bytes(r.value.unwrap().try_into().unwrap()))
        .collect();
    assert_eq!(got, [0, 1]);
}

#[tokio::test(start_paused = true)]
async fn a_cancelled_change_cannot_be_skipped() {
    struct CancelOnce(AtomicUsize);
    impl Processor for CancelOnce {
        type Key = Windowed<String>;
        type In<'a> = u64;
        type Out = u64;
        type State = Nothing;

        async fn process(
            &self,
            _: &mut Nothing,
            r: Record<Self::Key, Self::In<'_>>,
            cx: &mut Context<'_, u64>,
        ) -> Result<()> {
            if r.value == 1 {
                if self.0.fetch_add(1, Relaxed) == 0 {
                    assert!(futures::poll!(Box::pin(cx.send(1))).is_pending());
                } else {
                    cx.send(1).await;
                }
            }
            Ok(())
        }
    }
    struct Wait;
    impl Processor for Wait {
        type Key = Windowed<String>;
        type In<'a> = u64;
        type Out = u64;
        type State = Nothing;

        async fn process(
            &self,
            _: &mut Nothing,
            r: Record<Self::Key, Self::In<'_>>,
            cx: &mut Context<'_, u64>,
        ) -> Result<()> {
            tokio::task::yield_now().await;
            cx.send(r.value).await;
            Ok(())
        }
    }
    let setup = Setup::new();
    let topology = || {
        let t = Topology::new("app");
        t.on_error(kafstream::OnError::Skip);
        t.stream(IN)
            .window(kafstream::Hopping::new(
                Duration::from_secs(2),
                Duration::from_secs(1),
            ))
            .aggregate_with("sum", kafstream::aggregate::sum(|v: &u64| *v))
            .changes()
            .process_with(CancelOnce(AtomicUsize::new(0)))
            .process_as("wait", Wait)
            .to(Topic::new("out"));
        t
    };
    let config = || {
        let mut config = Config::new(Cluster::address(), "unused");
        config.idle_after = None;
        config
    };
    setup
        .cluster
        .append("in", 0, 2500, Some(b"k"), Some(&u64::MAX.to_be_bytes()));
    setup.run_with(topology(), |w| w, config()).await;
    // [0, 2000) cancels its send. The overflow in [1000, 3000) must not hide that.
    setup
        .cluster
        .append("in", 0, 1500, Some(b"k"), Some(&1u64.to_be_bytes()));
    let stats = setup
        .run_with(
            topology(),
            |w| w.with_scan_pause(Duration::from_secs(10)),
            config(),
        )
        .await;
    assert_eq!((stats.restarts, stats.failed), (1, 1));
    let rows = setup.cluster.read("out", 0).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].value.as_deref().unwrap(), &1u64.to_be_bytes());
}

#[tokio::test(start_paused = true)]
async fn a_skipped_change_does_not_skip_a_close() {
    check_close(false, false).await;
    check_close(false, true).await;
    check_close(true, false).await;
}

async fn check_close(timeout: bool, fail_after_answer: bool) {
    struct Fail;
    impl Processor for Fail {
        type Key = Windowed<String>;
        type In<'a> = u64;
        type Out = u64;
        type State = Nothing;

        async fn process(
            &self,
            _: &mut Nothing,
            r: Record<Self::Key, Self::In<'_>>,
            _: &mut Context<'_, u64>,
        ) -> Result<()> {
            anyhow::ensure!(r.value == 1, "correction");
            Ok(())
        }
    }
    let setup = Setup::new();
    let t = Topology::new("app");
    if fail_after_answer {
        setup.cluster.create_topic("dead", 1);
        t.on_error(kafstream::OnError::dead_letters("dead"));
    } else {
        t.on_error(kafstream::OnError::Skip);
    }
    let counts = t
        .stream(IN)
        .window(kafstream::Hopping::new(
            Duration::from_secs(2),
            Duration::from_secs(1),
        ))
        .count("counts");
    setup.cluster.create_topic("changes", 1);
    counts
        .changes()
        .process_with(Fail)
        .to(Topic::new("changes"));
    let closed = counts.closed_after(Duration::ZERO);
    let out = Topic::new("out");
    if timeout || fail_after_answer {
        let once = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let target = |r: &Record<Windowed<String>, u64>| {
            r.key().key() == "z" && r.key().end().as_millis() == 3000
        };
        closed
            .records()
            .map_async(4, once.clone(), move |once, r| async move {
                if timeout && target(&r) && once.swap(false, Relaxed) {
                    std::future::pending::<()>().await;
                }
                Ok(r)
            })
            .try_map(move |r| {
                anyhow::ensure!(
                    !(fail_after_answer && target(&r) && once.swap(false, Relaxed)),
                    "after the call"
                );
                Ok(r)
            })
            .values()
            .to(out);
    } else {
        closed.to(out);
    }
    let mut batch = kafka_client::records::BatchBuilder::default();
    // The advance closes only a's first window. The late z has to close both of its own.
    for (key, time) in [(b"a", 1500), (b"z", 1500), (b"b", 3500), (b"z", 1500)] {
        batch.push(time, Some(key), Some(&1u64.to_be_bytes()));
    }
    setup.cluster.append_batch("in", 0, batch);
    let mut config = Config::new(Cluster::address(), "unused");
    config.idle_after = None;
    // Even the first retry pause exceeds the call limit. The service is back on replay.
    config.call_timeout = Duration::from_millis(30);
    let stats = setup.run_with(t, |w| w.with_round(1), config).await;
    assert_eq!((stats.failed, stats.input), (1, 4));
    assert_eq!(stats.restarts, u64::from(timeout || fail_after_answer));
    if fail_after_answer {
        assert_eq!(setup.cluster.read("dead", 0).unwrap().len(), 1);
    }
    let rows = setup.cluster.read("out", 0).unwrap();
    let mut closed = Vec::new();
    for row in rows {
        let w = Windowed::<String>::read(row.key.as_deref().unwrap()).unwrap();
        assert_eq!(row.value.as_deref().unwrap(), &1u64.to_be_bytes());
        closed.push((w.key().clone(), w.end().as_millis()));
    }
    closed.sort();
    assert_eq!(
        closed,
        [
            ("a".into(), 2000),
            ("a".into(), 3000),
            ("z".into(), 2000),
            ("z".into(), 3000)
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn confirmed_pressure_stops_the_next_slice() {
    struct Fill(Arc<AtomicUsize>);
    impl Processor for Fill {
        type Key = String;
        type In<'a> = u64;
        type Out = String;
        type State = Nothing;

        async fn process(
            &self,
            _: &mut Nothing,
            r: Record<String, Self::In<'_>>,
            cx: &mut Context<'_, String>,
        ) -> Result<()> {
            self.0.fetch_add(1, Relaxed);
            if r.value == 0 {
                for i in 0..128 {
                    cx.send(format!("{i}:{}", "x".repeat(256 << 10))).await;
                }
            } else if r.value == 64 {
                cx.send("last".into()).await;
            }
            Ok(())
        }
    }
    let setup = Setup::new();
    let mut batch = kafka_client::records::BatchBuilder::default();
    for n in 0..65u64 {
        batch.push(1000, Some(b"k"), Some(&n.to_be_bytes()));
    }
    setup.cluster.append_batch("in", 0, batch);
    let calls = Arc::<AtomicUsize>::default();
    let t = Topology::new("app");
    t.stream(IN)
        .process_with(Fill(calls.clone()))
        .to(Topic::new("out"))
        .confirmed();
    let mut config = Config::new(Cluster::address(), "unused");
    config.checkpoint_interval = Duration::from_secs(10);
    let run = setup.run_with(t, |w| w.with_batch_bytes(256 << 10), config);
    let before = async {
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(calls.load(Relaxed), 64);
        assert!(
            !setup
                .cluster
                .raw("out", 0)
                .unwrap()
                .iter()
                .any(|r| matches!(r, Raw::Record(..)))
        );
    };
    let (stats, ()) = tokio::join!(biased; run, before);
    assert_eq!((stats.input, stats.restarts), (65, 0));
    let rows = setup.cluster.read("out", 0).unwrap();
    assert_eq!(rows.len(), 129);
    for (i, row) in rows[..128].iter().enumerate() {
        assert_eq!(
            row.value.as_deref().unwrap(),
            format!("{i}:{}", "x".repeat(256 << 10)).as_bytes()
        );
    }
    assert_eq!(rows[128].value.as_deref().unwrap(), b"last");
}

#[tokio::test(start_paused = true)]
async fn retry_commits_a_prefix_of_confirmed_output() {
    struct Fan;
    impl Processor for Fan {
        type Key = String;
        type In<'a> = u64;
        type Out = u64;
        type State = Nothing;

        async fn process(
            &self,
            _: &mut Nothing,
            r: Record<String, Self::In<'_>>,
            cx: &mut Context<'_, u64>,
        ) -> Result<()> {
            for i in 0..120 {
                cx.send(120 * r.value + i).await;
            }
            Ok(())
        }
    }
    let setup = Setup::new();
    let mut batch = kafka_client::records::BatchBuilder::default();
    for n in 0..20u64 {
        batch.push(1000, Some(b"k"), Some(&n.to_be_bytes()));
    }
    setup.cluster.append_batch("in", 0, batch);
    let t = Topology::new("app");
    t.stream(IN).process_with(Fan).to(OUT).confirmed();
    let mut config = Config::new(Cluster::address(), "unused");
    config.checkpoint_interval = Duration::from_millis(100);
    config.transaction_timeout = Duration::from_millis(300);
    let stats = setup.run_with(t, |w| w.with_batch_bytes(1), config).await;
    assert!(stats.restarts > 0);
    assert_eq!(setup.cluster.progress("app", "in", 0).0.unwrap().0, 20);
    let rows = setup.cluster.read("out", 0).unwrap();
    assert!(
        rows.into_iter()
            .map(|r| u64::from_be_bytes(r.value.unwrap().try_into().unwrap()))
            .eq(0..2400)
    );
}

#[tokio::test(start_paused = true)]
async fn retry_commits_before_the_next_tick_portion() {
    #[derive(Stores)]
    struct Count {
        #[store(per_partition)]
        n: State<u64>,
    }
    struct Two;
    impl Processor for Two {
        type Key = String;
        type In<'a> = u64;
        type Out = u64;
        type State = Count;

        async fn process(
            &self,
            _: &mut Count,
            _: Record<String, Self::In<'_>>,
            _: &mut Context<'_, u64>,
        ) -> Result<()> {
            Ok(())
        }
        fn tick_every(&self) -> Option<Duration> {
            Some(Duration::from_secs(1))
        }
        async fn on_tick(
            &self,
            state: &mut kafstream::PartitionOf<Count>,
            cx: &mut kafstream::TickContext<'_, String, u64>,
        ) -> Result<()> {
            let n = state.n.get_or_insert_default();
            if *n == 0 {
                for i in 0..2000 {
                    cx.send("k".into(), i).await;
                }
                cx.again();
            } else {
                cx.send("k".into(), 2000).await;
            }
            *n += 1;
            tokio::time::sleep(Duration::from_secs(2)).await;
            Ok(())
        }
    }
    let setup = Setup::new();
    setup
        .cluster
        .append("in", 0, 1001, Some(b"k"), Some(&1u64.to_be_bytes()));
    let t = Topology::new("app");
    t.stream(IN).process_with(Two).to(OUT);
    let mut config = Config::new(Cluster::address(), "unused");
    config.idle_after = None;
    config.transaction_timeout = Duration::from_secs(3);
    let stats = setup
        .run_with(t, |w| w.with_batch_bytes(4096), config)
        .await;
    assert!(stats.restarts > 0);
    assert_eq!(setup.cluster.progress("app", "in", 0).0.unwrap().0, 1);
    assert_eq!(setup.cluster.read("out", 0).unwrap().len(), 2001);
}

#[tokio::test(start_paused = true)]
async fn retry_after_expiring_the_first_slice() {
    struct Slow;
    impl Processor for Slow {
        type Key = String;
        type In<'a> = u64;
        type Out = u64;
        type State = Nothing;

        async fn process(
            &self,
            _: &mut Nothing,
            r: Record<String, Self::In<'_>>,
            cx: &mut Context<'_, u64>,
        ) -> Result<()> {
            if r.value == 0 {
                for n in 0..2000 {
                    cx.send(n).await;
                }
            } else {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Ok(())
        }
    }
    let setup = Setup::new();
    let mut batch = kafka_client::records::BatchBuilder::default();
    for n in 0..64u64 {
        batch.push(setup.sim.now_ms(), Some(b"k"), Some(&n.to_be_bytes()));
    }
    setup.cluster.append_batch("in", 0, batch);
    let t = Topology::new("app");
    t.stream(IN).process_with(Slow).to(OUT);
    let mut config = Config::new(Cluster::address(), "unused");
    config.transaction_timeout = Duration::from_secs(3);
    let stats = setup
        .run_with(t, |w| w.with_batch_bytes(4096), config)
        .await;
    assert!(stats.restarts > 0, "the first transaction must expire");
    assert_eq!(setup.cluster.read("out", 0).unwrap().len(), 2000);
    // A fresh owner finds all 64 offsets committed, not just the first record with output.
    assert_eq!(setup.run(Slow, |w| w).await.input, 0);
}

#[tokio::test(start_paused = true)]
async fn one_slow_key_keeps_slices_small() {
    struct Slow;
    impl Processor for Slow {
        type Key = String;
        type In<'a> = u64;
        type Out = u64;
        type State = Links;

        async fn process(
            &self,
            state: &mut Links,
            r: Record<String, Self::In<'_>>,
            _: &mut Context<'_, u64>,
        ) -> Result<()> {
            if r.value == 0 {
                state.next.put(&0, 1);
            } else {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Ok(())
        }
    }
    let setup = Setup::new();
    setup.input(0..1);
    setup.run(Slow, |w| w).await;
    let mut batch = kafka_client::records::BatchBuilder::default();
    for _ in 0..256 {
        batch.push(setup.sim.now_ms(), Some(b"k"), Some(&1u64.to_be_bytes()));
    }
    setup.cluster.append_batch("in", 0, batch);
    let largest = Arc::<AtomicUsize>::default();
    let record = largest.clone();
    let stats = setup
        .run(Slow, |w| {
            w.with_scan_pause(Duration::from_secs(20))
                .with_checkpoint_observer(Arc::new(move |_, _, _, advances| {
                    record.fetch_max(
                        advances.iter().filter(|(_, row)| row.is_some()).count(),
                        Relaxed,
                    );
                }))
        })
        .await;
    assert_eq!((stats.input, stats.restarts), (256, 0));
    // The first slice has 64 records. Even with lanes the timer has to shrink the following ones.
    assert_eq!(largest.load(Relaxed), 64);
}

#[tokio::test(start_paused = true)]
async fn a_full_lane_waits_for_the_earlier_key() {
    struct Two {
        cluster: Arc<Cluster>,
        full: tokio::sync::Notify,
    }
    impl Processor for Two {
        type Key = String;
        type In<'a> = u64;
        type Out = String;
        type State = Links;

        async fn process(
            &self,
            state: &mut Links,
            r: Record<String, Self::In<'_>>,
            cx: &mut Context<'_, String>,
        ) -> Result<()> {
            match r.value {
                0 => state.next.put(&0, 1),
                1 => {
                    tokio::time::timeout(Duration::from_secs(2), self.full.notified()).await?;
                    assert!(
                        !self
                            .cluster
                            .raw("out", 0)?
                            .iter()
                            .any(|r| matches!(r, Raw::Record(..)))
                    );
                    cx.send("first".into()).await;
                }
                _ => {
                    let mut send = std::pin::pin!(cx.send("x".repeat(8192)));
                    assert!(futures::poll!(&mut send).is_pending());
                    self.full.notify_one();
                    send.await;
                }
            }
            Ok(())
        }
    }
    let setup = Setup::new();
    let topology = || {
        let t = Topology::new("app");
        t.stream(IN)
            .process_with(Two {
                cluster: setup.cluster.clone(),
                full: Default::default(),
            })
            .to(Topic::new("out"));
        t
    };
    setup.input(0..1);
    setup.run_app(topology(), |w| w).await;
    let mut batch = kafka_client::records::BatchBuilder::default();
    for (key, n) in [(b"a", 1u64), (b"b", 2)] {
        batch.push(setup.sim.now_ms(), Some(key), Some(&n.to_be_bytes()));
    }
    setup.cluster.append_batch("in", 0, batch);
    let stats = setup
        .run_app(topology(), |w| {
            w.with_batch_bytes(4096)
                .with_scan_pause(Duration::from_secs(10))
        })
        .await;
    assert_eq!((stats.input, stats.restarts), (2, 0));
    let rows = setup.cluster.read("out", 0).unwrap();
    let got: Vec<_> = rows
        .iter()
        .map(|r| (r.key.as_deref().unwrap(), r.value.as_deref().unwrap()))
        .collect();
    assert_eq!(
        got,
        [
            (&b"a"[..], &b"first"[..]),
            (&b"b"[..], &vec![b'x'; 8192][..])
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn overlapping_sends_wait_too() {
    struct Fan(Arc<Cluster>);
    impl Processor for Fan {
        type Key = String;
        type In<'a> = u64;
        type Out = String;
        type State = Links;

        async fn process(
            &self,
            state: &mut Links,
            r: Record<String, Self::In<'_>>,
            cx: &mut Context<'_, String>,
        ) -> Result<()> {
            if r.value == 0 {
                state.next.put(&0, 1);
                return Ok(());
            }
            let arrived = || {
                self.0
                    .raw("out", 0)
                    .unwrap()
                    .into_iter()
                    .filter(|r| matches!(r, Raw::Record(..)))
                    .count()
            };
            if r.value == 41 {
                // The first forty each sent much less than one batch. The shared queue still has to drain.
                assert!(
                    arrived() > 10,
                    "only {} records before the last input",
                    arrived()
                );
                for _ in 0..200 {
                    cx.send(String::new()).await;
                }
                assert!(arrived() > 100, "only {} records during fan-out", arrived());
            } else {
                cx.send(String::new()).await;
            }
            Ok(())
        }
    }
    let setup = Setup::new();
    let topology = || {
        let t = Topology::new("app");
        t.stream(IN)
            .process_with(Fan(setup.cluster.clone()))
            .to(Topic::new("out"));
        t
    };
    setup.input(0..1);
    setup.run_app(topology(), |w| w).await;
    let mut headers = kafstream::Headers::new();
    headers.append("trace", vec![1; 1024]);
    let mut batch = kafka_client::records::BatchBuilder::default();
    for i in 1..=41u64 {
        batch.push_with(
            setup.sim.now_ms(),
            Some(b""),
            Some(&i.to_be_bytes()),
            headers.as_ref(),
        );
    }
    setup.cluster.append_batch("in", 0, batch);
    let stats = setup
        .run_app(topology(), |w| {
            w.with_batch_bytes(4096)
                .with_scan_pause(Duration::from_secs(10))
        })
        .await;
    assert_eq!((stats.input, stats.restarts), (41, 0));
    assert_eq!(setup.cluster.read("out", 0).unwrap().len(), 240);
}
