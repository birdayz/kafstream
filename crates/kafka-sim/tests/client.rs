//! Writing and reading with the client alone, in a cluster that does not hold still (K-18 in `docs/spec`).
//!
//! `SEED=7 cargo test -p kafka-sim --test client` runs a single seed, and with `SIM_TRACE=1` it says what happens.

use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::Duration;

use futures::future::BoxFuture;
use kafka_client::client::{Client, Lane};
use kafka_client::compression::KafkaCompression;
use kafka_client::fetcher::{FetchConfig, Fetcher, IsolationLevel};
use kafka_client::network::{Network, ReadHalf, Socket, TlsWorld, WriteHalf};
use kafka_client::producer::Producer;
use kafka_client::records::{BatchBuilder, Stamp};
use kafka_client::{ClientConfig, Error, Login, Result, Security, Tls};
use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
use kafka_protocol::messages::{ProduceRequest, TopicName};
use kafka_protocol::protocol::StrBytes;
use kafka_sim::kafka::BROKERS;
use kafka_sim::network::Wire;
use kafka_sim::tls::{Authority, Listener, Subject};
use kafka_sim::{Cluster, Host, SaslConfig, Sim};
use tokio::sync::watch;
use tokio::time::Instant;

const SEC: Duration = Duration::from_secs(1);

const PARTITIONS: i32 = 3;
const CODECS: [KafkaCompression; 5] = [
    KafkaCompression::None,
    KafkaCompression::Gzip,
    KafkaCompression::Snappy,
    KafkaCompression::Lz4,
    KafkaCompression::Zstd,
];

/// Offset and number of each record, for each partition.
type Records = Vec<Vec<(i64, u64)>>;

/// Returns what has happened, to compare it with another run of the same seed.
fn run(seed: u64) -> Result<(u64, u64), String> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .rng_seed(tokio::runtime::RngSeed::from_bytes(&seed.to_be_bytes()))
        .build()
        .unwrap();
    let result = runtime.block_on(async {
        let sim = Sim::new(seed);
        let cluster = Cluster::start(sim.clone());
        cluster.create_topic("t", PARTITIONS);
        let security = secured(seed, &sim, &cluster);
        let client = async |name: &str| {
            let wire = Arc::new(Wire {
                sim: sim.clone(),
                host: Arc::new(Host::new(name.into())),
                cluster: cluster.clone(),
            });
            let brokers = Cluster::address();
            loop {
                let client = Client::connect_on(wire.clone(), &brokers, name, security.clone());
                match client.await {
                    // This is a single attempt, and something can happen to it.
                    Err(e) if e.is_retriable() => {}
                    result => return result.map_err(|e| format!("{name}: {e}")),
                }
            }
        };
        let (writer, reader) = (client("writer").await?, client("reader").await?);
        let moves = tokio::spawn(shake(cluster.clone(), sim.clone()));
        let (done, ends) = watch::channel(None);
        let write = async {
            let written = write(writer, &sim).await;
            // From here on the reader has to get everything that is left.
            moves.abort();
            cluster.start_brokers();
            sim.calm();
            let written = written.map_err(|e| format!("writing: {e}"))?;
            tokio::time::sleep(Duration::from_secs(10)).await;
            let ends = |p| {
                cluster
                    .read("t", p)
                    .unwrap()
                    .last()
                    .map_or(0, |r| r.offset + 1)
            };
            done.send_replace(Some((0..PARTITIONS).map(ends).collect::<Vec<i64>>()));
            Ok(written)
        };
        let read = async {
            read(reader, &sim, ends)
                .await
                .map_err(|e| format!("reading: {e}"))
        };
        let both = async { tokio::try_join!(write, read) };
        let (written, read) = tokio::time::timeout(Duration::from_secs(3600), both)
            .await
            .map_err(|_| "somebody waits forever".to_string())??;
        for (p, (written, read)) in written.iter().zip(&read).enumerate() {
            let numbers: Vec<_> = read.iter().map(|r| r.1).collect();
            if numbers != *written {
                let (n, m) = (written.len(), read.len());
                return Err(format!(
                    "partition {p}: {n} records are committed, and {m} were read"
                ));
            }
            let there = cluster.read("t", p as i32).unwrap();
            let there: Vec<_> = there
                .into_iter()
                .map(|r| (r.offset, number(r.value)))
                .collect();
            if there != *read {
                return Err(format!("partition {p}: records have wrong offsets"));
            }
        }
        match &sim.failures()[..] {
            [] => Ok(sim.trace()),
            [first, ..] => Err(first.clone()),
        }
    });
    runtime.shutdown_background();
    result
}

/// Some runs have TLS, and some a login that ends again and again.
fn secured(seed: u64, sim: &Arc<Sim>, cluster: &Cluster) -> Security {
    let mut security = Security::default();
    if seed.is_multiple_of(4) {
        let ca = Authority::new(sim, "ca");
        let brokers = ca.issue(sim, &Subject::brokers());
        cluster.set_tls(&Listener::new(&brokers));
        security.tls = Some(Tls::with_ca(ca.certificate.as_bytes()).unwrap());
    }
    if seed.is_multiple_of(3) {
        let lifetime = sim.dice().u64(200..5000);
        cluster.set_sasl(SaslConfig {
            passwords: [("ann".into(), "secret".into())].into(),
            oauth_unsecured: true,
            session_lifetime: Duration::from_millis(lifetime),
            ..Default::default()
        });
        security.login = Some(match sim.dice().u8(..3) {
            0 => Login::plain("ann", "secret"),
            1 => Login::scram_sha256("ann", "secret"),
            _ => Login::unsecured("ann"),
        });
    }
    security
}

fn number(value: Option<Vec<u8>>) -> u64 {
    u64::from_be_bytes(value.expect("a number").try_into().expect("8 bytes"))
}

/// Brokers go and come back, and leaders move.
async fn shake(cluster: Arc<Cluster>, sim: Arc<Sim>) {
    loop {
        let (what, broker, pause) = {
            let mut dice = sim.dice();
            (dice.u8(..3), dice.i32(0..BROKERS), dice.u64(..300))
        };
        match what {
            0 => cluster.stop_broker(broker),
            1 => cluster.start_brokers(),
            _ => cluster.move_leaders(),
        }
        tokio::time::sleep(Duration::from_millis(pause)).await;
    }
}

/// Returns the numbers that were committed.
async fn write(client: Client, sim: &Sim) -> Result<Vec<Vec<u64>>> {
    loop {
        let mut committed = vec![Vec::new(); PARTITIONS as usize];
        match transactions(client.clone(), sim, &mut committed).await {
            // A copy of the first request of the producer has arrived late, and the broker takes it for that of a new one.
            Err(e) if e.is_fenced() && committed.iter().all(Vec::is_empty) => {}
            result => return result.map(|()| committed),
        }
    }
}

/// Transactions of any size, and some of them are aborted.
async fn transactions(client: Client, sim: &Sim, committed: &mut [Vec<u64>]) -> Result<()> {
    let topic: Arc<str> = "t".into();
    let codec = CODECS[sim.dice().usize(..CODECS.len())];
    let timeout = Duration::from_secs(300);
    let mut p = Producer::transactional(client, "id", timeout, codec).await?;
    let mut next = 0;
    for _ in 0..60 {
        let mut open = vec![Vec::new(); PARTITIONS as usize];
        let rounds = sim.dice().usize(..5);
        for _ in 0..rounds {
            let mut batches = Vec::new();
            for (partition, open) in open.iter_mut().enumerate() {
                let mut b = BatchBuilder::default();
                for _ in 0..sim.dice().usize(..20) {
                    b.push(0, None, Some(&u64::to_be_bytes(next)));
                    open.push(next);
                    next += 1;
                }
                batches.push((partition as i32, b));
            }
            let batches = batches.iter_mut().map(|(p, b)| (&topic, *p, b));
            p.send(batches).await?;
            let pause = sim.dice().u64(..50);
            tokio::time::sleep(Duration::from_millis(pause)).await;
        }
        if sim.dice().u8(..4) == 0 {
            p.abort().await?;
            continue;
        }
        p.commit("group", &[]).await?;
        for (all, open) in committed.iter_mut().zip(open) {
            all.extend(open);
        }
    }
    Ok(())
}

/// Until each partition has reached its end, which is known when nobody writes any more.
async fn read(
    client: Client,
    sim: &Sim,
    ends: watch::Receiver<Option<Vec<i64>>>,
) -> Result<Records> {
    let config = {
        let mut dice = sim.dice();
        FetchConfig {
            // So that a chunk is only a part of what is there.
            max_partition_fetch_bytes: dice.i32(1..4000),
            fetch_max_bytes: dice.i32(1..8000),
            buffered: dice.usize(1..4),
            isolation_level: IsolationLevel::ReadCommitted,
            ..FetchConfig::default()
        }
    };
    let fetcher = Fetcher::new(client, config);
    let one = async |p: i32| {
        let mut ends = ends.clone();
        let (mut at, mut all, mut buf) = (0, Vec::new(), Vec::new());
        let mut stream = fetcher.subscribe("t", p, at);
        loop {
            if ends
                .borrow()
                .as_ref()
                .is_some_and(|ends| at >= ends[p as usize])
            {
                return Ok::<_, Error>(all);
            }
            let chunk = tokio::select! {
                biased;
                chunk = stream.recv() => chunk?,
                Ok(()) = ends.changed() => continue,
            };
            for batch in chunk.batches()? {
                for r in batch.records(&mut buf)? {
                    let r = r?;
                    // A batch can start before the offset that was asked for.
                    if r.offset >= at {
                        all.push((r.offset, number(r.value.map(<[u8]>::to_vec))));
                    }
                }
            }
            at = chunk.next_offset;
            let what = sim.dice().u8(..20);
            match what {
                0 => stream = fetcher.subscribe("t", p, at),
                1..5 => tokio::time::sleep(Duration::from_millis(u64::from(what) * 100)).await,
                _ => {}
            }
        }
    };
    futures::future::try_join_all((0..PARTITIONS).map(one)).await
}

fn seeds(count: u64) -> std::ops::Range<u64> {
    match std::env::var("SEED") {
        Ok(seed) => {
            let seed = seed.parse().expect("a number");
            seed..seed + 1
        }
        Err(_) => 0..count,
    }
}

#[test]
fn what_is_committed_is_read_once_and_in_order() {
    let mut locked_out = 0;
    for seed in seeds(300) {
        match run(seed) {
            Ok(_) => {}
            // What K-16 cannot prevent.
            Err(e) if e == "writing: InitProducerId: ProducerFenced" => locked_out += 1,
            Err(e) => panic!("SEED={seed}: {e}"),
        }
    }
    assert!(locked_out < 5, "{locked_out} of 300");
}

/// Every byte on the network, and when.
#[test]
fn the_same_seed_does_the_same() {
    for seed in seeds(30) {
        assert_eq!(run(seed), run(seed), "SEED={seed}");
    }
    if std::env::var("SEED").is_err() {
        assert_ne!(run(1), run(2));
    }
}

struct Counted(Wire, AtomicUsize);

impl Network for Counted {
    fn random(&self) -> [u8; 24] {
        self.0.random()
    }

    fn now_ms(&self) -> i64 {
        self.0.now_ms()
    }

    fn tls(&self) -> Option<TlsWorld> {
        self.0.tls()
    }

    fn connect<'a>(
        &'a self,
        addr: &'a str,
        socket: &'a Socket,
    ) -> BoxFuture<'a, io::Result<(ReadHalf, WriteHalf)>> {
        self.1.fetch_add(1, Relaxed);
        self.0.connect(addr, socket)
    }
}

/// K-20
#[tokio::test(start_paused = true)]
async fn producers_have_connections_of_their_own() {
    let sim = Sim::new(1);
    sim.calm();
    let cluster = Cluster::start(sim.clone());
    cluster.create_topic("t", 1);
    let host = Arc::new(Host::new("host".into()));
    let network = Arc::new(Counted(Wire { sim, host, cluster }, AtomicUsize::new(0)));
    let brokers = Cluster::address();
    let client = Client::connect_on(network.clone(), &brokers, "test", Security::default()).await;
    let client = client.unwrap();
    let topic: Arc<str> = "t".into();
    let mut opened = Vec::new();
    let mut producers = Vec::new();
    for _ in 0..40 {
        let p = Producer::idempotent(client.clone(), KafkaCompression::None).await;
        let mut p = p.unwrap();
        for _ in 0..3 {
            let mut b = BatchBuilder::default();
            b.push(0, None, Some(b"x"));
            p.send([(&topic, 0, &mut b)]).await.unwrap();
        }
        p.flush().await.unwrap();
        opened.push(network.1.load(Relaxed));
        producers.push(p);
    }
    let more: Vec<_> = opened.iter().map(|n| n - opened[0]).collect();
    let want: Vec<_> = (0..40).map(|n| n.min(31)).collect();
    assert_eq!(more, want);
}

/// How long after its deadline a request has arrived, at worst.
fn latest(seed: u64, patience: Option<Duration>) -> Duration {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .rng_seed(tokio::runtime::RngSeed::from_bytes(&seed.to_be_bytes()))
        .build()
        .unwrap();
    runtime.block_on(async {
        let sim = Sim::new(seed);
        let cluster = Cluster::start(sim.clone());
        cluster.create_topic("t", 1);
        let host = Arc::new(Host::new("host".into()));
        let network = Wire {
            sim: sim.clone(),
            host: host.clone(),
            cluster: cluster.clone(),
        };
        let client = Client::new(ClientConfig {
            network: Arc::new(network),
            patience,
            ..ClientConfig::new(&Cluster::address())
        });
        let client = client.unwrap();
        let leader = client.leader("t", 0).await.unwrap();
        let (mut waiting, mut deadlines) = (Vec::new(), Vec::new());
        let (mut arrived, mut latest) = (0, Duration::ZERO);
        for i in 0..2000 {
            // The network is away for up to 10 seconds, again and again.
            let (cut, mend, send) = {
                let mut dice = sim.dice();
                (dice.u8(..100) == 0, dice.u8(..100) == 0, dice.u8(..5) == 0)
            };
            if cut {
                host.cut(leader);
            } else if mend || i % 1000 == 999 {
                host.mend();
            }
            let until = Instant::now() + SEC;
            if send && let Some(conn) = client.ready_conn(leader, Lane::Produce(0)) {
                let mut b = BatchBuilder::default();
                b.push(0, None, Some(&u64::to_be_bytes(deadlines.len() as u64)));
                let data = b.finish(KafkaCompression::None, Stamp::NONE).unwrap();
                let part = PartitionProduceData::default().with_records(Some(data));
                let topic = TopicProduceData::default()
                    .with_name(TopicName(StrBytes::from_static_str("t")))
                    .with_partition_data(vec![part]);
                let req = ProduceRequest::default()
                    .with_acks(-1)
                    .with_timeout_ms(1000)
                    .with_topic_data(vec![topic]);
                waiting.extend(conn.send_until(&req, 9, Some(until)));
                deadlines.push(until);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
            for r in cluster.read("t", 0).unwrap().into_iter().skip(arrived) {
                arrived += 1;
                let late = Instant::now() - deadlines[number(r.value) as usize];
                latest = latest.max(late);
            }
        }
        assert!(
            arrived > 20,
            "SEED={seed}: {arrived} of {}",
            deadlines.len()
        );
        latest
    })
}

/// L-4: who may send only until a certain time knows when nothing of it can arrive any more.
#[test]
fn a_request_with_a_deadline_does_not_come_late() {
    // One request can be slow at each step.
    let limit = 2 * SEC + Duration::from_millis(250);
    for seed in seeds(50) {
        let late = latest(seed, Some(2 * SEC));
        assert!(late <= limit, "SEED={seed}: {late:?}");
    }
    // With a normal connection it can be a lot later.
    assert!((0..20).any(|seed| latest(seed, None) > limit));
}
