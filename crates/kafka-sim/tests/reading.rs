//! Reading alone, in a cluster that loses records, sessions and leaders: what comes out is the log.
//!
//! `SEED=7 cargo test -p kafka-sim --test reading` runs a single seed, and with `SIM_TRACE=1` it says what happens.

use std::collections::BTreeMap;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
use std::task::{Context, Poll};
use std::time::Duration;

use futures::future::BoxFuture;
use kafka_client::fetcher::{FetchConfig, Fetched, Fetcher, Position};
use kafka_client::network::{Network, ReadHalf, Socket, TlsWorld, WriteHalf};
use kafka_client::{Client, ClientConfig, Error, Result};
use kafka_sim::kafka::BROKERS;
use kafka_sim::network::Wire;
use kafka_sim::{Cluster, Host, Sim};
use tokio::io::AsyncWrite;
use tokio::time::Instant;

const PARTITIONS: i32 = 4;

fn run<T>(seed: u64, f: impl AsyncFnOnce(Arc<Sim>, Arc<Cluster>) -> T) -> T {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .rng_seed(tokio::runtime::RngSeed::from_bytes(&seed.to_be_bytes()))
        .build()
        .unwrap();
    let result = runtime.block_on(async {
        let sim = Sim::new(seed);
        let cluster = Cluster::start(sim.clone());
        f(sim, cluster).await
    });
    runtime.shutdown_background();
    result
}

fn wire(sim: &Arc<Sim>, cluster: &Arc<Cluster>) -> Wire {
    Wire {
        sim: sim.clone(),
        host: Arc::new(Host::new("reader".into())),
        cluster: cluster.clone(),
    }
}

fn client(network: Arc<dyn Network>) -> Client {
    let config = ClientConfig {
        network,
        ..ClientConfig::new(&Cluster::address())
    };
    Client::new(config).unwrap()
}

/// Offset and value of each record that the reader has to look at.
fn records(chunk: &Fetched) -> Result<Vec<(i64, u64)>> {
    let (mut all, mut buf) = (Vec::new(), Vec::new());
    for batch in chunk.batches()? {
        for r in batch.records(&mut buf)? {
            let r = r?;
            if r.offset >= chunk.start.offset {
                let value = r.value.expect("a number").try_into().expect("8 bytes");
                all.push((r.offset, u64::from_be_bytes(value)));
            }
        }
    }
    Ok(all)
}

/// Leaders move, with or without what they have, sessions are forgotten, and brokers go and come back.
async fn shake(cluster: &Cluster, sim: &Sim) {
    let mut next = 0u64;
    for _ in 0..400 {
        let (what, p, broker, pause) = {
            let mut dice = sim.dice();
            (
                dice.u8(..40),
                dice.i32(0..PARTITIONS),
                dice.i32(0..BROKERS),
                dice.u64(..60),
            )
        };
        match what {
            0 => cluster.stop_broker(broker),
            1 | 2 => cluster.start_brokers(),
            3 | 4 => cluster.move_leaders(),
            5 | 6 => cluster.evict_fetch_sessions(broker),
            7 | 8 => {
                let end = cluster
                    .read("t", p)
                    .unwrap()
                    .last()
                    .map_or(0, |r| r.offset + 1);
                let keep = end - sim.dice().i64(0..8).min(end);
                if cluster.elect_unclean("t", p, broker, keep) {
                    sim.log(format_args!(
                        "partition {p} loses everything from {keep} on"
                    ));
                }
            }
            _ => {
                next += 1;
                cluster.append("t", p, 0, None, Some(&next.to_be_bytes()));
            }
        }
        tokio::time::sleep(Duration::from_millis(pause)).await;
    }
    cluster.start_brokers();
    // So that each partition has a last record that nobody can lose any more.
    for p in 0..PARTITIONS {
        cluster.append("t", p, 0, None, Some(&u64::MAX.to_be_bytes()));
    }
}

/// What a reader has at the end of a random history has to be what is in the log at the end.
fn history(seed: u64) -> Result<(u64, u64), String> {
    run(seed, async |sim, cluster| {
        cluster.create_topic("t", PARTITIONS);
        let (config, diverging) = {
            let mut dice = sim.dice();
            let config = FetchConfig {
                max_partition_fetch_bytes: dice.i32(1..2000),
                fetch_max_bytes: dice.i32(1..4000),
                fetch_min_bytes: [1, 1, 200][dice.usize(..3)],
                client_rack: format!("rack-{}", dice.i32(0..BROKERS)),
                buffered: dice.usize(1..4),
                ..FetchConfig::default()
            };
            (config, dice.bool())
        };
        cluster.set_diverging_fetch(diverging);
        for broker in 0..BROKERS {
            cluster.set_broker_rack(broker, &format!("rack-{broker}"));
        }
        cluster.set_rack_aware_reads(sim.dice().bool());
        let fetcher = Fetcher::new(client(Arc::new(wire(&sim, &cluster))), config);
        let mut queue = fetcher.queue();
        let mut logs: Vec<BTreeMap<i64, u64>> = vec![BTreeMap::new(); PARTITIONS as usize];
        let mut at = vec![Position::from(0); PARTITIONS as usize];
        for p in 0..PARTITIONS {
            queue.assign("t", p, 0);
        }
        let read = async {
            while logs
                .iter()
                .any(|log| log.values().last() != Some(&u64::MAX))
            {
                let next = tokio::time::timeout(Duration::from_secs(1), queue.recv());
                let Ok((_, p, item)) = next.await else {
                    // The others have nothing, and these are paused.
                    (0..PARTITIONS).for_each(|p| queue.resume("t", p));
                    continue;
                };
                let i = p as usize;
                match item {
                    Ok(chunk) => {
                        if chunk.start != at[i] {
                            return Err(format!("{p}: {:?} after {:?}", chunk.start, at[i]));
                        }
                        let records = records(&chunk).map_err(|e| format!("{p}: {e}"))?;
                        logs[i].extend(records);
                        at[i] = chunk.next;
                    }
                    Err(Error::LogTruncated { offset, diverged }) => {
                        let to = diverged.ok_or("the leader knows all epochs")?;
                        if offset != at[i].offset || to.offset >= offset {
                            return Err(format!("{p}: truncated from {offset} to {to:?}"));
                        }
                        sim.log(format_args!(
                            "reader: {p} is truncated from {offset} to {to:?}"
                        ));
                        logs[i].split_off(&to.offset);
                        at[i] = to;
                        queue.assign("t", p, to);
                    }
                    Err(e) => return Err(format!("{p} at {:?}: {e}", at[i])),
                }
                let (what, other) = {
                    let mut dice = sim.dice();
                    (dice.u8(..60), dice.i32(0..PARTITIONS))
                };
                match what {
                    0 => queue.assign("t", p, at[i]),
                    1..=4 => queue.pause("t", other),
                    5..15 => tokio::time::sleep(Duration::from_millis(what.into())).await,
                    _ => {}
                }
                if what > 3 {
                    (0..PARTITIONS).for_each(|p| queue.resume("t", p));
                }
            }
            Ok(())
        };
        let both = async { tokio::join!(shake(&cluster, &sim), read).1 };
        tokio::time::timeout(Duration::from_secs(600), both)
            .await
            .map_err(|_| "somebody waits forever")??;
        for (p, log) in logs.iter().enumerate() {
            let there = cluster.read("t", p as i32).unwrap();
            let number = |v: Option<Vec<u8>>| u64::from_be_bytes(v.unwrap().try_into().unwrap());
            let there: Vec<_> = there
                .into_iter()
                .map(|r| (r.offset, number(r.value)))
                .collect();
            if !there.iter().copied().eq(log.iter().map(|(o, v)| (*o, *v))) {
                return Err(format!("{p}: {there:?} is there, and {log:?} was read"));
            }
        }
        match &sim.failures()[..] {
            [] => Ok(sim.trace()),
            [first, ..] => Err(first.clone()),
        }
    })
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
fn whatever_happens_the_reader_has_the_log() {
    for seed in seeds(500) {
        if let Err(e) = history(seed) {
            panic!("SEED={seed}: {e}");
        }
    }
}

#[test]
fn the_same_seed_reads_the_same() {
    for seed in seeds(20) {
        assert_eq!(history(seed), history(seed), "SEED={seed}");
    }
}

/// Counts the fetch requests.
struct Counted {
    wire: Wire,
    fetches: Arc<AtomicUsize>,
    counts: Arc<AtomicBool>,
}

impl Network for Counted {
    fn random(&self) -> [u8; 24] {
        self.wire.random()
    }

    fn now_ms(&self) -> i64 {
        self.wire.now_ms()
    }

    fn tls(&self) -> Option<TlsWorld> {
        self.wire.tls()
    }

    fn connect<'a>(
        &'a self,
        address: &'a str,
        socket: &'a Socket,
    ) -> BoxFuture<'a, io::Result<(ReadHalf, WriteHalf)>> {
        Box::pin(async move {
            let (r, inner) = self.wire.connect(address, socket).await?;
            let w = Requests {
                inner,
                seen: Vec::new(),
                fetches: self.fetches.clone(),
                counts: self.counts.clone(),
            };
            Ok((r, Box::new(w) as WriteHalf))
        })
    }
}

struct Requests {
    inner: WriteHalf,
    seen: Vec<u8>,
    fetches: Arc<AtomicUsize>,
    counts: Arc<AtomicBool>,
}

impl AsyncWrite for Requests {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let n = std::task::ready!(Pin::new(&mut self.inner).poll_write(cx, buf))?;
        self.seen.extend_from_slice(&buf[..n]);
        while let Some(len) = self.seen.first_chunk().map(|l| i32::from_be_bytes(*l)) {
            let len = 4 + len as usize;
            if self.seen.len() < len {
                break;
            }
            if self.seen[4..6] == [0, 1] && self.counts.load(Relaxed) {
                self.fetches.fetch_add(1, Relaxed);
            }
            self.seen.drain(..len);
        }
        Poll::Ready(Ok(n))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

fn counted(sim: &Arc<Sim>, cluster: &Arc<Cluster>) -> (Client, Arc<AtomicUsize>, Arc<AtomicBool>) {
    let (fetches, counts) = (Arc::default(), Arc::default());
    let network = Counted {
        wire: wire(sim, cluster),
        fetches: Arc::clone(&fetches),
        counts: Arc::clone(&counts),
    };
    (client(Arc::new(network)), fetches, counts)
}

/// Two requests per second and broker, for a few partitions and for many.
#[test]
fn an_idle_reader_is_quiet() {
    for partitions in [3, 2000] {
        run(1, async |sim, cluster| {
            sim.calm();
            cluster.create_topic("t", partitions);
            let (client, fetches, counts) = counted(&sim, &cluster);
            let fetcher = Fetcher::new(client, FetchConfig::default());
            let mut queue = fetcher.queue();
            (0..partitions).for_each(|p| queue.assign("t", p, 0));
            tokio::time::sleep(Duration::from_secs(5)).await;
            counts.store(true, Relaxed);
            tokio::time::sleep(Duration::from_secs(10)).await;
            let n = fetches.load(Relaxed);
            assert!((50..=60).contains(&n), "{n} requests");
            // And a record comes right away.
            let at = Instant::now();
            cluster.append("t", partitions - 1, 0, None, Some(&[0; 8]));
            assert_eq!(queue.recv().await.1, partitions - 1);
            assert!(at.elapsed() < Duration::from_millis(20));
        });
    }
}

/// A reader that is slow with one partition after the other: when there is room again, the next record of that partition does
/// not wait for a request that does not have it. All other partitions are idle, so all requests wait.
#[test]
fn a_record_does_not_wait_for_other_partitions() {
    run(1, async |sim, cluster| {
        sim.calm();
        cluster.create_topic("t", 30);
        let (client, fetches, counts) = counted(&sim, &cluster);
        let config = FetchConfig {
            buffered: 1,
            ..FetchConfig::default()
        };
        let fetcher = Fetcher::new(client, config);
        let mut streams: Vec<_> = (0..30).map(|p| fetcher.subscribe("t", p, 0)).collect();
        tokio::time::sleep(Duration::from_secs(2)).await;
        counts.store(true, Relaxed);
        let mut slowest = Duration::ZERO;
        for round in 0..300 {
            let p = round % 30;
            // It is full with this one.
            cluster.append("t", p, 0, None, Some(&[0; 8]));
            tokio::time::sleep(Duration::from_millis(37)).await;
            let stream = &mut streams[p as usize];
            stream.recv().await.unwrap();
            cluster.append("t", p, 0, None, Some(&[1; 8]));
            let at = Instant::now();
            stream.recv().await.unwrap();
            slowest = slowest.max(at.elapsed());
        }
        // 8 ms for a free place, and the way there and back.
        assert!(slowest < Duration::from_millis(20), "{slowest:?}");
        let n = fetches.load(Relaxed);
        assert!(n < 300 * 12, "{n} requests");
    });
}

/// Dropping the last handle ends everything, also while nothing can be reached.
#[test]
fn nothing_is_left_behind() {
    for away in [false, true] {
        run(1, async |sim, cluster| {
            cluster.create_topic("t", PARTITIONS);
            let client = client(Arc::new(wire(&sim, &cluster)));
            let fetcher = Fetcher::new(client.clone(), FetchConfig::default());
            let mut stream = fetcher.subscribe("t", 0, 0);
            cluster.append("t", 0, 0, None, Some(&[0; 8]));
            stream.recv().await.unwrap();
            if away {
                (0..BROKERS).for_each(|b| cluster.stop_broker(b));
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            let tasks = || {
                tokio::runtime::Handle::current()
                    .metrics()
                    .num_alive_tasks()
            };
            let before = tasks();
            drop(fetcher);
            tokio::time::sleep(Duration::from_secs(2)).await;
            assert_eq!(tasks(), before, "a stream is a handle as well");
            drop(stream);
            tokio::time::sleep(Duration::from_secs(2)).await;
            assert!(tasks() < before);
        });
    }
}
