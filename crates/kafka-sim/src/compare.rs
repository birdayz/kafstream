//! Compares the simulated cluster with a real one, request by request (K-26 in `docs/spec`).

use std::collections::BTreeMap;
use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;

use anyhow::{Context, Result};
use kafka_client::network::Tcp;
use kafka_protocol::messages::ApiKey;
use redpanda::redpanda::{Redpanda, RedpandaAsyncExt};
use testcontainers_modules::kafka::apache::{KAFKA_PORT, Kafka};
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::{ContainerAsync, ImageExt};

use crate::network::Wire;
use crate::requests::{
    Ask, Player, Probe, Request, Sent, Side, Versions, coverage, sequence_for, versions,
};
use crate::{Cluster, Era, Host, Sim};

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum Real {
    Kafka,
    #[value(name = "kafka-2.8")]
    Kafka2_8,
    #[value(name = "kafka-3.9")]
    Kafka3_9,
    Redpanda,
}

impl Real {
    fn era(self) -> Era {
        match self {
            Self::Kafka2_8 => Era::Kafka2_8,
            Self::Kafka3_9 => Era::Kafka3_9,
            Self::Kafka | Self::Redpanda => Era::Kafka4_1,
        }
    }
}

/// A broker in a container, which ends with this.
pub enum Broker {
    Kafka(ContainerAsync<Kafka>),
    Redpanda(ContainerAsync<Redpanda>),
}

impl Broker {
    pub async fn start(real: Real) -> Result<Self> {
        Ok(match real {
            Real::Kafka | Real::Kafka3_9 => {
                let (broker, tag) = if real == Real::Kafka3_9 {
                    (Kafka::default().with_jvm_image(), "3.9.1")
                } else {
                    (Kafka::default(), "4.1.1")
                };
                // It has one broker, and the defaults are for three.
                let broker = broker
                    .with_tag(tag)
                    .with_env_var("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
                    .with_env_var("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1")
                    .with_env_var("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "true")
                    .with_env_var("KAFKA_LOG_RETENTION_MS", "-1")
                    .with_env_var("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0");
                Broker::Kafka(broker.start().await?)
            }
            Real::Kafka2_8 => anyhow::bail!(
                "Kafka 2.8 requires an existing ZooKeeper-backed broker; pass its advertised address with --broker"
            ),
            Real::Redpanda => Broker::Redpanda(
                Redpanda::default()
                    // The fixture default is only 1000 partitions, including internal topics.
                    .with_cluster_property("topic_partitions_per_shard", 4000)
                    .start()
                    .await?,
            ),
        })
    }

    pub async fn address(&self) -> Result<String> {
        Ok(match self {
            Broker::Kafka(b) => {
                format!("127.0.0.1:{}", b.get_host_port_ipv4(KAFKA_PORT).await?)
            }
            Broker::Redpanda(b) => b.bootstrap_servers().await?,
        })
    }
}

/// The first answer that is different, after the fewest requests.
pub struct Difference {
    pub seed: u64,
    pub probe: Option<String>,
    pub requests: Vec<Request>,
    pub simulated: String,
    pub real: String,
    /// How many sequences have it.
    pub count: usize,
}

impl fmt::Display for Difference {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(probe) = &self.probe {
            writeln!(f, "probe {probe}:")?;
        } else {
            writeln!(f, "seed {}, {} times:", self.seed, self.count)?;
        }
        for (i, r) in self.requests.iter().enumerate() {
            writeln!(f, "  {i}: {:?}, version {}", r.ask, r.version)?;
        }
        writeln!(f, "  simulated {}", self.simulated)?;
        write!(f, "  real      {}", self.real)
    }
}

/// One runtime for each side and thread, because one of them has simulated time.
fn simulated<T>(seed: u64, which: Real, transaction_v2: bool, f: impl AsyncFnOnce(Side) -> T) -> T {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .rng_seed(tokio::runtime::RngSeed::from_bytes(&seed.to_be_bytes()))
        .build()
        .expect("a runtime");
    runtime.block_on(async {
        let sim = Sim::new(seed);
        sim.calm();
        let cluster = Cluster::start_single(sim.clone(), which.era());
        cluster.set_auto_topic_creation(which != Real::Redpanda);
        cluster.set_redpanda_mode(which == Real::Redpanda);
        cluster.set_transaction_v2(transaction_v2);
        let wire = Wire {
            cluster,
            host: Arc::new(Host::new("requests".into())),
            sim,
        };
        f(Side {
            network: Arc::new(wire),
            broker: "kafka-0:9092".into(),
            run: "r".into(),
            grace: Duration::from_secs(1),
        })
        .await
    })
}

fn real<T>(broker: &str, f: impl AsyncFnOnce(Side) -> T) -> T {
    static RUN: AtomicU64 = AtomicU64::new(0);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime");
    runtime.block_on(f(Side {
        network: Arc::new(Tcp),
        broker: broker.into(),
        run: format!("r{}-{}", std::process::id(), RUN.fetch_add(1, Relaxed)),
        // Also when many of them run at the same time.
        grace: Duration::from_millis(500),
    }))
}

struct Played {
    answers: Vec<String>,
    sent: Sent,
    cleanup_error: Option<String>,
}

async fn play(
    side: Side,
    versions: &Versions,
    requests: &[Request],
    cleanup: bool,
    probe: bool,
    describe_transactions: bool,
) -> Result<Played> {
    // Exact probes arrange singleton groups before observing them. Give that
    // setup time to finish; random multi-member histories must continue while
    // joins are still outstanding, since another step may unblock them.
    let group_grace = if probe {
        Duration::from_secs(8)
    } else {
        side.grace
    };
    let mut p = Player::new(side, versions.clone());
    let play = async {
        p.setup().await?;
        if probe && requests.iter().any(|r| matches!(r.ask, Ask::Init { .. })) {
            p.warm_producer_id_allocator().await?;
        }
        if probe && describe_transactions {
            p.warm_transaction_coordinators(requests).await?;
        }
        let answers = p.play(requests, group_grace).await;
        Ok::<_, anyhow::Error>((answers, p.sent()))
    }
    .await;
    let cleanup_error = if cleanup {
        p.cleanup().await.err()
    } else {
        None
    };
    match play {
        Ok((answers, sent)) => Ok(Played {
            answers,
            sent,
            cleanup_error,
        }),
        Err(e) if cleanup_error.is_some() => {
            Err(e.context(format!("also failed cleanup: {}", cleanup_error.unwrap())))
        }
        Err(e) => Err(e),
    }
}

type Mismatch = (usize, String, String);

fn difference(a: &[String], b: &[String]) -> Option<Mismatch> {
    (0..a.len().max(b.len())).find_map(|i| {
        let (a, b) = (a.get(i), b.get(i));
        (a != b).then(|| {
            (
                i,
                a.cloned().unwrap_or_else(|| "missing result".into()),
                b.cloned().unwrap_or_else(|| "missing result".into()),
            )
        })
    })
}

struct Comparison<'a> {
    broker: &'a str,
    versions: &'a Versions,
    which: Real,
    transaction_v2: bool,
    describe_transactions: bool,
    cleanup_errors: Mutex<BTreeMap<String, usize>>,
}

impl Comparison<'_> {
    fn play(&self, seed: u64, requests: &[Request], probe: bool) -> Result<(Played, Played)> {
        let a = simulated(seed, self.which, self.transaction_v2, async |side| {
            play(side, self.versions, requests, false, probe, false).await
        })
        .context("simulated fixture")?;
        let b = real(self.broker, async |side| {
            play(
                side,
                self.versions,
                requests,
                true,
                probe,
                self.describe_transactions,
            )
            .await
        })
        .context("real fixture")?;
        if let Some(e) = &b.cleanup_error {
            *self
                .cleanup_errors
                .lock()
                .expect("no panics here")
                .entry(e.clone())
                .or_default() += 1;
        }
        Ok((a, b))
    }

    fn first_difference(&self, seed: u64, requests: &[Request]) -> Result<Option<Mismatch>> {
        let (a, b) = self.play(seed, requests, false)?;
        Ok(difference(&a.answers, &b.answers))
    }
}

/// Do not collapse different offsets, generations, epochs, or other numeric values.
fn kind(requests: &[Request], (at, a, b): &Mismatch) -> (String, String, String) {
    let action = requests
        .get(*at)
        .map_or(String::new(), |r| format!("{:?}", r.ask));
    let name = action
        .split_once(" {")
        .map_or(action.as_str(), |(name, _)| name);
    (name.into(), a.clone(), b.clone())
}

fn shrink(
    comparison: &Comparison<'_>,
    seed: u64,
    mut requests: Vec<Request>,
    mut found: Mismatch,
) -> (Vec<Request>, Mismatch) {
    requests.truncate(found.0 + 1);
    let want = kind(&requests, &found);
    let mut at = 0;
    while at + 1 < requests.len() {
        let mut fewer = requests.clone();
        fewer.remove(at);
        match comparison.first_difference(seed, &fewer) {
            Ok(Some(d)) if kind(&fewer, &d) == want => {
                fewer.truncate(d.0 + 1);
                (requests, found) = (fewer, d);
            }
            _ => at += 1,
        }
    }
    (requests, found)
}

/// Replay controls. They do not change how an observed response is compared.
#[derive(Clone, Copy, Default)]
pub struct Options {
    pub keep: bool,
    pub random_only: bool,
}

/// Sends the same sequences to both, and returns one example for each kind of difference.
pub fn compare(which: Real, seeds: Range<u64>, threads: usize) -> Result<Vec<Difference>> {
    compare_with(which, None, seeds, threads, Options::default())
}

pub fn compare_with(
    which: Real,
    address: Option<&str>,
    seeds: Range<u64>,
    threads: usize,
    options: Options,
) -> Result<Vec<Difference>> {
    if let Some(address) = address {
        return compare_at_with(which, address, seeds, threads, options);
    }
    let runtime = tokio::runtime::Runtime::new()?;
    let container = runtime.block_on(Broker::start(which))?;
    let broker = runtime.block_on(container.address())?;
    let result = compare_at_with(which, &broker, seeds, threads, options);
    runtime.block_on(async { drop(container) });
    result
}

/// Compare against an already-running broker in the requested release era.
pub fn compare_at(
    which: Real,
    broker: &str,
    seeds: Range<u64>,
    threads: usize,
) -> Result<Vec<Difference>> {
    compare_at_with(which, broker, seeds, threads, Options::default())
}

fn compare_at_with(
    which: Real,
    broker: &str,
    seeds: Range<u64>,
    threads: usize,
    options: Options,
) -> Result<Vec<Difference>> {
    anyhow::ensure!(threads != 0, "at least one comparison thread is required");
    let theirs = real(broker, async |side| versions(&side).await).context("real capabilities")?;
    let era = which.era();
    let transaction_v2 = era == Era::Kafka4_1 && theirs.transaction_v2;
    let ours = simulated(0, which, transaction_v2, async |side| versions(&side).await)
        .context("simulated capabilities")?;
    let mut coverage = coverage(&ours, &theirs);
    if options.random_only {
        coverage.probes.clear();
    }
    println!("simulation advertised: {ours:?}");
    println!("broker advertised: {theirs:?}");
    println!("mutual client versions: {:?}", coverage.versions);
    for reason in &coverage.skipped {
        println!("not covered: {reason}");
    }
    let comparison = Comparison {
        broker,
        versions: &coverage.versions,
        which,
        transaction_v2,
        describe_transactions: matches!(which, Real::Kafka | Real::Kafka3_9)
            && theirs
                .advertised
                .get(&(ApiKey::DescribeTransactions as i16))
                .is_some_and(|&(lo, hi)| (lo..=hi).contains(&0)),
        cleanup_errors: Mutex::default(),
    };
    let next_probe = AtomicU64::new(0);
    let next = AtomicU64::new(seeds.start);
    let all = Mutex::new(BTreeMap::new());
    let probes = Mutex::new(BTreeMap::new());
    let errors = Mutex::new(BTreeMap::new());
    let same = AtomicU64::new(0);
    let unstable = AtomicU64::new(0);
    let different = AtomicU64::new(0);
    std::thread::scope(|s| {
        for _ in 0..threads {
            s.spawn(|| {
                while let Some(probe) = coverage
                    .probes
                    .get(next_probe.fetch_add(1, Relaxed) as usize)
                {
                    let result = compare_probe(&comparison, probe);
                    probes
                        .lock()
                        .expect("no panics here")
                        .insert(probe.name.clone(), result);
                }
                loop {
                    let seed = next.fetch_add(1, Relaxed);
                    if seed >= seeds.end {
                        return;
                    }
                    let requests = sequence_for(seed, comparison.versions);
                    // Real time passes on the other side, so only what happens twice counts.
                    let find = || comparison.first_difference(seed, &requests);
                    let found = match find() {
                        Ok(Some(found)) => found,
                        Ok(None) => {
                            same.fetch_add(1, Relaxed);
                            continue;
                        }
                        Err(e) => {
                            errors
                                .lock()
                                .expect("no panics here")
                                .insert(seed, format!("{e:#}"));
                            continue;
                        }
                    };
                    let kind_of = kind(&requests, &found);
                    match find() {
                        Ok(Some(again)) if kind(&requests, &again) == kind_of => {}
                        _ => {
                            unstable.fetch_add(1, Relaxed);
                            continue;
                        }
                    }
                    different.fetch_add(1, Relaxed);
                    let mut all = all.lock().expect("no panics here");
                    let entry = all
                        .entry(kind_of)
                        .or_insert_with(|| (0, seed, requests.clone(), found.clone()));
                    entry.0 += 1;
                    if seed < entry.1 {
                        (entry.1, entry.2, entry.3) = (seed, requests, found);
                    }
                }
            });
        }
    });
    let mut out = Vec::new();
    let mut matched = 0;
    let mut covered = 0;
    for (name, result) in probes.into_inner().expect("no panics here") {
        match result {
            Ok((sent, difference, missing)) => {
                covered += sent;
                if let Some(d) = difference {
                    out.push(d);
                } else if missing.is_empty() {
                    matched += 1;
                }
                for target in missing {
                    println!("probe target not sent: {name} {target}");
                }
            }
            Err(e) => println!("probe not covered: {name}: {e:#}"),
        }
    }
    let planned: usize = coverage.probes.iter().map(|p| p.targets.len()).sum();
    println!(
        "probes: {covered}/{planned} target frames sent on both sides; {matched}/{} histories matched",
        coverage.probes.len()
    );
    let failures = errors.into_inner().expect("no panics here");
    let mut grouped_failures: BTreeMap<_, (usize, u64)> = BTreeMap::new();
    for (seed, e) in &failures {
        grouped_failures
            .entry(e)
            .and_modify(|(count, _)| *count += 1)
            .or_insert((1, *seed));
    }
    for (e, (count, seed)) in grouped_failures {
        println!("setup failed {count} times (first seed {seed}): {e}");
    }
    let same = same.load(Relaxed);
    let different = different.load(Relaxed);
    let unstable = unstable.load(Relaxed);
    println!(
        "random histories: {} executed; {same} matched, {different} different, {unstable} non-reproducible differences; {} setup failures",
        same + different + unstable,
        failures.len()
    );
    let mut random: Vec<_> = all
        .into_inner()
        .expect("no panics here")
        .into_values()
        .collect();
    random.sort_by_key(|(count, seed, _, _)| (std::cmp::Reverse(*count), *seed));
    let random: Mutex<Vec<_>> = Mutex::new(random);
    let shrunk = Mutex::new(Vec::new());
    std::thread::scope(|s| {
        for _ in 0..threads {
            s.spawn(|| {
                loop {
                    let job = random.lock().expect("no panics here").pop();
                    let Some((count, seed, requests, found)) = job else {
                        return;
                    };
                    let (requests, (at, simulated, real)) = if options.keep {
                        (requests, found)
                    } else {
                        shrink(&comparison, seed, requests, found)
                    };
                    shrunk.lock().expect("no panics here").push(Difference {
                        seed,
                        probe: None,
                        requests,
                        simulated: format!("{at}: {simulated}"),
                        real: format!("{at}: {real}"),
                        count,
                    });
                }
            });
        }
    });
    let mut shrunk = shrunk.into_inner().expect("no panics here");
    shrunk.sort_by_key(|d| (std::cmp::Reverse(d.count), d.seed));
    out.extend(shrunk);
    for (error, count) in comparison
        .cleanup_errors
        .into_inner()
        .expect("no panics here")
    {
        println!("real topic cleanup failed {count} times: {error}");
    }
    Ok(out)
}

fn compare_probe(
    comparison: &Comparison<'_>,
    probe: &Probe,
) -> Result<(usize, Option<Difference>, Vec<String>)> {
    let (a, b) = comparison.play(0, &probe.requests, true)?;
    let mut sent = 0;
    let mut missing = Vec::new();
    for &(step, api, v) in &probe.targets {
        let key = (step, api as i16, v);
        if a.sent.contains(&key) && b.sent.contains(&key) {
            sent += 1;
        } else {
            missing.push(format!(
                "step {step}, {api:?} v{v} (sim {}, real {})",
                a.sent.contains(&key),
                b.sent.contains(&key)
            ));
        }
    }
    let found = difference(&a.answers, &b.answers).map(|(at, a, b)| Difference {
        seed: 0,
        probe: Some(probe.name.clone()),
        requests: probe.requests.clone(),
        simulated: format!("{at}: {a}"),
        real: format!("{at}: {b}"),
        count: 1,
    });
    Ok((sent, found, missing))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compares_response_values_and_lengths() {
        let a = vec!["ok 12".to_string()];
        let mut b = a.clone();
        b.push("ok 13".into());
        assert_eq!(difference(&a, &b).unwrap().0, 1);
        b[0] = "ok 13".into();
        assert_eq!(
            difference(&a, &b),
            Some((0, "ok 12".into(), "ok 13".into()))
        );
    }
}
