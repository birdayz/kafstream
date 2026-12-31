//! Random histories of the Kafka client (K-26): runs seeds until something fails, and says how to repeat it.

use std::collections::BTreeMap;
use std::io::Write;
use std::path::PathBuf;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use clap::Parser;
use kafka_sim::check::{Property, Violation};
use kafka_sim::run::{Outcome, run, twice};
use kafka_sim::shrink::shrink;
use kafka_sim::workload::Plan;

/// Of a run, in real time. They take some milliseconds.
const LONGEST: Duration = Duration::from_secs(60);

#[derive(Parser)]
struct Cli {
    /// The first seed.
    #[arg(long, default_value_t = 0)]
    seed: u64,
    /// How many.
    #[arg(long, default_value_t = 1)]
    count: u64,
    #[arg(long, default_value_t = 8)]
    threads: usize,
    /// Run each seed twice, and compare every byte.
    #[arg(long)]
    twice: bool,
    /// Go on after a failure, and count the different ones.
    #[arg(long)]
    all: bool,
    /// Do not look for a smaller plan.
    #[arg(long)]
    keep: bool,
    /// Run this plan, which was written after a failure.
    #[arg(long)]
    plan: Option<PathBuf>,
    /// Where to write the plans that fail.
    #[arg(long, default_value = "target/histories")]
    out: PathBuf,
    /// Compare seeded wire histories with the chosen broker release.
    #[cfg(feature = "containers")]
    #[arg(long)]
    against: Option<kafka_sim::compare::Real>,
    /// Use a running broker at HOST:PORT instead of starting one.
    #[cfg(feature = "containers")]
    #[arg(long, requires = "against")]
    broker: Option<String>,
    /// Replay random wire histories without also running the exact-version matrix.
    #[cfg(feature = "containers")]
    #[arg(long, requires = "against")]
    random_only: bool,
    /// For one seed or a saved plan, print the full history, including on failure.
    #[arg(long)]
    history: bool,
}

fn check(plan: &Plan, both: bool) -> Outcome {
    if both { twice(plan) } else { run(plan) }
}

fn show(plan: &Plan, outcome: &Outcome, history: bool) {
    println!("{plan}");
    if history {
        for e in &outcome.events {
            println!("{e}");
        }
    }
    println!("{:?}", outcome.stats);
    for v in outcome.violations.iter().take(10) {
        println!("{v}");
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "how long it takes for whoever looks at it"
)]
fn main() -> Result<()> {
    if std::env::var_os("RUST_LOG").is_some() {
        tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .with_writer(std::io::stderr)
            .without_time()
            .init();
    }
    let cli = Cli::parse();
    #[cfg(feature = "containers")]
    if let Some(real) = cli.against {
        let seeds = cli.seed..cli.seed + cli.count;
        let found = kafka_sim::compare::compare_with(
            real,
            cli.broker.as_deref(),
            seeds,
            cli.threads,
            kafka_sim::compare::Options {
                keep: cli.keep,
                random_only: cli.random_only,
            },
        )?;
        for d in &found {
            println!("{d}\n");
        }
        println!("{} differences", found.len());
        return Ok(());
    }
    if let Some(path) = &cli.plan {
        let text = std::fs::read_to_string(path).with_context(|| format!("{path:?}"))?;
        let plan: Plan = serde_json::from_str(&text)?;
        let outcome = check(&plan, cli.twice);
        show(&plan, &outcome, cli.history);
        match outcome.violations.len() {
            0 => return Ok(()),
            n => bail!("{n} things are wrong"),
        }
    }
    let (next, failed, records, faults, simulated) =
        <(AtomicU64, AtomicU64, AtomicU64, AtomicU64, AtomicU64)>::default();
    let failures: Mutex<Vec<(u64, Vec<Violation>)>> = Mutex::default();
    let started = Instant::now();
    // What each thread is working on, and since when.
    let working: Mutex<BTreeMap<u64, Instant>> = Mutex::default();
    let is_over = AtomicBool::new(false);
    std::thread::scope(|s| {
        s.spawn(|| {
            // Whoever does something for ever without waiting for anything cannot be stopped from inside.
            while !is_over.load(Relaxed) {
                std::thread::sleep(Duration::from_millis(200));
                let working = working.lock().expect("no panics here");
                let mut slow = working
                    .iter()
                    .filter(|(_, since)| since.elapsed() > LONGEST);
                if let Some((seed, _)) = slow.next() {
                    println!("seed {seed}: does not end");
                    std::process::exit(1);
                }
            }
        });
        let threads = (0..cli.threads.min(cli.count as usize)).map(|_| {
            s.spawn(|| {
                while cli.all || failed.load(Relaxed) == 0 {
                    let i = next.fetch_add(1, Relaxed);
                    if i >= cli.count {
                        return;
                    }
                    let seed = cli.seed + i;
                    let plan = Plan::new(seed);
                    let now = Instant::now();
                    working.lock().expect("no panics here").insert(seed, now);
                    let outcome = check(&plan, cli.twice);
                    working.lock().expect("no panics here").remove(&seed);
                    records.fetch_add(outcome.stats.acknowledged, Relaxed);
                    faults.fetch_add(outcome.stats.faults, Relaxed);
                    simulated.fetch_add(outcome.simulated.as_millis() as u64, Relaxed);
                    if cli.count == 1 && (cli.history || outcome.violations.is_empty()) {
                        show(&plan, &outcome, cli.history);
                    }
                    if let Some(v) = outcome.violations.first() {
                        failed.fetch_add(1, Relaxed);
                        println!("seed {seed}: {v}");
                        let mut all = failures.lock().expect("no panics here");
                        all.push((seed, outcome.violations));
                    }
                }
            })
        });
        let threads: Vec<_> = threads.collect();
        for t in threads {
            let _ = t.join();
        }
        is_over.store(true, Relaxed);
    });
    println!(
        "{} of {} seeds failed, {} records, {} faults, {:.1} hours simulated in {:.0} s",
        failed.load(Relaxed),
        next.load(Relaxed).min(cli.count),
        records.load(Relaxed),
        faults.load(Relaxed),
        simulated.load(Relaxed) as f64 / 3.6e6,
        started.elapsed().as_secs_f64()
    );
    let mut failures = failures.into_inner().expect("no panics here");
    if failures.is_empty() {
        return Ok(());
    }
    failures.sort_by_key(|(seed, _)| *seed);
    // One of each kind.
    let mut kinds: Vec<(Property, usize)> = Vec::new();
    for (seed, violations) in &failures {
        let property = violations[0].property;
        if let Some(kind) = kinds.iter_mut().find(|k| k.0 == property) {
            kind.1 += 1;
            continue;
        }
        kinds.push((property, 1));
        if cli.keep {
            continue;
        }
        let plan = Plan::new(*seed);
        println!("\n=== seed {seed}, {property:?}: looking for a smaller plan");
        let both = property == Property::Repeatable;
        let small = shrink(&plan, property, cli.threads, |p| check(p, both).violations);
        let outcome = check(&small, both);
        show(&small, &outcome, true);
        std::fs::create_dir_all(&cli.out)?;
        let path = cli.out.join(format!("{seed}-{property:?}.json"));
        std::fs::File::create(&path)?.write_all(&serde_json::to_vec_pretty(&small)?)?;
        println!(
            "repeat it: cargo run -p kafka-sim -- --plan {}",
            path.display()
        );
        println!("the whole: cargo run -p kafka-sim -- --seed {seed}");
    }
    bail!("{} seeds failed: {kinds:?}", failures.len());
}
