//! Runs seeds until something fails.

use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Instant;

use anyhow::{Context, Result, bail};
use clap::Parser;
use simulation::run::{BUGS, IcebergBug, Options, run};

#[derive(Parser)]
struct Cli {
    /// The first seed.
    #[arg(long, default_value_t = 0)]
    seed: u64,
    /// How many.
    #[arg(long, default_value_t = 1)]
    count: u64,
    /// Run each seed twice, and compare every step.
    #[arg(long)]
    twice: bool,
    #[arg(long)]
    without_faults: bool,
    /// Write to Iceberg tables instead of the simulated sink.
    #[arg(long)]
    iceberg: bool,
    /// Put this known bug into the library: ForgetPlaces, DeleteNamed, CommitBeforeStage, ReadUncommitted, EvictEarly,
    /// OutOfTurn, SameKey, LoadOver, DropWhileLoading, WaitForMemory, IgnoreMissing, SinkBeforeCommit, EndFirst,
    /// OwnClock, ForgetIdleTick, OpenCalls, CloseLate, IgnoreGates, DeleteEarly, ForgetPairs, KeepOld, ForgetUnsent,
    /// ForgetRepair, MissingAtOnce, AwayIsMissing, KeepSchemaId.
    #[arg(long)]
    bug: Option<String>,
    /// Go on after a failure.
    #[arg(long)]
    all: bool,
    #[arg(long, default_value_t = 8)]
    threads: usize,
}

fn main() -> Result<()> {
    if std::env::var_os("RUST_LOG").is_some() {
        tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .with_writer(std::io::stderr)
            .without_time()
            .init();
    }
    let cli = Cli::parse();
    let iceberg_bug = cli.bug.as_ref().and_then(|name| {
        [
            IcebergBug::ForgetAttempts,
            IcebergBug::NoVersionCheck,
            IcebergBug::SaveAfterCommit,
            IcebergBug::IgnoreExternal,
            IcebergBug::ReplaceDeleteVector,
            IcebergBug::OutdatedMerge,
            IcebergBug::NoMergeCountCheck,
        ]
        .into_iter()
        .find(|b| format!("{b:?}") == *name)
    });
    let bug = match &cli.bug {
        _ if iceberg_bug.is_some() => None,
        None => None,
        Some(name) => {
            let bug = BUGS.into_iter().find(|b| format!("{b:?}") == *name);
            Some(bug.with_context(|| format!("no bug {name:?}, only {BUGS:?}"))?)
        }
    };
    let options = Options {
        without_faults: cli.without_faults,
        bug,
        iceberg: cli.iceberg,
        iceberg_bug,
    };
    let (next, failed, steps, simulated) = Default::default();
    let (next, failed, steps, simulated): (AtomicU64, AtomicU64, AtomicU64, AtomicU64) =
        (next, failed, steps, simulated);
    let started = Instant::now();
    std::thread::scope(|s| {
        for _ in 0..cli.threads.min(cli.count as usize) {
            s.spawn(|| {
                while cli.all || failed.load(Relaxed) == 0 {
                    let i = next.fetch_add(1, Relaxed);
                    if i >= cli.count {
                        return;
                    }
                    let seed = cli.seed + i;
                    let result = run(seed, &options).and_then(|a| {
                        if cli.twice {
                            let b = run(seed, &options)?;
                            if a != b {
                                bail!("two runs are different: {:?} {:?}", a.trace, b.trace);
                            }
                        }
                        Ok(a)
                    });
                    match result {
                        Ok(r) => {
                            steps.fetch_add(r.trace.0, Relaxed);
                            simulated.fetch_add(r.simulated.as_millis() as u64, Relaxed);
                            if cli.count == 1 {
                                println!("{r:#?}");
                            }
                        }
                        Err(e) => {
                            failed.fetch_add(1, Relaxed);
                            println!("seed {seed}: {e:#}");
                        }
                    }
                }
            });
        }
    });
    println!(
        "{} of {} seeds failed, {} steps, {:.1} hours simulated in {:.0} s",
        failed.load(Relaxed),
        next.load(Relaxed).min(cli.count),
        steps.load(Relaxed),
        simulated.load(Relaxed) as f64 / 3.6e6,
        started.elapsed().as_secs_f64()
    );
    match failed.load(Relaxed) {
        0 => Ok(()),
        n => bail!("{n} seeds failed"),
    }
}
