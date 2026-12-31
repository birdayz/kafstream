//! How fast the client reads a topic, without anything else.
//!
//! `cargo run --release -p kafka-client --example fetch -- <topic> <raw|decode> [name=value ..]`
//!
//! `raw` only fetches. `decode` also unpacks the batches and looks at each record. The options:
//!
//! - `clients=1`: they share the partitions, and each of them has connections of its own
//! - `threads=8`
//! - `partition=1024` and `all=51200`: `max.partition.fetch.bytes` and `fetch.max.bytes`, in KiB
//! - `buffered=2`: chunks for each partition
//! - `work=0`: nanoseconds of spin work per decoded record, or per offset in `raw` mode
//! - `slice=500`: after so many microseconds of that, others get their turn
//! - `seconds=0`: how long to read after the first chunk, or all of it
//!
//! Wait time is summed across readers after their first chunk. Only `recv()` after an empty queue counts.
//! Preload the topic and check that every partition has offsets left to measure waiting with a backlog.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;

use kafka_client::client::{Client, EARLIEST, LATEST};
use kafka_client::fetcher::{FetchConfig, Fetcher, IsolationLevel};
use kafka_client::{Error, Result};
use tokio::time::Instant;

#[derive(Default)]
struct Seen {
    records: AtomicU64,
    bytes: AtomicU64,
    chunks: AtomicU64,
    /// Of all readers together, while there was something to read.
    waited: AtomicU64,
    alive: AtomicU64,
    min_remaining: AtomicU64,
}

struct Options {
    decode: bool,
    clients: usize,
    work: u32,
    slice: Duration,
    seconds: u64,
}

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.len() < 2 || !matches!(args[1].as_str(), "raw" | "decode") {
        return Err(Error::protocol(
            "usage: fetch <topic> <raw|decode> [name=value ..]",
        ));
    }
    let number = |name: &str, default: usize| {
        let value = args
            .iter()
            .find_map(|a| a.strip_prefix(name)?.strip_prefix('='));
        value.map_or(default, |v| v.parse().expect("a number"))
    };
    let config = FetchConfig {
        max_partition_fetch_bytes: (number("partition", 1024) << 10) as i32,
        fetch_max_bytes: (number("all", 51200) << 10) as i32,
        buffered: number("buffered", 2),
        isolation_level: IsolationLevel::ReadCommitted,
        ..FetchConfig::default()
    };
    let options = Options {
        decode: args[1] == "decode",
        clients: number("clients", 1),
        work: number("work", 0) as u32,
        slice: Duration::from_micros(number("slice", 500) as u64),
        seconds: number("seconds", 0) as u64,
    };
    let threads = number("threads", 8);
    if config.buffered == 0 || options.clients == 0 || options.slice.is_zero() || threads == 0 {
        return Err(Error::protocol(
            "buffered, clients, slice and threads must be positive",
        ));
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads)
        .enable_all()
        .build()?;
    runtime.block_on(run(&args[0], options, config))
}

/// Takes as long as a real reader would, and lets others run in between.
async fn work(records: u64, options: &Options) {
    let mut left = Duration::from_nanos(u64::from(options.work).saturating_mul(records));
    while !left.is_zero() {
        let now = left.min(options.slice);
        let end = Instant::now() + now;
        while Instant::now() < end {
            std::hint::spin_loop();
        }
        left -= now;
        tokio::task::yield_now().await;
    }
}

async fn run(topic: &str, options: Options, config: FetchConfig) -> Result<()> {
    let brokers = std::env::var("KAFKA_BROKERS").expect("KAFKA_BROKERS");
    let first = Client::connect(&brokers, "bench").await?;
    let partitions = first
        .partition_count(topic)
        .await?
        .expect("the topic exists");
    let mut fetchers = Vec::new();
    for _ in 0..options.clients {
        let client = Client::connect(&brokers, "bench").await?;
        fetchers.push(Fetcher::new(client, config.clone()));
    }
    let seen = Arc::new(Seen {
        min_remaining: AtomicU64::new(u64::MAX),
        ..Seen::default()
    });
    let options = Arc::new(options);
    let mut readers = Vec::new();
    for p in 0..partitions {
        let mut at = first.list_offset(topic, p, EARLIEST, false).await?;
        let end = first.list_offset(topic, p, LATEST, true).await?;
        let mut stream = fetchers[p as usize % options.clients].subscribe(topic, p, at);
        let (seen, options) = (seen.clone(), options.clone());
        readers.push(async move {
            let mut buf = Vec::new();
            let (mut waited, mut started) = (Duration::ZERO, None);
            while at < end {
                let chunk = match stream.try_recv() {
                    Some(chunk) => chunk?,
                    None => {
                        let before = Instant::now();
                        let chunk = stream.recv().await?;
                        if started.is_some() {
                            waited += before.elapsed();
                        }
                        chunk
                    }
                };
                started.get_or_insert_with(Instant::now);
                seen.chunks.fetch_add(1, Relaxed);
                let records = if options.decode {
                    let (mut records, mut bytes) = (0, 0);
                    for batch in chunk.batches()? {
                        for r in batch.records(&mut buf)? {
                            let r = r?;
                            if r.offset < at {
                                continue;
                            }
                            records += 1;
                            bytes += (r.key.map_or(0, <[u8]>::len) + r.value.map_or(0, <[u8]>::len))
                                as u64;
                        }
                    }
                    seen.bytes.fetch_add(bytes, Relaxed);
                    records
                } else {
                    (chunk.next_offset - at) as u64
                };
                seen.records.fetch_add(records, Relaxed);
                work(records, &options).await;
                at = chunk.next_offset;
                if options.seconds > 0
                    && started.is_some_and(|s| s.elapsed().as_secs() >= options.seconds)
                {
                    break;
                }
            }
            seen.waited.fetch_add(waited.as_micros() as u64, Relaxed);
            let alive = started.map_or(Duration::ZERO, |s| s.elapsed());
            seen.alive.fetch_add(alive.as_micros() as u64, Relaxed);
            seen.min_remaining
                .fetch_min((end - at).max(0) as u64, Relaxed);
            Ok::<_, Error>(())
        });
    }
    let started = Instant::now();
    let running: Vec<_> = readers.into_iter().map(tokio::spawn).collect();
    for r in running {
        r.await.map_err(Error::protocol)??;
    }
    let took = started.elapsed().as_secs_f64();
    let get = |n: &AtomicU64| n.load(Relaxed) as f64;
    println!(
        "{:.2} M records/s, {:.0} MB/s unpacked, {:.0} records per chunk, {:.3}% of the time waited, {took:.1} s, minimum {} offsets left per partition",
        get(&seen.records) / took / 1e6,
        get(&seen.bytes) / took / 1e6,
        get(&seen.records) / get(&seen.chunks),
        100.0 * get(&seen.waited) / get(&seen.alive),
        seen.min_remaining.load(Relaxed),
    );
    Ok(())
}
