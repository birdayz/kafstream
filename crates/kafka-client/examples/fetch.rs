//! How fast the client reads a topic, without anything else.
//!
//! `cargo run --release -p kafka-client --example fetch -- <topic> <raw|decode> [clients] [threads] [partition MiB] [all MiB]`
//!
//! `raw` only fetches. `decode` also unpacks the batches and looks at each record. Several clients share the partitions, and
//! each of them has connections of its own.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

use kafka_client::client::{Client, EARLIEST, LATEST};
use kafka_client::fetcher::{FetchConfig, Fetcher};
use kafka_client::{Error, Result};
use tokio::time::Instant;

#[derive(Default)]
struct Seen {
    records: AtomicU64,
    bytes: AtomicU64,
    chunks: AtomicU64,
}

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let number = |i: usize, default: usize| {
        args.get(i)
            .map_or(default, |a| a.parse().expect("a number"))
    };
    let (topic, decode) = (args[0].clone(), args[1] == "decode");
    let (clients, threads) = (number(2, 1), number(3, 8));
    let config = FetchConfig {
        partition_max_bytes: (number(4, 1) << 20) as i32,
        max_bytes: (number(5, 32) << 20) as i32,
        ..FetchConfig::default()
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads)
        .enable_all()
        .build()?;
    runtime.block_on(run(topic, decode, clients, config))
}

async fn run(topic: String, decode: bool, clients: usize, config: FetchConfig) -> Result<()> {
    let brokers = std::env::var("KAFKA_BROKERS").expect("KAFKA_BROKERS");
    let first = Client::connect(&brokers, "bench").await?;
    let partitions = first
        .partition_count(&topic)
        .await?
        .expect("the topic exists");
    let mut fetchers = Vec::new();
    for _ in 0..clients {
        let client = Client::connect(&brokers, "bench").await?;
        fetchers.push(Fetcher::new(client, config.clone()));
    }
    let seen = Arc::new(Seen::default());
    let mut readers = Vec::new();
    for p in 0..partitions {
        let mut at = first.list_offset(&topic, p, EARLIEST, false).await?;
        let end = first.list_offset(&topic, p, LATEST, true).await?;
        let mut stream = fetchers[p as usize % clients].subscribe(&topic, p, at);
        let seen = seen.clone();
        readers.push(async move {
            let mut buf = Vec::new();
            while at < end {
                let chunk = stream.recv().await?;
                seen.chunks.fetch_add(1, Relaxed);
                if decode {
                    for batch in chunk.batches()? {
                        let (mut records, mut bytes) = (0, 0);
                        for r in batch.records(&mut buf)? {
                            let r = r?;
                            records += 1;
                            bytes += (r.key.map_or(0, <[u8]>::len) + r.value.map_or(0, <[u8]>::len))
                                as u64;
                        }
                        seen.records.fetch_add(records, Relaxed);
                        seen.bytes.fetch_add(bytes, Relaxed);
                    }
                } else {
                    seen.records
                        .fetch_add((chunk.next_offset - at) as u64, Relaxed);
                }
                at = chunk.next_offset;
            }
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
        "{:.2} M records/s, {:.0} MB/s unpacked, {:.0} records per chunk, {took:.1} s",
        get(&seen.records) / took / 1e6,
        get(&seen.bytes) / took / 1e6,
        get(&seen.records) / get(&seen.chunks),
    );
    Ok(())
}
