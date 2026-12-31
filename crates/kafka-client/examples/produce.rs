//! How fast the client writes, without anything else.
//!
//! `cargo run --release -p kafka-client --example produce -- <topic> <producers> <clients> <batch bytes> [seconds] [threads] [txn]`
//!
//! Each producer writes to a partition of its own, as fast as its batches are acknowledged. The producers share the
//! connections of so many clients. With `txn`, each batch is a transaction.

use std::sync::Arc;
use std::time::Duration;

use kafka_client::client::Client;
use kafka_client::compression::KafkaCompression;
use kafka_client::producer::Producer;
use kafka_client::records::BatchBuilder;
use kafka_client::{Error, Result};
use tokio::time::Instant;

const VALUE: [u8; 100] = [b'x'; 100];

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let number = |i: usize, default: usize| {
        args.get(i)
            .map_or(default, |a| a.parse().expect("a number"))
    };
    let (producers, clients, bytes) = (number(1, 1), number(2, 1), number(3, 100_000));
    let (seconds, threads) = (number(4, 5), number(5, 8));
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads)
        .enable_all()
        .build()?;
    let topic: Arc<str> = args[0].as_str().into();
    let txn = args.get(6).is_some_and(|a| a == "txn");
    runtime.block_on(run(topic, producers, clients, bytes, seconds as u64, txn))
}

async fn run(
    topic: Arc<str>,
    producers: usize,
    clients: usize,
    bytes: usize,
    seconds: u64,
    txn: bool,
) -> Result<()> {
    let brokers = std::env::var("KAFKA_BROKERS").expect("KAFKA_BROKERS");
    let mut all = Vec::new();
    for _ in 0..clients {
        all.push(Client::connect(&brokers, "bench").await?);
    }
    all[0]
        .create_topic(&topic, producers as i32, 1, &[])
        .await?;
    let end = Instant::now() + Duration::from_secs(seconds);
    let mut running = Vec::new();
    for p in 0..producers {
        let (client, topic) = (all[p % clients].clone(), topic.clone());
        running.push(tokio::spawn(async move {
            let (id, timeout) = (format!("{topic}-{p}"), Duration::from_secs(60));
            let codec = KafkaCompression::None;
            let mut producer = match txn {
                true => Producer::transactional(client, &id, timeout, codec).await?,
                false => Producer::idempotent(client, codec).await?,
            };
            let (mut records, mut waits) = (0u64, Vec::new());
            while Instant::now() < end {
                let mut b = BatchBuilder::default();
                while b.size() + VALUE.len() <= bytes || b.is_empty() {
                    b.push(0, None, Some(&VALUE));
                }
                records += b.count() as u64;
                let started = Instant::now();
                producer.send([(&topic, p as i32, &mut b)]).await?;
                match txn {
                    true => producer.commit("bench", &[]).await?,
                    false => producer.flush().await?,
                }
                waits.push(started.elapsed());
            }
            Ok::<_, Error>((records, waits))
        }));
    }
    let (mut records, mut waits) = (0, Vec::new());
    for r in running {
        let (n, w) = r.await.map_err(Error::protocol)??;
        records += n;
        waits.extend(w);
    }
    waits.sort();
    let at = |q: f64| waits[(waits.len() as f64 * q) as usize].as_secs_f64() * 1e3;
    println!(
        "{producers} producers, {clients} clients, batches of {bytes}: {:.2} M records/s, {:.0} batches/s, p50 {:.1} ms, \
         p99 {:.1} ms",
        records as f64 / seconds as f64 / 1e6,
        waits.len() as f64 / seconds as f64,
        at(0.5),
        at(0.99)
    );
    Ok(())
}
