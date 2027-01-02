//! How fast the producer for single records is, to compare it with `rdkafka_performance -P`.
//!
//! `cargo run --release -p kafka-client --example send -- <topic> <partitions> [name=value ...]`
//!
//! `count` (5000000), `size` (100), `tasks` (1), `threads` (4), `wait` (false: whether the result of each record is looked
//! at) and `keys` (0: so many different ones) are for this program, and everything else is a setting of the producer, such
//! as `linger.ms=5`.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;

use cpu_time::ProcessTime;
use kafka_client::client::Client;
use kafka_client::send::{Producer, ProducerConfig, Record};
use kafka_client::{ClientConfig, Error, Result};
use tokio::time::Instant;

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let (topic, partitions) = (args[0].clone(), args[1].parse().expect("a number"));
    let mut own = [
        ("count", 5_000_000),
        ("size", 100),
        ("tasks", 1),
        ("threads", 4),
        ("keys", 0),
        ("txn", 0),
    ];
    let mut wait = false;
    let brokers = std::env::var("KAFKA_BROKERS").expect("KAFKA_BROKERS");
    let mut pairs = vec![
        ("bootstrap.servers", brokers.as_str()),
        ("client.id", "bench"),
    ];
    for arg in &args[2..] {
        let (name, value) = arg.split_once('=').expect("name=value");
        if let Some((_, own)) = own.iter_mut().find(|(n, _)| *n == name) {
            *own = value.parse().expect("a number");
        } else if name == "wait" {
            wait = value == "true";
        } else {
            pairs.push((name, value));
        }
    }
    let mut settings = pairs.into_iter().collect();
    let client = ClientConfig::from_settings(&mut settings)?;
    let mut config = ProducerConfig::from_settings(&mut settings)?;
    settings.finish()?;
    let [count, size, tasks, threads, keys, txn] = own.map(|(_, n)| n);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads as usize)
        .enable_all()
        .build()?;
    let load = Load {
        count: count / tasks,
        size: size as usize,
        keys,
        wait,
    };
    if txn > 0 {
        config.transactional_id = Some(topic.clone());
        return runtime.block_on(transactions(topic, partitions, client, config, load, txn));
    }
    runtime.block_on(run(topic, partitions, client, config, load, tasks))
}

#[derive(Clone, Copy)]
struct Load {
    count: u64,
    size: usize,
    keys: u64,
    wait: bool,
}

async fn run(
    topic: String,
    partitions: i32,
    client: ClientConfig,
    config: ProducerConfig,
    load: Load,
    tasks: u64,
) -> Result<()> {
    let client = Client::new(client)?;
    client.update_metadata(&[]).await?;
    client.create_topic(&topic, partitions, 1, &[]).await?;
    let producer = Producer::new(client, config)?;
    producer.partitions(&topic).await?;
    let topic: Arc<str> = topic.into();
    let failed = Arc::new(AtomicU64::new(0));
    let (start, cpu) = (Instant::now(), ProcessTime::try_now()?);
    let mut running = Vec::new();
    for _ in 0..tasks {
        let (producer, topic, failed) = (producer.clone(), topic.clone(), failed.clone());
        running.push(tokio::spawn(async move {
            let value = vec![b'x'; load.size];
            let mut sent = Vec::new();
            for i in 0..load.count {
                let key = (i % load.keys.max(1)).to_be_bytes();
                let mut record = Record::new(&topic).value(&value);
                if load.keys > 0 {
                    record = record.key(&key);
                }
                let result = producer.send(record).await?;
                if load.wait {
                    sent.push(result);
                    if sent.len() == 10_000 {
                        for s in sent.drain(..) {
                            failed.fetch_add(u64::from(s.await.is_err()), Relaxed);
                        }
                    }
                }
            }
            for s in sent {
                failed.fetch_add(u64::from(s.await.is_err()), Relaxed);
            }
            Ok::<_, Error>(())
        }));
    }
    for r in running {
        r.await.map_err(Error::protocol)??;
    }
    producer.flush().await;
    let (took, cpu) = (start.elapsed(), cpu_per_record(cpu, load.count * tasks)?);
    let n = (load.count * tasks) as f64;
    println!(
        "{:.3} M records/s, {:.1} MB/s, {:.0} ns of CPU for each record, {} failed",
        n / took.as_secs_f64() / 1e6,
        n * load.size as f64 / took.as_secs_f64() / 1e6,
        cpu,
        failed.load(Relaxed),
    );
    producer.close(Duration::from_secs(30)).await;
    Ok(())
}

/// So many transactions, one after the other, each with the same number of records.
async fn transactions(
    topic: String,
    partitions: i32,
    client: ClientConfig,
    config: ProducerConfig,
    load: Load,
    txn: u64,
) -> Result<()> {
    let client = Client::new(client)?;
    client.update_metadata(&[]).await?;
    client.create_topic(&topic, partitions, 1, &[]).await?;
    let producer = Producer::new(client, config)?;
    producer.init_transactions().await?;
    let value = vec![b'x'; load.size];
    let start = Instant::now();
    for _ in 0..txn {
        producer.begin().await?;
        for _ in 0..load.count / txn {
            // The commit fails if one of them does.
            drop(producer.send(Record::new(&topic).value(&value)).await?);
        }
        producer.commit().await?;
    }
    println!(
        "{:.0} transactions/s",
        txn as f64 / start.elapsed().as_secs_f64()
    );
    Ok(())
}

fn cpu_per_record(start: ProcessTime, records: u64) -> std::io::Result<f64> {
    Ok(start.try_elapsed()?.as_nanos() as f64 / records as f64)
}

#[test]
fn process_clock_counts_work() {
    let start = ProcessTime::try_now().unwrap();
    for i in 0..1_000_000 {
        std::hint::black_box(i);
    }
    assert!(cpu_per_record(start, 1_000_000).unwrap() > 0.0);
}
