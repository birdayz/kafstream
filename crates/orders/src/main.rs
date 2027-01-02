//! Example application: totals per customer from a stream of orders.
//!
//! `gen` writes orders, `run` processes them and `check` proves that each one was counted exactly once.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::{Duration, Instant, SystemTime};

use ::iceberg::{Catalog, TableIdent};
use anyhow::{Context, Result, bail, ensure};
use clap::{Args, Parser, Subcommand, ValueEnum};
use kafka_client::client::{EARLIEST, LATEST};
use kafka_client::compression::KafkaCompression;
use kafka_client::fetcher::{FetchConfig, Fetcher, IsolationLevel};
use kafka_client::producer::Producer;
use kafka_client::records::{BatchBuilder, Headers};
use kafka_client::{Client, Security};
use kafstream::layout::{Layout, open_store};
use kafstream::meter::{Latency, Metered};
use kafstream::runtime::{Machine, RawRecord, Room, World, partition_for};
use kafstream::state::AppReader;
use kafstream::{App, Codec, Config, SchemaRegistry, StatsSnapshot, Topic, Topology};
use kafstream_otel::Telemetry;
use prost::Message;

mod postgres_latency;
#[cfg(feature = "buffa-bench")]
#[allow(unused_imports, clippy::derivable_impls)]
mod buffa_shop {
    include!(concat!(env!("OUT_DIR"), "/shop.v1.mod.rs"));
}
mod shop {
    include!(concat!(env!("OUT_DIR"), "/shop.v1.rs"));
    pub const DESCRIPTORS: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/descriptors.pb"));
}
use shop::{Order, Status, Totals};
use tokio::signal::unix::{SignalKind, signal};

#[global_allocator]
static ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[derive(Parser)]
struct Cli {
    #[arg(long, env = "KAFKA_BROKERS", default_value = "127.0.0.1:19092")]
    brokers: String,
    /// Worker threads.
    #[arg(long, default_value_t = 4)]
    threads: usize,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Write orders.
    Gen {
        #[command(flatten)]
        orders: Orders,
        #[arg(long, default_value_t = 32)]
        partitions: i32,
        /// Orders per second, 0 for as fast as possible.
        #[arg(long, default_value_t = 0)]
        rate: u64,
        /// Milliseconds between two batches for a partition, if there is a rate. Each thread sends its own.
        #[arg(long, default_value_t = 10)]
        tick: u64,
        /// Give each order a trace, and say for so many percent of them that somebody wants to see it.
        #[arg(long)]
        sampled: Option<f64>,
    },
    /// Run the application.
    Run(Run),
    /// Only write the output of another application to an Iceberg table.
    Sink {
        #[arg(long)]
        app: String,
        #[arg(long)]
        topic: String,
        #[arg(long, env = "KSTREAMS_STATE", default_value = "s3://state")]
        state: String,
        #[command(flatten)]
        iceberg: Iceberg,
        #[arg(long, default_value_t = 30)]
        seconds: u64,
    },
    /// Compare the Iceberg table with what it should be.
    CheckTable {
        #[command(flatten)]
        orders: Orders,
        #[command(flatten)]
        iceberg: Iceberg,
    },
    /// Compare the state, as somebody sees it who only reads it, with what is committed. All orders have to be paid, as
    /// those of `gen`, and it must not be with `--rekey`.
    State {
        #[arg(long)]
        app: String,
        #[arg(long)]
        topic: String,
        #[arg(long, env = "KSTREAMS_STATE", default_value = "s3://state")]
        state: String,
    },
    /// Compare the output with what it should be.
    Check {
        #[command(flatten)]
        orders: Orders,
        #[arg(long, default_value = "totals")]
        output: String,
        /// The output has every single change, not just one per checkpoint.
        #[arg(long)]
        every_change: bool,
        /// Read it without waiting for checkpoints, and only look at the last value of each customer.
        #[arg(long, conflicts_with = "every_change")]
        early: bool,
    },
    /// Measure how long it takes until an order shows up in the committed output.
    Latency {
        #[arg(long, default_value = "totals")]
        output: String,
        #[arg(long)]
        postgres: Option<String>,
        #[arg(long, default_value = "orders_history")]
        postgres_table: String,
        #[arg(long, default_value = "order-totals")]
        app: String,
        /// Until an Iceberg history contains them.
        #[command(flatten)]
        iceberg: Iceberg,
        #[arg(long, default_value_t = 20)]
        seconds: u64,
        /// Until it can be read by those who do not wait for the checkpoint.
        #[arg(long)]
        early: bool,
    },
    /// Delete a topic.
    Drop { topics: Vec<String> },
}

#[derive(Args, Clone)]
struct Orders {
    #[arg(long, default_value = "orders")]
    topic: String,
    #[arg(long, default_value_t = 1_000_000)]
    records: u64,
    #[arg(long, default_value_t = 100_000)]
    customers: u64,
    /// Number of the first order. Each number stands for the same customer and amount every time.
    #[arg(long, default_value_t = 0)]
    first: u64,
}

#[derive(Clone, Copy, ValueEnum)]
enum EmitArg {
    Every,
    Checkpoint,
}

#[derive(Args)]
struct Iceberg {
    /// Write the changes to this Iceberg table, for example `shop.totals`.
    #[arg(long)]
    iceberg: Option<String>,
    /// Keep one row per customer in the Iceberg table instead of one per change.
    #[arg(long)]
    upsert: bool,
    /// Seconds between two commits to the Iceberg table.
    #[arg(long, default_value_t = 10)]
    iceberg_interval: u64,
    /// Iceberg REST catalog.
    #[arg(
        long,
        env = "ICEBERG_CATALOG",
        default_value = "http://127.0.0.1:18181/catalog"
    )]
    catalog: String,
    #[arg(long, env = "ICEBERG_WAREHOUSE", default_value = "dev")]
    warehouse: String,
}

impl Iceberg {
    fn lake(&self) -> kafstream_iceberg::Iceberg {
        kafstream_iceberg::Iceberg::new(&self.catalog, &self.warehouse)
            .freshness(Duration::from_secs(self.iceberg_interval))
    }
}

#[derive(Args)]
struct Run {
    #[arg(long, default_value = "orders")]
    topic: String,
    #[arg(long, default_value = "totals")]
    output: String,
    #[arg(long, default_value = "order-totals")]
    app: String,
    #[arg(long, env = "KSTREAMS_STATE", default_value = "s3://state")]
    state: String,
    #[arg(long, value_enum, default_value = "checkpoint")]
    emit: EmitArg,
    /// Checkpoint interval in milliseconds.
    #[arg(long, default_value_t = 1000)]
    interval: u64,
    /// Checkpoints between two times that the changes are written to the actual keys.
    #[arg(long, default_value_t = 10)]
    apply_every: u64,
    /// `none`, `lz4` or `zstd`, for the files of the state.
    #[arg(long)]
    compress_state: Option<Codec>,
    /// The same for the write-ahead log.
    #[arg(long)]
    compress_wal: Option<Codec>,
    /// MiB of memory to use, instead of what the container has.
    #[arg(long)]
    memory: Option<u64>,
    /// Pretends that there is only memory for so many KiB of state, up to 32 MiB, for tests.
    #[arg(long)]
    state_memory: Option<u64>,
    #[arg(long)]
    instance: Option<String>,
    /// Append each paid order's new customer total to Postgres.
    #[arg(long)]
    postgres: Option<String>,
    #[arg(long, default_value = "orders_history")]
    postgres_table: String,
    /// Send the orders through a repartition topic first.
    #[arg(long)]
    rekey: bool,
    #[command(flatten)]
    iceberg: Iceberg,
    /// Latency to add to object storage, in milliseconds.
    #[arg(long, default_value_t = 0)]
    write_latency: u64,
    #[arg(long, default_value_t = 0)]
    read_latency: u64,
    /// Stop when all orders that exist now are processed.
    #[arg(long)]
    until_end: bool,
    /// Stop after this many seconds.
    #[arg(long)]
    seconds: Option<u64>,
    /// Print progress every second.
    #[arg(long)]
    progress: bool,
    /// How many requests with early results are sent per second, to measure what they cost.
    #[arg(long)]
    early_requests: Option<u32>,
    /// Start a trace for every so many orders that have none.
    #[arg(long, default_value_t = 0)]
    trace_one_in: u64,
}

/// Only the crash test asks the application to abort at an Iceberg event.
struct Crash {
    step: String,
    left: std::sync::atomic::AtomicUsize,
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Crash {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        if event.metadata().name() == self.step && self.left.fetch_sub(1, Relaxed) == 1 {
            eprintln!("KSTREAMS_CRASH: {}", self.step);
            std::process::abort();
        }
    }
}

fn main() -> Result<()> {
    use tracing_subscriber::prelude::*;
    let crash = std::env::var("KSTREAMS_CRASH").ok().and_then(|spec| {
        let (step, n) = spec.split_once(':')?;
        let crash = Crash {
            step: step.to_owned(),
            left: n.parse::<usize>().ok()?.into(),
        };
        step.starts_with("iceberg-").then(|| {
            crash.with_filter(tracing_subscriber::filter::filter_fn(|m| {
                m.name().starts_with("iceberg-")
            }))
        })
    });
    let log = tracing_subscriber::fmt::layer()
        .with_writer(std::io::stderr)
        .with_ansi(false)
        .with_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or("warn".into()),
        );
    let telemetry = Telemetry::from_env("orders")?;
    tracing_subscriber::registry()
        .with(log)
        .with(telemetry.logs())
        .with(crash)
        .init();
    let cli = Cli::parse();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(cli.threads)
        .enable_all()
        .build()?;
    runtime.block_on(async {
        match cli.command {
            Command::Gen {
                orders,
                partitions,
                rate,
                tick,
                sampled,
            } => {
                generate(
                    &cli.brokers,
                    orders,
                    partitions,
                    (rate, tick),
                    cli.threads as u64,
                    sampled,
                )
                .await
            }
            Command::Run(args) => run(&cli.brokers, args, cli.threads).await,
            Command::Sink {
                app,
                topic,
                state,
                iceberg,
                seconds,
            } => {
                let topology = Topology::new(&app).descriptors(shop::DESCRIPTORS);
                let totals = topology.stream(Topic::<String, Totals>::named(topic));
                let name = iceberg.iceberg.as_deref().context("--iceberg is missing")?;
                let lake = iceberg.lake();
                if iceberg.upsert {
                    totals
                        .reduce("newest", |_, new| new)
                        .to_sink("iceberg", lake.table(name).key("customer"));
                } else {
                    totals.to_sink("iceberg", lake.stream(name).key("customer"));
                }
                let app = App::new(topology, Config::new(&cli.brokers, &state));
                app.run_until(tokio::time::sleep(Duration::from_secs(seconds)))
                    .await
            }
            Command::CheckTable { orders, iceberg } => check_table(orders, iceberg).await,
            Command::State { app, topic, state } => {
                check_state(&cli.brokers, &app, &topic, &state).await
            }
            Command::Check {
                orders,
                output,
                every_change,
                early,
            } => check(&cli.brokers, orders, &output, every_change, early).await,
            Command::Latency {
                output,
                seconds,
                early,
                postgres,
                postgres_table,
                app,
                iceberg,
            } => match postgres {
                Some(url) => postgres_latency::measure(&url, &app, &postgres_table, seconds).await,
                None if iceberg.iceberg.is_some() => iceberg_latency(&app, iceberg, seconds).await,
                None => latency(&cli.brokers, &output, seconds, early).await,
            },
            Command::Drop { topics } => {
                let client =
                    Client::connect_with(&cli.brokers, "orders-drop", Security::from_env()?)
                        .await?;
                for t in topics {
                    client.delete_topic(&t).await?;
                }
                Ok(())
            }
        }
    })
}

fn now_ms() -> i64 {
    SystemTime::UNIX_EPOCH
        .elapsed()
        .expect("clock is after 1970")
        .as_millis() as i64
}

fn hash(i: u64) -> u64 {
    let mut z = i.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// Customer and amount of an order. The rest is decoration.
fn order(i: u64, customers: u64) -> (u64, i64) {
    let h = hash(i);
    (h % customers, (hash(h) % 50_000) as i64 + 1)
}

async fn generate(
    brokers: &str,
    orders: Orders,
    partitions: i32,
    (rate, tick): (u64, u64),
    threads: u64,
    sampled: Option<f64>,
) -> Result<()> {
    let client = Client::connect_with(brokers, "orders-gen", Security::from_env()?).await?;
    client
        .create_topic(&orders.topic, partitions, 1, &[])
        .await?;
    let started = Instant::now();
    let mut writers = tokio::task::JoinSet::new();
    for w in 0..threads {
        let (client, orders) = (client.clone(), orders.clone());
        writers.spawn(async move {
            let topic: Arc<str> = orders.topic.as_str().into();
            let mut producer = Producer::idempotent(client, KafkaCompression::Lz4).await?;
            let mut parts: Vec<BatchBuilder> = (0..partitions).map(|_| Default::default()).collect();
            let mut buf = Vec::new();
            // Small batches at a fixed rate, large ones otherwise.
            let (batch_bytes, every) = if rate > 0 { (usize::MAX, rate * tick / 1000) } else { (200 << 10, 0) };
            for (n, i) in (w..orders.records).step_by(threads as usize).enumerate() {
                let (customer, amount_cents) = order(orders.first + i, orders.customers);
                let now = now_ms();
                let h = hash(i ^ 0xabcdef);
                let value = Order {
                    customer: format!("c{customer:08}"),
                    amount_cents,
                    currency: "EUR".into(),
                    status: Status::Paid.into(),
                    item: format!("item-{:06}", h % 50_000),
                    quantity: (h >> 20) as i32 % 9 + 1,
                    created_ms: now,
                    note: format!("{h:016x} please leave the parcel at the back door {:016x} and ring {:016x} twice, thanks", hash(h), hash(h + 1)),
                };
                buf.clear();
                value.encode(&mut buf)?;
                let key = value.customer.as_bytes();
                let p = partition_for(key, partitions as usize);
                let mut headers = Headers::new();
                if let Some(percent) = sampled {
                    let trace = u128::from(hash(i + 1)) << 64 | u128::from(h);
                    let is_sampled = ((h % 10_000) as f64) < percent * 100.0;
                    let flags = u8::from(is_sampled);
                    headers.insert("traceparent", format!("00-{trace:032x}-{:016x}-{flags:02x}", h | 1));
                }
                parts[p].push_with(now, Some(key), Some(&buf), headers.as_ref());
                if parts[p].size() >= batch_bytes {
                    producer.send([(&topic, p as i32, &mut parts[p])]).await?;
                }
                if every > 0 && (n as u64 + 1).is_multiple_of((every / threads).max(1)) {
                    let all = parts.iter_mut().enumerate().map(|(p, b)| (&topic, p as i32, b));
                    producer.send(all).await?;
                    let due = Duration::from_secs_f64(i as f64 / rate as f64);
                    tokio::time::sleep(due.saturating_sub(started.elapsed())).await;
                }
            }
            let all = parts.iter_mut().enumerate().map(|(p, b)| (&topic, p as i32, b));
            producer.send(all).await?;
            producer.flush().await?;
            anyhow::Ok(())
        });
    }
    while let Some(r) = writers.join_next().await {
        r??;
    }
    let secs = started.elapsed().as_secs_f64();
    println!(
        "{} orders in {secs:.1} s, {:.2} M/s",
        orders.records,
        orders.records as f64 / secs / 1e6
    );
    Ok(())
}

async fn topology(args: &Run) -> Result<Topology> {
    let t = Topology::new(&args.app).descriptors(shop::DESCRIPTORS);
    let totals = Topic::named(&args.output);
    #[cfg(feature = "buffa-bench")]
    let input = Topic::<String, buffa_shop::Order>::named(&args.topic);
    #[cfg(feature = "buffa-owned")]
    let input = input.owned();
    #[cfg(feature = "buffa-bench")]
    let mut orders = t
        .stream(input)
        .filter(|o| o.status == buffa_shop::Status::Paid);
    #[cfg(not(feature = "buffa-bench"))]
    let mut orders = t
        .stream(Topic::<String, Order>::named(&args.topic))
        .filter(|o| o.status() == Status::Paid);
    if args.rekey {
        orders = orders.repartition("by-customer", |o| o.customer.to_owned());
    }
    let customers = orders.aggregate("customers", |t: &mut Totals, o| {
        t.orders += 1;
        t.amount_cents += o.amount_cents;
        t.largest_cents = t.largest_cents.max(o.amount_cents);
        t.last_order_ms = o.created_ms;
        // Moving it would be shorter, but this keeps the memory of the old one.
        o.item.clone_into(&mut t.last_item);
    });
    if let Some(url) = &args.postgres {
        let db = kafstream_postgres::Postgres::new(url, &args.app)?;
        let sink = db.stream(&args.postgres_table).key("customer").await?;
        customers.changes().to_sink(&args.postgres_table, sink);
    }
    match args.emit {
        EmitArg::Every => {
            customers.changes().to(totals);
        }
        EmitArg::Checkpoint => drop(customers.to(totals)),
    }
    if let Some(name) = &args.iceberg.iceberg {
        let lake = args.iceberg.lake();
        if args.iceberg.upsert {
            customers.to_sink("iceberg", lake.table(name).key("customer"));
        } else {
            customers
                .changes()
                .to_sink("iceberg", lake.stream(name).key("customer"));
        }
    }
    Ok(t)
}

#[tokio::test]
async fn iceberg_does_not_depend_on_the_output_topic() -> Result<()> {
    use kafstream::testing::TestDriver;
    for (emit, upsert) in [("checkpoint", false), ("every", true)] {
        let cli =
            Cli::try_parse_from(["orders", "run", "--emit", emit, "--iceberg", "test.orders"])?;
        let Command::Run(mut args) = cli.command else {
            unreachable!()
        };
        args.iceberg.upsert = upsert;
        let mut driver = TestDriver::new(topology(&args).await?);
        for _ in 0..2 {
            let order = Order {
                status: Status::Paid.into(),
                amount_cents: 7,
                ..Order::default()
            };
            driver.send(Topic::<String, Order>::new("orders"), "a", order);
        }
        let topic = driver.received(Topic::<String, Totals>::new("totals"));
        let sink = driver.received_sink::<String, Totals>("iceberg");
        let counts: Vec<_> = sink.into_iter().map(|r| r.value.unwrap().orders).collect();
        if upsert {
            assert_eq!(topic.len(), 2);
            assert_eq!(counts, [2]);
        } else {
            assert_eq!(topic.len(), 1);
            assert_eq!(counts, [1, 2]);
        }
    }
    Ok(())
}

/// Others use almost all of the memory, and leave this for the state.
struct Pretend(u64);

impl Machine for Pretend {
    fn memory(&self, held: u64) -> Room {
        const LIMIT: u64 = 64 << 20;
        // Half of a limit this small stays free.
        Room {
            limit: LIMIT,
            used: LIMIT / 2 - self.0 + held,
        }
    }
}

/// (user + system time in seconds, peak memory in MiB)
fn usage() -> (f64, u64) {
    // SAFETY: getrusage fills in the struct, and all-zero is a valid value for it.
    let u = unsafe {
        let mut u: libc::rusage = std::mem::zeroed();
        libc::getrusage(libc::RUSAGE_SELF, &mut u);
        u
    };
    let secs = |t: libc::timeval| t.tv_sec as f64 + t.tv_usec as f64 / 1e6;
    (
        secs(u.ru_utime) + secs(u.ru_stime),
        u.ru_maxrss as u64 / 1024,
    )
}

async fn run(brokers: &str, args: Run, threads: usize) -> Result<()> {
    // Before anything else, because without a handler these signals end the process at once.
    let mut term = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut config = Config::new(brokers, &args.state);
    config.security = Security::from_env()?;
    config.schema_registry = SchemaRegistry::from_env()?;
    config.checkpoint_interval = Duration::from_millis(args.interval);
    config.threads = threads;
    config.apply_every = args.apply_every;
    config.trace_one_in = args.trace_one_in;
    let compression = &mut config.compression;
    compression.state = args.compress_state.unwrap_or(compression.state);
    compression.wal = args.compress_wal.unwrap_or(compression.wal);
    config.memory = args.memory.map(|mib| mib << 20);
    config.instance_id = args.instance.clone();
    // So that the tests that kill instances do not take long.
    config.session_timeout = Duration::from_secs(10);
    let latency = Latency {
        write: Duration::from_millis(args.write_latency),
        read: Duration::from_millis(args.read_latency),
    };
    let (store, requests) = Metered::new(open_store(&args.state)?, latency);
    let mut world = World::real();
    if let Some(n) = args.early_requests {
        world.early_requests = n;
    }
    if let Some(kib) = args.state_memory {
        world.machine = Some(Arc::new(Pretend((kib << 10).min(32 << 20))));
    }
    let app = App::new(topology(&args).await?, config)
        .object_store(Arc::new(store))
        .world(world);
    let stats = app.stats();
    let started = Instant::now();

    let client = Client::connect_with(brokers, "orders-run", Security::from_env()?).await?;
    let end = async {
        if !args.until_end {
            return std::future::pending().await;
        }
        // The rekeyed topic is still growing, so look at the input of the last step only when the first
        // one is done.
        let mut topics = vec![args.topic.clone()];
        if args.rekey {
            topics.push(format!("{}-by-customer-repartition", args.app));
        }
        for topic in topics {
            caught_up(&client, &args.app, &topic).await?;
        }
        Ok(())
    };
    let time = async {
        match args.seconds {
            Some(s) => tokio::time::sleep(Duration::from_secs(s)).await,
            None => std::future::pending().await,
        }
    };
    let progress = async {
        let mut last = stats.snapshot();
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let now = stats.snapshot();
            if args.progress {
                let backlog = args
                    .postgres
                    .as_ref()
                    .or(args.iceberg.iceberg.as_ref())
                    .map_or_else(String::new, |_| {
                        format!("  sink waiting {} KiB", now.sink_backlog_bytes / 1024)
                    });
                eprintln!(
                    "{:>5.1}s  {:>7.0} k/s  loaded {:>7}  checkpoint p50 {:.0} ms  p99 {:.0} ms{backlog}  {}",
                    started.elapsed().as_secs_f64(),
                    (now.input - last.input) as f64 / 1000.0,
                    now.loaded - last.loaded,
                    stats.checkpoint.quantile(0.5),
                    stats.checkpoint.quantile(0.99),
                    room(&now),
                );
            }
            last = now;
        }
    };
    let processed = std::cell::Cell::new(Duration::ZERO);
    let stop = async {
        tokio::select! {
            r = end => if let Err::<(), anyhow::Error>(e) = r { eprintln!("cannot see progress: {e:#}") },
            () = time => {}
            () = progress => {}
            _ = interrupt.recv() => {}
            _ = term.recv() => {}
        }
        processed.set(started.elapsed());
    };
    app.run_until(stop).await?;

    let s = stats.snapshot();
    let secs = processed.get().as_secs_f64();
    let (cpu, rss) = usage();
    let per_record = |x: f64| x / (s.input.max(1)) as f64;
    println!(
        "input              {} records in {secs:.1} s, {:.2} M/s",
        s.input,
        s.input as f64 / secs / 1e6
    );
    println!("output             {} records", s.output);
    println!(
        "cpu                {:.1} s, {:.0} ns per record, {:.0} ns of that processing",
        cpu,
        per_record(cpu * 1e9),
        per_record(s.processing.as_nanos() as f64)
    );
    println!("memory             {rss} MiB peak");
    println!("room               {}", room(&s));
    println!(
        "state              {} changes, {} keys written, {} preloaded, {} loaded",
        s.changed_keys, s.applied_keys, s.preloaded, s.loaded
    );
    let q = |h: &kafstream::Histogram| {
        format!(
            "p50 {:.0} ms, p99 {:.0} ms",
            h.quantile(0.5),
            h.quantile(0.99)
        )
    };
    println!("state durable      {}", q(&stats.stage));
    println!("checkpoint         {}", q(&stats.checkpoint));
    println!("task start         {}", q(&stats.start));
    println!("task restarts      {}", s.restarts);
    let r = |a: &std::sync::atomic::AtomicU64| a.load(Relaxed);
    println!(
        "object storage     {} writes ({} MiB), {} lists, {} reads: ${:.4}",
        r(&requests.writes),
        r(&requests.bytes_written) >> 20,
        r(&requests.lists),
        r(&requests.reads),
        requests.cost()
    );
    Ok(())
}

/// What the application makes of its memory.
fn room(s: &StatsSnapshot) -> String {
    format!(
        "limit {} used {} state {} of {} MiB, dropped {} after {:.0} s, held up {:.1} s",
        s.memory_limit >> 20,
        s.memory_used >> 20,
        s.state_bytes >> 20,
        s.state_budget >> 20,
        s.dropped,
        s.state_age.as_secs_f64(),
        s.held_up.as_secs_f64()
    )
}

async fn check_state(brokers: &str, app: &str, topic: &str, state: &str) -> Result<()> {
    let client = Client::connect_with(brokers, "orders-state", Security::from_env()?).await?;
    let store = open_store(state)?;
    let Ok((info, _)) = Layout::new(app).load(&*store).await else {
        println!("no state yet");
        return Ok(());
    };
    let sub = info.subs.first().context("no tasks")?;
    let states = AppReader::new(store, app).with_wal(client.clone());
    let (mut seen, mut newer) = (0, 0);
    for p in 0..sub.partitions {
        let Some(reader) = states.task(sub, p).await? else {
            continue;
        };
        let mut orders = 0;
        if let Some((id, _)) = reader.store("customers") {
            let mut all = reader.scan(id, b"").await?;
            while let Some((_, value)) = all.next().await? {
                orders += Totals::decode(value)?.orders as i64;
            }
        }
        // Meanwhile there may have been another commit.
        let after = client.latest_committed_offsets(app, &[(topic, p)]).await?;
        let most = after.values().next().map_or(0, |c| c.offset);
        let least = reader.offset(topic).unwrap_or(0);
        ensure!(
            (least..=most).contains(&orders),
            "partition {p}: the state has {orders} orders, and {least} to {most} are committed"
        );
        seen += orders;
        newer += i32::from(orders > least);
    }
    println!("the state has all {seen} orders that are committed, {newer} partitions were newer");
    Ok(())
}

/// Waits until the group has committed everything that is in the topic now.
async fn caught_up(client: &Client, group: &str, topic: &str) -> Result<()> {
    let n = client
        .partition_count(topic)
        .await?
        .context("no such topic")?;
    let mut ends = HashMap::new();
    for p in 0..n {
        ends.insert(p, client.list_offset(topic, p, LATEST, true).await?);
    }
    loop {
        let parts: Vec<_> = ends.keys().map(|p| (topic, *p)).collect();
        let committed = client.committed_offsets(group, &parts).await?;
        // The last offsets can be transaction markers, which are not worth a checkpoint.
        let slack = if topic.ends_with("-repartition") {
            1
        } else {
            0
        };
        ends.retain(|p, end| {
            let at = committed
                .get(&(topic.to_string(), *p))
                .map_or(0, |c| c.offset);
            at + slack < *end
        });
        if ends.is_empty() {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Reads all partitions up to their current end.
async fn read_all(
    brokers: &str,
    topic: &str,
    read_committed: bool,
    mut f: impl FnMut(&RawRecord<'_>) -> Result<()>,
) -> Result<()> {
    let client = Client::connect_with(brokers, "orders-read", Security::from_env()?).await?;
    let fetcher = Fetcher::new(
        client.clone(),
        FetchConfig {
            isolation_level: match read_committed {
                true => IsolationLevel::ReadCommitted,
                false => IsolationLevel::ReadUncommitted,
            },
            ..Default::default()
        },
    );
    let n = client
        .partition_count(topic)
        .await?
        .context("no such topic")?;
    let mut buf = Vec::new();
    for p in 0..n {
        let end = client.list_offset(topic, p, LATEST, true).await?;
        let mut at = client.list_offset(topic, p, EARLIEST, true).await?;
        let mut stream = fetcher.subscribe(topic, p, at);
        while at < end {
            let fetched = stream.recv().await?;
            for b in fetched.batches()? {
                for r in b.records(&mut buf)? {
                    f(&r?)?;
                }
            }
            at = fetched.next_offset;
        }
    }
    Ok(())
}

/// Number of orders and sum for each customer.
fn expected(orders: &Orders) -> HashMap<String, (u64, i64)> {
    let mut want: HashMap<String, (u64, i64)> = HashMap::new();
    for i in 0..orders.records {
        let (customer, amount) = order(orders.first + i, orders.customers);
        let e = want.entry(format!("c{customer:08}")).or_default();
        e.0 += 1;
        e.1 += amount;
    }
    want
}

/// Reads the table with iceberg-rust, which has its own implementation of deletion vectors.
async fn connect_catalog(iceberg: &Iceberg) -> Result<(impl ::iceberg::Catalog, TableIdent)> {
    use ::iceberg::CatalogBuilder;
    use iceberg_catalog_rest::{
        REST_CATALOG_PROP_URI, REST_CATALOG_PROP_WAREHOUSE, RestCatalogBuilder,
    };
    let name = iceberg.iceberg.as_ref().context("--iceberg is missing")?;
    let properties = HashMap::from([
        (REST_CATALOG_PROP_URI.to_string(), iceberg.catalog.clone()),
        (
            REST_CATALOG_PROP_WAREHOUSE.to_string(),
            iceberg.warehouse.clone(),
        ),
        (
            "header.X-Iceberg-Access-Delegation".to_string(),
            "vended-credentials".to_string(),
        ),
    ]);
    let storage = iceberg_storage_opendal::OpenDalResolvingStorageFactory::new();
    let catalog = RestCatalogBuilder::default()
        .with_storage_factory(Arc::new(storage))
        .load("check", properties)
        .await?;
    Ok((catalog, TableIdent::from_strs(name.split('.'))?))
}

async fn check_table(orders: Orders, iceberg: Iceberg) -> Result<()> {
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Int32Type, Int64Type};
    use futures::TryStreamExt;
    let (catalog, name) = connect_catalog(&iceberg).await?;
    let table = catalog.load_table(&name).await?;
    let scan = table
        .scan()
        .select([
            "customer",
            "_task",
            "_checkpoint",
            "_row",
            "orders",
            "amount_cents",
        ])
        .build()?;
    let mut batches = scan.to_arrow().await?;
    let mut sorted = Vec::new();
    while let Some(batch) = batches.try_next().await? {
        let column = |name| batch.column_by_name(name).expect("selected column");
        let keys = column("customer").as_string::<i32>();
        let partitions = column("_task").as_primitive::<Int32Type>();
        let number = |name| column(name).as_primitive::<Int64Type>();
        for i in 0..batch.num_rows() {
            let id = (
                partitions.value(i),
                number("_checkpoint").value(i),
                number("_row").value(i),
            );
            sorted.push((
                id,
                keys.value(i).to_string(),
                number("orders").value(i),
                number("amount_cents").value(i),
            ));
        }
    }
    sorted.sort_unstable_by_key(|row| row.0);
    ensure!(
        sorted.windows(2).all(|pair| pair[0].0 < pair[1].0),
        "duplicate Iceberg row number"
    );
    let rows = sorted.len() as u64;
    let mut got = HashMap::new();
    for (_, key, n, amount) in sorted {
        if iceberg.upsert {
            ensure!(!got.contains_key(&key), "two rows for {key}");
        } else {
            let last = got.get(&key).map_or(0, |&(n, _)| n);
            ensure!(n == last + 1, "{key}: order {n} follows {last}");
        }
        got.insert(key, (n, amount));
    }
    let want = expected(&orders);
    for (key, (n, amount)) in &want {
        let t = got.get(key).with_context(|| format!("{key} is missing"))?;
        ensure!(
            (t.0 as u64, t.1) == (*n, *amount),
            "{key}: {t:?}, should be ({n}, {amount})"
        );
    }
    ensure!(
        got.len() == want.len(),
        "{} customers, should be {}",
        got.len(),
        want.len()
    );
    if !iceberg.upsert {
        ensure!(
            rows == orders.records,
            "{rows} rows, should be {}",
            orders.records
        );
    }
    println!("{name} is correct: {rows} rows, {} customers", want.len());
    Ok(())
}

async fn check(
    brokers: &str,
    orders: Orders,
    output: &str,
    every_change: bool,
    early: bool,
) -> Result<()> {
    let want = expected(&orders);
    let mut got: HashMap<String, Totals> = HashMap::new();
    let mut rows = 0u64;
    read_all(brokers, output, !early, |r| {
        rows += 1;
        let key = str::from_utf8(r.key.unwrap_or_default())?.to_string();
        let t = Totals::decode(r.value.unwrap_or_default())?;
        let last = got.get(&key).map_or(0, |t| t.orders);
        if every_change {
            ensure!(
                t.orders == last + 1,
                "{key}: order {} follows {last}",
                t.orders
            );
        } else if !early {
            // After a crash, some values are written again.
            ensure!(t.orders > last, "{key}: order {} follows {last}", t.orders);
        }
        got.insert(key, t);
        Ok(())
    })
    .await?;
    for (key, (n, amount)) in &want {
        let t = got.get(key).with_context(|| format!("{key} is missing"))?;
        if (t.orders, t.amount_cents) != (*n, *amount) {
            bail!(
                "{key}: {} orders and {} cents, should be {n} and {amount}",
                t.orders,
                t.amount_cents
            );
        }
    }
    ensure!(
        got.len() == want.len(),
        "{} customers, should be {}",
        got.len(),
        want.len()
    );
    if early {
        println!("the last value of each customer is right, also for readers that do not wait");
        return Ok(());
    }
    println!(
        "exactly once: {} orders, {} customers, {rows} output records",
        orders.records,
        want.len()
    );
    Ok(())
}

#[test]
fn first_visible_iceberg_checkpoint() -> Result<()> {
    let polls = BTreeMap::from([(5, 120), (7, 180)]);
    let visible = |checkpoint| visible_at(checkpoint, 3, Some(&polls));
    assert_eq!(visible(3)?, None);
    assert_eq!(visible(4)?, Some(120)); // One poll saw two commits at once.
    assert_eq!(visible(5)?, Some(120));
    assert_eq!(visible(7)?, Some(180));
    assert!(visible(8).is_err());
    let ms = Duration::from_millis;
    assert_eq!(poll_median(&mut [ms(400), ms(2), ms(200)])?, ms(200));
    assert!(poll_median(&mut [ms(400), ms(2), ms(201)]).is_err());
    Ok(())
}

fn visible_at(
    checkpoint: i64,
    start: i64,
    polls: Option<&BTreeMap<i64, i64>>,
) -> Result<Option<i64>> {
    if checkpoint <= start {
        return Ok(None);
    }
    let (_, visible) = polls
        .and_then(|s| s.range(checkpoint..).next())
        .context("row past the last observed checkpoint")?;
    Ok(Some(*visible))
}

fn poll_median(polls: &mut [Duration]) -> Result<Duration> {
    ensure!(!polls.is_empty(), "no catalog polls");
    polls.sort_unstable();
    let median = polls[polls.len() / 2];
    ensure!(
        median <= Duration::from_millis(200),
        "catalog polls too slow for a useful measurement: median {median:?}"
    );
    Ok(median)
}

/// A history row identifies its write, not a Kafka output offset. Record when each
/// write first became visible, then scan once, outside the measurement.
async fn iceberg_latency(app: &str, iceberg: Iceberg, seconds: u64) -> Result<()> {
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Int32Type, Int64Type, TimestampMicrosecondType};
    use futures::TryStreamExt;
    ensure!(
        !iceberg.upsert,
        "latency needs an Iceberg history, not --upsert"
    );
    let (catalog, name) = connect_catalog(&iceberg).await?;
    let mut table = catalog.load_table(&name).await?;
    ensure!(
        table
            .metadata()
            .current_schema()
            .field_id_by_name("_tombstone")
            .is_some(),
        "latency needs an Iceberg history"
    );
    let start = checkpoints(&table, app)?;
    let mut seen: HashMap<i32, BTreeMap<i64, i64>> = HashMap::new();
    let mut polls = Vec::new();
    let until = Instant::now() + Duration::from_secs(seconds);
    while Instant::now() < until {
        tokio::time::sleep(Duration::from_millis(20)).await;
        let began = Instant::now();
        table = catalog.load_table(&name).await?;
        let now = now_ms();
        polls.push(began.elapsed());
        for (partition, checkpoint) in checkpoints(&table, app)? {
            seen.entry(partition)
                .or_default()
                .entry(checkpoint)
                .or_insert(now);
        }
    }
    let median = poll_median(&mut polls)?;
    let histogram = kafstream::Histogram::default();
    let mut count = 0;
    let scan = table
        .scan()
        .select(["_task", "_checkpoint", "_timestamp"])
        .build()?;
    let mut batches = scan.to_arrow().await?;
    while let Some(batch) = batches.try_next().await? {
        let col = |name| batch.column_by_name(name).expect("selected column");
        let partitions = col("_task").as_primitive::<Int32Type>();
        let checkpoints = col("_checkpoint").as_primitive::<Int64Type>();
        let times = col("_timestamp").as_primitive::<TimestampMicrosecondType>();
        for i in 0..batch.num_rows() {
            let p = partitions.value(i);
            let checkpoint = checkpoints.value(i);
            let start = start.get(&p).copied().unwrap_or_default();
            let Some(visible) = visible_at(checkpoint, start, seen.get(&p))? else {
                continue;
            };
            histogram.record(Duration::from_millis(
                (visible - times.value(i) / 1000).max(0) as u64,
            ));
            count += 1;
        }
    }
    ensure!(count > 0, "no new rows observed");
    let metadata = table.metadata();
    let snapshot = metadata.current_snapshot().context("no snapshot")?;
    let files = snapshot
        .summary()
        .additional_properties
        .get("total-data-files")
        .context("no data file count")?;
    println!(
        "Iceberg: {files} data files, {} snapshots",
        metadata.snapshots().count()
    );
    let q = |q| histogram.quantile(q);
    println!(
        "input to Iceberg history ({count} rows, includes up to 20 ms of polling plus the catalog request, median {median:?}): p50 {:.0} ms, p99 {:.0} ms, max {:.0} ms",
        q(0.5),
        q(0.99),
        q(1.0)
    );
    Ok(())
}

fn checkpoints(table: &::iceberg::table::Table, app: &str) -> Result<HashMap<i32, i64>> {
    let properties = table.metadata().properties();
    ensure!(
        properties
            .keys()
            .filter(|k| k.starts_with("kstreams."))
            .count()
            == 1,
        "latency needs a single writer application"
    );
    let app = app.replace('%', "%25").replace('.', "%2E");
    let property = format!("kstreams.{app}.iceberg");
    let json: serde_json::Value = serde_json::from_str(
        properties
            .get(&property)
            .context("not written by this application")?,
    )?;
    let mut found = HashMap::new();
    for (task, at) in json["tasks"].as_object().context("missing tasks")? {
        let (_, partition) = task.rsplit_once('/').context("invalid task")?;
        let checkpoint = at["checkpoint"].as_i64().context("missing checkpoint")?;
        ensure!(
            found.insert(partition.parse()?, checkpoint).is_none(),
            "several tasks for the same partition"
        );
    }
    Ok(found)
}

async fn latency(brokers: &str, topic: &str, seconds: u64, early: bool) -> Result<()> {
    let client = Client::connect_with(brokers, "orders-latency", Security::from_env()?).await?;
    let config = FetchConfig {
        isolation_level: match early {
            true => IsolationLevel::ReadUncommitted,
            false => IsolationLevel::ReadCommitted,
        },
        ..Default::default()
    };
    let fetcher = Fetcher::new(client.clone(), config);
    let n = client
        .partition_count(topic)
        .await?
        .context("no such topic")?;
    let histogram = Arc::new(kafstream::Histogram::default());
    let mut readers = tokio::task::JoinSet::new();
    for p in 0..n {
        let end = client.list_offset(topic, p, LATEST, !early).await?;
        let mut stream = fetcher.subscribe(topic, p, end);
        let histogram = histogram.clone();
        readers.spawn(async move {
            let mut buf = Vec::new();
            loop {
                let batches = stream.recv().await?.batches()?;
                let now = now_ms();
                for b in batches {
                    for r in b.records(&mut buf)? {
                        let age = (now - r?.timestamp).max(0) as u64;
                        histogram.record(Duration::from_millis(age));
                    }
                }
            }
            #[allow(unreachable_code)]
            anyhow::Ok(())
        });
    }
    tokio::select! {
        () = tokio::time::sleep(Duration::from_secs(seconds)) => {}
        Some(r) = readers.join_next() => r??,
    }
    let q = |q| histogram.quantile(q);
    println!(
        "input to {} output: p50 {:.0} ms, p99 {:.0} ms, max {:.0} ms",
        if early { "early" } else { "committed" },
        q(0.5),
        q(0.99),
        q(1.0)
    );
    Ok(())
}
