//! Example application: totals per customer from a stream of orders.
//!
//! `gen` writes orders, `run` processes them and `check` proves that each one was counted exactly once.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use ::iceberg::{Catalog, TableIdent};
use anyhow::{Context, Result, bail, ensure};
use clap::{Args, Parser, Subcommand, ValueEnum};
use kafka_client::Client;
use kafka_client::client::{EARLIEST, LATEST};
use kafka_client::compression::KafkaCompression;
use kafka_client::fetcher::{FetchConfig, Fetcher};
use kafka_client::producer::Producer;
use kafka_client::records::BatchBuilder;
use kstreams::layout::open_store;
use kstreams::meter::{Latency, Metered};
use kstreams::runtime::{RawRecord, partition_for};
use kstreams::{App, Config, Topic, Topology};
use kstreams_iceberg::IcebergSink;
use prost::Message;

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
    },
    /// Run the application.
    Run(Run),
    /// Only write the output of another application to an Iceberg table.
    Sink {
        #[arg(long)]
        app: String,
        #[arg(long)]
        topic: String,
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
    /// Compare the output with what it should be.
    Check {
        #[command(flatten)]
        orders: Orders,
        #[arg(long, default_value = "totals")]
        output: String,
        /// The output has every single change, not just one per checkpoint.
        #[arg(long)]
        every_change: bool,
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
        /// Until the table has them that is written from `output`.
        #[command(flatten)]
        iceberg: Iceberg,
        #[arg(long, default_value_t = 20)]
        seconds: u64,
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
    fn add_to(&self, topology: &Topology, topic: Topic<String, Totals>) -> Result<()> {
        if let Some(table) = &self.iceberg {
            let mut sink = IcebergSink::new(&self.catalog, &self.warehouse, table)
                .interval(Duration::from_secs(self.iceberg_interval));
            if self.upsert {
                sink = sink.upsert();
            }
            topology.add(sink.from_topic(topic, shop::DESCRIPTORS)?);
        }
        Ok(())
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
    /// Entries that each task keeps in memory.
    #[arg(long, default_value_t = 1_000_000)]
    cached: usize,
    /// Entries that each task loads before it starts processing.
    #[arg(long, default_value_t = 1_000_000)]
    preload: usize,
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
}

fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or("warn".into()),
        )
        .with_writer(std::io::stderr)
        .with_ansi(false)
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
            } => generate(&cli.brokers, orders, partitions, rate, cli.threads as u64).await,
            Command::Run(args) => run(&cli.brokers, args).await,
            Command::Sink {
                app,
                topic,
                iceberg,
                seconds,
            } => {
                let topology = Topology::new(&app);
                iceberg.add_to(&topology, Topic::named(topic))?;
                let app = App::new(topology, Config::new(&cli.brokers, "memory:///"));
                app.run_until(tokio::time::sleep(Duration::from_secs(seconds)))
                    .await
            }
            Command::CheckTable { orders, iceberg } => check_table(orders, iceberg).await,
            Command::Check {
                orders,
                output,
                every_change,
            } => check(&cli.brokers, orders, &output, every_change).await,
            Command::Latency {
                output,
                seconds,
                postgres,
                postgres_table,
                app,
                iceberg,
            } => match postgres {
                Some(url) => postgres_latency(&url, &app, &postgres_table, seconds).await,
                None if iceberg.iceberg.is_some() => {
                    iceberg_latency(&cli.brokers, &output, iceberg, seconds).await
                }
                None => latency(&cli.brokers, &output, seconds).await,
            },
            Command::Drop { topics } => {
                let client = Client::connect(&cli.brokers, "orders-drop").await?;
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
    rate: u64,
    threads: u64,
) -> Result<()> {
    let client = Client::connect(brokers, "orders-gen").await?;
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
            let (batch_bytes, tick) = if rate > 0 { (usize::MAX, rate / 100) } else { (200 << 10, 0) };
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
                parts[p].push(now, Some(key), Some(&buf));
                if parts[p].size() >= batch_bytes {
                    producer.send([(&topic, p as i32, &mut parts[p])]).await?;
                }
                if tick > 0 && (n as u64 + 1).is_multiple_of((tick / threads).max(1)) {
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
    let mut orders = t
        .stream(Topic::<String, Order>::named(&args.topic))
        .filter(|o| o.status() == Status::Paid);
    if args.rekey {
        orders = orders.key_by("by-customer", |o| o.customer.clone());
    }
    let customers = orders.aggregate("customers", |t: &mut Totals, o| {
        t.orders += 1;
        t.amount_cents += o.amount_cents;
        t.largest_cents = t.largest_cents.max(o.amount_cents);
        t.last_order_ms = o.created_ms;
        // Moving it would be shorter, but this keeps the memory of the old one.
        t.last_item.clone_from(&o.item);
    });
    if let Some(url) = &args.postgres {
        let db = kstreams_postgres::Postgres::new(url, &args.app)?;
        let sink = db.stream(&args.postgres_table).await?;
        customers.changes().to_sink(&args.postgres_table, sink);
    }
    match args.emit {
        EmitArg::Every => customers.changes().to(totals),
        EmitArg::Checkpoint => customers.to(totals),
    }
    args.iceberg.add_to(&t, totals)?;
    Ok(t)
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

async fn run(brokers: &str, args: Run) -> Result<()> {
    // Before anything else, because without a handler these signals end the process at once.
    let mut term = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut config = Config::new(brokers, &args.state);
    config.checkpoint_interval = Duration::from_millis(args.interval);
    config.apply_every = args.apply_every;
    config.cached_entries = args.cached;
    config.preloaded_entries = args.preload;
    config.instance_id = args.instance.clone();
    // So that the tests that kill instances do not take long.
    config.session_timeout = Duration::from_secs(10);
    let latency = Latency {
        write: Duration::from_millis(args.write_latency),
        read: Duration::from_millis(args.read_latency),
    };
    let (store, requests) = Metered::new(open_store(&args.state)?, latency);
    let app = App::new(topology(&args).await?, config).object_store(Arc::new(store));
    let stats = app.stats();
    let started = Instant::now();

    let client = Client::connect(brokers, "orders-run").await?;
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
                let backlog = args.postgres.as_ref().map_or_else(String::new, |_| {
                    format!("  sink waiting {} KiB", now.sink_backlog_bytes / 1024)
                });
                eprintln!(
                    "{:>5.1}s  {:>7.0} k/s  loaded {:>7}  checkpoint p50 {:.0} ms  p99 {:.0} ms{backlog}",
                    started.elapsed().as_secs_f64(),
                    (now.input - last.input) as f64 / 1000.0,
                    now.loaded - last.loaded,
                    stats.checkpoint.quantile(0.5),
                    stats.checkpoint.quantile(0.99),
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
    println!(
        "state              {} changes, {} keys written, {} preloaded, {} loaded",
        s.changed_keys, s.applied_keys, s.preloaded, s.loaded
    );
    let q = |h: &kstreams::Histogram| {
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
    mut f: impl FnMut(&RawRecord<'_>) -> Result<()>,
) -> Result<()> {
    let client = Client::connect(brokers, "orders-read").await?;
    let fetcher = Fetcher::new(client.clone(), FetchConfig::default());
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
    use arrow_array::types::Int64Type;
    use futures::TryStreamExt;
    let (catalog, name) = connect_catalog(&iceberg).await?;
    let table = catalog.load_table(&name).await?;
    let scan = table
        .scan()
        .select(["_key", "orders", "amount_cents"])
        .build()?;
    let mut batches = scan.to_arrow().await?;
    let mut got: HashMap<String, (i64, i64)> = HashMap::new();
    let mut rows = 0;
    while let Some(batch) = batches.try_next().await? {
        let keys = batch.column(0).as_string::<i32>();
        let number = |c: usize| batch.column(c).as_primitive::<Int64Type>();
        for i in 0..batch.num_rows() {
            rows += 1;
            let new = (number(1).value(i), number(2).value(i));
            match got.get_mut(keys.value(i)) {
                None => drop(got.insert(keys.value(i).to_string(), new)),
                Some(_) if iceberg.upsert => bail!("two rows for {}", keys.value(i)),
                Some(old) => *old = new.max(*old),
            }
        }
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

async fn check(brokers: &str, orders: Orders, output: &str, every_change: bool) -> Result<()> {
    let want = expected(&orders);
    let mut got: HashMap<String, Totals> = HashMap::new();
    let mut rows = 0u64;
    read_all(brokers, output, |r| {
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
        } else {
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
    println!(
        "exactly once: {} orders, {} customers, {rows} output records",
        orders.records,
        want.len()
    );
    Ok(())
}

async fn postgres_latency(url: &str, app: &str, table: &str, seconds: u64) -> Result<()> {
    let db = kstreams_postgres::Postgres::new(url, app)?;
    let mut cursor = db.stream_end(table).await?;
    let histogram = kstreams::Histogram::default();
    let mut count = 0u64;
    let poll = async {
        let mut timer = tokio::time::interval(Duration::from_millis(20));
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            timer.tick().await;
            let visible = db.visible_times(table, &mut cursor).await?;
            let now = now_ms();
            count += visible.len() as u64;
            for at in visible {
                histogram.record(Duration::from_millis(now.saturating_sub(at).max(0) as u64));
            }
        }
        #[allow(unreachable_code)]
        anyhow::Ok(())
    };
    if let Ok(result) = tokio::time::timeout(Duration::from_secs(seconds), poll).await {
        result?;
    }
    let q = |q| histogram.quantile(q);
    println!(
        "input to visible Postgres row (20 ms poll, {count} rows): p50 {:.0} ms, p99 {:.0} ms, max {:.0} ms",
        q(0.5),
        q(0.99),
        q(1.0)
    );
    anyhow::ensure!(count > 0, "no new rows observed");
    Ok(())
}

/// The table says up to which offsets it has the topic, and the topic has the times.
async fn iceberg_latency(brokers: &str, topic: &str, iceberg: Iceberg, seconds: u64) -> Result<()> {
    let (catalog, name) = connect_catalog(&iceberg).await?;
    let property = format!("kstreams.offsets.{topic}");
    let position = async || -> Result<HashMap<i32, i64>> {
        let table = catalog.load_table(&name).await?;
        let saved = table.metadata().properties().get(&property);
        Ok(serde_json::from_str(
            saved.context("not written from this topic")?,
        )?)
    };
    let client = Client::connect(brokers, "orders-latency").await?;
    let fetcher = Fetcher::new(client.clone(), FetchConfig::default());
    let n = client
        .partition_count(topic)
        .await?
        .context("no such topic")?;
    let waiting = Arc::new(Mutex::new(vec![VecDeque::new(); n as usize]));
    let mut readers = tokio::task::JoinSet::new();
    for p in 0..n {
        let end = client.list_offset(topic, p, LATEST, true).await?;
        let mut stream = fetcher.subscribe(topic, p, end);
        let waiting = waiting.clone();
        readers.spawn(async move {
            let mut buf = Vec::new();
            loop {
                for b in stream.recv().await?.batches()? {
                    let times: Result<Vec<_>, _> = (b.records(&mut buf)?)
                        .map(|r| r.map(|r| (r.offset, r.timestamp)))
                        .collect();
                    waiting.lock().expect("no panics")[p as usize].extend(times?);
                }
            }
            #[allow(unreachable_code)]
            anyhow::Ok(())
        });
    }
    let histogram = kstreams::Histogram::default();
    let mut count = 0;
    let until = Instant::now() + Duration::from_secs(seconds);
    while Instant::now() < until {
        tokio::time::sleep(Duration::from_millis(20)).await;
        let position = position().await?;
        let now = now_ms();
        for (p, times) in (0..).zip(waiting.lock().expect("no panics").iter_mut()) {
            let end = position.get(&p).copied().unwrap_or(0);
            while let Some((_, at)) = times.pop_front_if(|(offset, _)| *offset < end) {
                histogram.record(Duration::from_millis((now - at).max(0) as u64));
                count += 1;
            }
        }
        if let Some(r) = readers.try_join_next() {
            r??;
        }
    }
    let q = |q| histogram.quantile(q);
    println!(
        "input to Iceberg table (20 ms poll, {count} rows): p50 {:.0} ms, p99 {:.0} ms, max {:.0} ms",
        q(0.5),
        q(0.99),
        q(1.0)
    );
    ensure!(count > 0, "no new rows observed");
    Ok(())
}

async fn latency(brokers: &str, topic: &str, seconds: u64) -> Result<()> {
    let client = Client::connect(brokers, "orders-latency").await?;
    let config = FetchConfig {
        max_wait: Duration::from_millis(20),
        ..Default::default()
    };
    let fetcher = Fetcher::new(client.clone(), config);
    let n = client
        .partition_count(topic)
        .await?
        .context("no such topic")?;
    let histogram = Arc::new(kstreams::Histogram::default());
    let mut readers = tokio::task::JoinSet::new();
    for p in 0..n {
        let end = client.list_offset(topic, p, LATEST, true).await?;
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
        "input to committed output: p50 {:.0} ms, p99 {:.0} ms, max {:.0} ms",
        q(0.5),
        q(0.99),
        q(1.0)
    );
    Ok(())
}
