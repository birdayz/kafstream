<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/brand/wordmark-on-dark.svg">
    <img alt="kafstream" src="assets/brand/wordmark-on-light.svg" width="460">
  </picture>
</p>

<p align="center">Stateful stream processing and a general-purpose Kafka client for Apache Kafka and Redpanda, in Rust.</p>

<p align="center">
  <a href="#license"><img alt="License: MIT OR Apache-2.0" src="https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg"></a>
  <img alt="Status: pre-release" src="https://img.shields.io/badge/status-pre--release-e65d30.svg">
  <a href="#contributing"><img alt="AI-friendly contributions" src="https://img.shields.io/badge/AI-friendly-3556d6.svg"></a>
</p>

<p align="center">
  <a href="#quick-start">Quick start</a> · <a href="#kafka-client">Kafka client</a> · <a href="#opentelemetry-and-grafana">OpenTelemetry</a> · <a href="#protobuf">Protobuf</a> · <a href="#schema-registry">Schema Registry</a> · <a href="#performance">Performance</a> · <a href="#documentation">Documentation</a>
</p>

kafstream is a Rust library that follows the Kafka Streams model of topologies, tasks and partitions.
State lives in [SlateDB](https://slatedb.io/) on object storage. A new instance can take over a task
without a persistent volume or a Kafka changelog topic.

Kafka output is **exactly once by default**. You can also write to [Apache Iceberg](docs/spec/08-outputs.md#iceberg)
and [PostgreSQL](docs/spec/08-outputs.md#postgres). Metrics, logs and traces use OpenTelemetry throughout.

It is built on its own [Kafka client](#kafka-client), which you can use without the stream processing.

## Quick start

On macOS (Apple Silicon or Intel), use stable Rust and the Xcode Command Line Tools
(`xcode-select --install` if needed). Both the Kafka client and Kafstream run natively.
You don't need Docker for these examples or for the library tests.

From the repository root, run either example with Rust and Cargo. Both use `TestDriver` and need no broker:

```sh
cargo run -p kafstream --example shop        # Join orders, customers and payments
cargo run -p kafstream --example page_views  # Count page views and group visits into sessions
```

Add the `kafstream` crate and its OpenTelemetry exporter to your application’s `Cargo.toml`:

```toml
[dependencies]
kafstream = { git = "https://github.com/birdayz/kafstream" }
kafstream-otel = { git = "https://github.com/birdayz/kafstream" }
serde = { version = "1", features = ["derive"] }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

Upgrading from `kstreams`? Change the package names, Rust imports, CLI command and `RUST_LOG` filters
from `kstreams` to `kafstream`. Replace `key_by` with `repartition` and keep the same arguments to
reuse the existing topic. `KSTREAMS_STATE` and the `kstreams.*` metric names are unchanged.

When the CLI connects to Kafka, its `client.id` changes from `kstreams-cli` to `kafstream-cli`.
The Kafka client now reports `kafstream` instead of `kstreams-rs` as its software name in `ApiVersions`.
Before rollout, copy any client-specific quotas to the new ID and update monitoring filters that match either name.

This topology reads JSON orders, groups paid orders by customer and writes each customer's total in cents.
`repartition` sends orders through a repartition topic so all orders for a customer reach the same task.

```rust
use kafstream::{Json, Topic, Topology, testing::TestDriver};
use serde::{Deserialize, Serialize};

#[derive(Json, Serialize, Deserialize)]
struct Order {
    customer: String,
    cents: i64,
    paid: bool,
}

const ORDERS: Topic<(), Order> = Topic::new("orders");
const TOTALS: Topic<String, i64> = Topic::new("totals");

fn topology() -> Topology {
    let t = Topology::new("customer-totals");
    t.stream(ORDERS)
        .filter(|order| order.paid)
        .repartition("by-customer", |order| order.customer.clone())
        .aggregate("customers", |total: &mut i64, order| *total += order.cents)
        .to(TOTALS);
    t
}

fn main() {
    let mut app = TestDriver::new(topology());
    for (cents, paid) in [(500, true), (300, false), (700, true)] {
        app.send(ORDERS, (), Order { customer: "alice".into(), cents, paid });
    }
    assert_eq!(app.received(TOTALS), [("alice".into(), 1200)]);
}
```

A table combines updates to the same key. Use `.changes().to(TOTALS)` instead of `.to(TOTALS)`
if consumers need every change.

## Kafka client

[`kafka-client`](crates/kafka-client) is a general-purpose client for Apache Kafka and Redpanda, written in
Rust on Tokio. It is not a wrapper around librdkafka or Java, and it does not need the rest of kafstream.

- **Producer:** idempotent and transactional, batching, Gzip, Snappy, LZ4 and Zstandard.
- **Consumer:** consumer groups with the classic and the new protocol (KIP-848), cooperative rebalancing,
  static membership, reading only committed records, seek and pause. Records borrow from the fetch buffer.
- **Admin:** topics, configs, ACLs, quotas, consumer groups and their offsets, transactions and the cluster.
- **Security:** TLS and SASL with PLAIN, SCRAM and OAUTHBEARER. Settings have the names that they have in Java.

```toml
[dependencies]
kafka-client = { git = "https://github.com/birdayz/kafstream" }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

With a broker at `localhost:9092`, create the `orders` topic or enable topic auto-creation. This example
writes one record, then continuously reads `orders` as a member of the `billing` group:

```rust,ignore
use kafka_client::consumer::OffsetReset;
use kafka_client::send::{Producer, ProducerConfig, Record};
use kafka_client::{Client, Consumer, ConsumerConfig, Result};

#[tokio::main]
async fn main() -> Result<()> {
    let client = Client::connect("localhost:9092", "example").await?;

    let producer = Producer::new(client.clone(), ProducerConfig::default())?;
    let record = Record::new("orders").key("alice").value("tea");
    producer.send(record).await?.await?;

    let config = ConsumerConfig {
        auto_offset_reset: OffsetReset::Earliest,
        ..ConsumerConfig::group("billing")
    };
    let mut consumer = Consumer::new(client, config)?;
    consumer.subscribe(["orders"])?;
    loop {
        let records = consumer.poll().await?;
        for record in records.iter() {
            let value = record?.value.unwrap_or_default();
            println!("{}", String::from_utf8_lossy(value));
        }
        consumer.commit().await?;
    }
}
```

**Compatibility.** The Java client 4.4.0 is the reference: the goal is the same defaults, reactions to errors
and partition assignments. Known differences are [written down](docs/spec/11-kafka-client.md). Tests run it next to
the Java client and librdkafka on Apache Kafka and Redpanda, and in a
[deterministic simulation](docs/spec/13-simulation.md) with injected faults.

**Not there yet:** share groups (KIP-932) for consuming, client metrics and telemetry, and Kerberos. It is
pre-release, and parts of the [Java test suite](dev/java-tests.py) are still to be ported. See the [license](#license) and [client manifest](crates/kafka-client/Cargo.toml).

## OpenTelemetry and Grafana

kafstream uses the OpenTelemetry API directly. A sampled record keeps its trace across `repartition`,
even when the next task runs on another machine. Spans from your own code appear in the same trace.
Use your own SDK or send metrics, logs and traces over OTLP/HTTP with `kafstream-otel`.

To run the same topology against Kafka, replace `main` with:

```rust,ignore
use kafstream::{App, Config};

#[tokio::main]
async fn main() -> kafstream::Result<()> {
    let _telemetry = kafstream_otel::init("customer-totals")?;
    let config = Config { trace_one_in: 1_000, ..Config::from_env()? };
    App::new(topology(), config).run().await
}
```

Set `KAFKA_BROKERS`, `KSTREAMS_STATE` (for example `s3://bucket/state`) and `OTEL_EXPORTER_OTLP_ENDPOINT`.
The input topic must already exist. `trace_one_in` starts a trace for about one in 1,000 records
without a trace. By default, kafstream only follows incoming traces.

The [Grafana dashboard](dashboards/README.md) shows which tasks are falling behind and how much time
they spend processing records, waiting for CPU or loading state. Compare those tasks with checkpoint
latency, memory use and S3 requests, or follow a log entry to the trace of a single record.

<p align="center">
  <img alt="Grafana showing lag and time spent waiting for CPU and loading state for each customer partition" src="docs/grafana.png" width="860">
</p>

### Run the dashboard locally

The [`orders`](crates/orders) example includes a generator, a stream processor and a checker.
From the repository root, start a fresh Docker Compose stack and generate 10,000 Protobuf orders per second:

```sh
docker compose up -d
. dev/env.sh
cargo build --locked --release -p orders -p kafstream-cli
export PATH="$PWD/target/release:$PATH"

orders gen --topic shop-orders --partitions 4 --records 1000000 --rate 10000
```

While the generator runs, start the processor in a second terminal at the repository root:

```sh
. dev/env.sh
target/release/orders run --app order-totals --topic shop-orders --output shop-totals \
    --trace-one-in 1000 --progress
```

Open [Grafana](http://127.0.0.1:13000) and select **orders**. When the generator finishes and lag
reaches zero, check the results in the first terminal:

```sh
orders check --output shop-totals --records 1000000
kafstream show order-totals
kafstream get order-totals customers c00000042
```

Stop the processor with `Ctrl+C`. To use your own Grafana, [import](dashboards/README.md)
[`dashboards/kstreams.json`](dashboards/kstreams.json).

## Protobuf

[Prost](https://github.com/tokio-rs/prost) and [Buffa](https://github.com/anthropics/buffa)
messages with generated names work together in one topology. Use `Topic<K, V>` for either.
Prost streams yield owned messages. Buffa streams use eager views, so a filter can read a
string or byte field without copying it. Use `t.stream(EVENTS.owned())` for Buffa types built
without views. Topic tables and non-windowed `aggregate` and `reduce` store owned values, not views.

Buffa works for stream inputs, including custom processor inputs, stream-table joins and
ordinary topic output. Processor **state** (`process`, `State` and `Map`), window state, `near`
stream-stream joins, `group_by` and external sinks still require a default `Value` such as
Prost, a primitive or a JSON type. Owning a Buffa message does not change that bound.

See [borrowed reads and custom processors](docs/borrowed.md) for examples, including borrowing
across an `await`. The [orders benchmark](BENCHMARKS.md#protobuf-input-readers)
uses the same schema with either reader.

A registry is optional. For a Prost example, save [shop.proto](crates/orders/proto/shop.proto) as `proto/shop.proto` and add
`prost = "0.14"` to `[dependencies]` and `prost-build = "0.14"` to `[build-dependencies]`.
With `protoc` installed, generate the Rust types in `build.rs`:

```rust,ignore
// build.rs
fn main() -> std::io::Result<()> {
    let out = std::path::PathBuf::from(std::env::var_os("OUT_DIR").unwrap());
    prost_build::Config::new()
        .enable_type_names()
        .file_descriptor_set_path(out.join("descriptors.pb"))
        .compile_protos(&["proto/shop.proto"], &["proto"])
}
```

`enable_type_names()` generates `prost::Name`. For plain Protobuf, omit `file_descriptor_set_path`.
The [orders build script](crates/orders/build.rs) uses `protox` instead of `protoc`.

```rust,ignore
use kafstream::{Topic, Topology};

mod shop {
    include!(concat!(env!("OUT_DIR"), "/shop.v1.rs"));
}

const ORDERS: Topic<String, shop::Order> = Topic::new("shop-orders");
const TOTALS: Topic<String, shop::Totals> = Topic::new("shop-totals");

fn topology() -> Topology {
    let t = Topology::new("shop");
    t.stream(ORDERS)
        .filter(|order| order.status() == shop::Status::Paid)
        .aggregate("customers", |total: &mut shop::Totals, order| {
            total.orders += 1;
            total.amount_cents += order.amount_cents;
        })
        .to(TOTALS);
    t
}
```

Here the input is already keyed by customer, so there is no repartition step.

## Schema Registry

kafstream supports Confluent Schema Registry and Redpanda Schema Registry. For the Protobuf example,
pass the descriptor set to the topology and configure the registry at startup:

```rust,ignore
use kafstream::{App, Config, SchemaRegistry};

#[tokio::main]
async fn main() -> kafstream::Result<()> {
    let descriptors = include_bytes!(concat!(env!("OUT_DIR"), "/descriptors.pb"));
    let mut config = Config::from_env()?;
    config.schema_registry = Some(SchemaRegistry::new("http://localhost:8081").context("staging"));
    App::new(topology().descriptors(descriptors), config).run().await
}
```

Alternatively, `Config::from_env()` reads `SCHEMA_REGISTRY_URL` and `SCHEMA_REGISTRY_CONTEXT`.
At startup, kafstream registers the output value schema under `shop-totals-value` in the selected context.

By default, the `__value_schema_id` Kafka header carries the schema GUID and, for Protobuf, the message
indexes. The payload stays plain Protobuf. Tools such as [kaf](https://github.com/birdayz/kaf) can resolve
the schema, and existing Protobuf consumers can still decode the value. For consumers that expect a numeric
ID in the payload, use `.to(TOTALS).schema_id(kafstream::SchemaId::Prefix)`.

For JSON Schema, also derive `schemars::JsonSchema` on JSON values. Avro values use
`#[derive(kafstream::Avro, apache_avro::AvroSchema)]`. See [Schema Registry](docs/spec/18-schema-registry.md)
for authentication, schema evolution and lookup-only mode.

## State and recovery

Each task has its own SlateDB database. Tasks on the same instance share a write-ahead log in object storage.
At each checkpoint, a task commits its Kafka output and input offsets in one transaction. The offset metadata
identifies exactly which parts of the log belong to that task.

![Three tasks share a write-ahead log in S3. Kafka's committed offsets tell a replacement instance which changes to replay on top of each task's SlateDB files.](docs/wal.svg)

Use `read_committed` to consume exactly-once results. For lower latency across `repartition`,
`config.guarantee = kafstream::Guarantee::AtLeastOnce` lets downstream tasks read before the checkpoint.
After a crash, duplicates can leave downstream counts too high. See [delivery guarantees](docs/spec/21-at-least-once.md).

## Performance

The [customer totals benchmark](BENCHMARKS.md#same-cpu-budget) processed 60 million Protobuf orders
for 100,000 customers across 16 partitions. The application used exactly-once delivery and emitted one
update per changed customer at each one-second checkpoint.

| Application CPUs | Orders/s | Application CPU time per order |
| ---: | ---: | ---: |
| 1 | 1.68 million | 567 ns |
| 2 | 3.24 million | 578 ns |
| 4 | 5.75 million | 544 ns |
| 8 | 7.04 million | 635 ns |

Writing every change instead reduced throughput on four CPUs from 5.75 to 3.43 million orders/s.

Each figure is the median of three runs on a shared Ryzen 9 3900X, including startup and shutdown.
Redpanda 26.3.2 and the S3 server ran on separate cores of the same host, without replication or `fsync`.

[Reproduce the benchmark](BENCHMARKS.md#repeating-it) · [Recovery](BENCHMARKS.md#takeover-by-a-new-machine) · [Tracing overhead](BENCHMARKS.md#tracing)

## Documentation

[Comparison with Kafka Streams and Flink](docs/comparison.md) · [Roadmap](docs/TODO.md#stream-processing-roadmap)

- [API](docs/spec/02-api.md) · [Processors](docs/spec/02-api.md#processors) · [State](docs/spec/04-state.md) · [Windows](docs/spec/06-windows.md) · [Joins](docs/spec/07-joins.md) · [Outputs](docs/spec/08-outputs.md)
- [Operations](docs/spec/09-operations.md) · [Telemetry](docs/spec/20-telemetry.md) · [Checkpoint protocol](docs/spec/03-checkpoints.md) · [Write-ahead log](docs/spec/16-wal.md)
- [Specification](docs/spec/README.md) · [Lean proofs](proofs/README.md) · [Deterministic simulation](docs/spec/13-simulation.md)

## Contributing

**AI-friendly.** We judge pull requests on their merits, whether the code was written by a person,
an AI or both. Contributors and maintainers may use AI throughout the PR process, including review
and revisions.

Read [AGENTS.md](AGENTS.md) before changing behavior. Start with the specification, model state machines
and protocols in Lean, then write the test and implementation. Run `cargo test`, `python3 dev/check-spec.py`
and `cd proofs && lake build`.

## License

[MIT](LICENSE-MIT) or [Apache 2.0](LICENSE-APACHE), at your option. `kafka-client` also includes code
ported from [franz-go](https://github.com/twmb/franz-go). See [LICENSE-franz-go](crates/kafka-client/LICENSE-franz-go).
