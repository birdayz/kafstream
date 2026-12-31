# kstreams-rs

Stream processing for Rust, as a library on top of Kafka. Topologies, tasks and co-partitioning work
like in Kafka Streams. State lives in SlateDB on object storage instead of changelog topics, and
topologies can write to Iceberg.

**Status:** prototype. Exactly once is the default, also when instances get killed.
For lower latency through `key_by`, set `config.guarantee = Guarantee::AtLeastOnce`. A crash can then repeat
results and leave downstream counts too high. See [delivery guarantees](docs/spec/21-at-least-once.md) for
the clock and network assumptions. There are aggregations, windows and joins. What it does and will do is in the
[specification](docs/spec/README.md), measurements are in [BENCHMARKS.md](BENCHMARKS.md). The checkpoint
protocol and the topology are [proven correct](proofs/README.md) in Lean, as a model.

```rust,no_run
use kstreams::{App, Config, Json, Topic, Topology};
use serde::{Deserialize, Serialize};

#[derive(Json, Serialize, Deserialize)]
struct Order { customer: String, cents: u64, paid: bool }

#[derive(Json, Serialize, Deserialize, Default, Debug, PartialEq)]
struct Totals { orders: u64, cents: u64 }

const ORDERS: Topic<(), Order> = Topic::new("orders");
const TOTALS: Topic<String, Totals> = Topic::new("totals");

fn topology() -> Topology {
    let t = Topology::new("order-totals");
    t.stream(ORDERS)
        .filter(|o| o.paid)
        .key_by("by-customer", |o| o.customer.clone())
        .aggregate("customers", |t: &mut Totals, o| {
            t.orders += 1;
            t.cents += o.cents;
        })
        .to(TOTALS);
    t
}

#[tokio::main]
async fn main() -> kstreams::Result<()> {
    App::new(topology(), Config::new("localhost:9092", "s3://bucket/state")).run().await
}
```

If you know `Iterator`, you know most of it. Tests need no Kafka:

```rust,ignore
let mut app = TestDriver::new(topology());
app.send(ORDERS, (), Order { customer: "alice".into(), cents: 500, paid: true });
assert_eq!(app.received(TOTALS), [("alice".into(), Totals { orders: 1, cents: 500 })]);
```

## Windows

```rust,ignore
views
    .window(Tumbling::new(Duration::from_mins(1)))   // or Hopping, Session, Calendar::daily("Europe/Berlin")
    .count("views")
    .closed()                                        // one value per window, when it is over
    .to(VIEWS_PER_MINUTE);
```

Without `closed()`, a topic or a table of a database always has the current values. Late records correct them for 7 days,
which costs little because the state is in object storage. Time follows the records and does not stand still when there are
none. `cargo run -p kstreams --example page_views` shows all kinds of windows, without Kafka.

## Joins

```rust,ignore
let customers = t.table("customers", CUSTOMERS);
orders.join(&customers, |order, customer| Invoice::new(order, customer));  // or left_join
customers.outer_join(&addresses, |customer, address| ..);                  // a table again
views.near(clicks, Duration::from_mins(10)).join("clicked", |view, click| ..);
```

`cargo run -p kstreams --example shop` shows them, without Kafka. Topics that are read together are read in the order of the times in their records. So a replay joins each order with the
customer as it was then.

## Schema registry

```rust,ignore
let registry = SchemaRegistry::new("http://localhost:8081").context("staging");
let config = Config { schema_registry: Some(registry), ..Config::from_env()? };
```

The schemas of all topics are registered when the application starts. Each record has the ID of its schema in a header, so
that tools such as [kaf](https://github.com/birdayz/kaf) can show it. Protobuf needs `Topology::descriptors`, and JSON
`#[derive(schemars::JsonSchema)]`. Avro needs `#[derive(kstreams::Avro, apache_avro::AvroSchema)]`, and values are read with the schema of whoever has
written them. For old consumers, `.to(topic).schema_id(SchemaId::Prefix)` writes it before the value.

## Where state is

![How the log works: each second, an instance writes the changes of all its tasks into one object. The Kafka commit names it. Later, each task writes its own SlateDB files.](docs/wal.svg)

All tasks of an instance share a write-ahead log, and each task has a SlateDB of its own. Both are in object storage, so an
instance needs no disk, and any other one can take over its tasks. More in the
[specification](docs/spec/16-wal.md).

| Crate | What it is |
|---|---|
| `kafka-client` | Our own Kafka client on `kafka-protocol`: fetch, transactional producer, consumer groups |
| `kstreams` | The library |
| `kstreams-iceberg` | Iceberg sink: appends every change, or keeps one row per key |
| `kstreams-otel` | Sends logs, metrics and traces to an OpenTelemetry collector |
| `kstreams-cli` | The `kstreams` command, which looks into applications and their state |
| `schema-registry` | Client for the schema registries of Confluent and Redpanda |
| `orders` | Example application, load generator and checker |
| `simulation` | Runs whole applications with faults in simulated time, repeatable from a seed. `dev/simulate.sh` runs many |
| `testcontainers-redpanda` | Redpanda module for testcontainers, for tests. To be moved to `testcontainers-modules` |

## Try it

```sh
docker compose up -d   # Kafka (Redpanda), object storage, an Iceberg catalog, and Grafana
. dev/env.sh           # tells applications where they are
```

**Your own application** sees them with two variables, and one line sends its logs, metrics and traces:

```toml
kstreams = { git = "https://github.com/birdayz/kafstream" }
kstreams-otel = { git = "https://github.com/birdayz/kafstream" }
```

```rust,ignore
#[tokio::main]
async fn main() -> kstreams::Result<()> {
    let _telemetry = kstreams_otel::init("my-app")?;
    let (brokers, state) = (std::env::var("KAFKA_BROKERS")?, std::env::var("KSTREAMS_STATE")?);
    // Traces every record that comes without a trace. That is for trying it only.
    let config = Config { trace_one_in: 1, ..Config::new(brokers, state) };
    App::new(topology(), config).run().await
}
```

```sh
docker compose exec redpanda rpk topic create orders -p 4   # has to exist before the application starts
cargo run
echo '{"customer":"alice","cents":500,"paid":true}' | docker compose exec -T redpanda rpk topic produce orders
```

It can be in any directory: the variables are all it needs. In a container, use `--network host`. Then open
**<http://127.0.0.1:13000>** and choose the application at the top:

- **What limits it:** which tasks are the furthest behind, what they do or wait for, and what helps.
- Records and lag, checkpoints, state and memory, object storage.
- Its logs. Those that belong to a record have a link to its trace.
- Its traces: a record through all steps, also after a `key_by` and in the calls of `map_async`.

The dashboard is [`dashboards/kstreams.json`](dashboards/README.md), and works in your own Grafana too. What the application
sends, and where to, is in the [specification](docs/spec/20-telemetry.md).

**The example** makes orders and writes the totals to an Iceberg table:

```sh
cargo build --release
export PATH=$PWD/target/release:$PATH

orders gen --topic shop-orders --records 3000000 --rate 10000 &
orders run --app shop --topic shop-orders --output shop-totals --rekey --trace-one-in 10000 \
    --iceberg shop.totals --upsert --progress &

kstreams show shop   # everything that is committed
kstreams get shop customers c00000042
kstreams scan shop customers --top amount_cents
uv run --with duckdb dev/iceberg-check.py shop.totals --upsert
```

An Iceberg row has the key, the fields of the value, and `_timestamp`. Within one sink, `_task` (the task's
partition), `_checkpoint` and `_row` together identify it. Without `--upsert` the table keeps the history,
including deletions marked with `_tombstone`. Do not use these five names or Iceberg's metadata names for fields.

Tests: `cargo test`. With Docker, `cargo test -p simulation --features containers` checks what we expect from Kafka
against Redpanda and Apache Kafka. With the stack running, `cargo test --release -- --ignored --test-threads 1` also runs
those that kill instances, for about seven minutes. The proofs: `cd proofs && lake build`.

## License

`MIT OR Apache-2.0`, at your option. `kafka-client` also contains code ported from
[franz-go](https://github.com/twmb/franz-go), see
[LICENSE-franz-go](crates/kafka-client/LICENSE-franz-go).
