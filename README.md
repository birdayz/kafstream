# kstreams-rs

Stream processing for Rust, as a library on top of Kafka. Topologies, tasks and co-partitioning work
like in Kafka Streams. State lives in SlateDB on object storage instead of changelog topics, and
topologies can write to Iceberg.

**Status:** prototype. It processes exactly once, also when instances get killed. Only aggregations work
so far: no joins, no windows, no TLS or SASL. What it does and will do is in the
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

| Crate | What it is |
|---|---|
| `kafka-client` | Our own Kafka client on `kafka-protocol`: fetch, transactional producer, consumer groups |
| `kstreams` | The library |
| `kstreams-iceberg` | Iceberg sink: appends every change, or keeps one row per key |
| `kstreams-cli` | The `kstreams` command, which looks into applications and their state |
| `orders` | Example application, load generator and checker |
| `simulation` | Runs whole applications with faults in simulated time, repeatable from a seed. `dev/simulate.sh` runs many |
| `testcontainers-redpanda` | Redpanda module for testcontainers, for tests. To be moved to `testcontainers-modules` |

## Try it

```sh
docker compose -f dev/compose.yaml up -d   # Redpanda, S3, Lakekeeper
. dev/env.sh
cargo build --release
export PATH=$PWD/target/release:$PATH

orders gen --records 3000000 --rate 100000 &
orders run --iceberg shop.totals --upsert --progress &

kstreams show order-totals --brokers $KAFKA_BROKERS
kstreams get order-totals customers c00000042
kstreams scan order-totals customers --top amount_cents
uv run --with duckdb dev/iceberg-check.py shop.totals --upsert
```

An Iceberg row has the fields of the message, its `_key` and `_timestamp`. Within one sink, `_task` (the task's
partition), `_checkpoint` and `_row` together identify it. Without `--upsert` the table keeps the history,
including deletions marked with `_tombstone`. Do not use these six names or Iceberg's metadata names for fields.

Tests: `cargo test`. With Docker, `cargo test -p simulation --features containers` checks what we expect from Kafka
against Redpanda and Apache Kafka. With the stack running, `cargo test --release -- --ignored --test-threads 1` also runs
those that kill instances, for about seven minutes. The proofs: `cd proofs && lake build`.

## License

`MIT OR Apache-2.0`, at your option. `kafka-client` also contains code ported from
[franz-go](https://github.com/twmb/franz-go), see
[LICENSE-franz-go](crates/kafka-client/LICENSE-franz-go).
