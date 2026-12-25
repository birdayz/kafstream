# kstreams-rs

Stream processing for Rust, as a library on top of Kafka. Topologies, tasks and co-partitioning work
like in Kafka Streams. State lives in SlateDB on object storage instead of changelog topics, and
topologies can write to Iceberg.

**Status:** prototype. It processes exactly once, also when instances get killed. Only aggregations work
so far: no joins, no windows, no TLS or SASL. What it does and will do is in the
[specification](docs/spec/README.md), measurements are in [BENCHMARKS.md](BENCHMARKS.md). The checkpoint protocol and the topology are
[proven correct](proofs/README.md) in Lean, as a model.

```rust
let mut t = Topology::new("order-totals");
t.stream::<Order>("orders")
    .filter(|o| o.status() == Status::Paid)
    .aggregate("customers", |t: &mut Totals, o: &Order| {
        t.orders += 1;
        t.amount_cents += o.amount_cents;
    })
    .to("totals", Emit::OnCheckpoint);
t.add(IcebergSink::new(catalog, "dev", "shop.totals").upsert().from_topic::<Totals>("totals", DESCRIPTORS)?);

App::new(t, Config::new("localhost:9092"), open_store("s3://state")?).run(stop).await?;
```

| Crate | What it is |
|---|---|
| `kafka-client` | Our own Kafka client on `kafka-protocol`: fetch, transactional producer, consumer groups |
| `kstreams` | The library |
| `kstreams-iceberg` | Iceberg sink: appends every change, or keeps one row per key |
| `kstreams-cli` | The `kstreams` command, which looks into applications and their state |
| `orders` | Example application, load generator and checker |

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

Tests: `cargo test`. With the stack running, `cargo test --release -- --ignored --test-threads 1` also runs
those that kill instances, for about seven minutes. The proofs: `cd proofs && lake build`.

## License

`MIT OR Apache-2.0`, at your option. `kafka-client` also contains code ported from
[franz-go](https://github.com/twmb/franz-go), see
[LICENSE-franz-go](crates/kafka-client/LICENSE-franz-go).
