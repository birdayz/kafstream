# kstreams-postgres

A Kafka checkpoint makes its sink output durable in the task's state. The sink delivers it after Kafka commits.
Postgres changes the rows and advances the task's progress in the same transaction. Use a Postgres primary,
a separate relation per sink and the same application ID in both places. The guarantee needs durable
Postgres commits (`fsync` and `synchronous_commit` on) and a failover policy that preserves them.
The connector uses `NoTls`.

```rust,ignore
let db = kstreams_postgres::Postgres::new(url, "shop")?;
let t = kstreams::Topology::new("shop");
t.stream(ORDERS).to_sink("order_history", db.stream("order_history").await?);
t.stream(ORDERS).count("customers").to_sink("totals", db.table("totals").await?);
```

Postgres stores the kstreams binary `key` and `value` and the input or table-change time in `event_time`
(milliseconds since 1970). The table has at most one row per key. Append rows are ordered by `checkpoint,
ordinal` within each `(application, task, partition)`. Do not modify the destination or progress from another
application. Atomic writes across separate sinks are not supported.

## Visibility latency

1. Start `orders run --postgres "$URL" --state "$STATE" --emit every` against an existing input topic.
2. Start `orders latency --postgres "$URL" --seconds 20` in another process.
3. Generate orders while both are running, for example `orders gen --rate 1000`.

Use the same `--app` and `--postgres-table` for run and latency (defaults: `order-totals` and `orders_history`).
The reader skips rows already visible at start. It samples each newly visible append row once, polls every
20 ms and prints the row count, p50, p99 and max. This includes polling and query time. The generator and
reader need synchronized clocks if they run on different machines. The Kafka comparison is
`orders latency --output totals --seconds 20`; `--emit every` keeps one row per processed order in both.

## Batch comparison

Run `cargo test -p kstreams-postgres --test batch -- --ignored --nocapture`. This starts Postgres 17 in
Testcontainers and compares two client-side transaction paths: prepared `UNNEST` upsert and binary `COPY`
into a temporary table followed by the same upsert. The COPY table is reused across transactions. This is a
local comparison with the test image’s default `fsync=off`, not a throughput or production latency benchmark.
