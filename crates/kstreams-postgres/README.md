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
(milliseconds since 1970). A table has one row per key. A stream keys append rows by `(writer, checkpoint,
ordinal)`, where `checkpoint` is the last checkpoint of the write and `ordinal` starts at one in each write.
The task identity is in `kstreams_progress`; join it by the writer number to read the application, task and
partition of each row:

```sql
SELECT p.application, p.task, p.partition, h.checkpoint, h.ordinal, h.key, h.value, h.event_time
FROM order_history h JOIN kstreams_progress p USING (writer)
ORDER BY p.application, p.task, p.partition, h.checkpoint, h.ordinal;
```

Only the sink may modify its rows and progress. To reset a destination, stop all its writers and remove
both its rows and its progress rows in one transaction. Do not reset the writer sequence or drop the shared
progress table while any append rows remain, including in other destinations. Old development tables are
not migrated; recreate them and their progress together. Atomic writes across separate sinks are not supported.

## Visibility latency

1. Start `orders run --postgres "$URL" --state "$STATE" --emit every` against an existing input topic.
2. Start `orders latency --postgres "$URL" --seconds 20` in another process.
3. Generate orders while both are running, for example `orders gen --rate 1000`.

Use the same `--app` and `--postgres-table` for run and latency (defaults: `order-totals` and `orders_history`).
The reader starts at each task's committed progress and polls every 20 ms. It samples up to 16 timestamps
from each newly visible batch, including the first and last row, and estimates row-weighted p50, p99 and max.
This includes polling and query time; the tool reports query time separately. The generator and reader need
synchronized clocks if they run on different machines. The Kafka comparison is
`orders latency --output totals --seconds 20`; `--emit every` keeps one row per processed order in both.

## Batch comparison

Run `cargo test -p kstreams-postgres --test batch -- --ignored --nocapture`. This starts Postgres 17 in
Testcontainers and compares two client-side transaction paths: prepared `UNNEST` upsert and binary `COPY`
into a temporary table followed by the same upsert. The COPY table is reused across transactions. This is a
local comparison with the test image’s default `fsync=off`, not a throughput or production latency benchmark.
