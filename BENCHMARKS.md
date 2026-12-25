# Benchmarks

Measured on 2026-12-25 on a Ryzen 9 3900X (12 cores) that was busy with other work all the time (load 20 to
60). Redpanda 26.3.2 with 4 cores and the S3 server ran on the same machine, without fsync and without
replication. So the absolute numbers are rough. CPU per record is more reliable than throughput.

The application is `orders`: totals per customer, orders of about 200 bytes as protobuf, exactly-once,
32 partitions, 4 processing threads. Kafka Streams 4.4.0 runs the same topology (`dev/java`) with
`exactly_once_v2` and local RocksDB.

## Throughput

60M orders, 1M customers, checkpoint or commit every second (`dev/bench.sh`).

| | Records/s | CPU per record | Peak memory |
|---|---|---|---|
| kstreams-rs, output once per checkpoint (8 runs) | 1.7M to 2.8M | 1.4 to 2.4 us | 1.8 to 2.8 GB |
| kstreams-rs, output for every change | 1.4M | 1.8 us | 1.8 GB |
| Kafka Streams, no cache, output for every change | 0.29M | 14.5 us | 4.4 GB |
| Kafka Streams, 1 GB cache | 0.24M | 15.6 us | 9.3 GB |

For Kafka Streams this is the best of several settings: parallel GC with 4 threads and an 8 GB heap. With
the default GC it needed about 20 us per record. The CPU time of Redpanda and the S3 server is not
included on either side.

With 1 processing thread kstreams-rs does 0.42M records/s, with 8 threads 1.9M. More than 4 threads did not
help on this busy machine.

## Takeover by a new machine

17.3M keys, then 1M new orders in random order. Time until all of them are processed
(`dev/bench-recovery.sh`). For kstreams-rs, S3 latency was added: 20 ms per read, 60 ms per write.

| | Time | Reads from S3 |
|---|---|---|
| kstreams-rs, first version: each key loaded when it is needed | 128 s | 549,000 |
| kstreams-rs, state preloaded with a scan | 25 s | 7,000 |
| the same with 12 threads, no added latency | 10 s | 5,000 |
| kstreams-rs, room for 3.2M keys in memory only | 13 s | 15,000 |
| Kafka Streams, restore from the changelog topic | 36 s | |

The time goes into SlateDB's iterators, about 7 us of CPU per entry, not into S3. A task with little state
starts in about 0.2 s. A killed instance is only noticed after the session timeout (10 s), unless it comes
back with the same `instance_id`.

## Latency and S3 cost

50,000 orders/s, S3 latency added as above (`dev/bench-steady.sh`). The cost is for the requests of 32 tasks
during a month at S3 Standard prices, extrapolated from about a minute.

| Checkpoint every | Input to committed output, p50 | p99 | S3 requests per month |
|---|---|---|---|
| 100 ms | 0.3 s | 1.1 s | about $2,200 |
| 1 s | 0.6 s | 1.4 s | about $470 |
| 10 s | 5.1 s | 10.7 s | about $100 |

Each task writes one object per checkpoint. See DESIGN.md for how to get rid of that.

## Correctness

`crates/orders/tests/crash.rs` ends instances at each step of a checkpoint, kills them at random while two of
them share the work, and does the same with a repartitioned topology. The last run had 18 crashes, 44 kills
and 15 clean stops. In the committed output, the order count of each customer has to go 1, 2, 3, ... without
a gap or a repetition, for 3M orders per test.

The Iceberg table had 3M rows and no duplicates after 3 kills, and also with two applications writing to it
at the same time (`dev/iceberg-two-writers.sh`), read with DuckDB through Lakekeeper. The sink writes about
0.8M to 1.2M rows/s with a single task.
