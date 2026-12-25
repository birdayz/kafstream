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

The numbers above are from before the current API, which composes operators freely instead of having hand-written
ones. It takes about 4% more CPU time and 6% more instructions per record, measured in turns on the same topic
(10M orders, two runs each).

With 1 processing thread kstreams-rs does 0.42M records/s, with 8 threads 1.9M. More than 4 threads did not
help on this busy machine.

## Takeover by a new machine

17.3M keys, then 1M new orders. Time until all of them are processed, including the start (`dev/bench-open.sh`,
load around 85). S3 latency was added: 20 ms per read, 60 ms per write.

| State | Orders from | Time | Reads from S3 |
|---|---|---|---|
| preloaded with a scan | all 20M customers, random | 38 s | 5,400 |
| preloaded with a scan | 200k customers | 36 s | 4,800 |
| each key loaded when it is needed | all 20M customers, random | 199 s | 585,000 |
| each key loaded when it is needed | 200k customers | 20 s | 5,300 |
| 100k entries per task preloaded | all 20M customers, random | 108 s | 258,000 |
| Kafka Streams, restore from the changelog topic (`dev/bench-recovery.sh`) | all 20M customers | 36 s | |

Opening the databases is not what takes the time: without any new orders, a task starts in 2.6 s (median of
32 tasks at once on 4 threads, on the busy machine), and in 4.5 s when there is still a lot to compact. The
time goes into reading the old values. The 200k customers have neighbouring keys, which share blocks. Active
keys that are spread out need more reads.

When the machine was less busy, preloading took 25 s, and 10 s with 12 threads and without added latency. An
earlier version of this page had 13 s for a small cache. That was wrong: the new orders had the same
customers as the last ones before the takeover.

A scan costs about 7 us of CPU per entry in SlateDB's iterators. A task with little state starts in about
0.2 s. A killed instance is only noticed after the session timeout (10 s), unless it comes back with the same
`instance_id`.

## Latency and S3 cost

50,000 orders/s, S3 latency added as above (`dev/bench-steady.sh`). The cost is for the requests of 32 tasks
during a month at S3 Standard prices, extrapolated from about a minute.

| Checkpoint every | Input to committed output, p50 | p99 | S3 requests per month |
|---|---|---|---|
| 100 ms | 0.3 s | 1.1 s | about $2,200 |
| 1 s | 0.6 s | 1.4 s | about $470 |
| 10 s | 5.1 s | 10.7 s | about $100 |

Each task writes one object per checkpoint. See rule C-8 in the [specification](docs/spec/03-checkpoints.md) for how to get rid
of that.

## Correctness

`crates/orders/tests/crash.rs` ends instances at each step of a checkpoint, kills them at random while two of
them share the work, and does the same with a repartitioned topology. The last run had 18 crashes, 28 kills
and 9 clean stops. In the committed output, the order count of each customer has to go 1, 2, 3, ... without
a gap or a repetition, for 3M orders per test.

`crates/kstreams/tests/protocol.rs` runs the steps of competing owners in random order against the real
database. `proofs/` has the same steps as a model, and proofs for all possible orders.

The Iceberg table had 3M rows and no duplicates after 3 kills, and also with two applications writing to it
at the same time (`dev/iceberg-two-writers.sh`), read with DuckDB through Lakekeeper. The sink writes about
0.8M to 1.2M rows/s with a single task.

With upserts (`crates/orders/tests/iceberg.rs`), 12 crashes at each step of a commit and 4 kills left one
correct row per customer. For 6M orders from 1M customers, iceberg-rust, DuckDB and PyIceberg read the same
997,488 rows. The test also deletes the index, and rows were deleted from outside with DuckDB: the sink built
its index again and the table was right in the end.
