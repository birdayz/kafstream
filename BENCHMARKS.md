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

**Since 2026-12-28**, keys are looked up in groups (P-9). Measured in turns on the same topic, 30M orders, 1M customers, 16
partitions, 4 processing threads, on the same machine while it had little else to do. So about 4 cores are busy, and one of them
does 1.1M records per second:

| | Before | Now |
|---|---|---|
| Output once per checkpoint | 3.5M records/s, 1.11 us | 4.3M records/s, 0.92 us |
| Output for every change | 2.4M records/s, 1.65 us | 2.8M records/s, 1.34 us |
| Once per checkpoint, only 20,000 customers | 0.58 us | 0.54 us |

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

**Since 2026-12-28**, a task processes while its state is still being loaded (S-5). Measured in turns with 19M keys on 32
tasks, 4 processing threads, the same S3 latency, on a machine with little else to do:

| Orders | Time until all are processed, before | Now | Single keys loaded |
|---|---|---|---|
| 1M, from 200k customers | 14.6 s | 5.8 s | 4,000 |
| 1M, from all 20M customers, random | 14.5 s | 15.9 s | 16,000 |
| 20,000, from all 20M customers, random | 14.3 s | 12.4 s | 11,000 |

The first orders are processed after 1.1 s instead of 11 s.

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

Each task writes one object per checkpoint. A [draft](docs/spec/16-shared-redo.md) has a way to get rid of that, and why we do
not do it for now.

## More instances

Measured on 2026-12-27 on Hetzner Cloud with `dev/bench-scale.py`: three Redpanda 26.3.2 brokers (`ccx33`, 8 dedicated vCPUs,
32 GB, local NVMe), one server for the state (`ccx33`, S3 in a single process), and one instance per server with 2 dedicated
vCPUs (`ccx13`) and 2 processing threads. 60 partitions, 1.2 billion orders of about 85 bytes compressed, 1M customers,
checkpoints every second, 3 replicas of every topic. The balancing of leaders was off, and Redpanda's `write.caching` on, which
is its default there: a write is confirmed when a majority has it in memory.

Millions of orders per second, the median of 13 to 35 seconds while all instances were busy. One run each.

| Instances | Once per checkpoint | Output for every order | With `key_by` | With `key_by`, one replica |
|---|---|---|---|---|
| 1 | 1.5 | 1.3 | 0.6 | |
| 2 | 3.6 | 2.7 | 1.5 | |
| 5 | 12.0 | 7.6 | 4.4 | 4.5 |
| 10 | 25.6 | 15.9 | 8.0 | 9.7 |
| 15 | 37.0 | 21.6 | 8.1 | |
| 20 | 47.2 | 22.8 | 8.4 | 18.9 |

"One replica" is for what the application writes. The input still has three. The numbers with `key_by` are of the second step, by
committed offsets.

- **The application scales linearly from 5 to 20 instances** as long as the brokers keep up: 3.9 times as much with 4 times as
  many. Below 5 it is better than linear, because an instance alone has all 60 tasks, and their checkpoints cost about the same
  however much they process.
- **What stops it is the disks of the brokers.** Each wrote about 770 MB/s with `key_by` and 10, 15 or 20 instances, as much as
  when they only took in data. The CPUs of the instances were busy to 79%, 56% and 42%. With one replica, there is a third to
  write, and 20 instances did 18.9M/s instead of 8.4M/s. Output for every order went from 22.8M/s to 30.6M/s.
- The server for the state was idle (8% CPU, less than 100 MB/s).
- **Growing while it runs:** from 1 to 20 instances within 31 seconds, and then 5 of them killed. The others did 15M/s at the
  lowest point, 8 seconds later, and had everything after 63 seconds. Each of the 1.2 billion orders counted exactly once.
- When leaders moved to other brokers under load, the tasks concerned started again from their last checkpoint (K-10).

## Early results

Measured on 2026-12-27: how long until a result can be read by those who do not wait for the checkpoint (O-41), with output for
every order. "Before" is the version that collected its output until the checkpoint, or until 900 KB for a partition.

**Three brokers**, the same machines as under [More instances](#more-instances), 60 partitions, 200,000 orders per second for each
instance, checkpoints every 10 seconds. One run each, 30 seconds. The clocks of the machines were less than 0.3 ms apart.

| Instances | Orders/s | Before, p50 / p99 | Now, p50 / p99 | Committed, both, p50 | CPU of the brokers, before / now |
|---|---|---|---|---|---|
| 1 | 200,000 | 2,490 / 5,505 ms | 84 / 160 ms | 5.0 s | 28% / 29% |
| 5 | 1,000,000 | 573 / 1,147 ms | 29 / 48 ms | 5.0 s | 37% / 48% |
| 10 | 2,000,000 | 295 / 590 ms | 29 / 52 ms | 5.0 s | 43% / 61% |
| 20 | 4,000,000 | 180 / 328 ms | 41 / 86 ms | 5.0 s | 54% / 74% |

With more load, the version before was faster too, because its batches were full earlier. An instance alone has all 60 tasks, so each of
them waits longer (O-43).

**As fast as possible**, checkpoints every 10 seconds, millions of orders per second:

| Instances | Once per second, before / now | Output for every order, before / now |
|---|---|---|
| 1 | 2.56 / 2.08 | |
| 5 | – / 12.4 | 8.0 / 8.0 |
| 10 | 25.6 / 24.7 | 16.1 / 16.0 |
| 15 | – / 37.0 | |
| 20 | 50.4 / 47.7 | 26.8 / 25.7 |

Before, a table was written with each checkpoint, so every 10 seconds. Now it is written every second (O-44). That costs an instance
alone 19%, and 20 of them 5%. With checkpoints of one second there is no difference: 4,585 instead of 4,571 instructions for each
record.

**What it costs depends on the number of requests.** 32 tasks in one instance, 50,000 orders per second, one broker, by the shortest
time between two requests of a task:

| | p50 | p99 | Cores of the broker |
|---|---|---|---|
| only with the checkpoint | 5,000 ms | 9,700 ms | 0.40 |
| 100 ms | 51 ms | 100 ms | 0.52 |
| 50 ms | 28 ms | 53 ms | 0.72 |
| 20 ms | 13 ms | 26 ms | 1.00 |
| 5 ms | 7 ms | 24 ms | 1.71 |

So an instance sends 400 such requests per second at most, however many tasks it has.

**Killing instances:** from 1 to 20 while it ran, and then 5 of them killed. Each of the 1.2 billion orders counted exactly once in the
committed output. For a reader that knows nothing of transactions, the last value of each of the 1M customers was right as well (O-46).

## The price of exactly-once

Measured on 2026-12-26 with a version that has no transactions: the producer is idempotent, and offsets are committed on
their own after the state is durable, so everything is at least once. Kafka 4.1.1 (JVM) and Redpanda 26.3.2, 4 CPUs each, no
replication, without fsync. 50,000 orders/s, 32 partitions, output for every change, 60 ms added to each write to object
storage. The machine had a load of 20 to 90, so differences below about 15% mean nothing. "With `key_by`" is a second step
behind a topic to which each of 32 tasks writes in all 32 partitions.

Checkpoints every 250 ms, ranges of three runs:

| | Until the output is visible, p50 | Cores of the broker |
|---|---|---|
| Kafka | 0.33 to 0.37 s, without transactions 0.16 to 0.17 s | 0.9 to 1.3, without 0.7 to 1.2 |
| Redpanda | 0.30 to 0.32 s, without 0.13 to 0.15 s | 0.88 to 0.94, without 0.72 to 0.80 |
| Kafka, with `key_by` | 1.0 to 1.1 s, without 0.52 to 0.57 s | 0.7 to 1.8, without 0.8 to 1.3 |
| Redpanda, with `key_by` | 1.3 to 3.8 s, without 0.30 to 0.31 s | 1.3 to 1.7, without 1.1 to 1.2 |

The interval matters more than the number of records. One run each, cores of the broker with and without transactions:

| Checkpoint every | Redpanda | Redpanda, `key_by` | Kafka | Kafka, `key_by` |
|---|---|---|---|---|
| 100 ms | 0.97 / 0.77 | 2.01 / 1.16 | 1.74 / 1.00 | 1.76 / 1.28 |
| 250 ms | 0.90 / 0.75 | 1.73 / 1.16 | 1.33 / 1.23 | 1.78 / 1.30 |
| 1 s | 0.73 / 0.70 | 1.18 / 0.85 | 1.12 / 0.96 | 1.14 / 1.11 |

As fast as possible, 10M orders, checkpoints of 250 ms, median of three runs: Redpanda needed 6.3 s instead of 5.4 s, and 8.9 s
instead of 7.2 s with `key_by`. On Kafka there was no difference (8.7 and 9.0 s, 12.5 and 12.1 s).

Three brokers of each with replication 3, on the same machine, were too much for it. Without `key_by`, Kafka needed 3.2 instead
of 2.8 cores at 250 ms. With `key_by` and transactions, both fell behind by seconds, and tasks on Redpanda had to start again.
This has to be repeated on real machines. [More instances](#more-instances) has a part of it.

## Postgres append layout

Postgres 17.12 on tmpfs with `fsync=on` and `synchronous_commit=on`. A prepared `pgbench` script compares
and advances progress and inserts 400 append rows in one transaction. Each of 32 clients does 40 transactions,
for 512,000 rows per run, with an 8-byte key, a 64-byte value and 30-byte application and task names. Three
interleaved runs per layout, machine load 95–112. CPU is the database container's CPU time, not wall time.
WAL bytes and sync counts are deltas from `pg_stat_wal`, and index sizes are from `pg_indexes_size`.

| Append layout | WAL B/row | Index B/row | Heap B/row | Postgres CPU µs/row | Commits/s | WAL syncs/s |
|---|---:|---:|---:|---:|---|---|
| Text identity in the row and primary key | 479.7–480.0 | 206.3–206.4 | 204.9–205.0 | 13.29–13.47 | 265 / 286 / 420 | 252 / 283 / 415 |
| Writer ID in the primary key, text identity still in the row | 347.1–347.6 | 71.0–71.1 | 215.7 | 8.01–8.22 | 604 / 528 / 644 | 458 / 435 / 537 |
| Writer ID in the row and primary key | 279.1 | 71.0–71.1 | 141.3–141.4 | 7.23–7.47 | 565 / 666 / 684 | 485 / 552 / 577 |

The narrow key avoids most of the index cost. Storing the task identity only in the progress row cuts WAL by
another 68 bytes per append row. The timings are for this SQL workload, not end-to-end orders latency.

On the same-size fixture, one poll with 400 newly visible rows from each of 32 writers returned 12,800 rows
from the old reader versus 512 from the sampler, 25 times fewer. Server execution without JIT was only a little
faster for the sampler with writer IDs (3.2–4.1 ms versus 5.0–5.6 ms for the old reader). These are EXPLAIN times
without result transfer. With JIT on, Postgres overestimated the sampler's recursive query and compiled it at
each poll (390–405 ms for that sampler), so the separate measurement connection disables JIT. This fixture
does not explain the old reader's long queries under load.

### End to end

At 50,000 orders/s over 32 partitions, with checkpoints every 250 ms and an extra 60 ms on each S3 write,
we completed one old and two new runs. Each run measured Kafka and Postgres visibility during the same 30 s
window. Postgres had `fsync=on` and `synchronous_commit=on`. The new runs changed both the measurement reader
and the append layout and include adaptive sink retries; the table below is not an isolated comparison of the
layout. The planned 1 s runs were not started.

| Run | Load at measurement (1 min / 5 min) | Kafka p50 / p99 | Postgres p50 / p99 | App CPU per record |
|---|---:|---:|---:|---:|
| Old | 42.45 / 52.10 | 287 / 868 ms | 1475 / 2753 ms | 15.50 µs |
| New 1 | 33.42 / 44.77 | 258 / 688 ms | 312 / 800 ms | 16.37 µs |
| New 2 | 34.42 / 41.78 | 328 / 754 ms | 378 / 840 ms | 17.43 µs |

An earlier Postgres-only old run at a load of 64.43 gave p50/p99 of 2949/5898 ms. In the paired old run, the
indexed tail of each Postgres task was typically only 250–650 ms old, and sampled Kafka and Postgres checkpoint
numbers were usually the same (or Postgres was one ahead when read later). The old reader was itself behind.
`auto_explain` showed why: its plan used the latest checkpoint in the index scan but put the previous poll's
checkpoint in a join filter. A 557 ms poll scanned about 851,000 rows and discarded 838,246 to return just
12,738. It spent 134 ms reading and 185 ms writing shared buffers; later polls scanned over two million rows.
None of the 42 logged slow polls used JIT. The new reader's query p50/p99 was 1.02/4.86 ms and 1.12/5.12 ms.

On these runs the old layout wrote about 450 WAL bytes per committed row, versus 249 for both new runs, without
reducing the number of WAL syncs. The higher observed app CPU per record remains open: there are too few runs
at different loads, and several changes landed together. These numbers do not establish an app CPU regression
or a CPU saving.

## Tracing

`orders run` as in [Throughput](#throughput), on a desktop with 12 cores that was doing other things too, with 4 threads and
spans sent to a collector on the same machine. All records have a `traceparent`, and the producer has marked some of them as
sampled (`orders gen --sampled`).

**As fast as possible**, 8 million records, CPU time per record. The second number is with a `key_by`, for each record before
and after it:

| | one step | with `key_by` |
|---|---|---|
| no trace header | 0.67 µs | 1.0 µs |
| header, but nobody wants to see it | 1.25 µs | 1.8 µs |
| 1% sampled | 1.5 µs | 2.1 µs |
| 100% sampled | 4.2 µs, 0.97 M/s instead of 3.6 M/s | 5.7 µs, 0.73 M/s instead of 2.7 M/s |

About 0.25 µs of the second row is the header itself, which has to be read and written whoever looks at it. At this speed, 100%
is for the producer to avoid: the SDK can send about 120,000 spans per second, and 90% of them were lost.

**At a fixed rate, all records sampled.** CPU is what the process needs more than without tracing:

| Records per second | one step: spans/s, CPU | with `key_by`: spans/s, CPU |
|---|---|---|
| 10,000 | 20,000, +0.1 | 40,000, +0.2 |
| 20,000 | 38,000, +0.2 | 78,000, +0.5 |
| 40,000 | 73,000, +0.4 | 153,000, +0.9 |

No span was lost with `OTEL_BSP_MAX_QUEUE_SIZE=131072`. With our default of 16,384, the first losses are at 40,000 records per
second with one step, and at 10,000 with a `key_by`: all records of a checkpoint arrive at once there. With 1% sampled, nothing
was lost at a fixed rate up to 80,000.

## Correctness

`crates/orders/tests/crash.rs` ends instances at each step of a checkpoint, kills them at random while two of
them share the work, and does the same with a repartitioned topology. The last run had 18 crashes, 28 kills
and 9 clean stops. In the committed output, the order count of each customer has to go 1, 2, 3, ... without
a gap or a repetition, for 3M orders per test.

`crates/kstreams/src/protocol.rs` runs the steps of competing owners in random order against the real
database. `proofs/` has the same steps as a model, and proofs for all possible orders.

The new Iceberg sink has not yet been benchmarked. With two instances of one application writing to the same
history (`dev/iceberg-two-writers.sh`), iceberg-rust found the expected 3M rows in order within each key, and
DuckDB found no duplicates.

With upserts (`crates/orders/tests/iceberg.rs`), 12 crashes at three points in a commit and 4 kills left one
correct row per customer after 3M orders. While the application was stopped, DuckDB deleted 100 rows. All 16
tasks rebuilt their indexes. After another 1M orders, iceberg-rust and DuckDB both read the correct totals
for all 200,000 customers.
