# kafstream, Kafka Streams and Flink

kafstream and Kafka Streams run inside an application and divide work by Kafka partition. They differ in
where they keep durable state. Flink can give each operator its own parallelism and recover the whole graph
from a consistent snapshot.

The [goal for kafstream](spec/README.md#scope) is to support the same workloads as Flink while remaining
an S3-first Rust library. The [roadmap](TODO.md#stream-processing-roadmap) tracks the gaps. This comparison
describes what works today, against Apache Kafka Streams 4.4.0 and Apache Flink 2.3.1 (Java DataStream and
SQL) with [Kafka connector 5.1.0-2.3][connector].

| | kafstream | Kafka Streams | Flink |
|---|---|---|---|
| Deployment | Rust application | JVM application | Typically a JobManager and TaskManagers |
| Unit of state | Task per partition of a sub-topology | Task per partition of a subtopology | Operator subtask, with keyed state split into key groups |
| Working state | Memory over SlateDB on object storage | Usually local RocksDB | Heap, RocksDB or another [state backend][flink-backends] |
| Change the grouping key | Named Kafka repartition topic | Explicit or DSL-generated Kafka repartition topic | Pipelined exchange between operators |
| Historical lookup | Application-managed history | Versioned table | Event-time temporal join in SQL |
| Deadlines | Partition ticks and ordered state | Processor punctuators and application state | Managed event-time and processing-time timers per key |
| Kafka output by default | Exactly once per task | At least once | DataStream `KafkaSink`: `NONE` |

Flink can also store checkpoints on S3, and its experimental [ForSt backend][flink-forst] can keep state
files there. The distinction is that kafstream uses object storage for live state by default and commits
progress through Kafka, without a separate job coordinator.

Both libraries read from Kafka topics. Flink can combine different replayable sources and run a bounded
input in [streaming or batch mode][flink-bounded]. That choice affects when timers fire and how failures
are handled. Replaying a month of records in batch need not reproduce a live job's decisions about lateness.

## From four input partitions to 64 aggregation tasks

An orders topic has four partitions. Adding instances cannot split those four input partitions, but the
next stage can still aggregate by customer across 64 tasks.

```rust
orders.repartition("by-customer", |order| order.customer.clone()).partitions(64)
```

In a kafstream application named `shop`, the closure chooses the record key. The name `by-customer`
identifies the Kafka topic `shop-by-customer-repartition`. The four upstream tasks write to it. Each of its
64 partitions feeds one downstream task. These are [tasks](spec/01-model.md#tasks), not 64 processes or
threads. A single hot customer still goes to one task.

- The name is persistent. [`.partitions(64)`](spec/09-operations.md#changing-the-number-of-partitions)
  sets the count **at creation**. An existing topic keeps its count. Adding instances moves tasks, not
  individual keys. If only the output key changes, [`.to(TOPIC.with_key(f))`](spec/02-api.md#streams)
  avoids the intermediate topic.
- [Kafka Streams][ks-arch] can do the same with [`repartition` and a partition count][ks-repartition].
  The [DSL][ks-dsl] also inserts repartitions for operations such as grouping after `selectKey`.
  Changing the key alone does not redistribute records before a custom processor.
- [Flink][flink-arch] can run four source readers and set the operator after `keyBy` to parallelism 64.
  Records travel directly to the new owners. There is no intermediate Kafka write or commit to wait for.
  On rescaling, Flink redistributes [key groups][flink-state] within the configured maximum parallelism.

## Which price applies to a late order?

A price is €10 at 12:00 and changes to €12 at 12:03. An order stamped 12:01 arrives at 12:05, after the
processor has applied both prices.

- A [kafstream stream–table join](spec/07-joins.md#stream-with-table) returns **€12**. It reads the current
  value. Ordering available records by timestamp cannot recover a price that has already been overwritten.
- A regular Kafka Streams `KTable` lookup also returns **€12**. With a [versioned store][ks-asof], it can
  return **€10** if that history is still available. A grace period can hold orders back for late prices.
- Flink SQL can ask for **€10** with [`FOR SYSTEM_TIME AS OF orders.rowtime`][flink-joins]. The join needs
  the versioned table's primary key and watermarks on both inputs. The order must still be on time under
  that policy. Arrival at 12:05 alone does not tell us whether it is.

**What if the order itself is missing?** In kafstream, `payments.join(&orders, reconcile)` drops
unmatched payments. Use [`payments.join(orders.wait_on_miss("pending"), reconcile)`](spec/07-joins.md#wait-on-a-miss)
to keep them until the first order arrives for their key. The wait has no expiry. This is not a
historical lookup, and later updates do not revise a match.

**A customer rename is a different problem.** Suppose orders are keyed by order ID and contain a customer
ID. Repartitioning the order stream by customer enables a lookup, but a rename alone emits nothing. To
update every open order under its original ID, the processor must remember which orders refer to each
customer. Kafka Streams has [foreign-key table joins][ks-fk]. Flink SQL can maintain a regular join over
changing tables, potentially retaining unbounded state. kafstream maintains [same-key table joins](spec/07-joins.md#table-with-table)
but has no built-in foreign-key join.

For a small rules table, [Kafka Streams `GlobalKTable`][ks-dsl] and [Flink broadcast state][flink-broadcast]
let each instance or operator subtask look up rules without redistributing the events. Replication alone
does not provide historical lookup or update previous results. kafstream has no replicated table yet.

## Time, deadlines and order

If a partition goes quiet, the engines can close the same window at different times:

- [kafstream](spec/05-time.md) takes the minimum of the task's input times. Once an external partition
  catches up to an observed broker end, its time can advance to the clock sampled before the query minus
  `idle_after` (30 seconds by default). Even a completely quiet task can advance. After `repartition`, progress
  instead depends on the minimum committed sent time of **all** upstream writers and on reading through
  the corresponding topic end.
- [Kafka Streams][ks-processor] tracks the highest timestamp seen by the task. Operators can track their
  own progress. Waiting for other inputs with [`max.task.idle.ms`][ks-config] does not advance stream time
  when no records arrive.
- [Flink watermarks][flink-time] describe how far event time has progressed. An operator normally takes
  the minimum over active inputs. A strategy can allow bounded disorder or exclude idle inputs. Excluding
  every input does not generate advancing watermarks. A returning input can be late.

### Late corrections

Suppose a one-minute window first reports a count of 2. A late record raises the count to 3. In kafstream,
the [window table](spec/06-windows.md#results-and-late-records) can still change until `keep` expires, but a
result already emitted by `closed()` stays at 2. Kafka Streams can [wait for the grace period to end][ks-close]
before emitting a final count. With allowed lateness, a Flink [event-time window][flink-trigger] can fire again
and emit 3. A consumer of these updated counts must replace 2 with 3, not add them.

### Deadlines and ordered expiry

**Reset a deadline on each customer action.** A Flink [`KeyedProcessFunction`][flink-timers] can delete the
old timer and register a new one. Event-time timers follow watermarks. Processing-time timers follow the
clock. Kafka Streams schedules punctuators in stream time or wall-clock time, but the application keeps the
per-customer deadlines. In kafstream, keep an ordered `Map` of deadlines per partition, remove the old
entry on each reset and drain due entries on a [partition tick](spec/05-time.md#ticks). Ticks follow task time.

**Expire a whole minute in partition order.** Here the ordered map is useful even with keyed timers.
Index by deadline and a sequence number to break ties. In kafstream, `Map::drain` and `cx.again()` let a
processor emit bounded chunks and [resume after takeover](../crates/simulation/tests/ticks.rs). Independent
timers do not guarantee an order across keys with the same deadline. A Flink implementation must preserve
the logical partition, sequence and output routing if that order matters.

For a sequence such as three failed logins followed by a success within ten minutes, Flink SQL has
[`MATCH_RECOGNIZE`][flink-patterns]. Both libraries require application state to track partial matches,
overlaps and expiry.

## Recovery and visibility

Suppose a task processes offset 731, increments a counter and sends the new value. It crashes before
learning whether the commit succeeded. With exactly-once Kafka output enabled and `read_committed`
consumers, the engines use different evidence to decide whether to process 731 again.

- **kafstream** uploads changes to a shared [write-ahead log](spec/16-wal.md) in object storage. The
  [task transaction](spec/03-checkpoints.md) commits its output and next input offset (732) together.
  Offset metadata identifies the committed log ranges. A replacement opens the task's SlateDB files and
  replays committed changes not yet in those files. It needs both Kafka and object storage, but no local
  volume. There is no single checkpoint across all tasks.
- **Kafka Streams** with `exactly_once_v2` can [commit several tasks together][ks-eos] on a stream thread.
  Kafka holds the output, offsets and state changelogs. The new owner restores logged state locally.
  A reusable local copy or standby can reduce the amount to replay.
- **Flink** restores source positions and operator state from a [completed checkpoint][flink-checkpoints],
  not from the offsets reported to the Kafka group. Enable checkpointing and explicitly configure the
  [DataStream sink][flink-sink] for [exactly-once delivery][flink-kafka]. Checkpoint completion allows
  the prepared Kafka transactions to commit. A consistent recovery point does not make all sink transactions
  visible simultaneously. [Savepoints][flink-savepoints] also support planned upgrades and rescaling.

None of these guarantees covers an arbitrary HTTP call. External destinations need a compatible commit
or deduplication protocol. For example, [kafstream's Postgres sink](../crates/kafstream-postgres/README.md)
writes a batch and its progress in the same database transaction.

### Diagnosing a stalled result

Check input lag, event-time progress and output visibility separately. [kafstream telemetry](spec/20-telemetry.md#metrics)
separates CPU, state, calls, output and memory waits. A task may keep reading while one upstream writer
holds its clock back. Kafka Streams tasks can wait behind a slow callback on the same thread. Flink's
[backpressure metrics][flink-pressure] help trace a slow consumer upstream through the graph.

To inspect a counter, the [kafstream CLI](spec/09-operations.md#command-line) reads object storage. With
`--brokers` it includes committed changes still in the log. [Kafka Streams Interactive Queries][ks-query]
expose local stores and owner metadata, and the application routes remote queries. With Flink, a common
approach is to publish the result to a serving database.

## Performance

The [benchmarks](../BENCHMARKS.md) and [six-hour expiry run](TODO.md#runtime-stability) measure kafstream
only. They do not rank the three engines.

The proposed comparison uses the same four-to-64 customer aggregation above, plus a control with the input
already partitioned by customer. Match record sizes, key skew, output frequency, durability, CPU and memory.
Enable exactly-once delivery, measure actual commit intervals and verify every result with a `read_committed`
consumer. Report sustained throughput, input-to-visible p50/p95/p99 latency, time to first correct result and
full catch-up after losing an owner. Include broker traffic, object storage, local I/O and coordination costs.

[connector]: https://repo.maven.apache.org/maven2/org/apache/flink/flink-connector-kafka/5.1.0-2.3/flink-connector-kafka-5.1.0-2.3.pom
[ks-arch]: https://kafka.apache.org/44/streams/architecture/
[ks-dsl]: https://kafka.apache.org/44/streams/developer-guide/dsl-api/
[ks-repartition]: https://github.com/apache/kafka/blob/4.4.0/streams/src/main/java/org/apache/kafka/streams/kstream/Repartitioned.java
[ks-asof]: https://github.com/apache/kafka/blob/4.4.0/streams/src/main/java/org/apache/kafka/streams/kstream/internals/KStreamKTableJoinProcessor.java
[ks-fk]: https://github.com/apache/kafka/blob/4.4.0/streams/src/main/java/org/apache/kafka/streams/kstream/internals/KTableImpl.java
[ks-processor]: https://kafka.apache.org/44/streams/developer-guide/processor-api/
[ks-config]: https://kafka.apache.org/44/configuration/kafka-streams-configs/
[ks-eos]: https://github.com/apache/kafka/blob/4.4.0/streams/src/main/java/org/apache/kafka/streams/processor/internals/TaskExecutor.java
[ks-close]: https://github.com/apache/kafka/blob/4.4.0/streams/src/main/java/org/apache/kafka/streams/kstream/EmitStrategy.java
[ks-query]: https://kafka.apache.org/44/streams/developer-guide/interactive-queries/
[flink-forst]: https://github.com/apache/flink/blob/release-2.3.1/docs/content/docs/ops/state/disaggregated_state.md
[flink-bounded]: https://github.com/apache/flink/blob/release-2.3.1/docs/content/docs/dev/datastream/execution_mode.md
[flink-trigger]: https://github.com/apache/flink/blob/release-2.3.1/flink-runtime/src/main/java/org/apache/flink/streaming/api/windowing/triggers/EventTimeTrigger.java
[flink-arch]: https://github.com/apache/flink/blob/release-2.3.1/docs/content/docs/concepts/flink-architecture.md
[flink-state]: https://github.com/apache/flink/blob/release-2.3.1/docs/content/docs/concepts/stateful-stream-processing.md
[flink-joins]: https://github.com/apache/flink/blob/release-2.3.1/docs/content/docs/sql/reference/queries/joins.md
[flink-broadcast]: https://github.com/apache/flink/blob/release-2.3.1/docs/content/docs/dev/datastream/fault-tolerance/broadcast_state.md
[flink-time]: https://github.com/apache/flink/blob/release-2.3.1/docs/content/docs/dev/datastream/event-time/generating_watermarks.md
[flink-timers]: https://github.com/apache/flink/blob/release-2.3.1/docs/content/docs/dev/datastream/operators/process_function.md
[flink-patterns]: https://github.com/apache/flink/blob/release-2.3.1/docs/content/docs/sql/reference/queries/match_recognize.md
[flink-checkpoints]: https://github.com/apache/flink/blob/release-2.3.1/docs/content/docs/dev/datastream/fault-tolerance/checkpointing.md
[flink-sink]: https://github.com/apache/flink-connector-kafka/blob/v5.1.0/flink-connector-kafka/src/main/java/org/apache/flink/connector/kafka/sink/KafkaSinkBuilder.java
[flink-kafka]: https://github.com/apache/flink-connector-kafka/blob/v5.1.0/docs/content/docs/connectors/datastream/kafka.md
[flink-backends]: https://github.com/apache/flink/blob/release-2.3.1/docs/content/docs/ops/state/state_backends.md
[flink-savepoints]: https://github.com/apache/flink/blob/release-2.3.1/docs/content/docs/ops/state/savepoints.md
[flink-pressure]: https://github.com/apache/flink/blob/release-2.3.1/docs/content/docs/ops/monitoring/back_pressure.md
