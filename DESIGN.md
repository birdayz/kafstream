# Design

Decisions so far, and what is still open.

## Model

- A topology is split into sub-topologies wherever data is repartitioned through a Kafka topic.
- One task per (sub-topology, partition). A task has one owner at a time.
- Co-partitioned inputs need the same partition count and the same partitioner. This is checked at
  startup, for topics and for Iceberg tables.

## Runtime

- Multi-threaded tokio with work stealing, one tokio task per stream task.
- Async only between chunks of records: fetch, load, checkpoint. Processors are synchronous.
- Checkpoints and heartbeats have a small runtime and Kafka connections of their own, compactions have
  another one. When checkpoints shared the threads with processing, they took about 1.3 s instead of
  0.2 s, because each step had to wait in line behind all busy tasks.
- A task that fails starts again from its last checkpoint. There are no other retries for its output.

## State

- One SlateDB per task. No changelog topics.
- Processors work on typed values in memory. Before each chunk they name the keys they need, and the
  missing ones are loaded together.
- When a task starts, it reads its state with a scan, up to the configured number of entries. If all of it
  fits, the database is never asked again. Loading each key when it is needed was five times slower for a
  large state with random access.
- Values are protobuf. The descriptors are saved next to the state, so that the CLI can show any store
  without knowing the application.
- Anyone can read the committed state of a running application with `state::Reader`, without asking the
  owner. It is at most one checkpoint behind.

## Checkpoints and exactly-once

1. Process records. Output goes into an open Kafka transaction.
2. Write all changes to SlateDB as one redo record.
3. Commit the input offsets with the number of the checkpoint as metadata, and the transaction.
4. Every 10 checkpoints: write the changes to the actual keys and delete the redo records.

Kafka decides which checkpoint counts. After a crash, redo records of committed checkpoints are applied and
others are dropped. This needs no SlateDB checkpoints or clones, and the actual keys never contain
uncommitted state. Step 4 is separate because writing a key to SlateDB costs several microseconds: doing it
in each checkpoint took half of all CPU time.

A new owner first takes over the transactional ID, then reads the offsets, then opens the database. After
the first step the old owner cannot commit, after the last one it cannot write state. So tasks can move
without waiting for the old owner, and the group membership does not have to be exact.

### Next: one redo object per instance

With one database write per task and checkpoint, 32 tasks with a checkpoint per second cost about $420 a
month in S3 writes, more than the machine they run on. If an instance wrote the redo records of all its
tasks into one object, it would be $13. The offset metadata would then name the object and the position in
it. SlateDB would only be written in step 4.

## Iceberg

- Iceberg is a sink of the topology, not the live state store. Changes of a store go to a topic, and the
  sink appends them to a table. The newest row of each key is the current state, so this needs no upserts.
- One task per table reads all partitions. It commits less often than the checkpoints, to avoid small files.
- The offsets are a table property, set in the same commit as the data. So the table knows what it
  contains, and exactly-once needs neither a Kafka transaction nor a commit topic.
- `Transaction::commit` of iceberg-rust loads the table again and appends to whatever it finds, which would
  write rows twice when two sinks compete. We pin the version of the table, so that such a commit fails.
- We use the REST catalog API. Lakekeeper is the reference catalog.

Missing in iceberg-rust: upserts and deletes (`fast_append` is the only action that adds data), and
multi-table commits. Missing in our sink: partitioned tables, compaction, nested and repeated fields.

## Kafka client

- Our own, in `crates/kafka-client`, to be used by mimir-rs later.
- `kafka-protocol` is used for request and response messages. Record batches have our own codec that
  borrows from the fetch buffer: about 12 ns per record, compared to about 80 ns.
- Redpanda 26.3.2 supports neither KIP-848 nor KIP-1071, so we use the classic group protocol with our own
  sticky assignor. Tasks keep running during a rebalance.
- One transactional producer per task. Kafka Streams went away from that because each producer was
  expensive. Here it is just an ID and some counters, and all of them share the connections.
- No code from the parts of mimir-rs that are ported from Grafana Mimir, because those are AGPL.

## Open

- Redo objects shared by the tasks of an instance, see above.
- Start processing while the state is still being preloaded.
- Memory per task: SlateDB has write buffers for each database.
- Joins, which need records of several topics in the order of their timestamps. Windows and timers.
- Encoding of keys. They are plain bytes now, and the CLI shows them as text.
- Changing the number of partitions, and resetting an application.
- TLS and SASL. Retries in the producer: now each lost connection costs a restart from the last checkpoint.
- CLI: SQL over the stores, reset, and looking at redo records.
