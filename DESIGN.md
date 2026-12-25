# Design

Decisions so far, and what is still open.

## Model

- A topology is split into sub-topologies wherever data is repartitioned through a Kafka topic.
- One task per (sub-topology, partition). A task has one owner at a time.
- Co-partitioned inputs need the same partition count and the same partitioner. This is checked at
  startup, for topics and for Iceberg tables.

## Runtime

- Multi-threaded tokio with work stealing, one tokio task per stream task.
- Async only between batches: fetch, loading cache misses, checkpoint. Processors are synchronous and
  run in a plain loop over the batch.
- Heartbeats and SlateDB compaction get their own small runtimes, so slow user code cannot cost us
  group membership and compaction cannot stall processing.

In a local benchmark, a separate I/O thread feeding processing threads used 20% more CPU than this
with 5000-record batches and about 2.5x with 50-record batches. One pinned event loop per core used
the same CPU, but had a third of the throughput when all load was on one worker's partitions. The
benchmark had one connection per partition, so repeat it with the real client.

## State

- One SlateDB per task. No changelog topics.
- A typed in-memory write-back cache sits in front. SlateDB took about 10 us per get + put with
  everything in memory, a hash map about 60 ns.
- Changed keys are written to SlateDB in bulk at each checkpoint. Cache misses are collected per batch
  and fetched concurrently.
- Stores are pluggable, SlateDB is the default.
- Other processes can query state by opening the database read-only, without asking the owner.

## Checkpoints and exactly-once

1. Process records. Output goes into an open Kafka transaction.
2. Flush changed keys and create a SlateDB checkpoint.
3. Commit the input offsets in the transaction, then commit the transaction.

The committed offsets decide which checkpoint is valid. Proposal: store the checkpoint ID in the
metadata field of the offset commit.

After a crash between 2 and 3, SlateDB is ahead of Kafka and the task has to go back to the previous
checkpoint. SlateDB 0.18 cannot rewind a database in place: a writer has to start from a clone of the
checkpoint, under a new path. Read-only access to a checkpoint works directly.

## Iceberg

- Iceberg is a sink of the topology, not the live state store.
- Tasks write Parquet files and send the file metadata to an internal topic in their Kafka
  transaction. A single-partition committer task commits them to the table and records its offset in
  the snapshot properties.
- We use the REST catalog API. Lakekeeper is the reference catalog.

Missing in iceberg-rust (main, 2026-12-24):

- Upserts and deletes. The only action that adds data is `fast_append`; `RowDeltaAction` is a TODO.
- Multi-table commits. The endpoint is listed in the REST catalog crate, but nothing calls it.

## Kafka client

- Our own, in `crates/kafka-client`, to be used by mimir-rs later.
- `kafka-protocol` is used for request and response messages. Record batches get our own decoder that
  borrows from the fetch buffer: about 12 ns per record, compared to about 80 ns.
- Protocol logic is kept free of I/O, so crashes and network faults can be simulated in tests.
- No code from the parts of mimir-rs that are ported from Grafana Mimir, because those are AGPL.

## Open

- Encoding of keys and values in SlateDB.
- Exporting state tables to Iceberg. Needs upserts, see above.
- Group protocol: the classic one with our own assignor works on every broker. Which of KIP-848 and
  KIP-1071 does Redpanda support?
- CLI: scope and commands.
