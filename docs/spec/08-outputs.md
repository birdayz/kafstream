# 08 Outputs

**The Kafka commit of a task decides about everything it has written, wherever that is.** Outputs other than
topics are prepared before the commit, such that nobody can see them, and published after it. If a task crashes
in between, the next owner publishes them. So all outputs agree with each other and with the state.

`to(..)` is the only verb. What it means depends on what it is given:

| | `to(topic)` | `to(iceberg table)` |
|---|---|---|
| Stream | one record each | one row each |
| Table | the changed keys, once per checkpoint | **one row per key**, always the current value |
| `table.changes()` | every change | one row per change: the history |

## Topics

**O-1** (done) All records that a task writes between two checkpoints are in one Kafka transaction, in all
topics, together with its input offsets.
Checked by `crash.rs::at_random_with_repartitioning`.

**O-2** (done) Topics that do not exist are created when the application starts, with as many partitions as the
source.
Checked by `crash.rs::at_random_with_repartitioning`.

## Iceberg, today

A sink of its own reads a topic and writes it to a table. One task per table reads all partitions.

**O-3** (unproven) Each record of the topic is in the table once. The offsets are a property of the table, set
in the same commit as the data. So the table itself knows what it has.
Checked by `iceberg.rs::upserts_survive_crashes`.

**O-4** (unproven) With `upsert()` the table has one row per key. Old rows are removed with deletion vectors
(format v3), so readers have no extra work.
Checked by `iceberg.rs::upserts_survive_crashes`.

**O-5** (unproven) If somebody else changes the table, the sink notices and builds its index of keys again.
Checked by `iceberg.rs::upserts_survive_crashes`.

*How:* iceberg-rust 0.11 can read deletion vectors but not commit them. So we write the manifests with the
library, and send the commit to the REST catalog ourselves, for exactly the version of the table that we have
seen. If two sinks compete, one of them fails instead of writing rows twice. Not supported: partitioned tables,
nested and repeated fields, OAuth for the catalog, and equality deletes by other writers.

## Iceberg, next

The topic in between goes away, and tables become part of the transaction of the task.

**O-6** (planned) Tasks write data files themselves. Until a file is complete, its rows are part of the
checkpoint, so they survive a crash.

**O-7** (planned) A complete file is registered in the Kafka transaction of the checkpoint that has its last
row. Only registered files get into the table. Each owner of a task uses names that nobody has used before, so
an old owner that wakes up cannot overwrite a registered file. The names are part of the checkpoint before the
upload begins, so files that were never registered can be deleted.

**O-8** (planned) One committer per application publishes the registered files of all tasks, as O-18 says. Its
position is a property of the tables, so publishing twice has no effect.

**O-9** (planned) **All tables of an application change together**, in one commit of the catalog. A query over
two tables sees both at the same point. This needs a catalog with multi-table commits, like Lakekeeper. With
others, the tables are committed one after the other, and the application warns at the start.

**O-10** (planned) Each snapshot has the property `kstreams.time`: all input up to this time is in the table,
except late records. So a query can know that the day is complete.

**O-11** (planned) For a table with one row per key, the task that owns a key also knows where its row is. Only
this task deletes it. So upserts run in parallel, one task per partition, and the index is part of the state of
the task.

**O-12** (planned) Tasks merge their own small files, and those with many deleted rows. Merging and new data
never conflict, because the same task does both.

**O-13** (planned) If a table cannot be committed, its files wait and nothing is skipped. Other outputs go on.
The lag is visible in the statistics and in `kstreams show`.

**O-14** (planned) Columns come from the value type: protobuf fields, or the fields of a struct with
`#[derive(Json)]`. The parts of the key are columns too. Nested and repeated fields become Iceberg structs and
lists. A new field adds a column, others are never changed or removed.

**O-17** (open) If somebody else changes a table (O-5), the index of all tasks is wrong. The committer notices
it, but how it tells the tasks, and what happens to files that are already registered, is not specified yet.

**O-18** (planned) `freshness` says how old a table may get, 10 s by default. It is a target: a commit happens
when it is due or when enough data is there, right away after a quiet time, and never without new data. While
one is running, the next one collects. If commits take longer than the target, they get bigger and not more
frequent.

*Why not 250 ms as in C-11:* that makes data durable, with one object for everything. A commit to Iceberg is
several objects and a request to the catalog, for each table, and every snapshot makes queries slower to plan
until it expires.

**O-19** (planned) Snapshots that are no longer needed are removed in the same commit that adds a new one, by
age and number. Snapshots with a tag or a branch stay.

**O-20** (open) **Reading what is not in the table yet.** The offsets in the table say exactly which records it
has. So a reader can add the committed records after them: every record once, no gap. For a table with one row
per key, the newest value from the state replaces the row. Open is who does it: engines like Trino and Spark
cannot, so it would be part of `kstreams sql`, or an extension for DuckDB. With O-6 the rows come from the
checkpoints and not from a topic, and they must not be deleted while somebody reads them.

**O-15** (planned) Tables can be partitioned by columns or by time.

*Why files and not rows go through Kafka:* today each row is written to a topic, read again, and encoded by one
task per table. With O-6 there is no topic to pay for, and all tasks encode in parallel.

*What this does not give:* a table is behind the topics by up to `freshness`. A commit per checkpoint would be
possible, but a snapshot per second makes tables slow to read.

## Other systems

**O-16** (planned) The same two steps are a public trait, for databases and others:

```rust
trait Output<K, V> {
    /// Writes records such that nobody can see them. Returns what is needed to publish them.
    async fn prepare(&mut self, records: Vec<Record<K, V>>) -> Result<Prepared>;
    /// Makes them visible. May be called again for the same `prepared`.
    async fn publish(&mut self, prepared: Prepared) -> Result<()>;
}
```

`Prepared` is part of the checkpoint. A system that can do both steps is exactly-once.

## Postgres

**O-21** (planned) `to(postgres table)` is exactly-once. The rows of a checkpoint are part of the checkpoint
(O-16). After the Kafka commit they are written in one transaction of the database, together with the number of
the checkpoint:

```sql
BEGIN;
UPDATE kstreams_progress SET checkpoint = 17
 WHERE application = 'shop' AND task = 'orders/3' AND checkpoint = 16;
-- no row changed: somebody else has written it already, so roll back and look
INSERT INTO totals ... ON CONFLICT (customer) DO UPDATE ...;
COMMIT;
```

If a task crashes before that, the next owner finds the rows in the checkpoint and writes them. An old owner
that wakes up changes nothing, because the number has moved on.

*Why not the Kafka offsets in the database:* then the database would decide what counts, and Kafka about the
state and all other outputs. Two decisions can differ after a crash. *Why no two-phase commit:* `PREPARE
TRANSACTION` is off by default, and one that is forgotten holds locks and keeps `VACUUM` from cleaning up. *Why
upserts alone are not enough:* an old owner could replace a new value with an older one.

**O-22** (planned) A table writes one row per key, a stream appends. The primary key of a table has to be the
key of the stream, so that only one task writes a row. All tables that a task writes in one database change
together.

**O-23** (planned) If the database is slow or away, processing goes on and the rows wait in the state. Several
checkpoints are then written in one transaction, for a table only the newest value of each key. The lag is
visible in the statistics. If too much is waiting, the task stops reading.
