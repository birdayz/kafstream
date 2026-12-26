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

**O-16** (planned) There are two traits for sinks into other systems, and their names say what one gets. The
first one has two functions. If the system has transactions, or any other way to write rows and a number in one
step, this is all that exactly-once needs:

```rust
trait ExactlyOnceSink {
    type Item: Value;

    /// The number that was written last for this task, 0 if there is none.
    async fn position(&self, task: &TaskId) -> Result<u64>;

    /// Writes the items and the number `to` in one step, if the number is still `from`. Otherwise it writes nothing.
    async fn write(&self, task: &TaskId, from: u64, to: u64, items: &[Self::Item]) -> Result<Written>;
}
```

The engine does the rest. Items are part of the checkpoint, and are written after its Kafka commit. After an
error or a crash, it asks for the position and goes on from there. It deletes items when the position says that
they have arrived. `write` may get the items of several checkpoints at once, if the system was slow.

The sink has to promise three things: a write happens completely or not at all, only if the number is `from`,
and `position` sees it from then on. Then every item arrives once and in order, whatever crashes, and however
many old owners still try. Proven by `Sink.lean::exactly_once`, `Sink.lean::way_forward`.
`Sink.lean::careless_writes_twice` shows why the number has to be compared.

*Why no two-phase commit:* there, the other system has to keep something prepared until it hears the decision.
If that never comes, it holds locks, or gives up and data is lost. Here the decision has been made before the
system hears of it, and what is prepared is in our own state. So one step is enough, and most systems can do it.

**O-27** (planned) **Sinks always write batches.** There is no function for a single item. A batch is what has
piled up, up to a limit that the sink sets, and never waits for more. So it gets larger when the other system is
slow.

- An exactly-once sink gets whole checkpoints, one or several. For a table, only the newest value of each key is
  left.
- For the others, a batch has **at most one item of each key**. So they can all be written at the same time,
  some may fail, and the order within a key is still right. An item that fails is tried again, and only later
  items of its key wait for it (B-1).
- An exactly-once sink can answer that it refuses some items, such as a row that breaks a constraint, and has
  written nothing. Their keys are then parked. That is a checkpoint of its own, **before** the rest is written.
  Otherwise the number of the sink would say that the refused items have arrived.

**O-24** (planned) Everything else is an `AtLeastOnceSink`, with one function:

```rust
trait AtLeastOnceSink {
    type Item: Value;

    /// Writes the items, and returns those that have failed. They are tried again.
    async fn write(&self, items: &[Delivery<Self::Item>]) -> Result<Vec<Failed>>;
}
```

A `Delivery` has the item, its key, an `id` that is the same each time, and a `version` that gets higher with
each value of a key. So the effect can still be the same as once, if the other system looks at them:

- A service that recognizes the `id` does nothing the second time.
- A database that compares the `version` of each row, such as Elasticsearch or DynamoDB, never goes back to an
  older value. For a table, each row ends up right. For a moment, readers can see some rows of a checkpoint
  without the others.

Without either, an item can arrive twice after a crash. Nothing can do better: if the answer gets lost, nobody
knows whether it has happened. These sinks get a topic in front of them, which is created like that of `key_by`,
so that a slow service holds up nobody. `.direct()` leaves it out.

**O-25** (planned) `to(..)` takes topics and exactly-once sinks. For the others there is `to_at_least_once(..)`.
So nobody leaves exactly-once without writing it down, and the compiler checks it.

**O-26** (planned) `testing::check_sink(sink)` tries a sink against the real system: the same write twice,
answers that get lost, old owners, several at once, and cancellation in the middle. It fails if one of the
promises is broken.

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
