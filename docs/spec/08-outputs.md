# 08 Outputs

**The Kafka commit of a task decides about everything it has written, wherever that is.** Outputs other than
topics are prepared before the commit, such that nobody can see them, and published after it. If a task crashes
in between, the next owner publishes them. So all outputs agree with each other and with the state.

What it means depends on what is written, and where to:

| | `to(topic)` | `to_sink(name, iceberg)` |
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

## Iceberg

The sink is in the crate `kstreams-iceberg`, and uses nothing but the interface for sinks (O-30). The example
`orders run` writes to it directly. With `--iceberg` it writes every change, or with `--upsert` the current
state. `--emit` only decides what goes to the output topic. `orders sink` is a separate application with its own
durable state: it reads that topic, so it only gets the changes that are in it.
Checked by `main.rs::iceberg_does_not_depend_on_the_output_topic`.

```rust
let lake = Iceberg::new("http://catalog:8181/catalog", "warehouse");
totals.to_sink("totals", lake.table("shop.totals").key("customer"));              // one row per key
totals.changes().to_sink("history", lake.stream("shop.history").key("customer")); // one row per change
```

**O-3** (done) Each row of a checkpoint is in the table once, and the rows of a task are in their order. How far
each task is, is a property of the table and set in the same commit as the data. So the table itself knows what
it has. Proven by `SharedSink.lean::exactly_once`.
Checked by `tests.rs::exactly_once_in_both_modes`.

**O-6** (done) The columns of a row are those of the key, then those of the value (O-14), and ours:
`_timestamp`, the partition of the task as `_task`, the last checkpoint of the write that brought the row as
`_checkpoint`, and `_row`, its number in that write. These last three together are unique within a sink and sort
the rows of a task. A history also has `_tombstone` for a deletion. At start-up, the sink rejects any other
column with one of these five names or an Iceberg metadata name starting with `_`. `pos` and `file_path` are
reserved in delete files only, not here.

One write may cover several checkpoints. So the row may come from an earlier checkpoint. A retry may group the
checkpoints differently: use the attempt ID (O-11), not these columns, to recognise a write. Merging files
leaves the columns as they are.
Checked by `tests.rs::exactly_once_in_both_modes`, `tests.rs::reserved_column_names`,
`tests.rs::merging_small_files_keeps_the_order` and `iceberg.rs::upserts_survive_crashes`.

**O-7** (done) **One commit for all tasks.** All tasks of an instance that write to a table share a committer.
It collects what they have, compares the numbers of all of them with those in the table, and commits everything
together, for exactly the version of the table that it has seen. If another instance was faster, it loads the
table and compares again. So the instances need no coordinator. A common commit is as good as one for each task.
Proven by `SharedSink.lean::each_task_alone`. `SharedSink.lean::careless_writes_twice` shows why the version has
to be compared.
Checked by `tests.rs::one_commit_for_all_tasks` and `tests.rs::two_instances_compare_again_after_conflict`.

*Why:* a catalog accepts some commits per second for a table. With one for each task, they would get in each
other's way, and each one makes queries slower to plan.

**O-8** (done) What small batches of a history have in common is a file: the committer writes one for all of
them. A task that has a lot, because it has to catch up, writes its own. So encoding is not limited to one
thread.
Checked by `tests.rs::one_commit_for_all_tasks` and `tests.rs::a_large_history_batch_has_its_own_file`.

**O-18** (done) `freshness` says how old a table may get, 10 s by default. It is a target: a commit happens when
it is due or when a task has too much waiting, right away after a quiet time, and never without new data. While
one is running, the next one collects. If commits take longer than the target, they get bigger and not more
frequent.
Checked by `tests.rs::writes_when_due_or_urgent_and_only_with_data` and
`tests.rs::a_cancelled_write_cannot_block_the_committer`.

*Why not each checkpoint:* a commit to Iceberg is several objects and a request to the catalog, for each table,
and every snapshot makes queries slower to plan until it expires.

**O-13** (building) If a table cannot be committed, its rows wait in the state of the tasks (O-23), and nothing
is skipped. Other outputs go on until too much is waiting.

**O-33** (done) A commit or a rebuild of the index may take many times as long as a call of the writer. A
request to the catalog or storage can time out, not the whole job. A commit goes on even if the task stops
waiting, and a retry of the group with the same rows uses the same data files. The next call of `position`
continues a rebuild, then checks that the table is still at the same position and base. At most two tasks of a
sink rebuild at once. They read only the columns of the key and the three of O-6.

A task need not keep a whole Parquet file in memory or send it all at the end. A row group has a target of 15
MiB. Even with the last part that object storage may still have buffered, one call should send at most about 32
MiB. A single row can be larger.
Checked by `files.rs::large_files_upload_as_they_grow`, `tests.rs::a_late_commit_can_win_or_lose`,
`tests.rs::slow_commits_and_rebuilds_finish` and `tests.rs::a_cancelled_write_cannot_block_the_committer`.

*How:* iceberg-rust 0.11 can read deletion vectors but not commit them. So we write the manifests with the
library, and send the commit to the REST catalog ourselves. Files of attempts that did not work stay in the
storage, until the catalog or another program removes orphans. Not supported: partitioned tables, OAuth for the
catalog, and equality deletes by other writers.

### Columns

**O-14** (done) Columns come from the key and the value, as for any sink (O-34). Iceberg accepts `bool`,
numbers, text, bytes, UUIDs, dates and times, and also **structs with the derive, `Option` and `Vec`**, which
become structs and lists of Iceberg. It has no unsigned numbers: a `u32` fits into a `long`, and a `u64` does
not compile. JSON is written as text.

- `.key(..)` and `.value(..)` name the column of a key or value that is not a struct.
- `.row(|value| ..)` makes the row from the value.
- `.protobuf(descriptors)` reads the columns from a protobuf message by its descriptor. This has the names of
  enum values, but no nested or repeated fields. The derive can be used for generated types too.

All parts of the key are columns, and together they are the identifier of the table. The index (O-11) knows a
row by what is in these columns, so it can be built from the table. They can be anything simple, except for
`f32` and `f64`.
Checked by `columns.rs::values_have_their_own_types_also_in_lists`,
`columns.rs::columns_that_cannot_work_are_refused`, `protobuf.rs::decodes_all_types_defaults_and_deletions`, the
compile-fail example in `lib.rs` and `columns.rs::duckdb_reads_nested_and_new_columns`.

**O-38** (done) **A new field adds a column to the table.** The committer does it before anything is written,
also for fields in structs, and only if nobody else has changed the columns meanwhile. Nothing is ever renamed,
removed or given another type. If a type does not fit, or the table requires a column that we do not have, the
sink stops with the reason and writes nothing.

- Columns of the value are optional, so that they can come and go. During an update, both versions of the
  program write to the table: the old one leaves the new column empty. So does one that is rolled back.
- What was made for the old columns is not committed any more. It is written again, like after any missed
  comparison.
- A field with another name is a new column, and the old one stays.
- Merging files (O-12) finds columns by their ID and not by their name. So it keeps the values of columns that
  we do not know, also if somebody has renamed them.

The simulation runs both versions at random.
Checked by `columns.rs::new_fields_are_added_to_the_table`, `columns.rs::merging_finds_columns_by_their_id`,
`conformance.rs::memory_catalog` and `iceberg.rs::tables_are_correct_after_any_faults`.

*Why here and not in Postgres (O-35):* in Iceberg, a new column only changes the metadata. It takes no lock and
rewrites nothing.

### One row per key

**O-4** (done) A `Table` of the topology becomes a table with one row per key, and always the newest value. Old
rows are removed with deletion vectors (format v3), so readers have no extra work. Proven by
`SharedSink.lean::one_row_per_key`, `SharedSink.lean::newest_values`.
Checked by `tests.rs::deleting_and_reinserting_beyond_the_cache`.

**O-11** (done) The task that owns a key also knows where its row is. It writes files of its own, and nobody
else deletes rows in them. So upserts run in parallel, and what tasks do never conflicts. The place of each row
is in an index, in the storage that the engine gives to the sink (O-29).

Before a task tries to commit, it saves what the attempt would change in the index. The table says which attempt
was the last one that worked. So whoever has the task next knows whether the index has to change. An attempt is
only forgotten when the table is past the number that it expects. Until then, an old owner may still commit it.
So what commits has always used the right index, and the index can always follow without reading the table.
Proven by `SharedSink.lean::right_index`, `SharedSink.lean::index_follows`.
`SharedSink.lean::hasty_loses_the_index` shows what happens if attempts are forgotten earlier.
Checked by `tests.rs::saved_attempt_can_win_after_takeover` and `tests.rs::saved_until_the_table_passes_from`.

**O-12** (done) Tasks merge their own small files, and those with many deleted rows, as part of a commit with
new data. A merge reads the deletion vectors at the attempt and base of the index. Before it commits, it checks
that the current deletions and those of this batch account for all rows it left out, and no others. Files are
only committed to the same table and schema they were written for.
Checked by `tests.rs::a_merge_sees_the_last_commit`, `tests.rs::a_merge_needs_matching_deletions`,
`tests.rs::merging_small_files_keeps_the_order` and `tests.rs::deleting_and_reinserting_beyond_the_cache`.

*What it costs:* one file for each task that has changes, in each commit. With 32 tasks and a `freshness` of 10
s, that are up to 3 per second. A longer time makes fewer and larger ones.

**O-5** (done) **Others may change the table.** They can compact it, or delete rows. Each commit writes its own
snapshot into the table, so the next one sees if somebody else has made another in between. Then all tasks build
their index again, from the rows of their partition. What they have not written yet waits. Proven by
`SharedSink.lean::same_base`, `SharedSink.lean::index_from_rows`.
Checked by `tests.rs::both_tasks_delete_in_a_shared_file`.

**O-17** (done) After that, a file can have rows of several tasks. Each of them deletes its own ones, and the
committer puts the deletions together. Only a task whose rows are the only ones in a file merges it.

Two applications, or two sinks, cannot write to the same table with one row per key. The second one refuses to
write, with an error, because both would take the rows of the other for changes by others, forever. The error
names the table, application and sink. Use another table, or remove that property if the first sink is gone for
good. Then the next sink builds its index from the rows. A history can have several writers.
Checked by `tests.rs::both_tasks_delete_in_a_shared_file` and
`tests.rs::another_sink_is_refused_even_after_a_race`.

### Later

**O-9** (shelved) **All tables of an application change together**, in one commit of the catalog. A query over
two tables would see both at the same point.

*Why shelved:* sinks do not know each other, and that is what keeps them simple. Each table is right at any
time, but one can be some seconds ahead of the other.

**O-10** (planned) Each snapshot has the property `kstreams.time`: all input up to this time is in the table,
except late records. So a query can know that the day is complete.

**O-19** (planned) Snapshots that are no longer needed are removed in the same commit that adds a new one, by
age and number. Snapshots with a tag or a branch stay.

**O-20** (open) **Reading what is not in the table yet.** The numbers in the table say exactly which checkpoints
it has. So a reader can add the committed rows after them: every row once, no gap. For a table with one row per
key, the newest value from the state replaces the row. Open is who does it: engines like Trino and Spark cannot,
so it would be part of `kstreams sql`, or an extension for DuckDB. The rows come from the checkpoints and must
not be deleted while somebody reads them.

**O-15** (planned) Tables can be partitioned by columns or by time.

## Other systems

**O-30** (done) **The core knows no destination.** A connector only uses the interface for sinks, and lives in a
crate of its own. If it needs more, the interface gets something that makes sense for any sink, and never a
special case for one system. A connector cannot add its own kind of task to the topology.
Checked by the compile-fail example in `topology.rs` and `tests.rs::exactly_once_in_both_modes`.

**O-16** (done) An `ExactlyOnceSink` makes a writer for each task. The writer has two functions that matter. If
the system can write rows and a number in one step, this is all that exactly-once needs:

```rust
trait ExactlyOnceSink {
    type Item: Value;
    type Writer: SinkWriter<Item = Self::Item>;

    /// A task starts. The writer lives as long as the task does here.
    async fn open(&self, task: SinkTask) -> Result<Self::Writer>;
}

trait SinkWriter {
    type Item;

    /// The number that was written last for this task, 0 if there is none.
    async fn position(&mut self) -> Result<u64>;

    /// Writes the items and the number `to` in one step, if the number is still `from`. Otherwise it writes nothing.
    async fn write(&mut self, from: u64, to: u64, items: &[Self::Item]) -> Result<Written>;

    /// Waits until it is a good time for a batch. Right away by default.
    async fn ready(&mut self) {}
}
```

The engine does the rest. Items are part of the checkpoint, and are written after its Kafka commit. Their redo
keys stay in the task database when the rest of the checkpoint is applied. Recovery drops the items of
uncommitted checkpoints. The engine asks for the position when it starts and after a missed comparison, error or
timeout. It deletes only the items covered by the reported position or a successful write. Processing does not
wait for sink requests. A batch can cover several whole committed checkpoints, and a checkpoint without items
needs no write. The number `to` is the epoch of the last checkpoint with items in that batch. The position
starts at zero even if there were already checkpoints before this sink was added. If the destination is ahead of
the task when it starts, it stops with an error, because new items would count as written: the state was reset,
but not the destination. (If the destination is away at the same time, this can go unnoticed.) Stopping a task
does not wait for the sink to catch up. The next owner delivers what is still waiting. The progress at the
destination must belong to this same application, task and named sink. A Postgres binding checks that its
application, destination name and write mode match the topology at start-up.
Checked by `state.rs::outbox_survives_apply_and_discards_uncommitted_checkpoints`,
`sink.rs::a_sink_that_is_ahead_is_an_error`, `sim.rs::output_is_correct_after_any_faults`, and
`sim.rs::writing_before_kafka_commits_is_found`.

The name in `to_sink` is unique in the topology and part of the saved data. Do not reuse it for another
destination or change the item format while old items can still be waiting. Start-up refuses to run a task with
items for a missing sink. Adding sinks to an existing application does not send its older data. Do not run older
binaries that do not support this protocol alongside a version that uses it.

The sink has to promise three things: a write happens completely or not at all, only if the number is `from`,
and `position` sees it from then on. Then every item arrives once and in order, whatever crashes, and however
many old owners still try. Proven by `Sink.lean::exactly_once`, `Sink.lean::way_forward`.
`Sink.lean::careless_writes_twice` shows why the number has to be compared.

*Why no two-phase commit:* there, the other system has to keep something prepared until it hears the decision.
If that never comes, it holds locks, or gives up and data is lost. Here the decision has been made before the
system hears of it, and what is prepared is in our own state. So one step is enough, and most systems can do it.

**O-39** (done) **A new owner sends what it finds only if the database is still its own.** Before it sends
output of its predecessors, it writes something and waits until that is durable. This has to be after it has
asked Kafka which checkpoint is the last one. Then nobody else can have had the database in between, and what is
in it is what was committed. Proven by `Outbox.lean::sends_what_is_committed`.
Checked by `state.rs::an_owner_that_was_away_does_not_send_what_has_failed` and
`sim.rs::output_is_correct_after_any_faults`.

*Why it is a rule:* an owner can open the database and then take long to reach Kafka. Meanwhile another one
takes over and commits a checkpoint. The first one now gets to know its number, but what it has under that
number can be an attempt that has failed. Its state does no harm, because it cannot commit any more (C-6).
Another system does not know that. It would get the wrong rows, and the right ones would count as written. The
simulation has found this. `Outbox.lean::unchecked_sends_what_has_failed` is the same as a proof.

*What it costs:* one write when a task starts, and only if there is output that waits.

**O-27** (building) **Sinks always write batches.** There is no function for a single item. A batch is what has
piled up, subject to the sink's byte limit and O-32, and never waits for more.

- An exactly-once sink gets whole checkpoints, one or several. For a table, only the newest value of each key is
  left. Checked by `sink.rs::whole_checkpoints_and_latest_table_values`.
- For the others, a batch has **at most one item of each key**. So they can all be written at the same time,
  some may fail, and the order within a key is still right. Items that fail are tried again, and the next batch
  waits for them. Checked by `sink.rs::a_loose_sink_gets_each_key_once_in_a_batch`.
- If an exactly-once sink refuses an item, such as a row that breaks a constraint, the batch is tried again and
  again, and the task stops reading when too much is waiting (O-23). To hold up only the key instead is shelved
  (B-1).

**O-31** (done) **When to write.** `ready` is for systems where each write is expensive, such as Iceberg. It is
only called when there is something to write, and the batch takes what is there when it returns, up to its
limits. It is a hint: if half of what may wait (O-23) is there, the engine writes without waiting for it.
`timeout` says how long `open`, `position` and initially `write` may take, 10 s by default. After a write
timeout the engine drops the call and asks for the position.
Checked by `sink.rs::a_sink_cannot_wait_forever`.

**O-32** (done) The writer finds a batch size that gets through and does not stay at a small size when it could
write more. It never splits a checkpoint or changes the byte limit.

- A timeout halves the number of checkpoints in the attempted batch, rounded down, for the next cap. If there
  was only one, the cap is one and its time limit doubles. The log shows the next limits.
- An applied write that takes less than half its current time limit doubles the cap. If it also took less than
  half the configured limit, the writer goes back to the configured limit.
- A slower applied write doubles the time limit if the batch was held back by the checkpoint cap. An error or
  stale reply does not change the limits.

The time limit grows at most to ten minutes, unless the sink already set a larger limit. The writer still
retries and logs every timeout at the maximum. `open` and `position` keep their configured limit.
Checked by `sink.rs::times_out_then_drains_whole_checkpoints`, `sink.rs::one_slow_checkpoint_gets_more_time`,
`sink.rs::batches_grow_again_when_the_sink_recovers` and `sink.rs::high_fixed_cost_does_not_keep_batches_small`.

**O-29** (done) **Storage for sinks.** A sink that has to remember something, such as where its rows are, gets a
small storage for each task, with keys and values. Changes that are written together are saved together, in the
order in which they were written, and `flush` waits until they are durable. It is in the database of the task,
so it moves along with it, and only the newest owner can write (V-A4).

It is not part of the checkpoints, because it is about the other system and not about the input. Which of its
changes count is for the sink to find out, for example with the number that it finds there. O-11 shows how.
Checked by `state.rs::the_storage_of_a_sink_belongs_to_the_newest_owner`.

**O-24** (done) Everything else is an `AtLeastOnceSink`, with one function:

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

The ID is made of the application, the sink, the task, the checkpoint and the number of the item in it, and the
version of the last two. How far it got is saved in the state of the task (O-29), after everything before that
has arrived. What has failed is tried again after 100 ms, and then after twice as long each time, up to 10 s,
for as long as it takes.

Proven by `LooseSink.lean::at_least_once`, `LooseSink.lean::same_id_same_item`,
`LooseSink.lean::last_value_wins`.
Checked by `sink.rs::a_loose_sink_gets_each_key_once_in_a_batch`,
`sinks.rs::a_loose_sink_has_a_topic_in_front_of_it`, `sim.rs::output_is_correct_after_any_faults`.

**O-25** (done) `to(..)` takes topics. `to_sink(name, sink)` takes exactly-once sinks with the key and value
types of the stream or table. For the others there is `to_at_least_once(name, sink)` (O-24). So nobody leaves
exactly-once without writing it down, and the compiler checks it.
Checked by `sinks.rs::driver_captures_sinks_without_connections`.

**O-26** (done) `testing::check_sink(sink)` tries a sink against the real system: the same write twice, answers
that get lost, old owners, several at once, and cancellation in the middle. It fails if one of the promises is
broken. Checked by `postgres.rs::append_upsert_and_progress_are_atomic`.

## Columns

**O-34** (done) **A sink decides which types it accepts.** `Row<D>` says that a value can be written as columns
to a destination `D`, and `Accepts<T>` says that a destination has a column type for `T`. The derive makes a
struct a row for every destination that accepts all of its fields. A connector implements `Accepts` for its own
type and requires `Row` for the values, so what it cannot store does not compile. The core knows only the two
traits.

```rust
#[derive(Json, Row, Serialize, Deserialize)]
struct Total {
    amount_cents: i64,
    #[row(as = "i64")]          // converted with TryFrom, Postgres has no u64
    orders: u64,
    #[row(name = "comment")]    // another name for the column
    note: Option<String>,
    #[row(json)]                // anything that is Serialize
    items: Vec<Item>,
    #[row(skip)]                // no column
    internal: u32,
}
```

Strings, numbers, `bool` and bytes are rows with one column. A struct with one field without a name, such as
`CustomerId(String)`, is like its field. The derive also works for generated protobuf types, with
`type_attribute` and `field_attribute` of `prost_build`.
Checked by `row.rs::each_field_is_a_column` and `row.rs::a_single_value_has_no_name`.

*Why not one derive for each system:* then each value would name its destinations. *Why not a fixed list of
types for all:* it would only have what every system knows, so no enums of Postgres.

## Postgres

**O-28** (done) The Postgres sink writes keys and values as columns. It accepts every type that is `ToSql`, the
trait of `tokio-postgres`: numbers, text, bytes, and with its features dates, UUIDs, decimals and more. A type
of your own can implement it, for example an enum with `#[derive(ToSql)]`.

The columns are those of the key, then those of the value, and `event_time timestamptz` with the time of the
record. If the value has a column with that name, it is used instead. A key without named fields is in the
column `key` or the one given with `.key(..)`, and the same goes for `.value(..)`. `.row(|value| ..)` makes the
row from the value, for a table that looks different. The columns of the key always come from the key: a
deletion has nothing else, and otherwise two keys could write the same row. So a key cannot leave out a field.

A value that Postgres refuses, such as text with a zero byte, or that does not fit with `as`, stops the sink
like any other refused item (O-27).
Checked by `columns.rs::a_new_table_has_a_column_for_each_field`,
`columns.rs::names_and_types_that_cannot_work_are_refused` and the compile-fail example in `lib.rs`.

*Not supported:* columns with lists or composite types, because a batch is one array for each column and
Postgres cannot take arrays of arrays apart. Use `#[row(json)]`.

**O-35** (done) **A table that is missing is created, and one that exists is never changed.** When the
destination is opened, before anything is processed, the sink checks the table and refuses with a reason if it
does not fit:

- A column is missing. The error has the `ALTER TABLE` statements to add it.
- The type of a column does not fit that of the field.
- A column needs a value, but the row has none, or the database makes its values itself.
- For one row per key: the primary key or a unique index is not exactly the key, or two different keys can be
  equal in their column, as with `citext`, `char(n)` or a collation that ignores case. A `varchar(n)` is
  allowed, but Postgres cuts off spaces at the end of text that is too long.

Other columns, indexes and defaults are fine, and an update leaves other columns as they are. New columns may be
NULL, so that they can be added later. `.column_type(name, sql)` says which type a new column gets, if there is
no usual one. A change of the table while the application runs is only noticed when a write fails.
Checked by `columns.rs::a_table_of_the_user_is_checked_and_never_changed`.

*Why not change it:* `ALTER TABLE` locks the table, and most teams have their own way to do migrations.

**O-40** (done) Connections to Postgres are encrypted if the server can do it. With `sslmode=require` nothing
else is possible. The certificate is always checked, with its name, against the authorities of the operating
system or those of `Postgres::with_tls`. `sslmode=disable` never encrypts.
Checked by `tls.rs::connections_are_encrypted_and_the_server_is_checked`.

*Why stricter than `libpq`:* its `require` accepts every certificate, so also that of an attacker.

**O-36** (done) **Own SQL.** `Postgres::with(name, function)` calls the function with the transaction that also
saves the progress. So whatever it does in the database happens exactly once, for example adding to a balance or
writing to several tables. It may be called again if the transaction did not commit. So it must not do anything
outside of it, and not end it.
Checked by `columns.rs::own_sql_happens_exactly_once`.

**O-37** (done) A table removes a row for a deletion. A stream keys append rows by `(writer, checkpoint,
ordinal)`. The checkpoint is the last one in the write, and the ordinal starts at one and counts rows in that
write in task order. These three only say where a row comes from. A table of the user can do without them, but
then nothing tells the order.

The application, destination, sub-topology and partition are stored in the progress row. The writer number is
assigned when that row is first inserted, in the same transaction. Concurrent owners use the same number, and a
number is not reused even if its progress row is deleted. Only this sink may change its own columns and
progress. To reset a destination, stop its writers and remove its rows and progress together. Do not reset the
writer sequence while any append rows remain. Use a Postgres primary that makes successful commits durable, also
across failover.
Checked by `postgres.rs::append_upsert_and_progress_are_atomic`.

**O-21** (done) `to_sink` with a Postgres destination is exactly-once. The rows of a checkpoint are part of the
checkpoint (O-16). After the Kafka commit they are written in one transaction of the database, together with the
number of the checkpoint:

```sql
BEGIN;
UPDATE kstreams_progress SET checkpoint = 17
 WHERE application = 'shop' AND destination = 'totals' AND task = 'orders'
   AND partition = 3 AND checkpoint = 16;
-- no row changed: somebody else has written it already, so roll back and look
INSERT INTO totals ... ON CONFLICT (key) DO UPDATE ...;
COMMIT;
```

If a task crashes before that, the next owner finds the rows in the checkpoint and writes them. An old owner
that wakes up changes nothing, because the number has moved on.
Checked by `postgres.rs::append_upsert_and_progress_are_atomic`.

*Why not the Kafka offsets in the database:* then the database would decide what counts, and Kafka about the
state and all other outputs. Two decisions can differ after a crash. *Why no two-phase commit:* `PREPARE
TRANSACTION` is off by default, and one that is forgotten holds locks and keeps `VACUUM` from cleaning up. *Why
upserts alone are not enough:* an old owner could replace a new value with an older one.

**O-22** (building) A table writes one row per key, a stream appends. The primary key of a table has to be the
key of the stream, so that only one task writes a row. Atomic writes across separate sinks are planned. Until
then, own SQL (O-36) can write to several tables.

**O-23** (done) If the database is slow or away, processing goes on and the rows wait in the state. Several
checkpoints are then written in one transaction, for a table only the newest value of each key. The lag is
visible in the statistics. If 32 MiB of buffered, staged or committed items are waiting, the task stops
processing more input until the sink catches up. The current slice and its checkpoint can exceed this limit.
Checked by `sink.rs::a_full_outbox_pauses_only_until_the_sink_catches_up` and
`sink.rs::whole_checkpoints_and_latest_table_values`.
