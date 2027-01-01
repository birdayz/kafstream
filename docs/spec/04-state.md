# 04 State

## Where it is

**S-1** (done) Each task has a SlateDB of its own in object storage, under
`<state>/<application>/state/<sub-topology>/<partition>/`. An instance needs no disk.
Checked by `crash.rs::at_random`.

**S-2** (done) Functions work on typed values in memory. Before a chunk of records is processed, load the keys
known in advance, many at a time. For keys only known inside a function, wait when reading them (F-2 and F-3).
Checked by `store.rs::loads_each_key_once_and_tracks_changes`.

**S-3** (done) A task keeps as many live entries in memory as there is room for ([19](19-elasticity.md)).
Only entries that agree with the database can be dropped. To make room, drop the least recently used entries
first (E-4). Free slots in a drained prefix even when there is room (E-15).
Checked by `store.rs::drops_only_what_the_database_has`, `Task.lean::evicted_entries_come_back`.

**S-4** (done) When a task starts, it loads its state with a scan, as far as there is room (E-5). Other entries
are loaded when they are needed.
No test: only seen in benchmarks.

*Why:* an aggregation needs the old value of each key. Reading them one by one takes a read from S3 and 100 to
300 us of CPU each. For 17M keys and random access, the scan was five times faster. For few active keys it is
slower.

**S-5** (done) **A task starts to process while the scan is still running.** Keys that are needed before the
scan got to them are loaded one by one. For that, there is a budget: 256 keys, and one more for every 2,048
entries that the scan has read. If that is used up, the task waits for the scan. A single key costs about half a
millisecond of CPU, as much as 200 entries of the scan. With 80,000 of them, random keys took twice as long in
total.

What the scan brings can be older than what is in memory. So it only adds what is not there, and nothing leaves
the memory until it is done. When it has read everything, a key that is not in memory does not exist. Proven by
`Preload.lean::always_right`, `Preload.lean::complete_at_the_end`.
Checked by `sim.rs::old_state_that_replaces_new_is_found`, `sim.rs::output_is_correct_after_any_faults`.

*Why nothing may leave:* `Preload.lean::dropped_entries_come_back_old`.

**S-24** (done) **A clock that is wrong does not stop anybody else.** SlateDB refuses whatever seems to be older
than what it has. So the clock of a database starts at the time of its last write or newest file, if the clock
of the instance is behind that. From then on it runs on. It is only for the database: the time of the task (T-2)
and that of the records do not depend on it.
Checked by `state.rs::an_owner_whose_clock_is_behind_goes_on`, `sim.rs::output_is_correct_after_any_faults`.

*Why it is a rule:* after an instance whose clock was a minute ahead, its tasks stood still for a minute. With a
clock that was a year ahead, nobody could have opened their state for a year.

*What it does not cover:* a reader (S-12) keeps the files that it needs for 72 hours, by its own clock. If the
clock of the database is ahead of that, they can be deleted earlier, and the reader fails.

**S-25** (done) **A checkpoint never waits for itself.** SlateDB lets writes wait if too much is not in a file
yet. For that, somebody has to flush, and only checkpoints do. So whoever has to wait flushes.
Checked by `state.rs::nobody_waits_forever_for_a_flush`.

*Why:* a task with more than 128 MB of changes that were not flushed stood still forever.

**S-26** (done) **State is compressed**, with `Config::compression`. There are `none`, `lz4` and `zstd`, one
setting for the files of the databases and one for the log (C-20). The default is `zstd` for both. SlateDB
compresses each block of 4 KB on its own, so one key can still be read without the rest of the file. Each file
says how it was written. So the setting can change at any time, instances can have different ones, and readers
from outside do not need to know. Files that were written before are changed when they are merged.
Checked by `state.rs::compression_can_change_at_any_time`, `sim.rs::output_is_correct_after_any_faults`.

*What it brings:* 30 million orders of 1 million customers, as fast as possible, on 16 tasks. CPU is in
instructions, because the time depends on what else the machine does.

| Files, log | Written | CPU | Checkpoint, p50 |
|---|---|---|---|
| `none`, `none` | 419 MiB | 100% | 385 ms |
| `lz4`, `lz4` | 229 MiB | 105% | 328 ms |
| `zstd`, `lz4` | 211 MiB | 104% | 320 ms |
| `zstd`, `zstd` | 155 MiB | 106% | 287 ms |

The speed was the same for all of them. The state of these customers was 2.5 times smaller with `zstd`, and 2
times with `lz4`. It depends on the data.

**S-13** (done) SlateDB has write buffers for each database, so memory grows with the number of tasks. So that
they do not add up, a file has less than 16 MB if there is little memory for each task (E-6).
No test: only seen in measurements.

**S-19** (planned) If the state of a key is not in memory, and the aggregation can be merged (A-28), the change
is written without reading the old state: "+120" instead of a new total. The parts are merged when somebody
reads the key, and in compactions. With `changes()` the old state is always read, because each new value is
sent.

A change is applied once: together with it, in one atomic write, the database notes the checkpoint it belongs
to. Writing a total twice does no harm, adding twice does.

**S-20** (planned) `#[derive(Fixed)]` stores a struct of numbers with its fields one after the other, in 2 ns
instead of 23 for protobuf and 61 for JSON. Fields cannot be added later. For state that is read and written a
lot, with keys that rarely repeat.

**S-21** (done) `Map<K, V>` is state with many entries per key, each of them read and written alone: `get`,
`put`, `remove`, and `range` in the order of its keys. `range` and `drain` load what is needed, piece by piece
(F-3). The database key is that of the record, then that of the entry. So the entries of a key are next to each
other, and there can be more of them than fit in memory. A `State` is read and written as a whole and has to
stay small.
Checked by `processors.rs::ranges_of_a_map`, `store.rs::is_like_a_map_that_is_always_in_memory`.

## Changes between versions

Stores are found by name, so everything without a name can change freely. During an update, instances of the old
and the new version run at the same time, and tasks move between them.

**S-6** (done) A store keeps its data when other stores of the application are added, removed or reordered.
Checked by `registry.rs::stores_keep_their_ids`.

**S-7** (done) If a version without a store **processes** records of a task, the store has a gap. It is then
never used again. If the version ends before its first checkpoint, nothing has happened, and the store goes on.
Proven by `Stores.lean::complete_since_added`, `Stores.lean::starts_empty`, `Stores.lean::nothing_lost`.
Checked by `registry.rs::a_version_without_a_checkpoint_does_no_harm`,
`state.rs::stores_survive_any_order_of_versions`.

**S-18** (done) What happens when a store with a gap comes back depends on what it was before:

- It had **all** records of the task. Then the task does not start, and the error says which checkpoints are
  missing and suggests a new name. Otherwise totals that were right would silently start again from zero, for
  example after an update that removed the store is taken back.
- It was added later, and never had all records. Then it starts again with an empty state and a warning, as in
  S-14. This happens during a rolling update that adds a store, when tasks move back and forth.

Checked by `registry.rs::a_complete_store_that_missed_records_is_an_error`,
`registry.rs::a_late_store_that_missed_records_starts_again`, `state.rs::stores_survive_any_order_of_versions`.

*Until S-9 is built:* then both cases become a backfill.

**S-17** (done) No store ever sees data of another one, whatever versions have run in whatever order. Proven by
`Stores.lean::own_data`.
Checked by `registry.rs::ids_run_out_without_being_used_twice`,
`state.rs::stores_survive_any_order_of_versions`.

*How:* the database of a task has a list of its stores. For each it has an ID that is never used again, the
checkpoint at which the store was added, and the one at which it was left, if the last version did not have it.
The owner of the task updates the list when it starts.

*Why not one list for the application:* two instances that start at the same time could both assign the same ID,
and two versions could use different ones for the same store. `Stores.lean::global_ids_mix_up_stores` shows it.
Only the database of a task has exactly one writer.

**S-8** (done) If the key type of a store changes, or the format of its values (protobuf, JSON, number, ..), the
task does not start. The error suggests a new name. Changes within a format are up to the user: protobuf and
JSON both have rules for compatible changes.
Checked by `registry.rs::other_types_are_rejected`.

**S-15** (done) Topics that were read by different tasks cannot be merged into one task later, nor split again.
The application then does not start, also while an old version is still running, and says that this needs a new
application ID. Adding a topic that was never read is fine, as long as the name of the sub-topology stays (M-1).
Checked by `layout.rs::tasks_cannot_be_merged_or_split`, `layout.rs::one_of_two_versions_wins`,
`task.rs::offsets_of_others_are_not_used`.

*Why:* the two tasks have different checkpoints and transactional IDs. The new task could neither find out which
checkpoint counts, nor keep the old one from committing.

**S-22** (done) The stores of a processor are called like the state and the field, such as `cart.items`, unless
`#[store(name = "..")]` says otherwise. If the same state is used twice in a task, the application does not
start and asks for a name, which `process_as` gives it.
Checked by `processors.rs::the_same_state_twice_needs_a_name`.

**S-23** (done) A field that gets another name must not lose its data. If a store is new, and one with the same
types is not in the code any more, the task does not start. The error names both, and shows how to say what is
meant: `#[store(name = "old")]` for the same store, `#[store(new)]` for another one.
Checked by `registry.rs::a_new_name_is_noticed`.

**S-16** (planned) The data of stores that are gone is deleted.

**S-9** (planned) **Backfill.** A new store in a sub-topology that has already processed records first reads its
topic from the start, as far as the topic goes back. The other stores go on meanwhile. When it has caught up
with the task, it becomes a normal store.

During the backfill, nothing is sent. At its end, `to(..)` writes the current value of every key once, as if all
of them had changed. `changes()` and `process` start to send with the first new record.

*Why:* people expect the numbers of a new table to be complete. In Kafka Streams they silently begin with the
deployment. Results of the past are not sent one by one, because whoever reads the topic would take them for new
events.

**S-14** (done) Until S-9 is built, a new store only sees records from now on, and a warning says so.
No test: it is only a warning.

## Reading from outside

**S-10** (done) Anybody can read the state of a running application from object storage, without asking it. They
see the state of the last commit, if they may ask Kafka (C-19). Without Kafka, it is as of when it was last
written to files, which is a minute ago at most while there is input.
Checked by `state.rs::readers_see_committed_state_only`, `Wal.lean::tables_are_committed`, `Wal.lean::reader`.

**S-11** (done) The application saves what is needed to understand its state: key and value types, and protobuf
descriptors if `Topology::descriptors` has them.
No test: used with the command line by hand.

**S-12** (planned) `StateReader::open(state, application)` reads state from Rust with the same `Store<K, V>` as
the topology: `get`, `scan` and `scan_prefix`.
