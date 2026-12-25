# 04 State

## Where it is

**S-1** (done) Each task has a SlateDB of its own in object storage, under
`<state>/<application>/state/<sub-topology>/<partition>/`. An instance needs no disk.
Checked by `crash.rs::at_random`.

**S-2** (done) Functions work on typed values in memory. Before a chunk of records is processed, the state of
all its keys is loaded, many keys at a time. Functions never wait.
Checked by `store.rs::loads_each_key_once_and_tracks_changes`.

**S-3** (done) A task keeps up to `cached_entries` per store in memory. Only entries whose value is in the
database are dropped, those that were not used for the longest time first.
Checked by `store.rs::evicts_only_what_the_database_has`, `Task.lean::evicted_entries_come_back`.

**S-4** (done) When a task starts, it loads up to `preloaded_entries` per store with a scan, then starts to
process. Other entries are loaded when they are needed.
No test: only seen in benchmarks.

*Why:* an aggregation needs the old value of each key. Reading them one by one takes a read from S3 and 100 to
300 us of CPU each. For 17M keys and random access, the scan was five times faster. For few active keys it is
slower.

**S-5** (planned) A task starts to process while the scan is still running. Keys that are needed before the scan
got to them are loaded right away.

**S-13** (open) SlateDB has write buffers for each database, so memory grows with the number of tasks. How much,
and what a limit per instance would look like, is not measured yet.

## Changes between versions

Stores are found by name, so everything without a name can change freely.

**S-6** (building) A store keeps its data when other stores of the application are added, removed or reordered.

**S-7** (building) A name that was removed and comes back starts empty.

**S-8** (building) If the key type of a store changes, or the format of its values (protobuf, JSON, number, ..),
the application does not start. The error suggests a new name. Changes within a format are up to the user:
protobuf and JSON both have rules for compatible changes.

**S-9** (planned) **Backfill.** A new store in a sub-topology that has already processed records first reads its
topic from the start, as far as the topic goes back. The other stores go on meanwhile. When it has caught up
with the task, it becomes a normal store.

During the backfill, nothing is sent. At its end, `to(..)` writes the current value of every key once, as if all
of them had changed. `changes()` and `process` start to send with the first new record.

*Why:* people expect the numbers of a new table to be complete. In Kafka Streams they silently begin with the
deployment. Results of the past are not sent one by one, because whoever reads the topic would take them for new
events.

**S-14** (building) Until S-9 is built, a new store only sees records from now on, and a warning says so.

## Reading from outside

**S-10** (done) Anybody can read the state of a running application from object storage, without asking it. They
see the state of the last committed checkpoint, or of the one before.
Checked by `state.rs::readers_see_committed_state_only`, `Task.lean::reader`.

**S-11** (building) The application saves what is needed to understand its state: key and value types, and
protobuf descriptors if `Topology::descriptors` has them.

**S-12** (planned) `StateReader::open(state, application)` reads state from Rust with the same `Store<K, V>` as
the topology: `get`, `scan` and `scan_prefix`.
