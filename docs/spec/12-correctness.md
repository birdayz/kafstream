# 12 Correctness

Nothing trumps correctness. A wrong number that looks right is worse than no number, and in a stream processor
nobody notices it. So we do not rely on being careful:

| | What it shows | What it cannot show |
|---|---|---|
| **Proof** (Lean) | The design is right, for any number of tasks, crashes and records | Whether the code follows it |
| **Simulation** (DST) | The code does the right thing, in as many histories as we can afford, with all kinds of faults | Anything about histories that did not come up |
| **Real systems** | What we assume about Kafka, S3 and catalogs is true | Rare cases |

Together they also give freedom: whoever changes the engine completely knows within minutes whether it is still
right.

## Proofs

**V-1** (done) The order is: rule, model and proof, test, code. A state machine without a proof is not merged.
No test: this is how we work, see `AGENTS.md`.

**V-2** (planned) Every state machine in the table below has a model in `proofs/`, and proofs of what it
guarantees: in every state that can be reached, for any number of everything. `Check.lean` fails if a proof is
incomplete.

**V-3** (planned) If a design depends on an order or a condition, the model also shows what goes wrong without
it. This keeps people from "simplifying" it, and shows that the model can fail at all.

**V-4** (planned) There are no dead ends: from every state that can be reached, the work can be completed.

**V-5** (planned) What proofs assume about other systems is listed below, and tested against the real ones. The
first of these tests is `crates/kafstream/tests/assumptions.rs`, for V-A5.

*Why Lean and not TLA+:* TLC tries all histories of a small case, with two tasks and three records. Lean proves
it for all cases, and the data is part of it: that a total is right, not only that a step has happened. One tool
for all means the proofs build on each other. What TLA+ is good at, finding a mistake in a new idea within
minutes, is what the simulation does with the real code. A sketch in TLA+ is welcome, but does not replace the
proof.

### State machines

| State machine | Rules | What is proven | Proof |
|---|---|---|---|
| Checkpoint and takeover | C-1 to C-7 | Exactly once; no state is lost; readers see committed state; no dead ends | done |
| At least once | L-1 to L-5 | No loss, replay in order for repeatable results, one owner at a time even with bounded delays | done |
| Topology | M-4 to M-8 | Nothing is lost or duplicated between tasks; the result does not depend on timing | done |
| Aggregation | A-18, A-19 | Totals are right, in the state and in the topic, for both ways to send | done |
| Borrowed Protobuf input | A-8 | Owned and borrowed projections agree. Queuing at any split preserves the result and callback trace | `Protobuf.lean` |
| Cache of the state | S-3, E-15 | Dropping entries preserves reads. Reclaiming applied deletions also preserves completeness | done |
| Draining in portions | F-3, T-16 | No live entry is skipped when a drain resumes after a write or an eviction | done |
| Time of written topics | T-4 | Nobody makes others late; time moves on | done |
| Time of quiet topics | T-3 | Silence makes nothing late | done |
| Time of a task | T-1 to T-5 | The minimum is safe, committed time never goes back, and quiet chains can advance | done |
| Ticks | T-14, T-16, T-17 | Each committed crossing has one tick per due processor, with time, state and output committed together, even across retries and takeover. A round without input calls each due or unfinished step once | done |
| Turns under memory pressure | E-7 | Small batches share a turn. A finite amount of work gets done even if the memory stays full | done |
| Waiting on a join miss | J-14 to J-16 | A miss takes the first subsequent value. Matches stay in order, even at takeover | `WaitOnMiss.lean` |
| Join of streams | J-9 to J-11 | Every pair once, none is lost by forgetting; a record without a partner is sent once, and only when none can come | done |
| Tasks with several sources | M-11, `merge` | Exactly once with several positions, in whatever order the task reads them; no source has to wait | done |
| Order of several sources | M-7, T-6 | The order of the timestamps, and no source waits forever for another | done |
| Aborted transactions | K-2 | Exactly the committed records are returned | done |
| Stores between versions | S-6, S-7, S-17 | No store sees data of another one; a store has all records since it was added; a version that does nothing destroys nothing | done |
| Windows | W-3, W-5 to W-10, W-15 | Each window has the records that are not too late; `closed()` sends once; nothing is deleted before its time; it does not matter when the work is done; steps behind `closed()` never get a result too late; the order of records does not change sessions | done |
| Scheduler | H-2, H-4, H-5 | One place in the line per task, no wake lost, finitely many turns ahead of a ready task | done |
| Functions at the same time | F-6 | The same result as one record after the other, however they take turns; no dead ends | done |
| Own aggregations | A-28 to A-30, A-32 | For everything that follows A-29: the result does not depend on where it was split | done, without A-32 |
| Changes without the old state | S-19 | Each change counts once, whatever crashes | missing |
| Sending less often | A-31 | The newest value of each key is sent whenever it is due, and at most once | done |
| Top of a table | A-33 | The right entries, once all tasks have caught up | missing |
| Dropping repeated records | A-34 | The first one stays, others within the time go, whenever old ones are forgotten | done |
| Alarms | T-8 to T-11 | Each rings once and in order | shelved |
| Table joins | J-7, J-8 | The result is the function of both sides after each checkpoint, and nothing is deleted that was not there | done |
| Iceberg | O-3 to O-8, O-11, O-12, O-17 | A common commit is as good as one for each task; the index fits to the table, whoever commits; one row per key with the newest value; changes by others are noticed | done |
| Shared state | A-43, T-14, N-14 | An entry of an index stays with its key, also when `on_tick` changes it | shelved |
| Another number of partitions | N-3 to N-9 | Each record counts once, in the order of its writer; a key never has two tasks; a cancellation changes nothing; no dead ends | done |
| Assigning tasks | R-20, R-21 | Every accepted plan covers the tasks once, on group members only. A static restart cannot reuse a plan with other settings | `Assignment.lean` |
| Who works on a task | R-16, R-18 | Instances do not lock each other out forever; the one that the group has chosen gets the task | done |
| Parking a key | B-1, B-2, B-4 | The records of a key stay in order; no key waits for another | done |
| Sinks with a number | O-16, O-21 to O-23 | Each checkpoint is in the database once and in order, whichever owners are still running | done |
| Sinks that only take items | O-24 | Every item arrives, and its ID and version are the same each time; a system that uses one of them has the right rows | done |
| Early results | O-41 to O-46 | With the markers, a reader has exactly what is committed and what is still open; without them, the last value of each key of a table is right after every commit | done |
| Early through `repartition` | O-49 to O-52 | No checkpoint has input that is aborted later; nobody goes back further than to its own last checkpoint; no dead ends | missing |
| Owners that were away | C-13, O-39 | An owner that works has for each checkpoint what was committed with it, also if it was away while others took over | done |
| Write-ahead log | C-8 to C-10, C-14, C-17, C-19 | As C-1 to C-7; nothing is deleted or forgotten that somebody needs; readers see what is committed | done |
| Preload while processing | S-5 | No old value overwrites a new one | missing |
| Backfill | S-9 | The store ends up as if it had always been there | missing |
| Producer retries | K-8 | No record twice, none out of order, none in the next transaction; no dead ends | Excludes renumbered nontransactional retries after ambiguous appends or lost replies (K-26) |
| Broker version reply | D-19 | Invalid software fields in v3 and later give no features; v3 omits support ranges starting at zero but retains finalized levels | `KafkaVersions.lean` |
| Consumer startup | K-24 | Projecting the initial cache onto subscribed topics preserves each matching topic ID. | `ConsumerGroup.lean` |
| Batch and record Produce | K-25 | Zstd requires v7 or later, V1 stops at v11, V2 requires implicit enrollment, and v13 requires unambiguous topic IDs. | `KafkaVersions.lean` |
| Transaction completion | K-25 | EndTxn preserves the transaction protocol on every connection. | `KafkaVersions.lean` |
| Batch offset enrollment | K-25 | A selected offset commit version enrolls the group or follows separate enrollment. | `KafkaVersions.lean` |
| Batch producer initialization | K-25 | Choose the greatest common stable InitProducerId version or reject a disjoint range. | `KafkaVersions.lean` |
| Transactional offsets | K-25 | Before v3 all membership fields must be absent. Only a complete ID mapping enables v6. Waiting for metadata cannot move offsets to another transaction. | `KafkaVersions.lean` |
| Admin partition retry budget | K-25 | Admission allows the initial request and at most N retries per scope, leaving other scopes unchanged. | `KafkaVersions.lean` |
| Admin ListOffsets retries | K-25 | A retriable partition reply retains its broker unless the code is 5 or 6. | `KafkaVersions.lean` |
| Admin ListOffsets results | K-25 | Preserve offset and timestamp; only v4+ can return a leader epoch, with −1 absent. | `KafkaVersions.lean` |
| ListOffsets | K-25 | Every timestamp in the request and its isolation level fit the negotiated version. | `KafkaVersions.lean` |
| Log directory volume sizes | K-25 | From v4, only −1 denotes an absent byte count. | `KafkaVersions.lean` |
| Admin broker departure | K-25 | Missing addresses return resolved routes to lookup but never redirect a fixed target. | `KafkaVersions.lean` |
| Admin log directories | K-25 | Cordon status is visible exactly when set and v5 is common. | `KafkaVersions.lean` |
| AlterPartitionReassignments | K-25 | With no explicit errors, a success requires matching returned and sent partition counts. | `KafkaVersions.lean` |
| Topic mutation quota | K-25 | For a representable difference, timeout reports the unelapsed part of the latest throttle, zero once elapsed. | `KafkaVersions.lean` |
| Broker and controller unregistration | K-25 | The first non-timeout within the response budget is final, even on the last allowed attempt; exhausting it with timeouts yields no final response. | `KafkaVersions.lean` |
| Admin feature queries | K-25 | Choose the newest common version through v5 and preserve an explicit broker across retries. Before v3 no features are visible. | `KafkaVersions.lean` |
| Connection setup | K-14 | A refusal never makes a connection ready. Only UnsupportedVersion above v0 retries, within v0–5. A probe retry can proceed while ordinary writes wait for both throttle deadlines. | `KafkaVersions.lean` |
| Producer write deadlines | K-28 | No write at or after the batch deadline or after sealing; sealing requires all acknowledgements | `Resend.lean` |
| Application call history | K-26 | A single return removes its call ID and preserves other open waits. Process death is separate. | `SimWait.lean` |
| Producer shutdown | K-26 | The retry loop wakes at its deadline and stops. Final ends follow sender shutdown or host death, then broker settlement. | `ProducerShutdown.lean` |
| Late requests | K-16 | What a coordinator accepts belongs to the transaction that is open | done |
| Consumer poll | K-24 | Across partitions the limit holds, and what was returned followed by what is left is exactly the visible input | `Poll.lean` |
| Classic join | K-24 | A leader finishes assignment before heartbeating; a reset waits only for an outstanding JoinGroup or SyncGroup reply | `ConsumerTimers.lean` |
| Consumer close | K-24 | Dynamic remain waits for the pending heartbeat only until close expires. A static default leave uses epoch −2. | `ConsumerTimers.lean` |
| Consumer heartbeat | K-24 | An unchanged interval runs from send, a new one from reply; joining and acknowledging bypass both timers but never a pending heartbeat | `ConsumerTimers.lean` |
| Consumer commit ordering | K-24 | The last async completion gates the sync result without supplying its error or extending its deadline. | `OffsetLookup.lean` |
| Shared OffsetFetch | K-24 | Only the same partition set shares an attempt. A retry leaves the duplicate to its deadline. | `OffsetLookup.lean` |
| Consumer offset retries | K-24 | A broker timeout invalidates the coordinator on commit but not on fetch. Partition errors count once per failed request. | `OffsetLookup.lean` |
| Consumer group timers | K-24 | An overdue interval survives an in-flight commit, and losing the coordinator does not bypass the lookup backoff | `ConsumerTimers.lean` |
| Consumer group reconciliation | D-31 to D-33 | A partition being revoked or parked stays reserved; a stale heartbeat cannot commit offsets; a protocol change preserves offsets | partition-level model |
| Encoding of keys | A-6 | Different keys have different encodings, in the same order | done |
| Look for forgotten partitions | K-27 | At most one rejoin of its own per join without a member ID; nothing from an earlier generation is used; a claimed partition is left alone | done |

For A-8, `Protobuf.lean` assumes that eager and owned readers agree on logical fields and on
which payloads fail. Callbacks depend only on those fields. For any list of inspections and filters
followed by a projection, `borrowedProjection` compares both readers. `resumePreserves` splits
that list anywhere: retaining the same unframed bytes and resuming only the remaining callbacks
preserves both output and call order. `badInput` gives a decode error before any call, not a filtered
record or a delete. `lostPayload` shows how stripping a second prefix can change the output.
The model does not check generated decoders, Rust lifetimes or when buffers are freed.

### Assumptions

| | About | Assumption |
|---|---|---|
| V-A1 | Kafka | Output, offsets and metadata of a transaction are committed together, and only for the newest producer of a transactional ID |
| V-A2 | Kafka | If committed offsets are visible, the end of each partition, asked for afterwards, is behind all records of that transaction |
| V-A3 | Kafka | The answer "nothing new" covers everything that was acknowledged before the question was sent |
| V-A4 | SlateDB | Only the newest writer makes anything durable, and writes become durable in their order |
| V-A5 | Object storage | What was written can be read right away. "Create if it does not exist" has one winner. So has "replace if the content is still the same"; whether it was something else in between cannot be told |
| V-A6 | Iceberg catalog | A commit for a certain version of a table happens completely or not at all, and only for that version |
| V-A7 | Exactly-once sink | A write changes rows and progress together only if the expected progress matches; a later position request sees a committed write. Checked for Postgres by `postgres.rs::append_upsert_and_progress_are_atomic`. |
| V-A9 | Kafka | A fetch lists the aborted transactions that overlap with what it returns, with their first offset, and none that ended before. Checked by `conformance.rs::transactions`. |
| V-A10 | Kafka | A partition takes only the next batch of a producer, recognizes its last 5, and keeps what it has acknowledged when the leader moves. Checked by `conformance.rs::batches_that_come_again_are_recognized`, and with leaders that move by `dev/rolling.sh`. |
| V-A8 | Kafka | An OffsetFetch without require_stable returns only committed offsets and metadata, not those of a pending transaction. Checked by `conformance.rs::pending_offsets_are_not_visible`. |
| V-A11 | At least once | Bounds on elapsed time and on late appends, including buffers and pauses (L-4). Deployment assumption, not a guarantee of either broker. |
| V-A12 | Kafka | The coordinator rejects an incompatible group protocol before replacing a static member, even the only member. Checked by `parity_groups.rs::legacy_static_replacement_and_group_delete`. |
| V-A13 | Kafka | DescribeGroups of a Stable classic group returns each member's assignment and the metadata of its last join, which a static replacement replaces (K-27). Checked by `consumer_java.rs::a_restart_in_a_handoff_strands_nothing`. |
| V-A14 | Kafka | Topics accept the timestamps the application writes and retain records until all required readers have caught up, including across outages. This depends on topic configuration, not the transaction (C-2, J-15). |

## Deterministic simulation

The whole system runs in one process and on one thread: several instances of an application, a Kafka cluster,
object storage and a catalog. Time is simulated, so an hour takes seconds. Every decision that chance makes
comes from one seed: which task runs next, how long a request takes, what fails. **The same seed gives the same
run, step by step.** A bug that comes up once in a million runs can be repeated as often as needed.

### Architecture

**V-10** (done) Code gets everything that is not a pure function through a **world**: time, randomness, tasks
and threads, connections and object storage. In production, that is the operating system. `clippy` rejects code
that takes a shortcut, such as `Instant::now`, `thread::spawn`, or hash maps with a random order.
No test: `clippy.toml` in both crates, and the lint `iter_over_hash_type`.

**V-11** (done) This costs nothing that can be measured in production. The world is asked per chunk of records,
never per record.
No test: 8M records took the same number of instructions before and after.

**V-12** (done) As much as possible is the real code: our tasks, our Kafka client with the real protocol on
simulated connections, and SlateDB. Only what is on the other side of a connection is simulated.
Checked by `sim.rs::output_is_correct_after_any_faults`.

**V-13** (done) The simulated Kafka passes the same test suite as Redpanda and Apache Kafka. So it behaves like
them where it matters, and V-A1 to V-A3 and V-A12 are tested on the real ones. The same goes for object storage (V-A5),
and for the catalog (V-28).
Checked by `conformance.rs::simulated_kafka`, `conformance.rs::redpanda`, `conformance.rs::apache_kafka`.

*Why our own simulated Kafka:* there is none that can do transactions, groups and faults inside of a simulation.
It only needs what our client uses.

### Faults

**V-14** (building) All of these happen, alone and together:

- Instances crash at any point where they wait, hang for any time and continue, start again, and are joined by
  others.
- Requests are slow, get lost, or **succeed although the answer gets lost**. Connections break. Parts of the
  network cannot reach each other.
- Brokers elect new leaders, and coordinators move. Transactions time out.
- Object storage fails, throttles, and is slow for single requests.
- Clocks of instances differ, and jump.
- Input is late, out of order, malformed, without keys, or from the future.

Exactly-once sink requests can be slow, fail before a write, or lose the answer after a write.

Not there yet: records without a key.

### What is checked

**V-15** (building) The committed output, the state and all tables are what a simple reference computes from the
same input: one loop, no tasks, no crashes. Time, lateness and closing of windows are checked against the time
that the tasks have committed. For ticks, keep the advances and input keys between snapshots in the simulation.
Replay only those whose transaction the coordinator commits. A checkpoint’s final time alone cannot distinguish
one jump from several. Compare the output, including keys, times and order, when all markers are visible. For
windows, the application writes down the task time of each change and result, in one topic, so in order. Which
records are late follows from that. Then every record has to be in its windows or in the dead letters, exactly
once, and each result has to be what was in the window at its time. The results of joins say which values they
were made of. Those have to be in the topics, in that order. For a join that waits on misses, use the
recorded order of lookups and insertions across topics. Check each key's insertions against all its
non-deleting table inputs, including duplicates, in order. Check lookups at the same position in
that key's history. A lookup must see the current value. Deletions leave no trace, so a miss can
advance that position past a deletion, but never past an insertion.
Checked by `joins.rs::the_trace_must_include_every_insertion_in_order`.

**V-16** (planned) Invariants are checked during the run, not only at the end: whatever a reader sees at any
moment is a state that was committed.

**V-17** (done) When the faults end, everything is processed within a bounded simulated time. So nothing hangs.
Checked by `sim.rs::output_is_correct_after_any_faults`.

**V-18** (planned) Tasks record the steps of their protocols, with the names of the Lean model. A checker that
is compiled from the model accepts every recorded run, or shows the first step that the model does not allow.
This connects the proofs to the code.

**V-19** (building) Topologies, data and settings are random too, within what is supported. So combinations come
up that nobody has thought of, such as a session window behind a join with a cache of three entries. Runs of whole
applications use sticky, weighted and custom task assignors (R-1, R-20, R-21), both Kafka transaction protocols,
V1 and V2, and both delivery guarantees. With at least
once, a count after the generated transformations goes to an ordinary stream and table, with a producer ID but
no transaction markers (L-1). The stream can repeat but must not skip a change. Both final values must match
the reference (L-2, L-3). Dead letters and results with other keys can repeat too. Check the other branches,
including ticks and external sinks, against confirmed results as before. The random at-least-once runs do not
yet include joins, windows, schema changes or repartitioning: what is late and which records come again
downstream can differ on replay. Random topology generation does not include view streams. A
dedicated simulation checks borrowed fields across a cold map lookup after restart
(`functions.rs::borrowed_input_survives_cold_reads`).

**V-20** (done) Tests of the tests: known bugs are put back in, such as a commit that forgets where changes are
(C-17), an object that is deleted although a commit names it (C-9), using the clock too late (T-3), asking for
the end too early (T-4), a checkpoint that does not wait for calls (A-52), a late record that gets into the
result of a window that was due before it (W-7), windows that are deleted before their last change was written
(W-9), steps behind `closed()` with the time of the task (W-15), a join that forgets records too early
(J-10), or an old owner renewing its lease locally (L-4). The simulation has to find each of them.
Checked by `sim.rs::a_commit_before_the_changes_is_found`, `sim.rs::reading_aborted_records_is_found`,
`sim.rs::dropping_entries_too_early_is_found`, `sim.rs::state_that_is_missing_without_a_word_is_found`,
`sim.rs::forgetting_where_changes_are_is_found`, `sim.rs::deleting_what_is_named_is_found`,
`sim.rs::advancing_by_the_own_clock_is_found`, `sim.rs::asking_for_the_end_first_is_found`,
`sim.rs::a_forgotten_idle_tick_is_found`, `sim.rs::a_checkpoint_with_open_calls_is_found`,
`sim.rs::a_late_record_in_a_result_is_found`, `sim.rs::deleting_a_window_too_early_is_found`,
`sim.rs::forgetting_the_time_of_a_gate_is_found`, `sim.rs::forgetting_partners_too_early_is_found`,
`at_least_once.rs::a_replaced_owner_cannot_renew`.

**V-21** (planned) State that older versions have written is part of the repository. The current version
continues with it. The same for a mix of versions during an update.

### Using it

**V-22** (building) `cargo test -p simulation` runs some hundred seeds, in a minute or two. `dev/simulate.sh`
runs as many as you like, with new ones each time. A failure prints the seed. Not there yet: the shortest list
of faults that still causes it.

**V-23** (done) Each seed runs twice from time to time, and both runs have to be the same, step by step.
Otherwise something bypasses the world, and that is a bug too.
Checked by `sim.rs::the_same_seed_does_the_same`.

**V-24** (planned) Users can do this as well: `kafstream::simulation` runs *their* topology with faults, and
compares it with `TestDriver`.

**V-25** (done) Reviews look at every change with the simulation in mind: could it see the change, could it
repeat it, and what happens if the process dies at each point where it waits? The lens is `.bruh/review/dst.md`,
and `bruh review` uses it on its own.
No test: `review.plan` lists it.

**V-26** (done) New code is written for the simulation: `tokio::time` instead of the clock of the operating
system, no threads of its own, no order that chance decides, and decisions apart from effects.
No test: `clippy` and reviews.

### Iceberg

**V-28** (done) Runs of the Iceberg sink use the real sink, file formats and reader. Simulated scans read
manifests without a cache: cache maintenance would wake tasks according to wall time (V-23). The catalog and
table files can be slow or fail. A commit can reach the catalog even after the caller has timed out. The catalog
suite checks V-A6 against both the memory and REST catalogs: creation can be repeated, a rejected commit has no
effect, a snapshot and properties change together, and only one of two commits for the same old snapshot can
win.
Checked by `iceberg.rs::tables_are_correct_after_any_faults`, `conformance.rs::memory_catalog`,
`conformance.rs::lakekeeper` and `tests.rs::simulated_scans_do_not_cache_manifests`.

**V-29** (done) The Iceberg oracle checks every published snapshot, not just the final one. If a table gets more
than 100 of them in a run, it only looks at the positions in all of them, and reads the rows of every tenth and
of the last. The rows for a task must match its whole decided Kafka checkpoints through the position in that
version of the table. The position can only go forward. A history is in order in each partition; a current table
has one row per key and only its newest value. The final rows must also match the reference for the generated
shape. Files can be merged by other programs and the sink's index can be lost during the run.
Checked by `iceberg.rs::tables_are_correct_after_any_faults` and `iceberg.rs::the_same_seed_does_the_same`.

**V-30** (done) Tests of the Iceberg oracle turn on one known bug at a time: forget an attempt that can still
commit, skip the comparison with the table version, save the attempt only after a commit, ignore another
program's snapshot, replace an old deletion vector instead of adding to it, and merge files using an out-of-date
deletion vector. Forgetting an attempt does not make the table wrong, because the index is built again. It is
found by another rule: as long as nobody else changes the table and the storage of the sink is not lost, the
index of the owner never has to be built again (O-11). The count that a commit compares after a merge (O-12) is
only a second line of defence: without it, nothing may be found.
Checked by `iceberg.rs::an_attempt_saved_too_late_is_found`, `iceberg.rs::ignored_changes_by_others_are_found`,
`iceberg.rs::lost_deletions_are_found`, `iceberg.rs::a_merge_with_old_deletions_is_found`,
`iceberg.rs::a_forgotten_attempt_is_found`, `iceberg.rs::a_commit_without_the_version_is_found` and
`iceberg.rs::merges_do_not_rely_on_the_count`.

### What it does not find

The simulation has one thread. Rust excludes data races in safe code, but not deadlocks between threads or
mistakes in lock-free code. So we have little of both, and the tests with real processes stay
(`crates/orders/tests/crash.rs`).

*Does it work with our dependencies?* Yes. SlateDB takes the clock and the seed from outside, and is tested like
this by its authors. In an experiment, runs with the same seed did the same 764 storage operations at the same
times, down to the file names, and 18 simulated seconds took about 0.1 s.
