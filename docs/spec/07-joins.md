# 07 Joins

**J-1** (done) Both sides of a join have the same key type, or it does not compile. They need the same number of
partitions (M-3) and the same partitioner (M-10). If the keys differ, use `repartition` first.

Checked by `table.rs`, `order.rs::a_topic_with_another_partitioner_is_refused`.

## Tables from topics

**J-2** (done) `t.table(store, topic)` reads a topic as a table: the last value of each key counts, and a record
without a value deletes the key. The topic does not have to be compacted. Results of `aggregate` and others are
tables too, and join the same way. `changes()` has no value for a deletion, `to(..)` writes a record without a
value for it.

Checked by `joins.rs::records_get_the_value_that_the_table_has_at_that_moment`,
`joins.rs::a_joined_table_is_the_function_of_both_sides`, `joins.rs::all_kinds_of_steps_can_be_joined`.

## Stream with table

```rust
orders.join(&customers, |order, customer| Invoice::new(order, customer))
orders.join(customers.wait_on_miss("pending"), |order, customer| Invoice::new(order, customer))
orders.left_join(&customers, |order, customer: Option<&Customer>| ..)
```

**J-3** (done) Each record of the stream gets the value that the table has for its key at that moment. `join`
drops records without one by default. With `wait_on_miss` it keeps them for a later match (J-14).
`left_join` passes `None`. The result has the key, time and headers of the record.

Checked by `joins.rs::records_get_the_value_that_the_table_has_at_that_moment`,
`sim.rs::output_is_correct_after_any_faults`.

**J-4** (done) A change of the table alone sends nothing unless this join has records waiting
for a match (J-14). It never revises a previous match.

Checked by `joins.rs::records_get_the_value_that_the_table_has_at_that_moment`.

**J-5** (done) "At that moment" means in the order of timestamps, as far as T-6 can keep it. If both have the
same time, the change of the table comes first. If the change arrives after a record that is newer, the record
has been joined with the old value, and that stays.

Checked by `order.rs::a_table_is_read_before_records_of_the_same_time`,
`order.rs::records_of_several_topics_are_in_the_order_of_their_times`.

**J-6** (open) Waiting for the table: `.wait(duration)` would hold back each record until the time of the task
is that much further, and join it with the version of the table at its timestamp. This makes the result
independent of the order of arrival, and costs latency and state.

## Table with table

```rust
let profile = customers.join(&addresses, |c, a| Profile::new(c, a));
```

**J-7** (done) The result is a table: for each key that both sides have, the function of both values.
`left_join` has all keys of the left side, `outer_join` those of either side. It can be joined again, also with
a table that is in it already.

Proven by `TableJoin.lean::shows_both_sides`.
Checked by `joins.rs::a_joined_table_is_the_function_of_both_sides`,
`sim.rs::output_is_correct_after_any_faults`.

**J-8** (done) If a side changes, so does the result. If a key is no longer in the result, a record without a
value is sent, but not for a key that was not in it at the last checkpoint. The result has no state of its own,
since both sides have theirs. What changed since the last checkpoint is kept in memory, and lost with it in a
crash: then the same records are processed again. The result also hears of a change if a step behind `changes()`
fails for it and the error is skipped, since the side has changed anyway.

Proven by `TableJoin.lean::shows_both_sides`.
Checked by `joins.rs::a_joined_table_is_the_function_of_both_sides`,
`groups.rs::other_tables_hear_of_a_change_even_if_a_step_fails`, `sim.rs::output_is_correct_after_any_faults`.

## Stream with stream

```rust
views
    .near(clicks, Duration::from_mins(10))
    .join("clicked", |view, click| ..)
```

**J-9** (done) Every pair with the same key whose times are at most that far apart is joined, once. The result
has the later time of both, and no headers.

*Why it has a name:* both sides are kept in stores, and the name finds them after a restart (S-14).

Proven by `Join.lean::mem_pairs`.
Checked by `joins.rs::pairs_are_what_the_rules_say`, `sim.rs::output_is_correct_after_any_faults`.

**J-10** (done) A record is late if the time of the task is more than the grace period (one minute unless
`.grace(..)` says otherwise) past its timestamp. Late records are not joined, but counted like in W-6. Others
are kept until the time is past their timestamp plus the distance plus the grace period, so no pair is lost.

*Why two limits:* a record that is accepted until it would be forgotten may have partners that are already gone.
`Join.lean::other_lateness_loses_pairs` shows it.

The database key begins with the time, in steps as long as the distance, and then the key. So the partners of a
record are in three ranges at most, and what is old is deleted in one scan, in rounds as in W-10. With another
distance than before, the task does not start, as in W-11. The grace period can change.

Proven by `Join.lean::complete`, `Join.lean::mem_pairs`.
Checked by `joins.rs::pairs_are_what_the_rules_say`, `sim.rs::output_is_correct_after_any_faults`,
`sim.rs::forgetting_partners_too_early_is_found`.

**J-11** (done) `left_join` and `outer_join` also send records without a partner, once, when it is certain that
none will come. That is when the time is past their timestamp plus the distance plus the grace period. They have
their own time, and come in that order. Steps behind them have a time that waits for them, as in W-15.

Proven by `Join.lean::alone_once`.
Checked by `joins.rs::pairs_are_what_the_rules_say`, `sim.rs::output_is_correct_after_any_faults`.

## Wait on a miss

```rust
payments.join(&orders, reconcile)                         // drop a miss
payments.join(orders.wait_on_miss("pending"), reconcile) // keep it until an order arrives
```

**J-14** (done) `table.wait_on_miss(name)` configures one `Stream::join`. It borrows the table
without changing it. The join function still takes `(V, &T)` and returns the result for one record.
Only this option needs durable queue state. The name identifies that state. It requires `V: Value`,
`T: Value + Clone` and `K: Key + Clone`. The queue needs owned values with the default codec
(`Value<()>`, A-8). Project a borrowed input to a storable value before waiting. A plain
`join(&table, f)` still accepts borrowed views and has no new bounds or stores.
Its generic target no longer coerces references to `&Table`: pass an existing `&Table` directly,
not by reference again. For a `Box<Table>` or `&mut Table`, pass `&*table`.

Waiting uses a wake map (T-17), so every source of the task must use Java partitioning (M-8),
even if the stream and table come from one topic. Check every keyed input before processing it
(M-10), so the task cannot commit a miss whose key it cannot send on release. Reject a waiting
join with the `()` key schema at startup: even a present key from `repartition` cannot be sent
by a tick with this schema (T-17). For a single shared key, use a constant such as `0u64`.

- On a hit, join with the value at lookup time (J-3). Send the result immediately if nothing for
  this key is ahead of it.
- On a miss, keep the stream record. The **first subsequent non-deleting table change** for the key
  in processing order (T-6) supplies the value for every outstanding miss, even if the stream goes
  quiet. An update with no misses emits nothing. Replacements and deletions never alter a match.
- Waiting has no deadline. It does not stop other keys, input offsets, checkpoints or task time.

Compose the join from `left_join` for the lookup and `table.changes()` for updates (J-2). Tag and
`merge` these inputs, then use `process_as` with shared maps (A-35, A-36, A-38). Apply the join
function to each resolved pair. The processor never rereads the table. With `Skip` or `DeadLetters`,
an error on an earlier branch can skip an update (A-21) even though the table has changed. Only
updates that reach this join count. A subsequent lookup hit supplies only its own record.

Proven by `WaitOnMiss.lean::first_match`, `WaitOnMiss.lean::only_misses_wait`.
Checked by `wait_on_miss.rs::waiting_is_local_to_one_join`, `wait_on_miss.rs::ordinary_joins_need_no_storable_values`,
`wait_on_miss.rs::ordinary_joins_accept_explicit_reborrows`, `borrowed.rs::a_projection_can_wait_for_a_label`,
`order.rs::waiting_on_a_single_source_requires_java_partitioning`,
`wait_on_miss.rs::waiting_rejects_a_unit_key_after_repartition`,
`wait_on_miss.rs::any_interleaving_agrees_with_the_first_available_value`,
`wait_on_miss.rs::a_skipped_update_leaves_earlier_records_waiting`,
`wait_on_miss.rs::a_release_can_make_another_table_ready`, `sim.rs::output_is_correct_after_any_faults`.

**J-15** (done) Emit in input order per key, including duplicates. A supplied value cannot overtake
an earlier unresolved record or a release still in progress. Keep each original key, timestamp and
headers. Header names must be valid UTF-8. Reject a record with an unreadable header name before
queuing it (A-20). If a downstream window or interval join drops a release as late, it counts the
drop (W-6, J-10) but sends no dead letter. A release runs on a tick without a raw input record.

**Kafka retention is separate from queue expiry** (V-A14). A result written to a `CreateTime` topic
can already be older than `retention.ms`. Kafka can delete a whole segment of such results before a
reader sees them. Check output and downstream `repartition` topics (A-12). Allow for the age of the
oldest event at release plus the time readers need to catch up. No finite time limit covers unbounded
waits. On Apache Kafka, `retention.ms=-1` disables time-based deletion, not size limits or compaction.
Check `message.timestamp.before.max.ms` too: it can reject old records at write time.

For `pending`, keep the first unsent position, the end of the ready prefix, the end of the queue
and the last missing position in `pending.positions`. Remove the row when empty. Sequence numbers can
then start again at zero. Fail rather than wrap a live sequence number.

Write one `pending.entries` row per queued record with its timestamp, ordered headers, value and
match ID. A supplied value has its own ID (the position of that record). Blanks share the position
of the first blank since the previous update. Store the update once in `pending.matches` under that ID,
with the exclusive end of its use, one past the last blank. A supplied value between two blanks keeps
its own ID and end. Delete each entry on release and each match at its end. Both maps use the original
key and a sequence number. The CLI shows both values and renders header values as hex or null.
Reusing the queue name checks the formats of these stores (S-8). A new name starts an empty queue;
its private fields declare `#[store(new)]` (S-23). It does not migrate or release records from the
old queue. Upgrade binaries and tools before adding this processor: old readers cannot decode the
pending and matched schemas.

Index each ready key once in `pending.ready`, by turn number then key. A newly ready key takes the
current `pending.turn`. A nonempty release advances the turn number before putting an unfinished key
back. Turn numbers must not wrap. Take a nonempty prefix of the index, sending at least one record per
visited key and at most one round in total (T-16, T-17). Never scan unmatched keys to find work.
Later arrivals cannot keep cutting in front of an older ready key.

Proven by `WaitOnMiss.lean::release_prefix`, `WaitOnMiss.lean::no_starvation`,
`WaitOnMiss.lean::rereading_loses_match`.
Checked by `wait_on_miss.rs::a_match_survives_replacement_deletion_and_new_hits`,
`wait_on_miss.rs::identical_occurrences_keep_their_time_key_and_nullable_headers`,
`wait_on_miss.rs::an_invalid_header_name_cannot_enter_the_queue`,
`wait_on_miss.rs::a_missing_match_does_not_hold_windows_open`,
`wait_on_miss.rs::release_is_fair_even_when_one_key_stays_busy`,
`main.rs::pending_records_and_matches_show_their_values`, `registry.rs::pending_and_matched_formats_are_checked`,
`registry.rs::a_new_queue_name_starts_fresh_after_a_format_change`.

**J-16** (done) Checkpoint queue state, input positions and output together (C-1 to C-5). A checkpoint
can split a release. Resume the committed prefix without another update. A function error on an
immediate hit while processing an input record follows its error policy (A-20). Errors during release
fail the task even under `Skip` or `DeadLetters`. Under L-1, output can repeat as usual.

The proof models the logical queue per key and the committed interleaving, not the physical encoding
or an identical interleaving on retry. It assumes C-1 and continued successful turns.

Proven by `WaitOnMiss.lean::checkpoint`, `WaitOnMiss.lean::split_commit_duplicates`.
Checked by `ticks.rs::a_silent_match_resumes_at_the_committed_prefix`,
`ticks.rs::a_silent_match_resumes_without_a_saved_tick`, `ticks.rs::a_silent_match_can_replay_at_least_once`,
`wait_on_miss.rs::immediate_hit_errors_follow_the_input_policy`,
`wait_on_miss.rs::errors_in_held_output_cannot_be_skipped`,
`wait_on_miss.rs::an_async_failure_cannot_dead_letter_the_table_update`,
`sim.rs::output_is_correct_after_any_faults`.

## Roadmap

The [roadmap](../TODO.md#stream-processing-roadmap) includes two more ways to join data:

- A foreign-key table join would update every matching order when a customer changes. `repartition` followed
  by a stream–table join only looks up the customer when an order arrives (J-4).
- A replicated table would let every task look up any key in a small reference table without first
  repartitioning the stream.
