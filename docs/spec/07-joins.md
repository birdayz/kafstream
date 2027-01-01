# 07 Joins

**J-1** (done) Both sides of a join have the same key type, or it does not compile. They need the same number of
partitions (M-3) and the same partitioner (M-10). If the keys differ, use `repartition_by` first.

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
orders.left_join(&customers, |order, customer: Option<&Customer>| ..)
```

**J-3** (done) Each record of the stream gets the value that the table has for its key at that moment. `join`
drops records without one, `left_join` passes `None`. The result has the key, time and headers of the record.

Checked by `joins.rs::records_get_the_value_that_the_table_has_at_that_moment`,
`sim.rs::output_is_correct_after_any_faults`.

**J-4** (done) A change of the table alone sends nothing.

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

## Roadmap

The [roadmap](../TODO.md#stream-processing-roadmap) includes two more ways to join data:

- A foreign-key table join would update every matching order when a customer changes. `repartition_by` followed
  by a stream–table join only looks up the customer when an order arrives (J-4).
- A replicated table would let every task look up any key in a small reference table without first
  repartitioning the stream.
