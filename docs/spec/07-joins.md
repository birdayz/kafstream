# 07 Joins

**J-1** (planned) Both sides of a join have the same key type, or it does not compile. They need the same number
of partitions (M-3) and the same partitioner (M-10). If the keys differ, use `key_by` first.

## Tables from topics

**J-2** (planned) `t.table(store, topic)` reads a topic as a table: the last value of each key counts, and a
record without a value deletes the key. The topic does not have to be compacted. Results of `aggregate` and
others are tables too, and join the same way.

## Stream with table

```rust
orders.join(&customers, |order, customer| Invoice::new(order, customer))
orders.left_join(&customers, |order, customer: Option<&Customer>| ..)
```

**J-3** (planned) Each record of the stream gets the value that the table has for its key at that moment. `join`
drops records without one, `left_join` passes `None`. The result has the key, time and headers of the record.

**J-4** (planned) A change of the table alone sends nothing.

**J-5** (planned) "At that moment" means in the order of timestamps, as far as T-6 can keep it. If the change of
the table arrives after a record that is newer, the record has been joined with the old value, and that stays.

**J-6** (open) Waiting for the table: `.wait(duration)` would hold back each record until the time of the task
is that much further, and join it with the version of the table at its timestamp. This makes the result
independent of the order of arrival, and costs latency and state.

## Table with table

```rust
let profile = customers.join(&addresses, |c, a| Profile::new(c, a));
```

**J-7** (planned) The result is a table: for each key that both sides have, the function of both values.
`left_join` has all keys of the left side, `outer_join` those of either side.

**J-8** (planned) If a side changes, so does the result. If a key is no longer in the result, a record without a
value is sent. The result has no state of its own, since both sides have theirs.

## Stream with stream

```rust
views.join_within(clicks, Duration::from_mins(10), |view, click| ..)
```

**J-9** (planned) Every pair with the same key whose times are at most that far apart is joined, once. The
result has the later time of both, and no headers.

**J-10** (planned) A record is late if the time of the task is more than the grace period (one minute unless
`.grace(..)` says otherwise) past its timestamp. Late records are not joined, but counted like in W-6. Others
are kept until the time is past their timestamp plus the duration plus the grace period, so no pair is lost.
Proven by `Join.lean::complete`, `Join.lean::mem_pairs`.

*Why two limits:* a record that is accepted until it would be forgotten may have partners that are already gone.
`Join.lean::other_lateness_loses_pairs` shows it.

**J-11** (planned) `left_join_within` and `outer_join_within` also send records without a partner, once, when it
is certain that none will come.

## Not planned yet

- Joins by a key inside of the value ("foreign keys"). `key_by` and a join do the same for streams.
- Tables that every instance has completely. Useful for small tables, and the state would not be per task.
