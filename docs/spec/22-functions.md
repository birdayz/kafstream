# 22 Functions

**A processing callback runs once, from its first line to its last.** If it reads state that is not in memory,
it waits there and goes on. Only early Kafka output drains during a callback. All other output for a whole slice
has to fit in memory (F-4). Use bounded portions for large ticks (T-16). The functions of a `Processor` are
ordinary `async` Rust:

```rust
async fn on_tick(&self, state: &mut PartitionOf<Reminders>, cx: &mut TickContext<'_, User, String>) -> Result<()> {
    let mut due = state.due.drain(..end);             // loads piece by piece, and forgets what is behind it
    for _ in 0..1000 {
        let Some((due, text)) = due.next().await else { return Ok(()) };
        cx.send(due.user, text).await;
    }
    cx.again();
    Ok(())
}
```

Before, a function that found something missing was stopped with an error, and called again from the beginning
when it was there. Nobody understood that, scripts were run two or three times for each record, and whatever a
function had read or sent until its end had to fit in memory.

## Rules

**F-1** (done) **Nothing is run again.** For each record, tick and answer of a call, a processing callback is
called once (not timestamp extraction, M-11) per attempt of the task. After a crash or an error the task goes
back to its last checkpoint, and then the record is processed again, as always (M-11).
Checked by `functions.rs::functions_run_once_also_if_their_state_is_not_in_memory`.

**F-2** (done) **Reading waits.** `Map::get` gives the entry, or `None` if there is none. There is no error for
"not in memory". If object storage cannot be reached, it is tried again, and if that does not help, the task
fails and starts again. The function never sees any of it: it does not get beyond the `await`. A reference from
`get` or a range keeps the value it read, also across an `await` and even if another handle replaces or removes
the entry.
Checked by `processor.rs::get_keeps_the_value_it_read`, `processor.rs::a_range_keeps_the_value_it_gave_out`,
`functions.rs::functions_run_once_also_if_their_state_is_not_in_memory`,
`sim.rs::output_is_correct_after_any_faults`.

**F-3** (done) **A range loads in pieces.** `next` and `next_back` load the next piece when it is needed, and
only a small part of what is behind it stays in memory. A lookup stops at the first piece containing a live
entry. It can skip several pieces if their entries have been deleted. `drain` also removes the entries that it
gives out. A join that needs a whole range at once continues from the end of each piece until it has all of
them.
Checked by `range.rs::ranges_are_like_those_of_a_plain_map`, `processors.rs::ranges_of_a_map`,
`store.rs::a_whole_range_can_take_several_loads`, `range.rs::a_long_range_loads_and_keeps_only_a_piece`,
`range.rs::a_dirty_tail_is_read_in_pieces_too`, `range.rs::first_live_entry_after_deletions`.

When a tick drains a partition map from the start in portions (T-16), the next portion skips the empty prefix.
The store remembers one key: the last one removed from the front, not the last one read ahead. Dropping other
entries does not lose this information. A write into that prefix clears it. After a write through another handle,
a drain must not extend the prefix from an old piece. Once the database has applied the deletions, the store
can free their slots (E-15). The prefix need not survive a restart.
Proven by `Drain.lean::empty_prefix`. Checked by `range.rs::draining_in_portions_skips_earlier_deletions`,
`processor.rs::a_drain_cannot_hide_a_later_put`.

**F-4** (done) **Sending waits.** A `Processor` waits at `send` when four batches of Kafka output allowed to
leave early are ready. Batches that wait for a checkpoint (O-47 and O-53) stay in memory instead (F-5). At 32
MiB of those full batches a task waits for the next checkpoint before taking another slice. This is a threshold,
not a hard limit: all the confirmed output of one slice must fit in memory. Each overlapping record may hold one
batch of its own before it has to wait for its turn. Count headers and the records themselves too, and check the
shared limit again when a record finishes. A single send can cross the limit. What a plain function returns for
one record, such as that of `flat_map` or the closure of `process`, has to fit in memory.

Always await a send to the end, including in a tick. Cancelling one that has started fails the task attempt,
even under `OnError::Skip`: some of the work it had to finish may come from earlier records. This is a crash in
the model (C-2).
Checked by `functions.rs::sending_waits_if_too_much_is_on_its_way`, `functions.rs::overlapping_sends_wait_too`,
`functions.rs::confirmed_pressure_stops_the_next_slice`, `functions.rs::a_cancelled_change_cannot_be_skipped`,
`output.rs::even_an_empty_record_takes_room`, `exit.rs::a_cancelled_send_fails_the_attempt`,
`exit.rs::a_failed_wait_cannot_be_ignored`, `Task.lean::cancel_before_checkpoint`.

**F-5** (done) **What one call changes has to fit in memory**, because a checkpoint has all of it or nothing.
This includes writes, removals, distinct point reads retained by a map handle and output buffered until the
checkpoint (including external sinks). For large scans use a streaming range. Divide large ticks with
`cx.again()` (T-16).
No test: it is a limit, and nothing that is built.

**F-6** (done) **Overlap waits when a slice may need unprefetched state.** With an incomplete cache and a map or
keys that can change within a record, functions for other keys can go on while one waits. Other slices run
serially, even if a processor awaits a timer. The result is the same as if the records were processed one after
the other:

- Functions for the same key never overlap. The key here is the part that decides the partition: two windows of
  the same key can touch the same state after `without_window()`. Keyed maps, `dedupe_by`, aligned windows and
  interval joins build state keys from decoded keys. They require canonical keys: writing the key again must
  give the same bytes. Reject other encodings before taking state. `Key::write_part` must encode distinct keys
  as distinct, self-delimiting parts.
- What a function sends is held back until all records before it are done.
- State of the whole partition (`#[store(per_partition)]`) belongs to no key. A processor that has some waits
  until all records before it are done.
- Ticks and checkpoints wait until no function is in the middle.

At most `Config::parallel_loads` records (at least one) can be in progress at once. The same number limits
concurrent point reads within each batch of keys, not across the whole task. Several records may each load a
batch. All of them are part of the same partition future (H-2). They are not tasks of their own, and never run
at the same moment. The proof covers per-key state. The order of output and access to shared state are checked
in tests. Proven by `Overlap.lean::overlap_correct`, `Overlap.lean::never_stuck`.
Checked by `functions.rs::windows_of_the_same_key_do_not_overlap`, `functions.rs::aliases_cannot_share_a_map`,
`functions.rs::dedupe_rejects_an_alias`, `functions.rs::a_full_lane_waits_for_the_earlier_key`,
`lanes.rs::they_overlap_and_end_in_their_order`, `lanes.rs::a_key_has_one_at_a_time`,
`sim.rs::out_of_turn_is_found`, `sim.rs::same_key_overlap_is_found`,
`sim.rs::output_is_correct_after_any_faults`.

**F-7** (done) **Only what can wait is async.** `map`, `filter`, `aggregate` and all others stay plain
functions. The steps behind each other call each other directly. When one of them can wait, it is put aside and
runs when the plain ones before it are done. **Everything that comes after it for the same record is put aside
too.** So the order is always the same, whether the state is in memory or not, and if one step fails, the same
others have seen the record (A-21).

What is put aside for a `Processor` keeps the number of the step, not a counted reference to it. Otherwise every
core changes the same counter twice per record. The topology owns the steps as long as any partition runs.
Checked by `processors.rs::each_stream_calls_its_own_processor`,
`processors.rs::later_uses_wait_for_the_processor` and `sim.rs::output_is_correct_after_any_faults`. The
simulation caught a bug where only the step itself waited and the result depended on what was in memory.

**F-8** (done) **A function can go on on another thread after each `await`.** So what it holds has to be `Send`,
and the compiler checks that. It must not block, as everywhere in async Rust: `tokio::task::spawn_blocking` is
for that.
No test: the compiler sees to it.

**F-9** (done) **Tasks move between threads.** They run wherever there is room (H-3).
Checked by `scheduler.rs::another_worker_can_finish_the_task`.

## Why not something else

*A stack for each function*, so that plain functions can wait without `async`: it was built, and it worked. But
nobody can move such a stack to another thread, because the compiler does not know what is on it. So each
partition had to stay on one thread. With 16 partitions on 4 threads, that was 2.0M instead of 4.6M records per
second, because some threads had nothing to do while others had too much. And it was a world of its own, next to
that of async Rust.

*A thread for each function:* going to another thread takes microseconds, and hundreds of functions that wait at
the same time would need as many threads.

*Naming the keys in advance:* a function often knows the next key only when it has read something.
