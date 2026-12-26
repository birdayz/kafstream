# 05 Time

Windows, joins and alarms use **event time**: the time in the record, not the time when it is processed. So a
replay puts each record into the same windows as the first run. Which records are late (W-6) can differ: the
order of the sources and the moments when the task caught up can change.

The hard part is to know when a point in time has passed. Kafka Streams takes the highest timestamp that a task
has seen. That has three well-known problems, which T-2 to T-5 avoid:

- One record from the year 2099 closes all windows.
- Without new records, nothing ever closes.
- After a repartition topic, a fast partition closes windows that a slow partition still has records for.

## The time of a task

**T-1** (done) Each task has a **time** in milliseconds since 1970, initially zero. It advances to the lowest
time of its source partitions. Each partition also starts at zero. Neither time goes back. A crash undoes only
what was not committed. The statistics show each task's committed time.

Each input offset has metadata `t1:checkpoint:task_time:partition_time sub-topology`. Take all of them together
when the checkpoint **starts**, not when it finishes (C-4). After takeover (C-6), restore the greatest
checkpoint number and task time, and each partition's own time with its own offset. Read the old `checkpoint
sub-topology` with both times zero. Reject a wrong name or unknown format. Old binaries cannot read the new
format: stop them before upgrading. If one says that the offset “was not committed by kstreams” after the
upgrade, check the binary version first.

A new source (S-15) starts at its first available offset and time zero. Like an empty partition, it holds up
further progress until its time catches up. Its backlog can already be late. The guarantees below are for
sources present throughout.
Checked by `task.rs::restores_time_with_the_position_of_each_source`,
`time.rs::the_slowest_partition_counts_even_when_empty`.

**T-2** (done) For a partition from outside, take the highest timestamp processed so far, limiting each one
**once**, to the clock of the instance at the start of its slice (A-51). A future timestamp stays on the record
but does not keep advancing time. A missing or negative timestamp stays on the record and does not advance time.
If the clock jumps back, keep the time already reached.
Checked by `time.rs::time_is_limited_once_and_survives_a_clock_jump`.

**T-3** (done) For the same partitions, time can also advance without records. Ask the broker for the end,
noting the clock just **before sending** the question. Once the task has processed up to that end, advance to
the time of the question minus `idle_after` (default 30 s). `None` turns this off.

Silence alone cannot make a record late if Kafka acknowledges it within `idle_after` plus grace of its timestamp
(V-A3). This assumes the question's clock is no later than the time of a subsequent acknowledgement. Clock skew
or a jump back can break this assumption. An earlier record can still make it late (T-2). See
`Time.lean::not_late_because_of_quiet` and `Time.lean::own_clock_makes_records_late` for why the time of the
answer or any later clock reading is unsafe.
Checked by `sim.rs::advancing_by_the_own_clock_is_found`,
`time.rs::the_slowest_partition_counts_even_when_empty`.

**T-4** (done) For a topic written by the application, use **only** the lowest committed time of all its writing
tasks, even those on other instances. A missing commit counts as zero. Neither a fast writer's records nor
silence can move it on. The set of writers must stay the same, with no outside writers.

Time is always on, even for applications that do not use it. One poller per instance runs every checkpoint
interval (default once per second), without overlapping rounds:

1. Read the input offsets of all writers needed by local tasks in one `OffsetFetch` for the group. Unlike
   takeover, this does not wait for pending commits (V-A8). An older committed time is safe because it cannot be
   higher. Await the answer and compute the minima.
2. Only then pass those minima to the function that asks for the ends of the local input partitions (one
   `ListOffsets` per leader, latest, read uncommitted). Include T-3 in the same requests. With 32 tasks and
   three leaders this is four requests per round before retries, three without writers.
3. Give each task pairs of end offset and time. Keep a pending pair until the **processed** position (read
   committed) reaches the end, even across slices. Keep only the newest pair behind it. Forget both on takeover.
   A failed question gives no new time; retry on the next round.

The end includes open transactions: an empty read or the last stable offset is not enough. With the opposite
order, a commit between the questions can make its records late (`Time.lean::other_order_makes_records_late`).
With this order (V-A2), a record within grace of the writer's previous committed time is still within grace at
the reader. Proven by `Time.lean::not_late_because_of_others`. `Time.lean::time_moves_on` shows the reader can
catch up.
Checked by `time.rs::a_chain_waits_for_every_writer_even_with_idle_time_disabled`,
`time.rs::a_moving_end_cannot_lead_or_starve_the_reader`, `conformance.rs::ends_include_open_transactions`,
`sim.rs::asking_for_the_end_first_is_found`.

**T-5** (done) A normal checkpoint saves time too. State changes or output from a window or tick count as
progress just like a record: take a normal checkpoint with a new number.

If nothing but time has changed, commit only if task time has advanced. Even a partition that has never had a
record commits its first position with its time. Otherwise the tasks after it could wait forever. Check every
`idle_after`, but no faster than the checkpoint interval. For `None`, check every checkpoint interval for
progress from T-4. Use the same producer and one commit at a time. Commit just the input offsets and metadata,
**without increasing the checkpoint number**. Otherwise recovery would look for a missing redo record. No object
write, no output and therefore no markers for the next task. Markers alone never trigger a commit. At the
defaults, 32 quiet tasks cost at most 32 such transactions per 30 s.
Checked by `sim.rs::an_empty_partition_commits_its_first_position_and_releases_all_readers`,
`sim.rs::output_is_correct_after_any_faults`.

**T-6** (planned) **Separate step, with M-7.** Choose the smallest timestamp among the next records, rotating on
ties. For each missing head, wait for a fetch that gives a head or confirms there is nothing readable at its
position (last stable offset). An open transaction need not finish. Later arrivals can have earlier timestamps.
Ordered input on each source gives timestamp order only among records already available. Progress assumes
fetches finish and only finitely many records have a timestamp below any given one.

Keep one decoded chunk per source, merge with a heap (logarithmic work per record), and prefetch in that order.
End the slice at the A-51 limit or before waiting for a head. Keep servicing checkpoints and stop while waiting.
This chooses one of the orders allowed by `Events.lean::exactly_once_sources`; it does not change offset order.

## Timestamps

**T-7** (done) Use the Kafka timestamp unless `stream(topic).timestamp_by(|v| ..)` supplies a `Timestamp` from
the value. Declare it once at an outside source, before branching. Reject conflicting or later declarations at
start-up. Extract before ordering and advancing time; decoding errors follow A-20 without advancing time. Carry
the timestamp through topics. A later change to a record (A-15) does not change the time of its source.
Checked by `time.rs::a_value_sets_both_the_record_and_the_task_time`,
`time.rs::a_decoding_error_does_not_advance_time`, `time.rs::two_reads_cannot_disagree_about_the_timestamp`,
`time.rs::a_timestamp_cannot_be_chosen_after_a_map`, `time.rs::a_written_topic_cannot_choose_another_timestamp`.

**T-8** (done) Advance time **before** processing each record. `cx.time()` sees that time, also on a retry for
missing state. Looking ahead and prefetching cannot advance it. For a single-source slice, compute the minimum
of the other sources once. The default path then adds a few comparisons per record, no clock call or allocation.
Check instructions and CPU per record before and after (P-1, budget 5%).

`TestDriver` uses the same rules with its own clock (A-22). Allow setting its starting time and `idle_after`.
Each send advances the clock by a millisecond; an explicit record timestamp does not set the clock.
`advance(duration)` moves the clock without input, then runs the questions and checkpoints in data-flow order,
without waiting. At each checkpoint, pass a writer's time on only after its output has been processed.
Checked by `time.rs::time_moves_before_the_record_and_never_back`,
`time.rs::a_written_topic_waits_for_the_commit_and_the_last_record`.

## What is checked

The minimum over the sources, commits during processing, takeover and progress after the last record are proven
by `TaskTime.lean::outside_source`, `TaskTime.lean::written_source`, `TaskTime.lean::committed_time`,
`TaskTime.lean::quiet_offer` and `TaskTime.lean::quiet_chain`. T-6 needs its own order and progress proof.

In simulation: check every advance against unread records, including transactions that commit later. Check
progress within a bound after faults and input stop, and catch both bugs from `Time.lean` (V-20).

## Alarms

For everything that has to happen when nothing arrives: a session that ends, an order that was never paid.

```rust
orders.process(OPEN, on_order).on_alarm(|open, alarm, cx| {
    if let Some(order) = open.take() {
        cx.send(Reminder::for_order(order));
    }
    Ok(())
})
```

**T-9** (shelved) Each key of a `process` step has at most one alarm. `cx.wake_at(time)` sets or replaces it,
`cx.no_alarm()` removes it.

In a `Processor` (A-35), it is a field of the type `Alarm` in the state, with `set(time)` and `clear()`, and
`on_alarm` is a method.

*Why only one:* the state knows what comes next, so the function sets the next alarm when one has rung. Several
per key need names, and rules about what happens to the others.

**T-10** (shelved) An alarm rings once, when the time of the task has reached it. If several are due, they ring
in the order of their times, then of their keys. One in the past rings before the next record.

**T-11** (shelved) Alarms are state: part of the checkpoint, and exactly-once like everything else. Deleting the
state of a key does not delete its alarm.

**T-12** (shelved) Records that are sent when an alarm rings have the time of the alarm, the key, and no
headers.

**T-13** (planned) There are no alarms by the real clock. In quiet times with T-3 enabled, allow for polling,
processing and commits along the whole path in addition to `idle_after`.

**T-14** (planned) A processor can have a **tick**: `tick_every()` returns a duration, and `on_tick(state, cx)`
is called when the time of the task passes a multiple of it. If time jumps over several, it is called once. It
can use the fields that are `per_partition` (A-36). There is no current key, so those of a key are not
available. What it sends has a key, which has to be one of its own partition. This is checked by its hash, and
is an error of the task otherwise.

*What for:* collecting records and sending them together, or a ranking every ten seconds. Kafka Streams calls it
`punctuate`.
