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

Each input offset has metadata `t2:checkpoint:task_time:partition_time:sent_time sub-topology`, with room for
places in the log and unfinished ticks before the space. `t3` has the same fields but says somebody may still
send nontransactional results (L-4). Take all of them together when the checkpoint **starts**, not when it
finishes (C-4). After takeover (C-6), restore the greatest checkpoint number and task time, and each partition's
own time with its own offset. Reject a wrong name or unknown format. Upgrade all binaries before enabling at
least once.

A new source (S-15) starts at its first available offset and time zero. Like an empty partition, it holds up
further progress until its time catches up. Its backlog can already be late. The guarantees below are for
sources present throughout.
Checked by `task.rs::restores_time_with_the_position_of_each_source`,
`time.rs::the_slowest_partition_counts_even_when_empty`.

**T-2** (done) For a partition from outside, take the highest timestamp processed so far, limiting each one
**once**, to the clock of the instance at the start of its slice (A-51). A future timestamp stays on the record
but does not keep advancing time. A missing or negative timestamp stays on the record and does not advance time.
If the clock jumps back, keep the time already reached.

The clock is what the system says at that moment, not what it said at the start plus the time since. Many
machines set their clock a few seconds after they have started, and a virtual machine can be stopped for hours.
Checked by `time.rs::time_is_limited_once_and_survives_a_clock_jump`.

**T-3** (done) For the same partitions, time can also advance without records. Ask the broker for the end,
noting the clock just **before sending** the question. Once the task has processed up to that end, advance to
the time of the question minus `idle_after` (default 30 s). `None` turns this off.

Silence alone cannot make a record late if Kafka acknowledges it within `idle_after` plus grace of its timestamp
(V-A3). This assumes the question's clock is no later than the time of a subsequent acknowledgement. Clock skew
or a jump back can break this assumption: a clock that is ahead by some time takes it away from `idle_after`. An
earlier record can still make it late (T-2). See `Time.lean::not_late_because_of_quiet` and
`Time.lean::own_clock_makes_records_late` for why the time of the answer or any later clock reading is unsafe.
Checked by `sim.rs::advancing_by_the_own_clock_is_found`,
`time.rs::the_slowest_partition_counts_even_when_empty`.

**T-4** (done) For a topic written by the application, use **only** the lowest committed sent time (W-15,
normally the task time) of all its writing tasks, even those on other instances. A missing commit counts as
zero. Neither a fast writer's records nor silence can move it on. The set of writers must stay the same, with no
outside writers.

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

If nothing but time has changed, commit only if task time or sent time has advanced. Even a partition that has
never had a record commits its first position with its time. Otherwise the tasks after it could wait forever.
Check every `idle_after`, but no faster than the checkpoint interval. For `None`, check every checkpoint
interval for progress from T-4. Use the same producer and one commit at a time. Commit just the input offsets
and metadata, **without increasing the checkpoint number**. Otherwise recovery would look for changes that do
not exist. No object write, no output and therefore no markers for the next task. Markers alone never trigger a
commit. At the defaults, 32 quiet tasks cost at most 32 such transactions per 30 s.
Checked by `sim.rs::an_empty_partition_commits_its_first_position_and_releases_all_readers`,
`sim.rs::output_is_correct_after_any_faults`.

**T-6** (done) A task with several sources chooses the smallest timestamp among their next records (T-7). On a
tie, topics that are read as a table (J-2) come first, and then the one that was chosen longest ago. For each
source without a next record, wait for a fetch that gives one, or that confirms there is nothing readable at its
position (last stable offset). An open transaction need not finish. If a fetch has reached the end, there is no
need to ask again before the next record of others is processed. Otherwise a quiet topic would hold up the
others by the time of a fetch each time.

Later arrivals can have earlier timestamps. If the records of each source are in order, all those that are
available together are processed in order. Progress assumes that fetches finish and only finitely many records
have a timestamp below any given one.

Merge the chunks of the sources, one for each, and prefetch in that order. End the slice at the A-51 limit or
before waiting for a next record. Keep servicing checkpoints and stop while waiting. This chooses one of the
orders allowed by `Events.lean::exactly_once_sources`; it does not change offset order.

Proven by `Merge.lean::in_order`, `Merge.lean::each_source_in_its_order`, `Merge.lean::nobody_waits_forever`.
Checked by `order.rs::records_of_several_topics_are_in_the_order_of_their_times`,
`order.rs::a_quiet_topic_does_not_hold_up_others`.

## Timestamps

**T-7** (done) Use the Kafka timestamp unless `stream(topic).timestamp_by(|v| ..)` supplies a `Timestamp` from
the value. Declare it once at an outside source, before branching. Reject conflicting or later declarations at
start-up. Extract before ordering and advancing time; decoding errors follow A-20 without advancing time. Carry
the timestamp through topics. A later change to a record (A-15) does not change the time of its source.
Checked by `time.rs::a_value_sets_both_the_record_and_the_task_time`,
`time.rs::a_decoding_error_does_not_advance_time`, `time.rs::two_reads_cannot_disagree_about_the_timestamp`,
`time.rs::a_timestamp_cannot_be_chosen_after_a_map`, `time.rs::a_written_topic_cannot_choose_another_timestamp`.

**T-15** (done) **A time that cannot be right is an error of the record** (A-20) in each step that uses it:
windows, joins of two streams, and `dedupe_by`. That is everything outside of the years 1 to 9999. Other steps
pass it on, and it does not advance the time of the task further than the clock (T-2). A record without a time
(-1) is from 1970, so in most cases too late.
Checked by `windows.rs::a_time_that_cannot_be_right_is_an_error_of_the_record`,
`sim.rs::output_is_correct_after_any_faults`.

*Why:* somebody writes microseconds or nanoseconds. Such a window would never end, and its state would stay for
good. The largest number of all has kept a task busy forever, also after a restart.

**T-8** (done) Advance time **before** processing each record. `cx.time()` sees that time, also after waiting
for state. Prefetching cannot advance it. For a single-source slice, compute the minimum of the other sources
once. The default path then adds a few comparisons per record, no clock call or allocation. Check instructions
and CPU per record before and after (P-1, budget 5%).

`TestDriver` uses the same rules with its own clock (A-22). Allow setting its starting time and `idle_after`.
Each send advances the clock by a millisecond; an explicit record timestamp does not set the clock.
`advance(duration)` moves the clock without input, then runs the questions and checkpoints in data-flow order,
without waiting. At each checkpoint, pass a writer's time on only after its output has been processed.
Checked by `time.rs::time_moves_before_the_record_and_never_back`,
`time.rs::a_written_topic_waits_for_the_commit_and_the_last_record`.

## What is checked

The minimum over the sources, commits during processing, takeover and progress after the last record are proven
by `TaskTime.lean::outside_source`, `TaskTime.lean::written_source`, `TaskTime.lean::committed_time`,
`TaskTime.lean::quiet_offer` and `TaskTime.lean::quiet_chain`. `Merge.lean` is about T-6.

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

## Ticks

**T-16** (done) **A tick can be done in portions.** `cx.again()` says that there is more to do. Then `on_tick`
is called again soon, without waiting for the next multiple, until it does not say so any more.

- Each call is complete: its changes and what it sends count, and can be in a checkpoint. In between, records
  are processed and the time can go on, so `cx.time()` can be later in the next call.
- A checkpoint also saves which ticks are not through yet. So after a crash the next owner goes on with them.
  They are found again by the name of their first store, also with a new version of the application.
- Ticks of other processors do not wait for it.
- Ticks wait for memory like records do (E-7), whoever has caused them. When time advances without a record,
  give both newly due and unfinished ticks one call each, upstream first. If a tick is both, call it just once.
  Otherwise each turn could go to a new time and an unfinished tick could wait forever.

```rust
let (mut due, mut sent) = (state.due.drain(..end), 0);
while let Some((due, text)) = due.next().await {
    cx.send(due.user, text).await;
    sent += 1;
    if sent == 1000 {
        cx.again();
        break;
    }
}
```

*Why:* with a lot of input that was waiting, the time of a task jumps, and everything is due at once, in all
tasks. A tick that did all of it needed more memory than there was, and so it did after each restart.

Proven for one round by `Ticks.lean::one_call_each`.
Checked by `ticks.rs::a_tick_can_be_done_in_portions`, `ticks.rs::a_tick_in_portions_goes_on_after_a_crash`,
`ticks.rs::advancing_time_cannot_starve_an_unfinished_tick` and `sim.rs::output_is_correct_after_any_faults`.

**T-17** (done) A processor can mark one shared `Map` with `#[store(per_partition, wake)]`.
Check the map with one `on_tick` before admitting input on startup, even without a saved
continuation. A startup check with no effects is not checkpoint progress (T-5, A-51). Call again
between slices after `process` puts, removes or drains entries in either direction. Several writes
can share one call. This needs no more input or time advance. The
map holds the work, not the wakeup. After a crash check it again, including if the previous owner
committed the work before its first turn. A call may find nothing to do.

Writes by `on_tick` to its own map do not wake it again. Use `cx.again()` for remaining work (T-16).
Reject a second wake map, a non-shared map, a single value or a periodic schedule on the same processor.
`cx.round()` gives the send budget for a wake turn (E-7). Limit work to that budget and use
`cx.again()` for the rest. `cx.send_record(record)` follows
the same partition check as `send` but forwards the supplied timestamp and headers unchanged. The
processor must use canonical keys for state (A-6). All keyed inputs to this task must follow M-8,
even with a single source (M-10). All other tick and failure rules of T-14 apply.

Before any startup wake or checkpoint, run all due ticks at the restored time. This checks window,
session and interval definitions and restores the bounds on sent time (W-11, W-15, J-10).
On local retry start wake turns at one send. Keep that limit through the first checkpoint (A-51)
and all startup checks. Save any progress from the due ticks together, then checkpoint each productive
startup wake separately. Count late records and corrections before starting the checkpoint, just as
for input slices. Instance statistics count attempts even if a commit fails or its reply is lost. Finish
all startup checks before taking new input, even if an earlier check already committed. If the first
retry slice reaches a pending time mark, run due ticks but save the input and newly ready work before
running wake processors.
Size later turns like slices from the elapsed time of a full turn, including downstream calls,
up to the configured round. One send and its downstream work must fit in a transaction.

Proven by `Ticks.lean::wake_after_write`, `Ticks.lean::one_call_each`, `Ticks.lean::startup_probe`,
`Ticks.lean::retry_portion` and `Ticks.lean::separate_probes`.
Checked by `ticks.rs::a_map_can_wake_a_processor_without_time`, `ticks.rs::invalid_wake_maps_are_rejected`,
`ticks.rs::a_silent_match_resumes_at_the_committed_prefix`, `ticks.rs::a_silent_match_resumes_without_a_saved_tick`,
`ticks.rs::a_release_wakes_the_next_join_without_more_input`, `ticks.rs::startup_precedes_input_and_drains_wake`,
`functions.rs::a_wake_map_requires_canonical_keys`,
`functions.rs::an_empty_wake_preserves_the_retry_checkpoint`, `functions.rs::retry_shrinks_a_silent_release`,
`functions.rs::retry_splits_two_silent_releases`, `functions.rs::silent_releases_count_late_records`,
`functions.rs::a_committed_probe_counts_even_if_the_next_fails`,
`functions.rs::retry_commits_the_update_before_wakes` and `ticks.rs::changed_window_preserves_the_queue`.

**T-14** (done) A tick is a call to a `Processor` for the whole partition, for example to send the current
ranking every ten seconds. It follows task time, not a timer on the instance. These two methods are optional:

```rust
fn tick_every(&self) -> Option<Duration> { None }

async fn on_tick(
    &self,
    state: &mut PartitionOf<Self::State>,
    cx: &mut TickContext<'_, Self::Key, Self::Out>,
) -> Result<()> { Ok(()) }
```

Read `tick_every` once when building the topology. `None` turns periodic ticks off. For `Some(d)`, require a positive
whole number of milliseconds that fits in `i64`. Reject anything else at start-up, naming the processor and its
place. One schedule per processor step per task, even if its output branches. There is no tick on a closure.

Proven by `Ticks.lean::exactly_once`, `Ticks.lean::time_only`.
Checked by `ticks.rs::a_tick_precedes_the_boundary_record_and_a_jump_ticks_once`,
`ticks.rs::upstream_ticks_run_first_even_when_a_filter_keeps_nothing`,
`ticks.rs::a_tick_error_is_not_a_bad_record`, `ticks.rs::invalid_periods_are_rejected_at_startup`,
`ticks.rs::a_foreign_key_stops_only_the_offending_partition`,
`ticks.rs::idle_ticks_only_need_a_number_for_state_or_output`, `sim.rs::output_is_correct_after_any_faults` and
`sim.rs::a_forgotten_idle_tick_is_found`.

### State without a current key

`PartitionOf<S>` is the associated type `S::Partition` of `Stores`. The derive (A-36) gives it just the
`#[store(per_partition)]` fields of `S`, with the same names, visibility and types, or `()` if there are none.
These are the **same stores** that `process` uses, not copies or new stores. No change to their names or
encoding. `process` still takes the whole struct. No second declaration as in the shelved A-42.

```rust
#[derive(Json, serde::Serialize, serde::Deserialize)]
struct Leader { name: String, points: u64 }

#[derive(Stores)]
struct Scores {
    own: State<u64>,
    #[store(per_partition)]
    best: State<Leader>,
}

// Inside a Processor with State = Scores, Key = String and Out = u64:
fn tick_every(&self) -> Option<Duration> { Some(Duration::from_secs(10)) }

async fn on_tick(&self, scores: &mut PartitionOf<Scores>, cx: &mut TickContext<'_, String, u64>) -> Result<()> {
    if let Some(leader) = scores.best.as_ref() {
        cx.send(leader.name.clone(), leader.points).await;
    }
    Ok(())
}
```

`scores.own` does not compile. Do not construct dummy fields with a made-up key. A tick may run before the first
record, so even the shared fields must be loaded without a record.

### When it runs

For one advance of task time from `a` to `b`, call each processor with `a / d < b / d` once (integer division).
Zero is the origin, not a tick. With ten seconds, 9 to 10 ticks, 10 to 19 does not, and 19 to 43 ticks once.
`cx.time()` is **43**, not 20 or 40. There is no attempt to replay the skipped multiples.

- For a record, advance after obtaining its timestamp (T-7), then run the ticks **before** processing that
  record. A record exactly on a boundary thus comes after the flush. The first record can jump straight from
  zero to today.
- Without a record, run the ticks as soon as the task applies an end it has reached (T-3, T-4), even in the
  middle of a chunk. Apply all eligible pairs of one poll result together, and likewise all pairs released by
  one position change. Compare the old and final task times once. A task that cannot advance does not tick.
- Run due steps upstream first, breaking ties by the order in which the steps were added to the topology. Finish
  the downstream work of each send before the next tick. Thus a downstream tick sees what an upstream tick just
  sent. Ticks are due even if a filter lets no records through. No recursion: a send is not a new input to the
  task clock.

### Output and failures

`cx.send(key, value)` continues after the processor, with the new task time, no headers and the given key.
Unlike `process`, there is no key to inherit. Check each key **before** forwarding: hash its Kafka bytes
(`Key::write`, M-8) with the number of partitions of the task's **inputs** (M-3), not of a later destination.
Reject a missing key or another partition. Report the processor, time, expected partition, actual partition if
any and partition count. A subsequent `repartition` works as usual.

The key of a send can be absent from the prefetched keys. Then `send` waits until its state is there (F-2). A
bad key, an error returned by `on_tick` or a downstream error during a tick fails the task, even with skip or
dead letters (A-20): there is no input record to put aside. Like `process`, the function must have no outside
effects (M-11).

### Commit and replay

A checkpoint can start only between complete advances, never between the time change, its ticks and the record
that caused it. A checkpoint already in flight still contains the earlier snapshot. If a tick changes state or
sends anything, even without input, take a **normal** checkpoint at the next opportunity (T-5), also on a clean
stop. A tick that does neither permits a time-only commit. Do not force one transaction per tick.

The committed task time is the cursor. Restore it with the state and offsets (T-1), without replaying a crossing.
A committed crossing cannot fire again. An uncommitted call can run again; the next advance may be a different
jump, so only the calls along the committed history count. A new or changed schedule also starts from the
restored time, without catching up on the past.

`TestDriver` uses the same order on `send` and `advance` (T-8). A jump with `advance` is not a loop of timers.
Run resulting ticks and include their changes and sends in the checkpoint before passing the writer's time on.
The driver has one partition; test wrong partitions with several in simulation.

`StatsSnapshot::ticks` counts successful processor ticks on this instance, including no-ops, not multiples
skipped or failed attempts. Like processed records, it measures work, not durability: work lost on restart may
count again. It does not increase the input record count.

Without ticks, keep the existing slice loop: no per-record schedule check, allocation, division, extra clock
call, timer, poll or store. Choose the path once per slice. Measure it with P-1. With ticks, cost depends on the
number of due processors and their work, never on the number of multiples skipped.
