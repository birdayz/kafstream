# 21 At least once

**Exactly once is the default, and stays the first choice.** It costs time: a step only reads what the one
before has committed. So each step behind a `repartition_by` adds up to one checkpoint interval, and with four of them
and one second, a result takes some seconds.

Who wants results sooner than that, and can live with some of them twice after a crash, sets this for the whole
application:

```rust
let config = Config {
    guarantee: Guarantee::AtLeastOnce,
    ..Config::new("localhost:9092", "s3://bucket/state")
};
```

Then each step can read the results of the one before it without waiting for its checkpoint. The first send
needs a commit (L-4). The usual cost after that is some milliseconds per step.

| | Exactly once | At least once |
|---|---|---|
| A result behind 4 steps | after up to 4 checkpoint intervals | after some milliseconds |
| After a crash | each result once | results since the last checkpoint come again |
| Sums and counts right behind the input | right | right |
| Sums and counts behind a `repartition_by` | right | can be too high after a crash, and stay so |
| When an instance stops cleanly, also for a move | nothing comes twice | nothing comes twice |

## Rules

**L-1** (done) **Results leave the transaction, and nothing else does.** Each task has a second, idempotent
producer without transactions, and sends its results with it as soon as they exist: to the topics of `to`,
`repartition_by` and `with_key`, and dead letters. Positions in the input, state and time are still committed together
by the transactional producer, once per checkpoint. So everything about state holds as before (C-1 to C-7), also
that the state has each record of the input once.
Checked by `at_least_once.rs::through_repartition_by_before_the_checkpoint`,
`at_least_once.rs::committed_readers_do_not_wait_for_the_checkpoint`.

**L-2** (done) **Nothing gets lost.** A checkpoint is committed only when all results of its records have
arrived, on as many brokers as the topic asks for. So after a crash, whatever is missing is written again. Where
the same input produces the same stream of results on replay, a record that comes again has the same key, the
same value and the same place in the order. This needs the same input order, times and answers to calls, not
just deterministic functions. Tables may combine different sets of changes (O-44). Proven by
`AtLeastOnce.lean::nothing_lost`, `AtLeastOnce.lean::same_records`, `AtLeastOnce.lean::can_finish`.
Checked by `at_least_once.rs::offsets_wait_for_the_acknowledgement`, `at_least_once.rs::no_gaps_after_a_crash`,
`sim.rs::output_is_correct_after_any_faults`.

**L-3** (done) **The last value of a key is not an old one.** For a key of one task, if the same results come
again, they come in their order, up to the newest one and beyond it. So who reads the topic as a table has the
right value again as soon as the task is where it was before the crash. Proven by
`AtLeastOnce.lean::last_value_is_right`.
Checked by `at_least_once.rs::no_gaps_after_a_crash`, `sim.rs::output_is_correct_after_any_faults`.

**L-4** (done) **Only one owner of a task sends.** With transactions, the broker refuses an old owner. Without
them, Redpanda takes whatever it sends, and so does Apache Kafka, at least until the new owner has written to
that partition. Then an old value could be the last one for good. So the owners see to it themselves:

- The task first commits the positions and metadata of its last checkpoint again, without advancing anything.
  For an input with no position yet it uses its starting offset. The metadata of each input says that somebody
  may send (`t3` instead of `t2`). The marker counts even at checkpoint zero.
- It may send only after a successful commit and only until **3 seconds** from *before* asking, not from the
  answer. Each checkpoint, also one of time alone, grants the same right. To renew it between checkpoints,
  repeat the latest committed positions and metadata, including the places in the log and unfinished ticks. All
  these commits use the same transactional producer, one at a time. Never reuse it after a failed or unanswered
  commit (C-4).
- A batch keeps that deadline, also in queues and on retries (K-28). The client stops writing at the deadline,
  limits how long data can stay unacknowledged on the connection to 2 seconds and fails the attempt if it cannot
  deliver. This alone cannot bound the time to append (see below).
- After claiming the transactional ID the successor reads the stable committed offsets (C-6). If any of them
  says somebody may send, it waits **6 seconds** from the claim before processing or sending anything, even with
  exactly once. This covers the 3 seconds, 2 for late appends and a margin for clocks. No new owner can extend
  an old owner's right.

Proven by `Lease.lean::one_at_a_time`, `Lease.lean::in_blocks`, `Lease.lean::bounded_append`,
`Lease.lean::bounded_wait`, `Lease.lean::no_late_value` and `Lease.lean::can_begin`.
`Lease.lean::impatient_ones_overlap` shows why the wait is needed.
Checked by `at_least_once.rs::renewal_repeats_the_last_commit_and_not_the_work_in_progress`,
`at_least_once.rs::a_replaced_owner_cannot_renew`.

**L-5** (done) **A clean stop costs no wait.** Flush and permanently close the second producer before committing
`t2` again. Even with nothing new to checkpoint, clear the marker if this owner set it. No copy of an
acknowledged batch may have another effect (V-A10). Before fencing the database, give an owner that is stopping
up to 2 seconds to do this if its last commit says it may send. This first look is only a courtesy, never the
basis for processing. An owner stopped before it can begin does not clear a marker
(`Lease.lean::stopping_before_the_begin_says_nothing`). A forced move can repeat results like a crash.
Checked by `at_least_once.rs::a_quiet_stop_does_not_hold_up_the_next_owner`,
`at_least_once.rs::a_stopping_owner_gets_time_to_finish`.

**L-6** (done) **Some results are still exactly once.** What waits for the checkpoint anyway stays a part of the
transaction:

- **`group_by` of a table** (W-14). It takes the old value of a key back and adds the new one. If a value was
  taken back twice, a count could go below zero, and that would be an error that never ends.
- `to(topic).confirmed()` (O-53), and tables of sessions (O-47). If one writer to a topic waits, all writers of
  the application to that topic wait.

These come up to one checkpoint interval later, as always. Sinks into other systems (O-1, O-24) still receive
only committed checkpoints, with the same guarantees as before.
Checked by `at_least_once.rs::through_repartition_by_before_the_checkpoint`, `sim.rs::output_is_correct_after_any_faults`.

**L-7** (done) **What needs the time of a task is not faster.** The time behind a `repartition_by` goes on when the
tasks before it have committed (T-4). So the results of `closed()` and ticks still need up to one checkpoint
interval per step.
Checked by `time.rs::a_chain_waits_for_every_writer_even_with_idle_time_disabled`.

**L-8** (done) How often results are sent is limited as with early results (O-43), and tables are sent as often
as there (O-44). While a checkpoint is being written, sending goes on until a renewal is needed. Unlike O-47,
partial batches leave for all partitions. Records without keys can go to any partition of the destination.
Checked by `at_least_once.rs::ordinary_results_continue_during_a_checkpoint`,
`output.rs::early_batches_can_go_to_other_partitions`, `functions.rs::sending_waits_if_too_much_is_on_its_way`.

**L-9** (planned) **Values that only the first try has written.** The second try does not always write the same
keys: a session gets other bounds, or a joined table has a key only for a moment. Then a value of the first try
stays in the topic of a table, although it is not in the state. With exactly once, a new owner repairs that
(O-46). Here it could do the same if each commit said where in the topic it was.

## What is assumed

Exactly once needs nothing that has to do with clocks. This mode does, for L-4:

- Monotonic clocks measure elapsed time within 5%, also across pauses. Their origins need not agree.
- At most 2 seconds pass from the last client deadline check that admits a write to its last possible effect in
  the log. This includes a pause after the check, TLS, kernel and network buffers, retries below the client,
  broker queues and append. Neither a socket timeout nor a Kafka acknowledgement timeout guarantees this. A
  suspended VM, for example, can break it.

If these bounds cannot be assumed, an old value can arrive after newer ones. Use exactly once if that matters.
As with exactly once, the group offsets and producer identities must not expire or be reset while still in use.

## Changing it

Upgrade all instances before enabling this mode: older binaries reject `t3` as unknown checkpoint metadata.
After that the setting can change in a rolling update. Owners with both settings observe L-4. A switch cannot
undo duplicates that the previous setting allowed. To downgrade to an older binary, first return to exactly once
and let all tasks commit `t2`.

## Why not something else

*Kafka fences old epochs without transactions as well*, if all owners write with the ID and epoch of the task.
We have tried it: Apache Kafka 3.9, 4.1 and 4.4 refuse the old owner in each partition where the new one has
written already. Redpanda 26.3.2 does not refuse it at all. And even with Kafka, nobody stops it in the other
partitions.

*The consumer group as the judge*: an owner could send as long as its heartbeats are confirmed. But the
coordinator of transactions decides who can commit, so it is the one to ask, and there is only one truth. A
first draft had the group, and its proof was twice as long.

*Always waiting for 6 seconds* would be simpler, but then each deployment would hold up all tasks.

*A choice for each topic instead of the whole application:* L-6 shows that both can be mixed. It would be
possible to have `repartition_by(..).exactly_once()` later. Nobody has asked for it yet.

*Numbers in each record, so that readers can drop those that come again:* that is right only if the second try
does exactly the same, in the same order. With several sources, calls and time, it does not have to.

*Early results through all steps, and exactly once at the end* (O-49 to O-52) would give both. It is planned,
but much harder.
