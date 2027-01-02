# 03 Checkpoints

By default everything a task does between two checkpoints becomes visible at once, or not at all: its state, its
position in the input, its output, its time and its alarms. Only ordinary Kafka output can leave the
transaction, with [at least once](21-at-least-once.md). Readers of an output topic will be able to look at
results before that, see [17](17-early-results.md).

## Steps

1. **Process.** Output goes into an open Kafka transaction, state changes stay in memory.
2. **Stage.** All changes are written to the **log** of the instance ([16](16-wal.md)), and are durable.
3. **Commit.** The Kafka transaction with the output and the input offsets. Their metadata has the number of the
   checkpoint, the name of the sub-topology, and the places in the log.
4. **Apply**, every 10 checkpoints: the changes are given to the database of the task, each key once. It writes
   them to files about once a minute.

**C-1** (done) The Kafka commit alone decides whether a checkpoint counts. After a crash, the changes of
committed checkpoints are applied, and nobody reads the others.
Checked by `state.rs::recovers_from_a_crash_at_any_point`, `Task.lean::takeover`, `Wal.lean::takeover`.

**C-2** (done) The transactional output has the results of each input record once, in order.
This covers what is committed. How long it remains readable depends on topic retention (V-A14).
With old event timestamps a segment can expire just after it is written (J-15).
Checked by `crash.rs::at_every_step_of_a_checkpoint`, `crash.rs::at_random`, `Task.lean::exactly_once`.

**C-3** (done) The actual keys of the database never have changes that are not committed.
Checked by `state.rs::readers_see_committed_state_only`, `Wal.lean::tables_are_committed`.

**C-4** (done) Processing goes on while a checkpoint is written. There is one checkpoint at a time per task. The
producer is available again only after a successful commit. On any failure, even a missing answer, nobody sends
with it again. Report the checkpoint failure also when a sender was waiting for it. A late commit must not
include results of the next checkpoint (C-2, K-16).
Checked by `protocol.rs::exactly_once_in_every_interleaving`,
`exit.rs::a_failed_commit_does_not_let_waiting_senders_through`, `Task.lean::checkpoint_output_is_fixed`.

**C-5** (done) An error or crash loses at most the work since the last checkpoint. State that was committed is
never rebuilt from the input.
Checked by `Task.lean::takeover`.

*Why not to the database at once:* writing a key to SlateDB costs several microseconds. Doing that in each
checkpoint took half of all CPU time. Keys that change often are now written once per 10 checkpoints.

*Why no changelog topics:* the database is in object storage already. A new owner opens it instead of reading a
topic from the start.

## Takeover

**C-6** (done) A new owner first opens the database, then takes over the producer, then reads the offsets. After
the first step the old owner cannot write state, after the second one it cannot commit. It has opened the
database when it has the offsets, because what they name is a part of the state (C-8).
Checked by `protocol.rs::exactly_once_in_every_interleaving`, `state.rs::a_new_owner_fences_the_old_one`.

**C-7** (done) So any number of owners at the same time do no harm. With exactly once a task can move without
waiting for its old owner, and the group membership does not have to be exact.
Checked by `Task.lean::way_forward`.

**C-13** (done) **A new owner works only if the database is still its own.** After it has read the offsets, it
writes a file to the database. Only then does it process anything. If the write works, nobody else has opened
the database in between, so what it has found there is what was committed. Proven by
`Outbox.lean::sends_what_is_committed`.
Checked by `protocol.rs::exactly_once_in_every_interleaving`, `state.rs::an_owner_that_was_away_does_not_start`.

*Why C-6 is not enough:* an owner A opens the database and then takes long to reach Kafka. Meanwhile B takes
over, commits checkpoint 3 and is locked out by A at Kafka. A reads "checkpoint 3", but under that number it
only knows an attempt that has failed. It cannot commit, so the committed output is right. But until its first
checkpoint fails it would work with wrong state: call services, send early results ([17](17-early-results.md)),
or let a function panic. The simulation has found this. `Outbox.lean::unchecked_sends_what_has_failed` is the
same as a proof.

*What C-13 costs:* one write when a task starts.

*Why this order:* it was needed when changes that were not committed were in the database too. An owner that
hung in between could wake up, lock out its successor and drop committed state
(`Task.lean::other_order_loses_state`). Now they are in the log, and the other order would only be slower.
`protocol.rs::taking_the_producer_first_does_no_harm_any_more` shows it.

*What it costs:* see [16](16-wal.md).
