# 03 Checkpoints

Everything a task does between two checkpoints becomes visible at once, or not at all: its state, its position
in the input, its output, its time and its alarms. This is always on. Readers of an output topic will be able to
look at results before that, see [17](17-early-results.md).

## Steps

1. **Process.** Output goes into an open Kafka transaction, state changes stay in memory.
2. **Stage.** All changes are written to the database of the task as one **redo record**, and are durable.
3. **Commit.** The Kafka transaction with the output and the input offsets. Their metadata has the number of the
   checkpoint and the name of the sub-topology.
4. **Apply**, every 10 checkpoints: the changes are written to the actual keys, and the redo records deleted.

**C-1** (done) The Kafka commit alone decides whether a checkpoint counts. After a crash, redo records of
committed checkpoints are applied, others are dropped.
Checked by `state.rs::recovers_from_a_crash_at_any_point`, `Task.lean::takeover`.

**C-2** (done) The committed output has the results of each input record once, in order.
Checked by `crash.rs::at_every_step_of_a_checkpoint`, `crash.rs::at_random`, `Task.lean::exactly_once`.

**C-3** (done) The actual keys of the database never have changes that are not committed.
Checked by `state.rs::readers_see_committed_state_only`, `Task.lean::reader`.

**C-4** (done) Processing goes on while a checkpoint is written. There is one checkpoint at a time per task.
Checked by `protocol.rs::exactly_once_in_every_interleaving`.

**C-5** (done) An error or crash loses at most the work since the last checkpoint. State that was committed is
never rebuilt from the input.
Checked by `Task.lean::takeover`.

*Why redo records:* writing a key to SlateDB costs several microseconds. Doing that in each checkpoint took half
of all CPU time. Keys that change often are now written once per 10 checkpoints.

*Why no changelog topics:* the database is in object storage already. A new owner opens it instead of reading a
topic from the start.

## Takeover

**C-6** (done) A new owner first opens the database, then takes over the producer, then reads the offsets. After
the first step the old owner cannot write state, after the second one it cannot commit.
Checked by `protocol.rs::exactly_once_in_every_interleaving`, `state.rs::a_new_owner_fences_the_old_one`.

**C-7** (done) So any number of owners at the same time do no harm. A task can move without waiting for its old
owner, and the group membership does not have to be exact.
Checked by `Task.lean::way_forward`.

**C-13** (done) **A new owner works only if the database is still its own.** After it has read the offsets, it
writes something to the database and waits until that is durable. Only then does it process anything. If the
write works, nobody else has opened the database in between, so what it has found there is what was committed.
Proven by `Outbox.lean::sends_what_is_committed`.
Checked by `protocol.rs::exactly_once_in_every_interleaving`, `state.rs::an_owner_that_was_away_does_not_start`.

*Why C-6 is not enough:* an owner A opens the database and then takes long to reach Kafka. Meanwhile B takes
over, commits checkpoint 3 and is locked out by A at Kafka. A reads "checkpoint 3", but under that number it
only knows an attempt that has failed. It cannot commit, so the committed output is right. But until its first
checkpoint fails it would work with wrong state: call services, send early results ([17](17-early-results.md)),
or let a function panic. The simulation has found this. `Outbox.lean::unchecked_sends_what_has_failed` is the
same as a proof.

*What C-13 costs:* one write when a task starts.

*Why this order:* with the database last, an owner that hangs in between can wake up, lock out its successor and
drop committed state. `Task.lean::other_order_loses_state` is the proof,
`protocol.rs::taking_the_producer_first_loses_state` shows it with the real database.

*What it costs:* S3 charges per request, and each task writes an object per checkpoint. 32 tasks at one second
cost about $470 a month. Fewer partitions or a longer interval cost less. [16](16-shared-redo.md) is a draft for
one object for all tasks of an instance.
