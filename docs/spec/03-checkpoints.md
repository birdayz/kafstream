# 03 Checkpoints

Everything a task does between two checkpoints becomes visible at once, or not at all: its state, its position
in the input, its output, its time and its alarms. This is always on. There is no at-least-once mode.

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

*Why this order:* with the database last, an owner that hangs in between can wake up, lock out its successor and
drop committed state. `Task.lean::other_order_loses_state` is the proof,
`protocol.rs::taking_the_producer_first_loses_state` shows it with the real database.

## One redo object per instance

**C-8** (planned) All tasks of an instance write their redo records into one object per checkpoint interval. The
offset metadata of a task names the object and the range in it.

**C-9** (planned) An object is deleted when all tasks in it have applied its changes durably. A task may have
moved in the meantime, so what counts is what its database says, not what the instance remembers that wrote the
object.

**C-10** (planned) Rules C-1 to C-7 hold as before. SlateDB does not protect these objects against an old owner,
and does not have to: an object counts only if a committed offset names it, and C-6 takes the right to commit
away from the old owner. The Lean model gets this variant before the code does.

**C-11** (planned) With one object per instance, the default interval is **250 ms**. An object is written when
the interval is over or enough changes have piled up, whichever comes first, and none if nothing has changed.
While one is being written, the next one collects. So under load, or when the storage is slow, objects get
bigger and not more frequent.

**C-12** (planned) A task never waits for another one. The object has the changes of all tasks that are ready,
the others are in the next one. Each task still commits its own Kafka transaction once the object is durable.

*What it costs:* 4 objects per second and instance, about $52 a month at S3 prices, for any number of tasks.
Without C-8, 32 tasks would cost about $1,900. The number of Kafka transactions also grows by four: with 32
tasks, 128 per second, each with a marker in every partition it has written to. It has been measured: without
`key_by` 250 ms is fine, with it the transactions are too many (B-9). So this has to be solved before 250 ms
becomes the default. WarpStream uses the same 250 ms for the same reason.

*Why:* today each task writes an object per checkpoint. 32 tasks at one second cost about $470 a month in
requests, one object for all about $13. And checkpoints several times per second become affordable.
