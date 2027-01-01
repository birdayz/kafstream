# 17 Early results

This chapter describes the default, exactly once. For the other choice see [21](21-at-least-once.md).

**The first step is built.** The [second one](#second-step-early-through-repartition_by) is planned.

A task sends results **as soon as they exist**, while the transaction is still open, and the checkpoint confirms
them. There is nothing to switch on, only [something to switch off](#why-early-is-the-default). **The
transaction is also the retraction:** if the task crashes, the broker writes an abort into the topic, and what
came before it does not count.

Each reader chooses with its isolation level, from the same topic:

| Reader | When it sees a result | |
|---|---|---|
| `read_committed` | after the checkpoint | exactly once, as today |
| `read_uncommitted` | after some milliseconds | perhaps twice, or one that is taken back |
| `read_uncommitted`, and looks at the markers | after some milliseconds | knows which results are certain, and which ones to take back |

For a table, "some milliseconds" is up to a second (O-44).

It also makes checkpoints cheaper. If nobody waits for them, they can be 10 seconds apart instead of one, which
costs about $100 instead of $470 a month for 32 tasks ([BENCHMARKS.md](../../BENCHMARKS.md)).

## Two kinds of changes

- A **correction** is new knowledge: a late record arrives, or a customer moves to another city (W-14). The old
  value was right when it was sent. The new one is an ordinary result, committed like all others, and every
  reader sees it.
- A result that is **taken back** never counted. The task crashed before the checkpoint that had it. Only those
  see it who read what is not committed.

This chapter is about the second kind only. A correction can be sent early and taken back like any other result.

## Rules

**O-41** (done) `to(topic)` sends at once. The records are part of the same transaction as everything else. Only
the time at which they are sent is another one.
Checked by `early.rs::a_stream_is_sent_at_once`.

**O-42** (done) **Nothing changes for the application.** There is no second producer and no new kind of commit.
So C-1 to C-7 and their proofs hold as they are. All tasks read committed records only, also with
`Guarantee::AtLeastOnce`. The application ignores `Config.fetch.isolation_level`.
Checked by `at_least_once.rs::custom_fetch_still_skips_aborted_records`,
`sim.rs::output_is_correct_after_any_faults`.

**O-43** (done) After a slice (A-51), send what is left in partially filled batches. All tasks of an instance
together send 400 such requests per second at most, so with 8 tasks each one waits 20 ms after a request, and
with 32 tasks 80 ms. After a quiet time the first result does not wait. While two requests of a task are under
way, the next results collect. Full batches of early output can leave during a slice, even in the middle of a
callback (F-4), without waiting for this timer. A `read_uncommitted` reader can see them then. The transaction
still commits only at the checkpoint.
Checked by `early.rs::a_stream_is_sent_at_once`, `functions.rs::sending_waits_if_too_much_is_on_its_way`.

*Why a limit for the instance:* what early results cost depends on the number of requests and hardly on the data
([BENCHMARKS.md](../../BENCHMARKS.md#early-results)). Like this, few tasks are fast, and many are not expensive.

**O-44** (done) **How often a table sends** is either of these:

| | What is sent |
|---|---|
| `table.changes().to(topic)` | every change, at once |
| `table.to(topic)` | the newest value of each key that has changed, at once after a quiet time, then once per second by the clock, and the rest with the checkpoint |
| `table.to(topic).every(duration)` | the same, but whenever the time of the task passes a multiple of the duration (A-31) |

So it no longer depends on how often the state is saved. With checkpoints of one second, there are as many
records as today.

*Why no "with the checkpoint only":* that is a technical setting, about cost and crashes. Who changes it should
not change what readers get. Who wants a value every 10 seconds says so with `every`. *Why the clock and not the
time of the task for the default:* a task that has to catch up goes through hours within seconds, and would send
a value for each second of them.

Checked by `early.rs::a_table_is_sent_once_per_second`,
`sim.rs::a_table_that_forgets_what_it_has_not_sent_is_found`.

**O-45** (done) **Taking back.** An owner of a task that takes over ends the open transaction of the one before
(C-6). The broker then writes an abort into each partition, before anything of the new owner. All records of
that producer ID since its last marker do not count. A commit in the same place says that they do. The epoch in
the marker can be another one than in the records, so only the producer ID counts. Proven by
`Early.lean::markers_tell_everything`.
Checked by `conformance.rs::aborts_take_back_early_records`, `sim.rs::output_is_correct_after_any_faults`.

**O-46** (done) **Repair.** An ordinary client with `read_uncommitted` does not show these markers. So for the
topics of tables, the new owner looks at the end of its partition. For each key with a record that was taken
back it writes the saved value again, before it processes anything. If the table does not have the key, it
writes a deletion. So whoever has seen a total go from 10 to 15 and 22 gets the 10 back, and then 15 and 22 once
more. After each commit, such a reader has exactly the committed value of each key.

- It is written in a transaction of its own, which is aborted. So readers of committed records never notice that
  there was a crash.
- It costs one small request for each topic when a task starts. Only after a crash there is more to read, at
  most what was sent since the last checkpoint.
- A window that is too old is not in the state any more, but its result stays in the topic (W-9). For such a
  key, nothing is written: whoever had it before has repaired it already, and nobody could change it since. The
  store remembers up to which end it has dropped windows, so this is not mixed up with a window that was never
  committed. The simulation has found that it was deleted for such readers after a second crash (seed 161).
- While the brokers cannot be reached, it waits. Only their answer that there is nothing more counts. The
  simulation has found that it once gave up after 5 seconds (seed 9001178).
- Of streams, a reader can see records twice, or some that never come again. There is no value that could be
  written again.
- If several steps write to the same topic, nobody knows whose key it is, and it is not repaired.

Proven by `Early.lean::last_value_is_right`, `Early.lean::gone_is_right`, `Early.lean::gone_has_its_value`.
`Early.lean::without_repair_it_stays_wrong` shows why it is needed.
Checked by `early.rs::after_a_crash_the_saved_value_comes_back`,
`early.rs::a_window_that_is_forgotten_keeps_its_result`,
`early.rs::the_saved_value_also_comes_back_without_a_network`,
`sim.rs::values_that_were_taken_back_and_stay_are_found`, `sim.rs::output_is_correct_after_any_faults`.

*Why processing the input again is not enough:* the second try does not have to write the same keys. A session
has other bounds, or a joined table has the key only for a moment. The value of the first try would stay in the
topic for good. The simulation has found this. It was also possible before there were early results, if a task
crashed right before its commit.

**O-47** (done) **Where somebody else would have to wait, output waits for the checkpoint.** An open transaction
holds up all `read_committed` readers of a partition, also for the records of others (B-9). Behind the operators
only `repartition_by` and `with_key` (A-53) change a key. So if a topic has as many partitions as the task's input, each
task writes to one partition that is its own, and nobody has to wait. Records without a key go there too. These
wait, because many tasks write to the same partitions:

- the topics of `repartition_by` and `group_by`, until the [second step](#second-step-early-through-repartition_by),
- topics that are written with `with_key`,
- topics with another number of partitions than the input,
- topics that several parts of the application write to, and dead letters.

The tables of sessions wait too: a session gets another key with each record, so there would be a lot to delete
again. The results of `closed()` do not wait. The application finds all this out itself.
Checked by `early.rs::output_waits_where_others_would_have_to`, `early.rs::output_with_other_keys_waits_too`,
`early.rs::records_without_a_key_stay_in_their_partition`, `sim.rs::output_is_correct_after_any_faults`.

*Why the reader decides, and not we:* whoever reads committed records gets everything exactly once. Whoever does
not has chosen that.

**O-53** (done) **For readers that cannot deal with it**, `to(topic).confirmed()` sends nothing before the
checkpoint. Even full batches wait for it, also for the topics in O-47. A table can have several topics, some
with it and some without. It is less than `read_committed`: if the task crashes between sending and committing,
somebody can still see what does not count.
Checked by `early.rs::confirmed_output_waits_for_the_checkpoint`,
`functions.rs::confirmed_batches_wait_even_on_failure`.

*Why there is a choice after all:* whoever writes the application often does not control its readers, and the
Java client reads what is not committed if nobody tells it otherwise.

**O-48** (done) With `on_error: Retry` (A-20), a task that fails goes back to its last checkpoint. It can send
uncommitted results again. A local retry checkpoints its first progress before taking more input (A-51), so even
a persistent error need not hold up the records before it. The pause between tries grows from half a second to
10 s until there is a checkpoint.
Checked by `sim.rs::a_function_that_panics_leaves_no_database_behind`.

## Why early is the default

The first draft had `to(topic).early()`. But most of it is nothing that the author of the application could
decide better:

- *Whether results that are not confirmed are good enough* is up to the reader, and Kafka has a setting for it.
- *Whether committed readers get anything later* does not depend on taste, but on who writes to a partition. The
  application knows that itself (O-47).
- *How many records a table sends* is a question of how often, and there is `every(duration)` for that.

Who needs each result once has to read with `read_committed`. That is so today: Kafka never hides records of
open transactions from others, and we have always sent them shortly before the commit. The Java client does not
do it by default, so our documentation has to say it where `to` is explained.

*What it costs:* more and smaller requests to the brokers, if there is little load. With a lot of load the
batches are full anyway. While a checkpoint is being committed, the next transaction cannot begin, so results of
that moment wait until it is done.

## Does Kafka really do this?

Tried on 2026-12-27 with Redpanda 26.3.2 and Apache Kafka 4.4.0, one broker each on the same machine:

| | Redpanda | Kafka |
|---|---|---|
| A record of an open transaction can be read after, p50 / p99 | 0.3 / 2.6 ms | 1.2 / 3.9 ms |
| The abort is in the topic after a takeover | 8 ms | 9 ms |
| The old owner writes after that | `InvalidProducerEpoch` | `InvalidProducerEpoch` |
| It writes to a partition that is not part of the transaction yet | `InvalidProducerEpoch` | `ProducerFenced` |
| A `read_committed` reader sees any of it | no | no |

`conformance.rs::aborts_take_back_early_records` checks it with both (V-5).

*It is what transactions were made for.*
[KIP-98](https://cwiki.apache.org/confluence/display/KAFKA/KIP-98+-+Exactly+Once+Delivery+and+Transactional+Messaging)
says that Kafka Streams "requires speculative execution, where output messages can be read by downstream
processors even before they are committed", and that this motivates `read_uncommitted`.

## Second step: early through `repartition_by`

With the rules above, only the last step is early, and this is what a `repartition_by` costs: the first one still waits
for its checkpoint, because the next one only reads what is committed. So with one `repartition_by` and 10 seconds,
results take about 5 seconds instead of 10. This part takes that away, and comes after the first one is built.

**O-49** (planned) **The steps in between are early too.** A task reads records of a `repartition_by` that are not
committed yet, processes them at once, and sends its own early results. So a result needs milliseconds through
any number of steps.

**O-50** (planned) **A checkpoint only has input that is committed.** A task closes a checkpoint, goes on with
the next one, and commits the first as soon as all input in it is committed. If some of it is aborted, the task
goes back to its last checkpoint. So:

- Readers of committed results still get everything exactly once.
- No checkpoint is ever undone. However many steps there are, each task loses at most what it did since its own
  last one.

**O-51** (planned) **Early only while it is calm.** After an abort, the tasks behind it read only what is
committed, as today, until there was none for a minute. Otherwise a single record that fails again and again
(A-20) would throw back all tasks of the next step each time. Today only its own partition waits.

**O-52** (planned) Going back happens in memory: the changes since the last checkpoint are forgotten, and the
task reads its input again from there. The database stays open. Opening it again takes from 0.2 s to some
seconds.

*Does it tie tasks together?* Yes, more than today. Each task writes to all tasks of the next step, and its
transaction is open all the time. If one dies, the others go on, and their early results too, but none of the
next step can commit until somebody has taken over. Then they do the work since their last checkpoint again.
Today that only happens if a task dies during its checkpoint, or with so much load that its batches are full
before.

*Committed results come later with it, not sooner.* A task can only commit when all tasks that wrote its input
have. Today their transactions are short. What would help is that all tasks take their checkpoints at the same
time.

So unlike the first step, this one is a real choice, and has a setting for the whole application. It is off by
default.

**Before it is built:** a proof that a checkpoint never has input that is aborted later, that nobody goes back
further than to its own last checkpoint, and that there are no dead ends if several steps go back at once. In
the simulation, aborts at every moment and in every step.

## Why not something else

*A producer without transactions* was the first draft of this chapter. There, an old owner that hangs can write
after the new one, and its old value stays the last one in the topic for good. The same try showed that both
brokers accept it. It would also need a version in each record, and a topic of its own.

*A switch for the whole application*, like `at_least_once` in Kafka Streams: then the topics of `repartition_by` would
have records twice as well. A total behind it can be too high after a crash, and **stay** too high. This is the
trade-off in [21](21-at-least-once.md).

*A retraction for each record*, as Flink and others send for changes of tables: we do that where the data itself
changes (W-14). After a crash it is not needed, since one marker takes back everything since the last
checkpoint. And the one who crashed cannot send it anyway.

## Open questions

1. **Do we need a reader that shows the markers?** Ordinary Kafka clients hide them. A small one in this
   repository could give `Early(record)`, `Confirmed` and `TakenBack`. Without it, only the simple use is
   possible, and that covers dashboards.
2. **Postgres:** a table with one row per key could be written early as well. It has no transaction that stays
   open for so long, but it could refuse older versions. That needs a general way for a sink to say that it
   replaces values.
