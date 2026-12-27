# 17 Early results

**Planned:** no code yet.

Today a task collects its output and sends it with the checkpoint. So nobody can see a result before that. From
then on it sends results **as soon as they exist**, while the transaction is still open, and the checkpoint
confirms them. There is nothing to switch on. **The transaction is also the retraction:** if the task crashes,
the broker writes an abort into the topic, and what came before it does not count.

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

**O-41** (planned) `to(topic)` sends at once. The records are part of the same transaction as everything else.
Only the time at which they are sent is another one.

**O-42** (planned) **Nothing changes for the application.** There is no second producer and no new kind of
commit. So C-1 to C-7 and their proofs hold as they are. In this first step, all tasks still read committed
records only.

**O-43** (planned) Records are sent after each slice (A-51), when its records are completely done. While a
request to a broker is under way, the next ones collect, and there is a short pause between two requests of a
task, of 20 ms or whatever the measurements say. So with little load a result leaves after some milliseconds,
and with a lot of load the batches get bigger.

**O-44** (planned) **How often a table sends** is either of these:

| | What is sent |
|---|---|
| `table.changes().to(topic)` | every change, at once |
| `table.to(topic)` | the newest value of each key that has changed, once per second by the clock, and the rest with the checkpoint |
| `table.to(topic).every(duration)` | the same, but whenever the time of the task passes a multiple of the duration (A-31) |

So it no longer depends on how often the state is saved. With checkpoints of one second, there are as many
records as today.

*Why no "with the checkpoint only":* that is a technical setting, about cost and crashes. Who changes it should
not change what readers get. Who wants a value every 10 seconds says so with `every`. *Why the clock and not the
time of the task for the default:* a task that has to catch up goes through hours within seconds, and would send
a value for each second of them.

**O-45** (planned) **Taking back.** An owner of a task that takes over ends the open transaction of the one
before (C-6). The broker then writes an abort into each partition, before anything of the new owner. All records
of that producer ID since its last marker do not count. A commit in the same place says that they do. The epoch
in the marker can be another one than in the records, so only the producer ID counts.

**O-46** (planned) An ordinary client with `read_uncommitted` does not show these markers. Its user sees, only
after a crash, an error or a move of a task:

- the same result twice, or a total that goes from 3 to 5, back to 4, and to 5 again.
- With several input topics, the numbers in between can be different ones the second time.

In the end, the last value of each key is right, because the same input is processed again, and an old owner
cannot write any more. The exception is a new version of the application that does not write that key at all.

**O-47** (planned) **Where somebody else would have to wait, output waits for the checkpoint as today.** An open
transaction holds up all `read_committed` readers of a partition, also for the records of others (B-9). Behind
the operators only `key_by` changes a key. So if a topic has as many partitions as the task's input, each task
writes to one partition that is its own, and nobody has to wait. These wait, because many tasks write to the
same partitions:

- the topics of `key_by` and `group_by`, until the [second step](#second-step-early-through-key_by),
- topics with another number of partitions than the input,
- topics that several parts of the application write to, and dead letters,
- records without a key.

The application finds this out itself, and says at the start which topics wait.

**O-48** (planned) With `on_error: Retry` (A-20), a task that fails goes back to its checkpoint again and again,
and sends the records before the error each time. Each try ends with an abort. The pause between two tries gets
longer, up to 10 s.

## Why there is no switch

The first draft had `to(topic).early()`. But there is nothing for the author of the application to decide:

- *Whether results that are not confirmed are good enough* is up to the reader, and Kafka has a setting for it.
- *Whether committed readers get anything later* does not depend on taste, but on who writes to a partition. The
  application knows that itself (O-47).
- *How many records a table sends* is a question of how often, and there is `every(duration)` for that.

Who needs each result once has to read with `read_committed`. That is so today: Kafka never hides records of
open transactions from others, and we have always sent them shortly before the commit. The Java client does not
do it by default, so our documentation has to say it where `to` is explained.

*What it costs:* more and smaller requests to the brokers. This has to be measured before it becomes the
default. While a checkpoint is being committed, the next transaction cannot begin, so results of that moment
wait until it is done.

## Does Kafka really do this?

Tried on 2026-12-27 with Redpanda 26.3.2 and Apache Kafka 4.4.0, one broker each on the same machine:

| | Redpanda | Kafka |
|---|---|---|
| A record of an open transaction can be read after, p50 / p99 | 0.3 / 2.6 ms | 1.2 / 3.9 ms |
| The abort is in the topic after a takeover | 8 ms | 9 ms |
| The old owner writes after that | `InvalidProducerEpoch` | `InvalidProducerEpoch` |
| It writes to a partition that is not part of the transaction yet | `InvalidProducerEpoch` | `ProducerFenced` |
| A `read_committed` reader sees any of it | no | no |

This becomes a conformance test before anything is built (V-5).

*It is what transactions were made for.*
[KIP-98](https://cwiki.apache.org/confluence/display/KAFKA/KIP-98+-+Exactly+Once+Delivery+and+Transactional+Messaging)
says that Kafka Streams "requires speculative execution, where output messages can be read by downstream
processors even before they are committed", and that this motivates `read_uncommitted`.

## Before it is built

- **Proof** (V-1): a reader that looks at the markers has exactly the committed records and those of the open
  transaction, whichever owners are still running. One that does not has the right last value of each key in the
  end.
- **Simulation:** both kinds of readers with random faults. A planted bug that ignores the aborts has to be
  found.
- **Measurement:** the time until a result can be read, and what the smaller batches cost the broker. The goal
  without `key_by` is less than 100 ms at the median, whatever the interval.

## Second step: early through `key_by`

With the rules above, only the last step is early, and this is what a `key_by` costs: the first one still waits
for its checkpoint, because the next one only reads what is committed. So with one `key_by` and 10 seconds,
results take about 5 seconds instead of 10. This part takes that away, and comes after the first one is built.

**O-49** (planned) **The steps in between are early too.** A task reads records of a `key_by` that are not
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

*A switch for the whole application*, like `at_least_once` in Kafka Streams: then the topics of `key_by` would
have records twice as well. A total behind it would be too high after a crash, and would **stay** too high.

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
