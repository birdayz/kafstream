# 14 Repartitioning

**Shelved:** nobody is going to build this now (see [Order of work](README.md#order-of-work)). Until then, a
topic keeps the number of partitions that it was created with.

A topic between two parts of an application, as made by `repartition_by`, gets another number of partitions, and the
state behind it moves along. The application keeps running, and everything stays exactly-once.

*Why it is possible:* the application writes this topic itself, and reads it itself. So there is an exact point
at which each writer changes to another topic. With a topic from outside there is none (R-5).

## What users see

```text
$ kafstream repartition shop
TOPIC          PARTITIONS  STATE    STORES
by-customer             8  41 GB    customers, visitor.seen
by-country              8  12 MB    countries

$ kafstream repartition shop by-customer 32
by-customer: 8 -> 32 partitions
  written by   orders (8 tasks)
  state        41 GB is copied, and the old one deleted at the end
  meanwhile    the application keeps running; at the end, new records for by-customer wait for some seconds

Start? [y/N] y

  copy state       32/32
  switch writers    8/8
  finish old        8/8
  start new        20/32

^C
Still going on. `kafstream repartition shop` shows how far it is.
```

The numbers are made up.

**N-1** (shelved) `kafstream repartition APP TOPIC N` writes down the plan and shows the progress. The work is
done by the instances of the application. So the command can be stopped at any time, and started again to look.
If no instance is running, it happens when one starts. `TOPIC` is the name that `repartition_by` has. Without it, the
command lists what there is, or shows the plan that is being carried out.

`--dry-run` only shows what would happen, `--yes` does not ask, `--no-wait` does not wait for the end, and
`--cancel` gives up (N-4).

*Why a command and not a number in the code:* during an update, two versions of the code run, and each would
want its own number. The number in the code only counts when the topic is created (R-14).

**N-2** (shelved) The command refuses, with the reason, if

- the sub-topology also reads a topic from outside, because all its sources need the same number (M-3). If all
  of them are topics of the application, they change together,
- it has state with `FixedPartitions` (A-44). The command names it,
- another plan is being carried out. There is one at a time for each application.

It recommends a multiple of the old number. Then each new task gets its state from a single old one, and waits
for no other.

## Who does what

There is no coordinator. There are three small state machines, and each step is one write that either happens or
not:

| | States | Where they are |
|---|---|---|
| The plan, one | `preparing`, then `switching`, then gone. Or `cancelled` | `app.json`, with conditional writes |
| Each task that writes to the topic | writes to the old one, then to the new one | metadata of its offsets, in its Kafka transaction |
| Each old task that reads it | reads, then `finished` | the same |
| Each new task | copies, then has started | its first Kafka commit |

New topics, tasks, databases and transactional IDs have a **generation** in their name, such as `by-customer.2`.
So old and new ones can exist at the same time and never get into each other's way.

**N-3** (shelved) **Prepare.** The plan has the old and the new number, and the tasks that write to the topic.
Until it is done, no others are added, even if their source gets more partitions. The new topic is created. New
tasks copy the state of their keys from a checkpoint of the old ones, which go on, but keep all changes in the
log from that checkpoint on.

When all copies are complete, and no old task is more than some seconds behind, an instance changes the plan to
`switching`. If one is behind, the command says which.

A copy from any checkpoint, together with the changes since then, is the same as a copy at the end. Proven by
`Repartition.lean::copy_in_advance`.

**N-4** (shelved) **Cancel.** As long as the plan says `preparing`, it can be cancelled. Then the new topic and
the copies are deleted, and nothing has happened. Of `cancelled` and `switching`, only one can win. After that,
there is only the way forward, and then another plan with the old number. Proven by
`Repartition.lean::cancelled_changes_nothing`.

**N-5** (shelved) **Switch.** Each writing task reads the plan before a checkpoint. If it says `switching`, the
checkpoint also says that the task now writes to the new topic. This is part of its Kafka transaction, so it is
known after a crash, and an older owner cannot commit to the old topic any more. A task without input does the
same, and so does one that cannot process its next record.

**N-6** (shelved) **Finish.** An old task first looks whether all writing tasks have switched. **Then** it asks
for the ends of its partitions. When it has read up to there, its next checkpoint says that it is `finished`,
and has all its state.

It relies on V-A2: when the offsets of a transaction are visible, its records are before the end. The other
order can lose records: one is written and committed between the two questions.
`Repartition.lean::other_order_loses_records` shows it.

**N-7** (shelved) **Start.** A new task waits until all old tasks that had keys of its own are finished. Then it
applies the changes since its copy, and starts with a first commit. If it crashes before that, it begins again.

So a key never has two tasks, and its new records are processed after all old ones. Proven by
`Repartition.lean::one_task_per_key`.

**N-8** (shelved) **Clean up.** When all new tasks have started, the old topic, the old state and the plan are
deleted.

## What it guarantees

**N-9** (shelved) At any moment, and with crashes and several owners at any step:

- Each record is processed once. The records of a key from one writing task stay in order, as in M-6. Proven by
  `Repartition.lean::exactly_once`.
- Once it is `switching`, it can always be completed, as long as the tasks can process their records. Proven by
  `Repartition.lean::way_forward`.

The proof is for any numbers of partitions, more or fewer, for any number of tasks and topics, and for whatever
an application computes for a key. That a single task is exactly-once is another proof (C-2), which this one
builds on.

**N-10** (shelved) The tasks that write never wait. The old tasks go on until they are finished. What waits are
the records that are in the new topic already: from the moment their writer has switched until their new task
has started. That should be some checkpoints, whatever the size of the state, because that is copied before. It
has to be measured.

An old task that cannot process a record, with `OnError::Retry`, holds up the new tasks that need its state.
This is why N-3 waits for tasks that are behind.

**N-11** (shelved) The time of a new task (T-1) starts with the lowest time of the old ones that it comes from.
Alarms (T-9) are state of their key and move with it.

**N-14** (shelved) An `Index` (A-43) is divided by the keys of its entries, like the state of those keys. What
`process` writes to it is part of the proof, because it only depends on the records of the key. What `on_tick`
(T-14) changes is not, and needs a proof of its own before this is built.

**N-12** (shelved) Whoever reads the state from outside (S-10) finds a key in its new task if that has started,
and in its old one otherwise.

**N-13** (shelved) The simulation changes the number of partitions while everything else happens too (V-14).
