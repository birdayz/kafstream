# 09 Operations

## Starting, stopping, scaling

**R-1** (done) To scale, start or stop instances. Tasks are spread evenly, and move only if they have to.
Checked by `assign.rs::moves_only_what_it_must`.

**R-2** (done) Tasks that do not move keep running during a rebalance.
No test: the crash tests go through many rebalances, but do not look at this.

**R-3** (done) An instance that is asked to stop takes a last checkpoint, and brings its databases up to date.
Checked by `crash.rs::at_random`.

**R-4** (done) An instance that dies is noticed after `session_timeout` (10 s). One that comes back with the
same `instance_id` gets its tasks right away.
No test: the crash tests use it, but do not measure the time.

**R-12** (done) If a second process starts with the same `instance_id`, the first one ends with an error.
Checked by `conformance.rs::static_members_come_back_without_a_rebalance`, and by the simulation: an instance
hangs, is replaced, and wakes up again.

*Why:* both used to take the ID from each other forever, and their tasks never got anything done. The simulator
found it (seed 110).

**R-6** (planned) Statistics are available as Prometheus metrics: records, lag, checkpoint times, late records,
state sizes and requests to object storage.

## Changing the number of partitions

A key is in partition `hash % partitions` (M-8). With another number it is in another task, and its state is
not. What can be done about it depends on who writes the topic. All of this is one piece of work for later,
together with other things about how keys are spread over tasks.

**R-5** (planned) If the number of partitions of a source has changed, and its sub-topology has stores, the
application does not start. The error suggests a `key_by` before the state. Without stores, more partitions just
mean more tasks. The order of the records of a key is then lost for a moment, because some are in the old
partition and some in the new one.

*Until it is built:* the application starts, and keys that have moved begin with empty state, without a word. So
do not add partitions to a topic that a store reads directly.

*Why state on a topic from outside cannot simply be moved:* its producers notice the new number at different
times. For a while, records of one key arrive in the old and in the new partition, so two tasks have state for
it.

**R-13** (planned) A topic that the application writes itself (A-12) can get another number of partitions, with
`kstreams repartition` (R-9). The tasks that write to it switch to a new topic at a checkpoint. The tasks that
read it finish the old one, and their state is divided among the new tasks by the hash of the key. State that is
shared by a partition (A-36) cannot be divided, so the command refuses to do it unless that state is built
again.

**R-14** (open) How many partitions such a topic has at first. Today as many as its source, so a small input
topic limits the number of tasks for good. More would be better, once a task does not cost requests of its own
(C-8).

## Command line

The `kstreams` command only needs access to the object storage, and to Kafka for the lag. It can be used while
the application runs.

| Command | What it does | |
|---|---|---|
| `apps` | Lists applications | done |
| `show APP` | Topology, stores, tasks, their checkpoints and lag | done |
| `get APP STORE KEY` | One entry | done |
| `scan APP STORE [--prefix P] [--top FIELD]` | Entries, as a table or JSON lines | done |
| `sql APP QUERY` | SQL over all stores of an application | planned |
| `reset APP` | Forgets offsets and state, to process everything again | planned |
| `repartition APP N` | Moves the state to a new number of partitions | planned |

**R-7** (done) Keys and values are shown and parsed by their types. Keys with several parts are written with `/`
in between.
Checked by `key.rs::tools_can_show_and_parse_keys`.

**R-8** (planned) Every command has `--output json`, with a stable format. Commands that delete something ask
first, or need `--yes`.

**R-9** (planned) `reset` and `repartition` refuse to work while an instance is running.

## Skill for coding agents

**R-10** (planned) The repository has a skill, `skills/kstreams/SKILL.md`, which teaches agents to build
applications with this library. It covers:

- how to choose keys, stores, windows and joins, with a complete example for each
- how to test with `TestDriver`, and that each topology gets such tests
- how to run it locally, and how to look into it with the `kstreams` command
- what goes wrong most often, and how to find out: missing `key_by`, late records, changed types
- what is not supported

**R-11** (planned) All code in the skill is compiled and run by the tests of this repository, so it cannot get
out of date.
