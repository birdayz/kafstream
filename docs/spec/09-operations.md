# 09 Operations

## Starting, stopping, scaling

**R-1** (done) To scale, start or stop instances. By default (`Assignor::Sticky`), each gets the same number
of tasks, give or take one, in total and per sub-topology. It keeps its tasks where the quotas allow.
Checked by `assign.rs::moves_only_what_it_must`.

**R-20** (done) `Config::assignor` can instead be `Assignor::Weighted { weights }`. A weight is the cost
of **one task** of a named sub-topology (M-1). For example, a single partition of `catalog` may need as much
work as twenty partitions of `orders`. Unlisted tasks weigh one. Balance total weight, not counts: take the
heaviest tasks first. Within a weight, give each sub-topology its own quotas: place its tasks on the least
loaded instance, preferring fewer tasks of that sub-topology when tied, then more tasks it can keep, then the
first by member ID. Fill those quotas with tasks already there first. This is a heuristic, not a promise of
optimal packing. For the same tasks and members, feeding the result back gives the same plan.

`Config::from_env` reads `KSTREAMS_ASSIGNOR` (`sticky` by default, or `weighted`). Only `weighted` takes
and requires `KSTREAMS_ASSIGNOR_WEIGHTS`, a nonempty JSON object like `{"catalog":20}`. Reject unknown
strategies, malformed settings, empty or repeated names, zero or non-`u32` weights, and at startup or in an
offline `Assignor::assign` call, unknown names.
Proven by `Assignment.lean::weighted_step` (the load spread never exceeds the largest task).
Checked by `assign.rs::weighing_tasks_keeps_heavy_ones_apart`,
`assign.rs::equal_weight_sub_topologies_are_spread_individually`,
`assign.rs::settings_are_checked_and_identify_the_protocol`, `assignor.rs::assignor_from_env`,
`assignment.rs::weighted_and_custom_strategies_control_placement`.

**R-21** (done) `Assignor::Custom` takes a `TaskAssignor` with its own settings. The leader calls it
with the tasks and the members' previous holdings. It must be deterministic and give every task to exactly
one member. Check this for every strategy, including that the members are exactly those in the group, even
the ones with no tasks. On failure send everyone an error instead of a partial plan. The error sent to each
member is at most 1 KiB of JSON. The leader logs the full cause if it does not fit. On receiving an assignment
error, stop the application and finish leaving the group as on a normal stop. Static members keep their
assignment until the session expires. A rebalance can replace the decision before a member receives it.
That member can then process a new assignment. An error is not a group-wide shutdown (R-16, R-18).

Members must agree on strategy **and settings**, even on a static restart (R-4). Each offers exactly one
Kafka group protocol name. Sticky keeps `kstreams-1` and the existing JSON arrays of tasks in both directions,
so it can roll with the previous release. Other strategies have distinct, versioned names containing the
sorted weight map or the custom strategy's nonempty, stable ID. A custom ID must identify its implementation,
version and settings, and contain no secrets. Reject names over 32767 bytes. To change strategy or settings,
stop all instances and wait for the group to empty (including static members' session timeout) before starting.

*Why:* the coordinator checks the protocol even when it hands back an old assignment without asking the leader.
Checking the metadata on the leader alone would miss this case.
Proven by `Assignment.lean::exact_coverage`, `Assignment.lean::reuse`.
Checked by `assign.rs::a_custom_assignor_must_cover_the_group_and_tasks_exactly`,
`app.rs::sticky_speaks_the_original_protocol_and_bad_plans_fail_every_member`,
`assignment.rs::static_restart_cannot_change_the_assignor`, `assignment.rs::bad_plans_and_errors_stop_both_applications`,
`assignment.rs::a_failed_dynamic_member_leaves_before_returning`.

**R-2** (done) Tasks that do not move keep running during a rebalance.
No test: the crash tests go through many rebalances, but do not look at this.

**R-3** (done) An instance that is asked to stop takes a last checkpoint, and brings its databases up to date.
Checked by `crash.rs::at_random`.

**R-4** (done) An instance that dies is noticed after `session_timeout` (45 s). One that comes back with the
same `instance_id` and matching assignor settings gets its tasks back without waiting for the timeout.
Checked by `assignment.rs::static_restart_cannot_change_the_assignor` (restart before the session timeout).

**R-12** (done) If a second process joins with the same `instance_id` and matching assignor settings, the first
one ends with an error. If the strategy or settings differ, the group rejects the newcomer instead (R-21).
Checked by `conformance.rs::static_members_come_back_without_a_rebalance`, and by the simulation: an instance
hangs, is replaced, and wakes up again.

*Why:* both used to take the ID from each other forever, and their tasks never got anything done. The simulator
found it (seed 110).

**R-16** (done) **An instance that loses its membership goes on.** Its tasks only stop when the group gives them
to somebody else, or when a new owner has locked them out. Until then, it joins again in the background. Any
number of owners do no harm (C-7).
Checked by `conformance.rs::a_forgotten_member_keeps_its_assignment`,
`sim.rs::output_is_correct_after_any_faults`.

**R-18** (done) After an error, a task only starts again when the group has confirmed that it is still its own.
It asks for that right away, with a heartbeat. Otherwise two instances could take a task from each other
forever.

So after the last decision of the group, there is a limited number of takeovers, and then the right instance has
the task. Proven by `Ownership.lean::fight_ends`, `Ownership.lean::right_one_wins`,
`Ownership.lean::never_abandoned`. `Ownership.lean::stubborn_ones_fight_forever` shows what happens without
asking.
Checked by `sim.rs::output_is_correct_after_any_faults`.

**R-17** (done) Slow code does not lead to a rebalance: heartbeats go out between two slices, and on every
thread that is free. Only if functions block all threads for longer than `session_timeout`, others get the tasks
(H-1). It is 45 s by default, as in Kafka. A machine that is overloaded for some seconds then keeps its tasks.
A restart with the same `instance_id` and matching assignor settings can reuse the assignment (R-4).
No test: the simulation has one thread. With a real broker, functions that blocked both of two threads for 20 s
did no harm to the only instance.

**R-19** (done) **An instance whose clock is wrong says so.** When it starts, it compares its clock with that of
the object storage. From 5 seconds on, there is a warning in the log. A clock that is ahead by more than
`idle_after` makes records late that are not (T-3). One that is behind only makes results come later.
Checked by `layout.rs::a_wrong_clock_is_noticed`.

*Why only a warning:* nobody knows which of the two clocks is wrong. If it is that of the storage, no instance
could start.

**R-15** (planned) If a task has input but has not finished a slice (A-51) for 5 minutes, that is visible in the
statistics and in the log. It is only started again if the configuration says so, because slow code looks the
same as code that hangs.

*Why it needs a rule:* the membership in the consumer group does not depend on the processing, so nobody else
notices.

**R-6** (done) Records, lag, checkpoint times, late records, state sizes and requests to object storage are
available as metrics, through OpenTelemetry. See [20 Telemetry](20-telemetry.md).
Checked by `telemetry.rs::an_application_can_be_watched`.

## Changing the number of partitions

A key is in partition `hash % partitions` (M-8). With another number it is in another task, and its state is
not. What can be done about it depends on who writes the topic.

**R-5** (done) If the number of partitions of a source has changed, and its sub-topology has stores, the
application does not start. The error names the store and both numbers, and says what can be done: go back to
the old number, give the store a new name to start with an empty one, or put a `repartition` before the state. The
number is remembered for each store that any version has had, also if a version in between did not have it.

Without stores, more partitions just mean more tasks. The order of the records of a key is then lost for a
moment, because some are in the old partition and some in the new one.
Checked by `layout.rs::state_keeps_its_number_of_partitions`.

*What it does not see:* an application that is running looks at the number only when it starts. Until then,
nobody reads the new partitions. Nothing is lost if it is started again before Kafka deletes the records.

*Why state on a topic from outside cannot simply be moved:* its producers notice the new number at different
times. For a while, records of one key arrive in the old and in the new partition, so two tasks have state for
it.

**R-13** (shelved) A topic that the application writes itself (A-12) can get another number of partitions while
the application runs. How is in [14](14-repartitioning.md).

**R-14** (done) **The topic of a `repartition` can get its own number of partitions when it is created:**

```rust
orders.repartition("by-customer", |o| o.customer.clone()).partitions(32)
```

Without it, the topic has as many as its source. So a small input topic would limit the number of tasks for
good.

- The number only counts when the topic is created. If the topic already has another one, it stays, and a
  warning names both numbers. *Why no error:* during an update, two versions of the code run, and each may have
  its own number. To change it later is shelved (R-13).
- If the sub-topology has several sources, all need the same number (M-3). If they do not have it, the
  application does not start.
- It has to come directly after `repartition`, or the application does not start.

Checked by `partitions.rs::repartition_sets_the_partition_count_at_creation`,
`partitions.rs::an_existing_topic_stays_as_it_is`, `partitions.rs::partitions_only_after_repartition`,
`sim.rs::output_is_correct_after_any_faults`.

*What it costs:* each partition is a task, with a database and a transaction of its own, and an object per
checkpoint ([03](03-checkpoints.md)).

## Command line

The `kafstream-cli` package builds the `kafstream` command. It only reads and can be used while the application
runs. It needs access to the object storage. With Kafka (`--brokers`) it has everything that is committed (C-19),
and knows the lag. Without, the state can be a minute old, and it says so.

| Command | What it does | |
|---|---|---|
| `apps` | Lists applications | done |
| `show APP` | Topology, stores, tasks, their checkpoints and lag | done |
| `get APP STORE KEY` | One entry | done |
| `scan APP STORE [--prefix P] [--top FIELD]` | Entries, as a table or JSON lines | done |
| `sql APP QUERY` | SQL over all stores of an application | planned |
| `reset APP` | Forgets offsets and state, to process everything again | planned |
| `repartition APP TOPIC N` | Another number of partitions for a topic of the application, while it runs ([14](14-repartitioning.md)) | shelved |

**R-7** (done) Keys and values are shown and parsed by their types. Keys with several parts are written with `/`
in between. For queue maps (J-15), `get` looks across partitions for the key shown by `scan`: `key` for
positions, `key/position` for entries and matches, `turn/key` for ready rows. Only the original key determines
the task. Split off the position or turn before parsing the original key, so a string containing `/`
or a window over a multi-part key keeps its usual spelling. The original key must itself be parseable.
For example, `/` inside a field of a tuple of strings is ambiguous: `scan` does not escape separators.
`scan` shows `match`, `time`, `headers`, `value` for entries and
`end`, `value` for matches. `--top` ranks by an outer field such as `time` or `end`, not by fields of a
protobuf message inside `value`.
Checked by `key.rs::tools_can_show_and_parse_keys`, `main.rs::get_finds_queue_rows_by_their_scan_keys`,
`main.rs::queue_keys_keep_the_whole_window` and `main.rs::scan_shows_and_ranks_queue_fields`.

**R-8** (planned) Every command has `--output json`, with a stable format. Commands that delete something ask
first, or need `--yes`.

**R-9** (planned) `reset` refuses to work while an instance is running.

## Skill for coding agents

**R-10** (planned) The repository has a skill, `skills/kafstream/SKILL.md`, which teaches agents to build
applications with this library. It covers:

- how to choose keys, stores, windows and joins, with a complete example for each
- how to test with `TestDriver`, and that each topology gets such tests
- how to run it locally, and how to look into it with the `kafstream` command
- what goes wrong most often, and how to find out: missing `repartition`, late records, changed types
- what is not supported

**R-11** (planned) All code in the skill is compiled and run by the tests of this repository, so it cannot get
out of date.
