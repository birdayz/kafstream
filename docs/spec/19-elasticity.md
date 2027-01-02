# 19 Elasticity

**An instance uses the memory and the CPU that its container has, without any settings.** If it gets more while
it runs, it uses that, without a restart. Kubernetes can do this since 1.33 ("in-place resize"), and the
Vertical Pod Autoscaler (VPA) does it by itself.

Memory is only a cache for the state (S-3), so more of it makes an instance faster, and less of it slower. It
never changes a result.

## Three parts

| Part | How much | |
|---|---|---|
| Reserve | 20% of the limit, 100 MiB to 1 GiB | always stays free, for sudden peaks |
| The rest | what is measured | Kafka, SlateDB, the user's own code, what the allocator wastes |
| State | everything else, the *budget* | what the stores hold |

In a container with 4 GiB, 820 MiB stay free. If everything else needs 800 MiB, 2.4 GiB are left for the state.

**E-1** (done) **The limit is read again five times per second**, together with the memory in use. It is
`memory.max` of the cgroup, or of one above it if that has less room, also with cgroup v1. Without a container,
it is what others leave free on the machine. `Config::memory` can only make it smaller.
On macOS, count the process's current physical footprint, not its peak. Add the free and inactive pages
as an estimate of the room left, at most physical RAM in total. If the footprint is unavailable, count what
the stores hold instead. If host statistics are unavailable, assume a limit of 2 GiB. A positive configured
limit still caps either estimate, even when the process already exceeds it.
Checked by `machine.rs::the_tightest_limit_counts`, `machine.rs::old_cgroups_and_none_at_all`,
`machine.rs::mac_memory_caps_and_missing_samples`, `macos.rs::reads_this_process`.

*Why not inotify:* it works for the limits, in Docker and in Kubernetes, and we have tried it. But there are no
events for the memory in use, so somebody has to look anyway. inotify would only be faster by 0.2 seconds.

**E-2** (done) **The stores count, everything else is measured.** A store knows how many entries it has, and
once per second it looks at 100 of them to know how large they are. The rest is what the container uses
(`memory.current` without the pages of files, which Linux can drop) minus what the stores have counted.
Checked by `store.rs::gives_memory_back`.

*Why both:* measuring alone is too slow and does not say what to do. After entries were dropped, the memory
often comes back late, so even more would be dropped. Counting alone does not see what others need. And whatever
a store counts wrong is part of the rest, so the budget is still right.

**E-3** (done) **The budget is the limit without the reserve and the rest.** If others need more, it gets
smaller at once, and if they need less, larger within about 20 seconds. Memory that was given back within the
last 10 seconds is not counted as a need of others. The stores only grow into memory that is free right now,
wherever the numbers come from. Proven by `Memory.lean::growing_is_safe`, `Memory.lean::arrives`.
Checked by `memory.rs::finds_the_budget_and_stays_there`, `memory.rs::a_burst_does_not_get_over_the_limit`.

**E-4** (done) **To make room, drop the least recently used entries first**, across all tasks and stores.
The samples of E-2 say when entries were used. From those of all tasks, the instance knows which age is enough to
get below the budget, and each task drops what is older. An entry whose value is not in the database yet is
never dropped. Proven by `Memory.lean::dropping_changes_nothing`.
Checked by `memory.rs::the_oldest_of_all_tasks_go_first`, `store.rs::drops_only_what_the_database_has`,
`store.rs::drops_what_was_not_used_for_long`.

*Why one age for all:* a budget for each task would have to be divided again whenever a task comes or goes, and
a busy task needs more than a quiet one.

**E-15** (done) **Free the slots of drained keys in a partition map** (F-3) without waiting for memory pressure
or the age limit. Between slices, start at the first key in the ordered index and free up to 4,096 slots per
store. Stop at the end of the empty prefix or at the first live entry, uncheckpointed change or deletion that
the database has not yet applied. Do nothing during the initial scan (S-5) or while keys are waiting to load.
Reclaiming a deletion leaves the store's known ranges and completeness intact.
Proven by `Memory.lean::reclaiming_deletions`. Checked by `store.rs::reclaims_only_applied_deletions`,
`store.rs::reclaims_one_segment_at_a_time`, `ticks.rs::drained_reminders_release_memory`.

**E-5** (done) **Loading at the start (S-4) stops when there is no more room.** The other entries are loaded
when they are needed. A task that has just come may load its part of the budget even if others have used it up:
they drop something then. While it loads, nothing of this task can be dropped (S-5), so if the memory is almost
full, loading ends at once.
Checked by `sim.rs::entries_that_are_dropped_while_others_are_loaded_are_found`,
`sim.rs::output_is_correct_after_any_faults`.

**E-6** (done) **Buffers have a part of the target too**, which is the limit without the reserve: a tenth for
blocks of files, which follows the limit, a thirty-second for each round of what is fetched from Kafka, and for
files that are not written yet a sixteenth of what is left after the 300 MB that a process needs anyway. The
files of a task have their part of that, at most 16 MB, and there can be three of them. Their size is what fits
the limit when a task starts. Changes that a new owner would have to read again are at most as much: after that,
they are written to the database.

*Why not simply larger files:* they are cheaper, because there are fewer of them. But with a twenty-fourth of
the target, a pod with 512 MB was killed. With a sixty-fourth, requests cost 55% more than necessary with 3 GB.

What a task has just written is not put into the cache for blocks, because it is in memory anyway.
No test: only seen in measurements.

**E-13** (done) **Tasks start one after the other if there is little memory.** A task that starts reads the
changes that the last owner has not finished, and has them in memory about six times. One can always start, and
others as long as there are 64 MB for each of them.
Checked by `memory.rs::one_can_always_start`.

*Why:* in the first test with Kubernetes, pods with 512 MB were killed again and again within seconds, before
they had any state.

**E-7** (done) **If dropping is not enough, the instance reads less.** Changes that are not in the database yet
cannot be dropped. So when a quarter of the reserve is used up, tasks write their changes to the database at
once, and process nothing new until none of it is used. If even then nothing gets better, because others have
taken all of the memory, each task still processes 1,000 records in its turn, one task per second. Heartbeats
and transactions go on.

Without input, count a round of built-in ticks against the same 1,000 records. Use the batch limit (W-10), not a
whole turn for each batch if the limit is smaller. A round with a processor's `on_tick` still takes a whole
turn: only the processor knows how much work it does. Advancing time without running a tick costs nothing.

Proven by `Memory.lean::small_batches_share_a_turn`, `Memory.lean::something_can_be_done`,
`Memory.lean::everything_is_processed`.
Checked by `ticks.rs::small_batches_share_a_turn`, `sim.rs::a_task_that_waits_for_memory_forever_is_found`,
`sim.rs::output_is_correct_after_any_faults`.

*Why each task has its turn:* at first, one task of all could go on every second. In one of 4,000 runs of the
simulation, it was the same one every time, and another one never got on.

**E-14** (done) **Not more than a fiftieth of the target is unsaved**, of all tasks together. If it is more,
those with more than their part of it take a checkpoint at once, up to ten per second, and all go on when there
is less.
Checked by `memory.rs::only_those_with_much_to_save_do_it`, `sim.rs::output_is_correct_after_any_faults`.

*Why:* until a change is a file in object storage, it needs several times its size, mostly for what SlateDB
notes about each entry. With fast input, that filled 512 MB within half a second, before anybody could measure
it.

**E-8** (done) **Nothing grows by a large step.** Entries are in pieces of 4,096, and the index has 64 parts
that grow one by one. A table that doubles needs the old and the new one at the same time: with 10M entries,
that was more than a GB within a moment. When entries are gone, the pieces are given back.
Checked by `store.rs::gives_memory_back`, `index.rs::is_like_a_map`.

**E-9** (done) **Only more memory is supported while it runs, not less.** For less, start the instance again
with the new limit. If somebody makes the limit smaller anyway, the state follows, but files that are being
written keep the size that they had. So with a lot of input Linux may kill the instance. Then it starts again
with the right sizes, and no data is lost.
No test: it is not supported.

*Why:* we had built it. Each task had to open its database again with smaller buffers, because SlateDB cannot
change them while it is open. That was more code in the most delicate place than it is worth, and most people
make a limit smaller with a deployment anyway.

## With the VPA

The VPA looks at the highest use of memory of each day, adds 15%, and makes that the *request*. The *limit* is
moved by the same factor. It ignores changes of less than 10%. So it can only work if the use of memory says how
much is needed:

- An application that always fills its memory looks as if it needed more, forever.
- An application that never comes near its limit looks as if it had enough.

**E-10** (done) **What was not used for an hour is dropped, even if there is room.** So an instance with too
much memory uses less of it, and one sees that. Only if it is at least a quarter of what a task has: once
something was dropped, each new key has to be looked for in the database.
Checked by `store.rs::drops_what_was_not_used_for_long`.

**The limit has to be 1.5 times the request**, so that the use can become higher than the request. Otherwise the
VPA never sees that more is needed. Calculated from the rules above, for an application that needs 4 GB and
starts with a request of 1 GB:

| Limit / request | Request after some steps | Limit | |
|---|---|---|---|
| 1 | 1 GB | 1 GB | stays there, far too little |
| 1.5 | 4.6 GB, after 5 steps | 6.9 GB | has what it needs |

```yaml
# Pod
resources:
  requests: { memory: 1Gi, cpu: "1" }
  limits:   { memory: 1536Mi }
# VerticalPodAutoscaler
updatePolicy:
  updateMode: InPlaceOrRecreate   # Or InPlace, which never restarts, but is newer.
resourcePolicy:
  containerPolicies:
  - containerName: app
    minAllowed: { memory: 512Mi }
    maxAllowed: { memory: 16Gi }  # Always set it: this is what it can cost.
```

The pod must not have `resizePolicy: RestartContainer` for memory. If the node has no room, `InPlaceOrRecreate`
starts the pod somewhere else, which is a normal takeover.

The VPA does not take memory away that is in use: it goes by the highest use of the last days, and Kubernetes
checks the use again. But after some quiet days it can, and that is not supported (E-9). So `minAllowed` should
be what the application needs when it is busy.

*What it costs:* a node can promise more memory than it has, if the limits are above the requests. When it runs
out, Kubernetes first stops pods that use more than their request. Whoever does not want that sets the request
equal to the limit, and does without the VPA for memory.

**E-11** (done) **One can see what it does**: a line in the log when the limit changes or nothing new is read,
and in `Stats::snapshot` the limit, the memory in use, the state and its budget, how many entries were dropped
and how long they had not been used, and for how long nothing was read. If that age is only a few seconds, the
instance needs more memory.
No test: only numbers.

## CPU

**E-12** (done) **Not more partitions are processed at the same time than the container has CPUs** (`cpu.max`),
which is looked at together with the memory. There are as many workers as the machine has CPUs, or
`Config::threads` (H-3). If that are too many, some of them do nothing for a while.
On macOS, use the available parallelism (four if unknown). Report cumulative user and system CPU time in
seconds with zero cgroup throttling, or omit the sample if the process counters are unavailable.
Checked by `scheduler.rs::cpus_come_and_go`, `macos.rs::reads_this_process`.

*Why:* with more CPU later, nothing would get faster if the number was fixed. With less, Linux stops all threads
for parts of each 100 ms, also those for the heartbeats.

## More instances or larger ones

Both work, and they answer different questions. More memory for each instance helps if the state that is in use
does not fit. More instances help until there is one for each task. One should not let two autoscalers decide by
the same number: for example, the VPA for memory, and the number of instances by lag.
