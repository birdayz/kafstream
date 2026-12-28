# 19 Elasticity

**An instance uses the memory and the CPU that its container has, without any settings.** If somebody changes
that while it runs, it follows, without a restart. Kubernetes can do this since 1.33 ("in-place resize"), and
the Vertical Pod Autoscaler (VPA) does it by itself.

Memory is only a cache for the state (S-3), so more of it makes an instance faster, and less of it slower. It
never changes a result.

## Three parts

| Part | How much | |
|---|---|---|
| Reserve | 20% of the limit, 100 MiB to 1 GiB | always stays free, for sudden peaks |
| The rest | what is measured | Kafka, SlateDB, the user's own code, what the allocator wastes |
| State | everything else, the *budget* | what the stores hold |

In a container with 4 GiB, 820 MiB stay free. If everything else needs 800 MiB, 2.4 GiB are left for the state.

**E-1** (building) **The limit is read again five times per second**, together with the memory in use. It is
`memory.max` of the cgroup, or of one above it if that has less room, also with cgroup v1. Without a container,
it is what others leave free on the machine. `Config::memory` can only make it smaller.
Checked by `machine.rs::the_tightest_limit_counts`, `machine.rs::old_cgroups_and_none_at_all`.

*Why not inotify:* it works for the limits, in Docker and in Kubernetes, and we have tried it. But there are no
events for the memory in use, so somebody has to look anyway. inotify would only be faster by 0.2 seconds.

**E-2** (building) **The stores count, everything else is measured.** A store knows how many entries it has, and
once per second it looks at 100 of them to know how large they are. The rest is what the container uses
(`memory.current` without the pages of files, which Linux can drop) minus what the stores have counted.
Checked by `store.rs::gives_memory_back`.

*Why both:* measuring alone is too slow and does not say what to do. After entries were dropped, the memory
often comes back late, so even more would be dropped. Counting alone does not see what others need. And whatever
a store counts wrong is part of the rest, so the budget is still right.

**E-3** (building) **The budget is the limit without the reserve and the rest.** If others need more, it gets
smaller at once, and if they need less, larger within about 20 seconds. Memory that was given back within the
last 10 seconds is not counted as a need of others. The stores only grow into memory that is free right now,
wherever the numbers come from. Proven by `Memory.lean::growing_is_safe`, `Memory.lean::arrives`.
Checked by `memory.rs::finds_the_budget_and_stays_there`, `memory.rs::a_burst_does_not_get_over_the_limit`.

**E-4** (building) **What was not used for the longest time goes first**, in whatever task or store it is. The
samples of E-2 say when entries were used. From those of all tasks, the instance knows which age is enough to
get below the budget, and each task drops what is older. An entry whose value is not in the database yet is
never dropped. Proven by `Memory.lean::dropping_changes_nothing`.
Checked by `memory.rs::the_oldest_of_all_tasks_go_first`, `store.rs::drops_only_what_the_database_has`,
`store.rs::drops_what_was_not_used_for_long`.

*Why one age for all:* a budget for each task would have to be divided again whenever a task comes or goes, and
a busy task needs more than a quiet one.

**E-5** (building) **Loading at the start (S-4) stops when there is no more room.** The other entries are loaded
when they are needed. A task that has just come may load its part of the budget even if others have used it up:
they drop something then. While it loads, nothing of this task can be dropped (S-5), so if the memory is almost
full, loading ends at once.
Checked by `sim.rs::entries_that_are_dropped_while_others_are_loaded_are_found`,
`sim.rs::output_is_correct_after_any_faults`.

**E-6** (building) **Buffers have a part of the target too**, which is the limit without the reserve: a tenth
for blocks of files, which follows the limit, an eighth for what was fetched from Kafka, and a sixteenth for a
file of each task that is not written yet. For these two, the limit at the start counts.
No test: only seen in measurements.

**E-7** (building) **If dropping is not enough, the instance reads less.** Changes that are not in the database
yet cannot be dropped. So when half of the reserve is used up, tasks write their changes to the database at
once, and process nothing new until a quarter of it is used. If even then nothing gets better, because others
have taken all of the memory, each task still processes 1,000 records in its turn, one task per second.
Heartbeats and transactions go on. Proven by `Memory.lean::something_can_be_done`,
`Memory.lean::everything_is_processed`.
Checked by `sim.rs::a_task_that_waits_for_memory_forever_is_found`,
`sim.rs::output_is_correct_after_any_faults`.

*Why each task has its turn:* at first, one task of all could go on every second. In one of 4,000 runs of the
simulation, it was the same one every time, and another one never got on.

**E-8** (building) **Nothing grows by a large step.** Entries are in pieces of 4,096, and the index has 64 parts
that grow one by one. A table that doubles needs the old and the new one at the same time: with 10M entries,
that was more than a GB within a moment. When entries are gone, the pieces are given back.
Checked by `store.rs::gives_memory_back`, `index.rs::is_like_a_map`.

**E-9** (building) **For a smaller limit, the state makes room before.** Kubernetes only makes a limit smaller
if the container uses less than that, and otherwise tries again later. So an instance that uses its memory would
never get less. If the pod has a file with the limit that it should have, the state gets smaller until there is
room, and then Kubernetes does the rest. Without the file, it works if less than the new limit is in use anyway.
Checked by `memory.rs::makes_room_for_a_smaller_limit`, `machine.rs::the_tightest_limit_counts`.

```yaml
# In the container
volumeMounts: [{ name: podinfo, mountPath: /etc/podinfo }]
# In the pod
volumes:
- name: podinfo
  downwardAPI:
    items: [{ path: memory, resourceFieldRef: { containerName: app, resource: limits.memory } }]
```

*Why only the state:* somebody can wish for less than the process needs without any state. Then Kubernetes never
does it, and it would be wrong to process less because of that.

## With the VPA The VPA looks
at the highest use of memory of each day, adds 15%, and makes that the *request*. The *limit* is moved by the
same factor. It ignores changes of less than 10%. So it can only work if the use of memory says how much is
needed:

- An application that always fills its memory looks as if it needed more, forever.
- An application that never comes near its limit looks as if it had enough.

**E-10** (building) **What was not used for an hour is dropped, even if there is room.** So an instance with too
much memory uses less of it, and the VPA can take some away. Only if it is at least a quarter of what a task
has: once something was dropped, each new key has to be looked for in the database.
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
starts the pod somewhere else, which is a normal takeover. It can do the same when it takes memory away: its
documentation says that a smaller limit is not always possible without a restart.

*What it costs:* a node can promise more memory than it has, if the limits are above the requests. When it runs
out, Kubernetes first stops pods that use more than their request. Whoever does not want that sets the request
equal to the limit, and does without the VPA for memory.

**E-11** (building) **One can see what it does**: a line in the log when the limit changes or nothing new is
read, and in `Stats::snapshot` the limit, the memory in use, the state and its budget, how many entries were
dropped and how long they had not been used, and for how long nothing was read. If that age is only a few
seconds, the instance needs more memory.
No test: only numbers.

## CPU

**E-12** (building) **Not more threads process at the same time than the container has CPUs** (`cpu.max`), which
is looked at together with the memory. There are as many threads as the machine has CPUs, or `Config::threads`,
and those that are too many sleep.
Checked by `world.rs::threads_come_and_go`.

*Why:* with more CPU later, nothing would get faster if the number was fixed. With less, Linux stops all threads
for parts of each 100 ms, also those for the heartbeats.

## More instances or larger ones

Both work, and they answer different questions. More memory for each instance helps if the state that is in use
does not fit. More instances help until there is one for each task. One should not let two autoscalers decide by
the same number: for example, the VPA for memory, and the number of instances by lag.
