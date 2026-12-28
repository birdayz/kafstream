# 19 Elasticity

**An instance uses the memory and the CPU that its container has, without any settings.** If somebody changes
that while it runs, it follows, without a restart. Kubernetes can do this since 1.33 ("in-place resize"), and
the Vertical Pod Autoscaler (VPA) does it by itself.

Memory is only a cache for the state (S-3), so more of it makes an instance faster, and less of it slower. It
never changes a result.

Nothing of this is built. All numbers here are first guesses until they are measured.

## Memory

**E-1** (planned) **A new limit is seen at once.** The limits are files, so inotify tells us when somebody
writes a new one. They are also read again every second, together with the memory in use (E-2), in case an event
does not come. The limit is the smallest of: `memory.max` of the cgroup and of all above it, the memory of the
machine, and `Config::memory`, if that is set. With cgroup v1 the file has another name.

*Tried* with Docker, cgroup v2 and Linux 7.2: a process in the container gets the event within 50 ms after
`docker update`, for `memory.max` and `cpu.max`. Not tried with Kubernetes, or where containers have another
kernel, such as gVisor. That is why there is the second way.

**E-2** (planned) **What counts is what the container really uses**, not a sum of what we know about:
`memory.current` without the file pages that Linux can drop at any time. Without a cgroup, it is the memory of
the process.

*Why:* entries are any Rust types, so nobody knows their size. The measurement has everything in it: large
values, buffers, SlateDB, memory that the allocator has not given back, and what the user's own code needs. It
is read every second, because its file changes all the time and Linux sends no events for it.

**E-3** (planned) **A reserve stays free:** 20% of the limit, but at least 100 MB and at most 1 GB. The rest is
the *target*.

**E-4** (planned) **One number decides what stays in memory: the *age*.** An entry that was not used for longer
than that is dropped, in whatever task or store it is. Every second:

| Memory in use | The age |
|---|---|
| below the target | gets longer, up to one hour |
| above the target | gets shorter, more the further above |

This replaces `cached_entries` and `preloaded_entries`. As before, an entry whose value is not in the database
yet is never dropped.

*Why one age for all:* a budget for each task would have to be divided again whenever a task comes or goes, and
a busy task needs more than a quiet one. With one age, memory goes to where it is used. After a takeover there
are more tasks, the age gets shorter, and the use of memory stays the same.

*Why at most one hour:* more memory would not help much, and whoever decides about the limit has to see what is
really needed (E-10).

**E-5** (planned) **Loading at the start (S-4) stops at the target.** The other entries are loaded when they are
needed. While it loads, nothing can be dropped (S-5), so if the memory gets tight, loading ends first.

**E-6** (planned) **The block cache gets a tenth of the target**, and follows it. The write buffers of all
databases together (S-13) get a limit too.

*Open:* these buffers can be 128 MB for each task today. With many tasks on a small machine, that alone is too
much.

**E-7** (planned) **If dropping is not enough, the instance reads less.** Changes that are not in the database
yet cannot be dropped. So when half of the reserve is in use, tasks write their changes to the database at once,
and fetch nothing new until the memory is below the target again. Heartbeats, checkpoints and transactions go
on.

It must never wait for something that itself needs more input. If nothing is left to write or to drop, and it is
still too much, it goes on anyway, one task at a time, and says so (E-11).

**E-8** (planned) **Nothing grows by a large step.** A hash table that doubles needs the old and the new one at
the same time. It asks before if there is room, and entries are dropped if not. A store with 10M entries would
otherwise need hundreds of MB within a moment.

## When the limit changes

**E-9** (planned) **More:** the target rises, and entries stay longer. Nothing is loaded in advance: the cache
fills with what is used.

**Less:** the target falls, the age gets shorter, and if necessary the instance reads less (E-7) until it fits.

Less can only be followed after Kubernetes has set it. It compares before: if the container uses more than the
new limit, it does nothing and tries again later. We do not see the wish, only the limit. So a smaller limit
only comes through if it is above what is in use.

*Open:* whether an instance should be able to find out about the wish, for example from a file of the downward
API.

## With the VPA

The VPA looks at the highest use of memory of each day, adds 15%, and makes that the *request*. The *limit* is
moved by the same factor. It ignores changes of less than 10%. So it can only work if the use of memory says how
much is needed:

- An application that always fills its memory looks as if it needed more, forever.
- An application that never comes near its limit looks as if it had enough.

**E-10** (planned) **What is in use is what is needed**, as far as there is room. Because entries that were not
used for an hour are dropped (E-4), an instance with too much memory uses less than its target. Then the VPA can
take some away.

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

**E-11** (planned) **One can see what it does**, in the log when something changes, and as metrics: the limit,
the target, the memory in use, the age, entries that were loaded again soon after they were dropped, and the
time that tasks have waited for memory. An age of a few seconds means: this instance needs more memory.

## CPU

**E-12** (planned) **The number of threads that process at the same time follows the CPU limit**, which is
noticed in the same way (`cpu.max`, E-1). Without a limit, it is the number of CPUs of the machine.
`Config::threads` is the most there can be.

*Why:* today it is read once at the start (P-8). With more CPU later, nothing would get faster. With less, Linux
stops all threads for parts of each 100 ms, also those for the heartbeats.

## More instances or larger ones

Both work, and they answer different questions. More memory for each instance helps if the state that is in use
does not fit. More instances help until there is one for each task. One should not let two autoscalers decide by
the same number: for example, the VPA for memory, and the number of instances by lag.

## How it is checked

1. **Simulation:** limits go up and down at random, also below what is in use, with large values and slow
   storage. The output has to be correct as always. A task must not wait forever (E-7).
2. **The control alone**, as a function from measurements to the age: it has to reach the target from any start
   without going up and down.
3. **Containers** with 512 MB, 1 GB and 4 GB and a state ten times larger, while instances are killed: Linux
   must never stop one because of its memory. And more memory must be faster.
4. **Kubernetes** with a real VPA: from too little and from too much memory, without a restart.
