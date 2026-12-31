# 23 Threads

**`App` runs on the caller's Tokio runtime.** It starts no threads and no runtime of its own.

```rust
#[tokio::main]
async fn main() -> Result<()> {
    App::new(topology(), Config::from_env()?).run().await
}
```

| | Who |
|---|---|
| Threads, sockets, timers, wake-ups | Tokio |
| Which partition runs next, and for how long | Kafstream |
| `async fn process` | the user, with ordinary futures |

Tokio only knows whether something can go on. Kafstream also knows how far each partition is behind. So it
decides about the order, and leaves everything else to Tokio.

## Rules

**H-1** (done) **One runtime.** Connections, checkpoints, compactions, sinks and the functions of the user all
run on the Tokio runtime that `run` is called on. The caller can start other threads, for example by turning on
OpenTelemetry exporters. They do not run partitions.
Checked by `threads.rs::the_application_uses_the_callers_runtime` with a real broker. The simulation always ran
functions on the caller's runtime.

**H-2** (done) **A partition is one future.** It never runs on two threads at the same time, so there are no
locks in the way of the functions. A partition that waits takes no thread, so there can be many more partitions
than threads.
Checked by `scheduler.rs::cpus_come_and_go`.

**H-3** (done) **Workers are ordinary Tokio tasks.** `Config::threads` sets their number. Zero, the default,
means one per CPU of the machine where the application starts (D-1 in a simulation). Each worker takes the next
ready partition, runs it until it waits or its slice ends (A-51), yields to Tokio and starts again. Any free
worker can take any ready partition. The container's CPU limit can reduce how many run at once (E-12).

The caller chooses the number of Tokio threads. With eight workers on four threads, at most four partitions run
at once. With four workers on eight threads, at most four partitions run at once too, but the other threads can
do other work. `Config::threads` is not a CPU limit for the process.
Checked by `scheduler.rs::cpus_come_and_go`.

**H-4** (done) **What runs next** is whoever has had the least time so far, measured against how much it has to
do:

- A partition that is far behind gets more time than others, up to 16 times as much. It is what everybody waits
  for in the end, because nobody can help with the work of one partition.
- A partition that has waited for something comes first, before those that could run all the time. So a few new
  records are processed at once, also if others have a backlog of hours.
- Nobody waits forever, as long as workers go on, turns take a measurable amount of time and only finitely many
  tasks join the line. `Scheduler.lean::finite_wait` bounds how often others can go first. It counts time in
  whole units, not floating point seconds.

Checked by `scheduler.rs::those_that_are_behind_get_more`, `scheduler.rs::cpus_come_and_go`.

*What it brings:* When one partition has most of the work, starting on it early can cut the time until all
partitions are done. See [the measurements](../../BENCHMARKS.md#same-cpu-budget).

*Why like this:* Linux divides the CPU among processes by the same rule. A first version had two classes, small
and large. Then the small ones could starve the large ones.

**H-5** (done) **Waking is the only connection.** What a partition waits for wakes it with the `Waker` of the
standard library, whether that comes from tokio, from a channel or from a library of the user. Then it is in the
line again. A function can use sockets, timers and `tokio::spawn`. `Scheduler.lean::one_place` and
`Scheduler.lean::wake_counted` show why a wake during a turn is neither lost nor counted twice.
Checked by `scheduler.rs::cpus_come_and_go`.

**H-6** (done) **A panic stops one partition.** It is an error like others, and the partition starts again after
its last checkpoint.
Checked by `scheduler.rs::a_panic_is_an_error_and_nothing_else_stops`.

**H-7** (done) **Nothing is left behind.** When `run` ends or its future is dropped, the workers, checkpoints,
flushes and sinks stop. Workers accept no more tasks after shutdown. The last connection or outstanding reply
closes both halves of a Kafka stream. A log write stops when nobody is waiting for it any more. Cancellation
takes effect at the next yield. It cannot take back a request that has already left. Closing a database after a
drop takes place in the background, even during startup. After fencing, let a database build already replaying
its log finish so it can be closed. Cancellation does not request a final memtable flush; only committed changes
can be replayed.
Checked by `ends.rs::nothing_is_left_after_a_clean_stop`, `ends.rs::nothing_is_left_when_it_is_dropped`,
`scheduler.rs::no_work_after_shutdown`, `conn.rs::the_last_reply_closes_both_halves`,
`state.rs::dropping_the_initial_flush_closes_the_database`, `state.rs::dropping_replay_closes_the_database`,
`state.rs::cancellation_does_not_start_a_flush`, `wal.rs::no_write_after_the_last_checkpoint_leaves`,
`Scheduler.lean::shutdown_is_final`.

*Limit of H-7:* When replay fails inside SlateDB 0.18.1, the builder can return an error after starting workers
without giving the caller a database to close. Cancellation during replay waits for the build to return; cleanup
depends on the store answering, the build succeeding and the runtime still running.

**H-8** (done) **Exceptions need a reason, and a decision.** Whoever wants a thread, a runtime or a thread-local
writes it down here first and gets approval before adding it. The synchronous `TestDriver` (A-22) already has
its own runtime. From inside Tokio, it runs functions on a helper thread as for `map_async`: the caller's thread
cannot drive the test runtime while it waits synchronously. `App` never uses it.
No test: it is about how we work.

## What it costs

Before, Kafstream started four more runtimes: for processing, for Kafka and checkpoints, for compactions and for
sinks. Now they share threads. Between slices, Tokio can run other tasks, including checkpoints. How much CPU
the whole process uses and how long checkpoints take depend on the workload. A backlog in Kafka does not mean
that enough partitions are ready to keep all CPUs busy.

A function that blocks a thread also holds up what Tokio would do there. If it blocks all threads for longer
than the session timeout (45 s), other instances get the partitions (R-17).
