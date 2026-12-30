# 23 Threads

**Everything runs on one tokio runtime: the one that the application is started on.** There are no other
threads.

```rust
#[tokio::main]
async fn main() -> Result<()> {
    App::new(topology(), Config::from_env()?).run().await
}
```

| | Who |
|---|---|
| Threads, sockets, timers, wake-ups | tokio |
| Which partition runs next, and for how long | Kafstream |
| `async fn process` | the user, with ordinary futures |

Tokio only knows whether something can go on. Kafstream also knows how far each partition is behind. So it
decides about the order, and leaves everything else to tokio.

## Rules

**H-1** (done) **One runtime.** The application starts no threads and no runtimes. Connections, checkpoints,
compactions, sinks and the functions of the user are all on the runtime that `run` is called on.
Checked by `ends.rs::nothing_is_left_after_a_clean_stop`.

**H-2** (done) **A partition is one future.** It never runs on two threads at the same time, so there are no
locks in the way of the functions. A partition that waits takes no thread, so there can be many more partitions
than threads.
Checked by `scheduler.rs::cpus_come_and_go`.

**H-3** (done) **Workers run them.** There are as many as `Config::threads`, by default one for each CPU. A
worker is an ordinary tokio task, with a simple loop: take the partition that matters most, run it until it
waits or its slice is over (A-51), let tokio do what else there is, and start again. So if all partitions have
something to do, all CPUs are busy, and any free worker takes any partition.
Checked by `scheduler.rs::cpus_come_and_go`.

**H-4** (done) **What runs next** is whoever has had the least time so far, measured against how much it has to
do:

- A partition that is far behind gets more time than others, up to 16 times as much. It is what everybody waits
  for in the end, because nobody can help with the work of one partition.
- A partition that has waited for something comes first, before those that could run all the time. So a few new
  records are processed at once, also if others have a backlog of hours.
- Nobody waits forever.

Checked by `scheduler.rs::those_that_are_behind_get_more`, `scheduler.rs::cpus_come_and_go`.

*What it brings:* 24M records, of which one of 16 partitions has 40%. With 2 workers 3.3M instead of 2.6M
records per second, with 4 workers 3.8M instead of 3.0M. If all partitions have the same amount, it makes no
difference.

*Why like this:* Linux divides the CPU among processes by the same rule. A first version had two classes, small
and large. Then the small ones could starve the large ones.

**H-5** (done) **Waking is the only connection.** What a partition waits for wakes it with the `Waker` of the
standard library, whether that comes from tokio, from a channel or from a library of the user. Then it is in the
line again. Whatever works in a tokio task works in a function too: sockets, timers, `tokio::spawn`.
Checked by `scheduler.rs::cpus_come_and_go`.

**H-6** (done) **A panic stops one partition.** It is an error like others, and the partition starts again after
its last checkpoint.
Checked by `scheduler.rs::a_panic_is_an_error_and_nothing_else_stops`.

**H-7** (done) **Nothing is left behind.** When `run` has ended, or its future is dropped, nothing of the
application goes on in the runtime.
Checked by `ends.rs::nothing_is_left_after_a_clean_stop`, `ends.rs::nothing_is_left_when_it_is_dropped`.

**H-8** (done) **Exceptions need a reason, and a decision.** Whoever wants a thread, a runtime or a thread-local
writes it down here first.
No test: it is about how we work.

## What it costs

Before, there were four runtimes: for the processing, for Kafka and checkpoints, for compactions, and for sinks.

- `Config::threads` now says how much CPU is used, and not only for the processing. With 1 worker on 1 thread,
  that is 0.9M instead of 1.2M records per second. For each CPU that is really used, it is the same.
- A function that blocks a thread also holds up what tokio would do there. If it blocks all threads for longer
  than the session timeout (45 s), other instances get the partitions (R-17).
- Checkpoints are as fast as before: between two slices, tokio does everything else that is ready.
