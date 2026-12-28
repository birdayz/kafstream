# 10 Performance

Numbers and how they were measured are in [BENCHMARKS.md](../../BENCHMARKS.md).

## Budgets

CPU time per record counts, not throughput, because it can be measured on a busy machine and it is what costs
money.

**P-1** (planned) `dev/bench.sh` runs before and after each change of the processing path. More than 5% extra
CPU per record needs a reason in the commit message.

| What | Today | Budget |
|---|---|---|
| Decode, filter, aggregate, send every change | 1.8 us | 1.5 us |
| The same, output once per checkpoint | 1.4 to 2.4 us | 1.2 us |
| Each stateless operator on top | not measured | 20 ns |
| Record in a tumbling window, compared to none | not built | +20% |
| Join with a table in memory | not built | 1 us |
| Input to committed output, checkpoints of 100 ms, p50 | 0.3 s | 0.2 s |

**P-7** (done) The orders tool estimates Postgres visibility latency from the Kafka timestamps of append rows.
On a separate connection it skips already visible batches, then polls committed task progress every 20 ms. Each
poll samples up to 16 rows per newly visible batch in the same snapshot. The samples span the batch from first
to last row and count in proportion to the rows they represent. The estimate includes polling and query time;
query time is also reported on its own.

For Iceberg history the tool polls task progress in the catalog every 20 ms, counts each new row when its
checkpoint is first visible (including polling and request time) and rejects runs with a median catalog request
over 200 ms.
Checked by `postgres_latency.rs::samples_only_new_committed_batches`,
`postgres_latency.rs::quantiles_count_the_rows_each_sample_represents` and
`main.rs::first_visible_iceberg_checkpoint`.

## Principles

**P-5** (done) The size of the chunks in which records are processed does not change the result.
Checked by `graph.rs::the_size_of_chunks_does_not_matter`.

**P-2** (planned) No allocation per record in the runtime. Records are read from the fetch buffer, and output is
encoded into the batch. What the user's types allocate is up to them. A test counts the allocations.

**P-3** (done) A value that nobody has changed is passed on as it came, without encoding it again.
No test: it is only faster, the result is the same.

**P-4** (done) Checkpoints and heartbeats have threads and Kafka connections of their own. So has compaction.
No test: only seen in benchmarks.

*Why:* on the threads of the processing, a checkpoint took 1.3 s instead of 0.2 s, because each step waited in
line behind all busy tasks.

**P-9** (done) **Waiting for the memory is the most expensive part**, more than any computation, once there are
more keys than fit into the cache of the processor. So the keys of 32 records are looked up at the same time:
first their hashes, then the places in the index, then the entries, and each step tells the processor what it
needs next. The same goes for the state of the records that come next, and for the list of what has changed. The
index has 8 bytes for each key, with the hash, so it can grow without a look at the keys.
Checked by `index.rs::is_like_a_map`, `store.rs::is_like_a_map_that_is_always_in_memory`.

*What it brings:* with 1M customers, 0.92 instead of 1.15 us per record, and 4.3M instead of 3.4M records per
second (16 partitions, 12 cores, four runs each in turns). The number of instructions is almost the same.

*What was tried and did not help:* unpacking LZ4 without a copy in between, and processing each group right
after it was looked up, so that records are read only once. That is 5% fewer instructions, but 1% of the time.

**P-8** (done) Processing has threads of its own, `Config::threads`, by default one per CPU. So the runtime of
the user stays free for the rest of the application, such as an HTTP server. It cannot be held up by us, nor
hold us up.

Code that blocks a thread cannot be stopped, because tokio only takes a thread back at an `await`. So there is a
warning, once for each task: if functions take 100 ms for each record of a slice, with the name of the topic,
and if a sink works for a second without an `await`, with its name.
Checked by `task.rs::only_slow_functions_block` and `sink.rs::a_sink_that_blocks_is_noticed`. No test looks at
the threads themselves.

*Why:* a task works for up to 100 ms at a time (A-51), and everything else on the same threads would wait for
it. All sinks together have two threads, so one that blocks holds up others.

**P-6** (done) All tasks of an instance together have at most 256 requests to object storage in flight
(`storage_requests`).
No test: `iceberg.rs::upserts_survive_crashes` failed without this rule, with the usual limit of 1024 open
files.

*Why:* tasks that start read many files at once. In a test with 17 tasks that had crashed several times, that
was more than 1,000 connections. Then there was none left for Kafka, and the instance could not get out of it,
because connections that are idle stay open for a while.

With a limit of 512, there were still up to 916 open files, because a new connection is also made if another one
is about to become free.

## Next, by expected effect

1. **Processing during preload** (S-5): a task with a large state starts in seconds instead of half a minute.
2. **Updates without the old value** (S-19), so keys that are not in memory do not have to be read. Our
   benchmark with random keys spent 200 s on that.
3. **Batches of columns.** Decoding only the fields that a topology uses, for whole batches. This needs an idea
   of how it fits the API, where functions get whole values.
