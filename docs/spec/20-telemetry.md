# 20 Telemetry

**An application says what it does with OpenTelemetry**: logs, metrics and traces. Each of them can go to any
system that understands it, such as Grafana, Datadog or Jaeger.

```rust
fn main() -> Result<()> {
    let _telemetry = kafstream_otel::init("orders")?;
    // Run the application.
}
```

```sh
OTEL_EXPORTER_OTLP_ENDPOINT=http://collector:4318
```

**X-1** (done) **Everything goes through the official packages of OpenTelemetry.** The library only uses the
API, and has no interface of its own for it. Without an SDK, the API does nothing. The application decides which
SDK there is, where everything goes, and which propagator reads and writes the trace of a record in its headers.
`kafstream-otel` sets all of that as the standard wants it. The application can add spans and metrics of its own
with `kafstream::opentelemetry`.
Checked by `export.rs::everything_gets_to_the_collector`.

## Traces

**X-2** (done) **A trace goes on through the application, until a row is in a sink.** The spans follow the
[semantic conventions for messaging](https://opentelemetry.io/docs/specs/semconv/messaging/kafka/):

```text
send orders                      whoever wrote the record
└─ process orders                our first step
   ├─ check_fraud                a span of the application, in a function or a call of `map_async`
   └─ send app-by-customer-repartition        a `repartition_by`
      └─ process app-by-customer-repartition  maybe on another instance
         ├─ send totals          until the checkpoint is committed, and others can read it
         │  └─ process totals    somebody who reads our output
         └─ write shop.totals    until the row is in the sink
```

- **Whoever writes a record decides** whether somebody follows it, with the flag in `traceparent`. If it is not
  set, there are no spans, and everything that comes from the record says the same.
- `process` is a child of the span that has sent the record, and linked to it. It ends when the last call of
  `map_async` for the record is done. While a function runs, it is the current span, so logs and spans of the
  function belong to it.
- Each record that is sent has a span, and its headers say so, also a dead letter. If a function has given it
  another trace, that one stays, and the span is linked to it.
- **A result can come from several records**, because a table is written once per checkpoint. A span has only
  one parent: that is the last of these records. The others are linked.
- The trace of a row is stored together with it. So the next owner of a task goes on with it, after a crash or
  if the sink was away for some time.
- An error is in the span as its status, with `error.type`. A sink that has failed and is tried again has an
  `exception` for each time. If a task gives up before its checkpoint, its `send` spans say that.
- What does not come from records has no trace: results of ticks and of closed windows.
- After an error or a crash, records are processed again, and that is another span. Of the results, only one
  counts.
- **Spans that are open need memory**, so a task has 1,000 `send` spans at most that wait for the checkpoint.
  The others end as soon as the record is handed over. A result has 128 links at most.
- Records without a trace cost nothing that we can measure. A header with a trace that nobody wants to see costs
  about 0.3 µs, most of it in the propagator. Each span costs 5 to 7 µs of CPU, with sending it. See
  [BENCHMARKS](../../BENCHMARKS.md#tracing).
- **OpenTelemetry has locks that all threads share.** So a task asks for its tracer once, and reads the headers
  of up to 32 records at once.
- Spans that do not fit into the queue of the SDK are lost, and its log says so. The queue has 16,384 places if
  nobody says something else. That is enough for some thousand traced records per second.

Checked by `traces.rs::each_step_is_the_child_of_the_one_before`,
`traces.rs::a_trace_that_nobody_wants_to_see_has_no_spans`, `traces.rs::a_context_of_somebody_else_stays`,
`traces.rs::an_error_is_in_the_trace_and_the_dead_letter_too`, `traces.rs::a_record_ends_after_its_last_call`,
`traces.rs::results_with_state_belong_to_the_record_that_changed_them`,
`traces.rs::a_result_of_several_records_is_linked_to_all_of_them`,
`sink_traces.rs::a_row_belongs_to_the_records_that_it_comes_from` and `telemetry.rs::rows_keep_their_spans`.

**X-3** (done) **`Config::trace_one_in` starts traces** for about one in so many records that have none. By
default it is 0, so there are none. Which ones depends on the offset, so a record that is processed again is
chosen again. Inside of the application, no traces start. The sampler of the SDK has the last word.
Checked by `telemetry.rs::an_application_can_be_watched`.

*Why not only the sampler of the SDK:* it is asked for each record, after the span has been described. That is
not free, and some topics have a million records per second.

*Why there are no spans for checkpoints:* each task has one per second. What takes how long is in the metrics.

**X-11** (done) **Spans of `tracing`, such as those of `#[instrument]`, are part of the trace** of the record
that is being processed. If it has none, they are left out. Otherwise a function that runs for each record would
start a trace each time. Outside of tasks they are spans like any other.
Checked by `export.rs::everything_gets_to_the_collector` and `telemetry.rs::an_application_can_be_watched`.

## Metrics

**X-4** (done) These are the metrics. Those of a task have the attribute `kstreams.task`.

| Name | | |
|---|---|---|
| `kstreams.records.processed` | counter, per task | records read |
| `kstreams.records.sent` | counter, per task | records written to topics, counted with the checkpoint |
| `kstreams.records.failed` | counter | skipped, or sent to the dead letters (A-20) |
| `kstreams.records.late` | counter | too late for all windows (W-7) |
| `kstreams.records.corrections` | counter | changed a window after its result was sent |
| `kstreams.consumer.lag` | gauge, per task and topic | records in the topic that are not processed yet |
| `kstreams.consumer.lag.time` | gauge, per task and topic | how old the last record is that was processed, if there are more |
| `kstreams.task.time` | counter, per task and activity | seconds, see X-9 |
| `kstreams.task.time.lag` | gauge, per task | seconds between the clock and the time of the task, at its last checkpoint |
| `kstreams.tasks` | gauge | tasks that run here |
| `kstreams.task.restarts` | counter | tasks that went back to their last checkpoint after an error |
| `kstreams.task.start.duration` | histogram | from getting a task to being ready |
| `kstreams.checkpoint.duration` | histogram | until the checkpoint is committed |
| `kstreams.checkpoint.log.duration` | histogram | the part of it until the changes are in the log |
| `kstreams.processing.time` | counter | seconds for slices, of all tasks |
| `kstreams.state.changes` | counter | entries that checkpoints have changed |
| `kstreams.state.writes` | counter | entries written to the databases |
| `kstreams.state.loads` | counter | entries loaded one by one, because they were not in memory |
| `kstreams.state.dropped` | counter | entries dropped from memory to make room |
| `kstreams.state.memory.usage`, `.limit` | gauge | bytes of state in memory, and how many there may be (E-2) |
| `kstreams.memory.usage`, `.limit` | gauge | the same for the container |
| `kstreams.cpu.time`, `kstreams.cpu.limit` | counter, gauge | seconds of CPU that the process has used, and how many CPUs it may use |
| `kstreams.cpu.throttled` | counter | seconds that Linux has held the container back, because it wanted more |
| `kstreams.memory.waiting` | counter | seconds without reading because the memory was almost full (E-6) |
| `kstreams.sink.backlog` | gauge | bytes that other systems have not taken yet |
| `kstreams.storage.request.duration` | histogram, per operation | requests to object storage. Those that failed have `error.type` |
| `kstreams.storage.io` | counter, per direction | bytes to and from object storage |

Most of them are read from [`Stats`](../../crates/kafstream/src/app.rs) when they are sent, so they cost nothing
in between. They are those of an instance, and an application is the sum of its instances. The name of the
application is in `kstreams.application`, an attribute of the instrumentation scope. So a process can have
several applications.
Checked by `telemetry.rs::an_application_can_be_watched`.

**X-9** (done) **Where the time of a task goes** is in `kstreams.task.time`. At each moment, a task does exactly
one of these, so they add up to the time that it is here (`kstreams.activity`):

| | | What helps |
|---|---|---|
| `busy` | runs, in functions of the application or for them | less work for each record, more partitions |
| `cpu` | could run, but others have the CPUs | more CPUs or instances |
| `state` | loads entries that are not in memory | more memory |
| `calls` | waits for `map_async` or for a future of the `Processor` | more calls at once, or check what the processor awaits |
| `output` | waits for output, including a full lane waiting for its turn | |
| `memory` | does not read, because the memory is almost full (E-6) | more memory or instances |
| `input` | there are records, but they are not here yet | |
| `idle` | there are none | |
| `start` | starts an attempt, including a restart | |

When several functions wait together, count the time the task waits only once, not the sum of their waits. A
processor or tick waiting on its own future counts as `calls`, unless a send or state read is still pending in
any lane. Output takes precedence over state.

**The first two are what matters most.** A task uses one CPU at most. If it is always busy and records are
waiting, more instances do not make it faster. If many tasks wait for a CPU, they do.
Checked by `activity.rs::waiting_has_a_reason`, `activity.rs::waiting_for_a_cpu_is_seen`,
`activity.rs::each_attempt_starts_again`, `activity.rs::waiting_for_the_first_turn_counts_too`,
`state.rs::a_pending_read_keeps_its_label` and `telemetry.rs::an_application_can_be_watched`.

*What it does not see:* if other processes take the CPU away, a task is `busy` while it stands still.
`kstreams.cpu.throttled` shows that for the limit of the container.

**X-10** (done) **The dashboard says what limits the application.** Its first table has the tasks that have been
behind for a minute, those with the most records first, with how much of their time they are busy or wait for a
CPU or for state, and what helps. The task at the top decides when all of it is done.

More CPUs do not help without limit: a task that is busy 59% of the time gets at most 1.7 times as fast, then
its one CPU is full.
Checked by `telemetry.rs::the_dashboard_knows`, for the names of the metrics.

*Why not in the log:* an instance only knows its own tasks, and most of the time there is nothing to say.

**X-5** (planned) The requests to Kafka, and what SlateDB measures.

**X-8** (done) **There is a dashboard for Grafana**, [`dashboards/kstreams.json`](../../dashboards/README.md),
with the metrics, logs and traces of an application. It only uses labels that every Prometheus gets from OTLP,
so it needs no changes. `docker compose up -d` starts a Grafana that has it, together with everything else that
an application needs.
Checked by `telemetry.rs::the_dashboard_knows`, for the names of the metrics.

## Logs

**X-6** (done) The library logs with `tracing`, as most Rust libraries do. A bridge sends that to OpenTelemetry.
What is logged while a record is processed has the ID of its trace.
Checked by `export.rs::everything_gets_to_the_collector`.

## The crate kafstream-otel

**X-7** (done) `kafstream_otel::init(name)` installs an SDK that sends all three with OTLP. It has no settings of
its own, only the variables that all SDKs know. Without `OTEL_EXPORTER_OTLP_ENDPOINT`, nothing is sent, and the
logs go to stderr as always. What it returns sends the rest when it is dropped. For an application that has its
own `tracing` subscriber, there is `Telemetry::from_env(name)` with the layers `logs()` and `spans()`.
Checked by `export.rs::everything_gets_to_the_collector`.

Only OTLP over HTTP with protobuf is possible (port 4318), and not gRPC (port 4317). Collectors understand both.
If `OTEL_EXPORTER_OTLP_PROTOCOL` asks for something else, `init` returns an error.

*Why not part of the library:* an SDK is a big dependency, and an application may have one already.
