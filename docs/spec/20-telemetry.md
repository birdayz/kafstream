# 20 Telemetry

**An application says what it does with OpenTelemetry**: logs, metrics and traces. Each of them can go to any
system that understands it, such as Grafana, Datadog or Jaeger.

```rust
fn main() -> Result<()> {
    let _telemetry = kstreams_otel::init("orders")?;
    // Run the application.
}
```

```sh
OTEL_EXPORTER_OTLP_ENDPOINT=http://collector:4318
```

**X-1** (done) **The library only uses the API of OpenTelemetry**, and has no interface of its own for it.
Without an SDK, the API does nothing. The application decides which SDK there is and where everything goes. It
can add spans and metrics of its own with `kstreams::opentelemetry`.
Checked by `export.rs::everything_gets_to_the_collector`.

## Traces

**X-2** (done) **A trace goes on through the application.** If a record has the header `traceparent` (W3C), and
whoever has started the trace wants to see it, processing the record is a span. Everything that comes from the
record has this span as its parent:

```text
checkout                              whoever wrote the record
└─ process orders                     our first step
   ├─ GET /fraud                      in a function of `map_async`, by its HTTP client
   └─ process by-customer            after a `key_by`, maybe on another instance
      └─ process totals               somebody who reads our output
```

- The name of the span is the topic, or the name of the `key_by`. The topic, partition and offset are in its
  attributes.
- The span ends when the last call of `map_async` for the record is done. An error is in it as its status.
- While a function runs, the span is the current one. So logs and spans that a function writes belong to it.
- Records in topics get the span as their `traceparent`, also results of aggregations, which have no other
  headers. A dead letter keeps the header that it came with.
- What does not come from a single record has no trace: results of ticks and of closed windows, and tables that
  are written with a checkpoint.
- After an error or a crash, records are processed again, and that is another span. Of the results, only one
  counts.
- Records without a trace cost one comparison.

Checked by `traces.rs::each_step_is_the_child_of_the_one_before`,
`traces.rs::an_error_is_in_the_trace_and_the_record_stays_as_it_was`,
`traces.rs::a_record_ends_after_its_last_call`,
`traces.rs::results_with_state_belong_to_the_record_that_changed_them` and
`telemetry.rs::only_traces_that_somebody_wants_to_see`.

**X-3** (done) **`Config::trace_one_in` starts traces** for about one in so many records that have none. By
default it is 0, so there are none. Which ones depends on the offset, so a record that is processed again is
chosen again. Inside of the application, no traces start.
Checked by `telemetry.rs::an_application_can_be_watched`.

*Why not the sampler of OpenTelemetry:* it is asked for each record, after the span has been described. That
takes longer than processing a small record.

*Why there are no spans for checkpoints:* each task has one per second. What takes how long is in the metrics.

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

Most of them are read from [`Stats`](../../crates/kstreams/src/app.rs) when they are sent, so they cost nothing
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
| `calls` | waits for calls of `map_async` | more of them at once |
| `output` | Kafka or another system has not taken what it sends | |
| `memory` | does not read, because the memory is almost full (E-6) | more memory or instances |
| `input` | there are records, but they are not here yet | |
| `idle` | there are none | |
| `start` | takes over from whoever had it before | |

**The first two are what matters most.** A task uses one CPU at most. If it is always busy and records are
waiting, more instances do not make it faster. If many tasks wait for a CPU, they do.
Checked by `activity.rs::waiting_has_a_reason`, `activity.rs::waiting_for_a_cpu_is_seen` and
`telemetry.rs::an_application_can_be_watched`.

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

## The crate kstreams-otel

**X-7** (done) `kstreams_otel::init(name)` installs an SDK that sends all three with OTLP. It has no settings of
its own, only the variables that all SDKs know. Without `OTEL_EXPORTER_OTLP_ENDPOINT`, nothing is sent, and the
logs go to stderr as always. What it returns sends the rest when it is dropped. For an application that has its
own `tracing` subscriber, there is `Telemetry::from_env(name)` and its layer `logs()`.
Checked by `export.rs::everything_gets_to_the_collector`.

Only OTLP over HTTP with protobuf is possible (port 4318), and not gRPC (port 4317). Collectors understand both.
If `OTEL_EXPORTER_OTLP_PROTOCOL` asks for something else, `init` returns an error.

*Why not part of the library:* an SDK is a big dependency, and an application may have one already.
