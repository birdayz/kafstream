//! Metrics and traces, with OpenTelemetry (`docs/spec/20-telemetry.md`).
//!
//! This only uses the API, which does nothing until the application installs an SDK, for example with `kstreams-otel`. Logs
//! are written with `tracing`, and get to OpenTelemetry through a bridge.

use std::fmt;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Weak};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures::future::BoxFuture;
use futures::stream::{BoxStream, StreamExt};
use kafka_client::records::{Headers, HeadersRef, Record as RawRecord};
use opentelemetry::context::{ContextGuard, FutureExt};
use opentelemetry::metrics::{Counter, Histogram, Meter};
use opentelemetry::trace::{
    SpanContext, SpanId, SpanKind, Status, TraceContextExt, TraceFlags, TraceId, TraceState, Tracer,
};
use opentelemetry::{Context, InstrumentationScope, KeyValue, global};
use slatedb::object_store::path::Path;
use slatedb::object_store::{
    self, CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use tokio::time::Instant;

use crate::activity::{Activity, Spent};
use crate::app::{Stats, StatsSnapshot};
use crate::graph::SourcePart;
use crate::machine::{CpuUse, Machine};
use crate::world::World;
use crate::{Error, TaskId};

/// Whose metrics and spans these are.
const SCOPE: &str = "kstreams";
const PARENT: &str = "traceparent";
const STATE: &str = "tracestate";

// Traces.

/// The trace that a record brings along, if somebody wants to see it.
fn parent(headers: HeadersRef<'_>) -> Option<SpanContext> {
    let text = str::from_utf8(headers.get(PARENT)?).ok()?;
    let mut parts = text.split('-');
    let mut next = |len| parts.next().filter(|p| p.len() == len);
    let (version, trace, span, flags) = (next(2)?, next(32)?, next(16)?, next(2)?);
    let state = headers.get(STATE).and_then(|s| str::from_utf8(s).ok());
    let parent = SpanContext::new(
        TraceId::from_hex(trace).ok()?,
        SpanId::from_hex(span).ok()?,
        TraceFlags::new(u8::from_str_radix(flags, 16).ok()?),
        true,
        state
            .and_then(|s| s.parse().ok())
            .unwrap_or(TraceState::NONE),
    );
    (version != "ff" && parent.is_valid() && parent.is_sampled()).then_some(parent)
}

/// What it does belongs to the trace of the current record.
pub(crate) fn follow<T: 'static>(work: BoxFuture<'static, T>) -> BoxFuture<'static, T> {
    let context = Context::current();
    match context.has_active_span() {
        true => Box::pin(work.with_context(context)),
        false => work,
    }
}

/// Starts a span for each record that has a trace, and for some others.
#[derive(Default)]
pub(crate) struct Tracing {
    /// For every so many of those without one. Not for 0.
    pub one_in: u64,
    /// Of a record that comes again, because state was missing.
    pub again: Option<Arc<Traced>>,
}

/// The span of a record. It ends when nobody has it anymore, so after the last call for that record.
pub(crate) struct Traced {
    /// Its source and offset.
    at: (usize, i64),
    context: Context,
    /// Those of the record, but with this span as the parent.
    pub headers: Headers,
}

fn mix(offset: i64) -> u64 {
    (offset as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 32
}

impl Tracing {
    #[inline]
    pub fn start(
        &mut self,
        source: usize,
        topic: &SourcePart,
        partition: i32,
        r: &RawRecord<'_>,
    ) -> Option<Arc<Traced>> {
        if r.headers.is_empty() && self.one_in == 0 {
            return None;
        }
        let at = (source, r.offset);
        if let Some(again) = self.again.take().filter(|a| a.at == at) {
            return Some(again);
        }
        let parent = match parent(r.headers) {
            Some(parent) => Context::new().with_remote_span_context(parent),
            // In the middle of an application, somebody has decided already.
            None if self.one_in == 0 || topic.internal || r.headers.get(PARENT).is_some() => {
                return None;
            }
            // The same ones if they come again. Offsets alone could have a pattern.
            None if !mix(r.offset).is_multiple_of(self.one_in) => return None,
            None => Context::new(),
        };
        let tracer = global::tracer(SCOPE);
        let span = tracer.span_builder(format!("process {}", topic.topic));
        let span = span.with_kind(SpanKind::Consumer).with_attributes([
            KeyValue::new("messaging.system", "kafka"),
            KeyValue::new("messaging.operation.name", "process"),
            KeyValue::new("messaging.operation.type", "process"),
            KeyValue::new("messaging.destination.name", topic.topic.clone()),
            KeyValue::new("messaging.destination.partition.id", partition.to_string()),
            KeyValue::new("messaging.kafka.offset", r.offset),
        ]);
        let context = parent.with_span(tracer.build_with_context(span, &parent));
        let span = context.span();
        if !span.is_recording() {
            return None;
        }
        let of = span.span_context();
        let (trace, id, flags) = (of.trace_id(), of.span_id(), of.trace_flags().to_u8());
        let mut headers = Headers::from(r.headers);
        headers.insert(PARENT, format!("00-{trace:032x}-{id:016x}-{flags:02x}"));
        Some(Arc::new(Traced {
            at,
            context,
            headers,
        }))
    }
}

impl Traced {
    /// Until this is dropped, spans and logs belong to it.
    pub fn enter(&self) -> ContextGuard {
        self.context.clone().attach()
    }

    /// For something that comes from this record, but does not have its headers.
    pub fn headers_with(&self, others: HeadersRef<'_>) -> Option<Headers> {
        if others.get(PARENT).is_some() {
            return None;
        }
        let mut headers = Headers::from(others);
        for name in [PARENT, STATE] {
            if let Some(value) = self.headers.get(name) {
                headers.insert(name, value);
            }
        }
        Some(headers)
    }

    pub fn failed(&self, e: &Error) {
        let span = self.context.span();
        span.set_status(Status::error(format!("{e:#}")));
    }
}

impl Drop for Traced {
    fn drop(&mut self) {
        self.context.span().end();
    }
}

// Metrics.

/// Of one task, for as long as the process lives.
pub(crate) struct TaskStats {
    pub input: AtomicU64,
    pub output: AtomicU64,
    pub running: AtomicBool,
    pub sources: Vec<SourceStats>,
    pub spent: Arc<Spent>,
}

pub(crate) struct SourceStats {
    topic: String,
    /// Where the partition ends, and what is processed next.
    pub end: AtomicI64,
    pub position: AtomicI64,
    /// The timestamp of the last record that was processed. 0 if there is none yet.
    pub time: AtomicI64,
}

impl SourceStats {
    pub fn lag(&self) -> i64 {
        (self.end.load(Relaxed) - self.position.load(Relaxed)).max(0)
    }
}

impl TaskStats {
    pub fn new(sources: &[String]) -> Self {
        let source = |topic: &String| SourceStats {
            topic: topic.clone(),
            end: AtomicI64::new(0),
            position: AtomicI64::new(0),
            time: AtomicI64::new(0),
        };
        TaskStats {
            input: AtomicU64::new(0),
            output: AtomicU64::new(0),
            running: AtomicBool::new(false),
            sources: sources.iter().map(source).collect(),
            spent: Arc::default(),
        }
    }

    pub fn lag(&self) -> i64 {
        self.sources.iter().map(SourceStats::lag).sum()
    }

    /// What it waits for if it has to wait before this is called again.
    pub fn waits_for(&self, reason: Activity) {
        self.spent.waits_for(match reason {
            Activity::Input if self.lag() == 0 => Activity::Idle,
            reason => reason,
        });
    }
}

/// What is measured each time that it happens. Everything else is in [`Stats`], and read when somebody asks for it.
#[derive(Clone)]
pub(crate) struct Meters {
    /// Until the changes of a checkpoint are in the log.
    pub log: Histogram<f64>,
    /// Until the checkpoint counts.
    pub checkpoint: Histogram<f64>,
    /// From getting a task to being ready to process.
    pub start: Histogram<f64>,
}

/// Two applications in one process have two of them.
pub(crate) fn meter(app: &str) -> Meter {
    let app = KeyValue::new("kstreams.application", app.to_owned());
    let scope = InstrumentationScope::builder(SCOPE).with_attributes([app]);
    global::meter_with_scope(scope.build())
}

fn seconds(meter: &Meter, name: &'static str, what: &'static str) -> Histogram<f64> {
    let limits = [
        0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0,
    ];
    let histogram = meter.f64_histogram(name).with_unit("s");
    let histogram = histogram.with_boundaries(limits.to_vec());
    histogram.with_description(what).build()
}

impl Meters {
    pub fn new(
        meter: &Meter,
        stats: &Arc<Stats>,
        world: &World,
        running: &Arc<AtomicU32>,
        machine: &Arc<dyn Machine>,
    ) -> Self {
        observe(meter, stats, world, running);
        observe_cpus(meter, machine);
        Meters {
            log: seconds(
                meter,
                "kstreams.checkpoint.log.duration",
                "Until the changes of a checkpoint are in the log",
            ),
            checkpoint: seconds(
                meter,
                "kstreams.checkpoint.duration",
                "Until a checkpoint is committed",
            ),
            start: seconds(
                meter,
                "kstreams.task.start.duration",
                "From getting a task to being ready to process",
            ),
        }
    }
}

type Read = fn(&StatsSnapshot) -> u64;

const COUNTERS: &[(&str, &str, &str, Read)] = &[
    (
        "kstreams.records.late",
        "{record}",
        "Records that came too late for all windows, and were dropped",
        |s| s.late,
    ),
    (
        "kstreams.records.corrections",
        "{record}",
        "Records that changed a window after its result was sent",
        |s| s.corrections,
    ),
    (
        "kstreams.records.failed",
        "{record}",
        "Records that were skipped or went to the dead letters",
        |s| s.failed,
    ),
    (
        "kstreams.task.restarts",
        "{restart}",
        "Tasks that went back to their last checkpoint after an error",
        |s| s.restarts,
    ),
    (
        "kstreams.state.changes",
        "{entry}",
        "Entries that a checkpoint has changed",
        |s| s.changed_keys,
    ),
    (
        "kstreams.state.writes",
        "{entry}",
        "Entries that were written to the databases",
        |s| s.applied_keys,
    ),
    (
        "kstreams.state.loads",
        "{entry}",
        "Entries that were loaded one by one, because they were not in memory",
        |s| s.loaded,
    ),
    (
        "kstreams.state.dropped",
        "{entry}",
        "Entries that were dropped from memory to make room",
        |s| s.dropped,
    ),
];

const GAUGES: &[(&str, &str, &str, Read)] = &[
    (
        "kstreams.memory.limit",
        "By",
        "What the container may use",
        |s| s.memory_limit,
    ),
    (
        "kstreams.memory.usage",
        "By",
        "What the container does use",
        |s| s.memory_used,
    ),
    (
        "kstreams.state.memory.usage",
        "By",
        "State that is in memory",
        |s| s.state_bytes,
    ),
    (
        "kstreams.state.memory.limit",
        "By",
        "How much state may be in memory",
        |s| s.state_budget,
    ),
    (
        "kstreams.sink.backlog",
        "By",
        "Output that other systems have not taken yet",
        |s| s.sink_backlog_bytes,
    ),
];

/// Somebody asks for them from time to time. The instruments stay for as long as the process lives, so they do not keep the
/// application alive.
fn observe(meter: &Meter, stats: &Arc<Stats>, world: &World, running: &Arc<AtomicU32>) {
    for (name, unit, what, read) in COUNTERS {
        let stats = Arc::downgrade(stats);
        let counter = meter.u64_observable_counter(*name).with_unit(*unit);
        counter
            .with_description(*what)
            .with_callback(move |to| {
                if let Some(stats) = stats.upgrade() {
                    to.observe(read(&stats.snapshot()), &[]);
                }
            })
            .build();
    }
    for (name, unit, what, read) in GAUGES {
        let stats = Arc::downgrade(stats);
        let gauge = meter.u64_observable_gauge(*name).with_unit(*unit);
        gauge
            .with_description(*what)
            .with_callback(move |to| {
                if let Some(stats) = stats.upgrade() {
                    to.observe(read(&stats.snapshot()), &[]);
                }
            })
            .build();
    }
    for (name, what, read) in [
        (
            "kstreams.processing.time",
            "What the functions of the application have taken",
            (|s| s.processing) as fn(&StatsSnapshot) -> Duration,
        ),
        (
            "kstreams.memory.waiting",
            "How long nothing was read because the memory was almost full",
            |s| s.held_up,
        ),
    ] {
        let stats = Arc::downgrade(stats);
        let counter = meter.f64_observable_counter(name).with_unit("s");
        counter
            .with_description(what)
            .with_callback(move |to| {
                if let Some(stats) = stats.upgrade() {
                    to.observe(read(&stats.snapshot()).as_secs_f64(), &[]);
                }
            })
            .build();
    }
    let running = Arc::downgrade(running);
    meter
        .u64_observable_gauge("kstreams.tasks")
        .with_unit("{task}")
        .with_description("Tasks that are running here")
        .with_callback(move |to| {
            if let Some(running) = running.upgrade() {
                to.observe(running.load(Relaxed).into(), &[]);
            }
        })
        .build();
    for (name, what, read) in [
        (
            "kstreams.records.processed",
            "Records that a task has read",
            (|t| &t.input) as fn(&TaskStats) -> &AtomicU64,
        ),
        (
            "kstreams.records.sent",
            "Records that a task has written to topics",
            |t| &t.output,
        ),
    ] {
        let stats = Arc::downgrade(stats);
        let counter = meter.u64_observable_counter(name).with_unit("{record}");
        counter
            .with_description(what)
            .with_callback(move |to| {
                each_task(&stats, |task, _, t| {
                    to.observe(read(t).load(Relaxed), &[task]);
                });
            })
            .build();
    }
    let of = Arc::downgrade(stats);
    meter
        .i64_observable_gauge("kstreams.consumer.lag")
        .with_unit("{record}")
        .with_description("Records that are in the topic and not processed yet")
        .with_callback(move |to| {
            each_task(&of, |task, _, t| {
                for s in t.sources.iter().filter(|_| t.running.load(Relaxed)) {
                    let lag = s.lag();
                    let topic = KeyValue::new("messaging.destination.name", s.topic.clone());
                    to.observe(lag, &[task.clone(), topic]);
                }
            });
        })
        .build();
    let (of, clock) = (Arc::downgrade(stats), world.clone());
    meter
        .f64_observable_gauge("kstreams.consumer.lag.time")
        .with_unit("s")
        .with_description("How old the last record is that was processed, if there are more")
        .with_callback(move |to| {
            let now = clock.now();
            each_task(&of, |task, _, t| {
                for s in t.sources.iter().filter(|_| t.running.load(Relaxed)) {
                    let time = s.time.load(Relaxed);
                    let behind = match s.lag() {
                        0 => 0,
                        _ if time == 0 => continue,
                        _ => (now - time).max(0),
                    };
                    let topic = KeyValue::new("messaging.destination.name", s.topic.clone());
                    to.observe(behind as f64 / 1000.0, &[task.clone(), topic]);
                }
            });
        })
        .build();
    let of = Arc::downgrade(stats);
    meter
        .f64_observable_counter("kstreams.task.time")
        .with_unit("s")
        .with_description("What tasks do all the time")
        .with_callback(move |to| {
            each_task(&of, |task, _, t| {
                for (activity, spent) in t.spent.all().into_iter().filter(|(_, s)| !s.is_zero()) {
                    let activity = KeyValue::new("kstreams.activity", activity.name());
                    to.observe(spent.as_secs_f64(), &[task.clone(), activity]);
                }
            });
        })
        .build();
    let (of, world) = (Arc::downgrade(stats), world.clone());
    meter
        .f64_observable_gauge("kstreams.task.time.lag")
        .with_unit("s")
        .with_description(
            "How far the time of a task is behind the clock, as of its last checkpoint",
        )
        .with_callback(move |to| {
            let Some(stats) = of.upgrade() else {
                return;
            };
            let (times, now) = (stats.task_times(), world.now());
            each_task(&of, |task, id, t| {
                let time = times.get(id).map(|t| t.as_millis()).filter(|t| *t > 0);
                if let Some(time) = time.filter(|_| t.running.load(Relaxed)) {
                    to.observe((now - time) as f64 / 1000.0, &[task]);
                }
            });
        })
        .build();
}

fn observe_cpus(meter: &Meter, machine: &Arc<dyn Machine>) {
    for (name, what, read) in [
        (
            "kstreams.cpu.time",
            "What the process has used",
            (|c| c.used) as fn(CpuUse) -> f64,
        ),
        (
            "kstreams.cpu.throttled",
            "How long it was stopped, because it wanted more than its limit",
            |c| c.throttled,
        ),
    ] {
        let machine = Arc::downgrade(machine);
        let counter = meter.f64_observable_counter(name).with_unit("s");
        counter
            .with_description(what)
            .with_callback(move |to| {
                if let Some(cpu) = machine.upgrade().and_then(|m| m.cpu_use()) {
                    to.observe(read(cpu), &[]);
                }
            })
            .build();
    }
    let machine = Arc::downgrade(machine);
    let gauge = meter.f64_observable_gauge("kstreams.cpu.limit");
    gauge
        .with_unit("{cpu}")
        .with_description("CPUs that the container may use")
        .with_callback(move |to| {
            if let Some(cpu) = machine.upgrade().and_then(|m| m.cpu_use()) {
                to.observe(cpu.limit, &[]);
            }
        })
        .build();
}

fn each_task(stats: &Weak<Stats>, mut f: impl FnMut(KeyValue, &TaskId, &TaskStats)) {
    let Some(stats) = stats.upgrade() else {
        return;
    };
    for (id, task) in stats.tasks.lock().iter() {
        f(KeyValue::new("kstreams.task", id.to_string()), id, task);
    }
}

/// An object store whose requests are measured. Those that are waiting for their turn are not here yet.
#[derive(Debug)]
pub(crate) struct Observed {
    inner: Arc<dyn ObjectStore>,
    duration: Histogram<f64>,
    io: Counter<u64>,
}

impl Observed {
    pub fn new(inner: Arc<dyn ObjectStore>, meter: &Meter) -> Self {
        let io = meter.u64_counter("kstreams.storage.io").with_unit("By");
        Observed {
            inner,
            duration: seconds(
                meter,
                "kstreams.storage.request.duration",
                "Requests to object storage",
            ),
            io: io
                .with_description("Bytes to and from object storage")
                .build(),
        }
    }

    async fn measure<T>(
        &self,
        what: &'static str,
        request: impl Future<Output = object_store::Result<T>>,
    ) -> object_store::Result<T> {
        let started = Instant::now();
        let result = request.await;
        self.done(what, started, result.as_ref().err());
        result
    }

    fn done(&self, what: &'static str, started: Instant, error: Option<&object_store::Error>) {
        use object_store::Error;
        let operation = KeyValue::new("kstreams.storage.operation", what);
        let took = started.elapsed().as_secs_f64();
        let error = error.map(|e| match e {
            Error::NotFound { .. } => "not_found",
            Error::AlreadyExists { .. } => "already_exists",
            Error::Precondition { .. } => "precondition",
            _ => "other",
        });
        match error {
            None => self.duration.record(took, &[operation]),
            Some(e) => (self.duration).record(took, &[operation, KeyValue::new("error.type", e)]),
        }
    }

    fn bytes(&self, direction: &'static str, bytes: u64) {
        let direction = KeyValue::new("kstreams.storage.direction", direction);
        self.io.add(bytes, &[direction]);
    }
}

impl fmt::Display for Observed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.inner.fmt(f)
    }
}

#[async_trait]
impl ObjectStore for Observed {
    async fn put_opts(
        &self,
        at: &Path,
        data: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.bytes("write", data.content_length() as u64);
        let request = self.inner.put_opts(at, data, options);
        self.measure("put", request).await
    }

    /// Only the start of it.
    async fn put_multipart_opts(
        &self,
        at: &Path,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        let request = self.inner.put_multipart_opts(at, options);
        self.measure("put_multipart", request).await
    }

    async fn get_opts(&self, at: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        let is_head = options.head;
        let request = self.inner.get_opts(at, options);
        let got = self.measure("get", request).await?;
        if !is_head {
            self.bytes("read", got.range.end - got.range.start);
        }
        Ok(got)
    }

    async fn get_ranges(
        &self,
        at: &Path,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        let got = self
            .measure("get", self.inner.get_ranges(at, ranges))
            .await?;
        self.bytes("read", got.iter().map(|b| b.len() as u64).sum());
        Ok(got)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix).boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        let request = self.inner.list_with_delimiter(prefix);
        self.measure("list", request).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        let request = self.inner.copy_opts(from, to, options);
        self.measure("copy", request).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_traces_that_somebody_wants_to_see() {
        let of = |text: &str| {
            let mut headers = Headers::new();
            headers.append(PARENT, text);
            parent(headers.as_ref()).map(|p| (p.trace_id().to_string(), p.span_id().to_string()))
        };
        let trace = "0af7651916cd43dd8448eb211c80319c";
        let span = "b7ad6b7169203331";
        let found = Some((trace.to_string(), span.to_string()));
        assert_eq!(of(&format!("00-{trace}-{span}-01")), found);
        // A later version can have more.
        assert_eq!(of(&format!("01-{trace}-{span}-01-more")), found);
        for wrong in [
            format!("00-{trace}-{span}-00"),
            format!("ff-{trace}-{span}-01"),
            format!("00-{}-{span}-01", "0".repeat(32)),
            format!("00-{trace}-{span}"),
            format!("00-{span}-{trace}-01"),
            "nonsense".to_string(),
            String::new(),
        ] {
            assert_eq!(of(&wrong), None, "{wrong}");
        }
        assert!(parent(HeadersRef::default()).is_none());
    }
}
