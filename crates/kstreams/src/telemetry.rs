//! Metrics and traces, with OpenTelemetry (`docs/spec/20-telemetry.md`).
//!
//! This only uses the API, which does nothing until the application installs an SDK, for example with `kstreams-otel`. Logs
//! are written with `tracing`, and get to OpenTelemetry through a bridge.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::fmt;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Weak};
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use bytes::{Buf, BufMut, Bytes, BytesMut};
use futures::future::BoxFuture;
use futures::stream::{BoxStream, StreamExt};
use kafka_client::records::{Headers, HeadersRef, Record as RawRecord};
use opentelemetry::context::{ContextGuard, FutureExt};
use opentelemetry::global::BoxedTracer;
use opentelemetry::metrics::{Counter, Histogram, Meter};
use opentelemetry::propagation::{Extractor, Injector};
use opentelemetry::trace::{
    Event, Link, SpanContext, SpanId, SpanKind, Status, TraceContextExt, TraceFlags, TraceId,
    Tracer,
};
use opentelemetry::{Context, InstrumentationScope, KeyValue, global};
use opentelemetry_semantic_conventions::{self as conventions, attribute};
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
use crate::{Error, Result, TaskId};

/// Whose metrics and spans these are.
const SCOPE: &str = "kstreams";
/// What the conventions want for an error without a type of its own.
const OTHER: &str = "_OTHER";

// Traces.

/// It takes a lock that all threads share, so this is for once per task.
fn tracer() -> BoxedTracer {
    let scope = InstrumentationScope::builder(SCOPE).with_schema_url(conventions::SCHEMA_URL);
    global::tracer_with_scope(scope.build())
}

/// Which trace a record belongs to is in its headers. How it is written there is up to the propagator of the application, which
/// is most often that of the W3C.
struct Carrier<T>(T);

impl Extractor for Carrier<HeadersRef<'_>> {
    fn get(&self, key: &str) -> Option<&str> {
        str::from_utf8(self.0.get(key)?).ok()
    }

    fn keys(&self) -> Vec<&str> {
        self.0.iter().map(|(name, _)| name).collect()
    }
}

impl Injector for Carrier<&mut Headers> {
    fn set(&mut self, key: &str, value: String) {
        // There is a trace state for each trace, but most often nothing is in it.
        if !value.is_empty() {
            self.0.insert(key, value);
        }
    }
}

/// These headers, with this trace.
fn inject(headers: HeadersRef<'_>, context: &Context) -> Headers {
    let mut headers = Headers::from(headers);
    global::get_text_map_propagator(|p| p.inject_context(context, &mut Carrier(&mut headers)));
    headers
}

fn span_of(context: &Context) -> Option<SpanContext> {
    let span = context.span().span_context().clone();
    span.is_valid().then_some(span)
}

/// Tasks have this in their context, unless a record brings a trace along. So spans of its functions do not start one.
pub struct Untraced;

pub(crate) fn untraced<T>(work: impl Future<Output = T>) -> impl Future<Output = T> {
    work.with_context(Context::new().with_value(Untraced))
}

/// Whether this belongs to a record that nobody wants to follow.
pub fn is_untraced() -> bool {
    Context::map_current(|c| c.get::<Untraced>().is_some())
}

/// What it does belongs to the trace of the current record.
pub(crate) fn follow<T: 'static>(work: BoxFuture<'static, T>) -> BoxFuture<'static, T> {
    let context = Context::current();
    match context.has_active_span() || context.get::<Untraced>().is_some() {
        true => Box::pin(work.with_context(context)),
        false => work,
    }
}

/// What a task needs for its spans. OpenTelemetry has it behind locks that all threads share, so a task asks only once.
pub struct Spans {
    tracer: BoxedTracer,
    /// Nobody records anything. This only turns out when there is something to record.
    is_off: AtomicBool,
    /// The headers that the propagator uses. Without them, there is no trace.
    fields: Vec<String>,
    app: Arc<str>,
}

/// What all spans of a topic have in common.
pub(crate) struct About {
    name: String,
    all: Vec<KeyValue>,
}

impl Spans {
    pub(crate) fn new(app: &str) -> Arc<Self> {
        let fields = global::get_text_map_propagator(|p| p.fields().map(String::from).collect());
        Arc::new(Spans {
            tracer: tracer(),
            is_off: AtomicBool::new(false),
            fields,
            app: app.into(),
        })
    }

    pub(crate) fn about(&self, operation: &'static str, topic: &str) -> About {
        About {
            name: format!("{operation} {topic}"),
            all: vec![
                KeyValue::new(attribute::MESSAGING_SYSTEM, "kafka"),
                KeyValue::new(attribute::MESSAGING_OPERATION_NAME, operation),
                KeyValue::new(attribute::MESSAGING_OPERATION_TYPE, operation),
                KeyValue::new(attribute::MESSAGING_DESTINATION_NAME, topic.to_owned()),
                KeyValue::new(attribute::MESSAGING_CLIENT_ID, self.app.clone()),
            ],
        }
    }

    fn has_trace(&self, headers: HeadersRef<'_>) -> bool {
        !headers.is_empty() && self.fields.iter().any(|f| headers.get(f).is_some())
    }
}

fn extract(headers: HeadersRef<'_>) -> Context {
    let nothing = Context::new();
    global::get_text_map_propagator(|p| p.extract_with_context(&nothing, &Carrier(headers)))
}

fn about_record(key: Option<&[u8]>, is_deletion: bool) -> impl Iterator<Item = KeyValue> {
    // The conventions want no key if there is no obvious way to write it.
    let key = key.and_then(|k| str::from_utf8(k).ok());
    let key = key.filter(|k| !k.contains(char::is_control));
    let key = key.map(|k| KeyValue::new(attribute::MESSAGING_KAFKA_MESSAGE_KEY, k.to_owned()));
    let deletion =
        is_deletion.then(|| KeyValue::new(attribute::MESSAGING_KAFKA_MESSAGE_TOMBSTONE, true));
    key.into_iter().chain(deletion)
}

/// Finds out which records have a trace, and starts their spans.
#[derive(Default)]
pub(crate) struct Tracing {
    /// `None` if there are no spans at all.
    spans: Option<Arc<Spans>>,
    /// For every so many records without a trace. Not for 0.
    one_in: u64,
    /// Of the records of this chunk that have one, with their place in it.
    contexts: VecDeque<(usize, Context)>,
    /// How many records of this chunk were read.
    read: usize,
    /// Of a record that comes again, because state was missing. With its source and offset.
    pub again: Option<(usize, i64, Cause)>,
    /// For each source.
    about: Vec<Option<About>>,
}

fn mix(offset: i64) -> u64 {
    (offset as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 32
}

impl Tracing {
    pub fn new(spans: Arc<Spans>, one_in: u64) -> Self {
        Tracing {
            spans: Some(spans),
            one_in,
            ..Default::default()
        }
    }

    pub fn next_chunk(&mut self) {
        self.contexts.clear();
        self.read = 0;
    }

    /// Reads the headers of the next records. All of them at once, because of the lock.
    pub fn read(&mut self, records: &[RawRecord<'_>]) {
        let first = self.read;
        self.read += records.len();
        let Some(spans) = &self.spans else {
            return;
        };
        let all = records.iter().zip(first..);
        let mut some = all.filter(|(r, _)| spans.has_trace(r.headers)).peekable();
        if some.peek().is_none() {
            return;
        }
        let (nothing, contexts) = (Context::new(), &mut self.contexts);
        global::get_text_map_propagator(|p| {
            for (r, at) in some.by_ref() {
                let context = p.extract_with_context(&nothing, &Carrier(r.headers));
                contexts.push_back((at, context));
            }
        });
    }

    /// `at` is the place of the record in the chunk.
    #[inline]
    pub fn start(
        &mut self,
        at: usize,
        source: usize,
        topic: &SourcePart,
        partition: i32,
        r: &RawRecord<'_>,
    ) -> Option<Cause> {
        if self.contexts.is_empty() && self.one_in == 0 && self.again.is_none() {
            return None;
        }
        self.start_with(at, source, topic, partition, r)
    }

    fn start_with(
        &mut self,
        at: usize,
        source: usize,
        topic: &SourcePart,
        partition: i32,
        r: &RawRecord<'_>,
    ) -> Option<Cause> {
        let is_same = |(s, o, _): &(usize, i64, Cause)| (*s, *o) == (source, r.offset);
        if let Some((.., again)) = self.again.take().filter(is_same) {
            return Some(again);
        }
        while self.contexts.front().is_some_and(|(i, _)| *i < at) {
            self.contexts.pop_front();
        }
        let is_here = self.contexts.front().is_some_and(|(i, _)| *i == at);
        let context = is_here.then(|| self.contexts.pop_front()).flatten();
        let context = context.map(|(_, context)| context);
        let spans = self.spans.as_ref()?;
        let parent = context.as_ref().and_then(span_of);
        let is_wanted = match &parent {
            // Whoever has started the trace decides, and others have to know that too.
            Some(parent) => parent.is_sampled(),
            // In the middle of an application, somebody has decided already. Otherwise it is always the same ones, also
            // if they come again. Offsets alone could have a pattern.
            None => self.one_in > 0 && !topic.internal && mix(r.offset).is_multiple_of(self.one_in),
        };
        if !is_wanted || spans.is_off.load(Relaxed) {
            return context.map(Cause::Unseen);
        }
        if self.about.len() <= source {
            self.about.resize_with(source + 1, || None);
        }
        let about = self.about[source].get_or_insert_with(|| {
            let mut about = spans.about("process", &topic.topic);
            about.all.extend([
                KeyValue::new(
                    attribute::MESSAGING_DESTINATION_PARTITION_ID,
                    partition.to_string(),
                ),
                KeyValue::new(attribute::MESSAGING_CONSUMER_GROUP_NAME, spans.app.clone()),
            ]);
            about
        });
        let mut all = Vec::with_capacity(about.all.len() + 3);
        all.extend_from_slice(&about.all);
        all.push(KeyValue::new(attribute::MESSAGING_KAFKA_OFFSET, r.offset));
        all.extend(about_record(r.key, r.value.is_none()));
        let tracer = &spans.tracer;
        // The conventions want a link, and allow that it is the parent as well.
        let links = parent.iter().map(|p| Link::with_context(p.clone()));
        let span = tracer
            .span_builder(about.name.clone())
            .with_kind(SpanKind::Consumer)
            .with_attributes(all)
            .with_links(links.collect());
        // It also has what else came along, such as baggage.
        let before = context.clone().unwrap_or_default();
        let new = before.with_span(tracer.build_with_context(span, &before));
        if !new.span().is_recording() {
            let Some(own) = span_of(&new).filter(|own| Some(own) != parent.as_ref()) else {
                // Without an SDK, this is the span that it had before.
                spans.is_off.store(true, Relaxed);
                return context.map(Cause::Unseen);
            };
            debug_assert!(!own.is_sampled());
            return Some(Cause::Unseen(new));
        }
        let mut incoming = Headers::new();
        for f in &spans.fields {
            if let Some(value) = r.headers.get(f) {
                incoming.insert(f, value);
            }
        }
        Some(Cause::Record(Arc::new(Traced {
            context: new,
            incoming,
        })))
    }
}

/// The span of a record that is being processed. It ends when nobody has this anymore, so after the last call for that record.
pub(crate) struct Traced {
    context: Context,
    /// The trace that the record has brought along, as it was in its headers.
    incoming: Headers,
}

impl Traced {
    pub fn failed(&self, e: &Error) {
        failed(&self.context, format!("{e:#}"));
    }
}

impl Drop for Traced {
    fn drop(&mut self) {
        self.context.span().end();
    }
}

fn failed(context: &Context, why: String) {
    let span = context.span();
    span.set_attribute(KeyValue::new(attribute::ERROR_TYPE, OTHER));
    span.set_status(Status::error(why));
}

/// Where something that is sent comes from.
#[derive(Clone)]
pub(crate) enum Cause {
    Record(Arc<Traced>),
    /// A record whose trace nobody wants to see. It still has one, and tells others about it.
    Unseen(Context),
    /// The records that have changed an entry of a table. Never empty.
    Changes(Vec<SpanContext>),
}

thread_local! {
    /// The context of the record that is being processed on this thread.
    static ACTIVE: RefCell<Option<(Context, ContextGuard)>> = const { RefCell::new(None) };
}

/// The same while its function waits. What functions have activated themselves is not part of it.
pub(crate) struct Active(Option<Context>);

impl Active {
    pub fn leave() -> Self {
        let active = ACTIVE.with(|a| a.borrow_mut().take());
        Active(active.map(|(context, _)| context))
    }

    pub fn enter(self) {
        if let Some(context) = self.0 {
            let active = (context.clone(), context.attach());
            ACTIVE.with(|a| *a.borrow_mut() = Some(active));
        }
    }
}

pub(crate) struct Entered;

impl Drop for Entered {
    fn drop(&mut self) {
        Active::leave();
    }
}

impl Cause {
    pub fn changes(by: Vec<SpanContext>) -> Option<Self> {
        (!by.is_empty()).then_some(Cause::Changes(by))
    }

    /// Until this is dropped, spans and logs belong to it.
    pub fn enter(&self) -> Entered {
        let context = match self {
            Cause::Record(record) => record.context.clone(),
            Cause::Unseen(context) => context.clone(),
            Cause::Changes(_) => Context::new(),
        };
        Active(Some(context)).enter();
        Entered
    }

    /// Of the record.
    pub fn span(&self) -> Option<SpanContext> {
        match self {
            Cause::Record(record) => span_of(&record.context),
            _ => None,
        }
    }

    /// The spans that it comes from. The last one is the parent of what comes next, and the others are linked.
    pub fn spans(&self) -> Vec<SpanContext> {
        match self {
            Cause::Changes(by) => by.clone(),
            _ => self.span().into_iter().collect(),
        }
    }

    /// Starts the span of a record that is sent. Returns the headers for it if they are not those that it has already.
    pub fn send(
        &self,
        spans: &Spans,
        about: &About,
        (key, value): (Option<&[u8]>, Option<&[u8]>),
        headers: HeadersRef<'_>,
    ) -> (Option<Headers>, Option<Context>) {
        let has_trace = spans.has_trace(headers);
        let (parent, mut links) = match self {
            Cause::Unseen(context) => {
                return ((!has_trace).then(|| inject(headers, context)), None);
            }
            Cause::Record(record) => (record.context.clone(), Vec::new()),
            Cause::Changes(by) => {
                let (last, others) = by.split_last().expect("never empty");
                (
                    Context::new().with_remote_span_context(last.clone()),
                    others.to_vec(),
                )
            }
        };
        let is_incoming = |incoming: &Headers| {
            let mut fields = spans.fields.iter();
            fields.all(|f| headers.get(f) == incoming.get(f))
        };
        // Somebody has given it another one. The conventions say that it stays.
        let has_other =
            has_trace && !matches!(self, Cause::Record(record) if is_incoming(&record.incoming));
        if has_other {
            links.extend(span_of(&extract(headers)));
        }
        let mut all = Vec::with_capacity(about.all.len() + 2);
        all.extend_from_slice(&about.all);
        all.extend(about_record(key, value.is_none()));
        let span = (spans.tracer)
            .span_builder(about.name.clone())
            .with_kind(match has_other {
                false => SpanKind::Producer,
                true => SpanKind::Client,
            })
            .with_attributes(all)
            .with_links(links.into_iter().map(Link::with_context).collect());
        let context = parent.with_span(spans.tracer.build_with_context(span, &parent));
        let headers = (!has_other).then(|| inject(headers, &context));
        (headers, Some(context))
    }
}

/// Spans of records that are sent. They end when others can read them.
#[derive(Default)]
pub(crate) struct Sending(Vec<Context>);

impl Sending {
    /// Each of them needs about as much memory as a small record.
    const MOST: usize = 1000;

    /// If there are too many, it ends right away.
    pub fn push(&mut self, span: Context) {
        match self.0.len() < Self::MOST {
            true => self.0.push(span),
            false => span.span().end(),
        }
    }

    pub fn arrived(mut self) {
        for span in self.0.drain(..) {
            span.span().end();
        }
    }
}

/// What a task says that does not finish something.
const GIVEN_UP: &str = "it was given up, and begins again after the last checkpoint";

impl Drop for Sending {
    fn drop(&mut self) {
        for span in &self.0 {
            failed(span, GIVEN_UP.into());
            span.span().end();
        }
    }
}

/// Who writes rows into a sink.
pub(crate) struct Rows {
    tracer: BoxedTracer,
    name: String,
    about: Vec<KeyValue>,
}

impl Rows {
    pub fn new(sink: &str, task: &TaskId, mut about: Vec<KeyValue>) -> Self {
        about.push(KeyValue::new("kstreams.sink", sink.to_owned()));
        about.push(KeyValue::new("kstreams.task", task.to_string()));
        Rows {
            tracer: tracer(),
            name: format!("write {sink}"),
            about,
        }
    }

    /// The span of a row, once all is known about it. There can be a lot of them, so they are not kept until then.
    pub fn wrote(
        &self,
        mut from: Vec<SpanContext>,
        started: SystemTime,
        tries: &[(SystemTime, String)],
        is_done: bool,
    ) {
        let Some(parent) = from.pop() else {
            return;
        };
        let parent = Context::new().with_remote_span_context(parent);
        let failure = |(at, why): &(SystemTime, String)| {
            let why = KeyValue::new(attribute::EXCEPTION_MESSAGE, why.clone());
            Event::new("exception", *at, vec![why], 0)
        };
        let span = self
            .tracer
            .span_builder(self.name.clone())
            .with_kind(SpanKind::Client)
            .with_start_time(started)
            .with_attributes(self.about.clone())
            .with_events(tries.iter().map(failure).collect())
            .with_links(from.into_iter().map(Link::with_context).collect());
        let context = parent.with_span(self.tracer.build_with_context(span, &parent));
        if !is_done {
            failed(&context, GIVEN_UP.into());
        }
        context.span().end();
    }
}

/// As many as OpenTelemetry keeps by default.
const MOST_LINKS: usize = 128;

/// Adds what has changed something last. If it gets too much, the one before is left out.
pub(crate) fn add_cause<T>(all: &mut Vec<T>, last: T) {
    if all.len() == MOST_LINKS {
        all.pop();
    }
    all.push(last);
}

/// Writes the spans that a row of a sink comes from in front of it.
pub(crate) fn write_spans(cause: Option<&Cause>, out: &mut BytesMut) {
    let spans = cause.map(Cause::spans).unwrap_or_default();
    let spans = &spans[spans.len().saturating_sub(MOST_LINKS)..];
    out.put_u8(spans.len() as u8);
    for s in spans {
        out.put_slice(&s.trace_id().to_bytes());
        out.put_slice(&s.span_id().to_bytes());
        out.put_u8(s.trace_flags().to_u8());
        let state = s.trace_state().header();
        out.put_u16(state.len() as u16);
        out.put_slice(state.as_bytes());
    }
}

pub(crate) fn read_spans(row: &mut &[u8]) -> Result<Vec<SpanContext>> {
    let n = row.try_get_u8()?;
    let mut read = || {
        let (mut trace, mut span) = ([0; 16], [0; 8]);
        row.try_copy_to_slice(&mut trace)?;
        row.try_copy_to_slice(&mut span)?;
        let flags = TraceFlags::new(row.try_get_u8()?);
        let mut state = vec![0; row.try_get_u16()?.into()];
        row.try_copy_to_slice(&mut state)?;
        let state = str::from_utf8(&state)?.parse()?;
        let (trace, span) = (TraceId::from_bytes(trace), SpanId::from_bytes(span));
        Ok(SpanContext::new(trace, span, flags, true, state))
    };
    (0..n).map(|_| read()).collect()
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
                    let topic =
                        KeyValue::new(attribute::MESSAGING_DESTINATION_NAME, s.topic.clone());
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
                    let topic =
                        KeyValue::new(attribute::MESSAGING_DESTINATION_NAME, s.topic.clone());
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
            Some(e) => {
                (self.duration).record(took, &[operation, KeyValue::new(attribute::ERROR_TYPE, e)])
            }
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
    use opentelemetry::trace::TraceState;

    use super::*;

    #[test]
    fn rows_keep_their_spans() {
        let span = |n: u64| {
            let (trace, span) = (TraceId::from(u128::from(n)), SpanId::from(n));
            let state = TraceState::from_key_value([("n", n.to_string())]).unwrap();
            SpanContext::new(trace, span, TraceFlags::SAMPLED, true, state)
        };
        for n in [0, 1, 3, 200] {
            let all: Vec<_> = (1..=n).map(span).collect();
            let mut row = BytesMut::new();
            write_spans(Cause::changes(all.clone()).as_ref(), &mut row);
            row.put_slice(b"rest");
            let mut row = &row[..];
            let read = read_spans(&mut row).unwrap();
            assert_eq!(read, all[all.len().saturating_sub(MOST_LINKS)..]);
            assert_eq!(row, b"rest");
        }
        assert!(read_spans(&mut &[2, 0, 0][..]).is_err());
    }
}
