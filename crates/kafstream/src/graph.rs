//! The operators of a sub-topology, as functions that call each other.

use std::any::Any;
use std::pin::{Pin, pin};
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll};

use anyhow::Context as _;
use atomic_refcell::{AtomicRef as Ref, AtomicRefCell, AtomicRefMut as RefMut};
use bytes::{Bytes, BytesMut};
use futures::FutureExt;
use futures::future::BoxFuture;
use kafka_client::records::{Headers, HeadersRef, Record as RawRecord};
use opentelemetry::trace::SpanContext;
use schema_registry::wire::{KEY_HEADER, VALUE_HEADER};
use slatedb::IterationOrder;
use smallvec::SmallVec;

use crate::avro::Schemas;
use crate::calls::{Answered, Call, Calls, Limits, Origin, Work};
use crate::gate::{Gate, Gates, time_behind};
use crate::lanes::{Lane, Lanes};
use crate::output::{Output, When};
use crate::sink::Binding;
use crate::state::Loader;
use crate::store::{AHEAD, Cache, KeyRange, Needed, Slot, StateStore};
use crate::stream::Rest;
use crate::telemetry::{Cause, Spans, Tracing};
use crate::tick::{Fired, Ticked};
use crate::value::is_bytes;
use crate::world::Bug;
use crate::{Error, Key, ReadMode, Result, Value};

/// A value on its way through the operators.
pub(crate) struct Item<'a, V> {
    pub key: Option<&'a [u8]>,
    pub value: V,
    /// The encoded value, as long as nobody has changed it.
    pub raw: Option<&'a [u8]>,
    pub timestamp: i64,
    pub headers: HeadersRef<'a>,
}

impl<'a, V> Item<'a, V> {
    #[inline]
    pub fn materialize<W, R: ReadMode<W, Read<'a> = V>>(self) -> Result<Item<'a, W>> {
        let raw = self.raw;
        let (value, rest) = self.split();
        Ok(Item {
            raw,
            ..rest.with(R::materialize(value)?)
        })
    }

    #[inline]
    pub fn split(self) -> (V, Rest<'a>) {
        let rest = Rest {
            key: self.key,
            timestamp: self.timestamp,
            headers: self.headers,
        };
        (self.value, rest)
    }

    /// All that is needed to go on with it later. What comes from the record is still there then.
    pub fn keep(self, record: Option<&RawRecord<'_>>) -> (V, Kept) {
        let is_the_end = |all: &[u8], part: &[u8]| {
            let (all, part) = (all.as_ptr_range(), part.as_ptr_range());
            all.start <= part.start && part.end == all.end
        };
        let of_record = record.is_some_and(|r| {
            let same_key = match (self.key, r.key) {
                (Some(a), Some(b)) => std::ptr::eq(a, b),
                (a, b) => a.is_none() && b.is_none(),
            };
            let same_raw = self
                .raw
                .is_none_or(|raw| r.value.is_some_and(|v| is_the_end(v, raw)));
            same_key && same_raw && self.headers.is_empty() && r.headers.is_empty()
        });
        let own = (!of_record).then(|| {
            Box::new(OwnParts {
                key: self.key.map(SmallVec::from_slice),
                raw: self.raw.map(Bytes::copy_from_slice),
                headers: self.headers.into(),
            })
        });
        // The end of the value, in all formats.
        let raw = self.raw.filter(|_| of_record).map(|raw| raw.len() as u32);
        let kept = Kept {
            timestamp: self.timestamp,
            raw,
            own,
        };
        (self.value, kept)
    }

    #[inline]
    pub fn map<W>(self, f: impl FnOnce(V) -> W) -> Item<'a, W> {
        let (value, rest) = self.split();
        rest.with(f(value))
    }
}

/// An item without its value, for a step that goes on later. It is made for each record, so it is small.
pub(crate) struct Kept {
    timestamp: i64,
    /// How many bytes at the end of the value of the record are the encoded value.
    raw: Option<u32>,
    /// `None` if the key and the headers are those of the record.
    own: Option<Box<OwnParts>>,
}

struct OwnParts {
    key: Option<SmallVec<[u8; 32]>>,
    raw: Option<Bytes>,
    headers: Headers,
}

impl Kept {
    /// The record has to be the same as in `keep`.
    pub fn rest<'a>(&'a self, record: Option<&'a RawRecord<'a>>) -> Rest<'a> {
        let (key, headers) = match &self.own {
            Some(own) => (own.key.as_deref(), own.headers.as_ref()),
            None => (record.and_then(|r| r.key), HeadersRef::default()),
        };
        Rest {
            key,
            timestamp: self.timestamp,
            headers,
        }
    }

    pub fn resume<'a, V, R: ReadMode<V>>(
        &'a self,
        record: Option<&'a RawRecord<'a>>,
        held: R::Held,
    ) -> Result<Item<'a, R::Read<'a>>> {
        let item = self.with(record, ());
        let value = R::resume(held, item.raw)?;
        Ok(Item {
            raw: item.raw,
            ..item.split().1.with(value)
        })
    }

    fn with<'a, V>(&'a self, record: Option<&'a RawRecord<'a>>, value: V) -> Item<'a, V> {
        let raw = match &self.own {
            Some(own) => own.raw.as_deref(),
            None => (self.raw.zip(record.and_then(|r| r.value)))
                .map(|(len, value)| &value[value.len() - len as usize..]),
        };
        Item {
            raw,
            ..self.rest(record).with(value)
        }
    }
}

/// A step that may have to wait for state. The others are plain functions, so that they cost nothing.
pub(crate) trait Step<V>: Send + Sync + 'static {
    /// Whether this step can finish without waiting for any of the steps after it.
    fn can_run_at_once(&self) -> bool {
        true
    }

    fn run(&self, cx: &mut Cx<'_>, item: Item<'_, V>) -> impl Future<Output = Result<()>> + Send;
}

/// If everything is in memory, it runs right away. Otherwise it does so when the plain steps are done.
pub(crate) fn waiting<V: Send + 'static>(step: impl Step<V>) -> Consumer<V> {
    let step = Arc::new(step);
    Arc::new(move |cx, item| {
        if cx.complete && step.can_run_at_once() {
            let before = std::mem::replace(&mut cx.at_once, true);
            let done = step.run(cx, item).now_or_never();
            cx.at_once = before;
            return done.expect("there is nothing to wait for");
        }
        let (value, kept) = item.keep(cx.raw_record());
        let step = step.clone();
        cx.later(Waiting { step, kept, value });
        Ok(())
    })
}

/// The rest of a step, with everything that it needs.
pub(crate) trait Later: Send {
    /// `self` stays where it is, so nothing of it is copied.
    fn run<'x>(self: Box<Self>, cx: &'x mut Cx<'_>) -> BoxFuture<'x, Result<()>>;
}

/// The next step with an item that was kept.
struct Pass<V, R: ReadMode<V>> {
    next: Consumer<V, R>,
    kept: Kept,
    value: R::Held,
}

impl<V: 'static, R: ReadMode<V, Held: Send + 'static>> Later for Pass<V, R> {
    fn run<'x>(self: Box<Self>, cx: &'x mut Cx<'_>) -> BoxFuture<'x, Result<()>> {
        let Pass { next, kept, value } = *self;
        let item = kept.resume::<V, R>(cx.raw_record(), value);
        Box::pin(std::future::ready(item.and_then(|item| next(cx, item))))
    }
}

struct Waiting<V, S> {
    step: Arc<S>,
    kept: Kept,
    value: V,
}

impl<V: Send + 'static, S: Step<V>> Later for Waiting<V, S> {
    fn run<'x>(self: Box<Self>, cx: &'x mut Cx<'_>) -> BoxFuture<'x, Result<()>> {
        Box::pin(async move {
            let Waiting { step, kept, value } = *self;
            let item = kept.with(cx.raw_record(), value);
            step.run(cx, item).await
        })
    }
}

/// Another stream of the same topic.
struct Another(Root);

impl Later for Another {
    fn run<'x>(self: Box<Self>, cx: &'x mut Cx<'_>) -> BoxFuture<'x, Result<()>> {
        let (_, r) = cx.record.expect("this is about a record");
        Box::pin(std::future::ready(self.0(cx, r)))
    }
}

struct Job {
    at: usize,
    scope: usize,
    /// If the key is not that of the record: the places of this one.
    frame: Option<Box<[Slot]>>,
    behind: Option<i64>,
    /// Also if one before it has failed.
    always: bool,
    run: Box<dyn Later>,
}

/// The headers without one of them, if it is there.
fn without(headers: HeadersRef<'_>, name: &str) -> Option<Headers> {
    headers.get(name)?;
    let mut headers = Headers::from(headers);
    headers.remove(name);
    Some(headers)
}

/// What happens next with a value. It has no state of its own, so all tasks can share it.
pub(crate) type Consumer<V, R = ()> = Arc<
    dyn for<'c, 'a> Fn(&mut Cx<'c>, Item<'a, <R as ReadMode<V>>::Read<'a>>) -> Result<()>
        + Send
        + Sync,
>;

/// Reads the time of a record that has a value.
pub(crate) type ReadTime = Arc<dyn Fn(&Origins<'_>, &RawRecord<'_>) -> Option<i64> + Send + Sync>;

/// How to read the values of topics.
pub(crate) struct Origins<'a> {
    pub schemas: &'a Schemas,
}

impl Origins<'_> {
    /// `internal` is for topics that only this application writes.
    pub fn read<'a, V: Value<C>, C: 'static, R: ReadMode<V>>(
        &self,
        raw: &'a [u8],
        r: &RawRecord<'_>,
        internal: bool,
    ) -> Result<R::Read<'a>> {
        R::decode::<C>(raw, r.headers, self.schemas, internal)
    }
}

/// Reads a record from a topic and passes it on.
pub(crate) type Root = Arc<dyn Fn(&mut Cx<'_>, &RawRecord<'_>) -> Result<()> + Send + Sync>;

pub(crate) fn root<V: Value<C>, C: 'static, R: ReadMode<V>>(
    topic: Arc<str>,
    internal: bool,
    extract: bool,
    next: Consumer<V, R>,
) -> Root {
    Arc::new(move |cx, r| {
        // A record without a value deletes a key in a table. In a stream it means nothing.
        let Some(raw) = r.value else {
            return Ok(());
        };
        let value = (cx.parts.origins().read::<V, C, R>(raw, r, internal))
            .with_context(|| format!("cannot read a record of {topic}"))?;
        if !extract {
            cx.timestamp_by(|| r.timestamp);
        }
        let item = Item {
            key: r.key,
            value,
            // One with a format of its own has the schema of its writer, and our topics have ours.
            raw: (!V::OWN_FORMAT).then(|| if internal { raw } else { V::bare(raw) }),
            timestamp: r.timestamp,
            headers: r.headers,
        };
        next(cx, item)
    })
}

/// The same for a table, where a record without a value deletes the key.
pub(crate) fn table_root<V: Value<C>, C: 'static>(
    topic: Arc<str>,
    next: Consumer<Option<V>>,
) -> Root {
    Arc::new(move |cx, r| {
        let value = r
            .value
            .map(|raw| cx.parts.origins().read::<V, C, ()>(raw, r, false))
            .transpose();
        let value = value.with_context(|| format!("cannot read a record of {topic}"))?;
        cx.timestamp_by(|| r.timestamp);
        let item = Item {
            key: r.key,
            value,
            raw: None,
            timestamp: r.timestamp,
            headers: r.headers,
        };
        next(cx, item)
    })
}

pub(crate) fn forward(external: usize) -> Root {
    Arc::new(move |cx, r| {
        cx.timestamp_by(|| r.timestamp);
        let sink = cx.parts.external_at[external];
        cx.output.send_external(sink, r.timestamp, r.key, r.value);
        Ok(())
    })
}

/// Passes values on to several consumers, which are known when the topology is complete.
pub(crate) struct Tee<V, R: ReadMode<V> = ()> {
    new: Mutex<Vec<Consumer<V, R>>>,
    consumers: OnceLock<Vec<Consumer<V, R>>>,
    clone: OnceLock<fn(&V) -> V>,
}

impl<V: Send + 'static, R: ReadMode<V>> Tee<V, R> {
    pub fn new() -> Self {
        Tee {
            new: Mutex::default(),
            consumers: OnceLock::new(),
            clone: OnceLock::new(),
        }
    }

    pub fn clone_with(&self, clone: fn(&V) -> V) {
        self.clone.get_or_init(|| clone);
    }

    pub fn add(&self, consumer: Consumer<V, R>) {
        self.new.lock().expect("no panics here").push(consumer);
    }

    /// After that, `add` has no effect any more.
    pub fn complete(&self) {
        let consumers = std::mem::take(&mut *self.new.lock().expect("no panics here"));
        let _ = self.consumers.set(consumers);
    }

    #[inline]
    pub fn is_used(&self) -> bool {
        self.consumers.get().is_some_and(|c| !c.is_empty())
    }

    pub fn branch<'a>(&self, cx: &mut Cx<'_>, item: Item<'a, R::Read<'a>>) -> Result<()>
    where
        R::Read<'a>: Clone,
        R::Held: Send + 'static,
    {
        let Some((last, others)) = self.consumers.get().and_then(|c| c.split_last()) else {
            return Ok(());
        };
        for next in others {
            let copy = Item {
                value: item.value.clone(),
                ..item
            };
            cx.pass_read::<V, R>(next, copy)?;
        }
        cx.pass_read::<V, R>(last, item)
    }
}

impl<V: Send + 'static> Tee<V> {
    pub fn copy(&self, value: &V) -> V {
        self.clone.get().expect("set before a consumer is added")(value)
    }

    #[inline]
    /// All of them get it, even if one fails. Otherwise a table that depends on this one would miss a change for good
    /// when the error is skipped.
    pub fn push_to_all(&self, cx: &mut Cx<'_>, item: Item<'_, V>) -> Result<()>
    where
        V: Copy,
    {
        if !self.is_used() {
            return Ok(());
        }
        let (value, rest) = item.split();
        let all = self.consumers.get().map_or(&[][..], |c| c);
        let mut result = Ok(());
        for next in all {
            result = both(result, cx.pass_always(next, rest.with(value)));
        }
        result
    }

    pub fn push(&self, cx: &mut Cx<'_>, item: Item<'_, V>) -> Result<()> {
        let Some((last, others)) = self.consumers.get().and_then(|c| c.split_last()) else {
            return Ok(());
        };
        for next in others {
            let copy = Item {
                value: self.copy(&item.value),
                ..item
            };
            cx.pass(next, copy)?;
        }
        cx.pass(last, item)
    }
}

/// What the operators of a task work with.
pub(crate) struct Cx<'c> {
    stores: &'c [StoreSlot],
    parts: &'c Parts,
    output: &'c mut Output,
    /// Position of the current record in the chunk.
    at: usize,
    own: &'c mut Own,
    limits: Limits,
    /// Where the key comes from, see `Flow`.
    scope: usize,
    partition: i32,
    /// How many windows a tick closes at once.
    pub round: usize,
    gates: &'c Gates,
    bug: Option<Bug>,
    /// The time of what is being sent on, if it was held back. Others with a lower time have been sent before.
    behind: Option<i64>,
    /// The record that everything here comes from, and its source. There is none for a tick.
    record: Option<(usize, &'c RawRecord<'c>)>,
    /// If functions for other records can be in the middle at the same time.
    lane: Option<&'c Lane>,
    /// Where all of them send.
    main: &'c AtomicRefCell<Output>,
    /// All state is in memory.
    complete: bool,
    /// A step runs in the middle of plain ones, so it cannot wait. What comes behind it does so later.
    at_once: bool,
}

/// What belongs to the function that is running.
#[derive(Default)]
struct Own {
    scratch: BytesMut,
    /// Where the other keys are, one inside of the other: one place for each store.
    frames: Vec<Slot>,
    /// The time of the record.
    extracted: Option<i64>,
    /// For which step.
    calls: Vec<(usize, Call, Work)>,
    /// Steps that go on when the plain ones are done.
    jobs: Vec<Job>,
    /// What went wrong in the plain steps, if there are others left to do.
    error: Option<Error>,
}

impl<'c> Cx<'c> {
    /// Keep a step's number across the wait, not an `Arc` that all CPUs would count for every record.
    pub fn processor<P: 'static>(&self, step: usize) -> &'c P {
        self.parts.processors[step]
            .downcast_ref()
            .expect("the topology knows the type")
    }

    pub fn time(&self) -> i64 {
        self.output.slice.time
    }

    /// The time for a step behind these gates. It is lower than that of the task: whatever comes through a gate has
    /// at least this time.
    pub fn time_behind(&self, gates: &[Arc<Gate>]) -> i64 {
        if self.has(Bug::IgnoreGates) {
            return self.time();
        }
        let time = time_behind(self.time(), gates, self.gates);
        self.behind.map_or(time, |b| time.min(b))
    }

    pub fn raw_record(&self) -> Option<&'c RawRecord<'c>> {
        self.record.map(|(_, r)| r)
    }

    pub fn has(&self, bug: Bug) -> bool {
        self.bug == Some(bug)
    }

    /// Calls the next step. Whoever does that more than once uses this: if a step before this one has to wait, this one waits
    /// too. So everything happens in the same order, and after an error nothing else does, whether the state is in memory or
    /// not.
    #[inline]
    pub fn pass<V: Send + 'static>(&mut self, next: &Consumer<V>, item: Item<'_, V>) -> Result<()> {
        self.pass_read::<V, ()>(next, item)
    }

    fn pass_read<'a, V: 'static, R: ReadMode<V, Held: Send + 'static>>(
        &mut self,
        next: &Consumer<V, R>,
        item: Item<'a, R::Read<'a>>,
    ) -> Result<()> {
        if self.own.jobs.is_empty() {
            return next(self, item);
        }
        self.pass_later::<V, R>(next, item);
        Ok(())
    }

    /// The same for steps that also have to see it if those before them fail.
    #[inline]
    pub fn pass_always<V: Send + 'static>(
        &mut self,
        next: &Consumer<V>,
        item: Item<'_, V>,
    ) -> Result<()> {
        if self.own.jobs.is_empty() {
            return next(self, item);
        }
        self.pass_later::<V, ()>(next, item);
        self.own.jobs.last_mut().expect("just added").always = true;
        Ok(())
    }

    fn pass_later<'a, V: 'static, R: ReadMode<V, Held: Send + 'static>>(
        &mut self,
        next: &Consumer<V, R>,
        item: Item<'a, R::Read<'a>>,
    ) {
        let (value, kept) = item.keep(self.raw_record());
        let next = next.clone();
        self.later(Pass::<V, R> {
            next,
            kept,
            value: R::hold(value),
        });
    }

    /// Runs the rest of a step when the plain functions before it are done. Whoever waits for them calls `settle`.
    pub fn later(&mut self, rest: impl Later + 'static) {
        let run = Box::new(rest);
        let frame = self.at.checked_sub(FRAMES);
        let frame = frame.map(|f| self.own.frames[f..f + self.stores.len()].into());
        self.own.jobs.push(Job {
            at: self.at,
            scope: self.scope,
            frame,
            behind: self.behind,
            always: false,
            run,
        });
    }

    /// Whether `settle` has something to do.
    #[inline]
    pub fn is_unsettled(&self) -> bool {
        !self.at_once && (!self.own.jobs.is_empty() || self.output.has_much())
    }

    /// After something was sent: does everything that comes behind it, and waits if there is much that could not leave yet
    /// (F-4).
    #[inline]
    pub async fn settle(&mut self) -> Result<()> {
        if !self.is_unsettled() {
            return Ok(());
        }
        self.run_nested().await
    }

    /// They can lead to others, so this can be inside of itself.
    fn run_nested(&mut self) -> BoxFuture<'_, Result<()>> {
        Box::pin(self.run_jobs())
    }

    async fn run_jobs(&mut self) -> Result<()> {
        let mut result = Ok(());
        // One of them can lead to others. Those are done before the next one, as if one function called the other.
        if self.own.jobs.len() == 1 {
            let job = self.own.jobs.pop().expect("there is one");
            result = self.run(job).await;
        } else {
            for job in std::mem::take(&mut self.own.jobs) {
                if result.is_ok() || job.always {
                    result = both(result, self.run(job).await);
                }
            }
        }
        if self.output.has_much() {
            self.let_out().await;
        }
        result
    }

    async fn run(&mut self, job: Job) -> Result<()> {
        let before = (self.at, self.scope, self.behind);
        let frame = self.own.frames.len();
        (self.at, self.scope, self.behind) = (job.at, job.scope, job.behind);
        if let Some(slots) = job.frame {
            self.own.frames.extend(slots);
            self.at = FRAMES + frame;
        }
        let result = job.run.run(self).await;
        let result = both(result, self.settle().await);
        self.own.frames.truncate(frame);
        (self.at, self.scope, self.behind) = before;
        match job.behind {
            Some(_) => {
                result.map_err(|e| e.context(HeldBack("a result that was due before".into())))
            }
            None => result,
        }
    }

    /// Not a part of the futures around it, because it is large, and those are made for each record.
    #[cold]
    fn let_out(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let Some(lane) = self.lane else {
                return self.output.leave().await;
            };
            let spent = self.main.borrow().spent();
            let _waiting = spent
                .as_ref()
                .map(|s| s.waiting(crate::activity::Activity::Output));
            lane.turn().await;
            let out = {
                let mut main = self.main.borrow_mut();
                main.release(self.output);
                main.way_out()
            };
            if let Some((way, batches)) = out {
                way.wait(batches).await;
            }
        })
    }

    /// Waits until all records before this one are done. From here on, nobody else changes anything.
    pub async fn take_turn(&mut self) {
        if let Some(lane) = self.lane.filter(|_| !self.has(Bug::OutOfTurn)) {
            lane.turn().await;
        }
    }

    /// What is sent from here on was held back until this time. Returns what `behind` has to be again after that.
    pub fn hold_back(&mut self, time: i64) -> Option<i64> {
        let before = self.behind;
        self.behind = Some(before.map_or(time, |b| b.min(time)));
        before
    }

    pub fn release(&mut self, before: Option<i64>) {
        self.behind = before;
    }

    /// Goes on with this item when `work` is done. All of them are done before the next checkpoint.
    pub fn call(&mut self, step: usize, item: Item<'_, ()>, work: Work) {
        let keep = matches!(self.parts.on_error, Policy::DeadLetters(_));
        let origin = self.record.map(|(source, r)| Origin::new(source, r, keep));
        let call = Call {
            key: item.key.map(bytes::Bytes::copy_from_slice),
            timestamp: item.timestamp,
            headers: item.headers.into(),
            at: self.at,
            // The place may be used for another key by then.
            scope: (self.at >= FRAMES).then_some(self.scope),
            time: self.time(),
            behind: self.behind,
            origin,
            cause: self.output.cause.clone(),
        };
        self.own.calls.push((self.parts.call_at[step], call, work));
    }

    /// How long calls may take.
    pub fn call_limits(&self) -> Limits {
        self.limits
    }

    pub fn timestamp_by(&mut self, f: impl FnOnce() -> i64) -> i64 {
        // It can be known already, if there are ticks before it.
        let timestamp = *self.own.extracted.get_or_insert_with(f);
        self.output.slice.record(timestamp);
        timestamp
    }

    /// The store with that number in the topology, and the place of the current key.
    #[inline]
    pub fn store<S: Value<C>, C: 'static>(&self, store: usize) -> (RefMut<'_, Cache<S, C>>, Slot) {
        let i = self.parts.store_at[store];
        (self.cache(i).borrow_mut(), self.slot_of(i))
    }

    /// Where the entry of the current key is.
    #[inline]
    fn slot_of(&self, i: usize) -> Slot {
        match self.at.checked_sub(FRAMES) {
            None => self.stores[i].slots[self.at],
            Some(frame) => self.own.frames[frame + i],
        }
    }

    #[inline]
    fn cache<S: Value<C>, C: 'static>(&self, i: usize) -> &AtomicRefCell<Cache<S, C>> {
        let any = &*self.stores[i].store as &dyn Any;
        any.downcast_ref().expect("the topology knows the type")
    }

    /// The value of the current key in that store, without changing it.
    pub fn peek<S: Value<C>, C: 'static>(&self, store: usize) -> Option<Ref<'_, S>> {
        let i = self.parts.store_at[store];
        let slot = self.slot_of(i);
        Ref::filter_map(self.cache::<S, C>(i).borrow(), |s| s.value(slot))
    }

    /// The same for any key, as far as it is in memory.
    pub fn find<S: Value>(&self, store: usize, key: &[u8]) -> Option<Ref<'_, S>> {
        let store = self.whole_ref(store);
        Ref::filter_map(store, |s| s.find(key))
    }

    fn whole_ref<S: Value>(&self, store: usize) -> Ref<'_, Cache<S>> {
        self.cache(self.parts.store_at[store]).borrow()
    }

    pub fn whole<S: Value>(&self, store: usize) -> RefMut<'_, Cache<S>> {
        self.cache(self.parts.store_at[store]).borrow_mut()
    }

    /// Makes sure that the entries of these keys are in memory. For several of them, this is much faster than one after the
    /// other.
    pub fn load<'k>(&self, store: usize, keys: impl IntoIterator<Item = &'k [u8]>) -> Loading<'_> {
        self.stores[self.parts.store_at[store]].load(keys)
    }

    /// The value of a key.
    pub async fn read<S: Value>(&mut self, store: usize, key: &[u8]) -> Option<Ref<'_, S>> {
        self.load(store, [key]).await;
        self.find(store, key)
    }

    /// The place of a key for changing its value, after it was loaded.
    pub async fn slot(&mut self, store: usize, key: &[u8]) -> Slot {
        self.load(store, [key]).await;
        self.stores[self.parts.store_at[store]].store.place(key)
    }

    /// Up to `n` live keys. Each piece requests at most the missing count, but deletions can require more pieces.
    pub async fn first_keys<S: Value>(
        &mut self,
        store: usize,
        from: &[u8],
        to: &[u8],
        n: usize,
    ) -> Vec<Bytes> {
        loop {
            let found = self.whole_ref::<S>(store).first_keys(from, to, n);
            match found {
                Ok(keys) => return keys,
                Err(needed) => self.load_range(store, needed).await,
            }
        }
    }

    /// Calls `f` for the entries of a range, when all of them are there.
    pub async fn read_range<S: Value>(
        &mut self,
        store: usize,
        range: &KeyRange,
        mut f: impl FnMut(&[u8], &S) -> Result<()> + Send,
    ) -> Result<()> {
        loop {
            let needed = {
                let store = self.whole_ref::<S>(store);
                match store.range(range) {
                    Ok(mut entries) => return entries.try_for_each(|(key, value)| f(key, value)),
                    Err(needed) => needed,
                }
            };
            self.load_range(store, needed).await;
        }
    }

    async fn load_range(&mut self, store: usize, needed: Needed) {
        let s = &self.stores[self.parts.store_at[store]];
        load_range(&*s.store, &s.loader, needed, IterationOrder::Ascending).await;
    }

    /// Runs `f` with another key than that of the record, or with none. The stores behind it find the state of that key.
    pub async fn with_key<T>(
        &mut self,
        scope: usize,
        key: Option<&[u8]>,
        f: impl FnOnce(&mut Self) -> Result<T> + Send,
    ) -> Result<T> {
        let frame = self.enter(scope, key).await;
        let result = f(self);
        self.exit(frame);
        result
    }

    /// The same for something that waits, until `exit`.
    pub async fn enter(&mut self, scope: usize, key: Option<&[u8]>) -> Frame {
        let (stores, parts) = (self.stores, self.parts);
        for (s, part) in stores.iter().zip(&parts.stores) {
            if let Some(key) = part.key_in(scope, key) {
                s.load([key]).await;
            }
        }
        let frame = Frame {
            len: self.own.frames.len(),
            at: self.at,
            scope: self.scope,
        };
        for (s, part) in stores.iter().zip(&parts.stores) {
            let key = part.key_in(scope, key);
            let slot = key.map_or(Slot::UNUSED, |key| s.store.place(key));
            self.own.frames.push(slot);
        }
        (self.at, self.scope) = (FRAMES + frame.len, scope);
        frame
    }

    pub fn exit(&mut self, frame: Frame) {
        (self.at, self.scope) = (frame.at, frame.scope);
        self.own.frames.truncate(frame.len);
    }

    /// Writes a value of a table before the next checkpoint does.
    pub fn send_output<O>(&mut self, to: &Outputs<O>, key: &[u8], value: Option<&O>, at: i64) {
        to.send(self.parts, self.output, key, value, at);
    }

    /// Writes to one of the sinks of a table. `find` gives it the value.
    pub fn send_found<O>(
        &mut self,
        to: &Out<O>,
        key: &[u8],
        at: i64,
        find: impl FnOnce(&Self, &mut dyn FnMut(Option<&O>)),
    ) {
        let parts = self.parts;
        // It only reads, and does not need the output.
        let mut output = std::mem::take(self.output);
        find(self, &mut |value| {
            (to.write)(parts, &mut output, key, value, at)
        });
        *self.output = output;
    }

    /// For a table without a store, where the next checkpoint could not find out what has changed. `was` tells whether
    /// the key had a value before.
    pub fn keep_newest<O>(
        &mut self,
        to: &Outputs<O>,
        key: &[u8],
        value: Option<&O>,
        was: bool,
        at: i64,
    ) {
        self.output.newest(Some(was));
        self.send_output(to, key, value, at);
        self.output.newest(None);
    }

    /// The record came too late for this store. It counts, and goes to the dead letters if there are any.
    pub fn late(&mut self, store: &str) {
        self.output.late += 1;
        if let (Policy::DeadLetters(sink), Some((source, r))) = (&self.parts.on_error, self.record)
        {
            let more = [("kstreams.store", store)];
            (self.parts).dead_letter(*sink, self.partition, source, r, "late", &more, self.output);
        }
    }

    /// It came after the result of its window was sent.
    pub fn corrects(&mut self) {
        self.output.corrections += 1;
    }

    pub fn kind(&self, store: usize) -> StoreKind {
        self.parts.stores[self.parts.store_at[store]].kind
    }

    /// The store itself, for a function that must not borrow anything from here.
    pub fn handle<S: Value>(&self, store: usize) -> Handle<S> {
        let s = &self.stores[self.parts.store_at[store]];
        let any = s.store.clone() as Arc<dyn Any + Send + Sync>;
        Handle {
            cache: any.downcast().expect("the topology knows the type"),
            loader: s.loader.clone(),
        }
    }

    /// Lanes use the wire key. Distinct wire keys must not decode to the same state prefix (F-6).
    pub fn check_key(&mut self, wire: &[u8], key: &impl Key) -> Result<()> {
        let buf = self.scratch();
        buf.clear();
        key.write(buf);
        anyhow::ensure!(&buf[..] == wire, "noncanonical key for state");
        Ok(())
    }

    pub fn state_key<K: Key>(&mut self, wire: &[u8]) -> Result<K> {
        let key = K::read(wire)?;
        self.check_key(wire, &key)?;
        Ok(key)
    }

    /// A buffer that can be used until it is given back.
    pub fn scratch(&mut self) -> &mut BytesMut {
        &mut self.own.scratch
    }

    #[inline]
    pub fn send<V: Value<C>, C: 'static>(&mut self, sink: usize, item: Item<'_, V>) {
        let Item {
            key,
            value,
            raw,
            timestamp,
            headers,
        } = item;
        let internal = self.parts.internal[sink];
        let sink = self.parts.sink_at[sink];
        // It names the schema of the value that it came with. Whoever writes bytes has to know what is in there (G-2).
        let clean = match raw {
            None if !headers.is_empty()
                && !is_bytes::<V>()
                && self.bug != Some(Bug::KeepSchemaId) =>
            {
                without(headers, VALUE_HEADER)
            }
            _ => None,
        };
        let headers = clean.as_ref().map_or(headers, Headers::as_ref);
        match raw {
            Some(raw) => (self.output).send(sink, timestamp, key, Some(raw), headers),
            None => (self.output).send_value(sink, timestamp, key, Some(&value), headers, internal),
        }
    }

    #[inline]
    pub fn send_external<V: Value>(&mut self, sink: usize, item: Item<'_, V>) {
        let sink = self.parts.external_at[sink];
        if let Some(raw) = item.raw {
            self.output
                .send_external(sink, item.timestamp, item.key, Some(raw));
        } else {
            self.output
                .send_external_value(sink, item.timestamp, item.key, Some(&item.value));
        }
    }

    #[inline]
    pub fn send_read<'a, V: Value<C>, C: 'static, R: ReadMode<V>>(
        &mut self,
        sink: usize,
        item: Item<'_, R::Read<'a>>,
    ) -> Result<()> {
        if let Some(raw) = item.raw {
            self.output.send(
                self.parts.sink_at[sink],
                item.timestamp,
                item.key,
                Some(raw),
                item.headers,
            );
        } else {
            let (value, rest) = item.split();
            self.send(sink, rest.with(R::materialize(value)?));
        }
        Ok(())
    }

    #[inline]
    pub fn send_to<'a, V: Value<C>, C: 'static, R: ReadMode<V>>(
        &mut self,
        sink: usize,
        key: &impl Key,
        item: Item<'_, R::Read<'a>>,
    ) -> Result<()> {
        let mut buf = std::mem::take(&mut self.own.scratch);
        buf.clear();
        key.write(&mut buf);
        // It is about the key that the record had.
        let clean = match item.headers.is_empty() {
            true => None,
            false => without(item.headers, KEY_HEADER),
        };
        let result = self.send_read::<V, C, R>(
            sink,
            Item {
                key: Some(&buf),
                headers: clean.as_ref().map_or(item.headers, Headers::as_ref),
                ..item
            },
        );
        self.own.scratch = buf;
        result
    }
}

/// A store for a function that only knows its own entries.
pub(crate) struct Handle<S> {
    pub cache: Arc<AtomicRefCell<Cache<S>>>,
    /// `None` in tests without a database, where everything is in memory.
    pub loader: Option<Arc<Loader>>,
}

impl<S> Clone for Handle<S> {
    fn clone(&self) -> Self {
        Handle {
            cache: self.cache.clone(),
            loader: self.loader.clone(),
        }
    }
}

impl<S> Handle<S> {
    /// See `Waits::fail`.
    pub async fn fail(&self, e: Error) -> ! {
        match &self.loader {
            Some(loader) => loader.fail(e).await,
            None => panic!("{e:#}"),
        }
    }
}

/// What was before `Cx::enter`.
pub(crate) struct Frame {
    len: usize,
    at: usize,
    scope: usize,
}

/// Waits for entries, if some of them are not in memory.
pub(crate) struct Loading<'a>(Option<BoxFuture<'a, ()>>);

impl Future for Loading<'_> {
    type Output = ();

    #[inline]
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        match &mut self.0 {
            None => Poll::Ready(()),
            Some(work) => work.poll_unpin(cx),
        }
    }
}

pub(crate) fn load<'a, 'k>(
    store: &'a dyn StateStore,
    loader: &'a Option<Arc<Loader>>,
    keys: impl IntoIterator<Item = &'k [u8]>,
) -> Loading<'a> {
    let missing = keys.into_iter().filter(|key| !store.knows(key));
    let missing: Vec<_> = missing.map(Bytes::copy_from_slice).collect();
    if missing.is_empty() {
        return Loading(None);
    }
    Loading(Some(Box::pin(async move {
        let loader = loader.as_ref().expect("everything is in memory");
        let loaded = loader.wait(loader.get(missing)).await;
        for (key, value) in loaded {
            if let Err(e) = store.add_loaded(&key, value.as_deref()) {
                loader.fail(e).await
            }
        }
    })))
}

/// The same for a range, or for a part of it. Now that part is known.
pub(crate) async fn load_range(
    store: &dyn StateStore,
    loader: &Option<Arc<Loader>>,
    needed: Needed,
    order: IterationOrder,
) {
    let loader = loader.as_ref().expect("everything is in memory");
    let (entries, range) = loader.wait(loader.piece(needed, order)).await;
    for (key, value) in entries {
        if let Err(e) = store.add_loaded(&key, Some(&value)) {
            loader.fail(e).await
        }
    }
    store.loaded_range(range);
}

/// A sub-topology that is ready to run, the same for all tasks.
pub(crate) struct Parts {
    pub processors: Vec<Arc<dyn Any + Send + Sync>>,
    /// How many calls each `map_async` has open at most.
    pub calls: Vec<usize>,
    pub call_at: Vec<usize>,
    pub ticks: Vec<crate::tick::Tick>,
    /// The sink, the scope of the key, and what to do.
    pub repairs: Vec<(usize, usize, Repair)>,
    pub sources: Vec<SourcePart>,
    pub stores: Vec<StorePart>,
    /// From the number of a store or sink in the topology to the one in this part of it.
    pub store_at: Vec<usize>,
    pub sink_at: Vec<usize>,
    /// Whether only this application reads it, for each sink of the topology.
    pub internal: Vec<bool>,
    /// Set before the first record.
    pub schemas: OnceLock<Arc<Schemas>>,
    pub external_at: Vec<usize>,
    pub external: Vec<Binding>,
    pub on_error: Policy,
    /// Of the whole topology.
    pub gates: usize,
    /// Those before the topics that are written.
    pub sent_behind: Vec<Arc<Gate>>,
}

pub(crate) struct SourcePart {
    pub topic: String,
    /// Another part of this application writes it.
    pub internal: bool,
    pub roots: Vec<Root>,
    pub times: Vec<ReadTime>,
    /// The time is in the value.
    pub extracts_time: bool,
    /// Records without a value mean something.
    pub table: bool,
    /// Its values can only be read with the schemas of their writers.
    pub needs_schemas: bool,
    /// Stores that need the state of each key that comes from here.
    pub stores: Vec<usize>,
}

/// Which entries of a store a record needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StoreKind {
    /// That of its key.
    Keyed,
    /// The only one there is.
    Single,
    /// Those that a function asks for: all start with the key of the record, or none of them.
    Map { keyed: bool },
}

#[derive(Clone)]
pub(crate) struct StorePart {
    pub kind: StoreKind,
    /// Where the keys come from, see `Flow`.
    pub scopes: Vec<usize>,
    pub new: fn() -> Arc<dyn StateStore>,
    /// Writes what has changed to the sinks of a table: to those that are written early what has changed since the last
    /// time, and to the others what has changed since the last checkpoint.
    pub flush: Option<Flush>,
}

impl StorePart {
    /// The key of its entry, if steps in this scope use it.
    fn key_in<'k>(&self, scope: usize, key: Option<&'k [u8]>) -> Option<&'k [u8]> {
        match (self.kind, key) {
            (StoreKind::Single, _) => Some(&[]),
            (StoreKind::Keyed, Some(key)) if self.scopes.contains(&scope) => Some(key),
            _ => None,
        }
    }
}

pub(crate) type Flush = Arc<dyn Fn(&Parts, &dyn StateStore, &mut Output, When, i64) + Send + Sync>;

/// Writes the value that a key of a table has now to its topic.
pub(crate) type Repair =
    Arc<dyn for<'x, 'c> Fn(&'x mut Cx<'c>, &'x [u8]) -> BoxFuture<'x, Result<()>> + Send + Sync>;

/// A sink of a table.
pub(crate) struct Out<O> {
    /// If it is a topic.
    pub sink: Option<usize>,
    pub write: Box<Write<O>>,
}

/// Writes a value. `None` deletes the key.
type Write<O> = dyn Fn(&Parts, &mut Output, &[u8], Option<&O>, i64) + Send + Sync;

impl<O> Out<O> {
    fn when(&self, parts: &Parts, out: &Output) -> When {
        match self.sink {
            Some(sink) if out.is_early(parts.sink_at[sink]) => When::Early,
            _ => When::Late,
        }
    }
}

/// The sinks of a table, which are known when the topology is complete.
pub(crate) struct Outputs<O> {
    new: Mutex<Vec<Option<Out<O>>>>,
    all: OnceLock<Vec<Out<O>>>,
}

impl<O> Outputs<O> {
    pub fn new() -> Self {
        Outputs {
            new: Mutex::default(),
            all: OnceLock::new(),
        }
    }

    /// Returns its number.
    pub fn add(&self, out: Out<O>) -> usize {
        let mut new = self.new.lock().expect("no panics here");
        new.push(Some(out));
        new.len() - 1
    }

    /// Takes one out again, that somebody else will write to.
    pub fn take(&self, i: usize) -> Option<Out<O>> {
        self.new.lock().expect("no panics here")[i].take()
    }

    pub fn complete(&self) {
        let all = std::mem::take(&mut *self.new.lock().expect("no panics here"));
        let _ = self.all.set(all.into_iter().flatten().collect());
    }

    pub fn is_used(&self) -> bool {
        self.all.get().is_some_and(|all| !all.is_empty())
    }

    fn all(&self) -> &[Out<O>] {
        self.all.get().map_or(&[], |all| all)
    }

    pub fn send(&self, parts: &Parts, out: &mut Output, key: &[u8], value: Option<&O>, at: i64) {
        for sink in self.all() {
            (sink.write)(parts, out, key, value, at);
        }
    }

    /// Those of one kind, or `None` if there are none.
    pub fn of(&self, parts: &Parts, out: &Output, when: When) -> Option<Sinks<'_, O>> {
        let is = |o: &&Out<O>| o.when(parts, out) == when;
        let some: SmallVec<_> = self.all().iter().filter(is).collect();
        (!some.is_empty()).then_some(Sinks(some))
    }
}

/// Some of the sinks of a table.
pub(crate) struct Sinks<'a, O>(SmallVec<[&'a Out<O>; 4]>);

impl<O> Sinks<'_, O> {
    pub fn send(&self, parts: &Parts, out: &mut Output, key: &[u8], value: Option<&O>, at: i64) {
        for sink in &self.0 {
            (sink.write)(parts, out, key, value, at);
        }
    }
}

pub(crate) enum Policy {
    Fail,
    Skip,
    /// The sink for the records.
    DeadLetters(usize),
}

/// Writes what has changed in a table with one entry for each key. `show` makes the result from the state.
pub(crate) fn flush<A: Value<C>, C: 'static, O: 'static>(
    outputs: Arc<Outputs<O>>,
    show: impl Fn(&A, &mut dyn FnMut(&O)) + Send + Sync + 'static,
) -> Flush {
    Arc::new(move |parts, store, out, when, at| {
        let Some(outputs) = outputs.of(parts, out, when) else {
            return;
        };
        let store = cache_of::<A, C>(store).borrow();
        for (key, value) in store.changed(when) {
            out.cause = store.cause(when, key);
            match value {
                None => outputs.send(parts, out, key, None, at),
                Some(value) => show(value, &mut |value| {
                    outputs.send(parts, out, key, Some(value), at)
                }),
            }
        }
        out.cause = None;
    })
}

pub(crate) fn cache_of<S: Value<C>, C: 'static>(
    store: &dyn StateStore,
) -> &AtomicRefCell<Cache<S, C>> {
    let any = store as &dyn Any;
    any.downcast_ref().expect("made for this type")
}

/// Places from here on are those of `with_key`.
const FRAMES: usize = 1 << 40;

struct StoreSlot {
    store: Arc<dyn StateStore>,
    /// See `Handle`.
    loader: Option<Arc<Loader>>,
    /// Where the key of each record of the chunk is.
    slots: Vec<Slot>,
}

impl StoreSlot {
    fn load<'k>(&self, keys: impl IntoIterator<Item = &'k [u8]>) -> Loading<'_> {
        load(&*self.store, &self.loader, keys)
    }
}

/// What the functions of a task use together. It only changes while none of them is in the middle.
struct Core {
    parts: Arc<Parts>,
    partition: i32,
    stores: Vec<StoreSlot>,
    round: usize,
    gates: Gates,
    bug: Option<Bug>,
    /// The output of the task, while functions for several records run.
    main: AtomicRefCell<Output>,
    /// All state is in memory.
    complete: bool,
}

/// A task of a sub-topology.
pub(crate) struct Graph {
    core: Arc<Core>,
    /// Map-driven ticks: tick, local store, writes seen at the end of the last turn.
    watching: Vec<(usize, usize, Option<u64>)>,
    at: usize,
    /// The next one that is prefetched begins another. Not when `at` is 0, because there are chunks without records.
    chunk_is_over: bool,
    timestamp: i64,
    own: Own,
    calls: Calls,
    tracing: Tracing,
    /// Of the record that is not done yet.
    cause: Option<Cause>,
    /// Records whose functions wait (F-6).
    lanes: Lanes<Box<Apart>>,
    /// To be used again.
    #[expect(
        clippy::vec_box,
        reason = "they are large, and go to a function and back"
    )]
    spare: Vec<Box<Apart>>,
}

/// What a function has for itself while others are in the middle.
#[derive(Default)]
struct Apart {
    own: Own,
    output: Output,
}

/// What a record is processed with.
struct With<'a> {
    at: usize,
    own: &'a mut Own,
    output: &'a mut Output,
    limits: Limits,
    lane: Option<&'a Lane>,
}

impl With<'_> {
    fn again(&mut self) -> With<'_> {
        With {
            at: self.at,
            own: self.own,
            output: self.output,
            limits: self.limits,
            lane: self.lane,
        }
    }
}

impl Graph {
    pub fn new(parts: Arc<Parts>, partition: i32) -> Self {
        let store = |s: &StorePart| StoreSlot {
            store: (s.new)(),
            loader: None,
            slots: Vec::new(),
        };
        Graph {
            watching: parts
                .ticks
                .iter()
                .enumerate()
                .filter_map(|(i, t)| Some((i, parts.store_at[t.on_write?], None)))
                .collect(),
            calls: Calls::new(&parts.calls),
            core: Arc::new(Core {
                stores: parts.stores.iter().map(store).collect(),
                gates: Gates::new(parts.gates),
                bug: None,
                parts,
                partition,
                round: 1000,
                main: AtomicRefCell::default(),
                complete: true,
            }),
            at: 0,
            chunk_is_over: false,
            timestamp: 0,
            own: Own::default(),
            tracing: Tracing::default(),
            cause: None,
            lanes: Lanes::default(),
            spare: Vec::new(),
        }
    }

    fn core(&mut self) -> &mut Core {
        Arc::get_mut(&mut self.core).expect("no function is in the middle")
    }
}

impl Parts {
    /// What to do with a record whose processing has failed.
    fn failed(
        &self,
        partition: i32,
        source: usize,
        r: &RawRecord<'_>,
        e: crate::Error,
        output: &mut Output,
    ) -> Result<()> {
        // Whoever comes too late cannot be blamed for a result that was due before.
        if e.is::<HeldBack>() {
            return Err(e);
        }
        let topic = &self.sources[source].topic;
        let at = format!("{topic}, partition {partition}, offset {}", r.offset);
        if let Some(trace) = output.traced() {
            trace.failed(&e);
        }
        match self.on_error {
            Policy::Fail => return Err(e.context(at)),
            Policy::Skip => {
                output.failed += 1;
                tracing::warn!("skipped a record of {at}: {e:#}");
            }
            Policy::DeadLetters(sink) => {
                output.failed += 1;
                let why = format!("{e:#}");
                self.dead_letter(sink, partition, source, r, &why, &[], output);
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn dead_letter(
        &self,
        sink: usize,
        partition: i32,
        source: usize,
        r: &RawRecord<'_>,
        why: &str,
        more: &[(&str, &str)],
        output: &mut Output,
    ) {
        let mut headers: crate::Headers = r.headers.into();
        headers.insert("kstreams.error", why);
        headers.insert("kstreams.topic", &self.sources[source].topic);
        headers.insert("kstreams.partition", partition.to_string());
        headers.insert("kstreams.offset", r.offset.to_string());
        for (name, value) in more {
            headers.insert(name, value);
        }
        output.send(sink, r.timestamp, r.key, r.value, headers.as_ref());
    }
}

/// Marks an error in a step after a gate.
#[derive(Debug)]
pub(crate) struct HeldBack(pub String);

impl std::fmt::Display for HeldBack {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// The send may have taken responsibility for earlier records too. This is never a skippable record error.
pub(crate) fn cancelled_send() -> crate::Error {
    anyhow::anyhow!("send cancelled before completion")
        .context(HeldBack("unfinished output".into()))
}

/// The result of two steps that both have to run. An error that cannot be skipped counts more.
pub(crate) fn both(a: Result<()>, b: Result<()>) -> Result<()> {
    match (a, b) {
        (Err(a), Err(b)) if b.is::<HeldBack>() && !a.is::<HeldBack>() => Err(b),
        (a, b) => a.and(b),
    }
}

impl Core {
    fn cx<'a>(&'a self, with: With<'a>) -> Cx<'a> {
        Cx {
            stores: &self.stores,
            parts: &self.parts,
            output: with.output,
            at: with.at,
            own: with.own,
            limits: with.limits,
            scope: 0,
            partition: self.partition,
            round: self.round,
            gates: &self.gates,
            bug: self.bug,
            behind: None,
            record: None,
            lane: with.lane,
            main: &self.main,
            complete: self.complete,
            at_once: false,
        }
    }

    fn changes_come_from(&self, span: Option<&SpanContext>) {
        for s in &self.stores {
            s.store.changes_come_from(span);
        }
    }

    /// Everything that this does belongs to the trace of a record. While it waits, others can go on.
    async fn traced<T>(&self, cause: Option<&Cause>, work: impl Future<Output = T>) -> T {
        let mut work = pin!(work);
        let span = cause.and_then(Cause::span);
        std::future::poll_fn(|cx| {
            let _active = cause.map(Cause::enter);
            if span.is_some() {
                self.changes_come_from(span.as_ref());
            }
            let result = work.as_mut().poll(cx);
            if span.is_some() {
                self.changes_come_from(None);
            }
            result
        })
        .await
    }

    /// The same for the plain steps, which do not wait.
    #[inline(never)]
    fn begin_traced(
        &self,
        cause: &Cause,
        source: usize,
        r: &RawRecord<'_>,
        with: With<'_>,
    ) -> Result<()> {
        let _active = cause.enter();
        let span = cause.span();
        if span.is_some() {
            self.changes_come_from(span.as_ref());
        }
        let result = self.begin(source, r, with);
        if span.is_some() {
            self.changes_come_from(None);
        }
        result
    }

    /// Runs the plain steps. The others are in `Own::jobs` after that, if there are any.
    #[inline]
    fn begin(&self, source: usize, r: &RawRecord<'_>, with: With<'_>) -> Result<()> {
        let from = &self.parts.sources[source];
        for &i in &from.stores {
            let s = &self.stores[i];
            if let Some(slot) = s.slots.get(with.at + AHEAD)
                && *slot != Slot::UNUSED
            {
                s.store.soon(*slot);
            }
        }
        let mut cx = self.cx(with);
        cx.record = Some((source, r));
        let mut result = Ok(());
        for root in &from.roots {
            let done = match cx.own.jobs.is_empty() {
                true => root(&mut cx, r),
                // As in `Cx::pass`.
                false => {
                    cx.later(Another(root.clone()));
                    cx.own.jobs.last_mut().expect("just added").always = true;
                    Ok(())
                }
            };
            result = both(result, done);
        }
        if cx.own.jobs.is_empty() {
            return self.conclude(source, r, result, cx.output);
        }
        cx.own.error = result.err();
        Ok(())
    }

    /// All streams of the topic have seen the record. If several of them have failed, that counts once.
    #[inline]
    fn conclude(
        &self,
        source: usize,
        r: &RawRecord<'_>,
        result: Result<()>,
        output: &mut Output,
    ) -> Result<()> {
        match result {
            Ok(()) => Ok(()),
            Err(e) => (self.parts).failed(self.partition, source, r, e, output),
        }
    }

    /// Runs the others.
    async fn settle(&self, source: usize, r: &RawRecord<'_>, with: With<'_>) -> Result<()> {
        let mut cx = self.cx(with);
        cx.record = Some((source, r));
        let begun = cx.own.error.take().map_or(Ok(()), Err);
        let result = both(begun, cx.run_jobs().await);
        self.conclude(source, r, result, cx.output)
    }
}

impl Graph {
    fn with<'a>(&'a mut self, output: &'a mut Output) -> (&'a Core, With<'a>) {
        let with = With {
            at: self.at,
            own: &mut self.own,
            output,
            limits: self.calls.limits,
            lane: None,
        };
        (&self.core, with)
    }

    pub fn has_wake_map(&self) -> bool {
        !self.watching.is_empty()
    }

    pub fn wakes(&self, i: usize) -> bool {
        self.core.parts.ticks[i].on_write.is_some()
    }

    /// Check once on startup, then only after a writer has added work. Replays restore the
    /// map, not this hint. The tick itself reports any work it could not finish.
    pub fn woken(&self) -> impl Iterator<Item = usize> + '_ {
        self.watching.iter().filter_map(|&(i, store, seen)| {
            (Some(self.core.stores[store].store.writes()) != seen).then_some(i)
        })
    }

    /// A step can be due both because time advanced and because it has work left (T-16).
    pub fn next_tick(
        &self,
        start: usize,
        before: i64,
        now: i64,
        unfinished: impl Fn(usize) -> bool,
    ) -> Option<usize> {
        let Core { parts, gates, .. } = &*self.core;
        (start..parts.ticks.len())
            .find(|&i| unfinished(i) || (parts.ticks[i].due)(gates, before, now))
    }

    /// The rest of what `process` has begun, see there.
    pub async fn settle(
        &mut self,
        source: usize,
        r: &RawRecord<'_>,
        output: &mut Output,
    ) -> Result<()> {
        let cause = self.cause.take();
        let (core, with) = self.with(output);
        match &cause {
            None => core.settle(source, r, with).await?,
            Some(cause) => {
                let work: BoxFuture<'_, _> = Box::pin(core.settle(source, r, with));
                core.traced(Some(cause), work).await?;
                output.cause = None;
            }
        }
        self.done_with();
        Ok(())
    }

    fn done_with(&mut self) {
        if let Some(timestamp) = self.own.extracted.take() {
            self.timestamp = self.timestamp.max(timestamp);
        }
        self.start_calls();
        self.at += 1;
        self.chunk_is_over = true;
    }

    /// Those that functions have asked for.
    #[inline]
    fn start_calls(&mut self) {
        // Most applications have none, and this is called for each record.
        if self.own.calls.is_empty() {
            return;
        }
        for (step, call, work) in self.own.calls.drain(..) {
            self.calls.add(step, call, work);
        }
    }

    /// Decodes a record to find out its time, before any step of the user runs. Errors still go through the ordinary policy.
    fn extract(&mut self, source: usize, record: &RawRecord<'_>, output: &mut Output) {
        let from = &self.core.parts.sources[source];
        if record.value.is_none() && from.table {
            output.slice.record(record.timestamp);
        } else if record.value.is_some() {
            let origins = self.core.parts.origins();
            self.own.extracted = from.times.iter().find_map(|read| read(&origins, record));
            if let Some(time) = self.own.extracted {
                output.slice.record(time);
            }
        }
    }
}

impl Parts {
    pub fn origins(&self) -> Origins<'_> {
        Origins {
            schemas: self.schemas.get().expect("set before the first record"),
        }
    }
}

impl Graph {
    pub fn set_schemas(&mut self, schemas: &Arc<Schemas>) {
        self.core.parts.schemas.get_or_init(|| schemas.clone());
    }

    /// Whether the schemas of the records have to be loaded before anything else is done with them.
    pub fn needs_schemas(&self, source: usize) -> bool {
        self.core.parts.sources[source].needs_schemas
    }

    pub fn external_sinks(&self) -> &[Binding] {
        &self.core.parts.external
    }

    pub fn stores(&self) -> Vec<&dyn StateStore> {
        self.core.stores.iter().map(|s| &*s.store).collect()
    }

    /// Whether all state is in memory, so that nobody has to wait for it.
    pub fn set_complete(&mut self, complete: bool) {
        let core = self.core();
        core.complete = complete;
        core.stores
            .iter()
            .for_each(|s| s.store.set_complete(complete));
    }

    /// Where each of the stores gets what is not in memory.
    pub fn connect(&mut self, loaders: Vec<Loader>) {
        for (s, loader) in self.core().stores.iter_mut().zip(loaders) {
            s.loader = Some(Arc::new(loader));
        }
    }

    #[inline]
    /// Called for each record of a chunk before `process`, to name the keys it will need with
    /// [`Cache::want`]. `source` is the index of the topic in the sub-topology.
    pub fn prefetch(&mut self, source: usize, record: &RawRecord<'_>) -> Result<()> {
        self.prefetch_all(source, std::slice::from_ref(record))
    }

    /// The same for many of them.
    pub fn prefetch_all(&mut self, source: usize, records: &[RawRecord<'_>]) -> Result<()> {
        if records.is_empty() {
            return Ok(());
        }
        if self.chunk_is_over {
            (self.chunk_is_over, self.at) = (false, 0);
            self.core().stores.iter_mut().for_each(|s| s.slots.clear());
            self.tracing.next_chunk();
        }
        self.tracing.read(records);
        let Core { parts, stores, .. } = self.core();
        let from = &parts.sources[source].stores;
        if parts.sources.len() > 1 {
            // The records of a chunk come from different sources, and each of them has a place in every store.
            let others = (0..stores.len()).filter(|i| !from.contains(i));
            let unused = || std::iter::repeat_n(Slot::UNUSED, records.len());
            others.for_each(|i| stores[i].slots.extend(unused()));
        }
        let keys = records.iter().map(|r| r.key.unwrap_or_default());
        let keys: SmallVec<[&[u8]; 32]> = keys.collect();
        for &i in from {
            let s = &mut stores[i];
            match parts.stores[i].kind {
                StoreKind::Keyed => s.store.want_all(&keys, &mut s.slots),
                StoreKind::Single => {
                    let slot = s.store.want(&[]);
                    s.slots.extend(std::iter::repeat_n(slot, records.len()));
                }
                StoreKind::Map { .. } => {}
            }
        }
        Ok(())
    }

    #[inline]
    /// Called for the same records in the same order. Returns whether something is left to do that may wait. Then
    /// `settle` does it, before anything else happens.
    pub fn process(
        &mut self,
        source: usize,
        r: &RawRecord<'_>,
        output: &mut Output,
    ) -> Result<bool> {
        let from = &self.core.parts.sources[source];
        let cause = (self.tracing).start(self.at, source, from, self.core.partition, r);
        match cause {
            None => {
                let (core, with) = self.with(output);
                core.begin(source, r, with)?;
            }
            Some(cause) => {
                output.cause = Some(cause.clone());
                let (core, with) = self.with(output);
                core.begin_traced(&cause, source, r, with)?;
                self.cause = Some(cause);
            }
        }
        if !self.own.jobs.is_empty() {
            return Ok(true);
        }
        if self.cause.take().is_some() {
            output.cause = None;
        }
        self.done_with();
        Ok(false)
    }

    /// Whether functions may have to wait for state that `prefetch` has not named. Then those for other keys can go on
    /// meanwhile (F-6): instead of `process`, there is `note_time` and `start` for each record, and `poll_next` until all
    /// of them are done.
    pub fn may_wait(&self) -> bool {
        // Other keys than that of the record are not known before.
        let may_wait = |s: &StorePart| {
            matches!(s.kind, StoreKind::Map { .. }) || s.scopes.iter().any(|scope| *scope != 0)
        };
        self.core.parts.stores.iter().any(may_wait)
    }

    /// Moves the time of the task on to that of this record.
    pub fn note_time(&mut self, source: usize, record: &RawRecord<'_>, output: &mut Output) {
        self.extract(source, record, output);
    }

    /// Whether the record can start, if there are `most` at the same time.
    pub fn has_room(&self, key: Option<&[u8]>, most: usize) -> bool {
        let key = key.filter(|_| self.core.bug != Some(Bug::SameKey));
        self.lanes.has_room(key, most)
    }

    pub fn start(&mut self, source: usize, r: &RawRecord<'_>, key: Option<&[u8]>, output: &Output) {
        let from = &self.core.parts.sources[source];
        let cause = (self.tracing).start(self.at, source, from, self.core.partition, r);
        let mut apart = self.spare.pop().unwrap_or_default();
        apart.own.extracted = self.own.extracted.take();
        apart.output.hold(output);
        let (at, limits) = (self.at, self.calls.limits);
        let (core, origin) = (self.core.clone(), Origin::new(source, r, true));
        self.lanes.start(key, |lane| async move {
            let Apart { own, output } = &mut *apart;
            output.cause = cause.clone();
            let mut with = With {
                at,
                own,
                output,
                limits,
                lane: Some(&lane),
            };
            let r = origin.record();
            let work = async {
                core.begin(source, &r, with.again())?;
                core.settle(source, &r, with.again()).await
            };
            core.traced(cause.as_ref(), work).await?;
            apart.output.cause = None;
            Ok(apart)
        });
        self.at += 1;
        self.chunk_is_over = true;
    }

    /// Waits until the first of those that have started is done. `None` if there are none.
    pub fn poll_next(
        &mut self,
        cx: &mut Context<'_>,
        output: &mut Output,
    ) -> Poll<Option<Result<()>>> {
        // They may use it when it is their turn.
        std::mem::swap(&mut *self.core.main.borrow_mut(), output);
        let done = self.lanes.poll_next(cx);
        std::mem::swap(&mut *self.core.main.borrow_mut(), output);
        let done = match std::task::ready!(done) {
            None => return Poll::Ready(None),
            Some(Err(e)) => return Poll::Ready(Some(Err(e))),
            Some(Ok(done)) => done,
        };
        let mut apart = done;
        output.release(&mut apart.output);
        if let Some(timestamp) = apart.own.extracted.take() {
            self.timestamp = self.timestamp.max(timestamp);
        }
        for (step, call, work) in apart.own.calls.drain(..) {
            self.calls.add(step, call, work);
        }
        self.spare.push(apart);
        Poll::Ready(Some(Ok(())))
    }

    /// What decides about the order of records from several sources (T-6).
    pub fn timestamp(&self, source: usize, r: &RawRecord<'_>) -> i64 {
        let from = &self.core.parts.sources[source];
        let origins = self.core.parts.origins();
        let read = || from.times.iter().find_map(|t| t(&origins, r));
        match r.value {
            Some(_) if from.extracts_time => read().unwrap_or(r.timestamp),
            _ => r.timestamp,
        }
    }

    pub fn has_ticks(&self) -> bool {
        !self.core.parts.ticks.is_empty()
    }

    /// For each of them, see `Tick::id`.
    pub fn tick_ids(&self) -> Vec<Option<u32>> {
        self.core.parts.ticks.iter().map(|t| t.id).collect()
    }

    pub fn advance_record(&mut self, source: usize, record: &RawRecord<'_>, output: &mut Output) {
        let from = &self.core.parts.sources[source];
        // Most records do not cause a tick, and then their time is known soon enough when they are processed.
        if !from.extracts_time {
            let before = output.slice.time;
            let mut slice = output.slice;
            slice.record(record.timestamp);
            if slice.time == before || self.due(0, before, slice.time).is_none() {
                return;
            }
        }
        self.extract(source, record, output);
    }

    pub fn due(&self, start: usize, before: i64, now: i64) -> Option<usize> {
        self.next_tick(start, before, now, |_| false)
    }

    /// Whether everything that is sent from here on has at least this time, except for late records.
    pub fn sent_time(&self, now: i64) -> i64 {
        match self.core.bug {
            Some(Bug::IgnoreGates) => now,
            _ => time_behind(now, &self.core.parts.sent_behind, &self.core.gates),
        }
    }

    /// From here on there are spans, and for every so many records that have no trace it starts one. Not for 0.
    pub fn trace(&mut self, spans: Arc<Spans>, one_in: u64) {
        self.tracing = Tracing::new(spans, one_in);
    }

    /// How many windows a tick closes at once.
    pub fn set_round(&mut self, windows: usize, bug: Option<Bug>) {
        let core = self.core();
        (core.round, core.bug) = (windows, bug);
    }

    pub fn tick<'x>(
        &'x mut self,
        i: usize,
        partitions: i32,
        wake_round: usize,
        output: &'x mut Output,
    ) -> BoxFuture<'x, Result<Ticked>> {
        Box::pin(async move {
            let parts = self.core.parts.clone();
            let tick = &parts.ticks[i];
            let now = output.slice.time;
            let (core, with) = self.with(output);
            let partition = core.partition;
            let mut cx = core.cx(With { at: 0, ..with });
            if tick.on_write.is_some() {
                cx.round = cx.round.min(wake_round);
            }
            let frame = cx.enter(tick.scope, None).await;
            let result = (tick.call)(&mut cx, partition, partitions).await;
            let settled = cx.settle().await;
            cx.exit(frame);
            let result = result.and_then(|fired| settled.map(|()| fired));
            let Fired { sent, again, open } = result.with_context(|| {
                format!(
                    "tick of {} at {now} ms, partition {partition} of {partitions} (no current key)",
                    tick.name
                )
            })?;
            if tick.on_write.is_some() {
                for (index, store, seen) in &mut self.watching {
                    if *index == i {
                        *seen = Some(self.core.stores[*store].store.writes());
                    }
                }
            }
            if let Some(gate) = &tick.gate {
                self.core().gates.ticked(gate, now, open);
            }
            if sent {
                self.timestamp = self.timestamp.max(now);
            }
            let changed = sent || self.core.stores.iter().any(|s| s.store.dirty());
            let counts = tick.id.is_some();
            self.start_calls();
            Ok(Ticked {
                changed,
                again,
                counts,
            })
        })
    }

    /// The sinks with values that can be written again, see `repair`.
    pub fn repairs(&self) -> Vec<usize> {
        let repairs = &self.core.parts.repairs;
        repairs.iter().map(|(sink, ..)| *sink).collect()
    }

    /// Writes the value again that a key of a table has now.
    pub fn repair<'x>(
        &'x mut self,
        sink: usize,
        key: &'x [u8],
        output: &'x mut Output,
    ) -> BoxFuture<'x, Result<()>> {
        Box::pin(async move {
            let parts = self.core.parts.clone();
            let of = |(s, ..): &&(usize, usize, Repair)| *s == sink;
            let (_, scope, repair) = parts.repairs.iter().find(of).expect("one of them");
            let (core, with) = self.with(output);
            let mut cx = core.cx(With { at: 0, ..with });
            let frame = cx.enter(*scope, None).await;
            let result = repair(&mut cx, key).await;
            cx.exit(frame);
            result
        })
    }

    /// Calls that have to be finished before the next checkpoint, if there can be any.
    pub fn calls(&mut self) -> Option<&mut Calls> {
        Some(&mut self.calls).filter(|c| c.has_steps())
    }

    /// Goes on with a result.
    pub fn finish<'x>(
        &'x mut self,
        answered: Answered,
        output: &'x mut Output,
    ) -> BoxFuture<'x, Result<()>> {
        Box::pin(async move {
            let Answered { call, result } = answered;
            output.cause = call.cause.clone();
            // As if there had been no waiting.
            let now = std::mem::replace(&mut output.slice.time, call.time);
            let core = self.core.clone();
            let (_, with) = self.with(&mut *output);
            let mut cx = core.cx(With {
                at: call.at,
                ..with
            });
            cx.behind = call.behind;
            let raw = call.origin.as_ref().map(Origin::record);
            cx.record = (call.origin.as_ref().zip(raw.as_ref())).map(|(o, r)| (o.source, r));
            let next = async {
                let key = call.key.as_deref();
                let item = Item {
                    key,
                    value: (),
                    raw: None,
                    timestamp: call.timestamp,
                    headers: call.headers.as_ref(),
                };
                let finish = result?;
                let done = match call.scope {
                    None => finish(&mut cx, item),
                    Some(scope) => cx.with_key(scope, key, |cx| finish(cx, item)).await,
                };
                both(done, cx.settle().await)
            };
            // The next steps belong to the trace of the record too.
            let done = core.traced(call.cause.as_ref(), next).await;
            output.slice.time = now;
            if let Err(e) = done {
                if call.behind.is_some() {
                    // A late record may have triggered this close. It cannot be blamed for it (W-7).
                    return Err(e.context(HeldBack("a result that was due before".into())));
                }
                let (Some(origin), Some(raw)) = (&call.origin, &raw) else {
                    return Err(e.context("after a tick"));
                };
                (core.parts).failed(core.partition, origin.source, raw, e, output)?;
            }
            drop(core);
            output.cause = None;
            self.timestamp = self.timestamp.max(call.timestamp);
            self.start_calls();
            Ok(())
        })
    }

    /// Tables are also written between two checkpoints.
    pub fn track_tables(&mut self) {
        for (s, part) in self.core.stores.iter().zip(&self.core.parts.stores) {
            if part.flush.is_some() {
                s.store.track();
            }
        }
    }

    /// Whether there is something for `send_tables(When::Early)`.
    pub fn has_unsent_tables(&self, output: &Output) -> bool {
        self.core.stores.iter().any(|s| s.store.unsent()) || output.has_newest()
    }

    /// Writes what has changed in tables. Before each checkpoint this is called for both kinds of outputs.
    pub fn send_tables(&mut self, output: &mut Output, when: When) {
        for (s, part) in self.core.stores.iter().zip(&self.core.parts.stores) {
            if let Some(flush) = &part.flush {
                flush(&self.core.parts, &*s.store, output, when, self.timestamp);
            }
            if when == When::Early {
                s.store.sent();
            }
        }
        output.send_newest(when);
    }
}

#[cfg(test)]
mod tests {
    use kafka_client::compression::KafkaCompression;
    use kafka_client::records::{Stamp, batches};

    use super::*;
    use crate::{Topic, Topology};

    const A: Topic<String, u64> = Topic::new("a");
    const B: Topic<String, u64> = Topic::new("b");
    const OUT: Topic<String, u64> = Topic::new("out");

    /// Two sources and two stores, one of which only sees one of the sources.
    fn topology() -> Topology {
        let t = Topology::new("app");
        let a = t.stream(A);
        a.clone()
            .count("only a")
            .changes()
            .map(|n| n + 1000)
            .to(OUT);
        a.merge(t.stream(B))
            .reduce("both", |x, y| x * 3 + y)
            .changes()
            .to(OUT);
        t
    }

    /// Processes chunks of a certain size, like a task does. After each one, there can be one `without` records.
    fn run(chunk: usize, without: bool) -> Vec<(String, u64)> {
        let subs = topology().subs().unwrap();
        let mut p = (subs[0].processor)(0);
        p.set_schemas(&Arc::new(Schemas::own()));
        let mut out = Output::new([("out".into(), 1)]);
        let values: Vec<_> = (0..60u64)
            .map(|i| (format!("k{}", i * i % 7), i.to_be_bytes()))
            .collect();
        // Chunks of both sources in turns. Each source has its own order, so the result is the same only if
        // the order between them is too: b comes in the second half.
        for (source, values) in values.chunks(30).enumerate() {
            for chunk in values.chunks(chunk) {
                let records: Vec<_> = (chunk.iter())
                    .map(|(k, v)| RawRecord {
                        offset: 0,
                        timestamp: 0,
                        key: Some(k.as_bytes()),
                        value: Some(v),
                        headers: HeadersRef::default(),
                    })
                    .collect();
                for r in &records {
                    p.prefetch(source, r).unwrap();
                }
                p.stores().into_iter().for_each(|s| drop(s.take_wanted()));
                for r in &records {
                    p.process(source, r, &mut out).unwrap();
                }
                if without {
                    // Such as the end of a transaction.
                    p.prefetch_all(source, &[]).unwrap();
                }
            }
        }
        let mut batch = out.take_all().0.remove(0).2;
        let data = batch.finish(KafkaCompression::None, Stamp::NONE).unwrap();
        let batch = batches(data).unwrap().remove(0);
        let mut buf = Vec::new();
        let records = batch.records(&mut buf).unwrap().map(Result::unwrap);
        let read = |r: RawRecord<'_>| {
            let key = <String as Key>::read(r.key.unwrap()).unwrap();
            (key, <u64 as Value>::read(r.value.unwrap()).unwrap())
        };
        records.map(read).collect()
    }

    #[test]
    fn the_size_of_chunks_does_not_matter() {
        let one_by_one = run(1, false);
        assert_eq!(one_by_one.len(), 90);
        for chunk in [2, 7, 30] {
            assert_eq!(run(chunk, false), one_by_one, "in chunks of {chunk}");
        }
    }

    /// It once left the places of the old keys behind, so the next chunk got the state of others.
    #[test]
    fn a_chunk_without_records_leaves_nothing_behind() {
        for chunk in [1, 2, 7, 30] {
            assert_eq!(run(chunk, true), run(1, false), "in chunks of {chunk}");
        }
    }
}
