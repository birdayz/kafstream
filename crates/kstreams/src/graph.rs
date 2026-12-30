//! The operators of a sub-topology, as functions that call each other.

use std::any::Any;
use std::sync::{Arc, Mutex, OnceLock};

use anyhow::Context as _;
use bytes::BytesMut;
use kafka_client::records::{Headers, HeadersRef, Record as RawRecord};
use opentelemetry::trace::SpanContext;
use schema_registry::wire::{KEY_HEADER, VALUE_HEADER};
use smallvec::SmallVec;

use crate::avro::Schemas;
use crate::calls::{Answered, Call, Calls, Origin, Work};
use crate::gate::{Gate, Gates, time_behind};
use crate::output::{Output, When};
use crate::sink::Binding;
use crate::store::{AHEAD, Cache, Slot, StateStore, not_loaded};
use crate::stream::Rest;
use crate::telemetry::{Cause, Spans, Tracing};
use crate::tick::{Fired, Ticked};
use crate::topology::TaskProcessor;
use crate::value::is_bytes;
use crate::world::Bug;
use crate::{Key, Result, Value};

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
    pub fn split(self) -> (V, Rest<'a>) {
        let rest = Rest {
            key: self.key,
            timestamp: self.timestamp,
            headers: self.headers,
        };
        (self.value, rest)
    }

    #[inline]
    pub fn map<W>(self, f: impl FnOnce(V) -> W) -> Item<'a, W> {
        let (value, rest) = self.split();
        rest.with(f(value))
    }
}

/// The headers without one of them, if it is there.
fn without(headers: HeadersRef<'_>, name: &str) -> Option<Headers> {
    headers.get(name)?;
    let mut headers = Headers::from(headers);
    headers.remove(name);
    Some(headers)
}

/// What happens next with a value. It has no state of its own, so all tasks can share it.
pub(crate) type Consumer<V> =
    Arc<dyn for<'c, 'a> Fn(&mut Cx<'c>, Item<'a, V>) -> Result<()> + Send + Sync>;

/// Reads the time of a record that has a value.
pub(crate) type ReadTime = Arc<dyn Fn(&Origins<'_>, &RawRecord<'_>) -> Option<i64> + Send + Sync>;

/// How to read the values of topics.
pub(crate) struct Origins<'a> {
    pub schemas: &'a Schemas,
}

impl Origins<'_> {
    /// `internal` is for topics that only this application writes.
    pub fn read<V: Value>(&self, raw: &[u8], r: &RawRecord<'_>, internal: bool) -> Result<V> {
        match internal {
            true => V::read(raw),
            false => V::read_topic(raw, r.headers, self.schemas),
        }
    }
}

/// Reads a record from a topic and passes it on.
pub(crate) type Root = Arc<dyn Fn(&mut Cx<'_>, &RawRecord<'_>) -> Result<()> + Send + Sync>;

pub(crate) fn root<V: Value>(
    topic: Arc<str>,
    internal: bool,
    extract: bool,
    next: Consumer<V>,
) -> Root {
    Arc::new(move |cx, r| {
        // A record without a value deletes a key in a table. In a stream it means nothing.
        let Some(raw) = r.value else {
            return Ok(());
        };
        let value = (cx.parts.origins().read(raw, r, internal))
            .with_context(|| format!("cannot read a record of {topic}"))?;
        if !extract {
            cx.timestamp_by(|| r.timestamp);
        }
        let item = Item {
            key: r.key,
            value,
            // One with a format of its own has the schema of its writer, and our topics have ours.
            raw: (!V::OWN_FORMAT).then(|| V::bare(raw)),
            timestamp: r.timestamp,
            headers: r.headers,
        };
        next(cx, item)
    })
}

/// The same for a table, where a record without a value deletes the key.
pub(crate) fn table_root<V: Value>(topic: Arc<str>, next: Consumer<Option<V>>) -> Root {
    Arc::new(move |cx, r| {
        let value = r
            .value
            .map(|raw| cx.parts.origins().read(raw, r, false))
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
pub(crate) struct Tee<V> {
    new: Mutex<Vec<Consumer<V>>>,
    consumers: OnceLock<Vec<Consumer<V>>>,
    clone: OnceLock<fn(&V) -> V>,
}

impl<V> Tee<V> {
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

    pub fn add(&self, consumer: Consumer<V>) {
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
        let (value, rest) = item.split();
        let all = self.consumers.get().map_or(&[][..], |c| c);
        let mut result = Ok(());
        for next in all {
            result = both(result, next(cx, rest.with(value)));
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
            next(cx, copy)?;
        }
        last(cx, item)
    }
}

/// What the operators of a task work with.
pub(crate) struct Cx<'c> {
    stores: &'c mut [StoreSlot],
    parts: &'c Parts,
    output: &'c mut Output,
    /// Position of the current record in the chunk.
    at: usize,
    scratch: &'c mut BytesMut,
    /// Only to find out which state is needed. So nothing may leave the task.
    pub look_ahead: bool,
    extracted: &'c mut Option<i64>,
    calls: &'c mut Calls,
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
}

impl Cx<'_> {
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

    pub fn has(&self, bug: Bug) -> bool {
        self.bug == Some(bug)
    }

    /// Sends something on that was held back.
    pub fn sending<T>(&mut self, time: i64, f: impl FnOnce(&mut Self) -> T) -> T {
        let before = self.behind;
        self.behind = Some(before.map_or(time, |b| b.min(time)));
        let result = f(self);
        self.behind = before;
        result
    }

    /// Goes on with this item when `work` is done. All of them are done before the next checkpoint.
    pub fn call(&mut self, step: usize, item: Item<'_, ()>, work: Work) {
        if self.look_ahead {
            return;
        }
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
        self.calls.add(self.parts.call_at[step], call, work);
    }

    /// How long calls may take.
    pub fn call_limits(&self) -> crate::calls::Limits {
        self.calls.limits
    }

    pub fn timestamp_by(&mut self, f: impl FnOnce() -> i64) -> i64 {
        // If a key has to be loaded, the retry sees exactly the same timestamp.
        let timestamp = *self.extracted.get_or_insert_with(f);
        self.output.slice.record(timestamp);
        timestamp
    }

    /// The store with that number in the topology, and the place of the current key.
    #[inline]
    pub fn store<S: Value>(&mut self, store: usize) -> (&mut Cache<S>, Slot) {
        let s = &mut self.stores[self.parts.store_at[store]];
        let any = &mut *s.store as &mut dyn Any;
        let store = any.downcast_mut().expect("the topology knows the type");
        let slot = match self.at.checked_sub(FRAMES) {
            None => s.slots[self.at],
            Some(frame) => s.frames[frame],
        };
        (store, slot)
    }

    /// The value of the current key in that store, without changing it.
    pub fn peek<S: Value>(&self, store: usize) -> Option<&S> {
        let s = &self.stores[self.parts.store_at[store]];
        let store: &Cache<S> = (&*s.store as &dyn Any)
            .downcast_ref()
            .expect("the topology knows the type");
        store.value(match self.at.checked_sub(FRAMES) {
            None => s.slots[self.at],
            Some(frame) => s.frames[frame],
        })
    }

    /// The same for any key, as far as it is in memory.
    pub fn find<S: Value>(&self, store: usize, key: &[u8]) -> Option<&S> {
        let s = &self.stores[self.parts.store_at[store]];
        let store: Option<&Cache<S>> = (&*s.store as &dyn Any).downcast_ref();
        store.expect("the topology knows the type").find(key)
    }

    /// Runs `f` with another key than that of the record, or with none. The stores behind it find the state of that
    /// key. If it is not in memory, this is an error like for a `Map`, and everything is done again.
    pub fn with_key<T>(
        &mut self,
        scope: usize,
        key: Option<&[u8]>,
        f: impl FnOnce(&mut Self) -> Result<T>,
    ) -> Result<T> {
        let mut missing = false;
        let mut frame = 0;
        for (s, part) in self.stores.iter_mut().zip(&self.parts.stores) {
            let slot = match (part.kind, key) {
                (StoreKind::Single, _) => s.store.tick_slot(&[]),
                (StoreKind::Keyed, Some(key)) if part.scopes.contains(&scope) => {
                    s.store.tick_slot(key)
                }
                _ => Slot::UNUSED,
            };
            missing |= s.store.is_missing();
            frame = s.frames.len();
            s.frames.push(slot);
        }
        let before = (self.at, self.scope);
        (self.at, self.scope) = (FRAMES + frame, scope);
        let result = match missing {
            true => Err(not_loaded()),
            false => f(self),
        };
        (self.at, self.scope) = before;
        self.stores
            .iter_mut()
            .for_each(|s| s.frames.truncate(frame));
        result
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

    /// The store itself, for a function that must not borrow anything from here. It has to come back.
    pub fn lend<S: Value>(&mut self, store: usize) -> Cache<S> {
        std::mem::take(self.whole(store))
    }

    pub fn give_back<S: Value>(&mut self, store: usize, lent: Cache<S>) {
        *self.whole(store) = lent;
    }

    pub fn whole<S: Value>(&mut self, store: usize) -> &mut Cache<S> {
        let any = &mut *self.stores[self.parts.store_at[store]].store as &mut dyn Any;
        any.downcast_mut().expect("the topology knows the type")
    }

    /// A buffer that can be used until it is given back.
    pub fn scratch(&mut self) -> &mut BytesMut {
        self.scratch
    }

    #[inline]
    pub fn send<V: Value>(&mut self, sink: usize, item: Item<'_, V>) {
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
    pub fn send_to<V: Value>(&mut self, sink: usize, key: &impl Key, item: Item<'_, V>) {
        let mut buf = std::mem::take(self.scratch);
        buf.clear();
        key.write(&mut buf);
        // It is about the key that the record had.
        let clean = match item.headers.is_empty() {
            true => None,
            false => without(item.headers, KEY_HEADER),
        };
        self.send(
            sink,
            Item {
                key: Some(&buf),
                headers: clean.as_ref().map_or(item.headers, Headers::as_ref),
                ..item
            },
        );
        *self.scratch = buf;
    }
}

/// A sub-topology that is ready to run, the same for all tasks.
pub(crate) struct Parts {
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
    pub new: fn() -> Box<dyn StateStore>,
    /// Writes what has changed to the sinks of a table: to those that are written early what has changed since the last
    /// time, and to the others what has changed since the last checkpoint.
    pub flush: Option<Flush>,
}

pub(crate) type Flush =
    Arc<dyn Fn(&Parts, &mut dyn StateStore, &mut Output, When, i64) + Send + Sync>;

/// Writes the value that a key of a table has now to its topic.
pub(crate) type Repair = Arc<dyn Fn(&mut Cx<'_>, &[u8]) -> Result<()> + Send + Sync>;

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
pub(crate) fn flush<A: Value, O: 'static>(
    outputs: Arc<Outputs<O>>,
    show: impl Fn(&A, &mut dyn FnMut(&O)) + Send + Sync + 'static,
) -> Flush {
    Arc::new(move |parts, store, out, when, at| {
        let Some(outputs) = outputs.of(parts, out, when) else {
            return;
        };
        let store: &Cache<A> = (store as &dyn Any)
            .downcast_ref()
            .expect("made for this type");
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

/// Places from here on are those of `with_key`.
const FRAMES: usize = 1 << 40;

struct StoreSlot {
    store: Box<dyn StateStore>,
    /// Where the key of each record of the chunk is.
    slots: Vec<Slot>,
    /// The same for other keys, one inside of the other.
    frames: Vec<Slot>,
}

/// A task of a sub-topology.
pub(crate) struct Graph {
    parts: Arc<Parts>,
    partition: i32,
    stores: Vec<StoreSlot>,
    at: usize,
    /// The next one that is prefetched begins another. Not when `at` is 0, because there are chunks without records.
    chunk_is_over: bool,
    timestamp: i64,
    extracted: Option<i64>,
    scratch: BytesMut,
    calls: Calls,
    round: usize,
    gates: Gates,
    bug: Option<Bug>,
    tracing: Tracing,
}

impl Graph {
    pub fn new(parts: Arc<Parts>, partition: i32) -> Self {
        let store = |s: &StorePart| StoreSlot {
            store: (s.new)(),
            slots: Vec::new(),
            frames: Vec::new(),
        };
        Graph {
            stores: parts.stores.iter().map(store).collect(),
            calls: Calls::new(&parts.calls),
            gates: Gates::new(parts.gates),
            bug: None,
            parts,
            partition,
            at: 0,
            chunk_is_over: false,
            timestamp: 0,
            extracted: None,
            scratch: BytesMut::new(),
            round: 1000,
            tracing: Tracing::default(),
        }
    }
}

impl Parts {
    /// What to do with a record whose processing has failed. Returns whether it is done with.
    fn failed(
        &self,
        partition: i32,
        source: usize,
        r: &RawRecord<'_>,
        e: crate::Error,
        output: &mut Output,
    ) -> Result<bool> {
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
                return Ok(true);
            }
        }
        Ok(false)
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

/// The result of two steps that both have to run. An error that cannot be skipped counts more.
pub(crate) fn both(a: Result<()>, b: Result<()>) -> Result<()> {
    match (a, b) {
        (Err(a), Err(b)) if b.is::<HeldBack>() && !a.is::<HeldBack>() => Err(b),
        (a, b) => a.and(b),
    }
}

/// What has happened to a record.
#[derive(PartialEq, Eq)]
enum Outcome {
    Done,
    /// Something was not in memory.
    Missing,
}

impl Graph {
    #[inline]
    fn run(
        &mut self,
        source: usize,
        r: &RawRecord<'_>,
        output: &mut Output,
        (careful, look_ahead): (bool, bool),
    ) -> Result<Outcome> {
        let from = &self.parts.sources[source];
        if !look_ahead
            && let Some(cause) = self.tracing.start(self.at, source, from, self.partition, r)
        {
            return self.run_traced(cause, source, r, output, careful);
        }
        self.run_plain(source, r, output, (careful, look_ahead))
    }

    fn changes_come_from(&mut self, span: Option<SpanContext>) {
        for s in &mut self.stores {
            s.store.changes_come_from(span.as_ref());
        }
    }

    /// Everything that comes from this record belongs to its trace.
    #[inline(never)]
    fn run_traced(
        &mut self,
        cause: Cause,
        source: usize,
        r: &RawRecord<'_>,
        output: &mut Output,
        careful: bool,
    ) -> Result<Outcome> {
        let _active = cause.enter();
        let span = cause.span();
        let is_seen = span.is_some();
        if is_seen {
            self.changes_come_from(span);
        }
        output.cause = Some(cause);
        let result = self.run_plain(source, r, output, (careful, false));
        let cause = output.cause.take();
        if is_seen {
            self.changes_come_from(None);
        }
        if matches!(result, Ok(Outcome::Missing)) {
            // It comes again, and that is still the same span.
            self.tracing.again = cause.map(|c| (source, r.offset, c));
        }
        result
    }

    #[inline]
    fn run_plain(
        &mut self,
        source: usize,
        r: &RawRecord<'_>,
        output: &mut Output,
        (careful, look_ahead): (bool, bool),
    ) -> Result<Outcome> {
        let from = &self.parts.sources[source];
        for &i in &from.stores {
            let s = &self.stores[i];
            if let Some(slot) = s.slots.get(self.at + AHEAD)
                && *slot != Slot::UNUSED
            {
                s.store.soon(*slot);
            }
        }
        let mut cx = Cx {
            extracted: &mut self.extracted,
            stores: &mut self.stores,
            parts: &self.parts,
            output,
            at: self.at,
            scratch: &mut self.scratch,
            look_ahead,
            calls: &mut self.calls,
            scope: 0,
            partition: self.partition,
            round: self.round,
            gates: &self.gates,
            bug: self.bug,
            behind: None,
            record: Some((source, r)),
        };
        for root in &from.roots {
            let result = root(&mut cx, r);
            // Not whether there was an error: a function can ignore it, and then do something wrong. There is a
            // proof in `Loading.lean`.
            if careful && cx.stores.iter().any(|s| s.store.is_missing()) {
                return Ok(Outcome::Missing);
            }
            let Err(e) = result else { continue };
            if look_ahead {
                break;
            }
            let (partition, output) = (self.partition, &mut *cx.output);
            if self.parts.failed(partition, source, r, e, output)? {
                // Once is enough, even if other branches fail as well.
                break;
            }
        }
        Ok(Outcome::Done)
    }

    fn done_with(&mut self) {
        if let Some(timestamp) = self.extracted.take() {
            self.timestamp = self.timestamp.max(timestamp);
        }
        self.at += 1;
        self.chunk_is_over = true;
    }
}

impl Parts {
    pub fn origins(&self) -> Origins<'_> {
        Origins {
            schemas: self.schemas.get().expect("set before the first record"),
        }
    }
}

impl TaskProcessor for Graph {
    fn set_schemas(&mut self, schemas: &Arc<Schemas>) {
        self.parts.schemas.get_or_init(|| schemas.clone());
    }

    fn needs_schemas(&self, source: usize) -> bool {
        self.parts.sources[source].needs_schemas
    }

    fn external_sinks(&self) -> &[Binding] {
        &self.parts.external
    }

    fn stores(&mut self) -> Vec<&mut dyn StateStore> {
        self.stores.iter_mut().map(|s| &mut *s.store).collect()
    }

    #[inline]
    fn prefetch(&mut self, source: usize, record: &RawRecord<'_>) -> Result<()> {
        self.prefetch_all(source, std::slice::from_ref(record))
    }

    fn prefetch_all(&mut self, source: usize, records: &[RawRecord<'_>]) -> Result<()> {
        if records.is_empty() {
            return Ok(());
        }
        if self.chunk_is_over {
            (self.chunk_is_over, self.at) = (false, 0);
            self.stores.iter_mut().for_each(|s| s.slots.clear());
            self.tracing.next_chunk();
        }
        self.tracing.read(records);
        let from = &self.parts.sources[source].stores;
        if self.parts.sources.len() > 1 {
            // The records of a chunk come from different sources, and each of them has a place in every store.
            let others = (0..self.stores.len()).filter(|i| !from.contains(i));
            let unused = || std::iter::repeat_n(Slot::UNUSED, records.len());
            others.for_each(|i| self.stores[i].slots.extend(unused()));
        }
        let keys = records.iter().map(|r| r.key.unwrap_or_default());
        let keys: SmallVec<[&[u8]; 32]> = keys.collect();
        for &i in from {
            let s = &mut self.stores[i];
            match self.parts.stores[i].kind {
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
    fn process(&mut self, source: usize, r: &RawRecord<'_>, output: &mut Output) -> Result<()> {
        self.run(source, r, output, (false, false))?;
        self.done_with();
        Ok(())
    }

    fn timestamp(&self, source: usize, r: &RawRecord<'_>) -> i64 {
        let from = &self.parts.sources[source];
        let origins = self.parts.origins();
        let read = || from.times.iter().find_map(|t| t(&origins, r));
        match r.value {
            Some(_) if from.extracts_time => read().unwrap_or(r.timestamp),
            _ => r.timestamp,
        }
    }

    fn may_miss(&self) -> bool {
        // Other keys than that of the record are not known before.
        let may_miss = |s: &StorePart| {
            matches!(s.kind, StoreKind::Map { .. }) || s.scopes.iter().any(|scope| *scope != 0)
        };
        self.parts.stores.iter().any(may_miss)
    }

    fn try_process(
        &mut self,
        source: usize,
        r: &RawRecord<'_>,
        output: &mut Output,
        look_ahead: bool,
    ) -> Result<bool> {
        self.stores.iter_mut().for_each(|s| s.store.begin());
        output.hold();
        let before = self.calls.mark();
        let outcome = self.run(source, r, output, (true, look_ahead))?;
        if look_ahead || outcome == Outcome::Missing {
            output.discard();
            self.calls.forget(&before);
            for s in &mut self.stores {
                s.store.rollback()?;
            }
        } else {
            output.release();
            self.stores.iter_mut().for_each(|s| s.store.commit());
        }
        if look_ahead {
            self.extracted = None;
            self.at += 1;
            return Ok(true);
        }
        if outcome == Outcome::Done {
            self.done_with();
        }
        Ok(outcome == Outcome::Done)
    }

    fn has_ticks(&self) -> bool {
        !self.parts.ticks.is_empty()
    }

    fn tick_ids(&self) -> Vec<Option<u32>> {
        self.parts.ticks.iter().map(|t| t.id).collect()
    }

    fn advance_record(&mut self, source: usize, record: &RawRecord<'_>, output: &mut Output) {
        let from = &self.parts.sources[source];
        // Most records do not cause a tick, and then their time is known soon enough when they are processed.
        if !from.extracts_time {
            let before = output.slice.time;
            let mut slice = output.slice;
            slice.record(record.timestamp);
            if slice.time == before || self.due(0, before, slice.time).is_none() {
                return;
            }
        }
        // Decode before running any user step; errors still go through the ordinary source policy.
        if record.value.is_none() && from.table {
            output.slice.record(record.timestamp);
        } else if record.value.is_some() {
            let origins = self.parts.origins();
            self.extracted = self.parts.sources[source]
                .times
                .iter()
                .find_map(|read| read(&origins, record));
            if let Some(time) = self.extracted {
                output.slice.record(time);
            }
        }
    }

    fn due(&self, start: usize, before: i64, now: i64) -> Option<usize> {
        (start..self.parts.ticks.len())
            .find(|&i| (self.parts.ticks[i].due)(&self.gates, before, now))
    }

    fn sent_time(&self, now: i64) -> i64 {
        match self.bug {
            Some(Bug::IgnoreGates) => now,
            _ => time_behind(now, &self.parts.sent_behind, &self.gates),
        }
    }

    fn trace(&mut self, spans: Arc<Spans>, one_in: u64) {
        self.tracing = Tracing::new(spans, one_in);
    }

    fn set_round(&mut self, windows: usize, bug: Option<Bug>) {
        (self.round, self.bug) = (windows, bug);
    }

    fn try_tick(
        &mut self,
        i: usize,
        partitions: i32,
        output: &mut Output,
    ) -> Result<Option<Ticked>> {
        let tick = &self.parts.ticks[i];
        let now = output.slice.time;
        self.stores.iter_mut().for_each(|s| s.store.begin());
        output.hold();
        let before = self.calls.mark();
        let mut cx = Cx {
            stores: &mut self.stores,
            parts: &self.parts,
            output,
            at: 0,
            scratch: &mut self.scratch,
            look_ahead: false,
            extracted: &mut None,
            calls: &mut self.calls,
            scope: tick.scope,
            partition: self.partition,
            round: self.round,
            gates: &self.gates,
            bug: self.bug,
            behind: None,
            record: None,
        };
        // A missing single value is not None. So this does not even enter user code until it is loaded.
        let result = cx.with_key(tick.scope, None, |cx| {
            (tick.call)(cx, self.partition, partitions)
        });
        if self.stores.iter().any(|s| s.store.is_missing()) {
            output.discard();
            self.calls.forget(&before);
            for s in &mut self.stores {
                s.store.rollback()?;
            }
            return Ok(None);
        }
        let Fired { sent, again, open } = result.with_context(|| {
            format!(
                "tick of {} at {now} ms, partition {} of {partitions} (no current key)",
                tick.name, self.partition
            )
        })?;
        if let Some(gate) = &tick.gate {
            self.gates.ticked(gate, now, open);
        }
        output.release();
        self.stores.iter_mut().for_each(|s| s.store.commit());
        if sent {
            self.timestamp = self.timestamp.max(now);
        }
        let changed = sent || self.stores.iter().any(|s| s.store.dirty());
        Ok(Some(Ticked {
            changed,
            again,
            counts: tick.id.is_some(),
        }))
    }

    fn repairs(&self) -> Vec<usize> {
        self.parts.repairs.iter().map(|(sink, ..)| *sink).collect()
    }

    fn try_repair(&mut self, sink: usize, key: &[u8], output: &mut Output) -> Result<bool> {
        let of = |(s, ..): &&(usize, usize, Repair)| *s == sink;
        let (_, scope, repair) = self.parts.repairs.iter().find(of).expect("one of them");
        self.stores.iter_mut().for_each(|s| s.store.begin());
        output.hold();
        let mut cx = Cx {
            stores: &mut self.stores,
            parts: &self.parts,
            output,
            at: 0,
            scratch: &mut self.scratch,
            look_ahead: false,
            extracted: &mut None,
            calls: &mut self.calls,
            scope: *scope,
            partition: self.partition,
            round: self.round,
            gates: &self.gates,
            bug: self.bug,
            behind: None,
            record: None,
        };
        let result = cx.with_key(*scope, None, |cx| repair(cx, key));
        if self.stores.iter().any(|s| s.store.is_missing()) {
            output.discard();
            for s in &mut self.stores {
                s.store.rollback()?;
            }
            return Ok(false);
        }
        result?;
        output.release();
        self.stores.iter_mut().for_each(|s| s.store.commit());
        Ok(true)
    }

    fn calls(&mut self) -> Option<&mut Calls> {
        Some(&mut self.calls).filter(|c| c.has_steps())
    }

    fn try_finish(
        &mut self,
        answered: &mut Answered,
        output: &mut Output,
        careful: bool,
    ) -> Result<bool> {
        let Answered { call, result } = answered;
        self.stores.iter_mut().for_each(|s| s.store.begin());
        output.hold();
        let before = self.calls.mark();
        // The next steps belong to the trace of the record too.
        let active = call.cause.as_ref().map(Cause::enter);
        output.cause = call.cause.clone();
        self.changes_come_from(call.cause.as_ref().and_then(Cause::span));
        // As if there had been no waiting.
        let now = std::mem::replace(&mut output.slice.time, call.time);
        let mut cx = Cx {
            stores: &mut self.stores,
            parts: &self.parts,
            output,
            at: call.at,
            scratch: &mut self.scratch,
            look_ahead: false,
            extracted: &mut None,
            calls: &mut self.calls,
            scope: 0,
            partition: self.partition,
            round: self.round,
            gates: &self.gates,
            bug: self.bug,
            behind: call.behind,
            record: None,
        };
        let raw = call.origin.as_ref().map(Origin::record);
        cx.record = (call.origin.as_ref().zip(raw.as_ref())).map(|(o, r)| (o.source, r));
        let done = match result {
            Ok(finish) => {
                let key = call.key.as_deref();
                let item = Item {
                    key,
                    value: (),
                    raw: None,
                    timestamp: call.timestamp,
                    headers: call.headers.as_ref(),
                };
                match call.scope {
                    None => finish(&mut cx, item, careful),
                    Some(scope) => cx.with_key(scope, key, |cx| finish(cx, item, careful)),
                }
            }
            Err(e) => Err(e.take().context("the error was handled already")?),
        };
        output.slice.time = now;
        self.changes_come_from(None);
        if self.stores.iter().any(|s| s.store.is_missing()) {
            output.cause = None;
            output.discard();
            self.calls.forget(&before);
            for s in &mut self.stores {
                s.store.rollback()?;
            }
            return Ok(false);
        }
        if let Err(e) = done {
            let (Some(origin), Some(raw)) = (&call.origin, &raw) else {
                return Err(e.context("after a tick"));
            };
            let (parts, partition) = (self.parts.clone(), self.partition);
            parts.failed(partition, origin.source, raw, e, output)?;
        }
        drop(active);
        output.release();
        self.stores.iter_mut().for_each(|s| s.store.commit());
        self.timestamp = self.timestamp.max(call.timestamp);
        Ok(true)
    }

    fn rewind(&mut self) {
        self.at = 0;
    }

    fn track_tables(&mut self) {
        for (s, part) in self.stores.iter_mut().zip(&self.parts.stores) {
            if part.flush.is_some() {
                s.store.track();
            }
        }
    }

    fn has_unsent_tables(&self, output: &Output) -> bool {
        self.stores.iter().any(|s| s.store.unsent()) || output.has_newest()
    }

    fn send_tables(&mut self, output: &mut Output, when: When) {
        for (s, part) in self.stores.iter_mut().zip(&self.parts.stores) {
            if let Some(flush) = &part.flush {
                flush(&self.parts, &mut *s.store, output, when, self.timestamp);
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

    /// Processes chunks of a certain size, like a task does. `careful` is what it does if not all state is in
    /// memory.
    fn run(chunk: usize, careful: bool) -> Vec<(String, u64)> {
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
                if careful {
                    for r in &records {
                        p.try_process(source, r, &mut out, true).unwrap();
                    }
                    p.rewind();
                    for r in &records {
                        assert!(p.try_process(source, r, &mut out, false).unwrap());
                    }
                    // One without records, such as the end of a transaction, comes right after it.
                    p.rewind();
                    continue;
                }
                for r in &records {
                    p.process(source, r, &mut out).unwrap();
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
