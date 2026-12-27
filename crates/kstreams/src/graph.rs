//! The operators of a sub-topology, as functions that call each other.

use std::any::Any;
use std::sync::{Arc, Mutex, OnceLock};

use anyhow::Context as _;
use bytes::BytesMut;
use kafka_client::records::{HeadersRef, Record as RawRecord};

use crate::calls::{Answered, Call, Calls, Origin, Work};
use crate::output::Output;
use crate::sink::Binding;
use crate::store::{Cache, Slot, StateStore};
use crate::stream::Rest;
use crate::topology::TaskProcessor;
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

/// What happens next with a value. It has no state of its own, so all tasks can share it.
pub(crate) type Consumer<V> =
    Arc<dyn for<'c, 'a> Fn(&mut Cx<'c>, Item<'a, V>) -> Result<()> + Send + Sync>;

pub(crate) type ReadTime = Arc<dyn Fn(&[u8], i64) -> Option<i64> + Send + Sync>;

/// Reads a record from a topic and passes it on.
pub(crate) type Root = Arc<dyn Fn(&mut Cx<'_>, &RawRecord<'_>) -> Result<()> + Send + Sync>;

pub(crate) fn root<V: Value>(topic: Arc<str>, extract: bool, next: Consumer<V>) -> Root {
    Arc::new(move |cx, r| {
        // A record without a value deletes a key in a table. In a stream it means nothing.
        let Some(raw) = r.value else {
            return Ok(());
        };
        let value = V::read(raw).with_context(|| format!("cannot read a record of {topic}"))?;
        if !extract {
            cx.timestamp_by(|| r.timestamp);
        }
        let item = Item {
            key: r.key,
            value,
            raw: Some(raw),
            timestamp: r.timestamp,
            headers: r.headers,
        };
        next(cx, item)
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
    /// The record that everything here comes from, and its source. There is none for a tick.
    record: Option<(usize, &'c RawRecord<'c>)>,
}

impl Cx<'_> {
    pub fn time(&self) -> i64 {
        self.output.slice.time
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
            time: self.time(),
            origin,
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
        (store, s.slots[self.at])
    }

    /// Slot zero is reserved for tick sends, which may change key between calls.
    pub fn tick_key(&mut self, key: &[u8]) -> bool {
        for (s, part) in self.stores.iter_mut().zip(&self.parts.stores) {
            if part.kind == StoreKind::Keyed {
                s.slots[0] = s.store.tick_slot(key);
            }
        }
        !self.stores.iter().any(|s| s.store.is_missing())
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

    fn whole<S: Value>(&mut self, store: usize) -> &mut Cache<S> {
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
        let sink = self.parts.sink_at[sink];
        match raw {
            Some(raw) => (self.output).send(sink, timestamp, key, Some(raw), headers),
            None => (self.output).send_value(sink, timestamp, key, Some(&value), headers),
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
        self.send(
            sink,
            Item {
                key: Some(&buf),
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
    pub sources: Vec<SourcePart>,
    pub stores: Vec<StorePart>,
    /// From the number of a store or sink in the topology to the one in this part of it.
    pub store_at: Vec<usize>,
    pub sink_at: Vec<usize>,
    pub external_at: Vec<usize>,
    pub external: Vec<Binding>,
    pub on_error: Policy,
}

pub(crate) struct SourcePart {
    pub topic: String,
    pub roots: Vec<Root>,
    pub times: Vec<ReadTime>,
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
    pub new: fn() -> Box<dyn StateStore>,
    /// Writes all changes since the last checkpoint to these sinks.
    pub flush: fn(&dyn StateStore, &mut Output, &StorePart, i64),
    pub sinks: Vec<usize>,
    pub external: Vec<usize>,
}

pub(crate) enum Policy {
    Fail,
    Skip,
    /// The sink for the records.
    DeadLetters(usize),
}

pub(crate) fn flush<A: Value>(store: &dyn StateStore, out: &mut Output, part: &StorePart, at: i64) {
    let store: &Cache<A> = (store as &dyn Any)
        .downcast_ref()
        .expect("made for this type");
    for &sink in &part.sinks {
        for (key, value) in store.changed() {
            out.send_value(sink, at, Some(key), value, HeadersRef::default());
        }
    }
    for &sink in &part.external {
        for (key, value) in store.changed() {
            out.send_external_value(sink, at, Some(key), value);
        }
    }
}

struct StoreSlot {
    store: Box<dyn StateStore>,
    /// Where the key of each record of the chunk is.
    slots: Vec<Slot>,
}

/// A task of a sub-topology.
pub(crate) struct Graph {
    parts: Arc<Parts>,
    partition: i32,
    stores: Vec<StoreSlot>,
    at: usize,
    /// The next one that is prefetched begins another. Not when `at` is 1, because there are chunks without records.
    chunk_is_over: bool,
    timestamp: i64,
    extracted: Option<i64>,
    scratch: BytesMut,
    calls: Calls,
}

impl Graph {
    pub fn new(parts: Arc<Parts>, partition: i32) -> Self {
        let store = |s: &StorePart| StoreSlot {
            store: (s.new)(),
            slots: vec![Slot::UNUSED],
        };
        Graph {
            stores: parts.stores.iter().map(store).collect(),
            calls: Calls::new(&parts.calls),
            parts,
            partition,
            at: 1,
            chunk_is_over: false,
            timestamp: 0,
            extracted: None,
            scratch: BytesMut::new(),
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
        let topic = &self.sources[source].topic;
        let at = format!("{topic}, partition {partition}, offset {}", r.offset);
        match self.on_error {
            Policy::Fail => return Err(e.context(at)),
            Policy::Skip => tracing::warn!("skipped a record of {at}: {e:#}"),
            Policy::DeadLetters(sink) => {
                let mut headers: crate::Headers = r.headers.into();
                headers.insert("kstreams.error", format!("{e:#}"));
                headers.insert("kstreams.topic", topic);
                headers.insert("kstreams.partition", partition.to_string());
                headers.insert("kstreams.offset", r.offset.to_string());
                output.send(sink, r.timestamp, r.key, r.value, headers.as_ref());
                return Ok(true);
            }
        }
        Ok(false)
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
        let mut cx = Cx {
            extracted: &mut self.extracted,
            stores: &mut self.stores,
            parts: &self.parts,
            output,
            at: self.at,
            scratch: &mut self.scratch,
            look_ahead,
            calls: &mut self.calls,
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

impl TaskProcessor for Graph {
    fn external_sinks(&self) -> &[Binding] {
        &self.parts.external
    }

    fn stores(&mut self) -> Vec<&mut dyn StateStore> {
        self.stores.iter_mut().map(|s| &mut *s.store).collect()
    }

    #[inline]
    fn prefetch(&mut self, source: usize, record: &RawRecord<'_>) -> Result<()> {
        if self.chunk_is_over {
            (self.chunk_is_over, self.at) = (false, 1);
            self.stores.iter_mut().for_each(|s| s.slots.truncate(1));
        }
        for &i in &self.parts.sources[source].stores {
            let s = &mut self.stores[i];
            match self.parts.stores[i].kind {
                StoreKind::Keyed => s.slots.push(s.store.want(record.key.unwrap_or_default())),
                StoreKind::Single => s.slots.push(s.store.want(&[])),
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

    fn may_miss(&self) -> bool {
        let map = |s: &StorePart| matches!(s.kind, StoreKind::Map { .. });
        self.parts.stores.iter().any(map)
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

    fn advance_record(&mut self, source: usize, record: &RawRecord<'_>, output: &mut Output) {
        // Decode before running any user step; errors still go through the ordinary source policy.
        if let Some(raw) = record.value {
            self.extracted = self.parts.sources[source]
                .times
                .iter()
                .find_map(|read| read(raw, record.timestamp));
            if let Some(time) = self.extracted {
                output.slice.record(time);
            }
        }
    }

    fn due(&self, start: usize, before: i64, now: i64) -> Option<usize> {
        (start..self.parts.ticks.len()).find(|&i| {
            let d = self.parts.ticks[i].every;
            before / d < now / d
        })
    }

    fn try_tick(&mut self, i: usize, partitions: i32, output: &mut Output) -> Result<Option<bool>> {
        let tick = &self.parts.ticks[i];
        let now = output.slice.time;
        for (s, part) in self.stores.iter_mut().zip(&self.parts.stores) {
            s.store.begin();
            if part.kind == StoreKind::Single {
                s.slots[0] = s.store.tick_slot(&[]);
            }
        }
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
            record: None,
        };
        // A missing single value is not None. Do not even enter user code until it is loaded.
        let result = if cx.stores.iter().any(|s| s.store.is_missing()) {
            Ok(false)
        } else {
            (tick.call)(&mut cx, self.partition, partitions)
        };
        if self.stores.iter().any(|s| s.store.is_missing()) {
            output.discard();
            self.calls.forget(&before);
            for s in &mut self.stores {
                s.store.rollback()?;
            }
            return Ok(None);
        }
        let sent = result.with_context(|| {
            format!(
                "tick of {} at {now} ms, partition {} of {partitions} (no current key)",
                tick.name, self.partition
            )
        })?;
        output.release();
        self.stores.iter_mut().for_each(|s| s.store.commit());
        if sent {
            self.timestamp = self.timestamp.max(now);
        }
        Ok(Some(sent || self.stores.iter().any(|s| s.store.dirty())))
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
        // As if there had been no waiting.
        let now = std::mem::replace(&mut output.slice.time, call.time);
        let from_tick = call.origin.is_none();
        if from_tick {
            for (s, part) in self.stores.iter_mut().zip(&self.parts.stores) {
                if part.kind == StoreKind::Single {
                    s.slots[0] = s.store.tick_slot(&[]);
                }
            }
        }
        let mut cx = Cx {
            stores: &mut self.stores,
            parts: &self.parts,
            output,
            at: call.at,
            scratch: &mut self.scratch,
            look_ahead: false,
            extracted: &mut None,
            calls: &mut self.calls,
            record: None,
        };
        let raw = call.origin.as_ref().map(Origin::record);
        cx.record = (call.origin.as_ref().zip(raw.as_ref())).map(|(o, r)| (o.source, r));
        // The place for keys of ticks may have been used for others since.
        let ready = !from_tick || cx.tick_key(call.key.as_deref().unwrap_or_default());
        let done = match (ready, result) {
            (false, _) => Ok(()),
            (true, Ok(finish)) => {
                let item = Item {
                    key: call.key.as_deref(),
                    value: (),
                    raw: None,
                    timestamp: call.timestamp,
                    headers: call.headers.as_ref(),
                };
                finish(&mut cx, item, careful)
            }
            (true, Err(e)) => Err(e.take().context("the error was handled already")?),
        };
        output.slice.time = now;
        if self.stores.iter().any(|s| s.store.is_missing()) {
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
        output.release();
        self.stores.iter_mut().for_each(|s| s.store.commit());
        self.timestamp = self.timestamp.max(call.timestamp);
        Ok(true)
    }

    fn rewind(&mut self) {
        self.at = 1;
    }

    fn before_checkpoint(&mut self, output: &mut Output) -> Result<()> {
        for (s, part) in self.stores.iter().zip(&self.parts.stores) {
            (part.flush)(&*s.store, output, part, self.timestamp);
        }
        Ok(())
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
