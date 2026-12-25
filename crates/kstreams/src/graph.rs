//! The operators of a sub-topology, as functions that call each other.

use std::any::Any;
use std::sync::{Arc, Mutex, OnceLock};

use anyhow::Context as _;
use bytes::BytesMut;
use kafka_client::records::{HeadersRef, Record as RawRecord};

use crate::output::Output;
use crate::store::{Cache, Slot, StateStore};
use crate::stream::Rest;
use crate::topology::Processor;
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

/// Reads a record from a topic and passes it on.
pub(crate) type Root = Arc<dyn Fn(&mut Cx<'_>, &RawRecord<'_>) -> Result<()> + Send + Sync>;

pub(crate) fn root<V: Value>(topic: Arc<str>, next: Consumer<V>) -> Root {
    Arc::new(move |cx, r| {
        // A record without a value deletes a key in a table. In a stream it means nothing.
        let Some(raw) = r.value else {
            return Ok(());
        };
        let value = V::read(raw).with_context(|| format!("cannot read a record of {topic}"))?;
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
}

impl Cx<'_> {
    /// The store with that number in the topology, and the place of the current key.
    #[inline]
    pub fn store<S: Value>(&mut self, store: usize) -> (&mut Cache<S>, Slot) {
        let s = &mut self.stores[self.parts.store_at[store]];
        let any = &mut *s.store as &mut dyn Any;
        let store = any.downcast_mut().expect("the topology knows the type");
        (store, s.slots[self.at])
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
    pub sources: Vec<SourcePart>,
    pub stores: Vec<StorePart>,
    /// From the number of a store or sink in the topology to the one in this part of it.
    pub store_at: Vec<usize>,
    pub sink_at: Vec<usize>,
    pub on_error: Policy,
}

pub(crate) struct SourcePart {
    pub topic: String,
    pub roots: Vec<Root>,
    /// Stores that need the state of each key that comes from here.
    pub stores: Vec<usize>,
}

#[derive(Clone)]
pub(crate) struct StorePart {
    pub new: fn() -> Box<dyn StateStore>,
    /// Writes all changes since the last checkpoint to these sinks.
    pub flush: fn(&dyn StateStore, &mut Output, &[usize], i64),
    pub sinks: Vec<usize>,
}

pub(crate) enum Policy {
    Fail,
    Skip,
    /// The sink for the records.
    DeadLetters(usize),
}

pub(crate) fn flush<A: Value>(store: &dyn StateStore, out: &mut Output, sinks: &[usize], at: i64) {
    let store: &Cache<A> = (store as &dyn Any)
        .downcast_ref()
        .expect("made for this type");
    for &sink in sinks {
        for (key, value) in store.changed() {
            out.send_value(sink, at, Some(key), value, HeadersRef::default());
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
    timestamp: i64,
    scratch: BytesMut,
}

impl Graph {
    pub fn new(parts: Arc<Parts>, partition: i32) -> Self {
        let store = |s: &StorePart| StoreSlot {
            store: (s.new)(),
            slots: Vec::new(),
        };
        Graph {
            stores: parts.stores.iter().map(store).collect(),
            parts,
            partition,
            at: 0,
            timestamp: 0,
            scratch: BytesMut::new(),
        }
    }
}

impl Processor for Graph {
    fn stores(&mut self) -> Vec<&mut dyn StateStore> {
        self.stores.iter_mut().map(|s| &mut *s.store).collect()
    }

    #[inline]
    fn prefetch(&mut self, source: usize, record: &RawRecord<'_>) -> Result<()> {
        if self.at > 0 {
            self.at = 0;
            self.stores.iter_mut().for_each(|s| s.slots.clear());
        }
        for &i in &self.parts.sources[source].stores {
            let s = &mut self.stores[i];
            s.slots.push(s.store.want(record.key.unwrap_or_default()));
        }
        Ok(())
    }

    #[inline]
    fn process(&mut self, source: usize, r: &RawRecord<'_>, output: &mut Output) -> Result<()> {
        self.timestamp = self.timestamp.max(r.timestamp);
        let from = &self.parts.sources[source];
        let mut cx = Cx {
            stores: &mut self.stores,
            parts: &self.parts,
            output,
            at: self.at,
            scratch: &mut self.scratch,
        };
        self.at += 1;
        for root in &from.roots {
            if let Err(e) = root(&mut cx, r) {
                let p = self.partition;
                let at = format!("{}, partition {p}, offset {}", from.topic, r.offset);
                match self.parts.on_error {
                    Policy::Fail => return Err(e.context(at)),
                    Policy::Skip => tracing::warn!("skipped a record of {at}: {e:#}"),
                    Policy::DeadLetters(sink) => {
                        let mut headers: crate::Headers = r.headers.into();
                        headers.insert("kstreams.error", format!("{e:#}"));
                        headers.insert("kstreams.topic", &from.topic);
                        headers.insert("kstreams.partition", p.to_string());
                        headers.insert("kstreams.offset", r.offset.to_string());
                        cx.output
                            .send(sink, r.timestamp, r.key, r.value, headers.as_ref());
                        // Once is enough, even if other branches fail as well.
                        break;
                    }
                }
            }
        }
        Ok(())
    }

    fn before_checkpoint(&mut self, output: &mut Output) -> Result<()> {
        for (s, part) in self.stores.iter().zip(&self.parts.stores) {
            (part.flush)(&*s.store, output, &part.sinks, self.timestamp);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use kafka_client::compression::KafkaCompression;
    use kafka_client::records::{Stamp, batches};

    use super::*;
    use crate::topology::Work;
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

    /// Processes chunks of a certain size, like a task does.
    fn run(chunk: usize) -> Vec<(String, u64)> {
        let subs = topology().subs().unwrap();
        let Work::Process(new) = &subs[0].work else {
            unreachable!("there is nothing else")
        };
        let mut p = new(0);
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
        let one_by_one = run(1);
        assert_eq!(one_by_one.len(), 90);
        for chunk in [2, 7, 30] {
            assert_eq!(run(chunk), one_by_one, "in chunks of {chunk}");
        }
    }
}
