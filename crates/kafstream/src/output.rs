//! Collects the output of a task until it can be sent.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use kafka_client::partitioner::murmur2_kafka;
use kafka_client::producer::{Producer, Topic};
use kafka_client::records::{BatchBuilder, HeadersRef};
use opentelemetry::trace::SpanContext;

use crate::activity::{Activity, Spent};
use crate::exit::Exit;
use crate::schemas::{Mark, Marks};
use crate::sink::stage_record;
use crate::state::Waits;
use crate::telemetry::{About, Cause, Sending, Spans, TaskStats, Traced, add_cause};
use crate::{Headers, Result, Value};

/// Below the default limit of 1 MiB per batch, even if compression does not help.
pub(crate) const BATCH_BYTES: usize = 900 << 10;

#[derive(Default)]
pub struct Output {
    pub(crate) slice: crate::time::Slice,
    sinks: Vec<Sink>,
    /// Only the task partition can have early results in exactly-once mode.
    shared: bool,
    /// The task partition. Used for records without a key.
    own: usize,
    /// Stop adding records to a batch when it reaches this size.
    batch_bytes: usize,
    /// Full batches that may leave early, in order.
    full: Vec<(Topic, i32, BatchBuilder)>,
    full_bytes: usize,
    /// Full batches that must wait for the checkpoint (O-47, O-53).
    confirmed: Vec<(Topic, i32, BatchBuilder)>,
    pub(crate) confirmed_bytes: usize,
    /// Where they go. `None` in tests, which look at them.
    exit: Option<Arc<Way>>,
    scratch: BytesMut,
    marked: BytesMut,
    outbox: Vec<BytesMut>,
    pub(crate) records: u64,
    /// Records that came too late for all windows, and those that came after the result of theirs was sent.
    pub(crate) late: u64,
    pub(crate) corrections: u64,
    /// Those that were skipped or put aside.
    pub(crate) failed: u64,
    /// Where the next results come from, if somebody follows that.
    pub(crate) cause: Option<Cause>,
    /// The spans of records that no checkpoint has committed yet.
    pub(crate) sending: Sending,
    /// `None` if there are no spans at all.
    spans: Option<Arc<Spans>>,
    /// What a record sends while others before it are not done yet.
    held: Held,
    /// If set, only the newest value of each key is sent, with the next checkpoint. It says whether the key had a value.
    keep: Option<bool>,
    newest: Vec<Newest>,
    newest_at: HashMap<(Target, Bytes), usize>,
}

/// The value that a key of a table has now. In the order of the first changes.
struct Newest {
    sink: Target,
    key: Bytes,
    value: Option<Bytes>,
    timestamp: i64,
    /// Whether it had one at the last checkpoint.
    was: bool,
    /// The records with a trace that it comes from.
    from: Vec<SpanContext>,
}

/// How results get out in the middle of a function.
pub(crate) struct Way {
    pub exit: Exit,
    pub waits: Arc<Waits>,
    pub counts: Arc<TaskStats>,
}

impl Way {
    pub async fn wait(&self, batches: Batches) {
        if batches.is_empty() {
            return;
        }
        let _wait = self.counts.spent.waiting(Activity::Output);
        if let Err(e) = self.exit.send(batches).await {
            self.waits.fail(e).await
        }
    }
}

#[derive(Default)]
struct Held {
    on: bool,
    records: Vec<HeldRecord>,
    bytes: usize,
    buf: Vec<u8>,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Target {
    Topic(usize),
    Outbox(usize),
}

struct HeldRecord {
    keep: Option<bool>,
    sink: Target,
    timestamp: i64,
    key: Option<Range<usize>>,
    value: Option<Range<usize>>,
    headers: Headers,
    cause: Option<Cause>,
}

struct Sink {
    topic: Topic,
    parts: Vec<BatchBuilder>,
    /// Bytes at the end of each key that say nothing about its partition.
    tail: usize,
    /// May send before the checkpoint (O-47, L-1).
    early: bool,
    /// Says which schema the values have.
    mark: Option<Arc<Mark>>,
    /// What all of its spans have in common.
    about: Option<About>,
}

/// Which outputs of a table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum When {
    /// Those that are written before the checkpoint too.
    Early,
    /// Those that are only written with it.
    Late,
}

/// Partition of a key, the same as in the Java client.
pub fn partition_for(key: &[u8], partitions: usize) -> usize {
    (murmur2_kafka(key) & 0x7fff_ffff) as usize % partitions
}

impl Output {
    pub(crate) fn new(sinks: impl IntoIterator<Item = (Topic, i32)>) -> Self {
        let sink = |(topic, n)| Sink {
            topic,
            parts: (0..n).map(|_| Default::default()).collect(),
            tail: 0,
            early: false,
            mark: None,
            about: None,
        };
        Output {
            sinks: sinks.into_iter().map(sink).collect(),
            batch_bytes: BATCH_BYTES,
            ..Default::default()
        }
    }

    /// See `Key::TAIL`, for each sink.
    pub(crate) fn with_tails(mut self, tails: &[usize]) -> Self {
        for (sink, tail) in self.sinks.iter_mut().zip(tails) {
            sink.tail = *tail;
        }
        self
    }

    pub(crate) fn with_spans(mut self, spans: Arc<Spans>) -> Self {
        self.spans = Some(spans);
        self
    }

    pub(crate) fn with_marks(mut self, marks: &Marks) -> Self {
        for sink in &mut self.sinks {
            sink.mark = marks.get(&*sink.topic).cloned();
        }
        self
    }

    pub(crate) fn with_early(
        mut self,
        own: i32,
        shared: bool,
        early: impl Iterator<Item = bool>,
    ) -> Self {
        self.own = own as usize;
        self.shared = shared;
        for (sink, early) in self.sinks.iter_mut().zip(early) {
            sink.early = early;
        }
        self
    }

    pub(crate) fn topic(&self, sink: usize) -> &Topic {
        &self.sinks[sink].topic
    }

    pub(crate) fn is_early(&self, sink: usize) -> bool {
        self.sinks[sink].early
    }

    pub(crate) fn with_exit(mut self, exit: Way) -> Self {
        self.exit = Some(Arc::new(exit));
        self
    }

    pub(crate) fn with_batch_bytes(mut self, bytes: usize) -> Self {
        self.batch_bytes = bytes;
        self
    }

    /// Sends a record to a sink of the sub-topology, by its index.
    #[inline]
    pub fn send(
        &mut self,
        sink: usize,
        timestamp: i64,
        key: Option<&[u8]>,
        value: Option<&[u8]>,
        headers: HeadersRef<'_>,
    ) {
        if self.held.on || self.keep.is_some() {
            self.send_later(sink, timestamp, key, value, headers);
            return;
        }
        if self.cause.is_some() {
            self.send_traced(sink, timestamp, key, value, headers);
            return;
        }
        let Sink {
            topic,
            parts,
            tail,
            early,
            mark,
            ..
        } = &mut self.sinks[sink];
        let p = match key {
            Some(key) => {
                let of = key.len().saturating_sub(*tail);
                partition_for(&key[..of], parts.len())
            }
            // Prefer the task partition. A shared destination may have fewer partitions.
            None if *early => self.own % parts.len(),
            None => self.records as usize % parts.len(),
        };
        match (mark, value) {
            (Some(mark), Some(value)) => {
                mark.apply(value, headers, &mut self.marked, |value, headers| {
                    parts[p].push_with(timestamp, key, Some(value), headers);
                });
            }
            // A deletion has no schema.
            _ => parts[p].push_with(timestamp, key, value, headers),
        }
        self.records += 1;
        let size = parts[p].size();
        if size >= self.batch_bytes {
            let batch = (topic.clone(), p as i32, std::mem::take(&mut parts[p]));
            if *early {
                self.full_bytes += size;
                self.full.push(batch);
            } else {
                self.confirmed_bytes += size;
                self.confirmed.push(batch);
            }
        }
    }

    #[inline(never)]
    fn send_traced(
        &mut self,
        sink: usize,
        timestamp: i64,
        key: Option<&[u8]>,
        value: Option<&[u8]>,
        headers: HeadersRef<'_>,
    ) {
        let (Some(cause), Some(spans)) = (self.cause.take(), &self.spans) else {
            return;
        };
        let Sink { topic, about, .. } = &mut self.sinks[sink];
        let about = about.get_or_insert_with(|| spans.about("send", topic));
        let (with, span) = cause.send(spans, about, (key, value), headers);
        let headers = with.as_ref().map_or(headers, Headers::as_ref);
        self.send(sink, timestamp, key, value, headers);
        if let Some(span) = span {
            self.sending.push(span);
        }
        self.cause = Some(cause);
    }

    /// The record that is being processed, if it has a trace.
    pub(crate) fn traced(&self) -> Option<&Arc<Traced>> {
        match &self.cause {
            Some(Cause::Record(record)) => Some(record),
            _ => None,
        }
    }

    #[cold]
    fn send_later(
        &mut self,
        sink: usize,
        timestamp: i64,
        key: Option<&[u8]>,
        value: Option<&[u8]>,
        headers: HeadersRef<'_>,
    ) {
        let to = Target::Topic(sink);
        match self.keep {
            Some(was) if !self.held.on => self.replace(to, timestamp, key, value, was),
            keep => {
                let from = self.cause.clone();
                self.held
                    .push(keep, to, timestamp, key, value, headers, from);
            }
        }
    }

    #[inline]
    pub fn send_value<C>(
        &mut self,
        sink: usize,
        timestamp: i64,
        key: Option<&[u8]>,
        value: Option<&impl Value<C>>,
        headers: HeadersRef<'_>,
        internal: bool,
    ) {
        let mut buf = std::mem::take(&mut self.scratch);
        buf.clear();
        match value {
            Some(value) if internal => value.write(&mut buf),
            Some(value) => value.write_topic(&mut buf),
            None => {}
        }
        self.send(sink, timestamp, key, value.map(|_| &buf[..]), headers);
        self.scratch = buf;
    }

    pub(crate) fn with_outbox(mut self, n: usize) -> Self {
        self.outbox.resize_with(n, BytesMut::new);
        self
    }

    pub(crate) fn external_waiting(&self) -> usize {
        self.outbox.iter().map(BytesMut::len).sum()
    }

    pub(crate) fn take_outbox(&mut self) -> Vec<(usize, Bytes)> {
        self.outbox
            .iter_mut()
            .enumerate()
            .filter_map(|(i, b)| (!b.is_empty()).then(|| (i, b.split().freeze())))
            .collect()
    }

    pub(crate) fn send_external(
        &mut self,
        sink: usize,
        timestamp: i64,
        key: Option<&[u8]>,
        value: Option<&[u8]>,
    ) {
        if self.held.on {
            self.held.push(
                self.keep,
                Target::Outbox(sink),
                timestamp,
                key,
                value,
                HeadersRef::default(),
                self.cause.clone(),
            );
        } else if let Some(was) = self.keep {
            self.replace(Target::Outbox(sink), timestamp, key, value, was);
        } else {
            stage_record(
                &mut self.outbox[sink],
                key.unwrap_or_default(),
                timestamp,
                value,
                self.cause.as_ref(),
            );
        }
    }

    pub(crate) fn send_external_value(
        &mut self,
        sink: usize,
        timestamp: i64,
        key: Option<&[u8]>,
        value: Option<&impl Value>,
    ) {
        let mut buf = std::mem::take(&mut self.scratch);
        buf.clear();
        if let Some(value) = value {
            value.write(&mut buf);
        }
        self.send_external(sink, timestamp, key, value.map(|_| &buf[..]));
        self.scratch = buf;
    }

    /// From here on, only the newest value of each key counts, until this is called with `None`.
    pub(crate) fn newest(&mut self, was: Option<bool>) {
        self.keep = was;
    }

    fn replace(
        &mut self,
        sink: Target,
        timestamp: i64,
        key: Option<&[u8]>,
        value: Option<&[u8]>,
        was: bool,
    ) {
        let key = Bytes::copy_from_slice(key.unwrap_or_default());
        let value = value.map(Bytes::copy_from_slice);
        let from = self.cause.as_ref().map(Cause::spans).unwrap_or_default();
        let new = self.newest.len();
        let at = *self.newest_at.entry((sink, key.clone())).or_insert(new);
        match self.newest.get_mut(at) {
            Some(old) => {
                (old.value, old.timestamp) = (value, timestamp);
                from.into_iter().for_each(|f| add_cause(&mut old.from, f));
            }
            None => self.newest.push(Newest {
                sink,
                key,
                value,
                timestamp,
                was,
                from,
            }),
        }
    }

    /// Whether there are values for `send_newest(When::Early)`.
    pub(crate) fn has_newest(&self) -> bool {
        let is_early = |n: &Newest| matches!(n.sink, Target::Topic(sink) if self.is_early(sink));
        self.newest.iter().any(is_early)
    }

    pub(crate) fn send_newest(&mut self, when: When) {
        if self.newest.is_empty() {
            return;
        }
        let (now, later) =
            std::mem::take(&mut self.newest)
                .into_iter()
                .partition(|n| match n.sink {
                    Target::Topic(sink) if self.is_early(sink) => when == When::Early,
                    _ => when == When::Late,
                });
        self.newest = later;
        self.newest_at = (self.newest.iter().enumerate())
            .map(|(i, n)| ((n.sink, n.key.clone()), i))
            .collect();
        for n in now {
            let (key, value) = (Some(&n.key[..]), n.value.as_deref());
            self.cause = Cause::changes(n.from);
            // A key that never had a value does not have to be deleted.
            match n.sink {
                _ if value.is_none() && !n.was => {}
                Target::Topic(sink) => {
                    self.send(sink, n.timestamp, key, value, HeadersRef::default());
                }
                Target::Outbox(sink) => self.send_external(sink, n.timestamp, key, value),
            }
        }
        self.cause = None;
    }

    /// Keeps what is sent from here on, until somebody else releases it.
    pub(crate) fn hold(&mut self, main: &Output) {
        self.batch_bytes = main.batch_bytes;
        (self.held.on, self.slice) = (true, main.slice);
    }

    /// Sends what the other one has kept.
    pub(crate) fn release(&mut self, other: &mut Output) {
        self.late += std::mem::take(&mut other.late);
        self.corrections += std::mem::take(&mut other.corrections);
        self.failed += std::mem::take(&mut other.failed);
        other.held.bytes = 0;
        let Held { records, buf, .. } = &mut other.held;
        let before = (self.keep.take(), self.cause.take());
        for r in records.drain(..) {
            let bytes = |at: Option<Range<usize>>| at.map(|at| &buf[at]);
            let (key, value) = (bytes(r.key), bytes(r.value));
            (self.keep, self.cause) = (r.keep, r.cause);
            match r.sink {
                Target::Topic(sink) => self.send(sink, r.timestamp, key, value, r.headers.as_ref()),
                Target::Outbox(sink) => self.send_external(sink, r.timestamp, key, value),
            }
        }
        (self.keep, self.cause) = before;
        buf.clear();
    }

    /// Full batches waiting for an early send, in bytes.
    pub(crate) fn waiting(&self) -> usize {
        self.full_bytes
    }

    /// Whether there is so much that whoever goes on sending should wait first (F-4).
    #[inline]
    pub(crate) fn has_much(&self) -> bool {
        match self.held.on {
            true => self.held.bytes >= self.batch_bytes,
            false => self.full_bytes >= self.batch_bytes * 4,
        }
    }

    /// Waits until what is complete is on its way to the brokers, in the middle of a function.
    pub(crate) async fn leave(&mut self) {
        if let Some(way) = self.exit.clone() {
            way.wait(self.take_full()).await;
        }
    }

    pub(crate) fn spent(&self) -> Option<Arc<Spent>> {
        self.exit.as_ref().map(|way| way.counts.spent.clone())
    }

    /// The same for whoever must not hold this while it waits.
    pub(crate) fn way_out(&mut self) -> Option<(Arc<Way>, Batches)> {
        let way = self.exit.clone().filter(|_| self.has_much())?;
        Some((way, self.take_full()))
    }

    pub(crate) fn take_full(&mut self) -> Batches {
        self.full_bytes = 0;
        Batches(std::mem::take(&mut self.full))
    }

    /// Whether there is something that does not have to wait for the checkpoint.
    pub(crate) fn has_early(&self) -> bool {
        let waits = |s: &Sink| {
            s.early
                && if self.shared {
                    s.parts.iter().any(|b| !b.is_empty())
                } else {
                    !s.parts[self.own].is_empty()
                }
        };
        self.sinks.iter().any(waits)
    }

    /// The same, after the batches that are full.
    pub(crate) fn take_early(&mut self) -> Batches {
        self.take_parts(true)
    }

    pub(crate) fn take_all(&mut self) -> Batches {
        self.full.append(&mut self.confirmed);
        self.confirmed_bytes = 0;
        self.take_parts(false)
    }

    fn take_parts(&mut self, early_only: bool) -> Batches {
        for s in self.sinks.iter_mut().filter(|s| !early_only || s.early) {
            let parts = if early_only && !self.shared {
                self.own..self.own + 1
            } else {
                0..s.parts.len()
            };
            for p in parts {
                let b = &mut s.parts[p];
                if b.is_empty() {
                    continue;
                }
                self.full
                    .push((s.topic.clone(), p as i32, std::mem::take(b)));
            }
        }
        self.take_full()
    }
}

impl Held {
    #[expect(clippy::too_many_arguments, reason = "all of a record")]
    fn push(
        &mut self,
        newest: Option<bool>,
        sink: Target,
        timestamp: i64,
        key: Option<&[u8]>,
        value: Option<&[u8]>,
        headers: HeadersRef<'_>,
        cause: Option<Cause>,
    ) {
        let mut keep = |bytes: Option<&[u8]>| {
            let at = self.buf.len();
            self.buf.extend_from_slice(bytes?);
            self.bytes += self.buf.len() - at;
            Some(at..self.buf.len())
        };
        let (key, value) = (keep(key), keep(value));
        let headers = Headers::from(headers);
        self.bytes += size_of::<HeldRecord>() + headers.encoded_len();
        self.records.push(HeldRecord {
            keep: newest,
            sink,
            timestamp,
            key,
            value,
            headers,
            cause,
        });
    }
}

pub(crate) struct Batches(pub(crate) Vec<(Topic, i32, BatchBuilder)>);

impl Batches {
    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Sends as many batches as possible per request. A request has one batch per partition at most.
    pub(crate) async fn send(self, producer: &mut Producer) -> Result<()> {
        self.send_via(producer, None).await
    }

    pub(crate) async fn send_via(
        mut self,
        producer: &mut Producer,
        exit: Option<&Exit>,
    ) -> Result<()> {
        while !self.0.is_empty() {
            let mut seen = std::collections::HashSet::new();
            let (mut now, later) = self
                .0
                .into_iter()
                .partition::<Vec<_>, _>(|(t, p, _)| seen.insert((t.clone(), *p)));
            let batches = now.iter_mut().map(|(t, p, b)| (&*t, *p, b));
            match exit {
                Some(exit) => producer.send_until(batches, exit.deadline().await?).await?,
                None => producer.send(batches).await?,
            }
            self.0 = later;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn early_batches_can_go_to_other_partitions() {
        let mut out = Output::new([("a".into(), 2), ("b".into(), 1)]).with_early(
            3,
            true,
            [true, false].into_iter(),
        );
        for k in 0..16u8 {
            out.send(0, 0, Some(&[k]), None, HeadersRef::default());
        }
        out.send(0, 0, None, None, HeadersRef::default());
        out.send(1, 0, None, None, HeadersRef::default());
        assert!(out.has_early());
        let early = out.take_early();
        assert_eq!(early.0.len(), 2);
        assert!(early.0.iter().all(|(t, ..)| &**t == "a"));
        assert!(!out.has_early());
        let rest = out.take_all();
        assert_eq!(rest.0.len(), 1);
        assert_eq!(&*rest.0[0].0, "b");
    }

    #[test]
    fn even_an_empty_record_takes_room() {
        let mut out = Output::new([("t".into(), 1)]).with_batch_bytes(4096);
        let mut lane = Output::default();
        lane.hold(&out);
        for _ in 0..4096 / size_of::<HeldRecord>() + 1 {
            lane.send(0, 0, Some(b""), Some(b""), HeadersRef::default());
        }
        assert!(lane.has_much());
        out.release(&mut lane);
        assert!(!lane.has_much());
        let mut headers = Headers::new();
        headers.append("trace", vec![1; 4096]);
        lane.send(0, 0, Some(b""), Some(b""), headers.as_ref());
        assert!(lane.has_much());
        out.release(&mut lane);
        assert!(!lane.has_much());
    }

    #[test]
    fn records_without_a_key_are_spread() {
        let mut out = Output::new([("t".into(), 4)]);
        for _ in 0..40 {
            out.send(0, 0, None, Some(b"x"), HeadersRef::default());
            out.send(0, 0, Some(b"same"), Some(b"x"), HeadersRef::default());
        }
        let batches = out.take_all().0;
        assert!(batches.len() > 1);
        let same = partition_for(b"same", 4) as i32;
        let most = batches.iter().max_by_key(|b| b.2.count()).unwrap();
        assert_eq!(most.1, same);
    }
}
