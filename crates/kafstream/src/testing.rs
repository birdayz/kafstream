//! Runs a topology in a test, without Kafka and without object storage.
//!
//! See the [crate documentation](crate) for an example.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Debug;
use std::future::Future;
use std::sync::{Arc, LazyLock};
use std::task::Poll;
use std::time::Duration;

use crate::block_cache::FoyerCache;
use atomic_refcell::AtomicRefCell;
use bytes::BytesMut;
use kafka_client::compression::KafkaCompression;
use kafka_client::records::{HeadersRef, Record as RawRecord, Stamp, batches};
use slatedb::object_store::ObjectStore;
use slatedb::object_store::memory::InMemory;

use crate::avro::Schemas;
use crate::graph::Graph;
use crate::key::split_window;
use crate::output::{Output, When};
use crate::processor::Shared;
use crate::replay::{Committed, already};
use crate::sink::{ExactlyOnceSink, Pending, SinkTask, SinkWriter, decode};
use crate::state::{DbOptions, SinkStorage, TaskDb};
use crate::store::Cache;
use crate::time::{Clock, Mark, Partition, quiet};
use crate::topology::StoreInfo;
use crate::wal::Wal;
use crate::window::session;
use crate::world::World;
use crate::{
    Aggregate, Headers, Key, KeySchema, Record, SinkRecord, Store, TaskId, Timestamp, Topic,
    Topology, Value,
};

/// A task that can change its owner, to test sinks.
pub struct TestTask {
    application: Arc<str>,
    sink: Arc<str>,
    id: TaskId,
    objects: Arc<dyn ObjectStore>,
}

impl TestTask {
    /// `sink` is the name in `to_sink`.
    pub fn new(application: &str, sink: &str, id: TaskId) -> Self {
        TestTask {
            application: application.into(),
            sink: sink.into(),
            id,
            objects: Arc::new(InMemory::new()),
        }
    }

    /// The task starts somewhere else. The storage of the owners before is locked.
    pub async fn owner(&self) -> crate::Result<SinkTask> {
        let options = DbOptions {
            block_cache: Arc::new(FoyerCache::new()),
            block_cache_id: 0,
            world: World::real(),
            share: 1 << 30,
            codec: crate::Codec::Zstd,
            wal: Wal::alone(self.objects.clone()),
        };
        let nothing = already(Committed::default());
        let (db, _) = TaskDb::open("task", self.objects.clone(), options, nothing).await?;
        Ok(SinkTask {
            application: self.application.clone(),
            sink: self.sink.clone(),
            id: self.id.clone(),
            storage: SinkStorage::new(db, &self.sink),
        })
    }
}

/// The synchronous driver can be used inside a Tokio test. Do not park its scheduler while
/// waiting for a wake that it has to deliver (for example after `yield_now`).
fn wait_for<T: Send>(work: impl Future<Output = T> + Send) -> T {
    static RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a runtime for the functions")
    });
    let run = || RUNTIME.block_on(work);
    if tokio::runtime::Handle::try_current().is_err() {
        return run();
    }
    std::thread::scope(|s| {
        s.spawn(run)
            .join()
            .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
    })
}

/// Checks a sink using a fresh task and an independent reader of its append output.
/// The test writes two batches, cancels an attempt, discards an answer, and races two owners.
/// An empty `read` result must mean that no rows for this test have been written yet.
pub async fn check_sink<S, F>(
    sink: &S,
    task: &TestTask,
    first: &[S::Item],
    second: &[S::Item],
    read: impl Fn() -> F,
) -> crate::Result<()>
where
    S: ExactlyOnceSink,
    S::Item: PartialEq,
    F: Future<Output = crate::Result<Vec<S::Item>>>,
{
    use crate::Written::{Applied, Stale};
    use anyhow::ensure;

    let mut old = sink.open(task.owner().await?).await?;
    ensure!(
        old.position().await? == 0 && read().await?.is_empty(),
        "the sink test needs a fresh task"
    );
    ensure!(
        !first.is_empty() && !second.is_empty(),
        "the sink test needs two nonempty batches"
    );
    let mut new = sink.open(task.owner().await?).await?;
    ensure!(new.position().await? == 0, "nothing was written yet");
    {
        let write = new.write(0, 3, first);
        tokio::pin!(write);
        // If pending, this drops the attempt without needing to predict whether it commits.
        let _ = futures::poll!(write.as_mut());
    }
    if new.position().await? == 0 {
        // The old owner may get an error, because its storage is locked.
        let (a, b) = tokio::join!(biased; old.write(0, 3, first), new.write(0, 3, first));
        ensure!(
            !matches!((a, b?), (Ok(Applied), Applied)),
            "both owners wrote the batch"
        );
    }
    ensure!(
        new.position().await? == 3 && read().await? == first,
        "the first batch is not atomic or was repeated"
    );
    // The writer loses the answer and asks the destination where to start again.
    let _ = new.write(3, 10, second).await;
    match new.position().await? {
        3 => ensure!(
            new.write(3, 10, second).await? == Applied,
            "could not retry the lost answer"
        ),
        10 => {}
        from => anyhow::bail!("unexpected position {from} after the lost answer"),
    }
    ensure!(
        !matches!(old.write(3, 10, second).await, Ok(Applied)),
        "an old owner wrote the second batch again"
    );
    ensure!(
        !matches!(old.write(0, 3, first).await, Ok(Applied)),
        "an old owner moved the sink backwards"
    );
    ensure!(
        new.write(0, 3, first).await? == Stale,
        "an old batch was written again"
    );
    let all = read().await?;
    ensure!(
        new.position().await? == 10
            && all.len() == first.len() + second.len()
            && &all[..first.len()] == first
            && &all[first.len()..] == second,
        "the final position and rows disagree"
    );
    Ok(())
}

/// Checks that it does not matter how the values are split: whether an [`Aggregate`] adds all of them, or adds the
/// first ones and the others apart and merges both. Panics with the shortest example for which it does.
///
/// The states have to be the same byte by byte. So use numbers that are not rounded.
///
/// ```should_panic
/// use kafstream::{Aggregate, Result, testing};
///
/// struct Average;
///
/// impl Aggregate<f64> for Average {
///     type State = f64;
///     type Out = f64;
///
///     fn add(&self, mean: &mut f64, value: f64) -> Result<()> {
///         self.merge(mean, value)
///     }
///
///     /// Wrong, because it does not know how many values there were.
///     fn merge(&self, mean: &mut f64, later: f64) -> Result<()> {
///         *mean = (*mean + later) / 2.0;
///         Ok(())
///     }
///
///     fn result(&self, mean: &f64) -> f64 {
///         *mean
///     }
/// }
///
/// testing::check_aggregate(&Average, &[1.0, 2.0, 4.0]);
/// ```
#[track_caller]
pub fn check_aggregate<In: Clone + Debug, A: Aggregate<In>>(aggregate: &A, values: &[In]) {
    for len in 0..=values.len() {
        for part in values.windows(len.max(1)).map(|part| &part[..len]) {
            let all = bytes_of(&add_all(aggregate, part));
            for at in 0..=len {
                let (first, later) = part.split_at(at);
                let mut state = add_all(aggregate, first);
                let merged = aggregate.merge(&mut state, add_all(aggregate, later));
                merged.unwrap_or_else(|e| panic!("cannot merge {first:?} and {later:?}: {e:#}"));
                assert!(
                    bytes_of(&state) == all,
                    "{first:?} merged with {later:?} is not the same as {part:?}"
                );
            }
        }
    }
}
/// Checks that an aggregation can take back values, see [`Reversible`](crate::Reversible): adding all of them and taking
/// one back is the same as adding only the others.
///
/// It panics with the shortest example that is wrong. This compares the encoded state, so use numbers that are not rounded.
///
/// ```
/// use kafstream::{aggregate, testing};
///
/// testing::check_reversible(&aggregate::sum(|v: &i64| *v), &[3, -1, 7, 7, 0]);
/// ```
pub fn check_reversible<In: Clone + Debug, A: crate::Reversible<In>>(aggregate: &A, values: &[In]) {
    for len in 1..=values.len() {
        for part in values.windows(len) {
            for (at, value) in part.iter().enumerate() {
                let mut state = add_all(aggregate, part);
                let removed = aggregate.remove(&mut state, value.clone());
                removed.unwrap_or_else(|e| panic!("cannot take back {value:?}: {e:#}"));
                let others = [&part[..at], &part[at + 1..]].concat();
                assert!(
                    bytes_of(&state) == bytes_of(&add_all(aggregate, &others)),
                    "{part:?} without {value:?} is not the same as {others:?}"
                );
            }
        }
    }
}

/// Checks that the order of the values does not matter: that of any two of them, and any three. Panics with the
/// shortest example for which it does.
///
/// Records of a key have an order. But if they come from several partitions, after [`Stream::repartition`](crate::Stream::repartition),
/// that order can be another one each time.
#[track_caller]
pub fn check_any_order<In: Clone + Debug, A: Aggregate<In>>(aggregate: &A, values: &[In]) {
    let same = |a: &[&In], b: &[&In]| {
        let state = |v: &[&In]| {
            let v: Vec<In> = v.iter().map(|v| (*v).clone()).collect();
            bytes_of(&add_all(aggregate, &v))
        };
        assert!(state(a) == state(b), "{a:?} is not the same as {b:?}");
    };
    for (i, a) in values.iter().enumerate() {
        values[..i].iter().for_each(|b| same(&[b, a], &[a, b]));
    }
    // Every order of three comes from these.
    for (i, c) in values.iter().enumerate() {
        for (j, b) in values[..i].iter().enumerate() {
            for a in &values[..j] {
                same(&[a, b, c], &[b, a, c]);
                same(&[a, b, c], &[a, c, b]);
                same(&[a, b, c], &[c, b, a]);
            }
        }
    }
    let (all, back): (Vec<_>, Vec<_>) = (values.iter().collect(), values.iter().rev().collect());
    same(&all, &back);
}

#[track_caller]
fn add_all<In: Clone + Debug, A: Aggregate<In>>(aggregate: &A, values: &[In]) -> A::State {
    let mut state = A::State::default();
    for value in values {
        let added = aggregate.add(&mut state, value.clone());
        added.unwrap_or_else(|e| panic!("cannot add {value:?}: {e:#}"));
    }
    state
}

fn bytes_of(state: &impl Value) -> BytesMut {
    let mut bytes = BytesMut::new();
    state.write(&mut bytes);
    bytes
}

/// Processes records one after the other, right when they are sent.
///
/// All topics have a single partition. Real sinks do not run. All methods panic if something goes wrong, so
/// that the test fails there.
pub struct TestDriver {
    /// In the order of the data flow.
    subs: Vec<Sub>,
    topics: HashMap<String, Vec<Raw>>,
    /// How many records of a topic the test has seen.
    received: HashMap<String, usize>,
    /// Goes on by a millisecond with each record, so that every run of a test is the same.
    now: Timestamp,
    idle_after: Option<Duration>,
}

struct Sub {
    processor: Box<Graph>,
    /// Topics, and how many of their records are processed.
    sources: Vec<(String, usize)>,
    /// Whether it is before others with the same time.
    first: Vec<bool>,
    sinks: Vec<String>,
    clock: Clock,
    stores: Vec<StoreInfo>,
    output: Output,
    delivered: HashMap<String, Vec<Pending>>,
    /// Ticks that have more to do.
    unfinished: BTreeSet<usize>,
}

impl Sub {
    /// The source with the oldest record (T-6).
    fn next(&self, topics: &HashMap<String, Vec<Raw>>) -> Option<usize> {
        let next = self.sources.iter().enumerate().filter_map(|(i, s)| {
            let record = topics.get(&s.0)?.get(s.1)?.record(s.1);
            Some((self.processor.timestamp(i, &record), !self.first[i], i))
        });
        next.min().map(|(.., i)| i)
    }

    fn ticks(&mut self, before: i64, resume: bool) {
        let mut start = 0;
        while let Some(i) = self
            .processor
            .next_tick(start, before, self.output.slice.time, |i| {
                resume && self.unfinished.contains(&i)
            })
        {
            self.tick(i);
            start = i + 1;
        }
        self.unfinished.extend(self.processor.woken());
    }

    fn tick(&mut self, i: usize) {
        let ticked = wait_for(self.processor.tick(i, 1, usize::MAX, &mut self.output));
        let ticked = ticked.unwrap_or_else(|e| panic!("{e:#}"));
        match ticked.again {
            true => self.unfinished.insert(i),
            false => self.unfinished.remove(&i),
        };
        self.calls();
    }

    /// Goes on with ticks that have more to do.
    fn finish_ticks(&mut self) {
        self.unfinished.extend(self.processor.woken());
        if !self.unfinished.is_empty() {
            self.output.slice.time = self.clock.now;
            self.ticks(self.clock.now, true);
        }
    }

    /// Runs the functions of `map_async`.
    fn calls(&mut self) {
        let Some(calls) = self.processor.calls() else {
            return;
        };
        if calls.is_empty() {
            return;
        }
        let (processor, output) = (&mut self.processor, &mut self.output);
        wait_for(async move {
            loop {
                let next = std::future::poll_fn(|cx| match processor.calls() {
                    Some(calls) => calls.poll_next(cx),
                    None => Poll::Ready(None),
                });
                let Some(answered) = next.await else {
                    return;
                };
                let done = processor.finish(answered, output).await;
                done.unwrap_or_else(|e| panic!("{e:#}"));
            }
        });
    }
}

#[track_caller]
fn read<T>(topic: &str, result: crate::Result<T>) -> T {
    result.unwrap_or_else(|e| panic!("cannot read a record of {topic}: {e:#}"))
}

/// A value that the application or the test has written to a topic.
fn own<V: Value<C>, C: 'static>(bytes: &[u8]) -> crate::Result<V> {
    V::read_topic(bytes, HeadersRef::default(), &Schemas::own())
}

#[derive(Clone)]
struct Raw {
    key: Option<Vec<u8>>,
    value: Option<Vec<u8>>,
    timestamp: i64,
    headers: Headers,
}

impl Raw {
    fn record(&self, offset: usize) -> RawRecord<'_> {
        RawRecord {
            offset: offset as i64,
            timestamp: self.timestamp,
            key: self.key.as_deref(),
            value: self.value.as_deref(),
            headers: self.headers.as_ref(),
        }
    }
}

impl TestDriver {
    #[track_caller]
    pub fn new(topology: Topology) -> Self {
        Self::at(topology, Timestamp::from_millis(1_800_000_000_000))
    }

    /// A driver whose simulated clock starts at the given instant.
    #[track_caller]
    pub fn at(topology: Topology, start: Timestamp) -> Self {
        let app = topology.app_id.clone();
        let subs = topology.subs().unwrap_or_else(|e| panic!("{e:#}"));
        let written: std::collections::BTreeSet<_> =
            subs.iter().flat_map(|s| s.sinks.iter().cloned()).collect();
        let schemas = Arc::new(Schemas::own());
        let subs = subs.into_iter().map(|s| {
            let mut processor = (s.processor)(0);
            processor.set_schemas(&schemas);
            let spans = crate::telemetry::Spans::new(&app);
            processor.trace(spans.clone(), 0);
            let output = Output::new(s.sinks.iter().map(|t| (t.as_str().into(), 1)))
                .with_tails(&s.tails)
                .with_spans(spans)
                .with_outbox(processor.external_sinks().len());
            let mut sub = Sub {
                processor,
                clock: Clock::new(
                    0,
                    s.sources
                        .iter()
                        .map(|t| Partition::new(0, written.contains(t))),
                ),
                sinks: s.sinks,
                first: s.first,
                sources: s.sources.into_iter().map(|t| (t, 0)).collect(),
                stores: s.stores,
                output,
                delivered: HashMap::new(),
                unfinished: BTreeSet::new(),
            };
            if sub.processor.has_wake_map() {
                sub.ticks(sub.clock.now, false);
                sub.finish_ticks();
            }
            sub
        });
        TestDriver {
            subs: subs.collect(),
            topics: HashMap::new(),
            received: HashMap::new(),
            now: start,
            idle_after: Some(Duration::from_secs(30)),
        }
    }

    /// Same as [`Config::idle_after`](crate::Config::idle_after).
    pub fn idle_after(mut self, idle: Option<Duration>) -> Self {
        self.idle_after = idle;
        self
    }

    /// How many windows are closed between two records. This must not make a difference.
    #[doc(hidden)]
    pub fn round(mut self, windows: usize) -> Self {
        self.subs
            .iter_mut()
            .for_each(|s| s.processor.set_round(windows, None));
        self
    }

    /// Lets time pass without records. Takes a checkpoint and propagates time through the topology.
    #[track_caller]
    pub fn advance(&mut self, duration: Duration) {
        self.now = self.now + duration;
        let time = quiet(self.now.as_millis(), self.idle_after);
        self.process(true, time);
    }

    /// Writes a value to a topic, and processes it.
    #[track_caller]
    pub fn send<K: Key, V: Value<C>, C: 'static>(
        &mut self,
        topic: Topic<K, V>,
        key: impl Into<K>,
        value: impl Into<V>,
    ) {
        self.send_record(topic, Record::new(key, value));
    }

    /// Writes a record without a value, which deletes the key of a [`table`](Topology::table).
    #[track_caller]
    pub fn delete<K: Key, V: Value<C>, C: 'static>(
        &mut self,
        topic: Topic<K, V>,
        key: impl Into<K>,
    ) {
        self.now = self.now + Duration::from_millis(1);
        let mut bytes = BytesMut::new();
        key.into().write(&mut bytes);
        let raw = Raw {
            key: Some(bytes.to_vec()),
            value: None,
            timestamp: self.now.as_millis(),
            headers: Headers::default(),
        };
        self.topics
            .entry(topic.name().into())
            .or_default()
            .push(raw);
        self.run(false);
    }

    /// Writes a record with headers or its own time, and processes it.
    #[track_caller]
    pub fn send_record<K: Key, V: Value<C>, C: 'static>(
        &mut self,
        topic: Topic<K, V>,
        record: Record<K, V>,
    ) {
        self.now = self.now + Duration::from_millis(1);
        let time = match record.timestamp {
            Timestamp::UNSET => self.now,
            time => time,
        };
        let (mut key, mut value) = (BytesMut::new(), BytesMut::new());
        record.key().write(&mut key);
        record.value.write_topic(&mut value);
        let has_key = K::schema() != <() as Key>::schema();
        let raw = Raw {
            key: has_key.then(|| key.to_vec()),
            value: Some(value.to_vec()),
            timestamp: time.as_millis(),
            headers: record.headers,
        };
        self.topics
            .entry(topic.name().into())
            .or_default()
            .push(raw);
        self.run(false);
    }

    /// New keys and values in a topic since the last call. Takes a checkpoint first, so tables have sent
    /// their changes.
    #[track_caller]
    pub fn received<K: Key, V: Value<C>, C: 'static>(&mut self, topic: Topic<K, V>) -> Vec<(K, V)> {
        let records = self.received_records(topic).into_iter();
        records.map(Record::into_key_value).collect()
    }

    /// Like [`received`](Self::received), for the topic of a table: `None` deletes the key.
    #[track_caller]
    pub fn received_changes<K: Key, V: Value<C>, C: 'static>(
        &mut self,
        topic: Topic<K, V>,
    ) -> Vec<(K, Option<V>)> {
        let name = topic.name();
        let new = self.new_records(name).into_iter();
        new.map(|r| {
            let value = r.value.as_deref().map(|v| read(name, own(v)));
            (
                read(name, K::read(r.key.as_deref().unwrap_or_default())),
                value,
            )
        })
        .collect()
    }

    /// The newest value of each key that the application has ever written to a topic, without those that were deleted.
    /// This is what a reader of the topic of a table has in the end.
    pub fn table<K: Key + Ord, V: Value<C>, C: 'static>(
        &mut self,
        topic: Topic<K, V>,
    ) -> BTreeMap<K, V> {
        self.run(true);
        let name = topic.name();
        let mut table = BTreeMap::new();
        for r in self.topics.get(name).into_iter().flatten() {
            let key = read(name, K::read(r.key.as_deref().unwrap_or_default()));
            match &r.value {
                Some(value) => drop(table.insert(key, read(name, own(value)))),
                None => drop(table.remove(&key)),
            }
        }
        table
    }

    /// Like [`received`](Self::received), with timestamps and headers.
    #[track_caller]
    pub fn received_records<K: Key, V: Value<C>, C: 'static>(
        &mut self,
        topic: Topic<K, V>,
    ) -> Vec<Record<K, V>> {
        let name = topic.name();
        let new = self.new_records(name).into_iter();
        new.map(|r| {
            let key = read(name, K::read(r.key.as_deref().unwrap_or_default()));
            let value = read(name, own(r.value.as_deref().unwrap_or_default()));
            Record::with(key, value, Timestamp::from_millis(r.timestamp), r.headers)
        })
        .collect()
    }

    #[track_caller]
    fn new_records(&mut self, topic: &str) -> Vec<Raw> {
        self.run(true);
        let all = self.topics.get(topic).map_or(&[][..], |t| t);
        let seen = self.received.insert(topic.into(), all.len());
        all[seen.unwrap_or(0)..].to_vec()
    }

    /// Takes a checkpoint and returns the items sent to a named sink since the last call.
    /// Real sinks are never opened. For a table this returns at most one change per key per checkpoint.
    #[track_caller]
    pub fn received_sink<K: Key, V: Value>(&mut self, name: &str) -> Vec<SinkRecord<K, V>> {
        self.run(true);
        let mut found = false;
        let mut items = Vec::new();
        for sub in &mut self.subs {
            if let Some(binding) = sub
                .processor
                .external_sinks()
                .iter()
                .find(|b| b.name.as_ref() == name)
            {
                found = true;
                if let Some(batches) = sub.delivered.remove(name) {
                    items.extend(batches.iter().flat_map(|b| {
                        decode::<K, V>(std::slice::from_ref(b), binding.table)
                            .unwrap_or_else(|e| panic!("sink {name:?}: {e:#}"))
                    }));
                }
            }
        }
        assert!(found, "there is no sink {name:?}");
        items
    }

    /// The state of a key. For windows, that is a [`Windowed`](crate::Windowed) key.
    #[track_caller]
    pub fn state<K: Key, V: Value<C> + Clone, C: 'static>(
        &mut self,
        store: Store<K, V>,
        key: impl Into<K>,
    ) -> Option<V> {
        let store = store.name();
        let (mut bytes, mut part) = (BytesMut::new(), BytesMut::new());
        let key = key.into();
        key.write(&mut bytes);
        key.write_part(&mut part);
        let schema = K::schema();
        for sub in &mut self.subs {
            let Some(i) = sub.stores.iter().position(|s| s.name == store) else {
                continue;
            };
            let info = &sub.stores[i];
            let any = sub.processor.stores().swap_remove(i) as &dyn std::any::Any;
            if let KeySchema::Windowed(of) = &schema {
                if info.key == **of {
                    let (key, window) = split_window(&bytes).expect("written right here");
                    let found = session::<V, C>(any, key, window);
                    return found
                        .unwrap_or_else(|| panic!("the values of {store:?} are {}", info.value));
                }
                assert_eq!(info.key, KeySchema::Struct(vec![schema]), "{store:?}");
                bytes = part;
            } else {
                assert_eq!(info.key, schema, "{store:?} has other keys");
            }
            if let Some(map) = any.downcast_ref::<AtomicRefCell<Cache<Shared<V>, C>>>() {
                return map.borrow().find(&bytes).map(|v| (*v.0).clone());
            }
            let Some(store) = any.downcast_ref::<AtomicRefCell<Cache<V, C>>>() else {
                panic!("the values of {store:?} are of type {}", info.value);
            };
            return store.borrow().find(&bytes).cloned();
        }
        panic!("there is no store {store:?}");
    }

    #[track_caller]
    fn run(&mut self, checkpoint: bool) {
        self.process(checkpoint, 0);
    }

    #[track_caller]
    fn process(&mut self, checkpoint: bool, outside: i64) {
        let mut written = HashMap::new();
        for sub in &mut self.subs {
            while let Some(source) = sub.next(&self.topics) {
                let (topic, done) = &mut sub.sources[source];
                let record = self.topics[topic][*done].record(*done);
                *done += 1;
                sub.output.slice = sub.clock.slice(source, self.now.as_millis());
                if sub.processor.has_ticks() {
                    let before = sub.output.slice.time;
                    sub.processor
                        .advance_record(source, &record, &mut sub.output);
                    sub.ticks(before, false);
                }
                let p = &mut sub.processor;
                let prefetched = p.prefetch(source, &record);
                // Everything is in memory, so other keys do not exist.
                p.stores().into_iter().for_each(|s| drop(s.take_wanted()));
                let begun = prefetched.and_then(|()| p.process(source, &record, &mut sub.output));
                let done = begun.and_then(|waits| match waits {
                    true => wait_for(p.settle(source, &record, &mut sub.output)),
                    false => Ok(()),
                });
                done.unwrap_or_else(|e| panic!("{e:#}"));
                sub.calls();
                sub.clock.finish(source, sub.output.slice);
                sub.finish_ticks();
            }
            if checkpoint {
                let before = sub.clock.now;
                for (source, (topic, done)) in sub.sources.iter().enumerate() {
                    let end = *done as i64;
                    let time = written.get(topic.as_str()).copied().unwrap_or(outside);
                    sub.clock.offer(source, end, Mark { end, time });
                }
                sub.output.slice.time = sub.clock.now;
                sub.ticks(before, true);
                while !sub.unfinished.is_empty() {
                    sub.finish_ticks();
                }
                for sink in &sub.sinks {
                    let time = sub.processor.sent_time(sub.clock.now);
                    let t = written.entry(sink.as_str()).or_insert(time);
                    *t = (*t).min(time);
                }
                sub.processor.send_tables(&mut sub.output, When::Early);
                sub.processor.send_tables(&mut sub.output, When::Late);
                for (i, data) in sub.output.take_outbox() {
                    let sink = &sub.processor.external_sinks()[i];
                    sub.delivered
                        .entry(sink.name.to_string())
                        .or_default()
                        .push(Pending { epoch: 0, data });
                }
                for store in sub.processor.stores() {
                    store.collect_changes(0, 0, &mut Default::default());
                }
            }
            std::mem::take(&mut sub.output.sending).arrived();
            for (topic, _, mut batch) in sub.output.take_all().0 {
                let data = batch.finish(KafkaCompression::None, Stamp::NONE);
                let batch = data
                    .and_then(batches)
                    .expect("we wrote it ourselves")
                    .remove(0);
                let mut buf = Vec::new();
                for r in batch.records(&mut buf).expect("not compressed") {
                    let r = r.expect("we wrote it ourselves");
                    self.topics.entry(topic.to_string()).or_default().push(Raw {
                        key: r.key.map(<[u8]>::to_vec),
                        value: r.value.map(<[u8]>::to_vec),
                        timestamp: r.timestamp,
                        headers: r.headers.into(),
                    });
                }
            }
        }
    }
}
