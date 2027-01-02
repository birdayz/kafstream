//! What applications are written with: streams and tables.

use std::cell::RefCell;
use std::marker::PhantomData;
use std::ops::{Deref, DerefMut};
use std::panic::Location;
use std::sync::Arc;

use futures::future::BoxFuture;
use kafka_client::records::HeadersRef;

use crate::calls::{Finish, repeat};
use crate::gate::Gate;
use crate::graph::{Consumer, Cx, Item, Kept, Later, Step, Tee, both, flush, waiting};
use crate::key::split_window;
use crate::processor::{Access, Declare, Processor, Stores};
use crate::split::{Split, Splitter};
use crate::table::{Table, View};
use crate::telemetry;
use crate::topology::Topology;
use crate::{ExactlyOnceSink, SinkRecord};
use crate::{Key, ReadMode, Record, Result, Store, Timestamp, Topic, Value, Windowed};

/// Where the records of a stream come from.
///
/// The state for a record is loaded before it is processed. For that, the key has to be that of the record in the topic.
/// Some steps go on with another key, such as that of a window. The streams behind them have a **scope** of their own,
/// and the stores in it are looked up in the middle of processing. Scope 0 has the keys from the topics.
#[derive(Debug, Clone)]
pub(crate) struct Flow {
    pub sources: Vec<usize>,
    pub scopes: Vec<usize>,
    /// Steps that hold back what they send. The time here is behind that of the task.
    pub gates: Vec<Arc<Gate>>,
}

impl Flow {
    pub fn source(&self) -> usize {
        self.sources[0]
    }

    pub fn from(source: usize) -> Self {
        Flow {
            sources: vec![source],
            scopes: vec![0],
            gates: Vec::new(),
        }
    }

    /// The same records with other keys.
    pub fn with_other_keys(&self, topology: &Topology) -> Self {
        Flow {
            sources: self.sources.clone(),
            scopes: vec![topology.new_scope()],
            gates: self.gates.clone(),
        }
    }

    /// What this step sends when its time has come.
    pub fn behind(mut self, gate: &Arc<Gate>) -> Self {
        self.gates = vec![gate.clone()];
        self
    }

    pub fn merge(&self, other: &Self) -> Self {
        let union = |a: &[usize], b: &[usize]| {
            let mut all = [a, b].concat();
            all.sort();
            all.dedup();
            all
        };
        let mut gates = self.gates.clone();
        for gate in &other.gates {
            if !gates.iter().any(|g| Arc::ptr_eq(g, gate)) {
                gates.push(gate.clone());
            }
        }
        Flow {
            sources: union(&self.sources, &other.sources),
            scopes: union(&self.scopes, &other.scopes),
            gates,
        }
    }
}

/// Records with keys of type `K` and values of type `V`, like an [`Iterator`] over the values that never
/// ends.
///
/// The operators see the value. The key, the time and the headers stay as they are, and
/// [`records`](Self::records) gives access to them.
///
/// Nothing happens to a stream that does not end somewhere: in a topic with [`to`](Self::to), in a table
/// with [`aggregate`](Self::aggregate), or in [`for_each`](Self::for_each).
///
/// To use a stream twice, clone it. What comes before the clone still runs only once per record.
///
/// ```
/// # use kafstream::{Topic, Topology};
/// # const WORDS: Topic<String, String> = Topic::new("words");
/// # const LONG: Topic<String, String> = Topic::new("long");
/// # const LENGTHS: Topic<String, u64> = Topic::new("lengths");
/// # let t = Topology::new("app");
/// let words = t.stream(WORDS).map(|w| w.to_lowercase());
/// words.clone().filter(|w| w.len() > 10).to(LONG);
/// words.map(|w| w.len() as u64).to(LENGTHS);
/// ```
#[must_use = "streams do nothing until they end in a topic (`to`), a table (`aggregate`) or `for_each`"]
pub struct Stream<'t, K, V, R: ReadMode<V> = ()> {
    topology: &'t Topology,
    pub(crate) flow: Flow,
    upstream: RefCell<Upstream<'t, V, R>>,
    pub(crate) direct: bool,
    /// The topic that `repartition` writes, right after it.
    moved: Option<usize>,
    end: Option<End<'t>>,
    key: PhantomData<fn() -> K>,
}

/// Notices if a stream does not end anywhere (A-40 in `docs/spec`).
pub(crate) struct End<'t> {
    topology: &'t Topology,
    at: &'static Location<'static>,
    /// If it has a name, such as the output of a `split`.
    name: Option<String>,
    open: bool,
}

impl<'t> End<'t> {
    pub fn new(
        topology: &'t Topology,
        at: &'static Location<'static>,
        name: Option<String>,
    ) -> Self {
        End {
            topology,
            at,
            name,
            open: true,
        }
    }

    fn reached(mut self) {
        self.open = false;
    }
}

impl Drop for End<'_> {
    fn drop(&mut self) {
        if self.open && !std::thread::panicking() {
            let name = self.name.as_deref().unwrap_or("the stream");
            let at = self.at;
            self.topology.problem(format!(
                "{name} at {at} goes nowhere: end it with `to`, `count` or others, or drop it on purpose with \
                 `ignore`"
            ));
        }
    }
}

enum Upstream<'t, V, R: ReadMode<V>> {
    /// Takes the consumer of this stream.
    One(Box<dyn FnOnce(Consumer<V, R>) + 't>),
    /// The stream was cloned, so there are several consumers.
    Many(Arc<Tee<V, R>>),
    /// Only while it is being replaced.
    Taken,
}

impl<K, V: Send + 'static, R: ReadMode<V, Held: Send + 'static>> Clone for Stream<'_, K, V, R>
where
    for<'a> R::Read<'a>: Clone,
{
    #[track_caller]
    fn clone(&self) -> Self {
        let mut upstream = self.upstream.borrow_mut();
        let tee = match std::mem::replace(&mut *upstream, Upstream::Taken) {
            Upstream::Many(tee) => tee,
            Upstream::One(attach) => {
                let tee = self.topology.stream_tee::<V, R>();
                let all = tee.clone();
                attach(Arc::new(move |cx, item| all.branch(cx, item)));
                tee
            }
            Upstream::Taken => unreachable!("only while this function runs"),
        };
        *upstream = Upstream::Many(tee.clone());
        Stream {
            topology: self.topology,
            flow: self.flow.clone(),
            upstream: RefCell::new(Upstream::Many(tee)),
            direct: false,
            moved: None,
            end: Some(End::new(self.topology, Location::caller(), None)),
            key: PhantomData,
        }
    }
}

impl<'t, K: Key, V: Send + 'static, R: ReadMode<V>> Stream<'t, K, V, R> {
    #[track_caller]
    pub(crate) fn new(
        topology: &'t Topology,
        flow: Flow,
        attach: impl FnOnce(Consumer<V, R>) + 't,
    ) -> Self {
        let end = End::new(topology, Location::caller(), None);
        Self::with_end(topology, flow, Some(end), attach)
    }

    pub(crate) fn with_end(
        topology: &'t Topology,
        flow: Flow,
        end: Option<End<'t>>,
        attach: impl FnOnce(Consumer<V, R>) + 't,
    ) -> Self {
        Stream {
            topology,
            flow,
            upstream: RefCell::new(Upstream::One(Box::new(attach))),
            direct: false,
            moved: None,
            end,
            key: PhantomData,
        }
    }

    /// Its records come from this sink, so `partitions` works.
    pub(crate) fn moved_by(mut self, sink: usize) -> Self {
        self.moved = Some(sink);
        self
    }

    /// One stream less that goes nowhere, for steps that make one from two.
    pub(crate) fn take_end(&mut self) -> Option<End<'t>> {
        self.end.take()
    }

    pub(crate) fn problem(&self, problem: String) {
        self.topology.problem(problem);
    }

    pub(crate) fn parts(&self) -> (&'t Topology, Flow) {
        (self.topology, self.flow.clone())
    }

    fn ends_here(&mut self) {
        if let Some(end) = self.end.take() {
            end.reached();
        }
    }

    pub(crate) fn attach(mut self, consumer: Consumer<V, R>) {
        self.ends_here();
        match self.upstream.into_inner() {
            Upstream::One(attach) => attach(consumer),
            Upstream::Many(tee) => tee.add(consumer),
            Upstream::Taken => unreachable!("only while `clone` runs"),
        }
    }

    /// A step that turns the consumer of its output into a consumer of its input.
    pub(crate) fn then<W: Send + 'static>(
        self,
        step: impl FnOnce(Consumer<W>) -> Consumer<V, R> + 't,
    ) -> Stream<'t, K, W> {
        self.then_read::<W, ()>(step)
    }

    fn then_read<W: Send + 'static, M: ReadMode<W>>(
        mut self,
        step: impl FnOnce(Consumer<W, M>) -> Consumer<V, R> + 't,
    ) -> Stream<'t, K, W, M> {
        let (topology, flow) = self.parts();
        let end = self.end.take();
        Stream::with_end(topology, flow, end, move |next| self.attach(step(next)))
    }

    /// Own the whole input, e.g. to keep it beyond the callback. Already owned values move.
    pub fn into_owned(self) -> Stream<'t, K, V> {
        self.then(|next| Arc::new(move |cx, item| next(cx, item.materialize::<V, R>()?)))
    }

    /// Ends the stream here, on purpose. Without it, a stream that goes nowhere is an error when the application
    /// starts.
    pub fn ignore(mut self) {
        self.ends_here();
    }

    /// Takes event time from the value instead of Kafka. Use once, directly after reading an
    /// outside topic, before cloning the stream. The timestamp travels with the record. The extractor must be deterministic:
    /// merging can ask for the timestamp more than once.
    #[track_caller]
    pub fn timestamp_by<C: 'static>(
        self,
        f: impl for<'a> Fn(&R::Read<'a>) -> Timestamp + Send + Sync + 'static,
    ) -> Self
    where
        V: Value<C>,
    {
        let at = Location::caller();
        let topology = self.topology;
        let source = self.flow.source();
        if !self.direct || !matches!(*self.upstream.borrow(), Upstream::One(_)) {
            self.topology.problem(format!(
                "timestamp_by at {at} must come directly after stream"
            ));
        }
        self.then_read::<V, R>(move |next| {
            let f = Arc::new(f);
            let read = f.clone();
            topology.timestamp_by(
                source,
                at,
                Arc::new(move |origins, r| {
                    let v = origins.read::<V, C, R>(r.value?, r, false).ok()?;
                    Some(read(&v).as_millis())
                }),
            );
            Arc::new(move |cx, mut item| {
                item.timestamp = cx.timestamp_by(|| f(&item.value).as_millis());
                next(cx, item)
            })
        })
    }

    /// Keeps the records for which `f` returns true.
    pub fn filter(self, f: impl for<'a> Fn(&R::Read<'a>) -> bool + Send + Sync + 'static) -> Self {
        self.then_read::<V, R>(move |next| {
            Arc::new(move |cx, item| match f(&item.value) {
                true => next(cx, item),
                false => Ok(()),
            })
        })
    }

    /// Changes the value. The key stays the same, so this never moves records.
    pub fn map<W: Send + 'static>(
        self,
        f: impl for<'a> Fn(R::Read<'a>) -> W + Send + Sync + 'static,
    ) -> Stream<'t, K, W> {
        self.then(move |next| Arc::new(move |cx, item| next(cx, item.map(&f))))
    }

    /// Like [`map`](Self::map), with an async function: for everything that has to wait, such as asking another
    /// service. For each task, up to `max` calls are open at once. The results go on in the order of the records.
    ///
    /// `with` is what the function needs, such as an HTTP client. Each call gets a clone.
    ///
    /// ```
    /// # use kafstream::{Result, Topic, Topology, testing::TestDriver};
    /// # const NAMES: Topic<String, String> = Topic::new("names");
    /// # const GREETINGS: Topic<String, String> = Topic::new("greetings");
    /// #[derive(Clone)]
    /// struct Client;
    ///
    /// impl Client {
    ///     async fn greet(&self, name: &str) -> Result<String> {
    ///         // Ask somebody.
    ///         # tokio::task::yield_now().await;
    ///         Ok(format!("hello {name}"))
    ///     }
    /// }
    ///
    /// let t = Topology::new("app");
    /// t.stream(NAMES)
    ///     .map_async(50, Client, async |client, name| {
    ///         let greeting = client.greet(&name).await?;
    ///         Ok(greeting + "!")
    ///     })
    ///     .to(GREETINGS);
    /// # let mut app = TestDriver::new(t);
    /// # app.send(NAMES, "a", "ann");
    /// # assert_eq!(app.received(GREETINGS)[0].1, "hello ann!");
    /// ```
    ///
    /// A call that fails is repeated for up to [`Config::call_timeout`](crate::Config::call_timeout). Then it is an
    /// error of the record, see [`OnError`](crate::OnError). For a tick or a result of `closed()`, an error in the
    /// call or after its answer fails the task instead.
    ///
    /// **A call can happen more than once** for the same record: after an error, or after a crash. Its result still
    /// counts once. So use it for questions. What changes something in another system belongs in a
    /// [sink](Self::to_sink).
    ///
    /// The function must not block. For a library that does, use `tokio::task::spawn_blocking` in it.
    #[track_caller]
    pub fn map_async<C, W, F, Fut>(self, max: usize, with: C, f: F) -> Stream<'t, K, W>
    where
        V: Clone + Send,
        W: Send + 'static,
        C: Clone + Send + Sync + 'static,
        F: Fn(C, V) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<W>> + Send + 'static,
    {
        if max == 0 {
            let at = Location::caller();
            self.topology
                .problem(format!("map_async at {at} needs at least one open call"));
        }
        let (topology, source) = (self.topology, self.flow.source());
        self.then(move |next| {
            let step = topology.calls(source, max);
            let shared = Arc::new((with, f));
            Arc::new(move |cx, item| {
                let (value, rest) = item.split();
                let value = R::materialize(value)?;
                let (limits, shared, next) = (cx.call_limits(), shared.clone(), next.clone());
                let work = Box::pin(async move {
                    let call = move || (shared.1)(shared.0.clone(), value.clone());
                    let result = repeat(limits, call).await?;
                    let finish =
                        move |cx: &mut Cx<'_>, item: Item<'_, ()>| next(cx, item.map(|()| result));
                    Ok(Box::new(finish) as Finish)
                });
                cx.call(step, rest.with(()), telemetry::follow(work));
                Ok(())
            })
        })
    }

    /// Changes the value, and drops the record if there is no new one.
    pub fn filter_map<W: Send + 'static>(
        self,
        f: impl for<'a> Fn(R::Read<'a>) -> Option<W> + Send + Sync + 'static,
    ) -> Stream<'t, K, W> {
        self.flat_map(f)
    }

    /// Turns each record into any number of records with the same key.
    pub fn flat_map<I: IntoIterator<Item: Send + 'static>>(
        self,
        f: impl for<'a> Fn(R::Read<'a>) -> I + Send + Sync + 'static,
    ) -> Stream<'t, K, I::Item> {
        self.then(move |next| {
            Arc::new(move |cx, item| {
                let (value, rest) = item.split();
                let mut all = f(value).into_iter();
                all.try_for_each(|w| cx.pass(&next, rest.with(w)))
            })
        })
    }

    /// Like [`map`](Self::map), for functions that can fail. [`Topology::on_error`] applies to input records.
    /// Errors processing a tick or a held-back result such as `closed()` fail the task (see [`OnError`](crate::OnError)).
    ///
    /// ```
    /// # use kafstream::{Topic, Topology};
    /// # const TEXT: Topic<String, String> = Topic::new("text");
    /// # const NUMBERS: Topic<String, u64> = Topic::new("numbers");
    /// # let t = Topology::new("app");
    /// t.stream(TEXT).try_map(|s| Ok(s.parse()?)).to(NUMBERS);
    /// ```
    pub fn try_map<W: Send + 'static>(
        self,
        f: impl for<'a> Fn(R::Read<'a>) -> Result<W> + Send + Sync + 'static,
    ) -> Stream<'t, K, W> {
        self.then(move |next| {
            Arc::new(move |cx, item| {
                let (value, rest) = item.split();
                next(cx, rest.with(f(value)?))
            })
        })
    }

    /// Looks at each value, for logs and metrics.
    pub fn inspect(self, f: impl for<'a> Fn(&R::Read<'a>) + Send + Sync + 'static) -> Self {
        self.then_read::<V, R>(move |next| {
            Arc::new(move |cx, item| {
                f(&item.value);
                next(cx, item)
            })
        })
    }

    /// Both streams as one. Each keeps its order, but there is none between the two.
    ///
    /// Their topics need the same number of partitions, because one task reads both.
    pub fn merge(mut self, mut other: Self) -> Self {
        let topology = self.topology;
        other.ends_here();
        let end = self.end.take();
        topology.same_task(self.flow.source(), other.flow.source());
        let flow = self.flow.merge(&other.flow);
        Stream::with_end(topology, flow, end, move |next| {
            self.attach(next.clone());
            other.attach(next);
        })
    }

    /// The records with their keys, timestamps and headers instead of only the values.
    /// [`values`](Stream::values) is the way back.
    ///
    /// ```
    /// # use kafstream::{Topic, Topology};
    /// # const EVENTS: Topic<String, String> = Topic::new("events");
    /// # const TAGGED: Topic<String, String> = Topic::new("tagged");
    /// # let t = Topology::new("app");
    /// t.stream(EVENTS)
    ///     .records()
    ///     .filter(|r| r.headers.text("source") != Some("test"))
    ///     .map(|mut r| {
    ///         r.value = format!("{}: {}", r.key(), r.value);
    ///         r.headers.insert("seen-by", "tagger");
    ///         r
    ///     })
    ///     .values()
    ///     .to(TAGGED);
    /// ```
    pub fn records(self) -> Stream<'t, K, Record<K, V>> {
        self.then(move |next| {
            Arc::new(move |cx, item| {
                let (value, rest) = item.split();
                let record = rest.record(R::materialize(value)?)?;
                next(cx, rest.with(record))
            })
        })
    }

    /// Routes records through Kafka so that all records with the same new key reach the same task.
    ///
    /// `key` selects the record key. `name` identifies the topic `<application>-<name>-repartition`.
    /// Changing the name starts a new, empty topic. Use [`partitions`](Self::partitions) to set the
    /// partition count at creation. To change only the output key, use [`Topic::with_key`] instead.
    #[track_caller]
    pub fn repartition<K2: Key, C: 'static>(
        self,
        name: &str,
        key: impl for<'a> Fn(&R::Read<'a>) -> K2 + Send + Sync + 'static,
    ) -> Stream<'t, K2, V, R>
    where
        V: Value<C>,
    {
        let topology = self.topology;
        let (sink, source) = topology.repartition::<K2>(name, &self.flow, Location::caller());
        self.attach(Arc::new(move |cx, item| {
            let key = key(&item.value);
            cx.send_to::<V, C, R>(sink, &key, item)
        }));
        topology.read::<K2, V, C, R>(source).moved_by(sink)
    }

    /// Sets the partition count when creating the topic. Call directly after [`repartition`](Self::repartition).
    /// By default the topic has as many partitions as the source.
    ///
    /// Each partition is a task, so this says how many can work at the same time. The number cannot be changed later: if
    /// the topic already has another one, that stays, and there is a warning.
    ///
    /// ```
    /// # use kafstream::{Topic, Topology};
    /// # const VISITS: Topic<String, String> = Topic::new("visits");
    /// # const COUNTS: Topic<String, u64> = Topic::new("counts");
    /// # let t = Topology::new("app");
    /// t.stream(VISITS)
    ///     .repartition("by-page", |page| page.clone())
    ///     .partitions(32)
    ///     .count("visits-per-page")
    ///     .to(COUNTS);
    /// ```
    #[track_caller]
    pub fn partitions(self, partitions: u32) -> Self {
        let at = Location::caller();
        match (self.moved, i32::try_from(partitions)) {
            (None, _) => self.topology.problem(format!(
                "partitions at {at} has to come directly after `repartition`"
            )),
            (_, Err(_) | Ok(0)) => (self.topology).problem(format!(
                "partitions at {at}: a topic cannot have {partitions} partitions"
            )),
            (Some(sink), Ok(n)) => self.topology.sink_partitions(sink, n),
        }
        self
    }

    /// Writes the records to a topic. If it does not exist yet, it is created when the application starts.
    ///
    /// With the default [`ExactlyOnce`](crate::Guarantee::ExactlyOnce), **each reader decides** with its `isolation.level`:
    ///
    /// - `read_committed` gets each result exactly once, when it is confirmed.
    /// - `read_uncommitted` gets it after some milliseconds, and perhaps again after a crash. This is the default of the
    ///   Java client, so set the other one where it matters.
    ///
    /// With [`AtLeastOnce`](crate::Guarantee::AtLeastOnce), both readers can see results before the checkpoint and
    /// again after a crash. Use [`confirmed`](crate::ToTopic::confirmed) to keep this topic transactional.
    ///
    /// The records have the key of the stream, or another one with [`Topic::with_key`].
    pub fn to<C: 'static>(self, topic: impl IntoTopic<K, V, C>) -> crate::ToTopic<'t>
    where
        V: Value<C>,
    {
        topic.end(self)
    }

    /// Writes each record once to a named destination after its checkpoint commits.
    /// A sink has to take items with the same key and value types.
    ///
    /// ```compile_fail
    /// # use kafstream::{ExactlyOnceSink, SinkRecord, Stream};
    /// fn wrong(stream: Stream<'_, String, u64>, sink: impl ExactlyOnceSink<Item = SinkRecord<String, String>>) {
    ///     stream.to_sink("destination", sink);
    /// }
    /// ```
    #[track_caller]
    pub fn to_sink(self, name: &str, sink: impl ExactlyOnceSink<Item = SinkRecord<K, V>>)
    where
        K: Key,
        V: Value,
    {
        let sink =
            self.topology
                .external_sink(self.flow.source(), name, false, sink, Location::caller());
        self.attach(Arc::new(move |cx, item| {
            cx.send_external(sink, item.materialize::<V, R>()?);
            Ok(())
        }));
    }

    /// Calls `f` for each value, for example to tell another system about it.
    ///
    /// Unlike the results in topics and tables, this can happen more than once per record: again after a
    /// crash, for everything since the last checkpoint.
    pub fn for_each(self, f: impl for<'a> Fn(R::Read<'a>) + Send + Sync + 'static) {
        self.attach(Arc::new(move |_, item| {
            f(item.value);
            Ok(())
        }));
    }

    /// Keeps one value of type `A` per key, and updates it with each record. It starts as `A::default()`.
    ///
    /// The state is kept in `store`: either just a name, or a [`Store`] with types, so that the function does
    /// not have to repeat them.
    ///
    /// ```
    /// # use kafstream::{Json, Topic, Topology};
    /// # use serde::{Deserialize, Serialize};
    /// #[derive(Json, Serialize, Deserialize, Default)]
    /// struct Temperature {
    ///     readings: u64,
    ///     sum: f64,
    /// }
    ///
    /// # const READINGS: Topic<String, f64> = Topic::new("readings");
    /// # const TEMPERATURES: Topic<String, Temperature> = Topic::new("temperatures");
    /// # let t = Topology::new("app");
    /// t.stream(READINGS)
    ///     .aggregate("sensors", |t: &mut Temperature, celsius| {
    ///         t.readings += 1;
    ///         t.sum += celsius;
    ///     })
    ///     .to(TEMPERATURES);
    /// ```
    #[track_caller]
    pub fn aggregate<A: Value<C> + Default, C: 'static>(
        self,
        store: impl Into<Store<K, A>>,
        update: impl for<'a> Fn(&mut A, R::Read<'a>) + Send + Sync + 'static,
    ) -> Table<'t, K, A> {
        self.update(store.into(), Location::caller(), move |state, value| {
            update(state.get_or_insert_default(), value);
        })
    }

    /// Counts the records of each key.
    #[track_caller]
    pub fn count(self, store: impl Into<Store<K, u64>>) -> Table<'t, K, u64> {
        self.update(store.into(), Location::caller(), |state, _| {
            *state.get_or_insert_default() += 1;
        })
    }

    /// Combines all values of a key into one.
    ///
    /// ```
    /// # use kafstream::{Topic, Topology};
    /// # const BIDS: Topic<String, u64> = Topic::new("bids");
    /// # const HIGHEST: Topic<String, u64> = Topic::new("highest");
    /// # let t = Topology::new("app");
    /// t.stream(BIDS).reduce("highest", |a, b| a.max(b)).to(HIGHEST);
    /// ```
    #[track_caller]
    pub fn reduce<C: 'static>(
        self,
        store: impl Into<Store<K, V>>,
        combine: impl Fn(V, V) -> V + Send + Sync + 'static,
    ) -> Table<'t, K, V>
    where
        V: Value<C>,
    {
        self.into_owned()
            .update(store.into(), Location::caller(), move |state, value| {
                *state = Some(match state.take() {
                    None => value,
                    Some(old) => combine(old, value),
                });
            })
    }

    fn update<A: Value<C>, C: 'static>(
        self,
        store: Store<K, A>,
        at: &'static Location<'static>,
        update: impl for<'a> Fn(&mut Option<A>, R::Read<'a>) + Send + Sync + 'static,
    ) -> Table<'t, K, A> {
        self.fold(
            store,
            at,
            move |state, value| {
                update(state, value);
                Ok(())
            },
            |a, f| f(a),
            |a, tee| tee.copy(a),
        )
    }

    /// `show` and `own` make the result from the state: one to look at, or one to keep.
    pub(crate) fn fold<A: Value<C>, C: 'static, O: Send + 'static>(
        self,
        store: Store<K, A>,
        at: &'static Location<'static>,
        add: impl for<'a> Fn(&mut Option<A>, R::Read<'a>) -> Result<()> + Send + Sync + 'static,
        show: impl Fn(&A, &mut dyn FnMut(&O)) + Send + Sync + 'static,
        own: impl Fn(&A, &Tee<O>) -> O + Send + Sync + 'static,
    ) -> Table<'t, K, O> {
        let topology = self.topology;
        let store = topology.store(store, &self.flow, at);
        let changes: Arc<Tee<O>> = topology.tee_without_clone();
        let outputs = topology.outputs();
        let show = Arc::new(show);
        let look = show.clone();
        topology.flush(store, flush(outputs.clone(), move |a, f| show(a, f)));
        let table = Table {
            flow: self.flow.clone(),
            outputs,
            changes,
            view: View::of_store(topology, store, look),
            topology,
            key: PhantomData,
        };
        let (all, touched) = (table.changes.clone(), table.view.touched());
        self.attach(Arc::new(move |cx, item| {
            let (value, rest) = item.split();
            rest.require_key()?;
            let (mut store, slot) = cx.store::<A, C>(store);
            let state = store.get_mut(slot);
            let was = state.is_some();
            add(state, value)?;
            // The headers belong to one record, and the state to many.
            let rest = rest.without_headers();
            let result = (state.as_ref())
                .filter(|_| all.is_used())
                .map(|state| own(state, &all));
            drop(store);
            let sent = match result {
                Some(result) => all.push(cx, rest.with(result)),
                None => Ok(()),
            };
            both(sent, touched.push_to_all(cx, rest.with(was)))
        }));
        table
    }

    /// Uses an [`Aggregate`](crate::Aggregate), such as those in [`kafstream::aggregate`](crate::aggregate).
    #[track_caller]
    pub fn aggregate_with<G: crate::Aggregate<V>>(
        self,
        store: impl Into<Store<K, G::State>>,
        aggregate: G,
    ) -> Table<'t, K, G::Out> {
        let g = Arc::new(aggregate);
        let (show, own) = (g.clone(), g.clone());
        self.into_owned().fold(
            store.into(),
            Location::caller(),
            move |state, value| add_or_begin(state, |state| g.add(state, value)),
            move |state, f| f(&show.result(state)),
            move |state, _| own.result(state),
        )
    }

    /// Divides the records of each key into windows, by their time.
    ///
    /// ```
    /// use std::time::Duration;
    /// use kafstream::{Topic, Topology, Tumbling, Windowed};
    ///
    /// const VIEWS: Topic<String, String> = Topic::new("views");
    /// const PER_MINUTE: Topic<Windowed<String>, u64> = Topic::new("views-per-minute");
    ///
    /// let t = Topology::new("app");
    /// t.stream(VIEWS)
    ///     .window(Tumbling::new(Duration::from_mins(1)))
    ///     .count("views")
    ///     .closed()
    ///     .to(PER_MINUTE);
    /// ```
    ///
    /// The window can be [`Tumbling`](crate::Tumbling), [`Hopping`](crate::Hopping),
    /// [`Calendar`](crate::Calendar) or [`Session`](crate::Session).
    #[track_caller]
    pub fn window<W: crate::Window>(self, window: W) -> crate::WindowedStream<'t, K, V, W::Merges>
    where
        V: Clone + Send,
        W::Merges: 'static,
    {
        crate::WindowedStream::new(self.into_owned(), window, Location::caller())
    }

    /// For everything else: a function with one value of state per key, which can send any number of
    /// records. If it needs more state than that, use [`process_with`](Self::process_with).
    ///
    /// It only counts as changed if the function changes it.
    ///
    /// ```
    /// use kafstream::{Record, State};
    /// # use kafstream::{Topic, Topology};
    /// # const READINGS: Topic<String, f64> = Topic::new("readings");
    /// # const JUMPS: Topic<String, f64> = Topic::new("jumps");
    /// # let t = Topology::new("app");
    /// // Reports changes of more than 5 degrees since the last report.
    /// t.stream(READINGS)
    ///     .process("jumps", |last: &mut State<f64>, reading, cx| {
    ///         if last.is_none_or(|l| (reading.value - l).abs() > 5.0) {
    ///             **last = Some(reading.value);
    ///             cx.send(reading.value);
    ///         }
    ///         Ok(())
    ///     })
    ///     .to(JUMPS);
    /// ```
    #[track_caller]
    pub fn process<S: Value, W: Send + 'static>(
        self,
        store: impl Into<Store<K, S>>,
        f: impl for<'a> Fn(&mut State<S>, Record<K, R::Read<'a>>, &mut SyncContext<'_, W>) -> Result<()>
        + Send
        + Sync
        + 'static,
    ) -> Stream<'t, K, W> {
        let store = self
            .topology
            .store(store.into(), &self.flow, Location::caller());
        self.then(move |next| {
            Arc::new(move |cx, item| {
                let (value, rest) = item.split();
                rest.require_key()?;
                let record = rest.record(value)?;
                // Others may need the stores while `f` runs, so it gets the state itself.
                let (mut states, slot) = cx.store::<S, ()>(store);
                let mut state = State {
                    value: states.take(slot),
                    changed: false,
                };
                drop(states);
                let time = Timestamp::from_millis(cx.time());
                let mut sent = Ok(());
                let mut send = |w| {
                    if sent.is_ok() {
                        sent = cx.pass(&next, rest.with(w));
                    }
                };
                let result = f(
                    &mut state,
                    record,
                    &mut SyncContext {
                        send: &mut send,
                        time,
                    },
                );
                let (mut states, slot) = cx.store::<S, ()>(store);
                states.restore(slot, state.value, state.changed);
                result.and(sent)
            })
        })
    }
}

impl<'t, K: Key, V: Send + 'static, R: ReadMode<V>> Stream<'t, K, V, R> {
    /// A step with state of any shape. See [`Processor`](crate::Processor) for an example.
    #[track_caller]
    pub fn process_with<P>(self, processor: P) -> Stream<'t, K, P::Out>
    where
        P: for<'a> Processor<Key = K, In<'a> = R::Read<'a>>,
        R::Held: Send + 'static,
        for<'a> R::Read<'a>: Send,
    {
        self.processor(None, processor, Location::caller())
    }

    /// Like [`process_with`](Self::process_with), with another name for the state than that of the struct. This is
    /// needed to use the same state twice.
    #[track_caller]
    pub fn process_as<P>(self, name: &str, processor: P) -> Stream<'t, K, P::Out>
    where
        P: for<'a> Processor<Key = K, In<'a> = R::Read<'a>>,
        R::Held: Send + 'static,
        for<'a> R::Read<'a>: Send,
    {
        self.processor(Some(name), processor, Location::caller())
    }

    fn processor<P>(
        self,
        name: Option<&str>,
        processor: P,
        at: &'static Location<'static>,
    ) -> Stream<'t, K, P::Out>
    where
        P: for<'a> Processor<Key = K, In<'a> = R::Read<'a>>,
        R::Held: Send + 'static,
        for<'a> R::Read<'a>: Send,
    {
        let (stores, wake) = Declare::stores::<K, P::State>(self.topology, &self.flow, name, at);
        let (topology, source) = (self.topology, self.flow.source());
        let scope = self.flow.scopes[0];
        let schedule = crate::tick::Schedule::new(topology, &processor, &stores, wake, name, at);
        let processor = Arc::new(processor);
        let shares = topology.shares(&stores);
        let requires_canonical_key = wake.is_some() || topology.has_keyed_map(&stores);
        self.then(move |next| {
            if let Some(schedule) = schedule {
                topology.tick(
                    schedule.order,
                    source,
                    schedule.bind(processor.clone(), stores.clone(), scope, next.clone()),
                );
            }
            let step = topology.processor(Processing {
                processor,
                stores,
                shares,
                requires_canonical_key,
                next,
            });
            Arc::new(move |cx, item| {
                let (value, kept) = item.keep(cx.raw_record());
                cx.later(ProcessingLater::<P, V, R> {
                    step,
                    kept,
                    value: R::hold(value),
                    marker: PhantomData,
                });
                Ok(())
            })
        })
    }

    /// Gives each value to the stream of its case. See [`Split`](trait@crate::Split) for an example.
    #[track_caller]
    pub fn split(self) -> V::Streams<'t, K>
    where
        V: Split,
    {
        V::split(Splitter::new(self.into_owned(), Location::caller()))
    }
}

impl<'t, K: Key, V: Send + 'static> Stream<'t, Windowed<K>, V> {
    /// Goes on with the key alone. No records are moved, because all windows of a key are in the task of the key.
    ///
    /// The time of the records stays. That of a [closed](crate::WindowTable::closed) window is the last moment of it,
    /// so it falls into the right one of larger windows:
    ///
    /// ```
    /// # use kafstream::{Topic, Topology, Tumbling, Windowed, aggregate::{max, sum}};
    /// # use std::time::Duration;
    /// # const BYTES: Topic<String, u64> = Topic::new("bytes");
    /// # const PEAKS: Topic<Windowed<String>, u64> = Topic::new("peaks");
    /// # let t = Topology::new("app");
    /// // The busiest second of each hour.
    /// t.stream(BYTES)
    ///     .window(Tumbling::new(Duration::from_secs(1)))
    ///     .aggregate_with("per-second", sum(|bytes: &u64| *bytes))
    ///     .closed()
    ///     .without_window()
    ///     .window(Tumbling::new(Duration::from_hours(1)))
    ///     .aggregate_with("peaks", max(|bytes: &u64| *bytes))
    ///     .closed_after(Duration::ZERO)
    ///     .to(PEAKS);
    /// ```
    pub fn without_window(mut self) -> Stream<'t, K, V> {
        let topology = self.topology;
        let flow = self.flow.with_other_keys(topology);
        let (scope, end) = (flow.scopes[0], self.end.take());
        Stream::<K, V>::with_end(topology, flow, end, move |next| {
            self.attach(waiting(WithoutWindow { scope, next }))
        })
    }
}

impl<'t, K: Key, V: Send + 'static> Stream<'t, K, Record<K, V>> {
    /// Turns records back into values, with the timestamps and headers that the records have now. One that was
    /// made without a time gets that of the record it replaces.
    pub fn values(self) -> Stream<'t, K, V> {
        self.then(move |next| {
            Arc::new(move |cx, item: Item<'_, Record<K, V>>| {
                let (record, rest) = item.split();
                let timestamp = match record.timestamp {
                    // Made with `Record::new`.
                    Timestamp::UNSET => rest.timestamp,
                    time => time.as_millis(),
                };
                let item = rest.at(timestamp, record.headers.as_ref());
                next(cx, item.with(record.value))
            })
        })
    }
}

/// Calls a [`Processor`] for a record.
struct Processing<P: Processor> {
    processor: Arc<P>,
    stores: Vec<usize>,
    /// Some of its state belongs to no key.
    shares: bool,
    requires_canonical_key: bool,
    next: Consumer<P::Out>,
}

impl<P: Processor> Processing<P> {
    async fn run(&self, cx: &mut Cx<'_>, rest: Rest<'_>, value: P::In<'_>) -> Result<()> {
        rest.require_key()?;
        let record = rest.record::<P::Key, _>(value)?;
        if self.requires_canonical_key {
            cx.check_key(rest.key.unwrap_or_default(), record.key())?;
        }
        if self.shares {
            cx.take_turn().await;
        }
        let mut state = {
            let mut key = std::mem::take(cx.scratch());
            key.clear();
            record.key().write_part(&mut key);
            let state = P::State::take(&mut Access::new(cx, &self.stores, &key));
            *cx.scratch() = key;
            state
        };
        let time = Timestamp::from_millis(cx.time());
        let mut out = Sending {
            cx,
            rest,
            next: &self.next,
            sent: Some(Ok(())),
        };
        let mut context = Context {
            out: &mut out,
            time,
        };
        let result = (self.processor)
            .process(&mut state, record, &mut context)
            .await;
        let Sending { cx, sent, .. } = out;
        state.give_back(&mut Access::new(cx, &self.stores, &[]));
        both(
            result,
            sent.unwrap_or_else(|| Err(crate::graph::cancelled_send())),
        )
    }
}

struct ProcessingLater<P, V, R: ReadMode<V>> {
    step: usize,
    kept: Kept,
    value: R::Held,
    marker: PhantomData<fn() -> (P, V)>,
}

impl<P, V: 'static, R: ReadMode<V, Held: Send + 'static>> Later for ProcessingLater<P, V, R>
where
    P: for<'a> Processor<In<'a> = R::Read<'a>>,
    for<'a> R::Read<'a>: Send,
{
    fn run<'x>(self: Box<Self>, cx: &'x mut Cx<'_>) -> BoxFuture<'x, Result<()>> {
        Box::pin(async move {
            let ProcessingLater {
                step, kept, value, ..
            } = *self;
            let step = cx.processor::<Processing<P>>(step);
            let item = kept.resume::<V, R>(cx.raw_record(), value)?;
            let (value, rest) = item.split();
            step.run(cx, rest, value).await
        })
    }
}

/// Where a [`Processor`] sends.
struct Sending<'a, 'c, W: 'a> {
    cx: &'a mut Cx<'c>,
    rest: Rest<'a>,
    next: &'a Consumer<W>,
    /// Whether all of it was right so far. If not, nothing else is sent.
    /// Empty while a send is in progress, and stays empty if it is cancelled.
    sent: Option<Result<()>>,
}

impl<'a, W: 'a> SendOn<W> for Sending<'a, '_, W> {
    fn send(&mut self, value: W) -> bool {
        if !matches!(self.sent, Some(Ok(()))) {
            return false;
        }
        self.sent = None;
        self.sent = Some((self.next)(self.cx, self.rest.with(value)));
        self.cx.is_unsettled()
    }

    fn settle(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let sent = self.sent.take().expect("send started");
            let settled = self.cx.settle().await;
            self.sent = Some(both(sent, settled));
        })
    }
}

struct WithoutWindow<V> {
    scope: usize,
    next: Consumer<V>,
}

impl<V: Send + 'static> Step<V> for WithoutWindow<V> {
    async fn run(&self, cx: &mut Cx<'_>, item: Item<'_, V>) -> Result<()> {
        let (key, _) = split_window(item.key.unwrap_or_default())?;
        let item = Item {
            key: Some(key),
            ..item
        };
        let next = |cx: &mut Cx<'_>| (self.next)(cx, item);
        cx.with_key(self.scope, Some(key), next).await
    }
}

/// The state of one key in [`Stream::process`]. Use it like an `Option<S>`: `None` means that there is no
/// state for this key, and setting it to `None` deletes the state.
#[derive(Debug)]
pub struct State<S> {
    pub(crate) value: Option<S>,
    pub(crate) changed: bool,
}

impl<S> Deref for State<S> {
    type Target = Option<S>;

    fn deref(&self) -> &Option<S> {
        &self.value
    }
}

impl<S> DerefMut for State<S> {
    fn deref_mut(&mut self) -> &mut Option<S> {
        self.changed = true;
        &mut self.value
    }
}

/// What a function in [`Stream::process`] can do besides changing its state.
pub struct SyncContext<'a, W> {
    send: &'a mut dyn FnMut(W),
    time: Timestamp,
}

impl<W> SyncContext<'_, W> {
    /// Event time of this task, advanced before the current record is processed.
    pub fn time(&self) -> Timestamp {
        self.time
    }

    /// Sends a value on, with the key, time and headers of the current record. What a call sends has to fit in memory.
    /// A [`Processor`](crate::Processor) can drain early Kafka output during a call. Other output must fit for a whole slice.
    pub fn send(&mut self, value: W) {
        (self.send)(value);
    }
}

pub(crate) trait SendOn<W>: Send {
    /// Returns whether `settle` has something to do.
    fn send(&mut self, value: W) -> bool;
    fn settle(&mut self) -> BoxFuture<'_, ()>;
}

/// What a [`Processor`](crate::Processor) can do besides changing its state.
pub struct Context<'a, W> {
    out: &'a mut dyn SendOn<W>,
    time: Timestamp,
}

impl<W> Context<'_, W> {
    /// Event time of this task, advanced before the current record is processed.
    pub fn time(&self) -> Timestamp {
        self.time
    }

    /// Sends a value on, with the key, time and headers of the current record. Waits for room for early Kafka output.
    /// Other output, including confirmed topics, repartition topics and external sinks, must fit in memory for the whole slice.
    /// Cancelling a send after it starts fails this task attempt.
    pub async fn send(&mut self, value: W) {
        if self.out.send(value) {
            self.out.settle().await;
        }
    }
}

/// A key does not get any state if its first record is an error.
pub(crate) fn add_or_begin<A: Default>(
    state: &mut Option<A>,
    add: impl FnOnce(&mut A) -> Result<()>,
) -> Result<()> {
    match state {
        Some(state) => add(state),
        None => {
            let mut new = A::default();
            add(&mut new)?;
            *state = Some(new);
            Ok(())
        }
    }
}

/// An item without its value.
#[derive(Clone, Copy)]
pub(crate) struct Rest<'a> {
    pub key: Option<&'a [u8]>,
    pub timestamp: i64,
    pub headers: HeadersRef<'a>,
}

impl<'a> Rest<'a> {
    #[inline]
    pub fn with<W>(self, value: W) -> Item<'a, W> {
        Item {
            key: self.key,
            value,
            raw: None,
            timestamp: self.timestamp,
            headers: self.headers,
        }
    }

    fn at<'b>(self, timestamp: i64, headers: HeadersRef<'b>) -> Rest<'b>
    where
        'a: 'b,
    {
        Rest {
            key: self.key,
            timestamp,
            headers,
        }
    }

    pub fn without_headers(self) -> Self {
        Rest {
            headers: HeadersRef::default(),
            ..self
        }
    }

    #[inline]
    /// For steps that put records in the order of their times, or forget what is old (T-15).
    pub fn require_time(&self) -> Result<()> {
        crate::record::possible(self.timestamp)
    }

    pub fn require_key(&self) -> Result<()> {
        anyhow::ensure!(
            self.key.is_some(),
            "the record has no key, so there is no state for it; use `repartition` first"
        );
        Ok(())
    }

    pub fn record<K: Key, V>(&self, value: V) -> Result<Record<K, V>> {
        let key = K::read(self.key.unwrap_or_default())?;
        let timestamp = Timestamp::from_millis(self.timestamp);
        Ok(Record::with(key, value, timestamp, self.headers.into()))
    }
}

/// Where [`Stream::to`] can write: a [`Topic`] with the types of the stream, or one with another key, see
/// [`Topic::with_key`].
#[diagnostic::on_unimplemented(
    message = "a stream with keys `{K}` and values `{V}` cannot be written to `{Self}`",
    label = "has other types",
    note = "for another key, use `TOPIC.with_key(|value| ..)`, and for other values `map` before it"
)]
pub trait IntoTopic<K, V, C = ()> {
    #[doc(hidden)]
    fn end<R: ReadMode<V>>(self, stream: Stream<'_, K, V, R>) -> crate::ToTopic<'_>;
}

impl<K: Key, V: Value<C>, C: 'static> IntoTopic<K, V, C> for Topic<K, V> {
    fn end<R: ReadMode<V>>(self, stream: Stream<'_, K, V, R>) -> crate::ToTopic<'_> {
        let topology = stream.topology;
        let sink = topology.sink::<K, V, C>(self.name(), &stream.flow);
        stream.attach(Arc::new(move |cx, item| {
            cx.send_read::<V, C, R>(sink, item)
        }));
        crate::ToTopic::new(topology, sink)
    }
}

impl<K: Key, K2: Key, V: Value<C>, F, C: 'static> IntoTopic<K, V, C> for crate::Keyed<K2, V, F>
where
    F: Fn(&V) -> K2 + Send + Sync + 'static,
{
    fn end<R: ReadMode<V>>(self, stream: Stream<'_, K, V, R>) -> crate::ToTopic<'_> {
        let crate::Keyed { topic, key } = self;
        let topology = stream.topology;
        let sink = topology.sink::<K2, V, C>(topic.name(), &stream.flow);
        topology.sink_other_keys(sink);
        stream.attach(Arc::new(move |cx, item| {
            let item = item.materialize::<V, R>()?;
            cx.send_to::<V, C, ()>(sink, &key(&item.value), item)
        }));
        crate::ToTopic::new(topology, sink)
    }
}
