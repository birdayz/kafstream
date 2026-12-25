//! What applications are written with: streams and tables.

use std::cell::RefCell;
use std::marker::PhantomData;
use std::ops::{Deref, DerefMut};
use std::panic::Location;
use std::sync::Arc;

use kafka_client::records::HeadersRef;

use crate::graph::{Consumer, Item, Tee};
use crate::topology::Topology;
use crate::{Key, Record, Result, Store, Timestamp, Topic, Value};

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
/// # use kstreams::{Topic, Topology};
/// # const WORDS: Topic<String, String> = Topic::new("words");
/// # const LONG: Topic<String, String> = Topic::new("long");
/// # const LENGTHS: Topic<String, u64> = Topic::new("lengths");
/// # let t = Topology::new("app");
/// let words = t.stream(WORDS).map(|w| w.to_lowercase());
/// words.clone().filter(|w| w.len() > 10).to(LONG);
/// words.map(|w| w.len() as u64).to(LENGTHS);
/// ```
#[must_use = "streams do nothing until they end in a topic (`to`), a table (`aggregate`) or `for_each`"]
pub struct Stream<'t, K, V> {
    topology: &'t Topology,
    /// Sources that the records come from.
    roots: Vec<usize>,
    upstream: RefCell<Upstream<'t, V>>,
    key: PhantomData<fn() -> K>,
}

enum Upstream<'t, V> {
    /// Takes the consumer of this stream.
    One(Box<dyn FnOnce(Consumer<V>) + 't>),
    /// The stream was cloned, so there are several consumers.
    Many(Arc<Tee<V>>),
    /// Only while it is being replaced.
    Taken,
}

impl<K, V: Clone + 'static> Clone for Stream<'_, K, V> {
    fn clone(&self) -> Self {
        let mut upstream = self.upstream.borrow_mut();
        let tee = match std::mem::replace(&mut *upstream, Upstream::Taken) {
            Upstream::Many(tee) => tee,
            Upstream::One(attach) => {
                let tee = self.topology.tee(V::clone);
                let all = tee.clone();
                attach(Arc::new(move |cx, item| all.push(cx, item)));
                tee
            }
            Upstream::Taken => unreachable!("only while this function runs"),
        };
        *upstream = Upstream::Many(tee.clone());
        Stream {
            topology: self.topology,
            roots: self.roots.clone(),
            upstream: RefCell::new(Upstream::Many(tee)),
            key: PhantomData,
        }
    }
}

impl<'t, K: Key, V: 'static> Stream<'t, K, V> {
    pub(crate) fn new(
        topology: &'t Topology,
        roots: Vec<usize>,
        attach: impl FnOnce(Consumer<V>) + 't,
    ) -> Self {
        Stream {
            topology,
            roots,
            upstream: RefCell::new(Upstream::One(Box::new(attach))),
            key: PhantomData,
        }
    }

    fn attach(self, consumer: Consumer<V>) {
        match self.upstream.into_inner() {
            Upstream::One(attach) => attach(consumer),
            Upstream::Many(tee) => tee.add(consumer),
            Upstream::Taken => unreachable!("only while `clone` runs"),
        }
    }

    /// A step that turns the consumer of its output into a consumer of its input.
    fn then<W: 'static>(
        self,
        step: impl FnOnce(Consumer<W>) -> Consumer<V> + 't,
    ) -> Stream<'t, K, W> {
        let (topology, roots) = (self.topology, self.roots.clone());
        Stream::new(topology, roots, move |next| self.attach(step(next)))
    }

    /// Keeps the records for which `f` returns true.
    pub fn filter(self, f: impl Fn(&V) -> bool + Send + Sync + 'static) -> Self {
        self.then(move |next| {
            Arc::new(move |cx, item| match f(&item.value) {
                true => next(cx, item),
                false => Ok(()),
            })
        })
    }

    /// Changes the value. The key stays the same, so this never moves records.
    pub fn map<W: 'static>(self, f: impl Fn(V) -> W + Send + Sync + 'static) -> Stream<'t, K, W> {
        self.then(move |next| Arc::new(move |cx, item| next(cx, item.map(&f))))
    }

    /// Changes the value, and drops the record if there is no new one.
    pub fn filter_map<W: 'static>(
        self,
        f: impl Fn(V) -> Option<W> + Send + Sync + 'static,
    ) -> Stream<'t, K, W> {
        self.flat_map(f)
    }

    /// Turns each record into any number of records with the same key.
    pub fn flat_map<I: IntoIterator<Item: 'static>>(
        self,
        f: impl Fn(V) -> I + Send + Sync + 'static,
    ) -> Stream<'t, K, I::Item> {
        self.then(move |next| {
            Arc::new(move |cx, item| {
                let (value, rest) = item.split();
                f(value)
                    .into_iter()
                    .try_for_each(|w| next(cx, rest.with(w)))
            })
        })
    }

    /// Like [`map`](Self::map), for functions that can fail. [`Topology::on_error`] decides what happens
    /// then.
    ///
    /// ```
    /// # use kstreams::{Topic, Topology};
    /// # const TEXT: Topic<String, String> = Topic::new("text");
    /// # const NUMBERS: Topic<String, u64> = Topic::new("numbers");
    /// # let t = Topology::new("app");
    /// t.stream(TEXT).try_map(|s| Ok(s.parse()?)).to(NUMBERS);
    /// ```
    pub fn try_map<W: 'static>(
        self,
        f: impl Fn(V) -> Result<W> + Send + Sync + 'static,
    ) -> Stream<'t, K, W> {
        self.then(move |next| {
            Arc::new(move |cx, item| {
                let (value, rest) = item.split();
                next(cx, rest.with(f(value)?))
            })
        })
    }

    /// Looks at each value, for logs and metrics.
    pub fn inspect(self, f: impl Fn(&V) + Send + Sync + 'static) -> Self {
        self.then(move |next| {
            Arc::new(move |cx, item| {
                f(&item.value);
                next(cx, item)
            })
        })
    }

    /// Both streams as one. Each keeps its order, but there is none between the two.
    ///
    /// Their topics need the same number of partitions, because one task reads both.
    pub fn merge(self, other: Self) -> Self {
        let topology = self.topology;
        topology.same_task(self.roots[0], other.roots[0]);
        let mut roots = [&self.roots[..], &other.roots].concat();
        roots.sort();
        roots.dedup();
        Stream::new(topology, roots, move |next| {
            self.attach(next.clone());
            other.attach(next);
        })
    }

    /// The records with their keys, timestamps and headers instead of only the values.
    /// [`values`](Stream::values) is the way back.
    ///
    /// ```
    /// # use kstreams::{Topic, Topology};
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
                let record = rest.record(value)?;
                next(cx, rest.with(record))
            })
        })
    }

    /// Gives each record a new key, and moves it to the task of that key.
    ///
    /// The records go through a topic `<application>-<name>-repartition`, which is created when the
    /// application starts. To change the name later means to start with a new and empty topic.
    #[track_caller]
    pub fn key_by<K2: Key>(
        self,
        name: &str,
        key: impl Fn(&V) -> K2 + Send + Sync + 'static,
    ) -> Stream<'t, K2, V>
    where
        V: Value,
    {
        let topology = self.topology;
        let (sink, source) = topology.repartition(name, self.roots[0], Location::caller());
        self.attach(Arc::new(move |cx, item| {
            cx.send_to(sink, &key(&item.value), item);
            Ok(())
        }));
        topology.read(source)
    }

    /// Writes the records to a topic. If it does not exist yet, it is created when the application starts.
    pub fn to(self, topic: Topic<K, V>)
    where
        V: Value,
    {
        let sink = self.topology.sink(topic.name(), self.roots[0]);
        self.attach(Arc::new(move |cx, item| {
            cx.send(sink, item);
            Ok(())
        }));
    }

    /// Calls `f` for each value, for example to tell another system about it.
    ///
    /// Unlike the results in topics and tables, this can happen more than once per record: again after a
    /// crash, for everything since the last checkpoint.
    pub fn for_each(self, f: impl Fn(V) + Send + Sync + 'static) {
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
    /// # use kstreams::{Json, Topic, Topology};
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
    pub fn aggregate<A: Value + Default>(
        self,
        store: impl Into<Store<K, A>>,
        update: impl Fn(&mut A, V) + Send + Sync + 'static,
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
    /// # use kstreams::{Topic, Topology};
    /// # const BIDS: Topic<String, u64> = Topic::new("bids");
    /// # const HIGHEST: Topic<String, u64> = Topic::new("highest");
    /// # let t = Topology::new("app");
    /// t.stream(BIDS).reduce("highest", |a, b| a.max(b)).to(HIGHEST);
    /// ```
    #[track_caller]
    pub fn reduce(
        self,
        store: impl Into<Store<K, V>>,
        combine: impl Fn(V, V) -> V + Send + Sync + 'static,
    ) -> Table<'t, K, V>
    where
        V: Value,
    {
        self.update(store.into(), Location::caller(), move |state, value| {
            *state = Some(match state.take() {
                None => value,
                Some(old) => combine(old, value),
            });
        })
    }

    fn update<A: Value>(
        self,
        store: Store<K, A>,
        at: &'static Location<'static>,
        update: impl Fn(&mut Option<A>, V) + Send + Sync + 'static,
    ) -> Table<'t, K, A> {
        let topology = self.topology;
        let store = topology.store(store, &self.roots, at);
        let changes: Arc<Tee<A>> = topology.tee_without_clone();
        let (roots, all) = (self.roots.clone(), changes.clone());
        self.attach(Arc::new(move |cx, item| {
            let (value, rest) = item.split();
            rest.require_key()?;
            let (store, slot) = cx.store::<A>(store);
            let state = store.get_mut(slot);
            update(state, value);
            match state {
                Some(state) if all.is_used() => {
                    let state = all.copy(state);
                    // The headers belong to one record, and the state to many.
                    all.push(cx, rest.without_headers().with(state))
                }
                _ => Ok(()),
            }
        }));
        Table {
            topology,
            roots,
            store,
            changes,
            key: PhantomData,
        }
    }

    /// For everything else: a function with one value of state per key, which can send any number of
    /// records.
    ///
    /// It only counts as changed if the function changes it.
    ///
    /// ```
    /// use kstreams::{Record, State};
    /// # use kstreams::{Topic, Topology};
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
    pub fn process<S: Value, W: 'static>(
        self,
        store: impl Into<Store<K, S>>,
        f: impl Fn(&mut State<S>, Record<K, V>, &mut Context<'_, W>) -> Result<()>
        + Send
        + Sync
        + 'static,
    ) -> Stream<'t, K, W> {
        let store = self
            .topology
            .store(store.into(), &self.roots, Location::caller());
        self.then(move |next| {
            Arc::new(move |cx, item| {
                let (value, rest) = item.split();
                rest.require_key()?;
                let record = rest.record(value)?;
                // Others may need the stores while `f` runs, so it gets the state itself.
                let (states, slot) = cx.store::<S>(store);
                let mut state = State {
                    value: states.take(slot),
                    changed: false,
                };
                let mut sent = Ok(());
                let mut send = |w| {
                    if sent.is_ok() {
                        sent = next(cx, rest.with(w));
                    }
                };
                let result = f(&mut state, record, &mut Context { send: &mut send });
                let (states, slot) = cx.store::<S>(store);
                states.restore(slot, state.value, state.changed);
                result.and(sent)
            })
        })
    }
}

impl<'t, K: Key, V: 'static> Stream<'t, K, Record<K, V>> {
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

/// The state of one key in [`Stream::process`]. Use it like an `Option<S>`: `None` means that there is no
/// state for this key, and setting it to `None` deletes the state.
#[derive(Debug)]
pub struct State<S> {
    value: Option<S>,
    changed: bool,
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
pub struct Context<'a, W> {
    send: &'a mut dyn FnMut(W),
}

impl<W> Context<'_, W> {
    /// Sends a value on, with the key, time and headers of the current record.
    pub fn send(&mut self, value: W) {
        (self.send)(value);
    }
}

/// One value per key, as the result of [`Stream::aggregate`] and others.
///
/// The state is kept even if nothing is done with the table, and tools can read it.
pub struct Table<'t, K, A> {
    topology: &'t Topology,
    roots: Vec<usize>,
    store: usize,
    changes: Arc<Tee<A>>,
    key: PhantomData<fn() -> K>,
}

impl<'t, K: Key, A: Value> Table<'t, K, A> {
    /// Writes the current value of each key that changed to a topic, once per checkpoint.
    ///
    /// This saves a lot of records if keys change often. If every single change matters, use
    /// `changes().to(..)`.
    pub fn to(&self, topic: Topic<K, A>) {
        let sink = self.topology.sink(topic.name(), self.roots[0]);
        self.topology.send_on_checkpoint(self.store, sink);
    }

    /// The new value of a key after each change.
    pub fn changes(&self) -> Stream<'t, K, A>
    where
        A: Clone,
    {
        let changes = self.changes.clone();
        changes.clone_with(A::clone);
        Stream::new(self.topology, self.roots.clone(), move |next| {
            changes.add(next)
        })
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

    fn without_headers(self) -> Self {
        Rest {
            headers: HeadersRef::default(),
            ..self
        }
    }

    #[inline]
    fn require_key(&self) -> Result<()> {
        anyhow::ensure!(
            self.key.is_some(),
            "the record has no key, so there is no state for it; use `key_by` first"
        );
        Ok(())
    }

    fn record<K: Key, V>(&self, value: V) -> Result<Record<K, V>> {
        let key = K::read(self.key.unwrap_or_default())?;
        let timestamp = Timestamp::from_millis(self.timestamp);
        Ok(Record::with(key, value, timestamp, self.headers.into()))
    }
}
