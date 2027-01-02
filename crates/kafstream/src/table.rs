//! Tables, and joins with them (`docs/spec/07-joins.md`).

use std::marker::PhantomData;
use std::panic::Location;
use std::sync::Arc;

use kafka_client::records::HeadersRef;

use crate::every::Sending;
use crate::graph::{Consumer, Cx, Out, Outputs, Parts, Repair, Tee, both, flush};
use crate::output::Output;
use crate::stream::{Flow, Rest, Stream};
use crate::topology::Topology;
use crate::{ExactlyOnceSink, Key, Result, SinkRecord, Topic, Value};

/// One value per key, as the result of [`Topology::table`], [`Stream::aggregate`] and others.
///
/// The state is kept even if nothing is done with the table, and tools can read it.
pub struct Table<'t, K, A> {
    pub(crate) topology: &'t Topology,
    pub(crate) flow: Flow,
    pub(crate) outputs: Arc<Outputs<A>>,
    pub(crate) changes: Arc<Tee<A>>,
    pub(crate) view: View<A>,
    pub(crate) key: PhantomData<fn() -> K>,
}

pub(crate) type Look<A> = dyn Fn(&Cx<'_>, &mut dyn FnMut(Option<&A>)) + Send + Sync;

/// How to find the value of the current key.
pub(crate) struct View<A> {
    /// The state of the key has to be in memory in all of these. A table that joins others is told directly by each of
    /// them, and not by the tables in between. So it hears of each change once, even if a store is there twice.
    stores: Vec<Base>,
    look: Arc<Look<A>>,
    has: Arc<Has>,
}

/// Whether the key has a value, if in that store it still was as before the change.
type Has = dyn Fn(&Cx<'_>, Changed) -> bool + Send + Sync;

/// A store in which the current key has changed, and whether it had a value before.
#[derive(Clone, Copy)]
struct Changed {
    store: usize,
    was: bool,
}

const NOTHING: Changed = Changed {
    store: usize::MAX,
    was: false,
};

#[derive(Clone)]
pub(crate) struct Base {
    store: usize,
    /// Whenever a key changes, also if it is deleted. The value tells whether there was one before.
    pub touched: Arc<Tee<bool>>,
}

impl<A> Clone for View<A> {
    fn clone(&self) -> Self {
        View {
            stores: self.stores.clone(),
            look: self.look.clone(),
            has: self.has.clone(),
        }
    }
}

impl<A: Send + 'static> View<A> {
    /// `show` makes the value from the state.
    pub fn of_store<S: Value<C>, C: 'static>(
        topology: &Topology,
        store: usize,
        show: Arc<impl Fn(&S, &mut dyn FnMut(&A)) + Send + Sync + 'static>,
    ) -> Self {
        let touched = topology.tee(|was| *was);
        View {
            stores: vec![Base { store, touched }],
            look: Arc::new(move |cx, f| match cx.peek::<S, C>(store) {
                Some(state) => show(&state, &mut |value| f(Some(value))),
                None => f(None),
            }),
            has: Arc::new(move |cx, before| match before.store == store {
                true => before.was,
                false => cx.peek::<S, C>(store).is_some(),
            }),
        }
    }

    /// Of the only store.
    pub fn touched(&self) -> Arc<Tee<bool>> {
        self.stores[0].touched.clone()
    }
}

impl<'t, K: Key, A> Table<'t, K, A> {
    /// Also returns what to do with the records of the topic.
    pub(crate) fn of_topic<C: 'static>(
        topology: &'t Topology,
        source: usize,
        store: usize,
    ) -> (Self, Consumer<Option<A>>)
    where
        A: Value<C>,
    {
        let table = Table {
            topology,
            flow: Flow::from(source),
            outputs: topology.outputs(),
            changes: topology.tee_without_clone(),
            view: View::of_store(
                topology,
                store,
                Arc::new(|a: &A, f: &mut dyn FnMut(&A)| f(a)),
            ),
            key: PhantomData,
        };
        let to = table.outputs.clone();
        topology.flush(store, flush(to, |a: &A, f| f(a)));
        let (changes, touched) = (table.changes.clone(), table.view.touched());
        let step: Consumer<Option<A>> = Arc::new(move |cx, item| {
            let (value, rest) = item.split();
            rest.require_key()?;
            let (mut store, slot) = cx.store::<A, C>(store);
            let was = store.value(slot).is_some();
            if !was && value.is_none() {
                return Ok(());
            }
            let rest = rest.without_headers();
            let copy = value.as_ref().filter(|_| changes.is_used());
            let copy = copy.map(|v| changes.copy(v));
            *store.get_mut(slot) = value;
            drop(store);
            let sent = match copy {
                Some(value) => changes.push(cx, rest.with(value)),
                None => Ok(()),
            };
            both(sent, touched.push_to_all(cx, rest.with(was)))
        });
        (table, step)
    }
}

/// Writes the value that a key has now.
fn send_now<A: Send + 'static>(scope: usize, out: Arc<Out<A>>, look: Arc<Look<A>>) -> Repair {
    Arc::new(move |cx, key| {
        let (out, look) = (out.clone(), look.clone());
        Box::pin(async move {
            cx.with_key(scope, Some(key), |cx| {
                let now = cx.time();
                cx.send_found(&out, key, now, |cx, send| look(cx, send));
                Ok(())
            })
            .await
        })
    })
}

impl<'t, K: Key, A: Send + 'static> Table<'t, K, A> {
    /// Writes the current value of each key that changed to a topic, once per second or once per checkpoint, whichever is
    /// more often. If a key is deleted, it writes a record without a value.
    ///
    /// This saves a lot of records if keys change often. If every single change matters, use
    /// `changes().to(..)`.
    ///
    /// By default `read_uncommitted` readers see values before the checkpoint confirms them. After a crash the
    /// confirmed values are written again. With [`AtLeastOnce`](crate::Guarantee::AtLeastOnce), even committed
    /// readers can see early values and repeats. See [`Stream::to`].
    ///
    /// It can also be less often than that, see [`Sending::every`].
    #[track_caller]
    pub fn to<C: 'static>(&self, topic: Topic<K, A>) -> Sending<'t>
    where
        A: Value<C>,
    {
        let sink = self.topology.sink::<K, A, C>(topic.name(), &self.flow);
        let (look, scope, out) = (self.view.look.clone(), self.flow.scopes[0], to_topic(sink));
        let repair = send_now(scope, Arc::new(out), look);
        self.topology.repair(sink, scope, repair);
        let name = format!("{}.topic", topic.name());
        self.sending(name, to_topic(sink), Location::caller())
    }

    /// Writes only the newest change of each key in each batch, after Kafka commits.
    #[track_caller]
    pub fn to_sink(
        &self,
        name: &str,
        sink: impl ExactlyOnceSink<Item = SinkRecord<K, A>>,
    ) -> Sending<'t>
    where
        A: Value,
    {
        let at = Location::caller();
        let sink = self
            .topology
            .external_sink(self.flow.source(), name, true, sink, at);
        self.sending(format!("{name}.sink"), to_external(sink), at)
    }

    fn sending(&self, name: String, out: Out<A>, at: &'static Location<'static>) -> Sending<'t> {
        let topic = out.sink;
        let i = self.outputs.add(out);
        let (outputs, view, flow) = (self.outputs.clone(), self.view.clone(), self.flow.clone());
        let later = move |topology: &Topology, every| {
            let Some(out) = outputs.take(i) else { return };
            let to = topology.later().add(topology, &name, &flow, out, at);
            for base in &view.stores {
                let (to, view, store) = (to.clone(), view.clone(), base.store);
                base.touched.add(Arc::new(move |cx, item| {
                    let was = item.value;
                    // There was or is a value.
                    if (view.has)(cx, Changed { store, was }) || (view.has)(cx, NOTHING) {
                        to.note(cx, item.key.unwrap_or_default());
                    }
                    Ok(())
                }));
            }
            let send = send_now(flow.scopes[0], to.out.clone(), view.look.clone());
            to.tick(topology, &flow, every, send);
        };
        Sending::new(self.topology, topic, Some(Box::new(later)), at)
    }

    /// The new value of a key after each change. If a key is deleted, there is none.
    #[track_caller]
    pub fn changes(&self) -> Stream<'t, K, A>
    where
        A: Clone,
    {
        let changes = self.changes.clone();
        changes.clone_with(A::clone);
        Stream::<K, A>::new(self.topology, self.flow.clone(), move |next| {
            changes.add(next)
        })
    }

    /// A table with the result of `f` for each key that both tables have.
    ///
    /// If one of them changes, so does the result, and if one of them loses a key, the result does too. It has no state
    /// of its own, and can be joined again.
    ///
    /// ```
    /// # use kafstream::{Topic, Topology, testing::TestDriver};
    /// # const NAMES: Topic<u64, String> = Topic::new("names");
    /// # const CITIES: Topic<u64, String> = Topic::new("cities");
    /// # const PROFILES: Topic<u64, String> = Topic::new("profiles");
    /// # let t = Topology::new("app");
    /// let names = t.table("names", NAMES);
    /// let cities = t.table("cities", CITIES);
    /// names.join(&cities, |name, city| format!("{name} from {city}")).to(PROFILES);
    /// # let mut app = TestDriver::new(t);
    /// # app.send(NAMES, 1u64, "ann");
    /// # app.send(CITIES, 1u64, "Paris");
    /// # assert_eq!(app.received(PROFILES), [(1, "ann from Paris".into())]);
    /// ```
    pub fn join<B: Send + 'static, C: Send + 'static>(
        &self,
        other: &Table<'t, K, B>,
        f: impl Fn(&A, &B) -> C + Send + Sync + 'static,
    ) -> Table<'t, K, C> {
        self.combine(other, |a, b| a && b, move |a, b| Some(f(a?, b?)))
    }

    /// Like [`join`](Self::join), for all keys of this table.
    pub fn left_join<B: Send + 'static, C: Send + 'static>(
        &self,
        other: &Table<'t, K, B>,
        f: impl Fn(&A, Option<&B>) -> C + Send + Sync + 'static,
    ) -> Table<'t, K, C> {
        self.combine(other, |a, _| a, move |a, b| Some(f(a?, b)))
    }

    /// Like [`join`](Self::join), for the keys of both tables. At least one of the values is there.
    pub fn outer_join<B: Send + 'static, C: Send + 'static>(
        &self,
        other: &Table<'t, K, B>,
        f: impl Fn(Option<&A>, Option<&B>) -> C + Send + Sync + 'static,
    ) -> Table<'t, K, C> {
        self.combine(
            other,
            |a, b| a || b,
            move |a, b| (a.is_some() || b.is_some()).then(|| f(a, b)),
        )
    }

    /// `f` has a result exactly if `has` says so, for the sides that have a value.
    fn combine<B: Send + 'static, C: Send + 'static>(
        &self,
        other: &Table<'t, K, B>,
        has: fn(bool, bool) -> bool,
        f: impl Fn(Option<&A>, Option<&B>) -> Option<C> + Send + Sync + 'static,
    ) -> Table<'t, K, C> {
        let topology = self.topology;
        topology.same_task(self.flow.source(), other.flow.source());
        // A change of one side needs the state of the other.
        self.read_by(&other.flow);
        other.read_by(&self.flow);
        let (a, b) = (self.view.clone(), other.view.clone());
        let (has_a, has_b) = (a.has.clone(), b.has.clone());
        let mut stores = a.stores.clone();
        for base in &b.stores {
            if !stores.iter().any(|s| s.store == base.store) {
                stores.push(base.clone());
            }
        }
        let make = Arc::new(move |cx: &Cx<'_>| {
            let mut result = None;
            (a.look)(cx, &mut |a| {
                (b.look)(cx, &mut |b| result = f(a, b));
            });
            result
        });
        let look = make.clone();
        let table = Table {
            topology,
            flow: self.flow.merge(&other.flow),
            outputs: topology.outputs(),
            changes: topology.tee_without_clone(),
            view: View {
                stores,
                look: Arc::new(move |cx, f| f(look(cx).as_ref())),
                has: Arc::new(move |cx, before| has(has_a(cx, before), has_b(cx, before))),
            },
            key: PhantomData,
        };
        for base in &table.view.stores {
            base.touched
                .add(table.when_changed(base.store, make.clone()));
        }
        table
    }

    /// What to do if a key has changed in one of the stores.
    fn when_changed(
        &self,
        store: usize,
        make: Arc<impl Fn(&Cx<'_>) -> Option<A> + Send + Sync + 'static>,
    ) -> Consumer<bool> {
        let outputs = self.outputs.clone();
        let (changes, has) = (self.changes.clone(), self.view.has.clone());
        Arc::new(move |cx, item| {
            let (was, rest) = item.split();
            // Whether there was a result.
            let was = has(cx, Changed { store, was });
            let now = make(cx);
            if !was && now.is_none() {
                return Ok(());
            }
            if outputs.is_used() {
                let key = rest.key.unwrap_or_default();
                cx.keep_newest(&outputs, key, now.as_ref(), was, rest.timestamp);
            }
            match now {
                Some(now) => changes.push(cx, rest.with(now)),
                None => Ok(()),
            }
        })
    }

    /// Calls `f` with the current value whenever a key may have changed.
    pub(crate) fn when_touched(
        &self,
        f: impl Fn(&mut Cx<'_>, Rest<'_>, &Look<A>) -> Result<()> + Send + Sync + 'static,
    ) {
        let f = Arc::new(f);
        for base in &self.view.stores {
            let (f, look) = (f.clone(), self.view.look.clone());
            base.touched
                .add(Arc::new(move |cx, item| f(cx, item.split().1, &*look)));
        }
    }

    /// Records of this flow need the values of their keys.
    fn read_by(&self, flow: &Flow) {
        for base in &self.view.stores {
            self.topology.read_by(base.store, flow);
        }
    }
}

/// The table and missing-match policy for [`Stream::join`]. Pass `&table` to drop misses or
/// [`table.wait_on_miss(name)`](Table::wait_on_miss) to keep them for the next matching update.
pub trait JoinTarget<'t, K, V, T, R: crate::ReadMode<V> = ()> {
    #[doc(hidden)]
    #[track_caller]
    fn join_stream<W: Send + 'static>(
        self,
        stream: Stream<'t, K, V, R>,
        f: impl for<'a> Fn(R::Read<'a>, &T) -> W + Send + Sync + 'static,
    ) -> Stream<'t, K, W>;
}

impl<'t, K: Key, V: Send + 'static, T: Send + 'static, R: crate::ReadMode<V>>
    JoinTarget<'t, K, V, T, R> for &Table<'t, K, T>
{
    fn join_stream<W: Send + 'static>(
        self,
        stream: Stream<'t, K, V, R>,
        f: impl for<'a> Fn(R::Read<'a>, &T) -> W + Send + Sync + 'static,
    ) -> Stream<'t, K, W> {
        stream.look_up(self, move |value, t| Some(f(value, t?)))
    }
}

impl<'t, K: Key, V: Send + 'static, R: crate::ReadMode<V>> Stream<'t, K, V, R> {
    /// Gives each record the value that the table has for its key. By default, records without
    /// a match are dropped. Use [`Table::wait_on_miss`] to keep them until a match arrives,
    /// or [`left_join`](Self::left_join) to pass `None` immediately.
    ///
    /// Both inputs are processed in timestamp order as far as the records are available.
    /// A later change never revises a match.
    ///
    /// The generic [`JoinTarget`] no longer coerces arguments to `&Table`. If `prices` is
    /// already a `&Table`, pass `prices` instead of `&prices`. For a `Box<Table>` or a
    /// `&mut Table`, pass `&*prices`.
    ///
    /// ```
    /// # use kafstream::{Topic, Topology, testing::TestDriver};
    /// # const PRICES: Topic<String, u64> = Topic::new("prices");
    /// # const SALES: Topic<String, u64> = Topic::new("sales");
    /// # const CENTS: Topic<String, u64> = Topic::new("cents");
    /// # let t = Topology::new("app");
    /// let prices = t.table("prices", PRICES);
    /// t.stream(SALES).join(&prices, |pieces, price| pieces * price).to(CENTS);
    /// # let mut app = TestDriver::new(t);
    /// # app.send(PRICES, "tea", 300u64);
    /// # app.send(SALES, "tea", 2u64);
    /// # app.send(SALES, "milk", 1u64);
    /// # assert_eq!(app.received(CENTS), [("tea".into(), 600)]);
    /// ```
    ///
    /// If the keys are not the same, use [`repartition`](Self::repartition) first.
    ///
    /// ```compile_fail
    /// # use kafstream::{Topic, Topology};
    /// # let t = Topology::new("app");
    /// let customers = t.table("customers", Topic::<u64, String>::new("customers"));
    /// t.stream(Topic::<String, u64>::new("orders")).join(&customers, |order, name| order).ignore();
    /// ```
    #[track_caller]
    pub fn join<T: Send + 'static, W: Send + 'static>(
        self,
        table: impl JoinTarget<'t, K, V, T, R>,
        f: impl for<'a> Fn(R::Read<'a>, &T) -> W + Send + Sync + 'static,
    ) -> Stream<'t, K, W> {
        table.join_stream(self, f)
    }

    /// Like [`join`](Self::join), but also with records whose key is not in the table.
    pub fn left_join<T: Send + 'static, W: Send + 'static>(
        self,
        table: &Table<'t, K, T>,
        f: impl for<'a> Fn(R::Read<'a>, Option<&T>) -> W + Send + Sync + 'static,
    ) -> Stream<'t, K, W> {
        self.look_up(table, move |value, t| Some(f(value, t)))
    }

    fn look_up<T: Send + 'static, W: Send + 'static>(
        self,
        table: &Table<'t, K, T>,
        f: impl for<'a> Fn(R::Read<'a>, Option<&T>) -> Option<W> + Send + Sync + 'static,
    ) -> Stream<'t, K, W> {
        let (topology, flow) = self.parts();
        topology.same_task(flow.source(), table.flow.source());
        table.read_by(&flow);
        let look = table.view.look.clone();
        self.then(move |next| {
            Arc::new(move |cx, item| {
                let (value, rest) = item.split();
                rest.require_key()?;
                let (mut value, mut result) = (Some(value), None);
                look(cx, &mut |t| {
                    let value = value.take().expect("called once");
                    result = f(value, t);
                });
                match result {
                    Some(result) => next(cx, rest.with(result)),
                    None => Ok(()),
                }
            })
        })
    }
}

/// Writes the values of a table to a topic.
pub(crate) fn to_topic<A: Value<C>, C: 'static>(sink: usize) -> Out<A> {
    let write = move |parts: &Parts, out: &mut Output, key: &[u8], value: Option<&A>, at| {
        let (internal, sink) = (parts.internal[sink], parts.sink_at[sink]);
        out.send_value(sink, at, Some(key), value, HeadersRef::default(), internal);
    };
    Out {
        sink: Some(sink),
        write: Box::new(write),
    }
}

pub(crate) fn to_external<A: Value>(sink: usize) -> Out<A> {
    let write = move |parts: &Parts, out: &mut Output, key: &[u8], value: Option<&A>, at| {
        out.send_external_value(parts.external_at[sink], at, Some(key), value);
    };
    Out {
        sink: None,
        write: Box::new(write),
    }
}
