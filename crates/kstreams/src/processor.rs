//! Processors: functions with state of any shape.

use std::cell::RefCell;
use std::marker::PhantomData;
use std::ops::{Bound, RangeBounds};
use std::panic::Location;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use smallvec::SmallVec;

use crate::graph::{Cx, StoreKind};
use crate::store::{Cache, KeyRange};
use crate::stream::Flow;
use crate::topology::{StoreInfo, Topology};
use crate::{Context, Key, KeySchema, Record, Result, State, Value};

/// A step with state, for everything that the other operators cannot do. Use it with
/// [`Stream::process_with`](crate::Stream::process_with).
///
/// The state is a struct with [`#[derive(Stores)]`](derive@crate::Stores). A function gets the state of the key of
/// its record, and no other, because that may be in another task.
///
/// ```
/// use kstreams::testing::TestDriver;
/// use kstreams::{Context, Map, Processor, Record, Result, State, Stores, Topic, Topology};
///
/// /// Reports each page that a user sees for the first time, and the number of pages so far.
/// struct NewPages;
///
/// #[derive(Stores)]
/// struct Visitor {
///     pages: State<u64>,
///     seen: Map<String, ()>,
/// }
///
/// impl Processor for NewPages {
///     type Key = String;
///     type In = String;
///     type Out = (String, u64);
///     type State = Visitor;
///
///     fn process(
///         &self,
///         visitor: &mut Visitor,
///         visit: Record<String, String>,
///         cx: &mut Context<'_, (String, u64)>,
///     ) -> Result<()> {
///         let page = visit.value;
///         if visitor.seen.get(&page)?.is_none() {
///             visitor.seen.put(&page, ());
///             let pages = visitor.pages.get_or_insert_default();
///             *pages += 1;
///             cx.send((page, *pages));
///         }
///         Ok(())
///     }
/// }
///
/// const VISITS: Topic<String, String> = Topic::new("visits");
/// const NEW: Topic<String, String> = Topic::new("new-pages");
///
/// let t = Topology::new("app");
/// t.stream(VISITS)
///     .process_with(NewPages)
///     .map(|(page, n)| format!("{n}: {page}"))
///     .to(NEW);
///
/// let mut app = TestDriver::new(t);
/// for page in ["/", "/cart", "/"] {
///     app.send(VISITS, "ann", page);
/// }
/// let new: Vec<_> = app.received(NEW).into_iter().map(|(_, v)| v).collect();
/// assert_eq!(new, ["1: /", "2: /cart"]);
/// ```
///
/// # Functions may run more than once
///
/// State does not have to fit in memory. If something is missing, [`Map::get`] and [`Map::range`] return an error.
/// Pass it on with `?`: all that the function has done is dropped, the state is loaded, and the function is called
/// again with the same record. In the end it counts once. So functions must not have effects of their own, such as
/// calling another service.
pub trait Processor: Send + Sync + 'static {
    type Key: Key;
    type In: 'static;
    /// What it sends. For several outputs, use an enum with [`Split`](trait@crate::Split).
    type Out: 'static;
    type State: Stores;

    /// Call `on_tick` on crossing a multiple of this event-time interval (whole milliseconds).
    fn tick_every(&self) -> Option<Duration> {
        None
    }

    /// Called once per jump before the triggering record, also when a quiet task advances.
    /// Like `process`, this may be retried and must have no outside effects.
    ///
    /// If there can be a lot to do, do a part of it and say [`again`](TickContext::again). So neither the memory nor the
    /// records have to wait for all of it:
    ///
    /// ```
    /// # use kstreams::{Context, Key, Map, PartitionOf, Processor, Record, Result, Stores, TickContext};
    /// # use std::time::Duration;
    /// /// Sends each reminder when its time has come.
    /// struct Remind;
    ///
    /// #[derive(Key)]
    /// struct Due {
    ///     time: i64,
    ///     user: String,
    /// }
    ///
    /// #[derive(Stores)]
    /// struct Reminders {
    ///     #[store(per_partition)]
    ///     due: Map<Due, String>,
    /// }
    ///
    /// impl Processor for Remind {
    /// #   type Key = String;
    /// #   type In = String;
    /// #   type Out = String;
    /// #   type State = Reminders;
    /// #   fn process(&self, _: &mut Reminders, _: Record<String, String>, _: &mut Context<'_, String>) -> Result<()> { Ok(()) }
    /// #   fn tick_every(&self) -> Option<Duration> { Some(Duration::from_secs(1)) }
    ///     // ...
    ///     fn on_tick(
    ///         &self,
    ///         state: &mut PartitionOf<Reminders>,
    ///         cx: &mut TickContext<'_, String, String>,
    ///     ) -> Result<()> {
    ///         const SOME: usize = 1000;
    ///         let end = Due { time: cx.time().as_millis() + 1, user: String::new() };
    ///         let due: Vec<_> = state.due.first(..end, SOME)?.map(|(due, text)| (due, text.clone())).collect();
    ///         if due.len() == SOME {
    ///             cx.again();
    ///         }
    ///         for (due, text) in due {
    ///             state.due.remove(&due);
    ///             cx.send(due.user, text);
    ///         }
    ///         Ok(())
    ///     }
    /// }
    /// ```
    fn on_tick(
        &self,
        _state: &mut PartitionOf<Self::State>,
        _cx: &mut TickContext<'_, Self::Key, Self::Out>,
    ) -> Result<()> {
        Ok(())
    }

    fn process(
        &self,
        state: &mut Self::State,
        record: Record<Self::Key, Self::In>,
        cx: &mut Context<'_, Self::Out>,
    ) -> Result<()>;
}

/// The state of a [`Processor`]: a struct whose fields are [`State`] for a single value and [`Map`] for many entries.
/// Use the derive.
///
/// Each field is a store, with a name made of those of the struct and the field, such as `visitor.seen`. The state is
/// found by this name after a restart. So if you want to rename something, keep the old name:
///
/// ```
/// use kstreams::{Map, State, Stores};
///
/// #[derive(Stores)]
/// #[store(name = "visitor")]
/// struct User {
///     /// Was called `pages` before.
///     #[store(name = "visitor.pages")]
///     different_pages: State<u64>,
///     seen: Map<String, ()>,
///     /// Shared by all keys of a task.
///     #[store(per_partition)]
///     total: State<u64>,
/// }
/// ```
///
/// If you forget it, the application does not start and says so. `#[store(new)]` tells it that a field really is
/// new.
pub trait Stores: Sized + 'static {
    /// Only the fields marked `#[store(per_partition)]`.
    type Partition;
    #[doc(hidden)]
    fn take_partition(from: &mut Access<'_, '_>) -> Self::Partition;
    #[doc(hidden)]
    fn return_partition(state: Self::Partition, to: &mut Access<'_, '_>);
    #[doc(hidden)]
    fn declare<K: Key>(to: &mut Declare<'_>);
    #[doc(hidden)]
    fn take(from: &mut Access<'_, '_>) -> Self;
    #[doc(hidden)]
    fn give_back(self, to: &mut Access<'_, '_>);
}

/// The same shared stores as in `process`, without state belonging to a particular key.
///
/// ```compile_fail
/// use kstreams::{Stores, State, PartitionOf};
/// #[derive(Stores)]
/// struct Scores { own: State<u64>, #[store(per_partition)] total: State<u64> }
/// fn tick(s: &mut PartitionOf<Scores>) { s.own.take(); }
/// ```
pub type PartitionOf<S> = <S as Stores>::Partition;

/// The time of a tick and its output. There is no current key.
pub struct TickContext<'a, K, V> {
    pub(crate) time: crate::Timestamp,
    pub(crate) again: bool,
    pub(crate) send: &'a mut dyn FnMut(K, V),
}

impl<K, V> TickContext<'_, K, V> {
    /// The new task time, not the last multiple crossed.
    pub fn time(&self) -> crate::Timestamp {
        self.time
    }

    /// There is more to do: `on_tick` is called again soon, without waiting for the next multiple. What it has done until
    /// then counts. In between there can be records and checkpoints, and the time can go on. After a crash, it goes on where
    /// the last checkpoint was.
    pub fn again(&mut self) {
        self.again = true;
    }

    /// Forwards a value at the new time, without headers. A key outside this partition fails the task.
    pub fn send(&mut self, key: K, value: V) {
        (self.send)(key, value);
    }
}

/// Many entries for each key, in the order of their own keys `K`. They are loaded one by one when they are needed, so
/// there can be more of them than fit in memory.
///
/// See [`Processor`] for what happens if an entry is not in memory.
pub struct Map<K, V> {
    /// The whole store, as long as the function runs.
    cache: Cache<V>,
    /// The key of the record, unless all keys share the entries.
    prefix: SmallVec<[u8; 32]>,
    buf: RefCell<BytesMut>,
    key: PhantomData<fn() -> K>,
}

impl<K: Key, V: Value> Map<K, V> {
    pub fn get(&self, key: &K) -> Result<Option<&V>> {
        self.with_key(key, |key| self.cache.read(key))
    }

    /// Does not need the old value, so nothing has to be loaded.
    pub fn put(&mut self, key: &K, value: V) {
        self.set(key, Some(value));
    }

    pub fn remove(&mut self, key: &K) {
        self.set(key, None);
    }

    /// The entries with keys in this range, in their order. All of them are loaded, so use a range that is not too
    /// large, or [`first`](Self::first).
    ///
    /// ```
    /// # use kstreams::{Map, Result};
    /// # fn example(events: &Map<u64, String>, now: u64) -> Result<()> {
    /// for (time, event) in events.range(now - 60..now)? {
    ///     println!("{time}: {event}");
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn range(
        &self,
        range: impl RangeBounds<K>,
    ) -> Result<impl DoubleEndedIterator<Item = (K, &V)>> {
        let (from, to) = self.bounds(range);
        let entries = self.cache.read_range(KeyRange {
            from,
            to,
            limit: None,
        })?;
        self.read(entries)
    }

    /// The same for the first `most` entries of a range. The others are not loaded, however many there are.
    ///
    /// ```
    /// # use kstreams::{Map, Result};
    /// # fn example(events: &Map<u64, String>, now: u64) -> Result<()> {
    /// let next = events.first(now.., 1)?.next();
    /// # Ok(())
    /// # }
    /// ```
    pub fn first(
        &self,
        range: impl RangeBounds<K>,
        most: usize,
    ) -> Result<impl DoubleEndedIterator<Item = (K, &V)>> {
        let (from, to) = self.bounds(range);
        self.read(self.cache.first(&from, to.as_ref(), most)?.into_iter())
    }

    fn read<'a>(
        &self,
        entries: impl Iterator<Item = (&'a [u8], &'a V)>,
    ) -> Result<impl DoubleEndedIterator<Item = (K, &'a V)>> {
        let read = |(key, value): (&[u8], _)| {
            let mut key = &key[self.prefix.len()..];
            Ok((K::read_part(&mut key)?, value))
        };
        Ok(entries.map(read).collect::<Result<Vec<_>>>()?.into_iter())
    }

    /// As keys of the store. The end is not part of it.
    fn bounds(&self, range: impl RangeBounds<K>) -> (Bytes, Option<Bytes>) {
        let bytes = |key: &K| self.with_key(key, Bytes::copy_from_slice);
        // The key that comes right after another one.
        let after = |key: &K| self.with_key(key, |key| Bytes::from([key, &[0]].concat()));
        let from = match range.start_bound() {
            Bound::Included(key) => bytes(key),
            Bound::Excluded(key) => after(key),
            Bound::Unbounded => Bytes::copy_from_slice(&self.prefix),
        };
        let to = match range.end_bound() {
            Bound::Included(key) => Some(after(key)),
            Bound::Excluded(key) => Some(bytes(key)),
            Bound::Unbounded => end_of(&self.prefix),
        };
        (from, to)
    }

    fn set(&mut self, key: &K, value: Option<V>) {
        let mut buf = self.buf.take();
        self.write_key(key, &mut buf);
        self.cache.put(&buf, value);
        self.buf.replace(buf);
    }

    fn with_key<T>(&self, key: &K, f: impl FnOnce(&[u8]) -> T) -> T {
        let mut buf = self.buf.borrow_mut();
        self.write_key(key, &mut buf);
        f(&buf)
    }

    fn write_key(&self, key: &K, buf: &mut BytesMut) {
        buf.clear();
        buf.extend_from_slice(&self.prefix);
        key.write_part(buf);
    }
}

/// The first key that does not start with this, if there is one.
pub(crate) fn end_of(prefix: &[u8]) -> Option<Bytes> {
    let last = prefix.iter().rposition(|b| *b != 0xff)?;
    let mut end = prefix[..=last].to_vec();
    end[last] += 1;
    Some(end.into())
}

/// Collects the stores of a processor.
pub struct Declare<'a> {
    topology: &'a Topology,
    flow: &'a Flow,
    at: &'static Location<'static>,
    /// Instead of that of the struct.
    name: Option<&'a str>,
    prefix: String,
    stores: Vec<usize>,
}

pub struct Options {
    /// Of the field.
    pub name: &'static str,
    /// The name is that of the store, and not only of the field.
    pub full_name: bool,
    pub per_partition: bool,
    /// It is certain that this is not one that got a new name.
    pub new: bool,
}

impl<'a> Declare<'a> {
    pub(crate) fn stores<K: Key, S: Stores>(
        topology: &'a Topology,
        flow: &'a Flow,
        name: Option<&'a str>,
        at: &'static Location<'static>,
    ) -> Vec<usize> {
        let mut declare = Declare {
            topology,
            flow,
            at,
            name,
            prefix: String::new(),
            stores: Vec::new(),
        };
        S::declare::<K>(&mut declare);
        declare.stores
    }

    pub fn name(&mut self, name: &str) {
        self.prefix = self.name.unwrap_or(name).to_string();
    }

    fn add<V: Value>(&mut self, options: Options, key: KeySchema, kind: StoreKind) {
        let name = match options.full_name {
            true => options.name.to_string(),
            false => format!("{}.{}", self.prefix, options.name),
        };
        let info = StoreInfo {
            may_be_renamed: !options.new,
            ..StoreInfo::new(name, key, V::schema())
        };
        let store = self.topology.add_store::<V>(info, kind, self.flow, self.at);
        self.stores.push(store);
    }
}

/// Gives a function its state.
pub struct Access<'a, 'c> {
    cx: &'a mut Cx<'c>,
    stores: &'a [usize],
    /// The key of the record, as the first part of others.
    key: &'a [u8],
}

impl<'a, 'c> Access<'a, 'c> {
    pub(crate) fn new(cx: &'a mut Cx<'c>, stores: &'a [usize], key: &'a [u8]) -> Self {
        Access { cx, stores, key }
    }

    /// Fields of the partition retain their original store indices.
    pub fn at(&mut self, i: usize) -> Access<'_, 'c> {
        Access::new(self.cx, &self.stores[i..], self.key)
    }

    fn next(&mut self) -> usize {
        let (next, others) = self.stores.split_first().expect("as many as were declared");
        self.stores = others;
        *next
    }
}

/// What a field in the state can be.
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot be a field in the state of a processor",
    label = "not a store",
    note = "use `State<{Self}>` for one value per key, or `Map<K, V>` for many entries"
)]
pub trait Field: Sized {
    fn declare<K: Key>(to: &mut Declare<'_>, options: Options);
    fn take(from: &mut Access<'_, '_>) -> Self;
    fn give_back(self, to: &mut Access<'_, '_>);
}

impl<S: Value> Field for State<S> {
    fn declare<K: Key>(to: &mut Declare<'_>, options: Options) {
        match options.per_partition {
            true => to.add::<S>(options, <() as Key>::schema(), StoreKind::Single),
            false => to.add::<S>(options, K::schema(), StoreKind::Keyed),
        }
    }

    fn take(from: &mut Access<'_, '_>) -> Self {
        let store = from.next();
        let (states, slot) = from.cx.store::<S>(store);
        State {
            value: states.take(slot),
            changed: false,
        }
    }

    fn give_back(self, to: &mut Access<'_, '_>) {
        let store = to.next();
        let (states, slot) = to.cx.store::<S>(store);
        states.restore(slot, self.value, self.changed);
    }
}

impl<K2: Key, V: Value> Field for Map<K2, V> {
    fn declare<K: Key>(to: &mut Declare<'_>, options: Options) {
        let keyed = !options.per_partition;
        let key = match keyed {
            true => vec![K::schema(), K2::schema()],
            false => vec![K2::schema()],
        };
        to.add::<V>(options, KeySchema::Struct(key), StoreKind::Map { keyed });
    }

    fn take(from: &mut Access<'_, '_>) -> Self {
        let store = from.next();
        let prefix = match from.cx.kind(store) {
            StoreKind::Map { keyed: false } => SmallVec::new(),
            _ => SmallVec::from_slice(from.key),
        };
        Map {
            cache: from.cx.lend(store),
            prefix,
            buf: RefCell::default(),
            key: PhantomData,
        }
    }

    fn give_back(self, to: &mut Access<'_, '_>) {
        let store = to.next();
        to.cx.give_back(store, self.cache);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_end_of_a_prefix_is_behind_all_that_start_with_it() {
        assert_eq!(end_of(b"ab").as_deref(), Some(&b"ac"[..]));
        assert_eq!(end_of(&[1, 0xff, 0xff]).as_deref(), Some(&[2][..]));
        assert_eq!((end_of(b""), end_of(&[0xff])), (None, None));
    }
}
