//! Processors: functions with state of any shape.

use std::collections::HashMap;
use std::marker::PhantomData;
use std::ops::{Bound, RangeBounds};
use std::panic::Location;
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use futures::future::BoxFuture;
use parking_lot::Mutex;
use smallvec::SmallVec;

use crate::graph::{Cx, Handle, StoreKind, load};
use crate::range::{Drain, Range};
use crate::store::KeyRange;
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
/// use kafstream::testing::TestDriver;
/// use kafstream::{Context, Map, Processor, Record, Result, State, Stores, Topic, Topology};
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
///     type In<'a> = String;
///     type Out = (String, u64);
///     type State = Visitor;
///
///     async fn process(
///         &self,
///         visitor: &mut Visitor,
///         visit: Record<String, Self::In<'_>>,
///         cx: &mut Context<'_, (String, u64)>,
///     ) -> Result<()> {
///         let page = visit.value;
///         if visitor.seen.get(&page).await.is_none() {
///             visitor.seen.put(&page, ());
///             let pages = visitor.pages.get_or_insert_default();
///             *pages += 1;
///             cx.send((page, *pages)).await;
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
/// # Borrowed inputs
///
/// A view can be used across an `await` within `process`. Copy the fields you need to keep:
///
/// ```
/// use buffa::HasMessageView;
/// use buffa_types::Any;
/// use kafstream::{Context, Processor, Record, Result, State, Stores};
///
/// #[derive(Stores)]
/// struct Last { url: State<String> }
/// struct TypeUrl;
/// impl Processor for TypeUrl {
///     type Key = String;
///     type In<'a> = <Any as HasMessageView>::View<'a>;
///     type Out = String;
///     type State = Last;
///
///     async fn process(&self, last: &mut Last, record: Record<String, Self::In<'_>>,
///                      cx: &mut Context<'_, String>) -> Result<()> {
///         let url = record.value.type_url;
///         cx.send(url.to_owned()).await;
///         last.url.replace(url.to_owned());
///         Ok(())
///     }
/// }
/// ```
///
/// The borrowed field itself cannot be sent:
///
/// ```compile_fail,E0521
/// # use buffa::HasMessageView;
/// # use buffa_types::Any;
/// # use kafstream::{Context, Processor, Record, Result, State, Stores};
/// # #[derive(Stores)]
/// # struct Last { url: State<String> }
/// # struct TypeUrl;
/// # impl Processor for TypeUrl {
/// #     type Key = String;
///     type In<'a> = <Any as HasMessageView>::View<'a>;
///     type Out = &'static str;
/// #     type State = Last;
/// #     async fn process(&self, _: &mut Last, record: Record<String, Self::In<'_>>,
/// #                      cx: &mut Context<'_, Self::Out>) -> Result<()> {
///         cx.send(record.value.type_url).await;
/// #         Ok(())
/// #     }
/// # }
/// ```
///
/// Nor can a borrowed field be kept in the state for the next call:
///
/// ```compile_fail
/// # use std::borrow::Cow;
/// # use buffa_types::Any;
/// # use kafstream::{Json, State, SyncContext, Topic, Topology};
/// # #[derive(Json, serde::Serialize, serde::Deserialize)]
/// # struct Name(Cow<'static, str>);
/// # let t = Topology::new("urls");
/// # const INPUT: Topic<String, Any> = Topic::new("input");
/// t.stream(INPUT).process("last", |last: &mut State<Name>, r, _: &mut SyncContext<'_, ()>| {
///     last.replace(Name(Cow::Borrowed(r.value.type_url)));
///     Ok(())
/// }).ignore();
/// ```
///
/// # Functions wait
///
/// State does not have to fit in memory. [`Map::get`] and the `next` and `next_back` of a range wait for missing entries, and
/// [`Context::send`] drains early Kafka output when too much is on its way. Confirmed topics and external sinks must fit in
/// memory for the whole slice. So must repartition topics unless the application uses
/// [`AtLeastOnce`](crate::Guarantee::AtLeastOnce). While a function waits, the thread
/// can do something else, such as processing other keys. These are ordinary futures: after each `await`, a function can go on on another thread, so what it holds has to be
/// `Send`. And it must not block.
///
/// It runs once for each record. Only after a crash or an error, it is called again for the records since the last checkpoint.
/// So it must not have effects of its own, such as calling another service.
pub trait Processor: Send + Sync + 'static {
    type Key: Key;
    /// The record value. Owned inputs ignore `'a`; a view borrows for this call only.
    type In<'a>: Send;
    /// What it sends. For several outputs, use an enum with [`Split`](trait@crate::Split).
    type Out: Send + 'static;
    type State: Stores;

    /// Call `on_tick` on crossing a multiple of this event-time interval (whole milliseconds).
    fn tick_every(&self) -> Option<Duration> {
        None
    }

    /// Called once per jump before the triggering record if `tick_every` is set. Alternatively, mark
    /// one `Map` field `#[store(per_partition, wake)]` to check for work on startup and after `process`
    /// puts, removes or drains entries in either direction. All keyed inputs to this task must use
    /// Java partitioning (murmur2), even with a single source. Writes in a slice can share one call.
    /// No further input or time advance is needed. A call may find an empty map.
    /// Writes in `on_tick` itself do not wake it
    /// again: use [`TickContext::again`] for unfinished work. Like `process`, it must have no
    /// outside effects.
    ///
    /// Use a streaming range for large scans. Changes, distinct point reads and all output that cannot leave early must
    /// fit in memory. Records and checkpoints wait until the tick returns. Do a part and say [`again`](TickContext::again):
    ///
    /// ```
    /// # use kafstream::{Context, Key, Map, PartitionOf, Processor, Record, Result, Stores, TickContext};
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
    /// #   type In<'a> = String;
    /// #   type Out = String;
    /// #   type State = Reminders;
    /// #   async fn process(&self, _: &mut Reminders, _: Record<String, Self::In<'_>>, _: &mut Context<'_, String>) -> Result<()> { Ok(()) }
    /// #   fn tick_every(&self) -> Option<Duration> { Some(Duration::from_secs(1)) }
    ///     // ...
    ///     async fn on_tick(
    ///         &self,
    ///         state: &mut PartitionOf<Reminders>,
    ///         cx: &mut TickContext<'_, String, String>,
    ///     ) -> Result<()> {
    ///         const SOME: usize = 1000;
    ///         let end = Due { time: cx.time().as_millis() + 1, user: String::new() };
    ///         let mut sent = 0;
    ///         let mut due = state.due.drain(..end);
    ///         while let Some((due, text)) = due.next().await {
    ///             cx.send(due.user, text).await;
    ///             sent += 1;
    ///             if sent == SOME {
    ///                 cx.again();
    ///                 break;
    ///             }
    ///         }
    ///         Ok(())
    ///     }
    /// }
    /// ```
    fn on_tick(
        &self,
        _state: &mut PartitionOf<Self::State>,
        _cx: &mut TickContext<'_, Self::Key, Self::Out>,
    ) -> impl Future<Output = Result<()>> + Send {
        std::future::ready(Ok(()))
    }

    fn process(
        &self,
        state: &mut Self::State,
        record: Record<Self::Key, Self::In<'_>>,
        cx: &mut Context<'_, Self::Out>,
    ) -> impl Future<Output = Result<()>> + Send;
}

/// The state of a [`Processor`]: a struct whose fields are [`State`] for a single value and [`Map`] for many entries.
/// Use the derive.
///
/// Each field is a store, with a name made of those of the struct and the field, such as `visitor.seen`. The state is
/// found by this name after a restart. So if you want to rename something, keep the old name:
///
/// ```
/// use kafstream::{Map, State, Stores};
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
pub trait Stores: Sized + Send + 'static {
    /// Only the fields marked `#[store(per_partition)]`.
    type Partition: Send;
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
/// use kafstream::{Stores, State, PartitionOf};
/// #[derive(Stores)]
/// struct Scores { own: State<u64>, #[store(per_partition)] total: State<u64> }
/// fn tick(s: &mut PartitionOf<Scores>) { s.own.take(); }
/// ```
pub type PartitionOf<S> = <S as Stores>::Partition;

/// The time of a tick and its output. There is no current key.
pub struct TickContext<'a, K, V> {
    pub(crate) time: crate::Timestamp,
    pub(crate) again: bool,
    pub(crate) round: usize,
    pub(crate) out: &'a mut dyn SendWithKey<K, V>,
}

pub(crate) trait SendWithKey<K, V>: Send {
    fn send(&mut self, record: Record<K, V>) -> BoxFuture<'_, ()>;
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

    /// Forwards a value at the new time, without headers. A key outside this partition fails the task. Only early Kafka
    /// output drains during a tick. For other output, keep each portion small and use [`again`](Self::again).
    /// Cancelling a send after it starts fails this task attempt.
    pub async fn send(&mut self, key: K, value: V) {
        self.send_record(Record::new(key, value).at(self.time))
            .await;
    }

    /// Like [`send`](Self::send), keeping the supplied record's timestamp and headers.
    /// Use [`Record::at`] to set a time; even [`Timestamp::UNSET`](crate::Timestamp::UNSET) is forwarded.
    pub async fn send_record(&mut self, record: Record<K, V>) {
        self.out.send(record).await;
    }

    /// Send budget for a wake turn. Limit work to this many records, even with no input.
    /// Call [`again`](Self::again) to keep going. For periodic ticks this is a suggestion.
    pub fn round(&self) -> usize {
        self.round
    }
}

/// Map values can be borrowed even after the cache changes. On disk they are ordinary values.
pub(crate) struct Shared<V>(pub Arc<V>);

impl<V: Value<C>, C> Value<C> for Shared<V> {
    fn write(&self, out: &mut BytesMut) {
        self.0.write(out);
    }

    fn read(bytes: &[u8]) -> Result<Self> {
        V::read(bytes).map(|v| Shared(Arc::new(v)))
    }

    fn schema() -> crate::ValueSchema {
        V::schema()
    }

    fn heap_bytes(&self, buf: &mut BytesMut) -> usize {
        // The value and the two counts of the Arc.
        size_of::<V>() + 2 * size_of::<usize>() + self.0.heap_bytes(buf)
    }
}

type More<V> = HashMap<usize, Arc<V>, foldhash::fast::FixedState>;

/// The scratch key and the values borrowed by `get` since the last exclusive borrow of this map.
struct Lookup<V> {
    key: BytesMut,
    first: SmallVec<[Arc<V>; 4]>,
    more: Option<Box<More<V>>>,
}

impl<V> Default for Lookup<V> {
    fn default() -> Self {
        Self {
            key: BytesMut::new(),
            first: SmallVec::new(),
            more: None,
        }
    }
}

impl<V> Lookup<V> {
    /// Keep each allocation only once, however often the same entry is read.
    fn keep(&mut self, value: &Arc<V>) {
        if self.first.iter().any(|v| Arc::ptr_eq(v, value)) {
            return;
        }
        if self.first.len() < self.first.inline_size() {
            self.first.push(value.clone());
        } else {
            let more = self.more.get_or_insert_with(Default::default);
            more.entry(Arc::as_ptr(value).addr())
                .or_insert_with(|| value.clone());
        }
    }

    fn clear_reads(&mut self) {
        self.first.clear();
        self.more = None;
    }
}

/// Many entries for each key, in the order of their own keys `K`. They are loaded one by one when they are needed, so
/// there can be more of them than fit in memory.
pub struct Map<K, V> {
    store: Handle<Shared<V>>,
    /// The key of the record, unless all keys share the entries.
    prefix: SmallVec<[u8; 32]>,
    buf: Mutex<Lookup<V>>,
    key: PhantomData<fn() -> K>,
}

impl<K: Key, V: Value> Map<K, V> {
    /// The value of an entry, if there is one. Waits if it is not in memory.
    pub async fn get(&self, key: &K) -> Option<&V> {
        let Handle { cache, loader } = &self.store;
        let look = || {
            let mut buf = self.buf.lock();
            Self::write_key(&self.prefix, key, &mut buf.key);
            let cache = cache.borrow();
            Some(cache.look(&buf.key)?.map(|value| {
                buf.keep(&value.0);
                // SAFETY: this map now owns an Arc to that exact allocation. Shared access can only add owners.
                // Clearing them or dropping the map requires exclusive access, so the value outlives the borrow
                // of self, even if another handle removes it from the cache while the function waits.
                unsafe { &*Arc::as_ptr(&value.0) }
            }))
        };
        if let Some(value) = look() {
            return value;
        }
        self.with_key(key, |key| load(&**cache, loader, [key]))
            .await;
        look().flatten()
    }

    /// Does not need the old value, so nothing has to be loaded.
    pub fn put(&mut self, key: &K, value: V) {
        self.set(key, Some(value));
    }

    pub fn remove(&mut self, key: &K) {
        self.set(key, None);
    }

    /// The entries with keys in this range, in their order, or from the end with [`next_back`](Range::next_back). They are loaded
    /// in pieces when they are needed, and forgotten again if there are many. So it can be any number of them.
    ///
    /// ```
    /// # use kafstream::Map;
    /// # async fn example(events: &Map<u64, String>, now: u64) {
    /// let mut hour = events.range(now - 60..now);
    /// while let Some((time, event)) = hour.next().await {
    ///     println!("{time}: {}", *event);
    /// }
    /// let last = events.range(..).next_back().await;
    /// # }
    /// ```
    pub fn range(&self, range: impl RangeBounds<K>) -> Range<'_, K, V> {
        Range::new(self.store.clone(), self.bounds(range), self.prefix.len())
    }

    /// The same, and removes each entry when it comes out. What the loop does not get to stays.
    ///
    /// ```
    /// # use kafstream::Map;
    /// # async fn example(open: &mut Map<u64, String>, now: u64) {
    /// let mut late = open.drain(..now);
    /// while let Some((time, what)) = late.next().await {
    ///     println!("{what} since {time}");
    /// }
    /// # }
    /// ```
    pub fn drain(&mut self, range: impl RangeBounds<K>) -> Drain<'_, K, V> {
        self.buf.get_mut().clear_reads();
        Drain::new(self.store.clone(), self.bounds(range), self.prefix.len())
    }

    /// As keys of the store.
    fn bounds(&self, range: impl RangeBounds<K>) -> KeyRange {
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
        KeyRange { from, to }
    }

    fn set(&mut self, key: &K, value: Option<V>) {
        let buf = self.buf.get_mut();
        buf.clear_reads();
        Self::write_key(&self.prefix, key, &mut buf.key);
        let mut cache = self.store.cache.borrow_mut();
        let entry = cache.for_put(&buf.key);
        match (entry.as_mut().and_then(|v| Arc::get_mut(&mut v.0)), value) {
            (Some(old), Some(new)) => *old = new,
            (_, value) => *entry = value.map(|v| Shared(Arc::new(v))),
        }
    }

    fn with_key<T>(&self, key: &K, f: impl FnOnce(&[u8]) -> T) -> T {
        let mut buf = self.buf.lock();
        Self::write_key(&self.prefix, key, &mut buf.key);
        f(&buf.key)
    }

    fn write_key(prefix: &[u8], key: &K, buf: &mut BytesMut) {
        buf.clear();
        buf.extend_from_slice(prefix);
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
    wake: Option<usize>,
}

pub struct Options {
    /// Of the field.
    pub name: &'static str,
    /// The name is that of the store, and not only of the field.
    pub full_name: bool,
    pub per_partition: bool,
    pub wake: bool,
    /// It is certain that this is not one that got a new name.
    pub new: bool,
}

impl<'a> Declare<'a> {
    pub(crate) fn stores<K: Key, S: Stores>(
        topology: &'a Topology,
        flow: &'a Flow,
        name: Option<&'a str>,
        at: &'static Location<'static>,
    ) -> (Vec<usize>, Option<usize>) {
        let mut declare = Declare {
            topology,
            flow,
            at,
            name,
            prefix: String::new(),
            stores: Vec::new(),
            wake: None,
        };
        S::declare::<K>(&mut declare);
        (declare.stores, declare.wake)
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
        let store = self
            .topology
            .add_store::<V, ()>(info, kind, self.flow, self.at);
        if options.wake {
            if !matches!(kind, StoreKind::Map { keyed: false }) {
                self.topology
                    .problem(format!("wake needs a per_partition Map at {}", self.at));
            } else if self.wake.replace(store).is_some() {
                self.topology
                    .problem(format!("only one wake map per processor at {}", self.at));
            }
        }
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
        let (mut states, slot) = from.cx.store::<S, ()>(store);
        State {
            value: states.take(slot),
            changed: false,
        }
    }

    fn give_back(self, to: &mut Access<'_, '_>) {
        let store = to.next();
        let (mut states, slot) = to.cx.store::<S, ()>(store);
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
        to.add::<Shared<V>>(options, KeySchema::Struct(key), StoreKind::Map { keyed });
    }

    fn take(from: &mut Access<'_, '_>) -> Self {
        let store = from.next();
        let prefix = match from.cx.kind(store) {
            StoreKind::Map { keyed: false } => SmallVec::new(),
            _ => SmallVec::from_slice(from.key),
        };
        Map {
            store: from.cx.handle(store),
            prefix,
            buf: Mutex::default(),
            key: PhantomData,
        }
    }

    fn give_back(self, to: &mut Access<'_, '_>) {
        to.next();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Weak;

    use super::*;

    // A handwritten Stores can take a field twice through Access::at. Key encodings can also overlap.
    fn maps() -> (Map<u64, Bytes>, Map<u64, Bytes>) {
        let store = Handle {
            cache: Arc::default(),
            loader: None,
        };
        let take = || Map {
            store: store.clone(),
            prefix: SmallVec::new(),
            buf: Mutex::default(),
            key: PhantomData,
        };
        (take(), take())
    }

    fn insert(map: &mut Map<u64, Bytes>) -> Weak<[u8]> {
        let owner: Arc<[u8]> = Arc::from(&b"first"[..]);
        let alive = Arc::downgrade(&owner);
        map.put(&1, Bytes::from_owner(owner));
        alive
    }

    #[tokio::test]
    async fn get_keeps_the_value_it_read() {
        let (mut map, mut other) = maps();
        let alive = insert(&mut map);
        let first = map.get(&1).await.unwrap();
        assert_eq!(first, "first");
        tokio::task::yield_now().await;
        other.put(&1, Bytes::from_static(b"second"));
        assert!(alive.upgrade().is_some());
        assert_eq!(map.get(&1).await.unwrap(), "second");
        assert_eq!(first, "first");
        map.remove(&1);
        assert!(alive.upgrade().is_none());
    }

    #[tokio::test]
    async fn a_range_keeps_the_value_it_gave_out() {
        let (mut map, mut other) = maps();
        let alive = insert(&mut map);
        let (_, first) = map.range(..).next().await.unwrap();
        assert_eq!(*first, "first");
        tokio::task::yield_now().await;
        other.remove(&1);
        assert!(alive.upgrade().is_some());
        assert!(map.get(&1).await.is_none());
        assert_eq!(*first, "first");
        drop(first);
        assert!(alive.upgrade().is_none());
    }

    #[tokio::test]
    async fn drain_while_another_handle_reads() {
        let (mut map, mut other) = maps();
        let alive = insert(&mut map);
        let before = map.get(&1).await.unwrap();
        let (_, drained) = other.drain(..).next().await.unwrap();
        assert!(alive.upgrade().is_some());
        assert_eq!(*before, drained);
        assert!(map.get(&1).await.is_none());
    }

    #[tokio::test]
    async fn a_drain_cannot_hide_a_later_put() {
        let (mut map, mut other) = maps();
        let value = Bytes::from_static(b"x");
        for i in [1, 3, 5, 7] {
            map.put(&i, value.clone());
        }
        {
            let mut drain = map.drain(..);
            assert_eq!(drain.next().await.unwrap().0, 1);
            // A piece has 3 already. Taking it must not make the new entry invisible.
            other.put(&2, value.clone());
            assert_eq!(drain.next().await.unwrap().0, 3);
        }
        assert_eq!(map.drain(..).next().await.unwrap().0, 2);
        assert_eq!(map.drain(..).next_back().await.unwrap().0, 7);
        assert_eq!(map.drain(..).next().await.unwrap().0, 5);
        map.put(&5, value.clone());
        assert_eq!(map.drain(..).next().await.unwrap().0, 5);
        // The prefix is empty at construction, but not when the drain first reads it.
        let mut drain = map.drain(..);
        other.put(&1, value);
        assert_eq!(drain.next().await.unwrap().0, 1);
        assert!(drain.next().await.is_none());
    }

    #[test]
    fn sharing_changes_neither_the_format_nor_the_schema() {
        let value = 42u64;
        let mut buf = BytesMut::new();
        Value::write(&value, &mut buf);
        let loaded = Shared::<u64>::read(&buf).unwrap();
        assert_eq!(*loaded.0, value);
        let mut written = BytesMut::new();
        loaded.write(&mut written);
        assert_eq!(written, buf);
        assert_eq!(Shared::<u64>::schema(), <u64 as Value>::schema());
        assert!(loaded.heap_bytes(&mut buf) >= size_of::<u64>() + 2 * size_of::<usize>());
    }

    #[tokio::test]
    async fn drain_after_many_reads() {
        let (mut map, _) = maps();
        for i in 0..100 {
            map.put(&i, Bytes::from(i.to_string()));
        }
        let mut read = Vec::new();
        for i in (0..100).cycle().take(400) {
            read.push(map.get(&i).await.unwrap());
        }
        {
            let buf = map.buf.lock();
            assert_eq!(buf.first.len() + buf.more.as_ref().unwrap().len(), 100);
        }
        for (i, value) in read.into_iter().enumerate() {
            assert_eq!(value, &(i % 100).to_string());
        }
        let mut drain = map.drain(..);
        for i in 0..100 {
            assert_eq!(drain.next().await, Some((i, Bytes::from(i.to_string()))));
        }
        assert!(drain.next().await.is_none());
    }

    #[test]
    fn the_end_of_a_prefix_is_behind_all_that_start_with_it() {
        assert_eq!(end_of(b"ab").as_deref(), Some(&b"ac"[..]));
        assert_eq!(end_of(&[1, 0xff, 0xff]).as_deref(), Some(&[2][..]));
        assert_eq!((end_of(b""), end_of(&[0xff])), (None, None));
    }
}
