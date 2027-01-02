//! Windows (`docs/spec/06-windows.md`).
//!
//! Every decision looks only at the record, the time of the task and the state. So it does not matter how much of the
//! work that is due has been done already: whoever needs a window that should be closed closes it first.

use std::marker::PhantomData;
use std::panic::Location;
use std::sync::atomic::{AtomicI64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use anyhow::{Context as _, ensure};
use atomic_refcell::{AtomicRefCell, AtomicRefMut as RefMut};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use futures::future::BoxFuture;
use kafka_client::records::HeadersRef;
use smallvec::SmallVec;

use crate::aggregate::{take_with_len, write_with_len};
use crate::every::{Later, Sending, Start};
use crate::gate::{Gate, time_behind};
use crate::graph::{
    Consumer, Cx, HeldBack, Item, Out, Outputs, Repair, Step, StoreKind, Tee, both, cache_of,
    waiting,
};
use crate::key::split_window;
use crate::output::When;
use crate::processor::end_of;
use crate::row::Accepts;
use crate::store::Cache;
use crate::stream::{Flow, Rest, Stream, add_or_begin};
use crate::table::{to_external, to_topic};
use crate::tick::{Fired, Tick};
use crate::topology::{StoreInfo, Topology};
use crate::world::Bug;
use crate::{
    Aggregate, ExactlyOnceSink, Key, KeySchema, Result, Row, SinkRecord, Store, Timestamp, Topic,
    Value, ValueSchema,
};

/// How long a window accepts records after its end.
const KEEP: Duration = Duration::from_hours(7 * 24);
/// How long `closed` waits after the end of a window.
const CLOSED_AFTER: Duration = Duration::from_mins(1);

/// A key in a window of time. The start belongs to the window, the end does not.
///
/// In Kafka it is the key, followed by the start and the end in milliseconds since 1970, with 8 bytes each. Its partition is
/// that of the key alone.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Windowed<K> {
    key: K,
    start: Timestamp,
    end: Timestamp,
}

impl<K> Windowed<K> {
    pub fn new(key: impl Into<K>, start: impl Into<Timestamp>, end: impl Into<Timestamp>) -> Self {
        Windowed {
            key: key.into(),
            start: start.into(),
            end: end.into(),
        }
    }

    pub fn key(&self) -> &K {
        &self.key
    }

    pub fn into_key(self) -> K {
        self.key
    }

    pub fn start(&self) -> Timestamp {
        self.start
    }

    pub fn end(&self) -> Timestamp {
        self.end
    }
}

impl<K: Key> Key for Windowed<K> {
    /// The start comes first, so that windows are deleted in the order of the store.
    fn write_part(&self, out: &mut BytesMut) {
        self.start.as_millis().write_part(out);
        self.end.as_millis().write_part(out);
        self.key.write_part(out);
    }

    fn read_part(input: &mut &[u8]) -> Result<Self> {
        Ok(Windowed {
            start: Timestamp::from_millis(i64::read_part(input)?),
            end: Timestamp::from_millis(i64::read_part(input)?),
            key: K::read_part(input)?,
        })
    }

    fn write(&self, out: &mut BytesMut) {
        self.key.write(out);
        out.put_i64(self.start.as_millis());
        out.put_i64(self.end.as_millis());
    }

    fn read(bytes: &[u8]) -> Result<Self> {
        let (key, (start, end)) = split_window(bytes)?;
        Ok(Windowed {
            key: K::read(key)?,
            start: Timestamp::from_millis(start),
            end: Timestamp::from_millis(end),
        })
    }

    fn schema() -> KeySchema {
        KeySchema::Windowed(Box::new(K::schema()))
    }

    const TAIL: usize = K::TAIL + 16;
}

/// The columns of the key, `window_start` and `window_end`.
impl<D: Accepts<SystemTime>, K: Row<D>> Row<D> for Windowed<K> {
    const COMPLETE: bool = K::COMPLETE;

    fn columns(to: &mut D) {
        K::columns(to);
        to.column(Some("window_start"));
        to.column(Some("window_end"));
    }

    fn write_columns(&self, to: &mut D) -> Result<()> {
        self.key.write_columns(to)?;
        to.put(&self.start.into())?;
        to.put(&self.end.into())
    }
}

/// Which windows there are. All times are in milliseconds since 1970.
trait Aligned: Send + Sync + 'static {
    /// All windows that contain this time, the earliest one first.
    fn each(&self, time: i64, f: &mut dyn FnMut(i64, i64));

    /// The last window that has ended at this time. Windows end in the order in which they start.
    fn ended(&self, time: i64) -> Option<(i64, i64)>;

    /// False only if no window ends after the first time and up to the second one.
    fn may_end(&self, before: i64, now: i64) -> bool {
        self.ended(before) != self.ended(now)
    }

    /// Saved with the state, which does not fit to other windows.
    fn name(&self) -> String;
}

#[derive(Clone)]
enum Kind {
    Aligned(Arc<dyn Aligned>),
    /// The gap.
    Session(i64),
}

/// The kinds of windows: [`Tumbling`], [`Hopping`], [`Calendar`] and [`Session`].
pub trait Window: sealed::Sealed {
    /// `Session`, or `()` for all others.
    type Merges;
    #[doc(hidden)]
    fn kind(self) -> sealed::Opened;
}

mod sealed {
    pub trait Sealed {}
    impl Sealed for super::Tumbling {}
    impl Sealed for super::Hopping {}
    impl Sealed for super::Calendar {}
    impl Sealed for super::Session {}

    /// A window, or what is wrong with it.
    pub struct Opened(pub(super) crate::Result<super::Kind>);
}
use sealed::Opened;

pub(crate) fn millis(d: Duration, what: &str) -> Result<i64> {
    let ms = i64::try_from(d.as_millis()).unwrap_or(i64::MAX);
    ensure!(
        ms > 0 && ms < i64::MAX / 4 && d.subsec_nanos().is_multiple_of(1_000_000),
        "{what} has to be a positive number of whole milliseconds, not {d:?}"
    );
    Ok(ms)
}

/// One window after the other, such as every minute. They start at multiples of their size since 1970 in UTC.
#[derive(Debug, Clone, Copy)]
pub struct Tumbling {
    size: Duration,
    offset: Duration,
}

impl Tumbling {
    pub const fn new(size: Duration) -> Self {
        Tumbling {
            size,
            offset: Duration::ZERO,
        }
    }

    /// All windows start that much later.
    pub const fn offset(mut self, offset: Duration) -> Self {
        self.offset = offset;
        self
    }
}

impl Window for Tumbling {
    type Merges = ();

    fn kind(self) -> Opened {
        Hopping::new(self.size, self.size)
            .offset(self.offset)
            .kind()
    }
}

/// Windows that overlap: one of this size begins `every` so often. A record is in all of them that contain its time.
#[derive(Debug, Clone, Copy)]
pub struct Hopping {
    size: Duration,
    every: Duration,
    offset: Duration,
}

impl Hopping {
    pub const fn new(size: Duration, every: Duration) -> Self {
        Hopping {
            size,
            every,
            offset: Duration::ZERO,
        }
    }

    /// All windows start that much later.
    pub const fn offset(mut self, offset: Duration) -> Self {
        self.offset = offset;
        self
    }
}

impl Window for Hopping {
    type Merges = ();

    fn kind(self) -> Opened {
        let hops = || {
            let size = millis(self.size, "the size of a window")?;
            let every = millis(self.every, "`every`")?;
            ensure!(
                every <= size,
                "there is time between the windows: they begin every {:?} and are only {:?} long",
                self.every,
                self.size
            );
            let offset = i64::try_from(self.offset.as_millis()).unwrap_or(0) % every;
            let hops = Hops {
                size,
                every,
                offset,
            };
            Ok(Kind::Aligned(Arc::new(hops)))
        };
        Opened(hops())
    }
}

struct Hops {
    size: i64,
    every: i64,
    offset: i64,
}

impl Hops {
    /// The last start that is not after this time.
    fn start(&self, time: i64) -> i64 {
        time.saturating_sub(self.offset).div_euclid(self.every) * self.every + self.offset
    }
}

impl Aligned for Hops {
    #[inline]
    fn each(&self, time: i64, f: &mut dyn FnMut(i64, i64)) {
        // The first one is the one after that which ends at this time or before.
        let mut start = self
            .start(time.saturating_sub(self.size))
            .saturating_add(self.every);
        while start <= time {
            f(start, start.saturating_add(self.size));
            start = start.saturating_add(self.every);
        }
    }

    fn ended(&self, time: i64) -> Option<(i64, i64)> {
        let start = self.start(time.saturating_sub(self.size));
        Some((start, start.saturating_add(self.size)))
    }

    fn name(&self) -> String {
        let Hops {
            size,
            every,
            offset,
        } = self;
        format!("{size} ms every {every} ms from {offset} ms")
    }
}

/// Days, weeks or months of a time zone, from midnight to midnight. A day can have 23 or 25 hours.
#[derive(Debug, Clone)]
pub struct Calendar {
    unit: Unit,
    zone: String,
}

#[derive(Debug, Clone, Copy)]
enum Unit {
    Day,
    Week,
    Month,
}

impl Calendar {
    /// `zone` is a name such as `Europe/Berlin`. The rules of all time zones are part of the program.
    pub fn daily(zone: &str) -> Self {
        Self::new(Unit::Day, zone)
    }

    /// From Monday to Sunday.
    pub fn weekly(zone: &str) -> Self {
        Self::new(Unit::Week, zone)
    }

    pub fn monthly(zone: &str) -> Self {
        Self::new(Unit::Month, zone)
    }

    fn new(unit: Unit, zone: &str) -> Self {
        let zone = zone.to_string();
        Calendar { unit, zone }
    }
}

impl Window for Calendar {
    type Merges = ();

    fn kind(self) -> Opened {
        let zone = jiff::tz::TimeZone::get(&self.zone);
        let zone = zone.with_context(|| format!("time zone {:?}", self.zone));
        Opened(zone.map(|zone| {
            let (unit, name) = (self.unit, self.zone);
            Kind::Aligned(Arc::new(Days { unit, zone, name }))
        }))
    }
}

struct Days {
    unit: Unit,
    zone: jiff::tz::TimeZone,
    name: String,
}

impl Days {
    /// The window with this time. `None` for a time that no calendar has.
    fn at(&self, time: i64) -> Option<(i64, i64)> {
        use jiff::ToSpan;
        let time = jiff::Timestamp::from_millisecond(time).ok()?;
        let day = time.to_zoned_datetime(self.zone.clone()).date();
        let (first, next) = match self.unit {
            Unit::Day => (day, day.checked_add(1.day()).ok()?),
            Unit::Week => {
                let monday = i64::from(day.weekday().to_monday_zero_offset());
                let first = day.checked_sub(monday.days()).ok()?;
                (first, first.checked_add(7.days()).ok()?)
            }
            Unit::Month => (
                day.first_of_month(),
                day.first_of_month().checked_add(1.month()).ok()?,
            ),
        };
        // If there is no midnight on that day, this is the first moment of it.
        let start = |date: jiff::civil::Date| {
            let start = date.to_zoned_datetime(self.zone.clone()).ok()?;
            Some(start.timestamp().as_millisecond())
        };
        Some((start(first)?, start(next)?))
    }
}

impl Aligned for Days {
    fn each(&self, time: i64, f: &mut dyn FnMut(i64, i64)) {
        if let Some((start, end)) = self.at(time) {
            f(start, end);
        }
    }

    fn ended(&self, time: i64) -> Option<(i64, i64)> {
        let (start, _) = self.at(time)?;
        self.at(start - 1)
    }

    fn may_end(&self, before: i64, now: i64) -> bool {
        // The calendar takes some time to ask. No zone has ever been off by less than half a minute since 1970.
        const STEP: i64 = 30_000;
        before.div_euclid(STEP) != now.div_euclid(STEP) && self.ended(before) != self.ended(now)
    }

    fn name(&self) -> String {
        format!("{:?} in {}", self.unit, self.name)
    }
}

/// A window for each burst of activity of a key. It ends when nothing has happened for `gap`: that much after its last
/// record. So it has no size of its own, and a late record can connect two of them.
#[derive(Debug, Clone, Copy)]
pub struct Session {
    gap: Duration,
}

impl Session {
    pub const fn new(gap: Duration) -> Self {
        Session { gap }
    }
}

impl Window for Session {
    type Merges = Session;

    fn kind(self) -> Opened {
        Opened(millis(self.gap, "the gap of a session").map(Kind::Session))
    }
}

/// A stream that is about to be aggregated by windows, made by [`Stream::window`].
#[must_use = "windows do nothing until they are aggregated, with `count` or others"]
pub struct WindowedStream<'t, K, V, M> {
    stream: Stream<'t, K, V>,
    kind: Option<Kind>,
    keep: Duration,
    at: &'static Location<'static>,
    merges: PhantomData<M>,
}

type Add<V, A> = Box<dyn Fn(&mut Option<A>, V) -> Result<()> + Send + Sync>;
type Merge<A> = Box<dyn Fn(&mut A, A) -> Result<()> + Send + Sync>;
type Show<A, O> = Box<dyn Fn(&A, &mut dyn FnMut(&O)) + Send + Sync>;
type Own<A, O> = Box<dyn Fn(&A, &Tee<O>) -> O + Send + Sync>;

/// The functions of an aggregation.
struct Steps<V, A, O> {
    add: Add<V, A>,
    /// Only for sessions.
    merge: Merge<A>,
    show: Show<A, O>,
    /// The result, for a step that takes it over.
    own: Own<A, O>,
}

impl<V, A: Send + 'static> Steps<V, A, A> {
    /// The state is the result.
    fn plain(
        add: impl Fn(&mut Option<A>, V) -> Result<()> + Send + Sync + 'static,
        merge: impl Fn(&mut A, A) -> Result<()> + Send + Sync + 'static,
    ) -> Self {
        Steps {
            add: Box::new(add),
            merge: Box::new(merge),
            show: Box::new(|state, f| f(state)),
            own: Box::new(|state, tee| tee.copy(state)),
        }
    }
}

impl<'t, K: Key, V: Clone + Send + 'static, M: 'static> WindowedStream<'t, K, V, M> {
    pub(crate) fn new(
        stream: Stream<'t, K, V>,
        window: impl Window<Merges = M>,
        at: &'static Location<'static>,
    ) -> Self {
        let kind = window.kind().0;
        let kind = kind.map_err(|e| stream.problem(format!("window at {at}: {e:#}")));
        WindowedStream {
            stream,
            kind: kind.ok(),
            keep: KEEP,
            at,
            merges: PhantomData,
        }
    }

    /// How long a window accepts records after its end, 7 days by default. Its state is kept that long. What comes later
    /// is dropped and counted, see [`StatsSnapshot::late`](crate::StatsSnapshot::late).
    pub fn keep(mut self, keep: Duration) -> Self {
        self.keep = keep;
        self
    }

    /// Counts the records of each key in each window.
    #[track_caller]
    pub fn count(self, store: impl Into<Store<Windowed<K>, u64>>) -> WindowTable<'t, K, u64> {
        let steps = Steps::plain(
            |n: &mut Option<u64>, _| {
                *n.get_or_insert_default() += 1;
                Ok(())
            },
            |n, later| {
                *n += later;
                Ok(())
            },
        );
        self.run(store.into(), steps, Location::caller())
    }

    /// Combines all values of a key in a window into one.
    #[track_caller]
    pub fn reduce(
        self,
        store: impl Into<Store<Windowed<K>, V>>,
        combine: impl Fn(V, V) -> V + Send + Sync + 'static,
    ) -> WindowTable<'t, K, V>
    where
        V: Value,
    {
        let combine = Arc::new(combine);
        let merge = combine.clone();
        let steps = Steps::plain(
            move |state: &mut Option<V>, value| {
                *state = Some(match state.take() {
                    None => value,
                    Some(old) => combine(old, value),
                });
                Ok(())
            },
            move |state: &mut V, later| {
                *state = merge(state.clone(), later);
                Ok(())
            },
        );
        self.run(store.into(), steps, Location::caller())
    }

    /// Uses an [`Aggregate`], such as those in [`kafstream::aggregate`](crate::aggregate).
    #[track_caller]
    pub fn aggregate_with<G: Aggregate<V>>(
        self,
        store: impl Into<Store<Windowed<K>, G::State>>,
        aggregate: G,
    ) -> WindowTable<'t, K, G::Out> {
        let g = Arc::new(aggregate);
        let (add, merge, show, own) = (g.clone(), g.clone(), g.clone(), g);
        let steps = Steps {
            add: Box::new(move |state: &mut Option<G::State>, value| {
                add_or_begin(state, |state| add.add(state, value))
            }),
            merge: Box::new(move |state, later| merge.merge(state, later)),
            show: Box::new(move |state, f| f(&show.result(state))),
            own: Box::new(move |state, _| own.result(state)),
        };
        self.run(store.into(), steps, Location::caller())
    }

    fn run<A: Value, O: Send + 'static>(
        self,
        store: Store<Windowed<K>, A>,
        steps: Steps<V, A, O>,
        at: &'static Location<'static>,
    ) -> WindowTable<'t, K, O> {
        let (topology, flow) = self.stream.parts();
        let keep = millis(self.keep, "`keep`").unwrap_or_else(|e| {
            topology.problem(format!("window at {}: {e:#}", self.at));
            1
        });
        let after = millis(CLOSED_AFTER, "").expect("a minute").min(keep);
        let new_place = || (topology.tee_without_clone(), flow.with_other_keys(topology));
        let ((changes, changed), (closed, closing)) = (new_place(), new_place());
        let after = Arc::new(AtomicI64::new(after));
        let gate = Arc::new(Gate {
            id: topology.new_gate(),
            wait: after.clone(),
            coarse: match &self.kind {
                Some(Kind::Session(gap)) => Some(*gap.min(&keep)),
                _ => None,
            },
            before: flow.gates.clone(),
        });
        let closing = closing.behind(&gate);
        let mut table = WindowTable {
            topology,
            outputs: topology.outputs(),
            flow: flow.clone(),
            changes,
            changed,
            closed,
            closing,
            keep,
            after,
            later: None,
            find: None,
            chosen: Mutex::default(),
            at: self.at,
            key: PhantomData,
        };
        let Some(kind) = self.kind else {
            self.stream.ignore();
            return table;
        };
        let name = store.name();
        // For the partition: what is closed, and more.
        let info = StoreInfo::new(
            format!("{name}{NOTES}"),
            KeySchema::Struct(vec![KeySchema::Bytes]),
            ValueSchema::Bytes,
        );
        let notes = topology.add_store::<Vec<u8>, ()>(info, SHARED, &flow, at);
        let run = Run {
            steps,
            notes,
            store: 0,
            keep,
            gate,
            outputs: table.outputs.clone(),
            later: topology.later(),
            changes: table.changes.clone(),
            changes_scope: table.changed.scopes[0],
            closed: table.closed.clone(),
            closed_scope: table.closing.scopes[0],
            name: name.to_string(),
            key: PhantomData::<fn() -> K>,
        };
        let order = topology.tick_order();
        let (consumer, tick) = match kind {
            Kind::Aligned(windows) => {
                let (consumer, tick, later, find) = run.aligned(topology, &flow, windows, at);
                (table.later, table.find) = (Some(later), Some(find));
                (consumer, tick)
            }
            Kind::Session(gap) => {
                let (consumer, tick, find) = run.sessions(topology, &flow, gap, at);
                table.find = Some(find);
                (consumer, tick)
            }
        };
        topology.tick(order, flow.source(), tick);
        self.stream.attach(consumer);
        table
    }
}

impl<'t, K: Key, V: Clone + Send + 'static> WindowedStream<'t, K, V, ()> {
    /// Keeps one value of type `A` per key and window, and updates it with each record. It starts as `A::default()`.
    #[track_caller]
    pub fn aggregate<A: Value + Default>(
        self,
        store: impl Into<Store<Windowed<K>, A>>,
        update: impl Fn(&mut A, V) + Send + Sync + 'static,
    ) -> WindowTable<'t, K, A> {
        let steps = Steps::plain(
            move |state: &mut Option<A>, value| {
                update(state.get_or_insert_default(), value);
                Ok(())
            },
            |_, _| unreachable!("only sessions are merged"),
        );
        self.run(store.into(), steps, Location::caller())
    }
}

impl<'t, K: Key, V: Clone + Send + 'static> WindowedStream<'t, K, V, Session> {
    /// Keeps one value of type `A` per key and session. If a record connects two sessions, `merge` joins the state of
    /// the first one with that of the later one.
    #[track_caller]
    pub fn aggregate<A: Value + Default>(
        self,
        store: impl Into<Store<Windowed<K>, A>>,
        update: impl Fn(&mut A, V) + Send + Sync + 'static,
        merge: impl Fn(&mut A, A) + Send + Sync + 'static,
    ) -> WindowTable<'t, K, A> {
        let steps = Steps::plain(
            move |state: &mut Option<A>, value| {
                update(state.get_or_insert_default(), value);
                Ok(())
            },
            move |state, later| {
                merge(state, later);
                Ok(())
            },
        );
        self.run(store.into(), steps, Location::caller())
    }
}

/// Writes to an output once in so many milliseconds. The name is that of the output.
/// Writes the current value of a window to a sink. The key is that of the topic.
type Find<O> = Arc<
    dyn for<'x, 'c> Fn(&'x mut Cx<'c>, &'x [u8], &'x Out<O>) -> BoxFuture<'x, Result<()>>
        + Send
        + Sync,
>;
type SendLater<O> = Arc<dyn Fn(&Topology, i64, Out<O>, &str, &'static Location<'static>)>;

/// One value for each key and window.
///
/// - [`to`](Self::to) and [`to_sink`](Self::to_sink) always have the newest value, also after late records.
/// - [`changes`](Self::changes) has each change.
/// - [`closed`](Self::closed) has one value for each window, when it is over.
pub struct WindowTable<'t, K, O> {
    topology: &'t Topology,
    flow: Flow,
    outputs: Arc<Outputs<O>>,
    changes: Arc<Tee<O>>,
    changed: Flow,
    closed: Arc<Tee<O>>,
    closing: Flow,
    keep: i64,
    after: Arc<AtomicI64>,
    /// How to write something less often than with each checkpoint. Not for sessions.
    later: Option<SendLater<O>>,
    find: Option<Find<O>>,
    /// By whom `after` was set.
    chosen: Mutex<Option<(i64, &'static Location<'static>)>>,
    at: &'static Location<'static>,
    key: PhantomData<fn() -> K>,
}

impl<'t, K: Key, O: Send + 'static> WindowTable<'t, K, O> {
    /// Writes the current value of each window that changed to a topic, once per second or once per checkpoint, whichever
    /// is more often. Sessions are only written with the checkpoint. Windows that are deleted
    /// from the state stay there.
    ///
    /// A session that grows is another window than before. The one before is deleted from the topic.
    #[track_caller]
    pub fn to(&self, topic: Topic<Windowed<K>, O>) -> Sending<'t>
    where
        O: Value,
    {
        let sink = self
            .topology
            .sink::<Windowed<K>, O, ()>(topic.name(), &self.flow);
        if self.later.is_none() {
            // It gets another key with each record, so there would be a lot to delete again (O-47).
            self.topology.sink_waits(sink);
        }
        if let Some(find) = self.find.clone() {
            let out = Arc::new(to_topic(sink));
            let repair: Repair = Arc::new(move |cx, key| {
                let (find, out) = (find.clone(), out.clone());
                Box::pin(async move { find(cx, key, &out).await })
            });
            let scope = self.flow.scopes[0];
            self.topology.repair(sink, scope, repair);
        }
        let name = format!("{}.topic", topic.name());
        self.sending(name, to_topic(sink), Location::caller())
    }

    /// Writes only the newest value of each window in each batch, after Kafka commits.
    #[track_caller]
    pub fn to_sink(
        &self,
        name: &str,
        sink: impl ExactlyOnceSink<Item = SinkRecord<Windowed<K>, O>>,
    ) -> Sending<'t>
    where
        O: Value,
    {
        let at = Location::caller();
        let sink = self
            .topology
            .external_sink(self.flow.source(), name, true, sink, at);
        self.sending(format!("{name}.sink"), to_external(sink), at)
    }

    pub(crate) fn parts(&self) -> (&'t Topology, &Flow, Arc<Outputs<O>>) {
        (self.topology, &self.flow, self.outputs.clone())
    }

    fn sending(&self, name: String, out: Out<O>, at: &'static Location<'static>) -> Sending<'t> {
        let topic = out.sink;
        let i = self.outputs.add(out);
        let outputs = self.outputs.clone();
        let later = self.later.clone().map(|later| {
            let start = move |topology: &Topology, every| {
                if let Some(out) = outputs.take(i) {
                    later(topology, every, out, &name, at);
                }
            };
            Box::new(start) as Start
        });
        Sending::new(self.topology, topic, later, at)
    }

    /// The new value of a window after each change.
    ///
    /// These values **replace each other**. Do not add them up: if an hour changes from 10 to 11, a sum over hours
    /// would count both. The values of [`closed`](Self::closed) can be added up.
    #[track_caller]
    pub fn changes(&self) -> Stream<'t, Windowed<K>, O>
    where
        O: Clone,
    {
        self.changes.clone_with(O::clone);
        let changes = self.changes.clone();
        Stream::<Windowed<K>, O>::new(self.topology, self.changed.clone(), move |next| {
            changes.add(next)
        })
    }

    /// One value for each window, one minute after its end. For what cannot be taken back, such as an invoice.
    ///
    /// The time that counts is that of the task, which follows the records. There is never a second value for a window.
    /// Records that come later still correct the state and [`to`](Self::to), and are counted, see
    /// [`StatsSnapshot::corrections`](crate::StatsSnapshot::corrections).
    #[track_caller]
    pub fn closed(&self) -> Stream<'t, Windowed<K>, O>
    where
        O: Clone,
    {
        self.closing(self.keep.min(CLOSED_AFTER.as_millis() as i64))
    }

    /// Like [`closed`](Self::closed), with another time to wait for late records. It can be at most as long as `keep`.
    #[track_caller]
    pub fn closed_after(&self, wait: Duration) -> Stream<'t, Windowed<K>, O>
    where
        O: Clone,
    {
        let ms = i64::try_from(wait.as_millis()).unwrap_or(i64::MAX);
        if ms > self.keep {
            let at = Location::caller();
            self.topology.problem(format!(
                "closed_after at {at}: the windows of {} are deleted before that. Use `.keep(..)`",
                self.at
            ));
        }
        self.closing(ms.min(self.keep))
    }

    #[track_caller]
    fn closing(&self, after: i64) -> Stream<'t, Windowed<K>, O>
    where
        O: Clone,
    {
        let at = Location::caller();
        let mut chosen = self.chosen.lock().expect("no panics here");
        if let Some((other, by)) = *chosen
            && other != after
        {
            self.topology.problem(format!(
                "the windows of {} are closed at two different times: {by} and {at}",
                self.at
            ));
        }
        *chosen = Some((after, at));
        self.after.store(after, Relaxed);
        self.closed.clone_with(O::clone);
        let closed = self.closed.clone();
        Stream::<Windowed<K>, O>::new(self.topology, self.closing.clone(), move |next| {
            closed.add(next)
        })
    }
}

pub(crate) const SHARED: StoreKind = StoreKind::Map { keyed: false };

// What is in the store next to that of the windows, by the first byte of the key.
/// Which windows they are.
pub(crate) const KIND: &[u8] = b"k";
/// How many records came too late, and how many after `closed`.
pub(crate) const LATE: &[u8] = b"l";
const CORRECTIONS: &[u8] = b"c";
/// Both of them, for tools.
pub const COUNTERS: [&[u8]; 2] = [LATE, CORRECTIONS];
/// What comes after the name of the store in the name of that.
pub const NOTES: &str = ".notes";
/// Everything before this key is closed.
const CLOSED: &[u8] = b"p";
/// Followed by the key of a window that is closed, although others before it are not.
const EARLY: u8 = b'e';
/// Followed by a time and a key: when to look at the sessions of the key again.
const CHECK: u8 = b's';
/// Those that ended up to this time are not in the state any more, if one has been deleted at all.
const FORGOTTEN: &[u8] = b"f";

/// Everything that the functions of a table with windows need.
struct Run<K, V, A, O> {
    steps: Steps<V, A, O>,
    store: usize,
    notes: usize,
    keep: i64,
    /// Before what is behind `closed`.
    gate: Arc<Gate>,
    outputs: Arc<Outputs<O>>,
    /// Those that are not written with each checkpoint.
    later: Arc<Later<O>>,
    changes: Arc<Tee<O>>,
    changes_scope: usize,
    closed: Arc<Tee<O>>,
    closed_scope: usize,
    name: String,
    key: PhantomData<fn() -> K>,
}

/// Key, start and end, as in Kafka.
fn topic_key(key: &[u8], (start, end): (i64, i64)) -> SmallVec<[u8; 48]> {
    let mut out = SmallVec::from_slice(key);
    out.extend_from_slice(&start.to_be_bytes());
    out.extend_from_slice(&end.to_be_bytes());
    out
}

pub(crate) async fn add_to_counter(cx: &mut Cx<'_>, notes: usize, counter: &[u8]) {
    let slot = cx.slot(notes, counter).await;
    let mut notes = cx.whole::<Vec<u8>>(notes);
    let n = notes.get_mut(slot);
    let old = n.as_deref().and_then(|b| b.try_into().ok());
    let new = old.map_or(0, u64::from_be_bytes) + 1;
    *n = Some(new.to_be_bytes().to_vec());
}

/// State of another kind would be wrong without anybody noticing. `what` comes before the old kind in the error.
pub(crate) async fn check_kind(
    cx: &mut Cx<'_>,
    notes: usize,
    name: &str,
    what: &str,
    kind: &str,
) -> Result<()> {
    let old = cx.read::<Vec<u8>>(notes, KIND).await.map(|k| k.clone());
    match old {
        None => cx.whole(notes).put(KIND, Some(kind.as_bytes().to_vec())),
        Some(old) => ensure!(
            old == kind.as_bytes(),
            "the store {name:?} has {what}{}, and now {kind}. Give it a new name to start with an empty one",
            String::from_utf8_lossy(&old)
        ),
    }
    Ok(())
}

pub(crate) fn note(tag: u8, rest: &[u8]) -> Vec<u8> {
    [&[tag], rest].concat()
}

struct InWindows<K, V, A, O> {
    run: Arc<Run<K, V, A, O>>,
    windows: Arc<dyn Aligned>,
}

impl<K: Key, V: Clone + Send + 'static, A: Value, O: Send + 'static> Step<V>
    for InWindows<K, V, A, O>
{
    fn can_run_at_once(&self) -> bool {
        // Finish a change before marking the next window closed. Otherwise a skipped error
        // can discard the queued close, but not its EARLY marker (W-7).
        !(self.run.changes.is_used() && self.run.closed.is_used())
    }

    async fn run(&self, cx: &mut Cx<'_>, item: Item<'_, V>) -> Result<()> {
        self.run.add_to_windows(cx, &*self.windows, item).await
    }
}

struct InSessions<K, V, A, O> {
    run: Arc<Run<K, V, A, O>>,
    gap: i64,
}

impl<K: Key, V: Clone + Send + 'static, A: Value, O: Send + 'static> Step<V>
    for InSessions<K, V, A, O>
{
    async fn run(&self, cx: &mut Cx<'_>, item: Item<'_, V>) -> Result<()> {
        self.run.add_to_sessions(cx, self.gap, item).await
    }
}

impl<K: Key, V: Clone + Send + 'static, A: Value, O: Send + 'static> Run<K, V, A, O> {
    fn after(&self) -> i64 {
        self.gate.wait()
    }

    fn time(&self, cx: &Cx<'_>) -> i64 {
        cx.time_behind(&self.gate.before)
    }

    fn notes<'a>(&self, cx: &'a Cx<'_>) -> RefMut<'a, Cache<Vec<u8>>> {
        cx.whole(self.notes)
    }

    async fn late(&self, cx: &mut Cx<'_>) {
        add_to_counter(cx, self.notes, LATE).await;
        cx.late(&self.name);
    }

    async fn corrects(&self, cx: &mut Cx<'_>) {
        add_to_counter(cx, self.notes, CORRECTIONS).await;
        cx.corrects();
    }

    /// Right before something is deleted because of its age. The results stay in the outputs.
    async fn forget(&self, cx: &mut Cx<'_>, now: i64) {
        let upto = now.saturating_sub(self.keep);
        if self.outputs.is_used() && self.forgotten(cx).await.is_none_or(|before| before < upto) {
            let upto = upto.to_be_bytes().to_vec();
            self.notes(cx).put(FORGOTTEN, Some(upto));
        }
    }

    async fn forgotten(&self, cx: &mut Cx<'_>) -> Option<i64> {
        let note = cx.read::<Vec<u8>>(self.notes, FORGOTTEN).await?;
        note[..].try_into().ok().map(i64::from_be_bytes)
    }

    async fn check_kind(&self, cx: &mut Cx<'_>, kind: &str) -> Result<()> {
        check_kind(
            cx,
            self.notes,
            &self.name,
            "windows of another kind: ",
            kind,
        )
        .await
    }

    /// To the steps behind `changes`.
    async fn send_change(
        &self,
        cx: &mut Cx<'_>,
        rest: &Rest<'_>,
        window: (i64, i64),
        value: O,
    ) -> Result<()> {
        let key = topic_key(rest.key.unwrap_or_default(), window);
        let item = Item {
            key: Some(&key),
            value,
            raw: None,
            timestamp: rest.timestamp,
            headers: HeadersRef::default(),
        };
        let push = |cx: &mut Cx<'_>| self.changes.push(cx, item);
        let sent = cx.with_key(self.changes_scope, Some(&key), push).await;
        both(sent, cx.settle().await)
    }

    /// To the steps behind `closed`. `key` is as in Kafka.
    /// Those that follow have at least the time `behind`.
    async fn send_closed(
        &self,
        cx: &mut Cx<'_>,
        key: &[u8],
        window: (i64, i64),
        behind: i64,
        value: O,
    ) -> Result<()> {
        let key = topic_key(key, window);
        let item = Item {
            key: Some(&key),
            value,
            raw: None,
            timestamp: window.1 - 1,
            headers: HeadersRef::default(),
        };
        let before = cx.hold_back(behind);
        let push = |cx: &mut Cx<'_>| self.closed.push(cx, item);
        let sent = cx.with_key(self.closed_scope, Some(&key), push).await;
        cx.release(before);
        both(sent, cx.settle().await)
            .map_err(|e| e.context(HeldBack(format!("a window of {} was closed", self.name))))
    }

    fn aligned(
        mut self,
        topology: &Topology,
        flow: &Flow,
        windows: Arc<dyn Aligned>,
        at: &'static Location<'static>,
    ) -> (Consumer<V>, Tick, SendLater<O>, Find<O>) {
        let schema = KeySchema::Struct(vec![Windowed::<K>::schema()]);
        let info = StoreInfo::new(&*self.name, schema, A::schema());
        self.store = topology.add_store::<A, ()>(info, SHARED, flow, at);
        let run = Arc::new(self);
        let of = run.clone();
        topology.flush(
            run.store,
            Arc::new(move |parts, store, out, when, at| {
                let Some(outputs) = of.outputs.of(parts, out, when) else {
                    return;
                };
                for (key, value) in cache_of::<A, ()>(store).borrow().changed(when) {
                    // Deleting it from the state does not take back the result.
                    let Some(value) = value else { continue };
                    let key = Windowed::<K>::read_part(&mut &key[..]).expect("written by us");
                    let mut bytes = BytesMut::new();
                    key.write(&mut bytes);
                    (of.steps.show)(value, &mut |v| {
                        outputs.send(parts, out, &bytes, Some(v), at)
                    });
                }
            }),
        );
        let (step, due, tick) = (run.clone(), run.clone(), run.clone());
        let (ends, closes) = (windows.clone(), windows.clone());
        let consumer = waiting(InWindows { run: step, windows });
        let tick = Tick {
            due: Arc::new(move |gates, _, now| {
                let Some(before) = gates.seen[due.gate.id] else {
                    return true;
                };
                let now = time_behind(now, &due.gate.before, gates);
                let ends = |d: i64| ends.may_end(before.saturating_sub(d), now.saturating_sub(d));
                before < now && (ends(due.after()) || ends(due.keep))
            }),
            on_write: None,
            id: None,
            gate: Some(run.gate.clone()),
            name: format!("the windows of {}", run.name),
            scope: 0,
            call: Arc::new(move |cx, _, _| {
                let (run, windows) = (tick.clone(), closes.clone());
                Box::pin(async move { run.close_windows(cx, &*windows).await })
            }),
        };
        let flow = flow.clone();
        let finder = run.clone();
        let find: Find<O> = Arc::new(move |cx, key, out| {
            let run = finder.clone();
            Box::pin(async move { run.find(cx, key, out).await })
        });
        let later = Arc::new(move |topology: &Topology, every, out, name: &str, at| {
            let to = run.later.add(topology, name, &flow, out, at);
            let (run, out) = (run.clone(), to.out.clone());
            let send: Repair = Arc::new(move |cx, entry| {
                let (run, out) = (run.clone(), out.clone());
                Box::pin(async move {
                    // It has to be in memory.
                    cx.load(run.store, [entry]).await;
                    run.send_later(cx, entry, &out)
                })
            });
            to.tick(topology, &flow, every, send);
        });
        (consumer, tick, later, find)
    }

    async fn add_to_windows(
        &self,
        cx: &mut Cx<'_>,
        windows: &dyn Aligned,
        item: Item<'_, V>,
    ) -> Result<()> {
        let (value, rest) = item.split();
        rest.require_key()?;
        rest.require_time()?;
        let now = self.time(cx);
        let mut open: SmallVec<[(i64, i64); 4]> = SmallVec::new();
        windows.each(rest.timestamp, &mut |start, end| {
            if end.saturating_add(self.keep) > now {
                open.push((start, end));
            }
        });
        let Some(last) = open.len().checked_sub(1) else {
            self.late(cx).await;
            return Ok(());
        };
        let key = cx.state_key::<K>(rest.key.unwrap_or_default())?;
        let (mut value, mut corrects) = (Some(value), false);
        let entry = |window: &(i64, i64)| {
            let mut entry = BytesMut::new();
            window.0.write_part(&mut entry);
            window.1.write_part(&mut entry);
            key.write_part(&mut entry);
            entry
        };
        // All at once.
        let entries: SmallVec<[_; 4]> = open.iter().map(entry).collect();
        cx.load(self.store, entries.iter().map(|e| &e[..])).await;
        let mut done = Ok(());
        for (i, window) in open.into_iter().enumerate() {
            let entry = entry(&window);
            if window.1.saturating_add(self.after()) <= now && self.closed.is_used() {
                corrects = true;
                self.close_early(cx, &entry, &rest, window).await?;
            }
            let value = match i == last {
                true => value.take(),
                false => value.clone(),
            };
            let slot = cx.slot(self.store, &entry).await;
            let mut store = cx.whole::<A>(self.store);
            let state = store.get_mut(slot);
            (self.steps.add)(state, value.expect("only taken for the last one"))?;
            let change = (state.as_ref())
                .filter(|_| self.changes.is_used())
                .map(|state| (self.steps.own)(state, &self.changes));
            drop(store);
            // After an error the other windows still get the record, but nobody hears of it.
            if let Some(value) = change.filter(|_| done.is_ok()) {
                done = self.send_change(cx, &rest, window, value).await;
                if done.as_ref().is_err_and(|e| e.is::<HeldBack>()) {
                    return done;
                }
            }
            self.later.note(cx, &entry);
        }
        if corrects {
            self.corrects(cx).await;
        }
        done
    }

    /// The same for a key of the topic, if its last record was taken back at some time. A window that is not there was
    /// never committed, or it was old. Then whoever had it before has repaired it already, and nobody has changed it since.
    async fn find(&self, cx: &mut Cx<'_>, key: &[u8], out: &Out<O>) -> Result<()> {
        let mut entry = BytesMut::new();
        let window = Windowed::<K>::read(key)?;
        window.write_part(&mut entry);
        let is_there = cx.read::<A>(self.store, &entry).await.is_some();
        let forgotten = self.forgotten(cx).await;
        if !is_there && forgotten.is_some_and(|upto| window.end.as_millis() <= upto) {
            return Ok(());
        }
        let now = cx.time();
        cx.send_found(out, key, now, |cx, send| {
            match cx.find::<A>(self.store, &entry) {
                Some(state) => (self.steps.show)(&state, &mut |value| send(Some(value))),
                None => send(None),
            }
        });
        Ok(())
    }

    /// The same for a key of the topic.
    async fn find_session(&self, cx: &mut Cx<'_>, topic_key: &[u8], out: &Out<O>) -> Result<()> {
        let (key, mut window) = topic_key
            .split_at_checked(topic_key.len().saturating_sub(16))
            .context("no session")?;
        let window = get_window(&mut window)?;
        let forgotten = self.forgotten(cx).await;
        cx.with_key(0, Some(key), |cx| {
            let now = cx.time();
            cx.send_found(out, topic_key, now, |cx, send| {
                let all = cx.peek::<Sessions<A>, ()>(self.store);
                let shown = |s: &&One<A>| s.shown == Some(window);
                match all.as_ref().and_then(|all| all.list.iter().find(shown)) {
                    Some(s) => (self.steps.show)(&s.state, &mut |value| send(Some(value))),
                    None if forgotten.is_some_and(|upto| window.1 <= upto) => {}
                    None => send(None),
                }
            });
            Ok(())
        })
        .await
    }

    /// Writes the current value of a window. If it is deleted, that has happened before.
    fn send_later(&self, cx: &mut Cx<'_>, entry: &[u8], out: &Out<O>) -> Result<()> {
        let mut key = BytesMut::new();
        Windowed::<K>::read_part(&mut &entry[..])?.write(&mut key);
        let now = cx.time();
        cx.send_found(out, &key, now, |cx, send| {
            if let Some(state) = cx.find::<A>(self.store, entry) {
                (self.steps.show)(&state, &mut |value| send(Some(value)));
            }
        });
        Ok(())
    }

    /// A late record is about to change a window whose time is up. If the tick has not come to it yet, its result is
    /// sent now, as it is without the record. So it makes no difference how far the tick is.
    async fn close_early(
        &self,
        cx: &mut Cx<'_>,
        entry: &[u8],
        rest: &Rest<'_>,
        window: (i64, i64),
    ) -> Result<()> {
        if cx.has(Bug::CloseLate) {
            return Ok(());
        }
        let early = note(EARLY, entry);
        cx.load(self.notes, [CLOSED, &early]).await;
        let done = {
            let closed = cx.find::<Vec<u8>>(self.notes, CLOSED);
            closed.is_some_and(|upto| entry < &upto[..])
                || cx.find::<Vec<u8>>(self.notes, &early).is_some()
        };
        if done {
            return Ok(());
        }
        self.notes(cx).put(&early, Some(Vec::new()));
        // If there is none, the window had no records in time, and has no result.
        let state = cx.read::<A>(self.store, entry).await;
        let value = state.map(|state| (self.steps.own)(&state, &self.closed));
        match value {
            Some(value) => {
                let key = rest.key.unwrap_or_default();
                self.send_closed(cx, key, window, window.1 - 1, value).await
            }
            None => Ok(()),
        }
    }

    async fn close_windows(&self, cx: &mut Cx<'_>, windows: &dyn Aligned) -> Result<Fired> {
        self.check_kind(cx, &windows.name()).await?;
        let (now, n) = (self.time(cx), cx.round);
        let (mut sent, mut again, mut open) = (false, false, None);
        // The first key behind all windows that have ended at this time.
        let behind = |time: i64| {
            let (start, end) = windows.ended(time)?;
            let mut entry = BytesMut::new();
            start.write_part(&mut entry);
            end.write_part(&mut entry);
            end_of(&entry)
        };
        let closed = cx.read::<Vec<u8>>(self.notes, CLOSED).await;
        let closed = closed.map(|c| c.clone());
        let mut closed = Bytes::from(closed.unwrap_or_default());
        if let Some(upto) = behind(now.saturating_sub(self.after()))
            && closed < upto
        {
            let mut next = upto.clone();
            if self.closed.is_used() {
                let entries = cx.first_keys::<A>(self.store, &closed, &upto, n).await;
                if entries.len() == n {
                    let last = entries.last().expect("a round has at least one");
                    let end = Windowed::<K>::read_part(&mut &last[..])?.end;
                    next = [last, &[0][..]].concat().into();
                    (again, open) = (true, Some(end.as_millis() - 1));
                }
                // Loads those that there are, which are only a few.
                let (from, to) = (note(EARLY, &closed), note(EARLY, &next));
                let early = cx
                    .first_keys::<Vec<u8>>(self.notes, &from, &to, usize::MAX)
                    .await;
                for entry in &entries {
                    sent |= self.close(cx, entry, &early).await?;
                }
            }
            self.notes(cx).put(CLOSED, Some(next.to_vec()));
            closed = next;
        }
        if let Some(upto) = behind(now.saturating_sub(self.keep)) {
            // Not before its result is sent.
            let upto = upto.min(closed);
            self.later.load(cx, &upto).await;
            let entries = cx.first_keys::<A>(self.store, &[], &upto, n).await;
            again |= entries.len() == n;
            if !entries.is_empty() {
                self.forget(cx, now).await;
            }
            for entry in entries {
                self.delete(cx, &entry, now).await?;
            }
        }
        Ok(Fired { sent, again, open })
    }

    /// Sends the result of a window, unless a late record has done that.
    async fn close(&self, cx: &mut Cx<'_>, entry: &[u8], early: &[Bytes]) -> Result<bool> {
        if let Ok(i) = early.binary_search_by(|e| e[1..].cmp(entry)) {
            self.notes(cx).put(&early[i], None);
            return Ok(false);
        }
        let state = cx.read::<A>(self.store, entry).await;
        let value = state.map(|state| (self.steps.own)(&state, &self.closed));
        let Some(value) = value else {
            return Ok(false);
        };
        let Windowed { key, start, end } = Windowed::<K>::read_part(&mut &entry[..])?;
        let mut bytes = BytesMut::new();
        key.write(&mut bytes);
        let window = (start.as_millis(), end.as_millis());
        self.send_closed(cx, &bytes, window, window.1 - 1, value)
            .await?;
        Ok(true)
    }

    async fn delete(&self, cx: &mut Cx<'_>, entry: &[u8], now: i64) -> Result<()> {
        for out in self.later.take(cx, entry).await {
            self.send_later(cx, entry, &out)?;
        }
        let slot = cx.slot(self.store, entry).await;
        let mut store = cx.whole::<A>(self.store);
        let is_dirty = store.is_dirty(slot);
        let state = store.get_mut(slot).take();
        drop(store);
        // Its last change has not been written yet.
        if let Some(state) = state
            && is_dirty
            && !cx.has(Bug::DeleteEarly)
            && self.outputs.is_used()
        {
            let mut bytes = BytesMut::new();
            Windowed::<K>::read_part(&mut &entry[..])?.write(&mut bytes);
            (self.steps.show)(&state, &mut |value| {
                cx.send_output(&self.outputs, &bytes, Some(value), now);
            });
        }
        Ok(())
    }
}

/// The sessions of a key, in the order in which they start. They are one entry, because they get other bounds with
/// each record, and because a record has to find those near to it.
struct Sessions<A> {
    /// There is a note to look at them again at this time.
    check: Option<i64>,
    list: Vec<One<A>>,
    /// Results that have to be deleted from the outputs, because those sessions are parts of others now.
    gone: Vec<(i64, i64)>,
}

struct One<A> {
    start: i64,
    /// The gap is part of it.
    end: i64,
    /// Its result was sent, or would have been if somebody had asked for it.
    sent: bool,
    /// It changed since it was last written to the outputs.
    fresh: bool,
    /// Its bounds at that time.
    shown: Option<(i64, i64)>,
    state: A,
}

impl<A> Default for Sessions<A> {
    fn default() -> Self {
        Sessions {
            check: None,
            list: Vec::new(),
            gone: Vec::new(),
        }
    }
}

impl<A> One<A> {
    fn window(&self) -> (i64, i64) {
        (self.start, self.end)
    }
}

fn put_window(out: &mut BytesMut, (start, end): (i64, i64)) {
    out.put_i64(start);
    out.put_i64(end);
}

fn get_window(bytes: &mut &[u8]) -> Result<(i64, i64)> {
    Ok((bytes.try_get_i64()?, bytes.try_get_i64()?))
}

const SENT: u8 = 1;
const FRESH: u8 = 2;
const SHOWN: u8 = 4;

/// Only the state is not read.
fn read_sessions<'a, A>(
    bytes: &mut &'a [u8],
    read: impl Fn(&'a [u8]) -> Result<A>,
) -> Result<Sessions<A>> {
    let mut all = Sessions {
        check: Some(bytes.try_get_i64()?).filter(|t| *t != i64::MIN),
        ..Default::default()
    };
    for _ in 0..bytes.try_get_u32()? {
        all.gone.push(get_window(bytes)?);
    }
    while !bytes.is_empty() {
        let (start, end) = get_window(bytes)?;
        let flags = bytes.try_get_u8()?;
        let shown = (flags & SHOWN != 0).then(|| get_window(bytes));
        all.list.push(One {
            start,
            end,
            sent: flags & SENT != 0,
            fresh: flags & FRESH != 0,
            shown: shown.transpose()?,
            state: read(take_with_len(bytes)?)?,
        });
    }
    Ok(all)
}

/// Start, end and encoded state of each session of a key, for tools.
pub fn sessions_of(mut bytes: &[u8]) -> Result<Vec<(i64, i64, &[u8])>> {
    let all = read_sessions(&mut bytes, Ok)?.list.into_iter();
    Ok(all.map(|s| (s.start, s.end, s.state)).collect())
}

impl<A: Value<C>, C> Value<C> for Sessions<A> {
    fn write(&self, out: &mut BytesMut) {
        out.put_i64(self.check.unwrap_or(i64::MIN));
        out.put_u32(self.gone.len() as u32);
        self.gone.iter().for_each(|w| put_window(out, *w));
        for s in &self.list {
            put_window(out, s.window());
            let flag = |on: bool, flag: u8| if on { flag } else { 0 };
            out.put_u8(flag(s.sent, SENT) | flag(s.fresh, FRESH) | flag(s.shown.is_some(), SHOWN));
            if let Some(shown) = s.shown {
                put_window(out, shown);
            }
            write_with_len(&s.state, out);
        }
    }

    fn read(mut bytes: &[u8]) -> Result<Self> {
        read_sessions(&mut bytes, A::read)
    }

    fn schema() -> ValueSchema {
        ValueSchema::Sessions(Box::new(A::schema()))
    }
}

/// The state of a session, for tests.
pub(crate) fn session<A: Value<C>, C: 'static>(
    store: &dyn std::any::Any,
    key: &[u8],
    (start, end): (i64, i64),
) -> Option<Option<A>> {
    let store = store
        .downcast_ref::<AtomicRefCell<Cache<Sessions<A>, C>>>()?
        .borrow();
    let found = store.find(key).and_then(|all| {
        let mut list = all.list.iter();
        list.find(|s| s.window() == (start, end))
    });
    Some(found.map(|s| {
        let mut bytes = BytesMut::new();
        s.state.write(&mut bytes);
        A::read(&bytes).expect("written right here")
    }))
}

impl<K: Key, V: Clone + Send + 'static, A: Value, O: Send + 'static> Run<K, V, A, O> {
    fn sessions(
        mut self,
        topology: &Topology,
        flow: &Flow,
        gap: i64,
        at: &'static Location<'static>,
    ) -> (Consumer<V>, Tick, Find<O>) {
        let info = StoreInfo::new(&*self.name, K::schema(), Sessions::<A>::schema());
        self.store = topology.add_store::<Sessions<A>, ()>(info, StoreKind::Keyed, flow, at);
        let run = Arc::new(self);
        let of = run.clone();
        topology.flush(
            run.store,
            Arc::new(move |parts, store, out, when, at| {
                // None of them is written early.
                if when == When::Early {
                    return;
                }
                let mut store = cache_of::<Sessions<A>, ()>(store).borrow_mut();
                store.changed_mut(when, |key, all| {
                    if let Some(all) = all {
                        of.show(key, all, &mut |key, value| {
                            of.outputs.send(parts, out, key, value, at)
                        });
                    }
                });
            }),
        );
        let (step, due, tick) = (run.clone(), run.clone(), run.clone());
        let consumer = waiting(InSessions { run: step, gap });
        let tick = Tick {
            due: Arc::new(move |gates, _, now| {
                let Some(before) = gates.seen[due.gate.id] else {
                    return true;
                };
                let now = time_behind(now, &due.gate.before, gates);
                due.gate.looked(before) < due.gate.looked(now)
            }),
            on_write: None,
            id: None,
            gate: Some(run.gate.clone()),
            name: format!("the sessions of {}", run.name),
            scope: 0,
            call: Arc::new(move |cx, _, _| {
                let run = tick.clone();
                Box::pin(async move { run.check_sessions(cx, gap).await })
            }),
        };
        let find: Find<O> = Arc::new(move |cx, key, out| {
            let run = run.clone();
            Box::pin(async move { run.find_session(cx, key, out).await })
        });
        (consumer, tick, find)
    }

    /// Writes what has changed to the outputs. What is deleted comes first.
    fn show(&self, key: &[u8], all: &mut Sessions<A>, send: &mut dyn FnMut(&[u8], Option<&O>)) {
        let used = self.outputs.is_used();
        let mut gone = std::mem::take(&mut all.gone);
        for s in all.list.iter_mut().filter(|s| s.fresh) {
            let now = used.then_some(s.window());
            gone.extend(s.shown.filter(|old| Some(*old) != now));
            s.shown = now;
        }
        if used {
            gone.iter().for_each(|w| send(&topic_key(key, *w), None));
        }
        for s in all.list.iter_mut().filter(|s| s.fresh) {
            s.fresh = false;
            if used {
                let key = topic_key(key, s.window());
                (self.steps.show)(&s.state, &mut |value| send(&key, Some(value)));
            }
        }
    }

    async fn add_to_sessions(&self, cx: &mut Cx<'_>, gap: i64, item: Item<'_, V>) -> Result<()> {
        let (value, rest) = item.split();
        rest.require_key()?;
        rest.require_time()?;
        let key = rest.key.unwrap_or_default();
        let now = self.time(cx);
        // Others may need the stores meanwhile.
        let (mut store, slot) = cx.store::<Sessions<A>, ()>(self.store);
        let mut all = store.take(slot).unwrap_or_default();
        drop(store);
        let result = match self.update(cx, key, &mut all, now, None).await {
            Ok(changed) => {
                let added = self.add_session(cx, &rest, &mut all, (now, gap), value);
                added.await.map(|added| changed || added)
            }
            e => e,
        };
        // After an error, something may have changed before.
        let changed = *result.as_ref().unwrap_or(&true);
        self.plan(cx, key, &mut all);
        let (mut store, slot) = cx.store::<Sessions<A>, ()>(self.store);
        store.restore(slot, (!all.list.is_empty()).then_some(all), changed);
        result.map(drop)
    }

    /// Sends results that are due, and drops what is too old. Returns whether there was something.
    async fn update(
        &self,
        cx: &mut Cx<'_>,
        key: &[u8],
        all: &mut Sessions<A>,
        now: i64,
        behind: Option<i64>,
    ) -> Result<bool> {
        let mut changed = false;
        let after = self.after();
        for s in &mut all.list {
            if s.sent || s.end.saturating_add(after) > now {
                continue;
            }
            (s.sent, changed) = (true, true);
            if self.closed.is_used() {
                let value = (self.steps.own)(&s.state, &self.closed);
                let behind = behind.unwrap_or(s.end - 1);
                self.send_closed(cx, key, s.window(), behind, value).await?;
            }
        }
        let is_old = |s: &One<A>| s.end.saturating_add(self.keep) <= now;
        if all.list.iter().any(is_old) {
            self.forget(cx, now).await;
            changed = true;
            // The last changes have not been written yet.
            let at = cx.time();
            self.show(key, all, &mut |key, value| {
                cx.send_output(&self.outputs, key, value, at)
            });
            all.list.retain(|s| !is_old(s));
        }
        Ok(changed)
    }

    /// Returns false if the record is too late.
    async fn add_session(
        &self,
        cx: &mut Cx<'_>,
        rest: &Rest<'_>,
        all: &mut Sessions<A>,
        (now, gap): (i64, i64),
        value: V,
    ) -> Result<bool> {
        let start = rest.timestamp;
        let end = start.saturating_add(gap);
        // That of this record alone.
        let is_due = |end: i64| end.saturating_add(self.after()) <= now;
        let due = is_due(end);
        let used = self.closed.is_used();
        let near = |s: &One<A>| start < s.end && s.start < end;
        // After the last record of a session, only the gap follows.
        let inside = |s: &One<A>| s.start <= start && end <= s.end;
        let find = |f: &dyn Fn(&One<A>) -> bool| -> SmallVec<[usize; 4]> {
            let list = all.list.iter().enumerate();
            list.filter(|(_, s)| f(s)).map(|(i, _)| i).collect()
        };
        // A result that was sent stays as it is. So nothing that still has to be sent may become part of that session.
        let mut found = match used {
            false => find(&near),
            true => {
                let sent = |s: &One<A>| s.sent && due && inside(s);
                match find(&sent) {
                    of if !of.is_empty() => of,
                    _ => find(&|s| near(s) && !s.sent),
                }
            }
        };
        if used && due && found.is_empty() {
            found = find(&near);
        }
        if found.is_empty() && end.saturating_add(self.keep) <= now {
            self.late(cx).await;
            return Ok(false);
        }
        let mut new = One {
            start,
            end,
            sent: due,
            fresh: true,
            shown: None,
            state: None,
        };
        // Joining them may fail, and then nothing may be lost.
        let before = (found.len() > 1).then(|| {
            let mut bytes = BytesMut::new();
            all.write(&mut bytes);
            bytes
        });
        let joins = found.len() > 1;
        let mut result = Ok(());
        for (removed, i) in found.iter().enumerate() {
            let s = all.list.remove(i - removed);
            new.start = new.start.min(s.start);
            new.end = new.end.max(s.end);
            new.sent = match used {
                true => s.sent,
                false => is_due(new.end),
            };
            match joins {
                true => all.gone.extend(s.shown),
                false => new.shown = s.shown,
            }
            match &mut new.state {
                None => new.state = Some(s.state),
                Some(state) if result.is_ok() => result = (self.steps.merge)(state, s.state),
                Some(_) => {}
            }
        }
        if result.is_ok() {
            result = (self.steps.add)(&mut new.state, value);
        }
        if let (Err(_), Some(before)) = (&result, before) {
            *all = Sessions::read(&before)?;
            return result.map(|()| false);
        }
        let One {
            start,
            end,
            sent,
            fresh,
            shown,
            state: Some(state),
        } = new
        else {
            return result.map(|()| false);
        };
        let window = (start, end);
        let change = (result.is_ok() && self.changes.is_used())
            .then(|| (self.steps.own)(&state, &self.changes));
        let new = One {
            start,
            end,
            sent,
            fresh,
            shown,
            state,
        };
        let at = all.list.partition_point(|s| s.start < start);
        all.list.insert(at, new);
        result?;
        let mut done = Ok(());
        if let Some(value) = change {
            done = self.send_change(cx, rest, window, value).await;
        }
        if used && sent {
            self.corrects(cx).await;
        }
        done.map(|()| true)
    }

    /// Leaves a note to look at the sessions when the first of them has to be closed or deleted. If that time only
    /// moves on, as with each record, the old note stays, and is replaced when its time has come.
    fn plan(&self, cx: &mut Cx<'_>, key: &[u8], all: &mut Sessions<A>) {
        let due = |s: &One<A>| match s.sent {
            true => s.end.saturating_add(self.keep),
            false => s.end.saturating_add(self.after()),
        };
        let next = all.list.iter().map(due).min();
        if all.check == next || matches!((all.check, next), (Some(a), Some(b)) if a < b) {
            return;
        }
        let mut notes = self.notes(cx);
        if let Some(old) = std::mem::replace(&mut all.check, next) {
            notes.put(&check(old, key), None);
        }
        if let Some(next) = next {
            notes.put(&check(next, key), Some(Vec::new()));
        }
    }

    async fn check_sessions(&self, cx: &mut Cx<'_>, gap: i64) -> Result<Fired> {
        self.check_kind(cx, &format!("sessions with a gap of {gap} ms"))
            .await?;
        let (now, n) = (self.time(cx), cx.round);
        let to = check(now.saturating_add(1), &[]);
        let due = cx.first_keys::<Vec<u8>>(self.notes, &[CHECK], &to, n).await;
        let mut keys = Vec::new();
        for note in &due {
            let mut key = &note[1..];
            keys.push((i64::read_part(&mut key)?, key));
        }
        // Whatever is not closed yet ends after that.
        let lowest = |of: Option<&(i64, &[u8])>| of.map(|(time, _)| time - self.after() - 1);
        let behind = lowest(keys.first());
        cx.load(self.store, keys.iter().map(|(_, key)| *key)).await;
        let mut sent = false;
        for ((_, key), note) in keys.iter().zip(&due) {
            self.notes(cx).put(note, None);
            let slot = cx.slot(self.store, key).await;
            let all = cx.whole::<Sessions<A>>(self.store).get_mut(slot).take();
            let mut all = all.unwrap_or_default();
            all.check = None;
            sent |= self.update(cx, key, &mut all, now, behind).await?;
            self.plan(cx, key, &mut all);
            let mut store = cx.whole::<Sessions<A>>(self.store);
            store.restore(slot, (!all.list.is_empty()).then_some(all), true);
        }
        let again = due.len() == n;
        let open = if again { lowest(keys.last()) } else { None };
        Ok(Fired { sent, again, open })
    }
}

fn check(time: i64, key: &[u8]) -> Vec<u8> {
    let mut out = BytesMut::new();
    out.put_u8(CHECK);
    time.write_part(&mut out);
    out.extend_from_slice(key);
    out.to_vec()
}
