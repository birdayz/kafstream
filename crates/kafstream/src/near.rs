//! Joins of two streams (J-9 to J-11 in `docs/spec/07-joins.md`).
//!
//! Each side keeps its records for as long as others may come that belong to them. The key in the database starts with
//! the time in steps of the distance, so that old ones are next to each other, and the partners of a record are in three
//! of these steps at most.

use std::marker::PhantomData;
use std::panic::Location;
use std::sync::Arc;
use std::sync::atomic::AtomicI64;
use std::time::Duration;

use anyhow::ensure;
use atomic_refcell::AtomicRefMut as RefMut;
use bytes::{Bytes, BytesMut};
use kafka_client::records::HeadersRef;

use crate::gate::{Gate, time_behind};
use crate::graph::{Cx, Item, Step, StoreKind, Tee, both, waiting};
use crate::processor::end_of;
use crate::store::{Cache, KeyRange};
use crate::stream::{Rest, Stream};
use crate::tick::{Fired, Tick};
use crate::topology::StoreInfo;
use crate::window::{LATE, NOTES, add_to_counter, check_kind, millis, note};
use crate::world::Bug;
use crate::{Key, KeySchema, Result, Value, ValueSchema};

/// How late a record may be.
const GRACE: Duration = Duration::from_mins(1);
/// In the store of the notes: the number of the next record.
const NEXT: &[u8] = b"n";
/// Followed by the time when it is certain that a record has no partner, its side and where it is.
const ALONE: u8 = b'u';

/// Two streams whose records belong together if their times are near, made by [`Stream::near`].
#[must_use = "nothing happens until they are joined"]
pub struct Near<'t, K, V, W> {
    left: Stream<'t, K, V>,
    right: Stream<'t, K, W>,
    distance: Duration,
    grace: Duration,
    at: &'static Location<'static>,
}

impl<'t, K: Key, V: Value> Stream<'t, K, V> {
    /// For joining records of two streams that have the same key, and whose times are at most `distance` apart.
    ///
    /// ```
    /// # use kafstream::{Topic, Topology, testing::TestDriver};
    /// # use std::time::Duration;
    /// # const VIEWS: Topic<String, String> = Topic::new("views");
    /// # const CLICKS: Topic<String, String> = Topic::new("clicks");
    /// # const PAIRS: Topic<String, String> = Topic::new("pairs");
    /// # let t = Topology::new("app");
    /// let (views, clicks) = (t.stream(VIEWS), t.stream(CLICKS));
    /// views
    ///     .near(clicks, Duration::from_mins(10))
    ///     .join("clicked", |view, click| format!("{view}, then {click}"))
    ///     .to(PAIRS);
    /// # let mut app = TestDriver::new(t);
    /// # app.send(VIEWS, "ann", "shoes");
    /// # app.send(CLICKS, "ann", "buy");
    /// # assert_eq!(app.received(PAIRS), [("ann".into(), "shoes, then buy".into())]);
    /// ```
    ///
    /// A record that is more than a minute late is dropped and counted, see [`StatsSnapshot::late`] and
    /// [`Near::grace`].
    ///
    /// [`StatsSnapshot::late`]: crate::StatsSnapshot::late
    #[track_caller]
    pub fn near<W: Value>(self, other: Stream<'t, K, W>, distance: Duration) -> Near<'t, K, V, W> {
        Near {
            left: self,
            right: other,
            distance,
            grace: GRACE,
            at: Location::caller(),
        }
    }
}

impl<'t, K: Key, V: Value, W: Value> Near<'t, K, V, W> {
    /// How late a record may be: how much the time of the task may be after that of the record. It is one minute by default.
    pub fn grace(mut self, grace: Duration) -> Self {
        self.grace = grace;
        self
    }

    /// Every pair, once. The result has the later time of both.
    #[track_caller]
    pub fn join<R: Send + 'static>(
        self,
        store: &str,
        f: impl Fn(&V, &W) -> R + Send + Sync + 'static,
    ) -> Stream<'t, K, R> {
        let f = move |v: Option<&V>, w: Option<&W>| match (v, w) {
            (Some(v), Some(w)) => f(v, w),
            _ => unreachable!("these are not kept"),
        };
        self.run(store, (false, false), f, Location::caller())
    }

    /// Like [`join`](Self::join), and also each record of the first stream that has no partner, once it is certain that
    /// none will come. That is after the distance and the grace period.
    #[track_caller]
    pub fn left_join<R: Send + 'static>(
        self,
        store: &str,
        f: impl Fn(&V, Option<&W>) -> R + Send + Sync + 'static,
    ) -> Stream<'t, K, R> {
        let f = move |v: Option<&V>, w: Option<&W>| f(v.expect("others are not kept"), w);
        self.run(store, (true, false), f, Location::caller())
    }

    /// Like [`left_join`](Self::left_join), for the records of both streams. At least one of the values is there.
    #[track_caller]
    pub fn outer_join<R: Send + 'static>(
        self,
        store: &str,
        f: impl Fn(Option<&V>, Option<&W>) -> R + Send + Sync + 'static,
    ) -> Stream<'t, K, R> {
        self.run(store, (true, true), f, Location::caller())
    }

    /// `alone` says which sides also count without a partner.
    fn run<R: Send + 'static>(
        self,
        store: &str,
        alone: (bool, bool),
        f: impl Fn(Option<&V>, Option<&W>) -> R + Send + Sync + 'static,
        at: &'static Location<'static>,
    ) -> Stream<'t, K, R> {
        let Near {
            left, mut right, ..
        } = self;
        let (topology, flow) = left.parts();
        let other = right.parts().1;
        let time = |d: Duration, what| {
            // Unlike for windows, zero makes sense.
            let ms = if d.is_zero() { Ok(0) } else { millis(d, what) };
            ms.unwrap_or_else(|e| {
                topology.problem(format!("near at {}: {e:#}", self.at));
                1
            })
        };
        let distance = time(self.distance, "the distance");
        let grace = time(self.grace, "the grace period");
        topology.same_task(flow.source(), other.source());
        let flow = flow.merge(&other);
        let gate = Arc::new(Gate {
            id: topology.new_gate(),
            wait: Arc::new(AtomicI64::new(distance + grace)),
            coarse: Some(distance + grace),
            before: flow.gates.clone(),
        });
        let entries = |side: &str, value| {
            let info = StoreInfo::new(
                format!("{store}.{side}"),
                <(i64, K, i64, u64)>::schema(),
                value,
            );
            (info, StoreKind::Map { keyed: false })
        };
        let (info, kind) = entries("left", V::schema());
        let left_store = topology.add_store::<V, ()>(info, kind, &flow, at);
        let (info, kind) = entries("right", W::schema());
        let right_store = topology.add_store::<W, ()>(info, kind, &flow, at);
        let info = StoreInfo::new(
            format!("{store}{NOTES}"),
            KeySchema::Struct(vec![KeySchema::Bytes]),
            ValueSchema::Bytes,
        );
        let notes = topology.add_store::<Vec<u8>, ()>(info, kind, &flow, at);
        // What is sent late, because it had to wait, is behind the gate. Then everything is, so that it has one time.
        let results = match alone {
            (false, false) => flow.clone(),
            _ => flow.clone().behind(&gate),
        };
        let pairs = Arc::new(Pairs {
            f,
            results: topology.tee_without_clone(),
            stores: (left_store, right_store),
            alone,
            notes,
            distance,
            grace,
            gate,
            scope: flow.scopes[0],
            name: store.to_string(),
            types: PhantomData::<fn(K, V, W)>,
        });
        let end = right.take_end();
        let (first, second) = (Left(pairs.clone()), Right(pairs.clone()));
        topology.tick(topology.tick_order(), flow.source(), pairs.clone().tick());
        left.attach(waiting(first));
        right.attach(waiting(second));
        Stream::<K, R>::with_end(topology, results, end, move |next| pairs.results.add(next))
    }
}

struct Left<K, V, W, R, F>(Arc<Pairs<K, V, W, R, F>>);
struct Right<K, V, W, R, F>(Arc<Pairs<K, V, W, R, F>>);

impl<K, V, W, R, F> Step<V> for Left<K, V, W, R, F>
where
    K: Key,
    V: Value,
    W: Value,
    R: Send + 'static,
    F: Fn(Option<&V>, Option<&W>) -> R + Send + Sync + 'static,
{
    async fn run(&self, cx: &mut Cx<'_>, item: Item<'_, V>) -> Result<()> {
        let (from, to) = (self.0.side(true), self.0.side(false));
        let make = |v: &V, w: &W| (self.0.f)(Some(v), Some(w));
        self.0.add(cx, item, from, to, &make).await
    }
}

impl<K, V, W, R, F> Step<W> for Right<K, V, W, R, F>
where
    K: Key,
    V: Value,
    W: Value,
    R: Send + 'static,
    F: Fn(Option<&V>, Option<&W>) -> R + Send + Sync + 'static,
{
    async fn run(&self, cx: &mut Cx<'_>, item: Item<'_, W>) -> Result<()> {
        let (from, to) = (self.0.side(false), self.0.side(true));
        let make = |w: &W, v: &V| (self.0.f)(Some(v), Some(w));
        self.0.add(cx, item, from, to, &make).await
    }
}

/// One of the two streams.
#[derive(Clone, Copy)]
struct Side {
    left: bool,
    store: usize,
    /// Whether its records also count without a partner.
    alone: bool,
}

struct Pairs<K, V, W, R, F> {
    f: F,
    results: Arc<Tee<R>>,
    stores: (usize, usize),
    alone: (bool, bool),
    notes: usize,
    distance: i64,
    grace: i64,
    gate: Arc<Gate>,
    scope: usize,
    name: String,
    types: PhantomData<fn(K, V, W)>,
}

impl<K, V, W, R, F> Pairs<K, V, W, R, F>
where
    K: Key,
    V: Value,
    W: Value,
    R: Send + 'static,
    F: Fn(Option<&V>, Option<&W>) -> R + Send + Sync + 'static,
{
    fn side(&self, left: bool) -> Side {
        let (store, alone) = match left {
            true => (self.stores.0, self.alone.0),
            false => (self.stores.1, self.alone.1),
        };
        Side { left, store, alone }
    }

    fn step(&self, time: i64) -> i64 {
        time.div_euclid(self.distance.max(1))
    }

    fn notes<'a>(&self, cx: &'a Cx<'_>) -> RefMut<'a, Cache<Vec<u8>>> {
        cx.whole(self.notes)
    }

    /// When it is certain that a record with this time will not get a partner any more.
    fn certain(&self, time: i64) -> i64 {
        let last = time.saturating_add(self.distance);
        last.saturating_add(self.grace).saturating_add(1)
    }

    async fn add<X: Value, Y: Value>(
        &self,
        cx: &mut Cx<'_>,
        item: Item<'_, X>,
        from: Side,
        to: Side,
        make: &(dyn Fn(&X, &Y) -> R + Sync),
    ) -> Result<()> {
        let (value, rest) = item.split();
        rest.require_key()?;
        rest.require_time()?;
        let now = cx.time_behind(&self.gate.before);
        let time = rest.timestamp;
        if time.saturating_add(self.grace) < now {
            add_to_counter(cx, self.notes, LATE).await;
            cx.late(&self.name);
            return Ok(());
        }
        let mut key = BytesMut::new();
        cx.state_key::<K>(rest.key.unwrap_or_default())?
            .write_part(&mut key);
        let entry = |time: i64, id: Option<u64>| {
            let mut out = BytesMut::new();
            self.step(time).write_part(&mut out);
            out.extend_from_slice(&key);
            time.write_part(&mut out);
            if let Some(id) = id {
                id.write_part(&mut out);
            }
            out.freeze()
        };

        // The partners of a record are there until nothing can come any more that belongs to them (`Join.lean`).
        let (first, last) = (
            time.saturating_sub(self.distance),
            time.saturating_add(self.distance),
        );
        let (mut found, mut results) = (Vec::new(), Vec::new());
        for step in self.step(first)..=self.step(last) {
            let start = step.saturating_mul(self.distance.max(1));
            let end = start.saturating_add(self.distance.max(1) - 1);
            let range = KeyRange {
                from: entry(first.max(start), None),
                to: end_of(&entry(last.min(end), None)),
            };
            cx.read_range::<Y>(to.store, &range, |at, partner| {
                let (other, _) = times_of(at)?;
                results.push((time.max(other), make(&value, partner)));
                found.push((other, Bytes::copy_from_slice(at)));
                Ok(())
            })
            .await?;
        }

        let slot = cx.slot(self.notes, NEXT).await;
        let mut notes = self.notes(cx);
        let next = notes.get_mut(slot);
        let id = match next.as_deref() {
            Some(bytes) => u64::from_be_bytes(bytes.try_into()?),
            None => 0,
        };
        *next = Some((id + 1).to_be_bytes().to_vec());
        let at = entry(time, Some(id));
        if from.alone && found.is_empty() {
            notes.put(&self.is_alone(from, time, &at), Some(Vec::new()));
        }
        if to.alone {
            for (time, at) in &found {
                notes.put(&self.is_alone(to, *time, at), None);
            }
        }
        drop(notes);
        cx.whole::<X>(from.store).put(&at, Some(value));
        for (time, result) in results {
            self.send(cx, &rest, time, result)?;
            cx.settle().await?;
        }
        Ok(())
    }

    /// The note that this record has no partner yet.
    fn is_alone(&self, side: Side, time: i64, at: &[u8]) -> Vec<u8> {
        let mut out = BytesMut::new();
        self.certain(time).write_part(&mut out);
        out.extend_from_slice(&[u8::from(!side.left)]);
        out.extend_from_slice(at);
        note(ALONE, &out)
    }

    fn send(&self, cx: &mut Cx<'_>, rest: &Rest<'_>, time: i64, value: R) -> Result<()> {
        let item = Item {
            key: rest.key,
            value,
            raw: None,
            timestamp: time,
            headers: HeadersRef::default(),
        };
        self.results.push(cx, item)
    }

    fn tick(self: Arc<Self>) -> Tick {
        let due = self.clone();
        Tick {
            due: Arc::new(move |gates, _, now| {
                let Some(before) = gates.seen[due.gate.id] else {
                    return true;
                };
                let now = time_behind(now, &due.gate.before, gates);
                due.gate.looked(before) < due.gate.looked(now)
            }),
            on_write: None,
            id: None,
            gate: Some(self.gate.clone()),
            name: format!("the join {}", self.name),
            scope: self.scope,
            call: Arc::new(move |cx, _, _| {
                let pairs = self.clone();
                Box::pin(async move { pairs.forget(cx).await })
            }),
        }
    }

    /// Sends records that stayed alone, and deletes those that nothing can belong to any more.
    async fn forget(&self, cx: &mut Cx<'_>) -> Result<Fired> {
        let kind = format!("pairs up to {} ms apart", self.distance);
        check_kind(cx, self.notes, &self.name, "", &kind).await?;
        let (now, n) = (cx.time_behind(&self.gate.before), cx.round);
        let mut to = BytesMut::new();
        now.saturating_add(1).write_part(&mut to);
        let due = cx
            .first_keys::<Vec<u8>>(self.notes, &[ALONE], &note(ALONE, &to), n)
            .await;
        // All at once.
        for (store, left) in [(self.stores.0, true), (self.stores.1, false)] {
            let of = |note: &&Bytes| (note[9] == 0) == left;
            cx.load(store, due.iter().filter(of).map(|note| &note[10..]))
                .await;
        }
        for note in &due {
            let (side, at) = (note[9] == 0, &note[10..]);
            let (time, key) = times_of(at)?;
            let Side { store, alone, .. } = self.side(side);
            if !alone {
                // It was another kind of join before.
                self.notes(cx).put(note, None);
                continue;
            }
            let value = match side {
                true => (cx.read::<V>(store, at).await).map(|v| (self.f)(Some(&*v), None)),
                false => (cx.read::<W>(store, at).await).map(|w| (self.f)(None, Some(&*w))),
            };
            self.notes(cx).put(note, None);
            let mut bytes = BytesMut::new();
            K::read_part(&mut &key[..])?.write(&mut bytes);
            let rest = Rest {
                key: Some(&bytes),
                timestamp: time,
                headers: HeadersRef::default(),
            };
            let Some(value) = value else {
                anyhow::bail!("a record of {} was deleted too early", self.name);
            };
            let before = cx.hold_back(time);
            let send = |cx: &mut Cx<'_>| self.send(cx, &rest, time, value);
            let sent = cx.with_key(self.scope, rest.key, send).await;
            cx.release(before);
            both(sent, cx.settle().await)?;
        }
        if due.len() == n {
            // The other ones are not older than the last one.
            let last = times_of(&due.last().expect("a round has at least one")[10..])?.0;
            return Ok(Fired {
                sent: true,
                again: true,
                open: Some(last),
            });
        }
        // Everything before this time is forgotten.
        let limit = match cx.has(Bug::ForgetPairs) {
            true => now.saturating_sub(self.distance),
            false => now.saturating_sub(self.distance + self.grace),
        };
        let mut to = BytesMut::new();
        self.step(limit).write_part(&mut to);
        let mut again = false;
        let old = |keys: &[Bytes]| keys.len() == n;
        let left = cx.first_keys::<V>(self.stores.0, &[], &to, n).await;
        let mut store = cx.whole::<V>(self.stores.0);
        left.iter().for_each(|key| store.put(key, None));
        drop(store);
        again |= old(&left);
        let right = cx.first_keys::<W>(self.stores.1, &[], &to, n).await;
        let mut store = cx.whole::<W>(self.stores.1);
        right.iter().for_each(|key| store.put(key, None));
        drop(store);
        again |= old(&right);
        Ok(Fired {
            sent: !due.is_empty(),
            again,
            open: None,
        })
    }
}

/// The time of an entry, and its key as a part.
fn times_of(entry: &[u8]) -> Result<(i64, &[u8])> {
    let len = entry.len();
    ensure!(len >= 24, "an entry of a join has {len} bytes");
    let time = i64::read_part(&mut &entry[len - 16..])?;
    Ok((time, &entry[8..len - 16]))
}
