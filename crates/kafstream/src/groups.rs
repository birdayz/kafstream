//! Tables that are grouped by another key (W-14 in `docs/spec`).

use std::panic::Location;
use std::sync::Arc;

use anyhow::{Context as _, ensure};
use bytes::{BufMut, Bytes, BytesMut};

use crate::aggregate::{self, Group, take_with_len};
use crate::graph::{Cx, HeldBack, Item, StoreKind};
use crate::stream::{Rest, Stream};
use crate::topology::StoreInfo;
use crate::world::Bug;
use crate::{Error, Key, Result, Reversible, Store, Table, Value, ValueSchema};

/// The entries of a table in groups, see [`Table::group_by`].
#[must_use = "groups do nothing until they are counted or aggregated"]
pub struct Groups<'t, G, V> {
    changes: Stream<'t, G, Change>,
    value: std::marker::PhantomData<fn() -> V>,
}

impl<'t, K: Key, V: Value> Table<'t, K, V> {
    /// Puts the entries of the table into groups, to aggregate them. If the value of a key changes, the old one is taken
    /// back and the new one is added, also if it is in another group now. So it is always about the values that the
    /// table has, and not about all that it ever had.
    ///
    /// ```
    /// # use kafstream::{Json, Topic, Topology, testing::TestDriver};
    /// # #[derive(Json, serde::Serialize, serde::Deserialize, Clone)]
    /// # struct Customer { city: String }
    /// # const CUSTOMERS: Topic<u64, Customer> = Topic::new("customers");
    /// # const PER_CITY: Topic<String, u64> = Topic::new("customers-per-city");
    /// # let t = Topology::new("app");
    /// t.table("customers", CUSTOMERS)
    ///     .group_by("by-city", |_, customer| customer.city.clone())
    ///     .count("per-city")
    ///     .to(PER_CITY);
    /// # let mut app = TestDriver::new(t);
    /// # let mut lives = |id: u64, city: &str| app.send(CUSTOMERS, id, Customer { city: city.into() });
    /// # lives(1, "Paris");
    /// # lives(2, "Paris");
    /// # lives(1, "Rome");
    /// # assert_eq!(app.table(PER_CITY), [("Paris".into(), 1), ("Rome".into(), 1)].into());
    /// ```
    ///
    /// The changes go through a topic `<application>-<name>-repartition`, like those of [`repartition_by`](Stream::repartition_by). The
    /// store `<name>.members` has the group of each key and what it has added, so that this can be taken back.
    ///
    /// Windows have no `group_by`, because they are deleted after some time. Use the results of
    /// [`closed`](crate::WindowTable::closed) with [`repartition_by`](Stream::repartition_by): each of them is sent once and never changes.
    #[track_caller]
    pub fn group_by<G: Key>(
        &self,
        name: &str,
        group: impl Fn(&K, &V) -> G + Send + Sync + 'static,
    ) -> Groups<'t, G, V> {
        let (topology, at) = (self.topology, Location::caller());
        let store = StoreInfo::new(
            format!("{name}.members"),
            K::schema(),
            Member::<G, V>::schema(),
        );
        let kind = StoreKind::Keyed;
        let members = topology.add_store::<Member<G, V>>(store, kind, &self.flow, at);
        let (sink, source) = topology.repartition::<G>(name, &self.flow, at);
        // Retractions cannot be repeated after a crash (L-6).
        topology.sink_waits(sink);
        self.when_touched(move |cx, rest, look| {
            let key = K::read(rest.key.unwrap_or_default())?;
            let mut new = None;
            look(cx, &mut |value| {
                new = value.map(|value| Member::new(&group(&key, value), value));
            });
            let (mut store, slot) = cx.store::<Member<G, V>>(members);
            let parts = |m: &Member<G, V>| (m.group.clone(), m.value.clone());
            let (old, new_value) = (store.value(slot).map(parts), new.as_ref().map(parts));
            if old == new_value {
                return Ok(());
            }
            *store.get_mut(slot) = new;
            drop(store);
            let old = old.filter(|_| !cx.has(Bug::KeepOld));
            match (old, new_value) {
                // One message, so that nobody sees what is in between.
                (Some((group, old)), Some((same, new))) if group == same => {
                    send(cx, sink, &group, rest, Some(old), Some(new));
                }
                (old, new) => {
                    if let Some((group, old)) = old {
                        send(cx, sink, &group, rest, Some(old), None);
                    }
                    if let Some((group, new)) = new {
                        send(cx, sink, &group, rest, None, Some(new));
                    }
                }
            }
            Ok(())
        });
        Groups {
            changes: topology.read(source).moved_by(sink),
            value: std::marker::PhantomData,
        }
    }
}

fn send(
    cx: &mut Cx<'_>,
    sink: usize,
    group: &[u8],
    rest: Rest<'_>,
    old: Option<Bytes>,
    new: Option<Bytes>,
) {
    let item = Item {
        key: Some(group),
        value: Change { old, new },
        raw: None,
        timestamp: rest.timestamp,
        headers: Default::default(),
    };
    cx.send(sink, item);
}

impl<'t, G: Key, V: Value> Groups<'t, G, V> {
    /// How many partitions the topic of the changes gets, see [`Stream::partitions`].
    #[track_caller]
    pub fn partitions(self, partitions: u32) -> Self {
        Groups {
            changes: self.changes.partitions(partitions),
            ..self
        }
    }

    /// The number of keys in each group. A group without any is deleted.
    #[track_caller]
    pub fn count(self, store: impl Into<Store<G, Group<u64>>>) -> Table<'t, G, u64> {
        self.aggregate_with(store, aggregate::count())
    }

    /// Aggregates the values of each group with something that can also take them back, such as
    /// [`sum`](crate::aggregate::sum) and [`avg`](crate::aggregate::avg).
    ///
    /// ```
    /// # use kafstream::{Topic, Topology, aggregate::sum, testing::TestDriver};
    /// # const STOCK: Topic<(String, u32), u64> = Topic::new("stock");
    /// # const TOTAL: Topic<String, u64> = Topic::new("total");
    /// # let t = Topology::new("app");
    /// // The key is a product and a shop.
    /// t.table("stock", STOCK)
    ///     .group_by("by-product", |(product, _shop), _| product.clone())
    ///     .aggregate_with("per-product", sum(|pieces: &u64| *pieces))
    ///     .to(TOTAL);
    /// # let mut app = TestDriver::new(t);
    /// # for (shop, pieces) in [(1, 10u64), (2, 5), (1, 7)] {
    /// #     app.send(STOCK, ("tea".to_string(), shop), pieces);
    /// # }
    /// # assert_eq!(app.table(TOTAL), [("tea".into(), 12)].into());
    /// ```
    ///
    /// The largest value cannot be taken back, because then nobody knows the second largest:
    ///
    /// ```compile_fail,E0277
    /// # use kafstream::{Topic, Topology, aggregate::max};
    /// # let t = Topology::new("app");
    /// # let stock = t.table("stock", Topic::<String, u64>::new("stock"));
    /// stock.group_by("by-product", |k, _| k.clone()).aggregate_with("most", max(|pieces: &u64| *pieces));
    /// ```
    ///
    /// An error always stops the application, whatever [`OnError`](crate::OnError) says: if a value was skipped, it
    /// would still be taken back later.
    #[track_caller]
    pub fn aggregate_with<A: Reversible<V>>(
        self,
        store: impl Into<Store<G, Group<A::State>>>,
        aggregate: A,
    ) -> Table<'t, G, A::Out> {
        let at = Location::caller();
        let store = store.into();
        let name = store.name().to_string();
        let a = Arc::new(aggregate);
        let (show, own) = (a.clone(), a.clone());
        self.changes.fold(
            store,
            at,
            move |state, change| apply(&*a, state, change).map_err(|e| fatal(e, &name)),
            move |group, f| f(&show.result(&group.state)),
            move |group, _| own.result(&group.state),
        )
    }

    /// The same with two functions. `remove` has to be the reverse of `add`, and the order must not matter.
    ///
    /// ```
    /// # use kafstream::{Json, Topic, Topology};
    /// # #[derive(Json, serde::Serialize, serde::Deserialize, Clone)]
    /// # struct Machine { room: u32, watts: u64, on: bool }
    /// # const MACHINES: Topic<u64, Machine> = Topic::new("machines");
    /// # const ROOMS: Topic<u32, Power> = Topic::new("rooms");
    /// #[derive(Json, serde::Serialize, serde::Deserialize, Default)]
    /// struct Power {
    ///     on: u64,
    ///     watts: u64,
    /// }
    ///
    /// # let t = Topology::new("app");
    /// t.table("machines", MACHINES)
    ///     .group_by("by-room", |_, machine| machine.room)
    ///     .aggregate(
    ///         "rooms",
    ///         |room: &mut Power, m| {
    ///             room.on += u64::from(m.on);
    ///             room.watts += m.watts;
    ///         },
    ///         |room, m| {
    ///             room.on -= u64::from(m.on);
    ///             room.watts -= m.watts;
    ///         },
    ///     )
    ///     .to(ROOMS);
    /// ```
    #[track_caller]
    pub fn aggregate<S: Value + Default>(
        self,
        store: impl Into<Store<G, Group<S>>>,
        add: impl Fn(&mut S, V) + Send + Sync + 'static,
        remove: impl Fn(&mut S, V) + Send + Sync + 'static,
    ) -> Table<'t, G, S> {
        let at = Location::caller();
        let add = move |state: &mut S, value| {
            add(state, value);
            Ok(())
        };
        let remove = move |state: &mut S, value| {
            remove(state, value);
            Ok(())
        };
        let store = store.into();
        let name = store.name().to_string();
        self.changes.fold(
            store,
            at,
            move |state, change| {
                change_group(state, change, &add, &remove).map_err(|e| fatal(e, &name))
            },
            |group, f| f(&group.state),
            |group, tee| tee.copy(&group.state),
        )
    }
}

/// It must not be skipped.
fn fatal(e: Error, store: &str) -> Error {
    e.context(HeldBack(format!("cannot change a group in {store}")))
}

fn apply<V: Value, A: Reversible<V>>(
    a: &A,
    state: &mut Option<Group<A::State>>,
    change: Change,
) -> Result<()> {
    change_group(
        state,
        change,
        &|state, value| a.add(state, value),
        &|state, value| a.remove(state, value),
    )
}

fn change_group<S: Default, V: Value>(
    state: &mut Option<Group<S>>,
    change: Change,
    add: &dyn Fn(&mut S, V) -> Result<()>,
    remove: &dyn Fn(&mut S, V) -> Result<()>,
) -> Result<()> {
    let group = state.get_or_insert_default();
    if let Some(old) = change.old {
        // The proof `Groups.lean` says that this cannot happen.
        let less = group.members.checked_sub(1);
        group.members = less.context("there is nothing to take back")?;
        remove(&mut group.state, V::read(&old)?)?;
    }
    if let Some(new) = change.new {
        group.members += 1;
        add(&mut group.state, V::read(&new)?)?;
    }
    if group.members == 0 {
        *state = None;
    }
    Ok(())
}

/// The group of a key, and what the key has added to it. Both are encoded.
struct Member<G, V> {
    group: Bytes,
    value: Bytes,
    types: std::marker::PhantomData<fn() -> (G, V)>,
}

impl<G: Key, V: Value> Member<G, V> {
    fn new(group: &G, value: &V) -> Self {
        let mut out = BytesMut::new();
        group.write(&mut out);
        let group = out.split().freeze();
        value.write(&mut out);
        Member {
            group,
            value: out.freeze(),
            types: std::marker::PhantomData,
        }
    }
}

impl<G: Key, V: Value> Value for Member<G, V> {
    fn write(&self, out: &mut BytesMut) {
        put_with_len(&self.group, out);
        out.put_slice(&self.value);
    }

    fn read(bytes: &[u8]) -> Result<Self> {
        let (group, value) = member_of(bytes)?;
        Ok(Member {
            group: Bytes::copy_from_slice(group),
            value: Bytes::copy_from_slice(value),
            types: std::marker::PhantomData,
        })
    }

    fn schema() -> ValueSchema {
        ValueSchema::Member(G::schema(), Box::new(V::schema()))
    }
}

fn put_with_len(bytes: &[u8], out: &mut BytesMut) {
    let len = u32::try_from(bytes.len()).expect("a key or value has less than 4 GiB");
    out.put_u32(len);
    out.put_slice(bytes);
}

/// The encoded group and value of a [`ValueSchema::Member`].
pub fn member_of(mut bytes: &[u8]) -> Result<(&[u8], &[u8])> {
    let group = take_with_len(&mut bytes)?;
    Ok((group, bytes))
}

/// What a group loses and gets. The values are encoded, so that an old one does not have to be decoded to be sent.
#[derive(Debug, PartialEq)]
struct Change {
    old: Option<Bytes>,
    new: Option<Bytes>,
}

impl Value for Change {
    fn write(&self, out: &mut BytesMut) {
        for value in [&self.old, &self.new] {
            match value {
                None => out.put_u8(0),
                Some(value) => {
                    out.put_u8(1);
                    put_with_len(value, out);
                }
            }
        }
    }

    fn read(mut bytes: &[u8]) -> Result<Self> {
        let mut next = || -> Result<Option<Bytes>> {
            let (there, rest) = bytes.split_first().context("a change is cut off")?;
            bytes = rest;
            match there {
                0 => Ok(None),
                1 => Ok(Some(Bytes::copy_from_slice(take_with_len(&mut bytes)?))),
                other => anyhow::bail!("a change begins with {other}"),
            }
        };
        let (old, new) = (next()?, next()?);
        ensure!(bytes.is_empty(), "a change has {} bytes more", bytes.len());
        Ok(Change { old, new })
    }

    fn schema() -> ValueSchema {
        ValueSchema::Other("change of a group".into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn changes_are_read_as_they_were_written() {
        let some = |s: &'static str| Some(Bytes::from_static(s.as_bytes()));
        for (old, new) in [
            (None, some("b")),
            (some(""), None),
            (some("a"), some("")),
            (None, None),
        ] {
            let change = Change { old, new };
            let mut out = BytesMut::new();
            change.write(&mut out);
            assert_eq!(Change::read(&out).unwrap(), change);
            assert!(Change::read(&out[..out.len() - 1]).is_err());
            out.put_u8(0);
            assert!(Change::read(&out).is_err());
        }
    }

    #[test]
    fn a_group_never_takes_back_what_is_not_there() {
        let change = Change {
            old: Some(Bytes::from_static(&[0; 8])),
            new: None,
        };
        let result = apply::<u64, _>(&aggregate::count(), &mut None, change);
        let e = result.unwrap_err().to_string();
        assert!(e.contains("nothing to take back"), "{e}");
    }
}
