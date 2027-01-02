//! Dropping what came twice (A-34 in `docs/spec`).

use std::marker::PhantomData;
use std::panic::Location;
use std::sync::Arc;
use std::time::Duration;

use bytes::BytesMut;

use crate::graph::{Consumer, Cx, Item, Step, waiting};
use crate::record::possible;
use crate::stream::Stream;
use crate::tick::{Fired, Tick};
use crate::topology::StoreInfo;
use crate::window::{NOTES, SHARED, millis};
use crate::{Key, KeySchema, Result, Value};

impl<'t, K: Key, V: Send + 'static, R: crate::ReadMode<V>> Stream<'t, K, V, R> {
    /// Drops a record if there was one with the same key and the same ID in the last `keep`. The first one stays.
    ///
    /// Borrowed inputs become owned before the ID lookup. The next step receives an owned value.
    ///
    /// For producers that write something again if they do not know whether it has worked. The time counts from the first
    /// record: its own time, or that of the task if it was further already.
    ///
    /// ```
    /// # use kafstream::{Json, Topic, Topology, testing::TestDriver};
    /// # use std::time::Duration;
    /// # #[derive(Json, serde::Serialize, serde::Deserialize, Clone)]
    /// # struct Payment { id: u64, cents: u64 }
    /// # const PAYMENTS: Topic<String, Payment> = Topic::new("payments");
    /// # const CENTS: Topic<String, u64> = Topic::new("cents");
    /// # let t = Topology::new("app");
    /// t.stream(PAYMENTS)
    ///     .dedupe_by("payment-ids", Duration::from_hours(24), |payment| payment.id)
    ///     .map(|payment| payment.cents)
    ///     .to(CENTS);
    /// # let mut app = TestDriver::new(t);
    /// # for id in [1, 2, 1] { app.send(PAYMENTS, "ann", Payment { id, cents: 100 }); }
    /// # assert_eq!(app.received(CENTS).len(), 2);
    /// ```
    #[track_caller]
    pub fn dedupe_by<Id: Key>(
        self,
        store: &str,
        keep: Duration,
        id: impl Fn(&V) -> Id + Send + Sync + 'static,
    ) -> Stream<'t, K, V> {
        let at = Location::caller();
        let (topology, flow) = self.parts();
        let keep = millis(keep, "`keep`").unwrap_or_else(|e| {
            topology.problem(format!("dedupe_by at {at}: {e:#}"));
            1
        });
        // When each was seen, and the same in the order of the time, to forget them.
        let info = StoreInfo::new(store, <(K, Id)>::schema(), <i64 as Value>::schema());
        let seen = topology.add_store::<i64, ()>(info, SHARED, &flow, at);
        let info = StoreInfo::new(
            format!("{store}{NOTES}"),
            KeySchema::Struct(vec![KeySchema::Bytes]),
            <() as Value>::schema(),
        );
        let order = topology.add_store::<(), ()>(info, SHARED, &flow, at);
        let ids = Arc::new(Ids { seen, order, keep });
        // It does not have to be exact: whether something is too old is looked up each time.
        let step = (keep / 4).clamp(1, 1000);
        let tick = Tick {
            due: Arc::new(move |_, before, now| before / step < now / step),
            on_write: None,
            id: None,
            gate: None,
            name: format!("the IDs of {store}"),
            scope: flow.scopes[0],
            call: {
                let ids = ids.clone();
                Arc::new(move |cx, _, _| {
                    let ids = ids.clone();
                    Box::pin(async move { ids.forget(cx).await })
                })
            },
        };
        topology.tick(topology.tick_order(), flow.source(), tick);
        self.into_owned().then(move |next: Consumer<V>| {
            waiting(Dedupe {
                ids,
                id,
                next,
                key: PhantomData::<fn(K) -> Id>,
            })
        })
    }
}

struct Dedupe<K, Id, V, F> {
    ids: Arc<Ids>,
    id: F,
    next: Consumer<V>,
    key: PhantomData<fn(K) -> Id>,
}

impl<K: Key, Id: Key, V, F> Step<V> for Dedupe<K, Id, V, F>
where
    V: Send + 'static,
    F: Fn(&V) -> Id + Send + Sync + 'static,
{
    async fn run(&self, cx: &mut Cx<'_>, item: Item<'_, V>) -> Result<()> {
        let mut entry = BytesMut::new();
        let key = item.key;
        anyhow::ensure!(
            key.is_some(),
            "the record has no key, so there is no state for it; use `repartition` first"
        );
        possible(item.timestamp)?;
        cx.state_key::<K>(key.unwrap_or_default())?
            .write_part(&mut entry);
        (self.id)(&item.value).write_part(&mut entry);
        match self.ids.is_new(cx, &entry, item.timestamp).await {
            true => (self.next)(cx, item),
            false => Ok(()),
        }
    }
}

struct Ids {
    seen: usize,
    order: usize,
    keep: i64,
}

/// The time, and then the entry.
fn place(time: i64, entry: &[u8]) -> BytesMut {
    let mut out = BytesMut::new();
    time.write_part(&mut out);
    out.extend_from_slice(entry);
    out
}

impl Ids {
    fn is_old(&self, time: i64, now: i64) -> bool {
        time.saturating_add(self.keep) <= now
    }

    async fn is_new(&self, cx: &mut Cx<'_>, entry: &[u8], timestamp: i64) -> bool {
        let now = cx.time();
        let slot = cx.slot(self.seen, entry).await;
        let mut seen = cx.whole::<i64>(self.seen);
        let before = seen.value(slot).copied();
        if before.is_some_and(|time| !self.is_old(time, now)) {
            return false;
        }
        // The time of a task is zero until it knows something about each of its topics. If that was the time when the
        // record came, it would be too old right after that.
        let from = now.max(timestamp);
        *seen.get_mut(slot) = Some(from);
        let mut order = cx.whole::<()>(self.order);
        if let Some(before) = before {
            order.put(&place(before, entry), None);
        }
        order.put(&place(from, entry), Some(()));
        true
    }

    async fn forget(&self, cx: &mut Cx<'_>) -> Result<Fired> {
        let (now, n) = (cx.time(), cx.round);
        let to = place(now.saturating_sub(self.keep).saturating_add(1), &[]);
        let old = cx.first_keys::<()>(self.order, &[], &to, n).await;
        for place in &old {
            cx.whole::<()>(self.order).put(place, None);
            cx.whole::<i64>(self.seen).put(&place[8..], None);
        }
        Ok(Fired {
            sent: false,
            again: old.len() == n,
            open: None,
        })
    }
}
