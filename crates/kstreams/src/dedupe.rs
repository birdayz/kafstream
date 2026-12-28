//! Dropping what came twice (A-34 in `docs/spec`).

use std::panic::Location;
use std::sync::Arc;
use std::time::Duration;

use bytes::BytesMut;

use crate::graph::{Consumer, Cx};
use crate::record::possible;
use crate::stream::Stream;
use crate::tick::{Fired, Tick};
use crate::topology::StoreInfo;
use crate::window::{NOTES, SHARED, all_of, millis};
use crate::{Key, KeySchema, Result, Value};

impl<'t, K: Key, V: 'static> Stream<'t, K, V> {
    /// Drops a record if there was one with the same key and the same ID in the last `keep`. The first one stays.
    ///
    /// For producers that write something again if they do not know whether it has worked. The time counts from the first
    /// record: its own time, or that of the task if it was further already.
    ///
    /// ```
    /// # use kstreams::{Json, Topic, Topology, testing::TestDriver};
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
    ) -> Self {
        let at = Location::caller();
        let (topology, flow) = self.parts();
        let keep = millis(keep, "`keep`").unwrap_or_else(|e| {
            topology.problem(format!("dedupe_by at {at}: {e:#}"));
            1
        });
        // When each was seen, and the same in the order of the time, to forget them.
        let info = StoreInfo::new(store, <(K, Id)>::schema(), <i64 as Value>::schema());
        let seen = topology.add_store::<i64>(info, SHARED, &flow, at);
        let info = StoreInfo::new(
            format!("{store}{NOTES}"),
            KeySchema::Struct(vec![KeySchema::Bytes]),
            <() as Value>::schema(),
        );
        let order = topology.add_store::<()>(info, SHARED, &flow, at);
        let ids = Arc::new(Ids { seen, order, keep });
        // It does not have to be exact: whether something is too old is looked up each time.
        let step = (keep / 4).clamp(1, 1000);
        let tick = Tick {
            due: Arc::new(move |_, before, now| before / step < now / step),
            counts: false,
            gate: None,
            name: format!("the IDs of {store}"),
            scope: flow.scopes[0],
            call: {
                let ids = ids.clone();
                Arc::new(move |cx, _, _| ids.forget(cx))
            },
        };
        topology.tick(topology.tick_order(), flow.source(), tick);
        self.then(move |next: Consumer<V>| {
            Arc::new(move |cx, item| {
                let mut entry = BytesMut::new();
                let key = item.key;
                anyhow::ensure!(
                    key.is_some(),
                    "the record has no key, so there is no state for it; use `key_by` first"
                );
                possible(item.timestamp)?;
                K::read(key.unwrap_or_default())?.write_part(&mut entry);
                id(&item.value).write_part(&mut entry);
                match ids.is_new(cx, &entry, item.timestamp)? {
                    true => next(cx, item),
                    false => Ok(()),
                }
            })
        })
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

    fn is_new(&self, cx: &mut Cx<'_>, entry: &[u8], timestamp: i64) -> Result<bool> {
        let now = cx.time();
        let seen = cx.whole::<i64>(self.seen);
        let slot = seen.slot(entry)?;
        let before = seen.value(slot).copied();
        if before.is_some_and(|time| !self.is_old(time, now)) {
            return Ok(false);
        }
        // The time of a task is zero until it knows something about each of its topics. If that was the time when the
        // record came, it would be too old right after that.
        let from = now.max(timestamp);
        *seen.get_mut(slot) = Some(from);
        let order = cx.whole::<()>(self.order);
        if let Some(before) = before {
            order.put(&place(before, entry), None);
        }
        order.put(&place(from, entry), Some(()));
        Ok(true)
    }

    fn forget(&self, cx: &mut Cx<'_>) -> Result<Fired> {
        let (now, n) = (cx.time(), cx.round);
        let to = place(now.saturating_sub(self.keep).saturating_add(1), &[]);
        let old = cx.whole::<()>(self.order).first_keys(&[], &to, n)?;
        all_of(old.iter().map(|place| {
            cx.whole::<()>(self.order).put(place, None);
            cx.whole::<i64>(self.seen).put(&place[8..], None);
            Ok(())
        }))?;
        Ok(Fired {
            sent: false,
            again: old.len() == n,
            open: None,
        })
    }
}
