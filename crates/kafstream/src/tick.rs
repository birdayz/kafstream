//! One call per crossing, not one call per multiple (T-14).

use std::panic::Location;
use std::sync::Arc;

use anyhow::{Context, ensure};
use bytes::BytesMut;
use futures::future::BoxFuture;
use kafka_client::partitioner::murmur2_kafka;

use crate::gate::{Gate, Gates};
use crate::graph::{Consumer, Cx, Item, both};
use crate::output::partition_for;
use crate::processor::{Access, SendWithKey};
use crate::{Key, Processor, Record, Result, Stores, TickContext, Timestamp, Topology};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_key_must_belong_to_this_task() {
        let mut buf = BytesMut::new();
        let key = String::from("customer");
        key.write(&mut buf);
        let own = partition_for(&buf, 3) as i32;
        assert!(check(&key, own, 3).is_ok());
        let error = check(&key, (own + 1) % 3, 3).unwrap_err();
        assert!(error.to_string().contains(&format!("partition {own}")));
        assert!(check(&(), 0, 1).is_err());
    }
}

fn check<K: Key>(key: &K, partition: i32, partitions: i32) -> Result<BytesMut> {
    ensure!(
        K::schema() != <() as Key>::schema(),
        "missing tick key for partition {partition} of {partitions}"
    );
    let mut bytes = BytesMut::new();
    key.write(&mut bytes);
    let of = bytes.len() - K::TAIL;
    let actual = partition_for(&bytes[..of], partitions as usize) as i32;
    ensure!(
        actual == partition,
        "key {bytes:?} belongs to partition {actual}, expected {partition} of {partitions}"
    );
    Ok(bytes)
}

/// With the partition, and how many there are.
type Call =
    dyn for<'x, 'c> Fn(&'x mut Cx<'c>, i32, i32) -> BoxFuture<'x, Result<Fired>> + Send + Sync;

type Due = dyn Fn(&Gates, i64, i64) -> bool + Send + Sync;

#[derive(Clone)]
pub(crate) struct Tick {
    /// Whether there is something to do when the time of the task goes from the first to the second one.
    pub due: Arc<Due>,
    /// A map whose writes schedule a turn between slices, independently of time.
    pub on_write: Option<usize>,
    /// If it is `on_tick` of a processor: which one, also after a restart with another version of the application. The others
    /// know from their state what is left to do.
    pub id: Option<u32>,
    /// If it sends what was held back.
    pub gate: Option<Arc<Gate>>,
    pub name: String,
    /// Where the keys of its sends come from, see `Flow`.
    pub scope: usize,
    pub call: Arc<Call>,
}

/// What a tick says about itself.
pub(crate) struct Fired {
    pub sent: bool,
    /// There is more to do.
    pub again: bool,
    /// The lowest time of what is still held back although its time has come.
    pub open: Option<i64>,
}

pub struct Ticked {
    /// Its effects need a checkpoint.
    pub changed: bool,
    pub again: bool,
    /// It is `on_tick` of a processor.
    pub counts: bool,
}

pub(crate) struct Schedule {
    pub order: usize,
    id: u32,
    name: String,
    every: Option<i64>,
    wake: Option<usize>,
}

impl Schedule {
    pub fn new<P: Processor>(
        t: &Topology,
        p: &P,
        stores: &[usize],
        wake: Option<usize>,
        name: Option<&str>,
        at: &'static Location<'static>,
    ) -> Option<Self> {
        let period = p.tick_every();
        if period.is_none() && wake.is_none() {
            return None;
        }
        let short = name.unwrap_or(std::any::type_name::<P>());
        // Stores keep their names, but types and places in the code do not.
        let store = stores.first().map(|s| t.store_name(*s));
        let id = murmur2_kafka(store.as_deref().unwrap_or(short).as_bytes());
        let name = format!("{short} at {at}");
        let every = if let Some(d) = period {
            if wake.is_some() {
                t.problem(format!("{name} cannot have both tick_every and a wake map"));
                return None;
            }
            let ms = i64::try_from(d.as_millis()).unwrap_or(0);
            if ms == 0 || !d.subsec_nanos().is_multiple_of(1_000_000) {
                t.problem(format!("tick_every of {name}: expected positive whole milliseconds fitting in i64, got {d:?}"));
                return None;
            }
            Some(ms)
        } else {
            None
        };
        Some(Self {
            id,
            name,
            every,
            wake,
            order: t.tick_order(),
        })
    }

    pub fn bind<P: Processor>(
        self,
        p: Arc<P>,
        stores: Vec<usize>,
        scope: usize,
        next: Consumer<P::Out>,
    ) -> Tick {
        let ticking = Arc::new(Ticking {
            processor: p,
            stores,
            scope,
            next,
        });
        let every = self.every;
        Tick {
            id: Some(self.id),
            on_write: self.wake,
            due: Arc::new(move |_, before, now| every.is_some_and(|d| before / d < now / d)),
            gate: None,
            name: self.name,
            scope,
            call: Arc::new(move |cx, partition, partitions| {
                let ticking = ticking.clone();
                Box::pin(async move { ticking.run(cx, partition, partitions).await })
            }),
        }
    }
}

/// Calls `on_tick`.
struct Ticking<P: Processor> {
    processor: Arc<P>,
    stores: Vec<usize>,
    scope: usize,
    next: Consumer<P::Out>,
}

impl<P: Processor> Ticking<P> {
    async fn run(&self, cx: &mut Cx<'_>, partition: i32, partitions: i32) -> Result<Fired> {
        let time = Timestamp::from_millis(cx.time());
        let mut state = P::State::take_partition(&mut Access::new(cx, &self.stores, &[]));
        let round = cx.round;
        let mut out = Sending {
            cx,
            scope: self.scope,
            next: &self.next,
            task: (partition, partitions),
            sent: Some(Ok(false)),
        };
        let mut tick = TickContext {
            time,
            again: false,
            round,
            out: &mut out,
        };
        let result = self.processor.on_tick(&mut state, &mut tick).await;
        let again = tick.again;
        let Sending { cx, sent, .. } = out;
        P::State::return_partition(state, &mut Access::new(cx, &self.stores, &[]));
        let sent = result.and(sent.unwrap_or_else(|| Err(crate::graph::cancelled_send())))?;
        Ok(Fired {
            sent,
            again,
            open: None,
        })
    }
}

struct Sending<'a, 'c, V: 'a> {
    cx: &'a mut Cx<'c>,
    scope: usize,
    next: &'a Consumer<V>,
    /// The partition, and how many there are.
    task: (i32, i32),
    /// Whether something was sent, or what was wrong with it. Then nothing else is sent.
    /// Empty until a started send finishes.
    sent: Option<Result<bool>>,
}

impl<'a, V: Send + 'a> Sending<'a, '_, V> {
    async fn try_send<K: Key>(&mut self, record: Record<K, V>) -> Result<bool> {
        let bytes = check(record.key(), self.task.0, self.task.1)?;
        let item = Item {
            key: Some(&bytes),
            value: record.value,
            raw: None,
            timestamp: record.timestamp.as_millis(),
            headers: record.headers.as_ref(),
        };
        let next = |cx: &mut Cx<'_>| (self.next)(cx, item);
        let sent = self.cx.with_key(self.scope, Some(&bytes), next).await;
        let settled = self.cx.settle().await;
        both(sent, settled).with_context(|| format!("sending key {bytes:?}"))?;
        Ok(true)
    }
}

impl<K: Key, V: Send> SendWithKey<K, V> for Sending<'_, '_, V> {
    fn send(&mut self, record: Record<K, V>) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            if matches!(self.sent, Some(Ok(_))) {
                self.sent = None;
                self.sent = Some(self.try_send(record).await);
            }
        })
    }
}
