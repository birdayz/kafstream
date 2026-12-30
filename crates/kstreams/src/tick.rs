//! One call per crossing, not one call per multiple (T-14).

use std::panic::Location;
use std::sync::Arc;

use anyhow::{Context, ensure};
use bytes::BytesMut;
use kafka_client::partitioner::murmur2_kafka;
use kafka_client::records::HeadersRef;

use crate::gate::{Gate, Gates};
use crate::graph::{Consumer, Cx, Item};
use crate::output::partition_for;
use crate::processor::Access;
use crate::{Key, Processor, Result, Stores, TickContext, Timestamp, Topology};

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

type Call = dyn Fn(&mut Cx<'_>, i32, i32) -> Result<Fired> + Send + Sync;

type Due = dyn Fn(&Gates, i64, i64) -> bool + Send + Sync;

#[derive(Clone)]
pub(crate) struct Tick {
    /// Whether there is something to do when the time of the task goes from the first to the second one.
    pub due: Arc<Due>,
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
    every: i64,
}

impl Schedule {
    pub fn new<P: Processor>(
        t: &Topology,
        p: &P,
        stores: &[usize],
        name: Option<&str>,
        at: &'static Location<'static>,
    ) -> Option<Self> {
        let d = p.tick_every()?;
        let short = name.unwrap_or(std::any::type_name::<P>());
        // Stores keep their names, but types and places in the code do not.
        let store = stores.first().map(|s| t.store_name(*s));
        let id = murmur2_kafka(store.as_deref().unwrap_or(short).as_bytes());
        let name = format!("{short} at {at}");
        let every = i64::try_from(d.as_millis()).unwrap_or(0);
        if every == 0 || !d.subsec_nanos().is_multiple_of(1_000_000) {
            t.problem(format!("tick_every of {name}: expected positive whole milliseconds fitting in i64, got {d:?}"));
            return None;
        }
        Some(Self {
            id,
            name,
            every,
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
        let call = move |cx: &mut Cx<'_>, partition, partitions| {
            let time = Timestamp::from_millis(cx.time());
            let mut state = P::State::take_partition(&mut Access::new(cx, &stores, &[]));
            let mut sent = Ok(false);
            let mut send = |key, value| {
                if sent.is_ok() {
                    sent = check(&key, partition, partitions).and_then(|bytes| {
                        let item = Item {
                            key: Some(&bytes),
                            value,
                            raw: None,
                            timestamp: time.as_millis(),
                            headers: HeadersRef::default(),
                        };
                        cx.with_key(scope, Some(&bytes), |cx| next(cx, item))
                            .with_context(|| format!("sending key {bytes:?}"))?;
                        cx.breathe();
                        Ok(true)
                    });
                }
            };
            let mut tick = TickContext {
                time,
                again: false,
                send: &mut send,
            };
            let result = p.on_tick(&mut state, &mut tick);
            let again = tick.again;
            P::State::return_partition(state, &mut Access::new(cx, &stores, &[]));
            let sent = result.and(sent)?;
            Ok(Fired {
                sent,
                again,
                open: None,
            })
        };
        let every = self.every;
        Tick {
            id: Some(self.id),
            due: Arc::new(move |_, before, now| before / every < now / every),
            gate: None,
            name: self.name,
            scope,
            call: Arc::new(call),
        }
    }
}
