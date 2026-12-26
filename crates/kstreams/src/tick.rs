//! One call per crossing, not one call per multiple (T-14).

use std::panic::Location;
use std::sync::Arc;

use anyhow::{Context, ensure};
use bytes::BytesMut;
use kafka_client::records::HeadersRef;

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
    let actual = partition_for(&bytes, partitions as usize) as i32;
    ensure!(
        actual == partition,
        "key {bytes:?} belongs to partition {actual}, expected {partition} of {partitions}"
    );
    Ok(bytes)
}

type Call = dyn Fn(&mut Cx<'_>, i32, i32) -> Result<bool> + Send + Sync;

#[derive(Clone)]
pub(crate) struct Tick {
    pub every: i64,
    pub name: String,
    pub call: Arc<Call>,
}

pub(crate) struct Schedule {
    pub order: usize,
    name: String,
    every: i64,
}

impl Schedule {
    pub fn new<P: Processor>(
        t: &Topology,
        p: &P,
        name: Option<&str>,
        at: &'static Location<'static>,
    ) -> Option<Self> {
        let d = p.tick_every()?;
        let name = format!("{} at {at}", name.unwrap_or(std::any::type_name::<P>()));
        let every = i64::try_from(d.as_millis()).unwrap_or(0);
        if every == 0 || !d.subsec_nanos().is_multiple_of(1_000_000) {
            t.problem(format!("tick_every of {name}: expected positive whole milliseconds fitting in i64, got {d:?}"));
            return None;
        }
        Some(Self {
            name,
            every,
            order: t.tick_order(),
        })
    }

    pub fn bind<P: Processor>(self, p: Arc<P>, stores: Vec<usize>, next: Consumer<P::Out>) -> Tick {
        let call = move |cx: &mut Cx<'_>, partition, partitions| {
            let time = Timestamp::from_millis(cx.time());
            let mut state = P::State::take_partition(&mut Access::new(cx, &stores, &[]));
            let mut sent = Ok(false);
            let mut send = |key, value| {
                if sent.is_ok() {
                    sent = check(&key, partition, partitions).and_then(|bytes| {
                        if !cx.tick_key(&bytes) {
                            // Missing state: no downstream code may see a fictitious empty slot.
                            return Ok(false);
                        }
                        next(
                            cx,
                            Item {
                                key: Some(&bytes),
                                value,
                                raw: None,
                                timestamp: time.as_millis(),
                                headers: HeadersRef::default(),
                            },
                        )
                        .with_context(|| format!("sending key {bytes:?}"))?;
                        Ok(true)
                    });
                }
            };
            let result = p.on_tick(
                &mut state,
                &mut TickContext {
                    time,
                    send: &mut send,
                },
            );
            P::State::return_partition(state, &mut Access::new(cx, &stores, &[]));
            result.and(sent)
        };
        Tick {
            every: self.every,
            name: self.name,
            call: Arc::new(call),
        }
    }
}
