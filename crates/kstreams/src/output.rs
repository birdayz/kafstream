//! Collects the output of a task until it can be sent.

use bytes::BytesMut;
use kafka_client::partitioner::murmur2_kafka;
use kafka_client::producer::{Producer, Topic};
use kafka_client::records::BatchBuilder;

use crate::Result;
use crate::store::encode;

/// Below the default limit of 1 MiB per batch, even if compression does not help.
const BATCH_BYTES: usize = 900 << 10;

#[derive(Default)]
pub struct Output {
    sinks: Vec<Sink>,
    /// Batches that are complete, in order.
    full: Vec<(Topic, i32, BatchBuilder)>,
    scratch: BytesMut,
    pub(crate) records: u64,
}

struct Sink {
    topic: Topic,
    parts: Vec<BatchBuilder>,
}

/// Partition of a key, the same as in the Java client.
pub fn partition_for(key: &[u8], partitions: usize) -> usize {
    (murmur2_kafka(key) & 0x7fff_ffff) as usize % partitions
}

impl Output {
    pub(crate) fn new(sinks: impl IntoIterator<Item = (Topic, i32)>) -> Self {
        let sink = |(topic, n)| Sink {
            topic,
            parts: (0..n).map(|_| Default::default()).collect(),
        };
        Output {
            sinks: sinks.into_iter().map(sink).collect(),
            ..Default::default()
        }
    }

    /// Sends a record to a sink of the sub-topology, by its index.
    #[inline]
    pub fn send(&mut self, sink: usize, timestamp: i64, key: &[u8], value: Option<&[u8]>) {
        let Sink { topic, parts } = &mut self.sinks[sink];
        let p = partition_for(key, parts.len());
        parts[p].push(timestamp, Some(key), value);
        self.records += 1;
        if parts[p].size() >= BATCH_BYTES {
            self.full
                .push((topic.clone(), p as i32, std::mem::take(&mut parts[p])));
        }
    }

    #[inline]
    pub fn send_message(
        &mut self,
        sink: usize,
        timestamp: i64,
        key: &[u8],
        value: Option<&impl prost::Message>,
    ) {
        let mut buf = std::mem::take(&mut self.scratch);
        buf.clear();
        if let Some(value) = value {
            encode(&mut buf, value);
        }
        self.send(sink, timestamp, key, value.map(|_| &buf[..]));
        self.scratch = buf;
    }

    /// Bytes that wait to be sent, without the batches that are still being filled.
    pub(crate) fn waiting(&self) -> usize {
        self.full.iter().map(|(_, _, b)| b.size()).sum()
    }

    pub(crate) fn take_full(&mut self) -> Batches {
        Batches(std::mem::take(&mut self.full))
    }

    pub(crate) fn take_all(&mut self) -> Batches {
        for s in &mut self.sinks {
            for (p, b) in s
                .parts
                .iter_mut()
                .enumerate()
                .filter(|(_, b)| !b.is_empty())
            {
                self.full
                    .push((s.topic.clone(), p as i32, std::mem::take(b)));
            }
        }
        self.take_full()
    }
}

pub(crate) struct Batches(Vec<(Topic, i32, BatchBuilder)>);

impl Batches {
    /// Sends as many batches as possible per request. A request has one batch per partition at most.
    pub(crate) async fn send(mut self, producer: &mut Producer) -> Result<()> {
        while !self.0.is_empty() {
            let mut seen = std::collections::HashSet::new();
            let (mut now, later) = self
                .0
                .into_iter()
                .partition::<Vec<_>, _>(|(t, p, _)| seen.insert((t.clone(), *p)));
            producer
                .send(now.iter_mut().map(|(t, p, b)| (&*t, *p, b)))
                .await?;
            self.0 = later;
        }
        Ok(())
    }
}
