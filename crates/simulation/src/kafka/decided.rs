//! The records decided at EndTxn, even while their markers have yet to arrive.

use std::collections::BTreeMap;
use std::sync::Arc;

use anyhow::{Context, Result, ensure};
use kafka_client::records::batches;

use super::log::Header;
use super::{Cluster, Seen, State, Txn};

type Checkpoint = (String, i32, u64);
pub(super) type Archive = BTreeMap<Checkpoint, Arc<[Seen]>>;

impl State {
    pub(super) fn decided(&self, txn: &Txn) -> Result<Archive> {
        let producer = txn.producer_id;
        let group = self.groups.get("app");
        let pending = group.into_iter().flat_map(|g| g.pending_offsets(producer));
        let mut at = None;
        for ((_, partition), (_, metadata)) in pending {
            // `t1:<epoch>:<task time>:<partition time> <sub-topology>`
            let numbers = metadata.strip_prefix("t1:").and_then(|m| m.split_once(':'));
            let (epoch, _) = numbers.context("checkpoint metadata")?;
            let here: (u64, i32) = (epoch.parse()?, *partition);
            ensure!(
                at.is_none_or(|a| a == here),
                "multiple checkpoints in one decision"
            );
            at = Some(here);
        }
        let mut all = Archive::new();
        for (topic, part) in &txn.partitions {
            if !topic.starts_with("out-") {
                continue;
            }
            let (position, partition) = at.context("output without a checkpoint")?;
            ensure!(partition == *part, "output is in another partition");
            let log = &self.topics[topic][*part as usize];
            let start = log.open_start(producer).unwrap_or(log.end);
            let mut rows = Vec::new();
            let mut buf = Vec::new();
            let first = log.batches.partition_point(|b| b.last < start);
            for b in &log.batches[first..] {
                let header = Header::read(&b.data).context("saved Kafka batch")?;
                if header.producer_id != producer || header.epoch != txn.epoch {
                    continue;
                }
                for batch in batches(b.data.clone())? {
                    for row in batch.records(&mut buf)? {
                        let row = row?;
                        rows.push(Seen {
                            offset: row.offset,
                            key: row.key.map(<[u8]>::to_vec),
                            value: row.value.map(<[u8]>::to_vec),
                        });
                    }
                }
            }
            if !rows.is_empty() {
                all.insert((topic.clone(), *part, position), rows.into());
            }
        }
        Ok(all)
    }
}

impl Cluster {
    pub(crate) fn keep_decided(&self) {
        self.state().decided = Some(Archive::new());
    }

    pub(crate) fn decided_rows(&self, topic: &str, part: i32, to: u64) -> Vec<(u64, Arc<[Seen]>)> {
        let state = self.state();
        state
            .decided
            .as_ref()
            .expect("keeping decisions")
            .range((topic.to_string(), part, 0)..=(topic.to_string(), part, to))
            .map(|((_, _, at), rows)| (*at, rows.clone()))
            .collect()
    }
}
