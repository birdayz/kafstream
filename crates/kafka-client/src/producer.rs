//! Idempotent and transactional producer.
//!
//! There are no retries for produce requests: after an error the transaction has to be aborted by
//! creating the producer again. The caller then continues from its last committed offsets.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use futures::future::{BoxFuture, FutureExt};
use futures::stream::{FuturesUnordered, StreamExt};
use kafka_protocol::messages::add_partitions_to_txn_request::AddPartitionsToTxnTopic;
use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
use kafka_protocol::messages::txn_offset_commit_request::{
    TxnOffsetCommitRequestPartition, TxnOffsetCommitRequestTopic,
};
use kafka_protocol::messages::{
    AddOffsetsToTxnRequest, AddPartitionsToTxnRequest, EndTxnRequest, GroupId,
    InitProducerIdRequest, ProduceRequest, ProducerId, TransactionalId, TxnOffsetCommitRequest,
};

use crate::client::{Client, Coordinator, Lane, answer, request, retry, str_bytes, topic_name};
use crate::compression::KafkaCompression;
use crate::error::check;
use crate::records::{BatchBuilder, Stamp};
use crate::{Error, Result};

/// Requests that may be waiting for an answer before `send` waits.
const MAX_INFLIGHT: usize = 8;
const PRODUCE_TIMEOUT: Duration = Duration::from_secs(30);

pub type Topic = Arc<str>;

pub struct OffsetCommit<'a> {
    pub topic: &'a str,
    pub partition: i32,
    /// Next offset to read.
    pub offset: i64,
    pub metadata: &'a str,
}

pub struct Producer {
    client: Client,
    txn_id: Option<String>,
    producer_id: i64,
    epoch: i16,
    codec: KafkaCompression,
    sequences: HashMap<(Topic, i32), i32>,
    /// Partitions the coordinator knows to be part of the open transaction.
    in_txn: HashSet<(Topic, i32)>,
    txn_open: bool,
    inflight: FuturesUnordered<BoxFuture<'static, Result<()>>>,
}

impl Producer {
    /// Associates simulation observations with the coordinator's decision, even on a lost reply.
    #[doc(hidden)]
    pub fn identity(&self) -> (i64, i16) {
        (self.producer_id, self.epoch)
    }

    pub async fn idempotent(client: Client, codec: KafkaCompression) -> Result<Self> {
        let req = InitProducerIdRequest::default()
            // The default is an empty ID, not none.
            .with_transactional_id(None)
            .with_transaction_timeout_ms(60_000)
            .with_producer_id(ProducerId(-1))
            .with_producer_epoch(-1);
        let resp = retry(|| async {
            let resp = request(&*client.any_conn().await?, &req, 4).await?;
            check("InitProducerId", resp.error_code)?;
            Ok(resp)
        })
        .await?;
        Ok(Self::new(
            client,
            None,
            resp.producer_id.0,
            resp.producer_epoch,
            codec,
        ))
    }

    /// Takes over a transactional ID. This aborts a transaction that is still open under this ID and
    /// fences the producer that opened it.
    pub async fn transactional(
        client: Client,
        txn_id: &str,
        timeout: Duration,
        codec: KafkaCompression,
    ) -> Result<Self> {
        let req = InitProducerIdRequest::default()
            .with_transactional_id(Some(TransactionalId(str_bytes(txn_id))))
            .with_transaction_timeout_ms(timeout.as_millis() as i32)
            .with_producer_id(ProducerId(-1))
            .with_producer_epoch(-1);
        let coordinator = (Coordinator::Transaction, txn_id);
        let resp = client
            .coordinator_request(coordinator, "InitProducerId", &req, 4, |r| r.error_code)
            .await?;
        let id = Some(txn_id.to_string());
        Ok(Self::new(
            client,
            id,
            resp.producer_id.0,
            resp.producer_epoch,
            codec,
        ))
    }

    fn new(
        client: Client,
        txn_id: Option<String>,
        producer_id: i64,
        epoch: i16,
        codec: KafkaCompression,
    ) -> Self {
        Producer {
            client,
            txn_id,
            producer_id,
            epoch,
            codec,
            sequences: HashMap::new(),
            in_txn: HashSet::new(),
            txn_open: false,
            inflight: FuturesUnordered::new(),
        }
    }

    /// Sends one batch per partition and empties the builders. Returns once the requests are on
    /// their way; [`flush`](Self::flush) waits for the acknowledgements.
    pub async fn send(
        &mut self,
        batches: impl IntoIterator<Item = (&Topic, i32, &mut BatchBuilder)>,
    ) -> Result<()> {
        let mut encoded = Vec::new();
        for (topic, partition, builder) in batches {
            if builder.is_empty() {
                continue;
            }
            let seq = self
                .sequences
                .entry((topic.clone(), partition))
                .or_insert(0);
            let stamp = Stamp {
                producer_id: self.producer_id,
                producer_epoch: self.epoch,
                base_sequence: *seq,
                transactional: self.txn_id.is_some(),
            };
            // Sequence numbers wrap to 0 after i32::MAX.
            *seq = ((i64::from(*seq) + i64::from(builder.count())) & 0x7fff_ffff) as i32;
            encoded.push((topic.clone(), partition, builder.finish(self.codec, stamp)?));
        }
        if encoded.is_empty() {
            return Ok(());
        }
        self.add_partitions(encoded.iter().map(|(t, p, _)| (t, *p)))
            .await?;

        let mut by_leader: BTreeMap<i32, BTreeMap<Topic, Vec<PartitionProduceData>>> =
            BTreeMap::new();
        for (topic, partition, data) in encoded {
            let leader = self.client.leader(&topic, partition).await?;
            by_leader
                .entry(leader)
                .or_default()
                .entry(topic)
                .or_default()
                .push(
                    PartitionProduceData::default()
                        .with_index(partition)
                        .with_records(Some(data)),
                );
        }
        for (leader, topics) in by_leader {
            while self.inflight.len() >= MAX_INFLIGHT {
                self.inflight.next().await.transpose()?;
            }
            // Whatever goes wrong: the leader may be another one now (K-10).
            let (client, names) = (self.client.clone(), Vec::from_iter(topics.keys().cloned()));
            let forget = move |_: &Error| names.iter().for_each(|t| client.forget_leaders(t));
            let topics = topics
                .into_iter()
                .map(|(t, parts)| {
                    TopicProduceData::default()
                        .with_name(topic_name(&t))
                        .with_partition_data(parts)
                })
                .collect();
            let req = ProduceRequest::default()
                .with_transactional_id(
                    self.txn_id
                        .as_deref()
                        .map(|id| TransactionalId(str_bytes(id))),
                )
                .with_acks(-1)
                .with_timeout_ms(PRODUCE_TIMEOUT.as_millis() as i32)
                .with_topic_data(topics);
            // Sent here and not in the future, so that batches of a partition stay in order.
            let sent = async {
                let conn = self.client.conn(leader, Lane::Produce).await?;
                let reply = conn.send(&req, 9)?;
                Ok((conn, reply))
            };
            let (conn, reply) = sent.await.inspect_err(&forget)?;
            self.inflight.push(Box::pin(async move {
                let result = async {
                    let resp = answer(&conn, reply, PRODUCE_TIMEOUT).await?;
                    for p in resp.responses.iter().flat_map(|t| &t.partition_responses) {
                        check("Produce", p.error_code)?;
                    }
                    Ok(())
                };
                result.await.inspect_err(forget)
            }));
        }
        Ok(())
    }

    /// How many requests are still on their way. Does not wait.
    pub fn in_flight(&mut self) -> Result<usize> {
        while let Some(Some(done)) = self.inflight.next().now_or_never() {
            done?;
        }
        Ok(self.inflight.len())
    }

    /// Waits until all sent batches are acknowledged.
    pub async fn flush(&mut self) -> Result<()> {
        while let Some(r) = self.inflight.next().await {
            r?;
        }
        Ok(())
    }

    /// The coordinator has to know a partition before the first batch of a transaction goes there.
    async fn add_partitions(&mut self, parts: impl Iterator<Item = (&Topic, i32)>) -> Result<()> {
        let Some(txn_id) = &self.txn_id else {
            return Ok(());
        };
        let mut topics: BTreeMap<Topic, Vec<i32>> = BTreeMap::new();
        for (t, p) in parts {
            if self.in_txn.insert((t.clone(), p)) {
                topics.entry(t.clone()).or_default().push(p);
            }
        }
        if topics.is_empty() {
            return Ok(());
        }
        let topics = topics
            .into_iter()
            .map(|(t, ps)| {
                AddPartitionsToTxnTopic::default()
                    .with_name(topic_name(&t))
                    .with_partitions(ps)
            })
            .collect();
        let req = AddPartitionsToTxnRequest::default()
            .with_v3_and_below_transactional_id(TransactionalId(str_bytes(txn_id)))
            .with_v3_and_below_producer_id(ProducerId(self.producer_id))
            .with_v3_and_below_producer_epoch(self.epoch)
            .with_v3_and_below_topics(topics);
        self.txn_open = true;
        let coordinator = (Coordinator::Transaction, txn_id.as_str());
        self.client
            .coordinator_request(coordinator, "AddPartitionsToTxn", &req, 3, |r| {
                r.results_by_topic_v3_and_below
                    .iter()
                    .flat_map(|t| &t.results_by_partition)
                    .map(|p| p.partition_error_code)
                    .find(|c| *c != 0)
                    .unwrap_or(0)
            })
            .await?;
        Ok(())
    }

    /// Commits the transaction together with the input offsets.
    pub async fn commit(&mut self, group: &str, offsets: &[OffsetCommit<'_>]) -> Result<()> {
        self.flush().await?;
        self.stage_offsets(group, offsets).await?;
        if self.txn_open {
            let txn_id = self.txn_id.clone().expect("transactional producer");
            self.end_txn(&txn_id, true).await?;
        }
        Ok(())
    }

    pub async fn abort(&mut self) -> Result<()> {
        // The answers do not matter anymore, but the batches must not arrive after the abort.
        while self.inflight.next().await.is_some() {}
        match self.txn_id.clone() {
            Some(txn_id) if self.txn_open => self.end_txn(&txn_id, false).await,
            _ => Ok(()),
        }
    }

    /// For conformance tests: stop after TxnOffsetCommit, before EndTxn.
    #[doc(hidden)]
    pub async fn stage_offsets(&mut self, group: &str, offsets: &[OffsetCommit<'_>]) -> Result<()> {
        let txn_id = self
            .txn_id
            .as_deref()
            .ok_or_else(|| Error::protocol("not transactional"))?;
        if offsets.is_empty() {
            return Ok(());
        }
        self.txn_open = true;
        let req = AddOffsetsToTxnRequest::default()
            .with_transactional_id(TransactionalId(str_bytes(txn_id)))
            .with_producer_id(ProducerId(self.producer_id))
            .with_producer_epoch(self.epoch)
            .with_group_id(GroupId(str_bytes(group)));
        let coordinator = (Coordinator::Transaction, txn_id);
        self.client
            .coordinator_request(coordinator, "AddOffsetsToTxn", &req, 3, |r| r.error_code)
            .await?;

        let mut topics: BTreeMap<&str, Vec<TxnOffsetCommitRequestPartition>> = BTreeMap::new();
        for o in offsets {
            topics.entry(o.topic).or_default().push(
                TxnOffsetCommitRequestPartition::default()
                    .with_partition_index(o.partition)
                    .with_committed_offset(o.offset)
                    .with_committed_metadata(Some(str_bytes(o.metadata))),
            );
        }
        let topics = topics
            .into_iter()
            .map(|(t, ps)| {
                TxnOffsetCommitRequestTopic::default()
                    .with_name(topic_name(t))
                    .with_partitions(ps)
            })
            .collect();
        // No group generation: the transactional ID already fences old owners.
        let req = TxnOffsetCommitRequest::default()
            .with_transactional_id(TransactionalId(str_bytes(txn_id)))
            .with_group_id(GroupId(str_bytes(group)))
            .with_producer_id(ProducerId(self.producer_id))
            .with_producer_epoch(self.epoch)
            .with_generation_id_or_member_epoch(-1)
            .with_topics(topics);
        self.client
            .coordinator_request(
                (Coordinator::Group, group),
                "TxnOffsetCommit",
                &req,
                3,
                |r| {
                    r.topics
                        .iter()
                        .flat_map(|t| &t.partitions)
                        .map(|p| p.error_code)
                        .find(|c| *c != 0)
                        .unwrap_or(0)
                },
            )
            .await?;
        Ok(())
    }

    async fn end_txn(&mut self, txn_id: &str, commit: bool) -> Result<()> {
        let req = EndTxnRequest::default()
            .with_transactional_id(TransactionalId(str_bytes(txn_id)))
            .with_producer_id(ProducerId(self.producer_id))
            .with_producer_epoch(self.epoch)
            .with_committed(commit);
        let coordinator = (Coordinator::Transaction, txn_id);
        self.client
            .coordinator_request(coordinator, "EndTxn", &req, 3, |r| r.error_code)
            .await?;
        self.in_txn.clear();
        self.txn_open = false;
        Ok(())
    }
}
