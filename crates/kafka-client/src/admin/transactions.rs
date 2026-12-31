//! Transactions, and the producers that partitions know.

use std::collections::BTreeSet;
use std::time::Duration;

use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::describe_producers_request::TopicRequest;
use kafka_protocol::messages::write_txn_markers_request::{
    WritableTxnMarker, WritableTxnMarkerTopic,
};
use kafka_protocol::messages::write_txn_markers_response::WritableTxnMarkerResult;
use kafka_protocol::messages::{
    DescribeProducersRequest, DescribeTransactionsRequest, InitProducerIdRequest,
    ListTransactionsRequest, ProducerId, TransactionalId, WriteTxnMarkersRequest,
};

use super::driver::{Node, Reply, Route};
use super::groups::coordinator_error;
use super::run::{Api, Call, Sent, start};
use super::{
    Admin, Results, by_topic, check, invalid_partition, missing, split, str_bytes, topic_name,
};
use crate::client::Coordinator;
use crate::conn::Conn;
use crate::{Result, TopicPartition};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum TransactionState {
    Ongoing,
    PrepareAbort,
    PrepareCommit,
    CompleteAbort,
    CompleteCommit,
    Empty,
    PrepareEpochFence,
    Unknown,
}

impl TransactionState {
    const ALL: [TransactionState; 8] = [
        TransactionState::Ongoing,
        TransactionState::PrepareAbort,
        TransactionState::PrepareCommit,
        TransactionState::CompleteAbort,
        TransactionState::CompleteCommit,
        TransactionState::Empty,
        TransactionState::PrepareEpochFence,
        TransactionState::Unknown,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            TransactionState::Ongoing => "Ongoing",
            TransactionState::PrepareAbort => "PrepareAbort",
            TransactionState::PrepareCommit => "PrepareCommit",
            TransactionState::CompleteAbort => "CompleteAbort",
            TransactionState::CompleteCommit => "CompleteCommit",
            TransactionState::Empty => "Empty",
            TransactionState::PrepareEpochFence => "PrepareEpochFence",
            TransactionState::Unknown => "Unknown",
        }
    }

    fn parse(name: &str) -> Self {
        let is = |s: &TransactionState| s.as_str() == name;
        let found = Self::ALL.into_iter().find(is);
        found.unwrap_or(TransactionState::Unknown)
    }
}

/// Which transactions [`Admin::list_transactions`] lists. Nothing named means all.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ListTransactionsOptions {
    pub states: BTreeSet<TransactionState>,
    pub producer_ids: BTreeSet<i64>,
    /// Only those that have been running for this long. Kafka 3.8.
    pub duration: Option<Duration>,
    /// A regular expression. Kafka 4.0.
    pub transactional_id_pattern: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransactionListing {
    pub transactional_id: String,
    pub producer_id: i64,
    pub state: TransactionState,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransactionDescription {
    pub coordinator: i32,
    pub state: TransactionState,
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub timeout: Duration,
    pub start_time_ms: Option<i64>,
    pub partitions: BTreeSet<TopicPartition>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProducerIdAndEpoch {
    pub producer_id: i64,
    pub epoch: i16,
}

/// A transaction that hangs on a partition. [`Admin::describe_producers`] says what to put in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AbortTransactionSpec {
    pub partition: TopicPartition,
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub coordinator_epoch: i32,
}

/// A producer as the leader of a partition knows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProducerState {
    pub producer_id: i64,
    pub producer_epoch: i32,
    pub last_sequence: i32,
    pub last_timestamp: i64,
    pub coordinator_epoch: Option<i32>,
    pub current_transaction_start_offset: Option<i64>,
}

fn transaction(id: &str) -> Route {
    Route::Coordinator(Coordinator::Transaction, id.to_string())
}

fn transactional_id(id: &str) -> TransactionalId {
    TransactionalId(str_bytes(id))
}

/// InitProducerId takes one transactional ID, so each has a request of its own.
struct FenceProducers {
    timeout: Duration,
}

impl Api for FenceProducers {
    type Key = String;
    type Value = ProducerIdAndEpoch;
    type Response = kafka_protocol::messages::InitProducerIdResponse;

    fn route(&self, id: &String) -> Route {
        transaction(id)
    }

    fn send(
        &mut self,
        conn: &Conn,
        _: Node,
        ids: &[String],
        timeout: Duration,
    ) -> Result<Sent<String, Self::Response>> {
        let (_, answer) = start(conn, 0..=5, timeout, |_| {
            InitProducerIdRequest::default()
                .with_transactional_id(Some(transactional_id(&ids[0])))
                .with_transaction_timeout_ms(self.timeout.as_millis() as i32)
        })?;
        Ok((ids[..1].to_vec(), answer))
    }

    fn receive(
        &mut self,
        _: Node,
        ids: &[String],
        response: Self::Response,
    ) -> Result<Reply<String, ProducerIdAndEpoch>> {
        let mut reply = Reply::default();
        match check("InitProducerId", response.error_code, None) {
            Ok(()) => {
                let id = ProducerIdAndEpoch {
                    producer_id: response.producer_id.0,
                    epoch: response.producer_epoch,
                };
                reply.done.push((ids[0].clone(), Ok(id)));
            }
            // The old transaction is still being ended.
            Err(e) if e.code() == Some(ResponseError::ConcurrentTransactions) => {}
            Err(e) => coordinator_error(&mut reply, &ids[0], e),
        }
        Ok(reply)
    }
}

/// The response to WriteTxnMarkers has to be about what was asked, and nothing else.
fn marker_error(spec: &AbortTransactionSpec, markers: &[WritableTxnMarkerResult]) -> Result<()> {
    let (topic, partition) = &spec.partition;
    let code = match markers {
        [marker] if marker.producer_id.0 == spec.producer_id => match marker.topics.as_slice() {
            [t] if t.name.0.as_str() == topic => match t.partitions.as_slice() {
                [p] if p.partition_index == *partition => Some(p.error_code),
                _ => None,
            },
            _ => None,
        },
        _ => None,
    };
    match code {
        Some(code) => check("WriteTxnMarkers", code, None),
        None => Err(missing("WriteTxnMarkers")),
    }
}

impl Admin {
    /// The transactions that each broker coordinates.
    pub async fn list_transactions(&self) -> Result<Results<i32, Vec<TransactionListing>>> {
        self.list_transactions_with(Default::default()).await
    }

    pub async fn list_transactions_with(
        &self,
        options: ListTransactionsOptions,
    ) -> Result<Results<i32, Vec<TransactionListing>>> {
        let (brokers, rest) = self.all_brokers().await?;
        let pattern = options.transactional_id_pattern.as_deref();
        let oldest = if pattern.is_some_and(|p| !p.is_empty()) {
            2
        } else {
            i16::from(options.duration.is_some())
        };
        let call = Call::new(
            |&id: &i32| Route::Broker(id),
            oldest..=2,
            |_: &[i32], version, _| {
                let states = options.states.iter().map(|s| str_bytes(s.as_str()));
                let ids = options.producer_ids.iter().map(|&id| ProducerId(id));
                let request = ListTransactionsRequest::default()
                    .with_state_filters(states.collect())
                    .with_producer_id_filters(ids.collect());
                let request = match options.duration {
                    Some(d) => request.with_duration_filter(d.as_millis() as i64),
                    None => request,
                };
                // As in Java, an empty pattern is none.
                let pattern = options.transactional_id_pattern.as_deref();
                let pattern = pattern.filter(|p| !p.is_empty());
                match version >= 2 {
                    true => request.with_transactional_id_pattern(pattern.map(str_bytes)),
                    false => request,
                }
            },
            |_, brokers: &[i32], response| {
                let result = check("ListTransactions", response.error_code, None);
                if let Err(e) = &result
                    && e.code() == Some(ResponseError::CoordinatorLoadInProgress)
                {
                    return Err(e.clone());
                }
                let result = result.map(|()| {
                    let listings = response
                        .transaction_states
                        .iter()
                        .map(|t| TransactionListing {
                            transactional_id: t.transactional_id.0.to_string(),
                            producer_id: t.producer_id.0,
                            state: TransactionState::parse(&t.transaction_state),
                        });
                    listings.collect()
                });
                Ok(Reply {
                    done: vec![(brokers[0], result)],
                    ..Default::default()
                })
            },
        );
        Ok(rest.run(call, brokers).await)
    }

    pub async fn describe_transactions(
        &self,
        ids: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<Results<String, TransactionDescription>> {
        let ids: BTreeSet<String> = ids.into_iter().map(Into::into).collect();
        let call = Call::new(
            |id: &String| transaction(id),
            0..=0,
            |ids: &[String], _, _| {
                let ids = ids.iter().map(|id| transactional_id(id));
                DescribeTransactionsRequest::default().with_transactional_ids(ids.collect())
            },
            |node, ids: &[String], response| {
                let coordinator = match node {
                    Node::Broker(id) => id,
                    Node::Any | Node::Controller => -1,
                };
                let mut reply = Reply::default();
                for t in &response.transaction_states {
                    let id = t.transactional_id.0.to_string();
                    if !ids.contains(&id) {
                        continue;
                    }
                    if let Err(e) = check("DescribeTransactions", t.error_code, None) {
                        coordinator_error(&mut reply, &id, e);
                        continue;
                    }
                    let partitions = t.topics.iter().flat_map(|topic| {
                        let name = topic.topic.0.to_string();
                        topic.partitions.iter().map(move |&p| (name.clone(), p))
                    });
                    let start = t.transaction_start_time_ms;
                    let description = TransactionDescription {
                        coordinator,
                        state: TransactionState::parse(&t.transaction_state),
                        producer_id: t.producer_id.0,
                        producer_epoch: t.producer_epoch,
                        timeout: Duration::from_millis(t.transaction_timeout_ms.max(0) as u64),
                        start_time_ms: (start >= 0).then_some(start),
                        partitions: partitions.collect(),
                    };
                    reply.done.push((id, Ok(description)));
                }
                Ok(reply)
            },
        );
        Ok(self.run(call, ids).await)
    }

    pub async fn abort_transaction(&self, spec: AbortTransactionSpec) -> Result<()> {
        if let Some(e) = invalid_partition(&spec.partition) {
            return Err(e);
        }
        let call = Call::new(
            |key: &TopicPartition| Route::Leader(key.clone()),
            1..=1,
            |_: &[TopicPartition], _, _| {
                let topic = WritableTxnMarkerTopic::default()
                    .with_name(topic_name(&spec.partition.0))
                    .with_partition_indexes(vec![spec.partition.1]);
                let marker = WritableTxnMarker::default()
                    .with_producer_id(ProducerId(spec.producer_id))
                    .with_producer_epoch(spec.producer_epoch)
                    .with_coordinator_epoch(spec.coordinator_epoch)
                    .with_transaction_result(false)
                    .with_topics(vec![topic]);
                WriteTxnMarkersRequest::default().with_markers(vec![marker])
            },
            |_, keys: &[TopicPartition], response| {
                use ResponseError::*;
                let mut reply = Reply::default();
                match marker_error(&spec, &response.markers) {
                    Err(e)
                        if matches!(
                            e.code(),
                            Some(
                                NotLeaderOrFollower
                                    | ReplicaNotAvailable
                                    | BrokerNotAvailable
                                    | UnknownTopicOrPartition
                            )
                        ) =>
                    {
                        reply.unmap.push(keys[0].clone())
                    }
                    result => reply.done.push((keys[0].clone(), result)),
                }
                Ok(reply)
            },
        );
        let results = self.run(call, [spec.partition.clone()]).await;
        results
            .into_values()
            .next()
            .unwrap_or_else(|| Err(missing("WriteTxnMarkers")))
    }

    /// Gives each transactional ID a new epoch, so that its old producer cannot do anything any more.
    pub async fn fence_producers(
        &self,
        ids: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<Results<String, ProducerIdAndEpoch>> {
        let ids: BTreeSet<String> = ids.into_iter().map(Into::into).collect();
        // As in Java, the transaction timeout is the time of the call, or that of one request.
        let timeout = self.timeout;
        let timeout = timeout.unwrap_or(self.client.config().request_timeout);
        Ok(self.run(FenceProducers { timeout }, ids).await)
    }

    /// Aborts the transaction of this ID and fences its producer.
    pub async fn force_terminate_transaction(&self, id: &str) -> Result<()> {
        let ids = BTreeSet::from([id.to_string()]);
        let timeout = self.timeout;
        let timeout = timeout.unwrap_or(self.client.config().request_timeout);
        let results = self.run(FenceProducers { timeout }, ids).await;
        let result = results.into_values().next();
        result
            .unwrap_or_else(|| Err(missing("InitProducerId")))
            .map(drop)
    }

    pub async fn describe_producers(
        &self,
        partitions: impl IntoIterator<Item = TopicPartition>,
    ) -> Result<Results<TopicPartition, Vec<ProducerState>>> {
        self.describe_producers_with(partitions, None).await
    }

    /// The producers as this replica knows them, or the leader of each partition with `None`.
    pub async fn describe_producers_with(
        &self,
        partitions: impl IntoIterator<Item = TopicPartition>,
        broker: Option<i32>,
    ) -> Result<Results<TopicPartition, Vec<ProducerState>>> {
        let (keys, invalid) = split(partitions, invalid_partition);
        let call = Call::new(
            |key: &TopicPartition| match broker {
                Some(id) => Route::Broker(id),
                None => Route::Leader(key.clone()),
            },
            0..=0,
            |keys: &[TopicPartition], _, _| {
                let topics = by_topic(keys.iter().map(|k| (k, ())));
                let topics = topics.into_iter().map(|(topic, ps)| {
                    TopicRequest::default()
                        .with_name(topic_name(topic))
                        .with_partition_indexes(ps.into_iter().map(|(p, ())| p).collect())
                });
                DescribeProducersRequest::default().with_topics(topics.collect())
            },
            |_, keys: &[TopicPartition], response| {
                let mut reply = Reply::default();
                for t in &response.topics {
                    for p in &t.partitions {
                        let key = (t.name.0.to_string(), p.partition_index);
                        if !keys.contains(&key) {
                            continue;
                        }
                        let message = p.error_message.as_ref();
                        if let Err(e) = check("DescribeProducers", p.error_code, message) {
                            match e.code() {
                                Some(ResponseError::NotLeaderOrFollower) if broker.is_none() => {
                                    reply.unmap.push(key)
                                }
                                Some(ResponseError::UnknownTopicOrPartition) => {}
                                _ => reply.done.push((key, Err(e))),
                            }
                            continue;
                        }
                        let producers = p.active_producers.iter().map(|a| {
                            let start = a.current_txn_start_offset;
                            let epoch = a.coordinator_epoch;
                            ProducerState {
                                producer_id: a.producer_id.0,
                                producer_epoch: a.producer_epoch,
                                last_sequence: a.last_sequence,
                                last_timestamp: a.last_timestamp,
                                coordinator_epoch: (epoch >= 0).then_some(epoch),
                                current_transaction_start_offset: (start >= 0).then_some(start),
                            }
                        });
                        reply.done.push((key, Ok(producers.collect())));
                    }
                }
                Ok(reply)
            },
        );
        let mut results = self.run(call, keys).await;
        results.extend(invalid.into_iter().map(|(k, e)| (k, Err(e))));
        Ok(results)
    }
}
