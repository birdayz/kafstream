//! Answers that a broker could have given instead.

use anyhow::{Result, bail};
use bytes::{Bytes, BytesMut};
use kafka_protocol::error::ResponseError as E;
use kafka_protocol::messages::add_partitions_to_txn_response::{
    AddPartitionsToTxnPartitionResult, AddPartitionsToTxnTopicResult,
};
use kafka_protocol::messages::describe_groups_response::DescribedGroup;
use kafka_protocol::messages::offset_commit_response::{
    OffsetCommitResponsePartition, OffsetCommitResponseTopic,
};
use kafka_protocol::messages::produce_response::{PartitionProduceResponse, TopicProduceResponse};
use kafka_protocol::messages::txn_offset_commit_response::{
    TxnOffsetCommitResponsePartition, TxnOffsetCommitResponseTopic,
};
use kafka_protocol::messages::*;
use kafka_protocol::protocol::{Decodable, Encodable};

use super::Kind;

/// A request or an answer without its length.
pub struct Frame {
    pub api: ApiKey,
    pub version: i16,
    pub id: i32,
    pub client: Option<String>,
}

impl Frame {
    /// Returns the body as well.
    pub fn request(mut frame: Bytes) -> Result<(Frame, RequestKind)> {
        if frame.len() < 8 {
            bail!("a request of {} bytes", frame.len());
        }
        let number = |at: usize| i16::from_be_bytes([frame[at], frame[at + 1]]);
        let (key, version) = (number(0), number(2));
        let Ok(api) = ApiKey::try_from(key) else {
            bail!("unknown API {key}");
        };
        let header = RequestHeader::decode(&mut frame, api.request_header_version(version))?;
        let body = RequestKind::decode(api, &mut frame, version)?;
        let head = Frame {
            api,
            version,
            id: header.correlation_id,
            client: header.client_id.map(|c| c.to_string()),
        };
        Ok((head, body))
    }

    pub fn encode_request(&self, body: &RequestKind) -> Result<Bytes> {
        let mut out = BytesMut::new();
        RequestHeader::default()
            .with_request_api_key(self.api as i16)
            .with_request_api_version(self.version)
            .with_correlation_id(self.id)
            .with_client_id(self.client.clone().map(Into::into))
            .encode(&mut out, self.api.request_header_version(self.version))?;
        body.encode(&mut out, self.version)?;
        Ok(out.freeze())
    }

    pub fn answer(&self, frame: Bytes) -> Result<ResponseKind> {
        self.versioned_answer(frame).map(|(_, answer)| answer)
    }

    /// Keep the actual body version when a fault rewrites an answer. ApiVersions
    /// always has header v0, but an unsupported probe can also have a v0 body.
    pub(super) fn versioned_answer(&self, mut frame: Bytes) -> Result<(i16, ResponseKind)> {
        ResponseHeader::decode(&mut frame, self.api.response_header_version(self.version))?;
        if self.api == ApiKey::ApiVersions && self.version > 0 {
            match ResponseKind::decode(self.api, &mut frame.clone(), self.version) {
                Ok(answer) => return Ok((self.version, answer)),
                Err(_) => return Ok((0, ResponseKind::decode(self.api, &mut frame, 0)?)),
            }
        }
        Ok((
            self.version,
            ResponseKind::decode(self.api, &mut frame, self.version)?,
        ))
    }

    pub fn encode_answer(&self, body: &ResponseKind) -> Result<Bytes> {
        let mut out = BytesMut::new();
        ResponseHeader::default()
            .with_correlation_id(self.id)
            .encode(&mut out, self.api.response_header_version(self.version))?;
        body.encode(&mut out, self.version)?;
        Ok(out.freeze())
    }
}

/// The answer to a request that has no effect because of an error. `None` for a request that only reads: its answer can
/// be changed with [`fail`] instead.
pub fn refuse(request: &RequestKind, code: i16) -> Option<ResponseKind> {
    Some(match request {
        RequestKind::Produce(r) => {
            let topics = r.topic_data.iter().map(|t| {
                let parts = t.partition_data.iter().map(|p| {
                    PartitionProduceResponse::default()
                        .with_index(p.index)
                        .with_base_offset(-1)
                        .with_error_code(code)
                });
                TopicProduceResponse::default()
                    .with_name(t.name.clone())
                    .with_topic_id(t.topic_id)
                    .with_partition_responses(parts.collect())
            });
            ProduceResponse::default()
                .with_responses(topics.collect())
                .into()
        }
        RequestKind::OffsetCommit(r) => {
            let topics = r.topics.iter().map(|t| {
                let parts = t.partitions.iter().map(|p| {
                    OffsetCommitResponsePartition::default()
                        .with_partition_index(p.partition_index)
                        .with_error_code(code)
                });
                OffsetCommitResponseTopic::default()
                    .with_name(t.name.clone())
                    .with_topic_id(t.topic_id)
                    .with_partitions(parts.collect())
            });
            OffsetCommitResponse::default()
                .with_topics(topics.collect())
                .into()
        }
        RequestKind::TxnOffsetCommit(r) => {
            let topics = r.topics.iter().map(|t| {
                let parts = t.partitions.iter().map(|p| {
                    TxnOffsetCommitResponsePartition::default()
                        .with_partition_index(p.partition_index)
                        .with_error_code(code)
                });
                TxnOffsetCommitResponseTopic::default()
                    .with_name(t.name.clone())
                    .with_topic_id(t.topic_id)
                    .with_partitions(parts.collect())
            });
            TxnOffsetCommitResponse::default()
                .with_topics(topics.collect())
                .into()
        }
        RequestKind::AddPartitionsToTxn(r) => {
            let topics = r.v3_and_below_topics.iter().map(|t| {
                let parts = t.partitions.iter().map(|p| {
                    AddPartitionsToTxnPartitionResult::default()
                        .with_partition_index(*p)
                        .with_partition_error_code(code)
                });
                AddPartitionsToTxnTopicResult::default()
                    .with_name(t.name.clone())
                    .with_results_by_partition(parts.collect())
            });
            AddPartitionsToTxnResponse::default()
                .with_error_code(code)
                .with_results_by_topic_v3_and_below(topics.collect())
                .into()
        }
        RequestKind::InitProducerId(_) => InitProducerIdResponse::default()
            .with_error_code(code)
            .with_producer_id((-1).into())
            .with_producer_epoch(-1)
            .into(),
        RequestKind::AddOffsetsToTxn(_) => AddOffsetsToTxnResponse::default()
            .with_error_code(code)
            .into(),
        RequestKind::EndTxn(_) => EndTxnResponse::default().with_error_code(code).into(),
        RequestKind::JoinGroup(r) => JoinGroupResponse::default()
            .with_error_code(code)
            .with_generation_id(-1)
            .with_member_id(r.member_id.clone())
            .into(),
        RequestKind::SyncGroup(_) => SyncGroupResponse::default().with_error_code(code).into(),
        RequestKind::ConsumerGroupHeartbeat(_) => ConsumerGroupHeartbeatResponse::default()
            .with_error_code(code)
            .into(),
        RequestKind::Heartbeat(_) => HeartbeatResponse::default().with_error_code(code).into(),
        RequestKind::DescribeGroups(r) => {
            let groups = r.groups.iter().map(|id| {
                DescribedGroup::default()
                    .with_group_id(id.clone())
                    .with_error_code(code)
            });
            DescribeGroupsResponse::default()
                .with_groups(groups.collect())
                .into()
        }
        RequestKind::LeaveGroup(_) => LeaveGroupResponse::default().with_error_code(code).into(),
        _ => return None,
    })
}

/// The codes of an answer: one for all of it, or one for each partition.
fn codes(answer: &mut ResponseKind) -> Vec<&mut i16> {
    macro_rules! parts {
        ($topics:expr, $parts:ident) => {
            ($topics.iter_mut())
                .flat_map(|t| &mut t.$parts)
                .map(|p| &mut p.error_code)
                .collect()
        };
    }
    match answer {
        ResponseKind::Produce(r) => parts!(r.responses, partition_responses),
        ResponseKind::Fetch(r) => parts!(r.responses, partitions),
        ResponseKind::ListOffsets(r) => parts!(r.topics, partitions),
        ResponseKind::OffsetCommit(r) => parts!(r.topics, partitions),
        ResponseKind::TxnOffsetCommit(r) => parts!(r.topics, partitions),
        ResponseKind::OffsetForLeaderEpoch(r) => parts!(r.topics, partitions),
        // Which one counts depends on the version.
        ResponseKind::OffsetFetch(r) => {
            let groups = r.groups.iter_mut().map(|g| &mut g.error_code);
            groups.chain([&mut r.error_code]).collect()
        }
        ResponseKind::Metadata(r) => r.topics.iter_mut().map(|t| &mut t.error_code).collect(),
        ResponseKind::AddPartitionsToTxn(r) => (r.results_by_topic_v3_and_below.iter_mut())
            .flat_map(|t| &mut t.results_by_partition)
            .map(|p| &mut p.partition_error_code)
            .collect(),
        ResponseKind::FindCoordinator(r) => {
            let all = r.coordinators.iter_mut().map(|c| &mut c.error_code);
            all.chain([&mut r.error_code]).collect()
        }
        ResponseKind::CreateTopics(r) => r.topics.iter_mut().map(|t| &mut t.error_code).collect(),
        ResponseKind::DeleteTopics(r) => {
            r.responses.iter_mut().map(|t| &mut t.error_code).collect()
        }
        ResponseKind::ApiVersions(r) => vec![&mut r.error_code],
        ResponseKind::InitProducerId(r) => vec![&mut r.error_code],
        ResponseKind::AddOffsetsToTxn(r) => vec![&mut r.error_code],
        ResponseKind::EndTxn(r) => vec![&mut r.error_code],
        ResponseKind::JoinGroup(r) => vec![&mut r.error_code],
        ResponseKind::SyncGroup(r) => vec![&mut r.error_code],
        ResponseKind::ConsumerGroupHeartbeat(r) => vec![&mut r.error_code],
        ResponseKind::Heartbeat(r) => vec![&mut r.error_code],
        ResponseKind::DescribeGroups(r) => r.groups.iter_mut().map(|g| &mut g.error_code).collect(),
        ResponseKind::LeaveGroup(r) => vec![&mut r.error_code],
        _ => Vec::new(),
    }
}

/// Changes an answer into an error, for all partitions or only for one of them.
pub fn fail(answer: &mut ResponseKind, code: i16, only: Option<u8>) {
    let mut codes = codes(answer);
    let n = codes.len();
    match only {
        Some(i) if n > 0 => *codes[usize::from(i) % n] = code,
        _ => codes.into_iter().for_each(|c| *c = code),
    }
    // What is behind an error is not there.
    match answer {
        ResponseKind::Fetch(r) => {
            for p in r.responses.iter_mut().flat_map(|t| &mut t.partitions) {
                if p.error_code != 0 {
                    p.records = None;
                }
            }
        }
        ResponseKind::Metadata(r) => {
            let failed = |t: &&mut metadata_response::MetadataResponseTopic| t.error_code != 0;
            r.topics
                .iter_mut()
                .filter(failed)
                .for_each(|t| t.partitions.clear());
        }
        ResponseKind::FindCoordinator(r) if r.error_code != 0 => r.node_id = (-1).into(),
        ResponseKind::InitProducerId(r) => {
            (r.producer_id, r.producer_epoch) = ((-1).into(), -1);
        }
        _ => {}
    }
}

pub fn throttle(answer: &mut ResponseKind, ms: i32) {
    macro_rules! set {
        ($($kind:ident),*) => {
            match answer {
                $(ResponseKind::$kind(r) => r.throttle_time_ms = ms,)*
                _ => {}
            }
        };
    }
    set!(
        Produce,
        Fetch,
        ListOffsets,
        Metadata,
        OffsetCommit,
        OffsetFetch,
        FindCoordinator,
        JoinGroup,
        Heartbeat,
        ConsumerGroupHeartbeat,
        LeaveGroup,
        SyncGroup,
        ApiVersions,
        CreateTopics,
        DeleteTopics,
        InitProducerId,
        AddPartitionsToTxn,
        AddOffsetsToTxn,
        EndTxn,
        TxnOffsetCommit
    );
}

/// Changes the bytes of the records.
pub fn records(answer: &mut ResponseKind, change: impl Fn(&mut BytesMut)) {
    if let ResponseKind::Fetch(r) = answer {
        for p in r.responses.iter_mut().flat_map(|t| &mut t.partitions) {
            if let Some(records) = p.records.take() {
                let mut data = BytesMut::from(&records[..]);
                if !data.is_empty() {
                    change(&mut data);
                }
                p.records = Some(data.freeze());
            }
        }
    }
}

/// Errors that a broker can give at any time, also if the client has done nothing wrong.
pub fn possible(api: ApiKey, kind: Kind) -> &'static [E] {
    use ApiKey as A;
    match (kind, api) {
        (Kind::Passing, A::Produce) => &[
            E::NotLeaderOrFollower,
            E::LeaderNotAvailable,
            E::UnknownTopicOrPartition,
            E::NotEnoughReplicas,
            E::KafkaStorageError,
            E::CorruptMessage,
            E::NetworkException,
            E::RequestTimedOut,
        ],
        (Kind::AfterEffect, A::Produce) => &[
            E::RequestTimedOut,
            E::NotEnoughReplicasAfterAppend,
            E::NotLeaderOrFollower,
        ],
        (Kind::Final, A::Produce) => &[
            E::MessageTooLarge,
            E::RecordListTooLarge,
            E::InvalidRecord,
            E::InvalidTopicException,
            E::TopicAuthorizationFailed,
            E::ClusterAuthorizationFailed,
            E::TransactionalIdAuthorizationFailed,
            E::PolicyViolation,
            E::InvalidProducerEpoch,
            E::ProducerFenced,
            E::InvalidTxnState,
            E::InvalidProducerIdMapping,
            E::UnknownServerError,
        ],
        (_, A::Fetch) if kind != Kind::Final => &[
            E::NotLeaderOrFollower,
            E::ReplicaNotAvailable,
            E::KafkaStorageError,
            E::FencedLeaderEpoch,
            E::UnknownLeaderEpoch,
            E::OffsetNotAvailable,
            E::UnknownTopicOrPartition,
            E::UnknownServerError,
        ],
        (_, A::Fetch) => &[E::TopicAuthorizationFailed, E::CorruptMessage],
        (_, A::ListOffsets) if kind != Kind::Final => &[
            E::NotLeaderOrFollower,
            E::ReplicaNotAvailable,
            E::KafkaStorageError,
            E::OffsetNotAvailable,
            E::LeaderNotAvailable,
            E::FencedLeaderEpoch,
            E::UnknownLeaderEpoch,
            E::UnknownTopicOrPartition,
        ],
        (_, A::Metadata) if kind != Kind::Final => {
            &[E::LeaderNotAvailable, E::UnknownTopicOrPartition]
        }
        (_, A::ListOffsets | A::Metadata) => &[E::TopicAuthorizationFailed, E::UnknownServerError],
        (Kind::Final, A::JoinGroup | A::ConsumerGroupHeartbeat) => &[
            E::GroupAuthorizationFailed,
            E::GroupMaxSizeReached,
            E::UnknownServerError,
        ],
        (Kind::Final, A::SyncGroup | A::Heartbeat | A::LeaveGroup | A::OffsetFetch) => {
            &[E::GroupAuthorizationFailed, E::UnknownServerError]
        }
        (Kind::Final, A::OffsetCommit) => &[
            E::GroupAuthorizationFailed,
            E::TopicAuthorizationFailed,
            E::OffsetMetadataTooLarge,
            E::InvalidCommitOffsetSize,
            E::UnknownServerError,
        ],
        (Kind::Final, A::FindCoordinator) => &[
            E::GroupAuthorizationFailed,
            E::TransactionalIdAuthorizationFailed,
            E::UnknownServerError,
        ],
        (Kind::Final, _) => &[
            E::TransactionalIdAuthorizationFailed,
            E::ClusterAuthorizationFailed,
            E::ProducerFenced,
            E::InvalidTxnState,
            E::InvalidProducerIdMapping,
            E::UnknownServerError,
        ],
        (_, A::SyncGroup | A::Heartbeat) => &[
            E::CoordinatorLoadInProgress,
            E::CoordinatorNotAvailable,
            E::NotCoordinator,
            E::RebalanceInProgress,
            E::UnknownMemberId,
            E::IllegalGeneration,
        ],
        (_, A::ConsumerGroupHeartbeat) => &[
            E::CoordinatorLoadInProgress,
            E::CoordinatorNotAvailable,
            E::NotCoordinator,
            E::UnknownMemberId,
            E::FencedMemberEpoch,
        ],
        (_, A::JoinGroup) => &[
            E::CoordinatorLoadInProgress,
            E::CoordinatorNotAvailable,
            E::NotCoordinator,
            E::UnknownMemberId,
        ],
        (_, A::AddPartitionsToTxn | A::AddOffsetsToTxn | A::EndTxn | A::InitProducerId) => &[
            E::CoordinatorLoadInProgress,
            E::CoordinatorNotAvailable,
            E::NotCoordinator,
            E::ConcurrentTransactions,
        ],
        _ => &[
            E::CoordinatorLoadInProgress,
            E::CoordinatorNotAvailable,
            E::NotCoordinator,
        ],
    }
}
