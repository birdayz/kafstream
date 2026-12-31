//! Coordinator discovery and the legacy and batched group offset wire formats.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering::Relaxed;

use base64::{
    Engine,
    engine::general_purpose::{URL_SAFE, URL_SAFE_NO_PAD},
};
use kafka_protocol::error::ResponseError as E;
use kafka_protocol::messages::delete_groups_response::DeletableGroupResult;
use kafka_protocol::messages::find_coordinator_response::Coordinator;
use kafka_protocol::messages::offset_fetch_request::{
    OffsetFetchRequestGroup, OffsetFetchRequestTopics,
};
use kafka_protocol::messages::offset_fetch_response::{
    OffsetFetchResponseGroup, OffsetFetchResponsePartition, OffsetFetchResponsePartitions,
    OffsetFetchResponseTopic, OffsetFetchResponseTopics,
};
use kafka_protocol::messages::{
    DeleteGroupsRequest, DeleteGroupsResponse, FindCoordinatorRequest, FindCoordinatorResponse,
    OffsetFetchRequest, OffsetFetchResponse,
};

use super::super::{State, text};
use super::{Cluster, Group, Phase};

const INVALID_REQUEST: &str = "This most likely occurs because of a request being malformed by the client library or the message was sent to an incompatible broker. See the broker logs for more details.";

fn share_key(key: &str) -> bool {
    let mut fields = key.trim_end_matches(':').split(':');
    let (Some(group), Some(topic), Some(partition), None) =
        (fields.next(), fields.next(), fields.next(), fields.next())
    else {
        return false;
    };
    !group.trim_matches(|c| c <= '\u{20}').is_empty()
        && topic.len() <= 24
        && URL_SAFE_NO_PAD
            .decode(topic)
            .or_else(|_| URL_SAFE.decode(topic))
            .is_ok_and(|id| id.len() == 16)
        && partition.parse::<i32>().is_ok()
}

impl Cluster {
    pub(in crate::kafka) fn find_coordinator(
        &self,
        version: i16,
        req: FindCoordinatorRequest,
    ) -> FindCoordinatorResponse {
        let state = self.state();
        let lookup = |key: &str| match req.key_type {
            0 => Ok(state.group_broker(key)),
            1 => Ok(state.txn_broker(key)),
            // There is no share state topic in the simulator.
            2 if version >= 6 && share_key(key) => Err(E::CoordinatorNotAvailable),
            _ => Err(E::InvalidRequest),
        };
        if version < 4 {
            return match lookup(&req.key) {
                Ok(node) => FindCoordinatorResponse::default()
                    .with_node_id(node.into())
                    .with_host(text(&format!("kafka-{node}")))
                    .with_port(9092)
                    .with_error_message(Some(text("NONE"))),
                Err(e) => FindCoordinatorResponse::default()
                    .with_node_id((-1).into())
                    .with_port(-1)
                    .with_error_code(e.code())
                    .with_error_message(Some(text(INVALID_REQUEST))),
            };
        }
        let answers = req
            .coordinator_keys
            .into_iter()
            .map(|key| {
                let found = lookup(&key);
                let answer = Coordinator::default().with_key(key);
                match found {
                    Ok(node) => answer
                        .with_node_id(node.into())
                        .with_host(text(&format!("kafka-{node}")))
                        .with_port(9092),
                    Err(e) => {
                        let mut answer = answer
                            .with_node_id((-1).into())
                            .with_port(-1)
                            .with_error_code(e.code());
                        // Kafka's thrown InvalidRequest (unknown type) includes the error description;
                        // an invalid/unsupported share key follows the per-key response path instead.
                        if req.key_type != 2 {
                            answer = answer.with_error_message(Some(text(INVALID_REQUEST)));
                        }
                        answer
                    }
                }
            })
            .collect();
        FindCoordinatorResponse::default().with_coordinators(answers)
    }

    pub(in crate::kafka) fn offset_fetch(
        &self,
        broker: i32,
        version: i16,
        req: OffsetFetchRequest,
    ) -> OffsetFetchResponse {
        let state = self.state();
        let fetch = |request| fetch_group(&state, broker, version, req.require_stable, request);
        if version >= 8 {
            return OffsetFetchResponse::default()
                .with_groups(req.groups.into_iter().map(fetch).collect());
        }
        let group = fetch(
            OffsetFetchRequestGroup::default()
                .with_group_id(req.group_id)
                .with_topics(req.topics.map(|topics| {
                    topics
                        .into_iter()
                        .map(|t| {
                            OffsetFetchRequestTopics::default()
                                .with_name(t.name)
                                .with_partition_indexes(t.partition_indexes)
                        })
                        .collect()
                })),
        );
        let topics = group
            .topics
            .into_iter()
            .map(|t| {
                OffsetFetchResponseTopic::default()
                    .with_name(t.name)
                    .with_partitions(
                        t.partitions
                            .into_iter()
                            .map(|p| {
                                OffsetFetchResponsePartition::default()
                                    .with_partition_index(p.partition_index)
                                    .with_committed_offset(p.committed_offset)
                                    .with_committed_leader_epoch(p.committed_leader_epoch)
                                    .with_metadata(p.metadata)
                                    .with_error_code(p.error_code)
                            })
                            .collect(),
                    )
            })
            .collect();
        OffsetFetchResponse::default()
            .with_error_code(group.error_code)
            .with_topics(topics)
    }

    pub(in crate::kafka) fn delete_groups(
        &self,
        broker: i32,
        req: DeleteGroupsRequest,
    ) -> DeleteGroupsResponse {
        let mut state = self.state();
        let redpanda = self.redpanda.load(Relaxed);
        let mut asked = BTreeSet::new();
        let results = req
            .groups_names
            .into_iter()
            .filter(|id| redpanda || asked.insert(id.clone()))
            .map(|id| {
                let result = if state.group_broker(&id) != broker {
                    Err(E::NotCoordinator)
                } else {
                    state
                        .groups
                        .get_mut(id.0.as_str())
                        .ok_or(E::GroupIdNotFound)
                        .and_then(|group| {
                            if !group.known() {
                                return Err(E::GroupIdNotFound);
                            }
                            if group.phase != Phase::Empty
                                || group
                                    .consumer
                                    .as_ref()
                                    .is_some_and(|consumer| !consumer.empty())
                                || group
                                    .consumer
                                    .as_ref()
                                    .is_some_and(|consumer| !consumer.empty())
                                || (redpanda && !group.redpanda_enrolled.is_empty())
                            {
                                return Err(E::NonEmptyGroup);
                            }
                            // Leave the ID counter, so an old announced member cannot join a replacement group.
                            *group = Group {
                                next_member: group.next_member,
                                ..Group::default()
                            };
                            Ok(())
                        })
                };
                if result.is_ok() {
                    state.catalog.publish(&id);
                }
                DeletableGroupResult::default()
                    .with_group_id(id)
                    .with_error_code(super::super::code(result))
            })
            .collect();
        DeleteGroupsResponse::default().with_results(results)
    }
}

fn fetch_group(
    state: &State,
    broker: i32,
    version: i16,
    stable: bool,
    req: OffsetFetchRequestGroup,
) -> OffsetFetchResponseGroup {
    let name = req.group_id.0.as_str();
    let here = state.group_broker(name) == broker;
    if !here && version >= 2 {
        return OffsetFetchResponseGroup::default()
            .with_group_id(req.group_id)
            .with_error_code(E::NotCoordinator.code());
    }
    let group = state.groups.get(name);
    if let Some(consumer) = group.and_then(|g| g.consumer.as_ref())
        && let Err(error) = consumer.validate_fetch(req.member_id.as_deref(), req.member_epoch)
    {
        return OffsetFetchResponseGroup::default()
            .with_group_id(req.group_id)
            .with_error_code(error.code());
    }
    let asked = req.topics.unwrap_or_else(|| {
        // A null topics field requests all committed offsets, not partitions with only pending offsets.
        let mut all = BTreeMap::<&str, Vec<i32>>::new();
        for (topic, partition) in group.into_iter().flat_map(|g| g.offsets.keys()) {
            all.entry(topic).or_default().push(*partition);
        }
        all.into_iter()
            .map(|(topic, parts)| {
                OffsetFetchRequestTopics::default()
                    .with_name(text(topic).into())
                    .with_partition_indexes(parts)
            })
            .collect()
    });
    let topics = asked
        .into_iter()
        .map(|t| {
            let partitions = t
                .partition_indexes
                .into_iter()
                .map(|partition| {
                    let answer = OffsetFetchResponsePartitions::default()
                        .with_partition_index(partition)
                        .with_committed_offset(-1);
                    if !here {
                        // Version 1 has no group-level error field.
                        return answer.with_error_code(E::NotCoordinator.code());
                    }
                    let Some(group) = group else {
                        return answer;
                    };
                    let of = (t.name.0.to_string(), partition);
                    if stable && group.is_pending(&of) {
                        return answer.with_error_code(E::UnstableOffsetCommit.code());
                    }
                    match group.offsets.get(&of) {
                        Some(offset) => answer
                            .with_committed_offset(offset.value.0)
                            .with_committed_leader_epoch(offset.leader_epoch)
                            .with_metadata(Some(text(&offset.value.1))),
                        None => answer,
                    }
                })
                .collect();
            OffsetFetchResponseTopics::default()
                .with_name(t.name)
                .with_partitions(partitions)
        })
        .collect();
    OffsetFetchResponseGroup::default()
        .with_group_id(req.group_id)
        .with_topics(topics)
}
