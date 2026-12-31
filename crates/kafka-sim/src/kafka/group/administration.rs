//! Offset access and descriptions shared by both group protocols.

use std::sync::atomic::Ordering::Relaxed;

use bytes::{Buf, Bytes};
use kafka_protocol::error::ResponseError as E;
use kafka_protocol::messages::consumer_protocol_subscription::ConsumerProtocolSubscription;
use kafka_protocol::messages::describe_groups_response::{DescribedGroup, DescribedGroupMember};
use kafka_protocol::messages::list_groups_response::ListedGroup;
use kafka_protocol::messages::offset_commit_response::{
    OffsetCommitResponsePartition, OffsetCommitResponseTopic,
};
use kafka_protocol::messages::offset_delete_response::{
    OffsetDeleteResponsePartition, OffsetDeleteResponseTopic,
};
use kafka_protocol::messages::{
    DescribeGroupsRequest, DescribeGroupsResponse, ListGroupsRequest, ListGroupsResponse,
    OffsetCommitRequest, OffsetCommitResponse, OffsetDeleteRequest, OffsetDeleteResponse,
};
use kafka_protocol::protocol::Decodable;

use super::super::{Era, State, code, text};
use super::{Cluster, Group, Phase};

impl Group {
    pub(in crate::kafka) fn known(&self) -> bool {
        self.registered
            || self.consumer.is_some()
            || !self.members.is_empty()
            || self.generation != 0
            || !self.offsets.is_empty()
            || !self.pending.is_empty()
    }

    fn state_name(&self) -> &'static str {
        if let Some(consumer) = &self.consumer {
            return consumer.state_name();
        }
        match self.phase {
            Phase::Empty => "Empty",
            Phase::Joining => "PreparingRebalance",
            Phase::Syncing => "CompletingRebalance",
            Phase::Stable => "Stable",
        }
    }

    fn group_type(&self) -> &'static str {
        if self.consumer.is_some() {
            "consumer"
        } else {
            "classic"
        }
    }

    fn subscribes_to(&self, topic: &str) -> bool {
        if let Some(consumer) = &self.consumer {
            return consumer.subscribes_to(topic);
        }
        self.members.values().any(|m| {
            let mut metadata = m.metadata(self.protocol_name.as_ref());
            // If we cannot read the subscription, it is not safe to delete its offsets.
            if metadata.remaining() < 2 {
                return true;
            }
            let version = metadata.get_i16();
            ConsumerProtocolSubscription::decode(&mut metadata, version)
                .map_or(true, |s| s.topics.iter().any(|t| t == topic))
        })
    }
}

fn has_partition(
    topics: &std::collections::BTreeMap<String, super::super::Topic>,
    topic: &str,
    part: i32,
) -> bool {
    usize::try_from(part)
        .ok()
        .is_some_and(|p| topics.get(topic).is_some_and(|t| p < t.partitions.len()))
}

impl Cluster {
    pub(in crate::kafka) fn offset_commit(
        &self,
        broker: i32,
        version: i16,
        req: OffsetCommitRequest,
    ) -> OffsetCommitResponse {
        let mut state = self.state();
        let (here, instance) = (
            state.group_broker(&req.group_id) == broker,
            req.group_instance_id.as_deref(),
        );
        let State {
            topics,
            groups,
            catalog,
            ..
        } = &mut *state;
        let any_partition = req.topics.iter().any(|t| {
            t.partitions
                .iter()
                .any(|p| has_partition(topics, &t.name, p.partition_index))
        });
        let name = req.group_id.0.as_str();
        let generation = req.generation_id_or_member_epoch;
        let checked = if !any_partition {
            Ok(())
        } else if !here {
            Err(E::NotCoordinator)
        } else if generation >= 0 && !groups.get(name).is_some_and(Group::known) {
            Err(
                if version < 9 || (self.era != Era::Kafka4_1 && !self.redpanda.load(Relaxed)) {
                    E::IllegalGeneration
                } else {
                    E::GroupIdNotFound
                },
            )
        } else {
            let group = groups.entry(name.to_owned()).or_default();
            if self.uses_group_snapshots() {
                catalog.register(name, group, false);
            }
            group.validate_commit(&req.member_id, instance, generation, version)
        };
        let mut group = groups.get_mut(name);
        let result = req
            .topics
            .into_iter()
            .map(|t| {
                let parts = t
                    .partitions
                    .into_iter()
                    .map(|p| {
                        let result = if !has_partition(topics, &t.name, p.partition_index) {
                            Err(E::UnknownTopicOrPartition)
                        } else {
                            checked.and_then(|()| {
                                self.check_offset_metadata(p.committed_metadata.as_deref(), false)?;
                                if let Some(group) = group.as_deref_mut() {
                                    group.commit_offset(
                                        (t.name.0.to_string(), p.partition_index),
                                        (
                                            p.committed_offset,
                                            p.committed_metadata
                                                .map_or_else(String::new, |s| s.to_string()),
                                        ),
                                        p.committed_leader_epoch,
                                    );
                                    catalog.publish(name);
                                }
                                Ok(())
                            })
                        };
                        OffsetCommitResponsePartition::default()
                            .with_partition_index(p.partition_index)
                            .with_error_code(code(result))
                    })
                    .collect();
                OffsetCommitResponseTopic::default()
                    .with_name(t.name)
                    .with_partitions(parts)
            })
            .collect();
        OffsetCommitResponse::default().with_topics(result)
    }

    pub(in crate::kafka) fn offset_delete(
        &self,
        broker: i32,
        req: OffsetDeleteRequest,
    ) -> OffsetDeleteResponse {
        let mut state = self.state();
        let reject = |error: E| OffsetDeleteResponse::default().with_error_code(error.code());
        let keep_pending = self.redpanda.load(Relaxed);
        if state.group_broker(&req.group_id) != broker {
            return reject(E::NotCoordinator);
        }
        let State { topics, groups, .. } = &mut *state;
        let Some(group) = groups
            .get_mut(req.group_id.0.as_str())
            .filter(|g| g.known())
        else {
            return reject(E::GroupIdNotFound);
        };
        if !group.members.is_empty() && group.protocol_type.as_str() != "consumer" {
            return reject(E::NonEmptyGroup);
        }
        let topics = req
            .topics
            .into_iter()
            .map(|t| {
                let subscribed = group.subscribes_to(&t.name);
                let parts = t
                    .partitions
                    .into_iter()
                    .map(|p| {
                        let result = if !has_partition(topics, &t.name, p.partition_index) {
                            Err(E::UnknownTopicOrPartition)
                        } else if subscribed {
                            Err(E::GroupSubscribedToTopic)
                        } else {
                            group.forget_offset(
                                &(t.name.0.to_string(), p.partition_index),
                                keep_pending,
                            );
                            Ok(())
                        };
                        OffsetDeleteResponsePartition::default()
                            .with_partition_index(p.partition_index)
                            .with_error_code(code(result))
                    })
                    .collect();
                OffsetDeleteResponseTopic::default()
                    .with_name(t.name)
                    .with_partitions(parts)
            })
            .collect();
        OffsetDeleteResponse::default().with_topics(topics)
    }

    pub(in crate::kafka) fn describe_groups(
        &self,
        broker: i32,
        version: i16,
        req: DescribeGroupsRequest,
    ) -> DescribeGroupsResponse {
        let state = self.state();
        let groups = req
            .groups
            .into_iter()
            .map(|id| {
                let answer = DescribedGroup::default().with_group_id(id.clone());
                if state.group_broker(&id) != broker {
                    return answer.with_error_code(E::NotCoordinator.code());
                }
                let Some(group) = state
                    .groups
                    .get(id.0.as_str())
                    .filter(|g| g.known() && g.consumer.is_none() && state.catalog.visible(&id))
                else {
                    let error = if version >= 6 {
                        E::GroupIdNotFound.code()
                    } else {
                        0
                    };
                    return answer
                        .with_error_code(error)
                        .with_group_state(text("Dead"))
                        .with_error_message(
                            (version >= 6).then(|| text(&format!("Group {} not found.", id.0))),
                        );
                };
                let stable = group.phase == Phase::Stable;
                let members = group
                    .members
                    .iter()
                    .map(|(id, member)| {
                        let answer = DescribedGroupMember::default()
                            .with_member_id(text(id))
                            .with_client_id(member.client_id.clone())
                            .with_client_host(text("/127.0.0.1"))
                            .with_group_instance_id(member.instance.as_deref().map(text));
                        if stable {
                            answer
                                .with_member_metadata(member.metadata(group.protocol_name.as_ref()))
                                .with_member_assignment(member.assignment.clone())
                        } else {
                            answer
                                .with_member_metadata(Bytes::new())
                                .with_member_assignment(Bytes::new())
                        }
                    })
                    .collect();
                let protocol = if stable {
                    group.protocol_name.clone().unwrap_or_default()
                } else {
                    Default::default()
                };
                answer
                    .with_group_state(text(group.state_name()))
                    .with_protocol_type(group.protocol_type.clone())
                    .with_protocol_data(protocol)
                    .with_members(members)
            })
            .collect();
        DescribeGroupsResponse::default().with_groups(groups)
    }

    pub(in crate::kafka) fn list_groups(
        &self,
        broker: i32,
        req: ListGroupsRequest,
    ) -> ListGroupsResponse {
        let state = self.state();
        let groups = state
            .groups
            .iter()
            .filter(|(id, g)| {
                g.known()
                    && state.catalog.visible(id)
                    && state.group_broker(id) == broker
                    && (req.types_filter.is_empty()
                        || req
                            .types_filter
                            .iter()
                            .any(|t| t.eq_ignore_ascii_case(g.group_type())))
                    && (req.states_filter.is_empty()
                        || req
                            .states_filter
                            .iter()
                            .any(|s| s.eq_ignore_ascii_case(g.state_name())))
            })
            .map(|(id, g)| {
                ListedGroup::default()
                    .with_group_id(text(id).into())
                    .with_group_type(text(g.group_type()))
                    .with_group_state(text(g.state_name()))
                    .with_protocol_type(if g.consumer.is_some() {
                        text("consumer")
                    } else {
                        g.protocol_type.clone()
                    })
            })
            .collect();
        ListGroupsResponse::default().with_groups(groups)
    }
}
