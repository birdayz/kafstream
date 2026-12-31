//! Share groups (KIP-932) and Streams groups (KIP-1071). The calls about groups of any protocol work for them as well:
//! [`Admin::list_groups_with`] by type, [`Admin::delete_groups`], and for Streams groups the calls about their offsets.

use std::collections::{BTreeMap, BTreeSet};

use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::alter_share_group_offsets_request::{
    AlterShareGroupOffsetsRequestPartition, AlterShareGroupOffsetsRequestTopic,
};
use kafka_protocol::messages::delete_share_group_offsets_request::DeleteShareGroupOffsetsRequestTopic;
use kafka_protocol::messages::describe_share_group_offsets_request::{
    DescribeShareGroupOffsetsRequestGroup, DescribeShareGroupOffsetsRequestTopic,
};
use kafka_protocol::messages::streams_group_describe_response as streams;
use kafka_protocol::messages::{
    AlterShareGroupOffsetsRequest, DeleteShareGroupOffsetsRequest,
    DescribeShareGroupOffsetsRequest, GroupId, ShareGroupDescribeRequest,
    StreamsGroupDescribeRequest,
};

use super::acls::{AclOperation, authorized};
use super::driver::{Reply, Route};
use super::groups::{DescribeGroupsOptions, GroupState, coordinator_error};
use super::run::{Call, single};
use super::{Admin, Node, Results, by_topic, check, missing, str_bytes, topic_name};
use crate::client::Coordinator;
use crate::{Error, OffsetAndMetadata, Result, TopicPartition};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShareMemberDescription {
    pub member_id: String,
    pub client_id: String,
    pub host: String,
    pub assignment: BTreeSet<TopicPartition>,
    pub member_epoch: i32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShareGroupDescription {
    pub group_id: String,
    pub members: Vec<ShareMemberDescription>,
    pub state: GroupState,
    pub coordinator: Node,
    pub group_epoch: i32,
    pub target_assignment_epoch: i32,
    pub authorized_operations: Option<BTreeSet<AclOperation>>,
}

/// A topic that a Streams application makes for itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamsTopic {
    pub partitions: i32,
    pub replication_factor: i16,
    pub configs: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Subtopology {
    pub id: String,
    pub source_topics: Vec<String>,
    pub repartition_sink_topics: Vec<String>,
    pub state_changelog_topics: BTreeMap<String, StreamsTopic>,
    pub repartition_source_topics: BTreeMap<String, StreamsTopic>,
}

/// The partitions of each subtopology, by its ID.
pub type TaskIds = BTreeMap<String, Vec<i32>>;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StreamsAssignment {
    pub active: TaskIds,
    pub standby: TaskIds,
    pub warmup: TaskIds,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamsMemberDescription {
    pub member_id: String,
    pub member_epoch: i32,
    pub instance_id: Option<String>,
    pub rack_id: Option<String>,
    pub client_id: String,
    pub host: String,
    pub topology_epoch: i32,
    pub process_id: String,
    /// Where the application answers queries about its state.
    pub user_endpoint: Option<(String, u16)>,
    pub client_tags: BTreeMap<String, String>,
    /// The offsets and ends of the changelogs, by subtopology and partition.
    pub task_offsets: BTreeMap<(String, i32), i64>,
    pub task_end_offsets: BTreeMap<(String, i32), i64>,
    pub assignment: StreamsAssignment,
    pub target_assignment: StreamsAssignment,
    pub classic: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamsGroupDescription {
    pub group_id: String,
    /// -1 for a group that there is not, as all epochs.
    pub group_epoch: i32,
    pub target_assignment_epoch: i32,
    pub topology_epoch: i32,
    pub subtopologies: Vec<Subtopology>,
    pub members: Vec<StreamsMemberDescription>,
    pub state: GroupState,
    pub coordinator: Node,
    pub authorized_operations: Option<BTreeSet<AclOperation>>,
}

fn group(id: &str) -> Route {
    Route::Coordinator(Coordinator::Group, id.to_string())
}

fn group_id(id: &str) -> GroupId {
    GroupId(str_bytes(id))
}

fn task_ids(tasks: &[streams::TaskIds]) -> TaskIds {
    let tasks = tasks
        .iter()
        .map(|t| (t.subtopology_id.to_string(), t.partitions.clone()));
    tasks.collect()
}

fn streams_assignment(a: &streams::Assignment) -> StreamsAssignment {
    StreamsAssignment {
        active: task_ids(&a.active_tasks),
        standby: task_ids(&a.standby_tasks),
        warmup: task_ids(&a.warmup_tasks),
    }
}

fn streams_member(m: &streams::Member) -> StreamsMemberDescription {
    let offsets = |offsets: &[streams::TaskOffset]| {
        let offsets = offsets
            .iter()
            .map(|o| ((o.subtopology_id.to_string(), o.partition), o.offset));
        offsets.collect()
    };
    let tags = m
        .client_tags
        .iter()
        .map(|t| (t.key.to_string(), t.value.to_string()));
    StreamsMemberDescription {
        member_id: m.member_id.to_string(),
        member_epoch: m.member_epoch,
        instance_id: m.instance_id.as_ref().map(|i| i.to_string()),
        rack_id: m.rack_id.as_ref().map(|r| r.to_string()),
        client_id: m.client_id.to_string(),
        host: m.client_host.to_string(),
        topology_epoch: m.topology_epoch,
        process_id: m.process_id.to_string(),
        user_endpoint: m
            .user_endpoint
            .as_ref()
            .map(|e| (e.host.to_string(), e.port)),
        client_tags: tags.collect(),
        task_offsets: offsets(&m.task_offsets),
        task_end_offsets: offsets(&m.task_end_offsets),
        assignment: streams_assignment(&m.assignment),
        target_assignment: streams_assignment(&m.target_assignment),
        classic: m.is_classic,
    }
}

fn subtopology(s: &streams::Subtopology) -> Subtopology {
    let names = |topics: &[kafka_protocol::messages::TopicName]| {
        topics.iter().map(|t| t.0.to_string()).collect()
    };
    let infos = |topics: &[streams::TopicInfo]| {
        let topics = topics.iter().map(|t| {
            let configs = t
                .topic_configs
                .iter()
                .map(|c| (c.key.to_string(), c.value.to_string()));
            let topic = StreamsTopic {
                partitions: t.partitions,
                replication_factor: t.replication_factor,
                configs: configs.collect(),
            };
            (t.name.0.to_string(), topic)
        });
        topics.collect()
    };
    Subtopology {
        id: s.subtopology_id.to_string(),
        source_topics: names(&s.source_topics),
        repartition_sink_topics: names(&s.repartition_sink_topics),
        state_changelog_topics: infos(&s.state_changelog_topics),
        repartition_source_topics: infos(&s.repartition_source_topics),
    }
}

impl Admin {
    pub async fn describe_share_groups(
        &self,
        ids: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<Results<String, ShareGroupDescription>> {
        self.describe_share_groups_with(ids, Default::default())
            .await
    }

    pub async fn describe_share_groups_with(
        &self,
        ids: impl IntoIterator<Item = impl Into<String>>,
        options: DescribeGroupsOptions,
    ) -> Result<Results<String, ShareGroupDescription>> {
        let ids: BTreeSet<String> = ids.into_iter().map(Into::into).collect();
        let call = Call::new(
            |id: &String| group(id),
            1..=1,
            |ids: &[String], _, _| {
                ShareGroupDescribeRequest::default()
                    .with_group_ids(ids.iter().map(|id| group_id(id)).collect())
                    .with_include_authorized_operations(options.include_authorized_operations)
            },
            |node, ids: &[String], response| {
                let coordinator = self.node(node);
                let mut reply = Reply::default();
                for g in &response.groups {
                    let id = g.group_id.0.to_string();
                    if !ids.contains(&id) {
                        continue;
                    }
                    let message = g.error_message.as_ref();
                    if let Err(e) = check("ShareGroupDescribe", g.error_code, message) {
                        coordinator_error(&mut reply, &id, e);
                        continue;
                    }
                    let members = g.members.iter().map(|m| {
                        let partitions = m.assignment.topic_partitions.iter().flat_map(|t| {
                            let name = t.topic_name.0.to_string();
                            t.partitions.iter().map(move |&p| (name.clone(), p))
                        });
                        ShareMemberDescription {
                            member_id: m.member_id.to_string(),
                            client_id: m.client_id.to_string(),
                            host: m.client_host.to_string(),
                            assignment: partitions.collect(),
                            member_epoch: m.member_epoch,
                        }
                    });
                    let description = ShareGroupDescription {
                        group_id: id.clone(),
                        members: members.collect(),
                        state: GroupState::parse(&g.group_state),
                        coordinator: coordinator.clone(),
                        group_epoch: g.group_epoch,
                        target_assignment_epoch: g.assignment_epoch,
                        authorized_operations: authorized(g.authorized_operations),
                    };
                    reply.done.push((id, Ok(description)));
                }
                Ok(reply)
            },
        );
        Ok(self.run(call, ids).await)
    }

    pub async fn describe_streams_groups(
        &self,
        ids: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<Results<String, StreamsGroupDescription>> {
        self.describe_streams_groups_with(ids, Default::default())
            .await
    }

    pub async fn describe_streams_groups_with(
        &self,
        ids: impl IntoIterator<Item = impl Into<String>>,
        options: DescribeGroupsOptions,
    ) -> Result<Results<String, StreamsGroupDescription>> {
        let ids: BTreeSet<String> = ids.into_iter().map(Into::into).collect();
        let call = Call::new(
            |id: &String| group(id),
            0..=0,
            |ids: &[String], _, _| {
                StreamsGroupDescribeRequest::default()
                    .with_group_ids(ids.iter().map(|id| group_id(id)).collect())
                    .with_include_authorized_operations(options.include_authorized_operations)
            },
            |node, ids: &[String], response| {
                let coordinator = self.node(node);
                let mut reply = Reply::default();
                for g in &response.groups {
                    let id = g.group_id.0.to_string();
                    if !ids.contains(&id) {
                        continue;
                    }
                    let empty = StreamsGroupDescription {
                        group_id: id.clone(),
                        group_epoch: -1,
                        target_assignment_epoch: -1,
                        topology_epoch: -1,
                        subtopologies: Vec::new(),
                        members: Vec::new(),
                        state: GroupState::Dead,
                        coordinator: coordinator.clone(),
                        authorized_operations: authorized(g.authorized_operations),
                    };
                    let message = g.error_message.as_ref();
                    if let Err(e) = check("StreamsGroupDescribe", g.error_code, message) {
                        // As in Java, a group that there is not is a dead one.
                        match e.code() {
                            Some(ResponseError::GroupIdNotFound) => {
                                reply.done.push((id, Ok(empty)));
                            }
                            _ => coordinator_error(&mut reply, &id, e),
                        }
                        continue;
                    }
                    let Some(topology) = &g.topology else {
                        let e = Error::protocol("the response has no topology");
                        reply.done.push((id, Err(e)));
                        continue;
                    };
                    let subtopologies = topology.subtopologies.iter().flatten();
                    let description = StreamsGroupDescription {
                        group_epoch: g.group_epoch,
                        target_assignment_epoch: g.assignment_epoch,
                        topology_epoch: topology.epoch,
                        subtopologies: subtopologies.map(subtopology).collect(),
                        members: g.members.iter().map(streams_member).collect(),
                        state: GroupState::parse(&g.group_state),
                        ..empty
                    };
                    reply.done.push((id, Ok(description)));
                }
                Ok(reply)
            },
        );
        Ok(self.run(call, ids).await)
    }

    /// The start offsets of share groups, for the named partitions or, with `None`, for all.
    pub async fn list_share_group_offsets(
        &self,
        groups: impl IntoIterator<Item = (impl Into<String>, Option<Vec<TopicPartition>>)>,
    ) -> Result<Results<String, BTreeMap<TopicPartition, Option<OffsetAndMetadata>>>> {
        let partitions: BTreeMap<String, _> =
            groups.into_iter().map(|(g, p)| (g.into(), p)).collect();
        let call = Call::new(
            |id: &String| group(id),
            0..=0,
            |ids: &[String], _, _| {
                let groups = ids.iter().map(|id| {
                    let topics = partitions[id].as_ref().map(|ps| {
                        let topics = by_topic(ps.iter().map(|p| (p, ()))).into_iter();
                        let topics = topics.map(|(topic, ps)| {
                            DescribeShareGroupOffsetsRequestTopic::default()
                                .with_topic_name(topic_name(topic))
                                .with_partitions(ps.into_iter().map(|(p, ())| p).collect())
                        });
                        topics.collect()
                    });
                    DescribeShareGroupOffsetsRequestGroup::default()
                        .with_group_id(group_id(id))
                        .with_topics(topics)
                });
                DescribeShareGroupOffsetsRequest::default().with_groups(groups.collect())
            },
            |_, ids: &[String], response| {
                let mut reply = Reply::default();
                for id in ids {
                    let found = response.groups.iter().find(|g| g.group_id.0.as_str() == id);
                    let Some(g) = found else {
                        let e = missing("DescribeShareGroupOffsets");
                        reply.done.push((id.clone(), Err(e)));
                        continue;
                    };
                    let message = g.error_message.as_ref();
                    if let Err(e) = check("DescribeShareGroupOffsets", g.error_code, message) {
                        coordinator_error(&mut reply, id, e);
                        continue;
                    }
                    let offsets = g.topics.iter().flat_map(|t| {
                        let partitions = t.partitions.iter().filter(|p| p.error_code == 0);
                        partitions.map(|p| {
                            let offset = (p.start_offset >= 0).then(|| OffsetAndMetadata {
                                offset: p.start_offset,
                                leader_epoch: (p.leader_epoch >= 0).then_some(p.leader_epoch),
                                metadata: String::new(),
                            });
                            ((t.topic_name.0.to_string(), p.partition_index), offset)
                        })
                    });
                    reply.done.push((id.clone(), Ok(offsets.collect())));
                }
                Ok(reply)
            },
        );
        Ok(self.run(call, partitions.keys().cloned()).await)
    }

    /// Sets the start offsets of a share group that has no members.
    pub async fn alter_share_group_offsets(
        &self,
        id: &str,
        offsets: impl IntoIterator<Item = (TopicPartition, i64)>,
    ) -> Result<Results<TopicPartition, ()>> {
        let offsets: BTreeMap<_, _> = offsets.into_iter().collect();
        let call = Call::new(
            |_: &()| group(id),
            0..=0,
            |_: &[()], _, _| {
                let topics = by_topic(offsets.iter())
                    .into_iter()
                    .map(|(topic, partitions)| {
                        let partitions = partitions.into_iter().map(|(p, &offset)| {
                            AlterShareGroupOffsetsRequestPartition::default()
                                .with_partition_index(p)
                                .with_start_offset(offset)
                        });
                        AlterShareGroupOffsetsRequestTopic::default()
                            .with_topic_name(topic_name(topic))
                            .with_partitions(partitions.collect())
                    });
                AlterShareGroupOffsetsRequest::default()
                    .with_group_id(group_id(id))
                    .with_topics(topics.collect())
            },
            |_, _: &[()], response| {
                let context = "AlterShareGroupOffsets";
                let mut reply = Reply::default();
                let message = response.error_message.as_ref();
                if let Err(e) = check(context, response.error_code, message) {
                    coordinator_error(&mut reply, &(), e);
                    return Ok(reply);
                }
                let mut answers = BTreeMap::new();
                for t in &response.responses {
                    for p in &t.partitions {
                        let key = (t.topic_name.0.to_string(), p.partition_index);
                        let result = check(context, p.error_code, p.error_message.as_ref());
                        match result.as_ref().err().and_then(Error::code) {
                            Some(
                                ResponseError::CoordinatorLoadInProgress
                                | ResponseError::RebalanceInProgress,
                            ) => return Ok(Reply::default()),
                            Some(
                                ResponseError::CoordinatorNotAvailable
                                | ResponseError::NotCoordinator,
                            ) => {
                                reply.unmap.push(());
                                return Ok(reply);
                            }
                            _ => {
                                answers.insert(key, result);
                            }
                        }
                    }
                }
                reply.done.push(((), Ok(answers)));
                Ok(reply)
            },
        );
        let mut answers = single(self.run(call, [()]).await)?;
        let results = offsets.into_keys().map(|key| {
            let result = answers.remove(&key);
            let result = result.unwrap_or_else(|| Err(missing("AlterShareGroupOffsets")));
            (key, result)
        });
        Ok(results.collect())
    }

    /// Forgets the offsets of a share group for these topics.
    pub async fn delete_share_group_offsets(
        &self,
        id: &str,
        topics: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<Results<String, ()>> {
        let topics: BTreeSet<String> = topics.into_iter().map(Into::into).collect();
        let call = Call::new(
            |_: &()| group(id),
            0..=0,
            |_: &[()], _, _| {
                let topics = topics.iter().map(|t| {
                    DeleteShareGroupOffsetsRequestTopic::default().with_topic_name(topic_name(t))
                });
                DeleteShareGroupOffsetsRequest::default()
                    .with_group_id(group_id(id))
                    .with_topics(topics.collect())
            },
            |_, _: &[()], response| {
                let context = "DeleteShareGroupOffsets";
                let mut reply = Reply::default();
                let message = response.error_message.as_ref();
                if let Err(e) = check(context, response.error_code, message) {
                    if e.code() != Some(ResponseError::RebalanceInProgress) {
                        coordinator_error(&mut reply, &(), e);
                    }
                    return Ok(reply);
                }
                let answers = response.responses.iter().map(|t| {
                    let result = check(context, t.error_code, t.error_message.as_ref());
                    (t.topic_name.0.to_string(), result)
                });
                reply
                    .done
                    .push(((), Ok(answers.collect::<BTreeMap<_, _>>())));
                Ok(reply)
            },
        );
        let mut answers = single(self.run(call, [()]).await)?;
        // As in Java, the response need only name those that have failed.
        let results = topics.into_iter().map(|t| {
            let result = answers.remove(&t).unwrap_or(Ok(()));
            (t, result)
        });
        Ok(results.collect())
    }
}
