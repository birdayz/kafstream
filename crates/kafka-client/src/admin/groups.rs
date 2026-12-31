//! Groups: which there are, who is in them, and their offsets.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use bytes::Bytes;
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::consumer_group_describe_response as consumer;
use kafka_protocol::messages::leave_group_request::MemberIdentity;
use kafka_protocol::messages::offset_commit_request::{
    OffsetCommitRequestPartition, OffsetCommitRequestTopic,
};
use kafka_protocol::messages::offset_delete_request::{
    OffsetDeleteRequestPartition, OffsetDeleteRequestTopic,
};
use kafka_protocol::messages::offset_fetch_request::{
    OffsetFetchRequestGroup, OffsetFetchRequestTopic, OffsetFetchRequestTopics,
};
use kafka_protocol::messages::{
    ConsumerGroupDescribeRequest, ConsumerGroupDescribeResponse, DeleteGroupsRequest,
    DescribeGroupsRequest, DescribeGroupsResponse, GroupId, LeaveGroupRequest, ListGroupsRequest,
    ListGroupsResponse, OffsetCommitRequest, OffsetDeleteRequest, OffsetFetchRequest,
    OffsetFetchResponse,
};

use super::acls::{AclOperation, authorized};
use super::driver::{Node as To, Reply, Route};
use super::run::{Answer, Api, Call, Sent, single, start};
use super::{Admin, Node, Results, by_topic, check, missing, refused, str_bytes, topic_name};
use crate::assignor::Assignment;
use crate::client::Coordinator;
use crate::conn::Conn;
use crate::{Error, OffsetAndMetadata, Result, TopicPartition};

const DEFAULT_LEAVE_REASON: &str = "member was removed by an admin";

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum GroupState {
    Unknown,
    PreparingRebalance,
    CompletingRebalance,
    Stable,
    Dead,
    Empty,
    Assigning,
    Reconciling,
    NotReady,
}

impl GroupState {
    const ALL: [GroupState; 9] = [
        GroupState::Unknown,
        GroupState::PreparingRebalance,
        GroupState::CompletingRebalance,
        GroupState::Stable,
        GroupState::Dead,
        GroupState::Empty,
        GroupState::Assigning,
        GroupState::Reconciling,
        GroupState::NotReady,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            GroupState::Unknown => "Unknown",
            GroupState::PreparingRebalance => "PreparingRebalance",
            GroupState::CompletingRebalance => "CompletingRebalance",
            GroupState::Stable => "Stable",
            GroupState::Dead => "Dead",
            GroupState::Empty => "Empty",
            GroupState::Assigning => "Assigning",
            GroupState::Reconciling => "Reconciling",
            GroupState::NotReady => "NotReady",
        }
    }

    pub(crate) fn parse(name: &str) -> Self {
        let is = |s: &GroupState| s.as_str().eq_ignore_ascii_case(name);
        Self::ALL
            .into_iter()
            .find(is)
            .unwrap_or(GroupState::Unknown)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum GroupType {
    Unknown,
    Consumer,
    Classic,
    Share,
    Streams,
}

impl GroupType {
    pub fn as_str(self) -> &'static str {
        match self {
            GroupType::Unknown => "Unknown",
            GroupType::Consumer => "Consumer",
            GroupType::Classic => "Classic",
            GroupType::Share => "Share",
            GroupType::Streams => "Streams",
        }
    }

    fn parse(name: &str) -> Self {
        let all = [
            GroupType::Consumer,
            GroupType::Classic,
            GroupType::Share,
            GroupType::Streams,
        ];
        let is = |s: &GroupType| s.as_str().eq_ignore_ascii_case(name);
        all.into_iter().find(is).unwrap_or(GroupType::Unknown)
    }
}

/// Which groups [`Admin::list_groups`] lists. Nothing named means all.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ListGroupsOptions {
    pub states: BTreeSet<GroupState>,
    pub types: BTreeSet<GroupType>,
    pub protocol_types: BTreeSet<String>,
}

impl ListGroupsOptions {
    /// Consumer groups, of both protocols. Java: `listConsumerGroups`.
    pub fn consumer_groups() -> Self {
        ListGroupsOptions {
            states: BTreeSet::new(),
            types: BTreeSet::from([GroupType::Classic, GroupType::Consumer]),
            protocol_types: BTreeSet::from([String::new(), "consumer".to_string()]),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupListing {
    pub group_id: String,
    pub group_type: Option<GroupType>,
    /// Empty for a group that only commits offsets.
    pub protocol_type: String,
    pub state: Option<GroupState>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DescribeGroupsOptions {
    pub include_authorized_operations: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemberDescription {
    pub member_id: String,
    pub instance_id: Option<String>,
    pub client_id: String,
    pub host: String,
    pub assignment: BTreeSet<TopicPartition>,
    /// Where the assignment is heading, in groups of the consumer protocol.
    pub target_assignment: Option<BTreeSet<TopicPartition>>,
    pub member_epoch: Option<i32>,
    /// Whether a member of a group of the consumer protocol speaks it itself.
    pub upgraded: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsumerGroupDescription {
    pub group_id: String,
    /// It only commits offsets.
    pub simple: bool,
    pub members: Vec<MemberDescription>,
    pub partition_assignor: String,
    pub group_type: GroupType,
    pub state: GroupState,
    pub coordinator: Node,
    pub authorized_operations: Option<BTreeSet<AclOperation>>,
    pub group_epoch: Option<i32>,
    pub target_assignment_epoch: Option<i32>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClassicGroupDescription {
    pub group_id: String,
    pub protocol_type: String,
    /// The assignor that the group has chosen.
    pub protocol: String,
    pub members: Vec<MemberDescription>,
    pub state: GroupState,
    pub coordinator: Node,
    pub authorized_operations: Option<BTreeSet<AclOperation>>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ListGroupOffsetsOptions {
    /// Waits for transactions that have offsets of these partitions to end.
    pub require_stable: bool,
}

/// The offsets of the partitions of a group. `None` for one without a committed offset.
type GroupOffsets = BTreeMap<TopicPartition, Option<OffsetAndMetadata>>;

/// What an error of a coordinator means for a key.
pub(crate) fn coordinator_error<K: Clone, V>(reply: &mut Reply<K, V>, key: &K, error: Error) {
    match error.code() {
        Some(ResponseError::NotCoordinator | ResponseError::CoordinatorNotAvailable) => {
            reply.unmap.push(key.clone())
        }
        // It is still reading its state, so ask again.
        Some(ResponseError::CoordinatorLoadInProgress) => {}
        _ => reply.done.push((key.clone(), Err(error))),
    }
}

fn group(id: &str) -> Route {
    Route::Coordinator(Coordinator::Group, id.to_string())
}

fn group_id(id: &str) -> GroupId {
    GroupId(str_bytes(id))
}

/// The partitions of a member from the bytes that its leader has sent.
fn assignment(bytes: Bytes) -> Result<BTreeSet<TopicPartition>> {
    if bytes.is_empty() {
        return Ok(BTreeSet::new());
    }
    Ok(Assignment::decode(bytes)?.partitions.into_iter().collect())
}

fn consumer_assignment(a: &consumer::Assignment) -> BTreeSet<TopicPartition> {
    let partitions = a.topic_partitions.iter().flat_map(|t| {
        let name = t.topic_name.0.to_string();
        t.partitions.iter().map(move |&p| (name.clone(), p))
    });
    partitions.collect()
}

/// The members of a classic group. The assignment of a consumer is what it says about its partitions.
fn classic_members(
    group: &kafka_protocol::messages::describe_groups_response::DescribedGroup,
) -> Result<Vec<MemberDescription>> {
    let consumers = matches!(group.protocol_type.as_str(), "consumer" | "");
    let members = group.members.iter().map(|m| {
        Ok(MemberDescription {
            member_id: m.member_id.to_string(),
            instance_id: m.group_instance_id.as_ref().map(|i| i.to_string()),
            client_id: m.client_id.to_string(),
            host: m.client_host.to_string(),
            assignment: match consumers {
                true => assignment(m.member_assignment.clone())?,
                false => BTreeSet::new(),
            },
            target_assignment: None,
            member_epoch: None,
            upgraded: None,
        })
    });
    members.collect()
}

/// The new protocol's request for consumer groups, and the classic one for the groups that it does not know.
struct DescribeConsumerGroups {
    admin: Admin,
    operations: bool,
    classic: BTreeSet<String>,
    /// What the new protocol has said about a group that it did not know.
    not_found: BTreeMap<String, String>,
}

enum Described {
    Consumer(ConsumerGroupDescribeResponse),
    Classic(DescribeGroupsResponse),
}

impl Api for DescribeConsumerGroups {
    type Key = String;
    type Value = ConsumerGroupDescription;
    type Response = Described;

    fn route(&self, id: &String) -> Route {
        group(id)
    }

    fn send(
        &mut self,
        conn: &Conn,
        _: To,
        ids: &[String],
        timeout: Duration,
    ) -> Result<Sent<String, Described>> {
        let (mut old, mut new): (Vec<String>, Vec<String>) = ids
            .iter()
            .cloned()
            .partition(|id| self.classic.contains(id));
        // A broker without the new protocol has classic groups only.
        if conn
            .version_in::<ConsumerGroupDescribeRequest>(0..=1)
            .is_err()
        {
            self.classic.extend(new.iter().cloned());
            old.append(&mut new);
        }
        if !new.is_empty() {
            let (_, answer) = start(conn, 0..=1, timeout, |_| {
                ConsumerGroupDescribeRequest::default()
                    .with_group_ids(new.iter().map(|id| group_id(id)).collect())
                    .with_include_authorized_operations(self.operations)
            })?;
            let answer: Answer<Described> =
                Box::pin(async move { Ok(Described::Consumer(answer.await?)) });
            return Ok((new, answer));
        }
        let oldest = if self.operations { 3 } else { 0 };
        let (_, answer) = start(conn, oldest..=6, timeout, |_| {
            DescribeGroupsRequest::default()
                .with_groups(old.iter().map(|id| group_id(id)).collect())
                .with_include_authorized_operations(self.operations)
        })?;
        let answer: Answer<Described> =
            Box::pin(async move { Ok(Described::Classic(answer.await?)) });
        Ok((old, answer))
    }

    fn receive(
        &mut self,
        node: To,
        ids: &[String],
        response: Described,
    ) -> Result<Reply<String, ConsumerGroupDescription>> {
        let coordinator = self.admin.node(node);
        let mut reply = Reply::default();
        match response {
            Described::Consumer(response) => {
                for g in &response.groups {
                    let id = g.group_id.0.to_string();
                    if !ids.contains(&id) {
                        continue;
                    }
                    let message = g.error_message.as_ref();
                    if let Err(e) = check("ConsumerGroupDescribe", g.error_code, message) {
                        match e.code() {
                            Some(ResponseError::UnsupportedVersion) => {
                                self.classic.insert(id);
                            }
                            Some(ResponseError::GroupIdNotFound) => {
                                let message = message.map_or_else(String::new, |m| m.to_string());
                                self.not_found.insert(id.clone(), message);
                                self.classic.insert(id);
                            }
                            _ => coordinator_error(&mut reply, &id, e),
                        }
                        continue;
                    }
                    let members = g.members.iter().map(|m| MemberDescription {
                        member_id: m.member_id.to_string(),
                        instance_id: m.instance_id.as_ref().map(|i| i.to_string()),
                        client_id: m.client_id.to_string(),
                        host: m.client_host.to_string(),
                        assignment: consumer_assignment(&m.assignment),
                        target_assignment: Some(consumer_assignment(&m.target_assignment)),
                        member_epoch: Some(m.member_epoch),
                        upgraded: (m.member_type != -1).then_some(m.member_type == 1),
                    });
                    let description = ConsumerGroupDescription {
                        group_id: id.clone(),
                        simple: false,
                        members: members.collect(),
                        partition_assignor: g.assignor_name.to_string(),
                        group_type: GroupType::Consumer,
                        state: GroupState::parse(&g.group_state),
                        coordinator: coordinator.clone(),
                        authorized_operations: authorized(g.authorized_operations),
                        group_epoch: Some(g.group_epoch),
                        target_assignment_epoch: Some(g.assignment_epoch),
                    };
                    reply.done.push((id, Ok(description)));
                }
            }
            Described::Classic(response) => {
                for g in &response.groups {
                    let id = g.group_id.0.to_string();
                    if !ids.contains(&id) {
                        continue;
                    }
                    let message = g.error_message.as_ref();
                    if let Err(e) = check("DescribeGroups", g.error_code, message) {
                        // The new protocol says more about it.
                        let e = match (e.code(), self.not_found.get(&id)) {
                            (Some(code @ ResponseError::GroupIdNotFound), Some(why)) => {
                                refused("DescribeGroups", code, why)
                            }
                            _ => e,
                        };
                        coordinator_error(&mut reply, &id, e);
                        continue;
                    }
                    if !matches!(g.protocol_type.as_str(), "consumer" | "") {
                        let why = format!(
                            "{id} is not a consumer group but a {} group",
                            g.protocol_type.as_str()
                        );
                        let e = refused(
                            "DescribeGroups",
                            ResponseError::InconsistentGroupProtocol,
                            why,
                        );
                        reply.done.push((id, Err(e)));
                        continue;
                    }
                    let description = classic_members(g).map(|members| ConsumerGroupDescription {
                        group_id: id.clone(),
                        simple: g.protocol_type.is_empty(),
                        members,
                        partition_assignor: g.protocol_data.to_string(),
                        group_type: GroupType::Classic,
                        state: GroupState::parse(&g.group_state),
                        coordinator: coordinator.clone(),
                        authorized_operations: authorized(g.authorized_operations),
                        group_epoch: None,
                        target_assignment_epoch: None,
                    });
                    reply.done.push((id, description));
                }
            }
        }
        Ok(reply)
    }
}

/// OffsetFetch, with all groups of a coordinator at once, or one at a time before Kafka 3.0.
struct ListGroupOffsets {
    partitions: BTreeMap<String, Option<Vec<TopicPartition>>>,
    require_stable: bool,
}

impl Api for ListGroupOffsets {
    type Key = String;
    type Value = GroupOffsets;
    type Response = (i16, OffsetFetchResponse);

    fn route(&self, id: &String) -> Route {
        group(id)
    }

    fn send(
        &mut self,
        conn: &Conn,
        _: To,
        ids: &[String],
        timeout: Duration,
    ) -> Result<Sent<String, (i16, OffsetFetchResponse)>> {
        let batched = conn.version_in::<OffsetFetchRequest>(8..=9).is_ok();
        let ids = if batched { ids } else { &ids[..1] };
        let partitions = |id: &String| {
            self.partitions[id].as_ref().map(|ps| {
                let topics = by_topic(ps.iter().map(|p| (p, ()))).into_iter();
                let topics = topics.map(|(t, ps)| (t, ps.into_iter().map(|(p, ())| p).collect()));
                topics.collect::<Vec<(&str, Vec<i32>)>>()
            })
        };
        // Version 2 is the first that can say "all partitions".
        let oldest = match batched {
            true => 8,
            false if self.partitions[&ids[0]].is_none() => 2,
            false => 1,
        };
        let newest = if batched { 9 } else { 7 };
        let (version, answer) = start(conn, oldest..=newest, timeout, |version| {
            let request = OffsetFetchRequest::default();
            // Older brokers do not know it, and give what they have.
            let request = match version >= 7 {
                true => request.with_require_stable(self.require_stable),
                false => request,
            };
            if version >= 8 {
                let groups = ids.iter().map(|id| {
                    let topics = partitions(id).map(|topics| {
                        let topics = topics.into_iter().map(|(t, ps)| {
                            OffsetFetchRequestTopics::default()
                                .with_name(topic_name(t))
                                .with_partition_indexes(ps)
                        });
                        topics.collect()
                    });
                    OffsetFetchRequestGroup::default()
                        .with_group_id(group_id(id))
                        .with_topics(topics)
                });
                request.with_groups(groups.collect())
            } else {
                let topics = partitions(&ids[0]).map(|topics| {
                    let topics = topics.into_iter().map(|(t, ps)| {
                        OffsetFetchRequestTopic::default()
                            .with_name(topic_name(t))
                            .with_partition_indexes(ps)
                    });
                    topics.collect()
                });
                request.with_group_id(group_id(&ids[0])).with_topics(topics)
            }
        })?;
        let answer = Box::pin(async move { Ok((version, answer.await?)) });
        Ok((ids.to_vec(), answer))
    }

    fn receive(
        &mut self,
        _: To,
        ids: &[String],
        (version, response): (i16, OffsetFetchResponse),
    ) -> Result<Reply<String, GroupOffsets>> {
        let mut reply = Reply::default();
        for id in ids {
            let (code, offsets) = if version >= 8 {
                let Some(g) = response.groups.iter().find(|g| g.group_id.0.as_str() == id) else {
                    reply.done.push((id.clone(), Err(missing("OffsetFetch"))));
                    continue;
                };
                let offsets = g.topics.iter().flat_map(|t| {
                    t.partitions.iter().map(|p| {
                        let offset = (p.committed_offset, p.committed_leader_epoch, &p.metadata);
                        (&t.name, p.partition_index, p.error_code, offset)
                    })
                });
                (g.error_code, offsets.collect::<Vec<_>>())
            } else {
                let offsets = response.topics.iter().flat_map(|t| {
                    t.partitions.iter().map(|p| {
                        let offset = (p.committed_offset, p.committed_leader_epoch, &p.metadata);
                        (&t.name, p.partition_index, p.error_code, offset)
                    })
                });
                (response.error_code, offsets.collect())
            };
            if let Err(e) = check("OffsetFetch", code, None) {
                coordinator_error(&mut reply, id, e);
                continue;
            }
            // As in Java, a partition with an error is not in the result.
            let offsets = offsets.into_iter().filter(|(_, _, error, _)| *error == 0);
            let offsets = offsets.map(|(topic, partition, _, (offset, epoch, metadata))| {
                let committed = (offset >= 0).then(|| OffsetAndMetadata {
                    offset,
                    leader_epoch: (epoch >= 0).then_some(epoch),
                    metadata: metadata
                        .as_ref()
                        .map_or_else(String::new, |m| m.to_string()),
                });
                ((topic.0.to_string(), partition), committed)
            });
            reply.done.push((id.clone(), Ok(offsets.collect())));
        }
        Ok(reply)
    }
}

/// The result for each partition of a call about one group.
fn per_partition(
    context: &'static str,
    asked: impl IntoIterator<Item = TopicPartition>,
    answers: BTreeMap<TopicPartition, Result<()>>,
) -> Results<TopicPartition, ()> {
    let of = |p: TopicPartition| {
        let result = answers.get(&p).cloned();
        (p, result.unwrap_or_else(|| Err(missing(context))))
    };
    asked.into_iter().map(of).collect()
}

impl Admin {
    /// The broker of a request, as far as the client knows it.
    pub(crate) fn node(&self, node: To) -> Node {
        let id = match node {
            To::Broker(id) => id,
            To::Any | To::Controller => -1,
        };
        let known = self.client.metadata().brokers.get(&id).cloned();
        known.unwrap_or_else(|| Node::new(id, "", 0, None))
    }

    /// The groups that each broker coordinates.
    pub async fn list_groups(&self) -> Result<Results<i32, Vec<GroupListing>>> {
        self.list_groups_with(Default::default()).await
    }

    pub async fn list_groups_with(
        &self,
        options: ListGroupsOptions,
    ) -> Result<Results<i32, Vec<GroupListing>>> {
        let (brokers, rest) = self.all_brokers().await?;
        // Brokers before version 5 have classic groups only, so asking for those and consumer groups needs no filter.
        let classic = options.types.contains(&GroupType::Classic)
            && options
                .types
                .iter()
                .all(|t| matches!(t, GroupType::Classic | GroupType::Consumer));
        let oldest = match () {
            _ if !options.types.is_empty() && !classic => 5,
            _ if !options.states.is_empty() => 4,
            _ => 0,
        };
        let call = Call::new(
            |&id: &i32| Route::Broker(id),
            oldest..=5,
            |_: &[i32], version, _| {
                let states = options.states.iter().map(|s| str_bytes(s.as_str()));
                let types = options.types.iter().filter(|_| version >= 5);
                ListGroupsRequest::default()
                    .with_states_filter(states.collect())
                    .with_types_filter(types.map(|t| str_bytes(t.as_str())).collect())
            },
            |_, keys: &[i32], response: ListGroupsResponse| {
                let result = match check("ListGroups", response.error_code, None) {
                    Err(e)
                        if matches!(
                            e.code(),
                            Some(
                                ResponseError::CoordinatorLoadInProgress
                                    | ResponseError::CoordinatorNotAvailable
                            )
                        ) =>
                    {
                        return Err(e);
                    }
                    result => result,
                };
                let listings = || {
                    let groups = response.groups.iter().filter(|g| {
                        options.protocol_types.is_empty()
                            || options.protocol_types.contains(g.protocol_type.as_str())
                    });
                    let listings = groups.map(|g| GroupListing {
                        group_id: g.group_id.0.to_string(),
                        group_type: (!g.group_type.is_empty())
                            .then(|| GroupType::parse(&g.group_type)),
                        protocol_type: g.protocol_type.to_string(),
                        state: (!g.group_state.is_empty())
                            .then(|| GroupState::parse(&g.group_state)),
                    });
                    listings.collect()
                };
                Ok(Reply {
                    done: vec![(keys[0], result.map(|()| listings()))],
                    ..Default::default()
                })
            },
        );
        Ok(rest.run(call, brokers).await)
    }

    pub async fn describe_consumer_groups(
        &self,
        ids: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<Results<String, ConsumerGroupDescription>> {
        self.describe_consumer_groups_with(ids, Default::default())
            .await
    }

    pub async fn describe_consumer_groups_with(
        &self,
        ids: impl IntoIterator<Item = impl Into<String>>,
        options: DescribeGroupsOptions,
    ) -> Result<Results<String, ConsumerGroupDescription>> {
        let ids: BTreeSet<String> = ids.into_iter().map(Into::into).collect();
        let call = DescribeConsumerGroups {
            admin: self.clone(),
            operations: options.include_authorized_operations,
            classic: BTreeSet::new(),
            not_found: BTreeMap::new(),
        };
        Ok(self.run(call, ids).await)
    }

    /// Groups of the classic protocol, of consumers or of anything else such as Kafka Connect.
    pub async fn describe_classic_groups(
        &self,
        ids: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<Results<String, ClassicGroupDescription>> {
        self.describe_classic_groups_with(ids, Default::default())
            .await
    }

    pub async fn describe_classic_groups_with(
        &self,
        ids: impl IntoIterator<Item = impl Into<String>>,
        options: DescribeGroupsOptions,
    ) -> Result<Results<String, ClassicGroupDescription>> {
        let ids: BTreeSet<String> = ids.into_iter().map(Into::into).collect();
        let operations = options.include_authorized_operations;
        let call = Call::new(
            |id: &String| group(id),
            if operations { 3 } else { 0 }..=6,
            |ids: &[String], _, _| {
                DescribeGroupsRequest::default()
                    .with_groups(ids.iter().map(|id| group_id(id)).collect())
                    .with_include_authorized_operations(operations)
            },
            |node, ids: &[String], response: DescribeGroupsResponse| {
                let coordinator = self.node(node);
                let mut reply = Reply::default();
                for g in &response.groups {
                    let id = g.group_id.0.to_string();
                    if !ids.contains(&id) {
                        continue;
                    }
                    let message = g.error_message.as_ref();
                    if let Err(e) = check("DescribeGroups", g.error_code, message) {
                        coordinator_error(&mut reply, &id, e);
                        continue;
                    }
                    let description = classic_members(g).map(|members| ClassicGroupDescription {
                        group_id: id.clone(),
                        protocol_type: g.protocol_type.to_string(),
                        protocol: g.protocol_data.to_string(),
                        members,
                        state: GroupState::parse(&g.group_state),
                        coordinator: coordinator.clone(),
                        authorized_operations: authorized(g.authorized_operations),
                    });
                    reply.done.push((id, description));
                }
                Ok(reply)
            },
        );
        Ok(self.run(call, ids).await)
    }

    pub async fn delete_groups(
        &self,
        ids: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<Results<String, ()>> {
        let ids: BTreeSet<String> = ids.into_iter().map(Into::into).collect();
        let call = Call::new(
            |id: &String| group(id),
            0..=2,
            |ids: &[String], _, _| {
                DeleteGroupsRequest::default()
                    .with_groups_names(ids.iter().map(|id| group_id(id)).collect())
            },
            |_, ids: &[String], response| {
                let mut reply = Reply::default();
                for g in &response.results {
                    let id = g.group_id.0.to_string();
                    if !ids.contains(&id) {
                        continue;
                    }
                    match check("DeleteGroups", g.error_code, g.error_message.as_ref()) {
                        Ok(()) => reply.done.push((id, Ok(()))),
                        Err(e) => coordinator_error(&mut reply, &id, e),
                    }
                }
                Ok(reply)
            },
        );
        Ok(self.run(call, ids).await)
    }

    /// The committed offsets of each group, for the named partitions or, with `None`, for all.
    pub async fn list_group_offsets(
        &self,
        groups: impl IntoIterator<Item = (impl Into<String>, Option<Vec<TopicPartition>>)>,
    ) -> Result<Results<String, GroupOffsets>> {
        self.list_group_offsets_with(groups, Default::default())
            .await
    }

    pub async fn list_group_offsets_with(
        &self,
        groups: impl IntoIterator<Item = (impl Into<String>, Option<Vec<TopicPartition>>)>,
        options: ListGroupOffsetsOptions,
    ) -> Result<Results<String, GroupOffsets>> {
        let partitions: BTreeMap<String, _> =
            groups.into_iter().map(|(g, p)| (g.into(), p)).collect();
        let ids: Vec<String> = partitions.keys().cloned().collect();
        let call = ListGroupOffsets {
            partitions,
            require_stable: options.require_stable,
        };
        Ok(self.run(call, ids).await)
    }

    /// Sets committed offsets of a group that has no members. An error of the whole call is about the group.
    pub async fn alter_group_offsets(
        &self,
        id: &str,
        offsets: impl IntoIterator<Item = (TopicPartition, OffsetAndMetadata)>,
    ) -> Result<Results<TopicPartition, ()>> {
        let offsets: BTreeMap<_, _> = offsets.into_iter().collect();
        if let Some(((t, p), o)) = offsets.iter().find(|(_, o)| o.offset < 0) {
            let why = format!("{} is no offset for {t}-{p}", o.offset);
            return Err(refused("OffsetCommit", ResponseError::InvalidRequest, why));
        }
        let call = Call::new(
            |_: &()| group(id),
            2..=9,
            |_: &[()], _, _| {
                let topics = by_topic(offsets.iter())
                    .into_iter()
                    .map(|(topic, partitions)| {
                        let partitions = partitions.into_iter().map(|(p, o)| {
                            OffsetCommitRequestPartition::default()
                                .with_partition_index(p)
                                .with_committed_offset(o.offset)
                                .with_committed_leader_epoch(o.leader_epoch.unwrap_or(-1))
                                .with_committed_metadata(Some(str_bytes(&o.metadata)))
                        });
                        OffsetCommitRequestTopic::default()
                            .with_name(topic_name(topic))
                            .with_partitions(partitions.collect())
                    });
                OffsetCommitRequest::default()
                    .with_group_id(group_id(id))
                    .with_topics(topics.collect())
            },
            |_, _: &[()], response| {
                let mut answers = BTreeMap::new();
                let (mut unmap, mut again) = (false, false);
                for t in &response.topics {
                    for p in &t.partitions {
                        let key = (t.name.0.to_string(), p.partition_index);
                        let result = check("OffsetCommit", p.error_code, None);
                        match result.as_ref().err().and_then(Error::code) {
                            Some(
                                ResponseError::CoordinatorLoadInProgress
                                | ResponseError::RebalanceInProgress,
                            ) => again = true,
                            Some(
                                ResponseError::CoordinatorNotAvailable
                                | ResponseError::NotCoordinator,
                            ) => unmap = true,
                            _ => {
                                answers.insert(key, result);
                            }
                        }
                    }
                }
                let mut reply = Reply::default();
                match (unmap, again) {
                    (false, false) => reply.done.push(((), Ok(answers))),
                    (true, _) => reply.unmap.push(()),
                    (false, true) => {}
                }
                Ok(reply)
            },
        );
        let answers = single(self.run(call, [()]).await)?;
        Ok(per_partition("OffsetCommit", offsets.into_keys(), answers))
    }

    pub async fn delete_group_offsets(
        &self,
        id: &str,
        partitions: impl IntoIterator<Item = TopicPartition>,
    ) -> Result<Results<TopicPartition, ()>> {
        let partitions: BTreeSet<_> = partitions.into_iter().collect();
        let call = Call::new(
            |_: &()| group(id),
            0..=0,
            |_: &[()], _, _| {
                let of_keys = by_topic(partitions.iter().map(|p| (p, ())));
                let topics = of_keys.into_iter().map(|(topic, ps)| {
                    let ps = ps.into_iter().map(|(p, ())| {
                        OffsetDeleteRequestPartition::default().with_partition_index(p)
                    });
                    OffsetDeleteRequestTopic::default()
                        .with_name(topic_name(topic))
                        .with_partitions(ps.collect())
                });
                OffsetDeleteRequest::default()
                    .with_group_id(group_id(id))
                    .with_topics(topics.collect())
            },
            |_, _: &[()], response| {
                let mut reply = Reply::default();
                if let Err(e) = check("OffsetDelete", response.error_code, None) {
                    coordinator_error(&mut reply, &(), e);
                    return Ok(reply);
                }
                let answers = response.topics.iter().flat_map(|t| {
                    t.partitions.iter().map(|p| {
                        let key = (t.name.0.to_string(), p.partition_index);
                        (key, check("OffsetDelete", p.error_code, None))
                    })
                });
                reply
                    .done
                    .push(((), Ok(answers.collect::<BTreeMap<_, _>>())));
                Ok(reply)
            },
        );
        let answers = single(self.run(call, [()]).await)?;
        Ok(per_partition("OffsetDelete", partitions, answers))
    }

    /// Removes static members, named by their `group.instance.id`, from a consumer group.
    pub async fn remove_members(
        &self,
        id: &str,
        instance_ids: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<Results<String, ()>> {
        self.remove_members_with(id, instance_ids, None).await
    }

    pub async fn remove_members_with(
        &self,
        id: &str,
        instance_ids: impl IntoIterator<Item = impl Into<String>>,
        reason: Option<&str>,
    ) -> Result<Results<String, ()>> {
        let members = instance_ids.into_iter().map(|i| (i.into(), None)).collect();
        self.leave(id, members, reason).await
    }

    /// Removes all members. The results are named by the instance ID, or by the member ID of one without.
    pub async fn remove_all_members(
        &self,
        id: &str,
        reason: Option<&str>,
    ) -> Result<Results<String, ()>> {
        let described = self.describe_consumer_groups([id]).await?;
        let group = described
            .into_values()
            .next()
            .unwrap_or_else(|| Err(missing("DescribeGroups")))?;
        let members = group.members.into_iter().map(|m| match m.instance_id {
            Some(instance) => (instance, None),
            None => (m.member_id.clone(), Some(m.member_id)),
        });
        self.leave(id, members.collect(), reason).await
    }

    /// `members` is keyed by the name in the result. With a member ID it is a member without an instance ID.
    async fn leave(
        &self,
        id: &str,
        members: BTreeMap<String, Option<String>>,
        reason: Option<&str>,
    ) -> Result<Results<String, ()>> {
        if members.is_empty() {
            return Ok(BTreeMap::new());
        }
        let reason = match reason.filter(|r| !r.is_empty()) {
            Some(reason) => reason.chars().take(255).collect(),
            None => DEFAULT_LEAVE_REASON.to_string(),
        };
        // Version 3 is the first with several members, and with instance IDs.
        let single_member = members.len() == 1 && members.values().all(Option::is_some);
        let oldest = if single_member { 0 } else { 3 };
        let call = Call::new(
            |_: &()| group(id),
            oldest..=5,
            |_: &[()], version, _| {
                let request = LeaveGroupRequest::default().with_group_id(group_id(id));
                if version < 3 {
                    let member = members.values().flatten().next();
                    return request.with_member_id(str_bytes(member.map_or("", |m| m)));
                }
                let members = members.iter().map(|(name, member_id)| {
                    let member = match member_id {
                        Some(m) => MemberIdentity::default().with_member_id(str_bytes(m)),
                        None => {
                            MemberIdentity::default().with_group_instance_id(Some(str_bytes(name)))
                        }
                    };
                    match version >= 5 {
                        true => member.with_reason(Some(str_bytes(&reason))),
                        false => member,
                    }
                });
                request.with_members(members.collect())
            },
            |_, _: &[()], response| {
                let mut reply = Reply::default();
                if let Err(e) = check("LeaveGroup", response.error_code, None) {
                    coordinator_error(&mut reply, &(), e);
                    return Ok(reply);
                }
                let answers = response.members.iter().map(|m| {
                    let name = m.group_instance_id.as_ref().unwrap_or(&m.member_id);
                    (name.to_string(), check("LeaveGroup", m.error_code, None))
                });
                reply
                    .done
                    .push(((), Ok(answers.collect::<BTreeMap<_, _>>())));
                Ok(reply)
            },
        );
        let mut answers = single(self.run(call, [()]).await)?;
        let results = members.into_keys().map(|name| {
            // Before version 3 the response has the error of the only member as a whole.
            let result = answers
                .remove(&name)
                .unwrap_or_else(|| match single_member {
                    true => Ok(()),
                    false => Err(missing("LeaveGroup")),
                });
            (name, result)
        });
        Ok(results.collect())
    }
}
