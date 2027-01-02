//! Topics: create, delete, describe, list, more partitions, and where their replicas are.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::alter_partition_reassignments_request::{
    ReassignablePartition, ReassignableTopic,
};
use kafka_protocol::messages::create_partitions_request::{
    CreatePartitionsAssignment, CreatePartitionsTopic,
};
use kafka_protocol::messages::create_topics_request::{
    CreatableReplicaAssignment, CreatableTopic, CreatableTopicConfig,
};
use kafka_protocol::messages::delete_topics_request::DeleteTopicState;
use kafka_protocol::messages::describe_topic_partitions_request::{Cursor, TopicRequest};
use kafka_protocol::messages::list_partition_reassignments_request::ListPartitionReassignmentsTopics;
use kafka_protocol::messages::metadata_request::MetadataRequestTopic;
use kafka_protocol::messages::{
    AlterPartitionReassignmentsRequest, BrokerId, CreatePartitionsRequest, CreateTopicsRequest,
    DeleteTopicsRequest, DescribeTopicPartitionsRequest, DescribeTopicPartitionsResponse,
    ListPartitionReassignmentsRequest, MetadataRequest, MetadataResponse,
};
use uuid::Uuid;

use super::acls::{AclOperation, authorized};
use super::configs::{ConfigEntry, ConfigSource};
use super::driver::{Node as To, Reply, Route};
use super::run::{Answer, Api, Call, Sent, start};
use super::{
    Admin, Node, Results, broker, by_topic, check, invalid_partition, invalid_topic, missing,
    refused, split, str_bytes, topic_name,
};
use crate::conn::Conn;
use crate::{Error, Result, TopicPartition};

/// A topic that [`Admin::create_topics`] is to create.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewTopic {
    pub name: String,
    /// `None` for `num.partitions` of the broker.
    pub partitions: Option<i32>,
    /// `None` for `default.replication.factor` of the broker.
    pub replication_factor: Option<i16>,
    /// The brokers of each partition, instead of the two numbers.
    pub assignments: BTreeMap<i32, Vec<i32>>,
    pub configs: BTreeMap<String, String>,
}

impl NewTopic {
    pub fn new(name: impl Into<String>, partitions: i32, replication_factor: i16) -> Self {
        NewTopic {
            partitions: Some(partitions),
            replication_factor: Some(replication_factor),
            ..Self::broker_defaults(name)
        }
    }

    /// As many partitions and replicas as the broker gives new topics.
    pub fn broker_defaults(name: impl Into<String>) -> Self {
        NewTopic {
            name: name.into(),
            partitions: None,
            replication_factor: None,
            assignments: BTreeMap::new(),
            configs: BTreeMap::new(),
        }
    }

    pub fn assigned(name: impl Into<String>, assignments: BTreeMap<i32, Vec<i32>>) -> Self {
        NewTopic {
            assignments,
            ..Self::broker_defaults(name)
        }
    }

    pub fn config(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.configs.insert(name.into(), value.into());
        self
    }

    fn request(&self) -> CreatableTopic {
        let assignments = self.assignments.iter().map(|(&partition, brokers)| {
            CreatableReplicaAssignment::default()
                .with_partition_index(partition)
                .with_broker_ids(brokers.iter().map(|&b| BrokerId(b)).collect())
        });
        let configs = self.configs.iter().map(|(name, value)| {
            CreatableTopicConfig::default()
                .with_name(str_bytes(name))
                .with_value(Some(str_bytes(value)))
        });
        CreatableTopic::default()
            .with_name(topic_name(&self.name))
            .with_num_partitions(self.partitions.unwrap_or(-1))
            .with_replication_factor(self.replication_factor.unwrap_or(-1))
            .with_assignments(assignments.collect())
            .with_configs(configs.collect())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateTopicsOptions {
    pub validate_only: bool,
    /// Waits and tries again if a quota for changes of topics is used up.
    pub retry_on_quota_violation: bool,
}

impl Default for CreateTopicsOptions {
    fn default() -> Self {
        CreateTopicsOptions {
            validate_only: false,
            retry_on_quota_violation: true,
        }
    }
}

#[derive(Debug, Clone)]
pub struct CreatedTopic {
    /// All zero if the broker has no topic IDs.
    pub id: Uuid,
    /// What it was created with. An error if the broker does not say, which does not mean that it was not created.
    pub metadata: Result<TopicMetadata>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicMetadata {
    pub partitions: i32,
    pub replication_factor: i16,
    pub configs: Vec<ConfigEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteTopicsOptions {
    /// Waits and tries again if a quota for changes of topics is used up.
    pub retry_on_quota_violation: bool,
}

impl Default for DeleteTopicsOptions {
    fn default() -> Self {
        DeleteTopicsOptions {
            retry_on_quota_violation: true,
        }
    }
}

/// More partitions for a topic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewPartitions {
    /// How many the topic is to have in the end.
    pub total_count: i32,
    /// The brokers of each new partition.
    pub assignments: Option<Vec<Vec<i32>>>,
}

impl NewPartitions {
    pub fn increase_to(total_count: i32) -> Self {
        NewPartitions {
            total_count,
            assignments: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreatePartitionsOptions {
    pub validate_only: bool,
    /// Waits and tries again if a quota for changes of topics is used up.
    pub retry_on_quota_violation: bool,
}

impl Default for CreatePartitionsOptions {
    fn default() -> Self {
        CreatePartitionsOptions {
            validate_only: false,
            retry_on_quota_violation: true,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ListTopicsOptions {
    pub list_internal: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicListing {
    pub name: String,
    pub id: Uuid,
    pub internal: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeTopicsOptions {
    pub include_authorized_operations: bool,
    /// How many partitions one response has at most.
    pub partition_size_limit_per_response: i32,
}

impl Default for DescribeTopicsOptions {
    fn default() -> Self {
        DescribeTopicsOptions {
            include_authorized_operations: false,
            partition_size_limit_per_response: 2000,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicDescription {
    pub name: String,
    pub id: Uuid,
    pub internal: bool,
    pub partitions: Vec<PartitionDescription>,
    /// `None` if not asked for, or if the broker does not say.
    pub authorized_operations: Option<BTreeSet<AclOperation>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionDescription {
    pub partition: i32,
    pub leader: Option<Node>,
    pub replicas: Vec<Node>,
    pub isr: Vec<Node>,
    pub eligible_leader_replicas: Option<Vec<Node>>,
    pub last_known_eligible_leader_replicas: Option<Vec<Node>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionReassignment {
    pub replicas: Vec<i32>,
    pub adding_replicas: Vec<i32>,
    pub removing_replicas: Vec<i32>,
}

/// What the three requests that change topics have in common: the results that the response has, and waiting for a quota.
fn changed<K: Ord + Clone, V>(
    context: &'static str,
    keys: &[K],
    results: Vec<(K, Result<V>)>,
    retry_on_quota: bool,
    throttle_ms: i32,
) -> Result<Reply<K, V>> {
    let code = |r: &Result<V>| r.as_ref().err().and_then(Error::code);
    if results
        .iter()
        .any(|(_, r)| code(r) == Some(ResponseError::NotController))
    {
        return Err(refused(context, ResponseError::NotController, ""));
    }
    let mut reply = Reply::default();
    let mut open: BTreeSet<&K> = keys.iter().collect();
    let mut retried = Vec::new();
    for (key, result) in results {
        if !open.remove(&key) {
            continue;
        }
        match result {
            Err(Error::Broker {
                error: ResponseError::ThrottlingQuotaExceeded,
                message,
                ..
            }) => {
                let error = Error::ThrottlingQuotaExceeded {
                    context,
                    message,
                    throttle_time_ms: throttle_ms,
                };
                if retry_on_quota {
                    reply.delay = Duration::from_millis(throttle_ms.max(0) as u64);
                    retried.push((key, error));
                } else {
                    reply.done.push((key, Err(error)));
                }
            }
            result => reply.done.push((key, result)),
        }
    }
    let open = open.into_iter().map(|k| (k.clone(), Err(missing(context))));
    reply.done.extend(open);
    reply.later = retried;
    Ok(reply)
}

fn config_entry(
    c: &kafka_protocol::messages::create_topics_response::CreatableTopicConfigs,
) -> ConfigEntry {
    ConfigEntry {
        name: c.name.to_string(),
        value: c.value.as_ref().map(|v| v.to_string()),
        source: ConfigSource::from_wire(c.config_source),
        sensitive: c.is_sensitive,
        read_only: c.read_only,
        ..Default::default()
    }
}

impl Admin {
    pub async fn create_topics(
        &self,
        topics: impl IntoIterator<Item = NewTopic>,
    ) -> Result<Results<String, CreatedTopic>> {
        self.create_topics_with(topics, Default::default()).await
    }

    pub async fn create_topics_with(
        &self,
        topics: impl IntoIterator<Item = NewTopic>,
        options: CreateTopicsOptions,
    ) -> Result<Results<String, CreatedTopic>> {
        let mut by_name = BTreeMap::new();
        for topic in topics {
            by_name.entry(topic.name.clone()).or_insert(topic);
        }
        let (names, invalid) = split(by_name.keys().cloned(), |n| invalid_topic(n));
        // Version 4 is the first that knows "as the broker is set".
        let defaults = by_name.values().any(|t| {
            t.assignments.is_empty() && (t.partitions.is_none() || t.replication_factor.is_none())
        });
        let call = Call::new(
            |_: &String| Route::Controller,
            if defaults { 4 } else { 2 }..=7,
            |names: &[String], _, timeout: Duration| {
                CreateTopicsRequest::default()
                    .with_topics(names.iter().map(|n| by_name[n].request()).collect())
                    .with_timeout_ms(timeout.as_millis() as i32)
                    .with_validate_only(options.validate_only)
            },
            |_, names: &[String], response| {
                let results = response.topics.iter().map(|t| {
                    let name = t.name.0.to_string();
                    let result = check("CreateTopics", t.error_code, t.error_message.as_ref());
                    let result = result.map(|()| {
                        let code = t.topic_config_error_code;
                        let metadata = check("CreateTopics", code, None).and_then(|()| {
                            if t.num_partitions == -1 {
                                return Err(Error::UnsupportedVersion(
                                    "the broker does not say what it has created".into(),
                                ));
                            }
                            let configs = t.configs.iter().flatten();
                            Ok(TopicMetadata {
                                partitions: t.num_partitions,
                                replication_factor: t.replication_factor,
                                configs: configs.map(config_entry).collect(),
                            })
                        });
                        CreatedTopic {
                            id: t.topic_id,
                            metadata,
                        }
                    });
                    (name, result)
                });
                changed(
                    "CreateTopics",
                    names,
                    results.collect(),
                    options.retry_on_quota_violation,
                    response.throttle_time_ms,
                )
            },
        );
        let mut results = self.run(call, names).await;
        results.extend(invalid.into_iter().map(|(k, e)| (k, Err(e))));
        Ok(results)
    }

    pub async fn delete_topics(
        &self,
        names: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<Results<String, ()>> {
        self.delete_topics_with(names, Default::default()).await
    }

    pub async fn delete_topics_with(
        &self,
        names: impl IntoIterator<Item = impl Into<String>>,
        options: DeleteTopicsOptions,
    ) -> Result<Results<String, ()>> {
        let (names, invalid) = split(names.into_iter().map(Into::into), |n: &String| {
            invalid_topic(n)
        });
        let call = Call::new(
            |_: &String| Route::Controller,
            1..=6,
            |names: &[String], version, timeout: Duration| {
                let request =
                    DeleteTopicsRequest::default().with_timeout_ms(timeout.as_millis() as i32);
                let names = names.iter().map(|n| topic_name(n));
                match version < 6 {
                    true => request.with_topic_names(names.collect()),
                    false => request.with_topics(
                        names
                            .map(|n| DeleteTopicState::default().with_name(Some(n)))
                            .collect(),
                    ),
                }
            },
            |_, names: &[String], response| {
                let results = response.responses.iter().map(|t| {
                    let name = t.name.as_ref().map_or(String::new(), |n| n.0.to_string());
                    let result = check("DeleteTopics", t.error_code, t.error_message.as_ref());
                    (name, result)
                });
                changed(
                    "DeleteTopics",
                    names,
                    results.collect(),
                    options.retry_on_quota_violation,
                    response.throttle_time_ms,
                )
            },
        );
        let mut results = self.run(call, names).await;
        results.extend(invalid.into_iter().map(|(k, e)| (k, Err(e))));
        Ok(results)
    }

    pub async fn delete_topics_by_id(
        &self,
        ids: impl IntoIterator<Item = Uuid>,
    ) -> Result<Results<Uuid, ()>> {
        self.delete_topics_by_id_with(ids, Default::default()).await
    }

    pub async fn delete_topics_by_id_with(
        &self,
        ids: impl IntoIterator<Item = Uuid>,
        options: DeleteTopicsOptions,
    ) -> Result<Results<Uuid, ()>> {
        let (ids, invalid) = split(ids, |id| invalid_id(id, "ID"));
        let call = Call::new(
            |_: &Uuid| Route::Controller,
            6..=6,
            |ids: &[Uuid], _, timeout: Duration| {
                let topics = ids
                    .iter()
                    .map(|&id| DeleteTopicState::default().with_topic_id(id));
                DeleteTopicsRequest::default()
                    .with_topics(topics.collect())
                    .with_timeout_ms(timeout.as_millis() as i32)
            },
            |_, ids: &[Uuid], response| {
                let results = response.responses.iter().map(|t| {
                    let result = check("DeleteTopics", t.error_code, t.error_message.as_ref());
                    (t.topic_id, result)
                });
                changed(
                    "DeleteTopics",
                    ids,
                    results.collect(),
                    options.retry_on_quota_violation,
                    response.throttle_time_ms,
                )
            },
        );
        let mut results = self.run(call, ids).await;
        results.extend(invalid.into_iter().map(|(k, e)| (k, Err(e))));
        Ok(results)
    }

    pub async fn create_partitions(
        &self,
        topics: impl IntoIterator<Item = (impl Into<String>, NewPartitions)>,
    ) -> Result<Results<String, ()>> {
        self.create_partitions_with(topics, Default::default())
            .await
    }

    pub async fn create_partitions_with(
        &self,
        topics: impl IntoIterator<Item = (impl Into<String>, NewPartitions)>,
        options: CreatePartitionsOptions,
    ) -> Result<Results<String, ()>> {
        let topics: BTreeMap<String, NewPartitions> =
            topics.into_iter().map(|(n, p)| (n.into(), p)).collect();
        let call = Call::new(
            |_: &String| Route::Controller,
            0..=3,
            |names: &[String], _, timeout: Duration| {
                let of = |name: &String| {
                    let new = &topics[name];
                    let assignments = new.assignments.as_ref().map(|all| {
                        let one = |brokers: &Vec<i32>| {
                            let brokers = brokers.iter().map(|&b| BrokerId(b)).collect();
                            CreatePartitionsAssignment::default().with_broker_ids(brokers)
                        };
                        all.iter().map(one).collect()
                    });
                    CreatePartitionsTopic::default()
                        .with_name(topic_name(name))
                        .with_count(new.total_count)
                        .with_assignments(assignments)
                };
                CreatePartitionsRequest::default()
                    .with_topics(names.iter().map(of).collect())
                    .with_timeout_ms(timeout.as_millis() as i32)
                    .with_validate_only(options.validate_only)
            },
            |_, names: &[String], response| {
                let results = response.results.iter().map(|t| {
                    let result = check("CreatePartitions", t.error_code, t.error_message.as_ref());
                    (t.name.0.to_string(), result)
                });
                changed(
                    "CreatePartitions",
                    names,
                    results.collect(),
                    options.retry_on_quota_violation,
                    response.throttle_time_ms,
                )
            },
        );
        Ok(self.run(call, topics.keys().cloned()).await)
    }

    pub async fn list_topics(&self) -> Result<BTreeMap<String, TopicListing>> {
        self.list_topics_with(Default::default()).await
    }

    pub async fn list_topics_with(
        &self,
        options: ListTopicsOptions,
    ) -> Result<BTreeMap<String, TopicListing>> {
        let all = |_, _| MetadataRequest::default().with_topics(None);
        self.one(Route::Any, 1..=12, all, |response: MetadataResponse| {
            let topics = response.topics.iter();
            let listed = topics
                .filter(|t| options.list_internal || !t.is_internal)
                .map(|t| {
                    let name = t.name.as_ref().map_or(String::new(), |n| n.0.to_string());
                    let listing = TopicListing {
                        name: name.clone(),
                        id: t.topic_id,
                        internal: t.is_internal,
                    };
                    (name, listing)
                });
            Ok(Ok(listed.collect()))
        })
        .await
    }

    pub async fn describe_topics(
        &self,
        names: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<Results<String, TopicDescription>> {
        self.describe_topics_with(names, Default::default()).await
    }

    pub async fn describe_topics_with(
        &self,
        names: impl IntoIterator<Item = impl Into<String>>,
        options: DescribeTopicsOptions,
    ) -> Result<Results<String, TopicDescription>> {
        let (names, invalid) = split(names.into_iter().map(Into::into), |n: &String| {
            invalid_topic(n)
        });
        let mut results = if names.is_empty() {
            BTreeMap::new()
        } else {
            // The response names brokers by their ID only.
            match self.describe_cluster().await {
                Ok(cluster) => {
                    let call = DescribeTopics {
                        nodes: cluster.nodes.into_iter().map(|n| (n.id, n)).collect(),
                        options,
                        partial: None,
                        metadata_only: false,
                    };
                    self.run(call, names).await
                }
                Err(e) => names.into_iter().map(|n| (n, Err(e.clone()))).collect(),
            }
        };
        results.extend(invalid.into_iter().map(|(k, e)| (k, Err(e))));
        Ok(results)
    }

    pub async fn describe_topics_by_id(
        &self,
        ids: impl IntoIterator<Item = Uuid>,
    ) -> Result<Results<Uuid, TopicDescription>> {
        self.describe_topics_by_id_with(ids, Default::default())
            .await
    }

    pub async fn describe_topics_by_id_with(
        &self,
        ids: impl IntoIterator<Item = Uuid>,
        options: DescribeTopicsOptions,
    ) -> Result<Results<Uuid, TopicDescription>> {
        let (ids, invalid) = split(ids, |id| invalid_id(id, "id"));
        let operations = options.include_authorized_operations;
        let call = Call::new(
            |_: &Uuid| Route::Any,
            12..=12,
            |ids: &[Uuid], _, _| {
                let topics = ids.iter().map(|&id| {
                    MetadataRequestTopic::default()
                        .with_topic_id(id)
                        .with_name(None)
                });
                MetadataRequest::default()
                    .with_topics(Some(topics.collect()))
                    .with_allow_auto_topic_creation(false)
                    .with_include_topic_authorized_operations(operations)
            },
            |_, ids: &[Uuid], response: MetadataResponse| {
                let nodes = nodes_of(&response);
                let done = ids.iter().map(|&id| {
                    let topic = response.topics.iter().find(|t| t.topic_id == id);
                    let result = match topic {
                        Some(t) if t.name.is_some() => from_metadata(t, &nodes, operations),
                        _ => Err(refused(
                            "Metadata",
                            ResponseError::UnknownTopicId,
                            format!("TopicId {} not found.", kafka_uuid(&id)),
                        )),
                    };
                    (id, result)
                });
                Ok(Reply {
                    done: done.collect(),
                    ..Default::default()
                })
            },
        );
        let mut results = self.run(call, ids).await;
        results.extend(invalid.into_iter().map(|(k, e)| (k, Err(e))));
        Ok(results)
    }

    /// `None` as the brokers of a partition stops its reassignment.
    pub async fn alter_partition_reassignments(
        &self,
        reassignments: impl IntoIterator<Item = (TopicPartition, Option<Vec<i32>>)>,
    ) -> Result<Results<TopicPartition, ()>> {
        self.alter_partition_reassignments_with(reassignments, true)
            .await
    }

    pub async fn alter_partition_reassignments_with(
        &self,
        reassignments: impl IntoIterator<Item = (TopicPartition, Option<Vec<i32>>)>,
        allow_replication_factor_change: bool,
    ) -> Result<Results<TopicPartition, ()>> {
        let reassignments: BTreeMap<_, _> = reassignments.into_iter().collect();
        let (partitions, invalid) = split(reassignments.keys().cloned(), invalid_partition);
        // Version 1 is the first that can forbid it.
        let versions = i16::from(!allow_replication_factor_change)..=1;
        let call = Call::new(
            |_: &TopicPartition| Route::Controller,
            versions,
            |keys: &[TopicPartition], version, timeout: Duration| {
                let of_keys = keys.iter().map(|k| (k, &reassignments[k]));
                let topics = by_topic(of_keys).into_iter().map(|(topic, partitions)| {
                    let partitions = partitions.into_iter().map(|(p, brokers)| {
                        let brokers = brokers
                            .as_ref()
                            .map(|b| b.iter().map(|&b| BrokerId(b)).collect());
                        ReassignablePartition::default()
                            .with_partition_index(p)
                            .with_replicas(brokers)
                    });
                    ReassignableTopic::default()
                        .with_name(topic_name(topic))
                        .with_partitions(partitions.collect())
                });
                let request = AlterPartitionReassignmentsRequest::default()
                    .with_topics(topics.collect())
                    .with_timeout_ms(timeout.as_millis() as i32);
                match version {
                    0 => request,
                    _ => request
                        .with_allow_replication_factor_change(allow_replication_factor_change),
                }
            },
            |_, keys: &[TopicPartition], response| {
                let context = "AlterPartitionReassignments";
                let top = check(
                    context,
                    response.error_code,
                    response.error_message.as_ref(),
                );
                if let Err(e) = &top
                    && e.code() == Some(ResponseError::NotController)
                {
                    return Err(e.clone());
                }
                // Check the raw count before publishing successes. Unlike Java,
                // preserve an explicit top-level error even on an empty reply.
                let expected = keys.len();
                let received: usize = response.responses.iter().map(|t| t.partitions.len()).sum();
                if received != expected
                    && top.is_ok()
                    && response
                        .responses
                        .iter()
                        .flat_map(|t| &t.partitions)
                        .all(|p| p.error_code == 0)
                {
                    let word = if received > expected { "many" } else { "less" };
                    let error = refused(
                        context,
                        ResponseError::UnknownServerError,
                        format!(
                            "The server returned too {word} results.Expected {expected} but received {received}"
                        ),
                    );
                    return Ok(Reply {
                        done: keys
                            .iter()
                            .cloned()
                            .map(|k| (k, Err(error.clone())))
                            .collect(),
                        ..Default::default()
                    });
                }
                let mut open: BTreeSet<&TopicPartition> = keys.iter().collect();
                let mut done = Vec::new();
                for t in &response.responses {
                    for p in &t.partitions {
                        let key = (t.name.0.to_string(), p.partition_index);
                        if open.remove(&key) {
                            let own = check(context, p.error_code, p.error_message.as_ref());
                            done.push((key, top.clone().and(own)));
                        }
                    }
                }
                let rest = top.and_then(|()| Err(missing(context)));
                done.extend(open.into_iter().map(|k| (k.clone(), rest.clone())));
                Ok(Reply {
                    done,
                    ..Default::default()
                })
            },
        );
        let mut results = self.run(call, partitions).await;
        results.extend(invalid.into_iter().map(|(k, e)| (k, Err(e))));
        Ok(results)
    }

    /// The reassignments that are going on, of these partitions or of all.
    pub async fn list_partition_reassignments(
        &self,
        partitions: Option<Vec<TopicPartition>>,
    ) -> Result<BTreeMap<TopicPartition, PartitionReassignment>> {
        if let Some(e) = partitions.iter().flatten().find_map(invalid_partition) {
            return Err(e);
        }
        let topics = partitions.map(|partitions| {
            let topics = by_topic(partitions.iter().map(|p| (p, ())))
                .into_iter()
                .map(|(topic, ps)| {
                    ListPartitionReassignmentsTopics::default()
                        .with_name(topic_name(topic))
                        .with_partition_indexes(ps.into_iter().map(|(p, ())| p).collect())
                });
            topics.collect::<Vec<_>>()
        });
        self.one(
            Route::Controller,
            0..=0,
            |_, timeout| {
                ListPartitionReassignmentsRequest::default()
                    .with_topics(topics.clone())
                    .with_timeout_ms(timeout.as_millis() as i32)
            },
            |response| {
                let message = response.error_message.as_ref();
                let result = check("ListPartitionReassignments", response.error_code, message);
                match result {
                    Err(e) if e.code() == Some(ResponseError::NotController) => return Err(e),
                    Err(e) => return Ok(Err(e)),
                    Ok(()) => {}
                }
                let ids = |b: &[BrokerId]| b.iter().map(|b| b.0).collect();
                let topics = response.topics.iter();
                let all = topics.flat_map(|t| {
                    t.partitions.iter().map(|p| {
                        let reassignment = PartitionReassignment {
                            replicas: ids(&p.replicas),
                            adding_replicas: ids(&p.adding_replicas),
                            removing_replicas: ids(&p.removing_replicas),
                        };
                        ((t.name.0.to_string(), p.partition_index), reassignment)
                    })
                });
                Ok(Ok(all.collect()))
            },
        )
        .await
    }
}

fn kafka_uuid(id: &Uuid) -> String {
    use base64::Engine;
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(id.as_bytes())
}

// Java spells the label differently for DeleteTopics and DescribeTopics.
fn invalid_id(id: &Uuid, label: &str) -> Option<Error> {
    id.is_nil().then(|| {
        refused(
            "admin",
            ResponseError::InvalidTopicException,
            format!(
                "The given topic {label} '{}' cannot be represented in a request.",
                kafka_uuid(id)
            ),
        )
    })
}

fn node(nodes: &BTreeMap<i32, Node>, id: i32) -> Node {
    let known = nodes.get(&id).cloned();
    known.unwrap_or_else(|| Node::new(id, "", 0, None))
}

fn some_nodes(nodes: &BTreeMap<i32, Node>, ids: &[BrokerId]) -> Vec<Node> {
    ids.iter().map(|b| node(nodes, b.0)).collect()
}

fn nodes_of(response: &MetadataResponse) -> BTreeMap<i32, Node> {
    let nodes = response.brokers.iter().map(|b| {
        let node = broker(b.node_id.0, &b.host, b.port, b.rack.as_ref());
        (node.id, node)
    });
    nodes.collect()
}

fn from_metadata(
    t: &kafka_protocol::messages::metadata_response::MetadataResponseTopic,
    nodes: &BTreeMap<i32, Node>,
    operations: bool,
) -> Result<TopicDescription> {
    check("Metadata", t.error_code, None)?;
    let mut partitions: Vec<PartitionDescription> = t
        .partitions
        .iter()
        .map(|p| PartitionDescription {
            partition: p.partition_index,
            leader: (p.leader_id.0 >= 0).then(|| node(nodes, p.leader_id.0)),
            replicas: some_nodes(nodes, &p.replica_nodes),
            isr: some_nodes(nodes, &p.isr_nodes),
            eligible_leader_replicas: None,
            last_known_eligible_leader_replicas: None,
        })
        .collect();
    partitions.sort_by_key(|p| p.partition);
    Ok(TopicDescription {
        name: t.name.as_ref().map_or(String::new(), |n| n.0.to_string()),
        id: t.topic_id,
        internal: t.is_internal,
        partitions,
        authorized_operations: operations
            .then(|| authorized(t.topic_authorized_operations))
            .flatten(),
    })
}

/// DescribeTopicPartitions, which gives many partitions in several responses. Brokers before Kafka 3.8 do not have it,
/// and get a Metadata request.
struct DescribeTopics {
    nodes: BTreeMap<i32, Node>,
    options: DescribeTopicsOptions,
    /// A topic that has more partitions than the last response had room for.
    partial: Option<TopicDescription>,
    metadata_only: bool,
}

enum Described {
    Partitions(DescribeTopicPartitionsResponse),
    Metadata(MetadataResponse),
}

impl DescribeTopics {
    fn description(
        &self,
        t: &kafka_protocol::messages::describe_topic_partitions_response::DescribeTopicPartitionsResponseTopic,
    ) -> TopicDescription {
        let nodes = &self.nodes;
        let partitions = t.partitions.iter().map(|p| PartitionDescription {
            partition: p.partition_index,
            leader: (p.leader_id.0 >= 0).then(|| node(nodes, p.leader_id.0)),
            replicas: some_nodes(nodes, &p.replica_nodes),
            isr: some_nodes(nodes, &p.isr_nodes),
            eligible_leader_replicas: p
                .eligible_leader_replicas
                .as_ref()
                .map(|ids| some_nodes(nodes, ids)),
            last_known_eligible_leader_replicas: p
                .last_known_elr
                .as_ref()
                .map(|ids| some_nodes(nodes, ids)),
        });
        TopicDescription {
            name: t.name.as_ref().map_or(String::new(), |n| n.0.to_string()),
            id: t.topic_id,
            internal: t.is_internal,
            partitions: partitions.collect(),
            authorized_operations: self
                .options
                .include_authorized_operations
                .then(|| authorized(t.topic_authorized_operations))
                .flatten(),
        }
    }
}

impl Api for DescribeTopics {
    type Key = String;
    type Value = TopicDescription;
    type Response = Described;

    fn route(&self, _: &String) -> Route {
        Route::Any
    }

    fn send(
        &mut self,
        conn: &Conn,
        _: To,
        names: &[String],
        timeout: Duration,
    ) -> Result<Sent<String, Described>> {
        let answer: Answer<Described> = if self.metadata_only {
            let operations = self.options.include_authorized_operations;
            let versions = if operations { 8 } else { 4 }..=12;
            let (_, answer) = start(conn, versions, timeout, |_| {
                let topics = names
                    .iter()
                    .map(|n| MetadataRequestTopic::default().with_name(Some(topic_name(n))));
                MetadataRequest::default()
                    .with_topics(Some(topics.collect()))
                    .with_allow_auto_topic_creation(false)
                    .with_include_topic_authorized_operations(operations)
            })?;
            Box::pin(async move { Ok(Described::Metadata(answer.await?)) })
        } else {
            let cursor = self.partial.as_ref().map(|t| {
                Cursor::default()
                    .with_topic_name(topic_name(&t.name))
                    .with_partition_index(t.partitions.len() as i32)
            });
            let (_, answer) = start(conn, 0..=0, timeout, |_| {
                let topics = names
                    .iter()
                    .map(|n| TopicRequest::default().with_name(topic_name(n)));
                DescribeTopicPartitionsRequest::default()
                    .with_topics(topics.collect())
                    .with_response_partition_limit(self.options.partition_size_limit_per_response)
                    .with_cursor(cursor)
            })?;
            Box::pin(async move { Ok(Described::Partitions(answer.await?)) })
        };
        Ok((names.to_vec(), answer))
    }

    fn receive(
        &mut self,
        _: To,
        names: &[String],
        response: Described,
    ) -> Result<Reply<String, TopicDescription>> {
        let mut reply = Reply::default();
        let response = match response {
            Described::Partitions(response) => response,
            Described::Metadata(response) => {
                let nodes = nodes_of(&response);
                let operations = self.options.include_authorized_operations;
                for name in names {
                    let topic = response
                        .topics
                        .iter()
                        .find(|t| t.name.as_ref().is_some_and(|n| n.0.as_str() == name));
                    let result = match topic {
                        Some(t) => from_metadata(t, &nodes, operations),
                        None => Err(refused(
                            "Metadata",
                            ResponseError::UnknownTopicOrPartition,
                            format!("there is no topic {name}"),
                        )),
                    };
                    reply.done.push((name.clone(), result));
                }
                return Ok(reply);
            }
        };
        // The topic and partition that the next response begins with.
        let mut next = response
            .next_cursor
            .as_ref()
            .map(|c| c.topic_name.0.to_string());
        let mut partial = self.partial.take();
        for t in &response.topics {
            let name = t.name.as_ref().map_or(String::new(), |n| n.0.to_string());
            if !names.contains(&name) {
                continue;
            }
            if let Err(e) = check("DescribeTopicPartitions", t.error_code, None) {
                if next.as_ref() == Some(&name) {
                    next = None;
                }
                partial = partial.filter(|p| p.name != name);
                reply.done.push((name, Err(e)));
                continue;
            }
            let mut description = self.description(t);
            if let Some(before) = partial.take_if(|p| p.name == name) {
                let new = std::mem::replace(&mut description, before);
                description.partitions.extend(new.partitions);
            }
            match next.as_ref() == Some(&name) {
                true => self.partial = Some(description),
                false => reply.done.push((name, Ok(description))),
            }
        }
        // Its last partitions were already there.
        if let Some(p) = partial {
            match next.as_ref() == Some(&p.name) {
                true => self.partial = Some(p),
                false => reply.done.push((p.name.clone(), Ok(p))),
            }
        }
        // Without any progress, this would ask in a circle.
        reply.more = !reply.done.is_empty() || self.partial.is_some();
        Ok(reply)
    }

    fn unsupported(&mut self, names: &[String], error: Error) -> Reply<String, TopicDescription> {
        if !self.metadata_only {
            self.metadata_only = true;
            self.partial = None;
            return Reply {
                more: true,
                ..Default::default()
            };
        }
        Reply {
            done: names
                .iter()
                .map(|n| (n.clone(), Err(error.clone())))
                .collect(),
            ..Default::default()
        }
    }
}
