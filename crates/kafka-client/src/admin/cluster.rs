//! The cluster itself: its brokers, features, disks and the quorum of its controllers.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::add_raft_voter_request::Listener;
use kafka_protocol::messages::alter_replica_log_dirs_request::{
    AlterReplicaLogDir, AlterReplicaLogDirTopic,
};
use kafka_protocol::messages::describe_log_dirs_request::DescribableLogDirTopic;
use kafka_protocol::messages::describe_quorum_request::{PartitionData, TopicData};
use kafka_protocol::messages::update_features_request::FeatureUpdateKey;
use kafka_protocol::messages::{
    AddRaftVoterRequest, AlterReplicaLogDirsRequest, ApiVersionsRequest, BrokerId,
    DescribeClusterRequest, DescribeLogDirsRequest, DescribeLogDirsResponse, DescribeQuorumRequest,
    DescribeQuorumResponse, MetadataRequest, MetadataResponse, RemoveRaftVoterRequest,
    UnregisterBrokerRequest, UnregisterControllerRequest, UpdateFeaturesRequest,
};
use tokio::time::Instant;
use uuid::Uuid;

use super::acls::{AclOperation, authorized};
use super::driver::{Reply, Route};
use super::run::Call;
use super::{Admin, Node, Results, broker, check, missing, refused, str_bytes, topic_name};
use crate::{Error, Result, TopicPartition};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DescribeClusterOptions {
    pub include_authorized_operations: bool,
    /// Brokers that are registered and do not run. Kafka 4.0.
    pub include_fenced_brokers: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterDescription {
    pub cluster_id: String,
    pub nodes: Vec<Node>,
    pub controller: Option<Node>,
    /// Those of `nodes` that do not run.
    pub fenced: BTreeSet<i32>,
    pub authorized_operations: Option<BTreeSet<AclOperation>>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Features {
    /// The lowest and highest level of each feature that all brokers have agreed on.
    pub finalized: BTreeMap<String, (i16, i16)>,
    pub finalized_epoch: Option<i64>,
    /// The versions of each feature that the asked broker knows.
    pub supported: BTreeMap<String, (i16, i16)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpgradeType {
    Upgrade,
    /// A downgrade that loses no metadata.
    SafeDowngrade,
    UnsafeDowngrade,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FeatureUpdate {
    /// 0 removes the feature.
    pub max_version_level: i16,
    pub upgrade_type: UpgradeType,
}

#[derive(Debug, Clone)]
pub struct LogDir {
    pub error: Option<Error>,
    pub replicas: BTreeMap<TopicPartition, ReplicaInfo>,
    pub total_bytes: Option<i64>,
    pub usable_bytes: Option<i64>,
    /// Whether the broker cordoned this directory. Always false before DescribeLogDirs v5.
    pub is_cordoned: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplicaInfo {
    pub size: i64,
    pub offset_lag: i64,
    /// It is being copied here from another directory.
    pub is_future: bool,
}

/// A replica of a partition on one broker.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Replica {
    pub topic: String,
    pub partition: i32,
    pub broker: i32,
}

/// The directories of a replica, with how far behind each copy is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicaLogDirs {
    pub current: Option<String>,
    pub current_offset_lag: i64,
    /// Where it is being moved to.
    pub future: Option<String>,
    pub future_offset_lag: i64,
}

impl Default for ReplicaLogDirs {
    fn default() -> Self {
        ReplicaLogDirs {
            current: None,
            current_offset_lag: -1,
            future: None,
            future_offset_lag: -1,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuorumInfo {
    pub leader_id: i32,
    pub leader_epoch: i32,
    pub high_watermark: i64,
    pub voters: Vec<QuorumReplica>,
    pub observers: Vec<QuorumReplica>,
    /// The endpoints of the voters. Kafka 3.9.
    pub nodes: BTreeMap<i32, Vec<RaftVoterEndpoint>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuorumReplica {
    pub id: i32,
    pub directory_id: Uuid,
    pub log_end_offset: i64,
    pub last_fetch_timestamp: Option<i64>,
    pub last_caught_up_timestamp: Option<i64>,
}

/// Where the other controllers reach a voter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RaftVoterEndpoint {
    pub name: String,
    pub host: String,
    pub port: u16,
}

const METADATA_TOPIC: &str = "__cluster_metadata";

fn log_dirs(response: &DescribeLogDirsResponse) -> BTreeMap<String, LogDir> {
    let dirs = response.results.iter().map(|d| {
        let replicas = d.topics.iter().flat_map(|t| {
            t.partitions.iter().map(|p| {
                let info = ReplicaInfo {
                    size: p.partition_size,
                    offset_lag: p.offset_lag,
                    is_future: p.is_future_key,
                };
                ((t.name.0.to_string(), p.partition_index), info)
            })
        });
        let dir = LogDir {
            error: check("DescribeLogDirs", d.error_code, None).err(),
            replicas: replicas.collect(),
            total_bytes: (d.total_bytes != -1).then_some(d.total_bytes),
            usable_bytes: (d.usable_bytes != -1).then_some(d.usable_bytes),
            is_cordoned: d.is_cordoned,
        };
        (d.log_dir.to_string(), dir)
    });
    dirs.collect()
}

fn quorum(response: DescribeQuorumResponse) -> Result<QuorumInfo> {
    let context = "DescribeQuorum";
    check(
        context,
        response.error_code,
        response.error_message.as_ref(),
    )?;
    let partition = match response.topics.as_slice() {
        [t] if t.topic_name.0.as_str() == METADATA_TOPIC => match t.partitions.as_slice() {
            [p] if p.partition_index == 0 => p,
            _ => return Err(missing(context)),
        },
        _ => return Err(missing(context)),
    };
    let message = partition.error_message.as_ref();
    check(context, partition.error_code, message)?;
    let time = |t: i64| (t != -1).then_some(t);
    let replica =
        |r: &kafka_protocol::messages::describe_quorum_response::ReplicaState| QuorumReplica {
            id: r.replica_id.0,
            directory_id: r.replica_directory_id,
            log_end_offset: r.log_end_offset,
            last_fetch_timestamp: time(r.last_fetch_timestamp),
            last_caught_up_timestamp: time(r.last_caught_up_timestamp),
        };
    let nodes = response.nodes.iter().map(|n| {
        let listeners = n.listeners.iter().map(|l| RaftVoterEndpoint {
            name: l.name.to_string(),
            host: l.host.to_string(),
            port: l.port,
        });
        (n.node_id.0, listeners.collect())
    });
    Ok(QuorumInfo {
        leader_id: partition.leader_id.0,
        leader_epoch: partition.leader_epoch,
        high_watermark: partition.high_watermark,
        voters: partition.current_voters.iter().map(replica).collect(),
        observers: partition.observers.iter().map(replica).collect(),
        nodes: nodes.collect(),
    })
}

impl Admin {
    /// The IDs of the brokers that are there now, for a call that goes to each of them, and the handle with what is left
    /// of its time.
    pub(crate) async fn all_brokers(&self) -> Result<(Vec<i32>, Admin)> {
        let deadline = Instant::now() + self.call_timeout();
        let none = |_, _| MetadataRequest::default().with_topics(Some(Vec::new()));
        let ids = self.one(Route::Any, 1..=12, none, |response: MetadataResponse| {
            // A broker that does not know the others yet: ask again.
            if response.brokers.is_empty() {
                return Err(refused(
                    "Metadata",
                    ResponseError::LeaderNotAvailable,
                    "the response names no broker",
                ));
            }
            Ok(Ok(response.brokers.iter().map(|b| b.node_id.0).collect()))
        });
        let ids = ids.await?;
        let left = deadline.saturating_duration_since(Instant::now());
        Ok((ids, self.with_timeout(left)))
    }

    pub async fn describe_cluster(&self) -> Result<ClusterDescription> {
        self.describe_cluster_with(Default::default()).await
    }

    pub async fn describe_cluster_with(
        &self,
        options: DescribeClusterOptions,
    ) -> Result<ClusterDescription> {
        let operations = options.include_authorized_operations;
        let fenced = options.include_fenced_brokers;
        let described = self
            .one(
                Route::Any,
                if fenced { 2 } else { 0 }..=2,
                |version, _| {
                    let request = DescribeClusterRequest::default()
                        .with_include_cluster_authorized_operations(operations);
                    match version >= 2 {
                        true => request.with_include_fenced_brokers(fenced),
                        false => request,
                    }
                },
                |response| {
                    let message = response.error_message.as_ref();
                    if let Err(e) = check("DescribeCluster", response.error_code, message) {
                        return Ok(Err(e));
                    }
                    let nodes: Vec<Node> = response
                        .brokers
                        .iter()
                        .map(|b| broker(b.broker_id.0, &b.host, b.port, b.rack.as_ref()))
                        .collect();
                    let controller = response.controller_id.0;
                    let off = response.brokers.iter().filter(|b| b.is_fenced);
                    Ok(Ok(ClusterDescription {
                        cluster_id: response.cluster_id.to_string(),
                        controller: nodes.iter().find(|n| n.id == controller).cloned(),
                        fenced: off.map(|b| b.broker_id.0).collect(),
                        nodes,
                        authorized_operations: authorized(response.cluster_authorized_operations),
                    }))
                },
            )
            .await;
        match described {
            // Brokers before Kafka 2.8 say it in their metadata, without the fenced ones.
            Err(Error::UnsupportedVersion(_)) if !fenced => {}
            described => return described,
        }
        self.one(
            Route::Any,
            if operations { 8..=10 } else { 2..=12 },
            |_, _| {
                MetadataRequest::default()
                    .with_topics(Some(Vec::new()))
                    .with_include_cluster_authorized_operations(operations)
            },
            |response: MetadataResponse| {
                let nodes: Vec<Node> = response
                    .brokers
                    .iter()
                    .map(|b| broker(b.node_id.0, &b.host, b.port, b.rack.as_ref()))
                    .collect();
                let controller = response.controller_id.0;
                let cluster_id = response.cluster_id.as_ref();
                Ok(Ok(ClusterDescription {
                    cluster_id: cluster_id.map_or_else(String::new, |c| c.to_string()),
                    controller: nodes.iter().find(|n| n.id == controller).cloned(),
                    fenced: BTreeSet::new(),
                    nodes,
                    authorized_operations: operations
                        .then(|| authorized(response.cluster_authorized_operations))
                        .flatten(),
                }))
            },
        )
        .await
    }

    /// Ask any broker for the cluster's finalized features and its own supported versions.
    pub async fn describe_features(&self) -> Result<Features> {
        self.features_from(Route::Any).await
    }

    /// Ask this broker only, including on retries. Java: DescribeFeaturesOptions.nodeId.
    pub async fn describe_features_on(&self, broker: i32) -> Result<Features> {
        self.features_from(Route::Broker(broker)).await
    }

    async fn features_from(&self, route: Route) -> Result<Features> {
        self.one(
            route,
            0..=5,
            |_, _| {
                ApiVersionsRequest::default()
                    .with_client_software_name(str_bytes("kafstream"))
                    .with_client_software_version(str_bytes(env!("CARGO_PKG_VERSION")))
            },
            |response| {
                if let Err(e) = check("ApiVersions", response.error_code, None) {
                    return Ok(Err(e));
                }
                let finalized = response.finalized_features.iter().map(|f| {
                    let levels = (f.min_version_level, f.max_version_level);
                    (f.name.to_string(), levels)
                });
                let supported = response.supported_features.iter().map(|f| {
                    let versions = (f.min_version, f.max_version);
                    (f.name.to_string(), versions)
                });
                let epoch = response.finalized_features_epoch;
                Ok(Ok(Features {
                    finalized: finalized.collect(),
                    finalized_epoch: (epoch >= 0).then_some(epoch),
                    supported: supported.collect(),
                }))
            },
        )
        .await
    }

    pub async fn update_features(
        &self,
        updates: impl IntoIterator<Item = (impl Into<String>, FeatureUpdate)>,
    ) -> Result<Results<String, ()>> {
        self.update_features_with(updates, false).await
    }

    pub async fn update_features_with(
        &self,
        updates: impl IntoIterator<Item = (impl Into<String>, FeatureUpdate)>,
        validate_only: bool,
    ) -> Result<Results<String, ()>> {
        let updates: BTreeMap<String, FeatureUpdate> =
            updates.into_iter().map(|(n, u)| (n.into(), u)).collect();
        let invalid = |why: &str| {
            Err(refused(
                "UpdateFeatures",
                ResponseError::InvalidRequest,
                why,
            ))
        };
        if updates.is_empty() {
            return invalid("no feature is named");
        }
        for (name, update) in &updates {
            if name.trim().is_empty() {
                return invalid("a feature cannot have an empty name");
            }
            if update.max_version_level < 0 {
                return invalid("a level cannot be negative");
            }
            if update.max_version_level == 0 && update.upgrade_type == UpgradeType::Upgrade {
                return invalid("level 0 removes a feature, which is a downgrade");
            }
        }
        let call = Call::new(
            |_: &String| Route::Controller,
            i16::from(validate_only)..=2,
            |names: &[String], version, timeout: Duration| {
                let changes = names.iter().map(|name| {
                    let update = updates[name];
                    let change = FeatureUpdateKey::default()
                        .with_feature(str_bytes(name))
                        .with_max_version_level(update.max_version_level);
                    match (version, update.upgrade_type) {
                        (0, kind) => change.with_allow_downgrade(kind != UpgradeType::Upgrade),
                        (_, UpgradeType::Upgrade) => change.with_upgrade_type(1),
                        (_, UpgradeType::SafeDowngrade) => change.with_upgrade_type(2),
                        (_, UpgradeType::UnsafeDowngrade) => change.with_upgrade_type(3),
                    }
                });
                let request = UpdateFeaturesRequest::default()
                    .with_feature_updates(changes.collect())
                    .with_timeout_ms(timeout.as_millis() as i32);
                match version {
                    0 => request,
                    _ => request.with_validate_only(validate_only),
                }
            },
            |_, names: &[String], response| {
                let context = "UpdateFeatures";
                let message = response.error_message.as_ref();
                let top = check(context, response.error_code, message);
                if let Err(e) = &top
                    && e.code() == Some(ResponseError::NotController)
                {
                    return Err(e.clone());
                }
                // From version 2 on, there is one result for all of them.
                let done = names.iter().map(|name| {
                    let own = response.results.iter().find(|r| r.feature.as_str() == name);
                    let result = top.clone().and_then(|()| match own {
                        Some(r) => check(context, r.error_code, r.error_message.as_ref()),
                        None if response.results.is_empty() => Ok(()),
                        None => Err(missing(context)),
                    });
                    (name.clone(), result)
                });
                Ok(Reply {
                    done: done.collect(),
                    ..Default::default()
                })
            },
        );
        Ok(self.run(call, updates.keys().cloned()).await)
    }

    /// The directories of each of these brokers.
    pub async fn describe_log_dirs(
        &self,
        brokers: impl IntoIterator<Item = i32>,
    ) -> Result<Results<i32, BTreeMap<String, LogDir>>> {
        let brokers: BTreeSet<i32> = brokers.into_iter().collect();
        let call = Call::new(
            |&id: &i32| Route::Broker(id),
            1..=5,
            |_: &[i32], _, _| DescribeLogDirsRequest::default().with_topics(None),
            |_, brokers: &[i32], response| {
                let dirs = log_dirs(&response);
                let result = if dirs.is_empty() {
                    // Version 3 and later say why.
                    let code = match response.error_code {
                        0 => ResponseError::ClusterAuthorizationFailed.code(),
                        code => code,
                    };
                    check("DescribeLogDirs", code, None).map(|()| dirs)
                } else {
                    Ok(dirs)
                };
                Ok(Reply {
                    done: vec![(brokers[0], result)],
                    ..Default::default()
                })
            },
        );
        Ok(self.run(call, brokers).await)
    }

    /// The directory of each of these replicas.
    pub async fn describe_replica_log_dirs(
        &self,
        replicas: impl IntoIterator<Item = Replica>,
    ) -> Result<Results<Replica, ReplicaLogDirs>> {
        let replicas: BTreeSet<Replica> = replicas.into_iter().collect();
        let call = Call::new(
            |r: &Replica| Route::Broker(r.broker),
            1..=5,
            |replicas: &[Replica], _, _| {
                let mut topics: BTreeMap<&str, Vec<i32>> = BTreeMap::new();
                for r in replicas {
                    topics.entry(&r.topic).or_default().push(r.partition);
                }
                let topics = topics.into_iter().map(|(topic, partitions)| {
                    DescribableLogDirTopic::default()
                        .with_topic(topic_name(topic))
                        .with_partitions(partitions)
                });
                DescribeLogDirsRequest::default().with_topics(Some(topics.collect()))
            },
            |_, replicas: &[Replica], response| {
                let mut dirs = vec![ReplicaLogDirs::default(); replicas.len()];
                for (path, dir) in log_dirs(&response) {
                    match dir.error {
                        // A disk that has failed has no replicas to tell about.
                        Some(e) if e.code() == Some(ResponseError::KafkaStorageError) => continue,
                        Some(e) => {
                            let done = replicas.iter().map(|r| (r.clone(), Err(e.clone())));
                            return Ok(Reply {
                                done: done.collect(),
                                ..Default::default()
                            });
                        }
                        None => {}
                    }
                    for (r, dirs) in replicas.iter().zip(&mut dirs) {
                        let key = (r.topic.clone(), r.partition);
                        let Some(info) = dir.replicas.get(&key) else {
                            continue;
                        };
                        if info.is_future {
                            dirs.future = Some(path.clone());
                            dirs.future_offset_lag = info.offset_lag;
                        } else {
                            dirs.current = Some(path.clone());
                            dirs.current_offset_lag = info.offset_lag;
                        }
                    }
                }
                let done = replicas.iter().cloned().zip(dirs.into_iter().map(Ok));
                Ok(Reply {
                    done: done.collect(),
                    ..Default::default()
                })
            },
        );
        Ok(self.run(call, replicas).await)
    }

    /// Moves replicas to other directories of their broker.
    pub async fn alter_replica_log_dirs(
        &self,
        moves: impl IntoIterator<Item = (Replica, String)>,
    ) -> Result<Results<Replica, ()>> {
        let moves: BTreeMap<Replica, String> = moves.into_iter().collect();
        let call = Call::new(
            |r: &Replica| Route::Broker(r.broker),
            1..=2,
            |replicas: &[Replica], _, _| {
                let mut dirs: BTreeMap<&str, BTreeMap<&str, Vec<i32>>> = BTreeMap::new();
                for r in replicas {
                    let topics = dirs.entry(&moves[r]).or_default();
                    topics.entry(&r.topic).or_default().push(r.partition);
                }
                let dirs = dirs.into_iter().map(|(path, topics)| {
                    let topics = topics.into_iter().map(|(topic, partitions)| {
                        AlterReplicaLogDirTopic::default()
                            .with_name(topic_name(topic))
                            .with_partitions(partitions)
                    });
                    AlterReplicaLogDir::default()
                        .with_path(str_bytes(path))
                        .with_topics(topics.collect())
                });
                AlterReplicaLogDirsRequest::default().with_dirs(dirs.collect())
            },
            |_, replicas: &[Replica], response| {
                let done = replicas.iter().map(|r| {
                    let own = response
                        .results
                        .iter()
                        .filter(|t| t.topic_name.0.as_str() == r.topic)
                        .flat_map(|t| &t.partitions)
                        .find(|p| p.partition_index == r.partition);
                    let result = match own {
                        Some(p) => check("AlterReplicaLogDirs", p.error_code, None),
                        None => Err(missing("AlterReplicaLogDirs")),
                    };
                    (r.clone(), result)
                });
                Ok(Reply {
                    done: done.collect(),
                    ..Default::default()
                })
            },
        );
        Ok(self.run(call, moves.keys().cloned()).await)
    }

    pub async fn describe_metadata_quorum(&self) -> Result<QuorumInfo> {
        self.one(
            Route::Any,
            0..=2,
            |_, _| {
                let topic = TopicData::default()
                    .with_topic_name(topic_name(METADATA_TOPIC))
                    .with_partitions(vec![PartitionData::default().with_partition_index(0)]);
                DescribeQuorumRequest::default().with_topics(vec![topic])
            },
            |response| Ok(Ok(quorum(response)?)),
        )
        .await
    }

    /// Removes a controller registration, not its vote in the metadata quorum.
    pub async fn unregister_controller(&self, id: i32) -> Result<()> {
        self.one_with_limit(
            self.unregister_retries,
            Route::Any,
            0..=0,
            |_, _| UnregisterControllerRequest::default().with_controller_id(id),
            |response| {
                let message = response.error_message.as_ref();
                match check("UnregisterController", response.error_code, message) {
                    Err(e) if e.code() == Some(ResponseError::RequestTimedOut) => Err(e),
                    result => Ok(result),
                }
            },
        )
        .await
    }

    /// Removes a broker that does not run from the metadata of the cluster.
    pub async fn unregister_broker(&self, id: i32) -> Result<()> {
        self.one_with_limit(
            self.unregister_retries,
            Route::Any,
            0..=0,
            |_, _| UnregisterBrokerRequest::default().with_broker_id(BrokerId(id)),
            |response| {
                let message = response.error_message.as_ref();
                match check("UnregisterBroker", response.error_code, message) {
                    Err(e) if e.code() == Some(ResponseError::RequestTimedOut) => Err(e),
                    result => Ok(result),
                }
            },
        )
        .await
    }

    /// Makes a controller a voter of the quorum. `cluster_id` guards against the wrong cluster.
    pub async fn add_raft_voter(
        &self,
        id: i32,
        directory_id: Uuid,
        endpoints: &[RaftVoterEndpoint],
        cluster_id: Option<&str>,
    ) -> Result<()> {
        self.one(
            Route::Any,
            0..=0,
            |_, timeout| {
                let listeners = endpoints.iter().map(|e| {
                    Listener::default()
                        .with_name(str_bytes(&e.name))
                        .with_host(str_bytes(&e.host))
                        .with_port(e.port)
                });
                AddRaftVoterRequest::default()
                    .with_cluster_id(cluster_id.map(str_bytes))
                    .with_timeout_ms(timeout.as_millis() as i32)
                    .with_voter_id(id)
                    .with_voter_directory_id(directory_id)
                    .with_listeners(listeners.collect())
            },
            |response| {
                let message = response.error_message.as_ref();
                match check("AddRaftVoter", response.error_code, message) {
                    Err(e) if e.code() == Some(ResponseError::NotController) => Err(e),
                    result => Ok(result),
                }
            },
        )
        .await
    }

    pub async fn remove_raft_voter(
        &self,
        id: i32,
        directory_id: Uuid,
        cluster_id: Option<&str>,
    ) -> Result<()> {
        self.one(
            Route::Any,
            0..=0,
            |_, _| {
                RemoveRaftVoterRequest::default()
                    .with_cluster_id(cluster_id.map(str_bytes))
                    .with_voter_id(id)
                    .with_voter_directory_id(directory_id)
            },
            |response| {
                let message = response.error_message.as_ref();
                match check("RemoveRaftVoter", response.error_code, message) {
                    Err(e) if e.code() == Some(ResponseError::NotController) => Err(e),
                    result => Ok(result),
                }
            },
        )
        .await
    }
}
