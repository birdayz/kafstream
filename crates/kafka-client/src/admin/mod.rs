//! [`Admin`]: everything else that one can ask a broker (K-21). Java: `KafkaAdminClient`.
//!
//! A call about several things has a result for each of them. It returns when each has one, or after
//! `default.api.timeout.ms`. Until then, what can still succeed is tried again, as in Java.

mod acls;
mod cluster;
mod configs;
mod driver;
mod groups;
mod records;
mod run;
mod share;
mod topics;
mod transactions;
mod users;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::TopicName;
use kafka_protocol::protocol::StrBytes;
use parking_lot::Mutex;

pub use acls::{
    Acl, AclFilter, AclOperation, AclPermission, PatternType, QuotaAlteration, QuotaEntity,
    QuotaFilter, QuotaMatch, ResourceType,
};
pub use cluster::{
    ClusterDescription, DescribeClusterOptions, FeatureUpdate, Features, LogDir, QuorumInfo,
    QuorumReplica, RaftVoterEndpoint, Replica, ReplicaInfo, ReplicaLogDirs, UpgradeType,
};
pub use configs::{
    AlterConfigOp, AlterConfigsOptions, ConfigEntry, ConfigKind, ConfigOp, ConfigResource,
    ConfigSource, ConfigSynonym, ConfigType, DescribeConfigsOptions,
};
pub use groups::{
    ClassicGroupDescription, ConsumerGroupDescription, DescribeGroupsOptions, GroupListing,
    GroupState, GroupType, ListGroupOffsetsOptions, ListGroupsOptions, MemberDescription,
};
pub use records::{ElectionType, ListOffsetsOptions, ListedOffset, OffsetSpec};
pub use share::{
    ShareGroupDescription, ShareMemberDescription, StreamsAssignment, StreamsGroupDescription,
    StreamsMemberDescription, StreamsTopic, Subtopology, TaskIds,
};
pub use topics::{
    CreatePartitionsOptions, CreateTopicsOptions, CreatedTopic, DeleteTopicsOptions,
    DescribeTopicsOptions, ListTopicsOptions, NewPartitions, NewTopic, PartitionDescription,
    PartitionReassignment, TopicDescription, TopicListing, TopicMetadata,
};
pub use transactions::{
    AbortTransactionSpec, ListTransactionsOptions, ProducerIdAndEpoch, ProducerState,
    TransactionDescription, TransactionListing, TransactionState,
};
pub use users::{
    CreateDelegationTokenOptions, DelegationToken, Principal, ScramAlteration, ScramCredential,
    ScramMechanism,
};

use crate::client::Client;
pub use crate::metadata::Node;
use crate::{Error, Result, TopicPartition, check_with};

/// The result for each key of a call.
pub type Results<K, V> = BTreeMap<K, Result<V>>;

/// Cheap to clone, and all clones share the connections of the client.
#[derive(Clone)]
pub struct Admin {
    client: Client,
    /// Instead of `default.api.timeout.ms`.
    timeout: Option<Duration>,
    partition_retries: Option<u32>,
    unregister_retries: Option<u32>,
    /// As in Java, the leaders that the last calls have found.
    leaders: Arc<Mutex<BTreeMap<TopicPartition, i32>>>,
}

impl Admin {
    /// Create a dedicated client inside a Tokio runtime. As with Java's default
    /// `bootstrap.resolve.timeout.ms=0`, wait for bootstrap DNS before returning.
    /// Use [`crate::ClientConfig::from_admin_settings`] to read Admin properties.
    pub async fn from_config(mut config: crate::ClientConfig) -> Result<Self> {
        let brokers = config.brokers()?;
        let mut resolved = Vec::new();
        for (server, (host, _)) in config.bootstrap_servers.into_iter().zip(brokers) {
            if config
                .network
                .resolve(&host)
                .await
                .is_ok_and(|ips| !ips.is_empty())
            {
                resolved.push(server);
            }
        }
        if resolved.is_empty() {
            return Err(Error::Config(
                "No resolvable bootstrap urls given in bootstrap.servers".into(),
            ));
        }
        config.bootstrap_servers = resolved;
        Client::new(config).map(Self::new)
    }

    /// Share a client without resolving its bootstrap addresses here.
    pub fn new(client: Client) -> Self {
        Admin {
            client,
            timeout: None,
            partition_retries: None,
            unregister_retries: None,
            leaders: Arc::default(),
        }
    }

    /// The time that a whole call has. As in Java, at least that of one attempt, unless said otherwise.
    pub(crate) fn call_timeout(&self) -> Duration {
        let config = self.client.config();
        let default = config.default_api_timeout.max(config.request_timeout);
        self.timeout.unwrap_or(default)
    }

    /// Limit retries for `list_offsets` and `delete_records` only. Each call gets one
    /// initial attempt plus this many retries for metadata lookup and independently
    /// for each broker. By default only the call deadline limits retries.
    pub fn with_partition_retries(&self, retries: u32) -> Self {
        Admin {
            partition_retries: Some(retries),
            ..self.clone()
        }
    }

    /// Limit retries after the first attempt for broker and controller unregistration.
    /// Without this setting the call deadline alone bounds retries.
    pub fn with_unregister_retries(&self, retries: u32) -> Self {
        Admin {
            unregister_retries: Some(retries),
            ..self.clone()
        }
    }

    /// The same, with another time for a whole call. Java: the `timeoutMs` of the options.
    pub fn with_timeout(&self, timeout: Duration) -> Self {
        Admin {
            timeout: Some(timeout),
            ..self.clone()
        }
    }
}

pub(crate) fn str_bytes(s: &str) -> StrBytes {
    StrBytes::from_string(s.to_string())
}

pub(crate) fn topic_name(s: &str) -> TopicName {
    TopicName(str_bytes(s))
}

/// An error that the broker could have answered with, and why.
pub(crate) fn refused(
    context: &'static str,
    error: ResponseError,
    message: impl AsRef<str>,
) -> Error {
    let message = message.as_ref();
    let message = (!message.is_empty()).then(|| message.into());
    Error::Broker {
        context,
        error,
        message,
    }
}

/// The error code of a response, with the message of the broker.
pub(crate) fn check(context: &'static str, code: i16, message: Option<&StrBytes>) -> Result<()> {
    check_with(context, code, message.map(|m| m.as_str()))
}

/// A broker from what a response says about it.
pub(crate) fn broker(id: i32, host: &str, port: i32, rack: Option<&StrBytes>) -> Node {
    let port = u16::try_from(port).unwrap_or(0);
    Node::new(id, host, port, rack.map(|r| r.as_str()))
}

/// Java fails a key that the response of a broker says nothing about.
pub(crate) fn missing(context: &'static str) -> Error {
    refused(
        context,
        ResponseError::UnknownServerError,
        "the response of the broker has no result for this",
    )
}

/// Each key once, and those that cannot be sent with why.
pub(crate) fn split<K: Ord>(
    keys: impl IntoIterator<Item = K>,
    invalid: impl Fn(&K) -> Option<Error>,
) -> (BTreeSet<K>, Vec<(K, Error)>) {
    let (mut valid, mut refused) = (BTreeSet::new(), Vec::new());
    for key in keys {
        match invalid(&key) {
            Some(e) => refused.push((key, e)),
            None => {
                valid.insert(key);
            }
        }
    }
    (valid, refused)
}

/// A name that a request cannot say. As in Java, it is not sent.
pub(crate) fn invalid_topic(name: &str) -> Option<Error> {
    name.is_empty().then(|| {
        refused(
            "admin",
            ResponseError::InvalidTopicException,
            "The given topic name '' cannot be represented in a request.",
        )
    })
}

pub(crate) fn invalid_partition((topic, partition): &TopicPartition) -> Option<Error> {
    invalid_topic(topic).or_else(|| {
        (*partition < 0).then(|| {
            let why = format!("{partition} is not a partition");
            refused("admin", ResponseError::InvalidTopicException, why)
        })
    })
}

/// Puts partitions of one topic together, as requests have them.
pub(crate) fn by_topic<'a, T>(
    partitions: impl IntoIterator<Item = (&'a TopicPartition, T)>,
) -> BTreeMap<&'a str, Vec<(i32, T)>> {
    let mut topics: BTreeMap<&str, Vec<(i32, T)>> = BTreeMap::new();
    for ((topic, partition), value) in partitions {
        topics.entry(topic).or_default().push((*partition, value));
    }
    topics
}
