//! The configs of topics, brokers, groups and client metrics.

use std::collections::{BTreeMap, BTreeSet};

use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::describe_configs_request::DescribeConfigsResource;
use kafka_protocol::messages::{
    AlterConfigsRequest, DescribeConfigsRequest, IncrementalAlterConfigsRequest,
    ListConfigResourcesRequest, alter_configs_request, incremental_alter_configs_request,
};

use super::driver::{Reply, Route};
use super::run::Call;
use super::{Admin, Results, check, missing, refused, split, str_bytes};
use crate::{Error, Result};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ConfigKind {
    Topic,
    Broker,
    BrokerLogger,
    ClientMetrics,
    Group,
    Unknown,
}

impl ConfigKind {
    fn wire(self) -> i8 {
        match self {
            ConfigKind::Unknown => 0,
            ConfigKind::Topic => 2,
            ConfigKind::Broker => 4,
            ConfigKind::BrokerLogger => 8,
            ConfigKind::ClientMetrics => 16,
            ConfigKind::Group => 32,
        }
    }

    fn from_wire(kind: i8) -> Self {
        match kind {
            2 => ConfigKind::Topic,
            4 => ConfigKind::Broker,
            8 => ConfigKind::BrokerLogger,
            16 => ConfigKind::ClientMetrics,
            32 => ConfigKind::Group,
            _ => ConfigKind::Unknown,
        }
    }
}

/// What has configs.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct ConfigResource {
    pub kind: ConfigKind,
    pub name: String,
}

impl ConfigResource {
    fn new(kind: ConfigKind, name: impl Into<String>) -> Self {
        ConfigResource {
            kind,
            name: name.into(),
        }
    }

    pub fn topic(name: impl Into<String>) -> Self {
        Self::new(ConfigKind::Topic, name)
    }

    pub fn broker(id: i32) -> Self {
        Self::new(ConfigKind::Broker, id.to_string())
    }

    /// What applies to all brokers without a value of their own.
    pub fn default_broker() -> Self {
        Self::new(ConfigKind::Broker, "")
    }

    pub fn broker_logger(id: i32) -> Self {
        Self::new(ConfigKind::BrokerLogger, id.to_string())
    }

    pub fn group(name: impl Into<String>) -> Self {
        Self::new(ConfigKind::Group, name)
    }

    pub fn client_metrics(name: impl Into<String>) -> Self {
        Self::new(ConfigKind::ClientMetrics, name)
    }

    /// The broker that has to be asked, if it is about one.
    fn broker_id(&self) -> Option<Result<i32>> {
        let one = match self.kind {
            ConfigKind::Broker => !self.name.is_empty(),
            ConfigKind::BrokerLogger => true,
            _ => false,
        };
        one.then(|| {
            self.name.parse().map_err(|_| {
                let why = format!("{:?} is not the ID of a broker", self.name);
                refused("admin", ResponseError::InvalidRequest, why)
            })
        })
    }

    fn route(&self) -> Route {
        match self.broker_id() {
            Some(Ok(id)) => Route::Broker(id),
            _ => Route::Any,
        }
    }

    fn invalid(&self) -> Option<Error> {
        self.broker_id().and_then(|id| id.err())
    }
}

/// Where a value comes from.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ConfigSource {
    Topic,
    Broker,
    DefaultBroker,
    StaticBroker,
    Default,
    BrokerLogger,
    ClientMetrics,
    Group,
    #[default]
    Unknown,
}

impl ConfigSource {
    pub(crate) fn from_wire(source: i8) -> Self {
        match source {
            1 => ConfigSource::Topic,
            2 => ConfigSource::Broker,
            3 => ConfigSource::DefaultBroker,
            4 => ConfigSource::StaticBroker,
            5 => ConfigSource::Default,
            6 => ConfigSource::BrokerLogger,
            7 => ConfigSource::ClientMetrics,
            8 => ConfigSource::Group,
            _ => ConfigSource::Unknown,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ConfigType {
    Boolean,
    String,
    Int,
    Short,
    Long,
    Double,
    List,
    Class,
    Password,
    #[default]
    Unknown,
}

impl ConfigType {
    fn from_wire(kind: i8) -> Self {
        match kind {
            1 => ConfigType::Boolean,
            2 => ConfigType::String,
            3 => ConfigType::Int,
            4 => ConfigType::Short,
            5 => ConfigType::Long,
            6 => ConfigType::Double,
            7 => ConfigType::List,
            8 => ConfigType::Class,
            9 => ConfigType::Password,
            _ => ConfigType::Unknown,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConfigEntry {
    pub name: String,
    /// `None` for a sensitive one.
    pub value: Option<String>,
    pub source: ConfigSource,
    pub sensitive: bool,
    pub read_only: bool,
    /// The other places that have a value, if asked for.
    pub synonyms: Vec<ConfigSynonym>,
    pub kind: ConfigType,
    pub documentation: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigSynonym {
    pub name: String,
    pub value: Option<String>,
    pub source: ConfigSource,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DescribeConfigsOptions {
    pub include_synonyms: bool,
    pub include_documentation: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AlterConfigsOptions {
    pub validate_only: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfigOp {
    Set,
    Delete,
    /// Adds to a list.
    Append,
    /// Takes from a list.
    Subtract,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlterConfigOp {
    pub name: String,
    pub value: Option<String>,
    pub op: ConfigOp,
}

impl AlterConfigOp {
    pub fn set(name: impl Into<String>, value: impl Into<String>) -> Self {
        AlterConfigOp {
            name: name.into(),
            value: Some(value.into()),
            op: ConfigOp::Set,
        }
    }

    pub fn delete(name: impl Into<String>) -> Self {
        AlterConfigOp {
            name: name.into(),
            value: None,
            op: ConfigOp::Delete,
        }
    }
}

/// Each resource of the request with what the response says about it.
fn per_resource<'a, V>(
    context: &'static str,
    keys: &[ConfigResource],
    results: impl Iterator<Item = (i8, &'a str, Result<V>)>,
) -> Result<Reply<ConfigResource, V>> {
    let mut open: BTreeSet<&ConfigResource> = keys.iter().collect();
    let mut done = Vec::new();
    for (kind, name, result) in results {
        let key = ConfigResource::new(ConfigKind::from_wire(kind), name);
        if !open.remove(&key) {
            continue;
        }
        if let Err(e) = &result
            && e.code() == Some(ResponseError::NotController)
        {
            return Err(e.clone());
        }
        done.push((key, result));
    }
    done.extend(open.into_iter().map(|k| (k.clone(), Err(missing(context)))));
    Ok(Reply {
        done,
        ..Default::default()
    })
}

impl Admin {
    pub async fn describe_configs(
        &self,
        resources: impl IntoIterator<Item = ConfigResource>,
    ) -> Result<Results<ConfigResource, Vec<ConfigEntry>>> {
        self.describe_configs_with(resources, Default::default())
            .await
    }

    pub async fn describe_configs_with(
        &self,
        resources: impl IntoIterator<Item = ConfigResource>,
        options: DescribeConfigsOptions,
    ) -> Result<Results<ConfigResource, Vec<ConfigEntry>>> {
        let (resources, invalid) = split(resources, ConfigResource::invalid);
        let versions = if options.include_documentation { 3 } else { 1 }..=4;
        let call = Call::new(
            ConfigResource::route,
            versions,
            |keys: &[ConfigResource], _, _| {
                let resources = keys.iter().map(|r| {
                    DescribeConfigsResource::default()
                        .with_resource_type(r.kind.wire())
                        .with_resource_name(str_bytes(&r.name))
                        .with_configuration_keys(None)
                });
                DescribeConfigsRequest::default()
                    .with_resources(resources.collect())
                    .with_include_synonyms(options.include_synonyms)
                    .with_include_documentation(options.include_documentation)
            },
            |_, keys: &[ConfigResource], response| {
                let results = response.results.iter().map(|r| {
                    let message = r.error_message.as_ref();
                    let result = check("DescribeConfigs", r.error_code, message).map(|()| {
                        let entries = r.configs.iter().map(|c| ConfigEntry {
                            name: c.name.to_string(),
                            value: c.value.as_ref().map(|v| v.to_string()),
                            source: ConfigSource::from_wire(c.config_source),
                            sensitive: c.is_sensitive,
                            read_only: c.read_only,
                            synonyms: c
                                .synonyms
                                .iter()
                                .map(|s| ConfigSynonym {
                                    name: s.name.to_string(),
                                    value: s.value.as_ref().map(|v| v.to_string()),
                                    source: ConfigSource::from_wire(s.source),
                                })
                                .collect(),
                            kind: ConfigType::from_wire(c.config_type),
                            documentation: c.documentation.as_ref().map(|d| d.to_string()),
                        });
                        entries.collect()
                    });
                    (r.resource_type, r.resource_name.as_str(), result)
                });
                per_resource("DescribeConfigs", keys, results)
            },
        );
        let mut results = self.run(call, resources).await;
        results.extend(invalid.into_iter().map(|(k, e)| (k, Err(e))));
        Ok(results)
    }

    /// Changes single values, and leaves the others as they are.
    pub async fn incremental_alter_configs(
        &self,
        changes: impl IntoIterator<Item = (ConfigResource, Vec<AlterConfigOp>)>,
    ) -> Result<Results<ConfigResource, ()>> {
        self.incremental_alter_configs_with(changes, Default::default())
            .await
    }

    pub async fn incremental_alter_configs_with(
        &self,
        changes: impl IntoIterator<Item = (ConfigResource, Vec<AlterConfigOp>)>,
        options: AlterConfigsOptions,
    ) -> Result<Results<ConfigResource, ()>> {
        let changes: BTreeMap<_, _> = changes.into_iter().collect();
        let (resources, invalid) = split(changes.keys().cloned(), ConfigResource::invalid);
        let call = Call::new(
            ConfigResource::route,
            0..=1,
            |keys: &[ConfigResource], _, _| {
                use incremental_alter_configs_request::{AlterConfigsResource, AlterableConfig};
                let resources = keys.iter().map(|r| {
                    let configs = changes[r].iter().map(|c| {
                        let op = match c.op {
                            ConfigOp::Set => 0,
                            ConfigOp::Delete => 1,
                            ConfigOp::Append => 2,
                            ConfigOp::Subtract => 3,
                        };
                        AlterableConfig::default()
                            .with_name(str_bytes(&c.name))
                            .with_config_operation(op)
                            .with_value(c.value.as_deref().map(str_bytes))
                    });
                    AlterConfigsResource::default()
                        .with_resource_type(r.kind.wire())
                        .with_resource_name(str_bytes(&r.name))
                        .with_configs(configs.collect())
                });
                IncrementalAlterConfigsRequest::default()
                    .with_resources(resources.collect())
                    .with_validate_only(options.validate_only)
            },
            |_, keys: &[ConfigResource], response| {
                let context = "IncrementalAlterConfigs";
                let results = response.responses.iter().map(|r| {
                    let result = check(context, r.error_code, r.error_message.as_ref());
                    (r.resource_type, r.resource_name.as_str(), result)
                });
                per_resource(context, keys, results)
            },
        );
        let mut results = self.run(call, resources).await;
        results.extend(invalid.into_iter().map(|(k, e)| (k, Err(e))));
        Ok(results)
    }

    /// Replaces all values of a resource: what is not named is back at its default. Java had this until 4.0, and
    /// [`Admin::incremental_alter_configs`] is what to use.
    pub async fn alter_configs(
        &self,
        configs: impl IntoIterator<Item = (ConfigResource, BTreeMap<String, String>)>,
    ) -> Result<Results<ConfigResource, ()>> {
        self.alter_configs_with(configs, Default::default()).await
    }

    pub async fn alter_configs_with(
        &self,
        configs: impl IntoIterator<Item = (ConfigResource, BTreeMap<String, String>)>,
        options: AlterConfigsOptions,
    ) -> Result<Results<ConfigResource, ()>> {
        let configs: BTreeMap<_, _> = configs.into_iter().collect();
        let (resources, invalid) = split(configs.keys().cloned(), ConfigResource::invalid);
        let call = Call::new(
            ConfigResource::route,
            0..=2,
            |keys: &[ConfigResource], _, _| {
                use alter_configs_request::{AlterConfigsResource, AlterableConfig};
                let resources = keys.iter().map(|r| {
                    let values = configs[r].iter().map(|(name, value)| {
                        AlterableConfig::default()
                            .with_name(str_bytes(name))
                            .with_value(Some(str_bytes(value)))
                    });
                    AlterConfigsResource::default()
                        .with_resource_type(r.kind.wire())
                        .with_resource_name(str_bytes(&r.name))
                        .with_configs(values.collect())
                });
                AlterConfigsRequest::default()
                    .with_resources(resources.collect())
                    .with_validate_only(options.validate_only)
            },
            |_, keys: &[ConfigResource], response| {
                let results = response.responses.iter().map(|r| {
                    let result = check("AlterConfigs", r.error_code, r.error_message.as_ref());
                    (r.resource_type, r.resource_name.as_str(), result)
                });
                per_resource("AlterConfigs", keys, results)
            },
        );
        let mut results = self.run(call, resources).await;
        results.extend(invalid.into_iter().map(|(k, e)| (k, Err(e))));
        Ok(results)
    }

    /// The resources of these kinds that have configs of their own, or of all kinds that the broker can list.
    pub async fn list_config_resources(&self, kinds: &[ConfigKind]) -> Result<Vec<ConfigResource>> {
        // Version 0 can list client metrics only, and does not say so.
        let only_metrics = kinds == [ConfigKind::ClientMetrics];
        self.one(
            Route::Any,
            i16::from(!only_metrics)..=1,
            |version, _| {
                let kinds = kinds.iter().filter(|_| version > 0).map(|k| k.wire());
                ListConfigResourcesRequest::default().with_resource_types(kinds.collect())
            },
            |response| {
                if let Err(e) = check("ListConfigResources", response.error_code, None) {
                    return Ok(Err(e));
                }
                let resources = response.config_resources.iter().map(|r| {
                    let kind = ConfigKind::from_wire(r.resource_type);
                    ConfigResource::new(kind, r.resource_name.to_string())
                });
                Ok(Ok(resources.collect()))
            },
        )
        .await
    }
}
