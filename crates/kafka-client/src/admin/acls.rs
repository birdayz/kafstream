//! ACLs and quotas: who may do what, and how much.

use std::collections::{BTreeMap, BTreeSet};

use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::alter_client_quotas_request::{EntityData, EntryData, OpData};
use kafka_protocol::messages::create_acls_request::AclCreation;
use kafka_protocol::messages::delete_acls_request::DeleteAclsFilter;
use kafka_protocol::messages::describe_client_quotas_request::ComponentData;
use kafka_protocol::messages::{
    AlterClientQuotasRequest, CreateAclsRequest, DeleteAclsRequest, DescribeAclsRequest,
    DescribeClientQuotasRequest,
};

use super::driver::{Reply, Route};
use super::run::Call;
use super::{Admin, Results, check, missing, refused, str_bytes};
use crate::{Error, Result};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ResourceType {
    Unknown,
    /// In a filter: every type.
    Any,
    Topic,
    Group,
    Cluster,
    TransactionalId,
    DelegationToken,
    User,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum PatternType {
    Unknown,
    /// In a filter: literal and prefixed.
    Any,
    /// In a filter: everything that applies to the name, also through prefixes and `*`.
    Match,
    Literal,
    Prefixed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum AclOperation {
    Unknown,
    /// In a filter: every operation.
    Any,
    All,
    Read,
    Write,
    Create,
    Delete,
    Alter,
    Describe,
    ClusterAction,
    DescribeConfigs,
    AlterConfigs,
    IdempotentWrite,
    CreateTokens,
    DescribeTokens,
    TwoPhaseCommit,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum AclPermission {
    Unknown,
    /// In a filter: both.
    Any,
    Deny,
    Allow,
}

/// The numbers of the wire are the positions in these lists.
macro_rules! wire {
    ($type:ident: $($variant:ident)*) => {
        impl $type {
            const ALL: &[$type] = &[$($type::$variant),*];

            fn wire(self) -> i8 {
                self as i8
            }

            fn from_wire(number: i8) -> Self {
                let found = Self::ALL.get(number as u8 as usize);
                found.copied().unwrap_or($type::Unknown)
            }
        }
    };
}

wire!(ResourceType: Unknown Any Topic Group Cluster TransactionalId DelegationToken User);
wire!(PatternType: Unknown Any Match Literal Prefixed);
wire!(AclOperation: Unknown Any All Read Write Create Delete Alter Describe ClusterAction DescribeConfigs
    AlterConfigs IdempotentWrite CreateTokens DescribeTokens TwoPhaseCommit);
wire!(AclPermission: Unknown Any Deny Allow);

/// The operations in a bit field of a response, or `None` if the broker does not say.
pub(crate) fn authorized(bits: i32) -> Option<BTreeSet<AclOperation>> {
    if bits == i32::MIN {
        return None;
    }
    let set = AclOperation::ALL.iter().skip(3);
    let set = set.filter(|op| bits & (1 << op.wire()) != 0);
    Some(set.copied().collect())
}

/// That a principal may, or may not, do something with a resource.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Acl {
    pub resource_type: ResourceType,
    pub resource_name: String,
    pub pattern_type: PatternType,
    /// Such as `User:ann`.
    pub principal: String,
    /// `*` for every host.
    pub host: String,
    pub operation: AclOperation,
    pub permission: AclPermission,
}

impl Acl {
    /// Why it cannot be created, if it names no single thing.
    fn indefinite(&self) -> Option<&'static str> {
        if matches!(
            self.resource_type,
            ResourceType::Any | ResourceType::Unknown
        ) {
            Some("the resource type has to be one type")
        } else if !matches!(
            self.pattern_type,
            PatternType::Literal | PatternType::Prefixed
        ) {
            Some("the pattern type has to be literal or prefixed")
        } else if matches!(self.operation, AclOperation::Any | AclOperation::Unknown) {
            Some("the operation has to be one operation")
        } else if matches!(self.permission, AclPermission::Any | AclPermission::Unknown) {
            Some("the permission has to be allow or deny")
        } else {
            None
        }
    }
}

/// Which ACLs. `None` and `Any` match everything.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct AclFilter {
    pub resource_type: ResourceType,
    pub resource_name: Option<String>,
    pub pattern_type: PatternType,
    pub principal: Option<String>,
    pub host: Option<String>,
    pub operation: AclOperation,
    pub permission: AclPermission,
}

impl Default for AclFilter {
    fn default() -> Self {
        AclFilter {
            resource_type: ResourceType::Any,
            resource_name: None,
            pattern_type: PatternType::Any,
            principal: None,
            host: None,
            operation: AclOperation::Any,
            permission: AclPermission::Any,
        }
    }
}

impl AclFilter {
    fn unknown(&self) -> Option<Error> {
        let unknown = self.resource_type == ResourceType::Unknown
            || self.pattern_type == PatternType::Unknown
            || self.operation == AclOperation::Unknown
            || self.permission == AclPermission::Unknown;
        unknown.then(|| {
            refused(
                "admin",
                ResponseError::InvalidRequest,
                "a filter cannot have unknown elements",
            )
        })
    }
}

/// The name of each part of an entity, such as `user` or `client-id`, and its name or `None` for the default.
pub type QuotaEntity = BTreeMap<String, Option<String>>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QuotaMatch {
    Name(String),
    Default,
    /// Any name, and the default.
    Any,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct QuotaFilter {
    /// The entity types that an entity has to have, and which names.
    pub components: Vec<(String, QuotaMatch)>,
    /// Leaves out entities that have more types than these.
    pub strict: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct QuotaAlteration {
    pub entity: QuotaEntity,
    /// `None` removes a quota.
    pub changes: Vec<(String, Option<f64>)>,
}

fn entity<'a>(parts: impl Iterator<Item = (&'a str, Option<&'a str>)>) -> QuotaEntity {
    let parts = parts.map(|(kind, name)| (kind.to_string(), name.map(str::to_string)));
    parts.collect()
}

impl Admin {
    pub async fn describe_acls(&self, filter: AclFilter) -> Result<Vec<Acl>> {
        if let Some(e) = filter.unknown() {
            return Err(e);
        }
        self.one(
            Route::Any,
            1..=3,
            |_, _| {
                DescribeAclsRequest::default()
                    .with_resource_type_filter(filter.resource_type.wire())
                    .with_resource_name_filter(filter.resource_name.as_deref().map(str_bytes))
                    .with_pattern_type_filter(filter.pattern_type.wire())
                    .with_principal_filter(filter.principal.as_deref().map(str_bytes))
                    .with_host_filter(filter.host.as_deref().map(str_bytes))
                    .with_operation(filter.operation.wire())
                    .with_permission_type(filter.permission.wire())
            },
            |response| {
                let message = response.error_message.as_ref();
                if let Err(e) = check("DescribeAcls", response.error_code, message) {
                    return Ok(Err(e));
                }
                let acls = response.resources.iter().flat_map(|r| {
                    r.acls.iter().map(|a| Acl {
                        resource_type: ResourceType::from_wire(r.resource_type),
                        resource_name: r.resource_name.to_string(),
                        pattern_type: PatternType::from_wire(r.pattern_type),
                        principal: a.principal.to_string(),
                        host: a.host.to_string(),
                        operation: AclOperation::from_wire(a.operation),
                        permission: AclPermission::from_wire(a.permission_type),
                    })
                });
                Ok(Ok(acls.collect()))
            },
        )
        .await
    }

    pub async fn create_acls(
        &self,
        acls: impl IntoIterator<Item = Acl>,
    ) -> Result<Results<Acl, ()>> {
        let (mut valid, mut results) = (BTreeSet::new(), BTreeMap::new());
        for acl in acls {
            match acl.indefinite() {
                Some(why) => {
                    let e = refused("CreateAcls", ResponseError::InvalidRequest, why);
                    results.insert(acl, Err(e));
                }
                None => {
                    valid.insert(acl);
                }
            }
        }
        let call = Call::new(
            |_: &Acl| Route::Any,
            1..=3,
            |acls: &[Acl], _, _| {
                let creations = acls.iter().map(|a| {
                    AclCreation::default()
                        .with_resource_type(a.resource_type.wire())
                        .with_resource_name(str_bytes(&a.resource_name))
                        .with_resource_pattern_type(a.pattern_type.wire())
                        .with_principal(str_bytes(&a.principal))
                        .with_host(str_bytes(&a.host))
                        .with_operation(a.operation.wire())
                        .with_permission_type(a.permission.wire())
                });
                CreateAclsRequest::default().with_creations(creations.collect())
            },
            // The results are in the order of the request.
            |_, acls: &[Acl], response| {
                let mut answers = response.results.iter();
                let done = acls.iter().map(|acl| {
                    let result = match answers.next() {
                        Some(a) => check("CreateAcls", a.error_code, a.error_message.as_ref()),
                        None => Err(missing("CreateAcls")),
                    };
                    match result {
                        Err(e) if e.code() == Some(ResponseError::NotController) => Err(e),
                        result => Ok((acl.clone(), result)),
                    }
                });
                Ok(Reply {
                    done: done.collect::<Result<_>>()?,
                    ..Default::default()
                })
            },
        );
        results.extend(self.run(call, valid).await);
        Ok(results)
    }

    /// Deletes all ACLs that match one of the filters, and gives those that there were for each.
    /// An unknown element in any filter fails every filter without sending the request.
    pub async fn delete_acls(
        &self,
        filters: impl IntoIterator<Item = AclFilter>,
    ) -> Result<Results<AclFilter, Vec<Result<Acl>>>> {
        let filters: BTreeSet<AclFilter> = filters.into_iter().collect();
        if let Some(error) = filters.iter().find_map(AclFilter::unknown) {
            return Ok(filters
                .into_iter()
                .map(|f| (f, Err(error.clone())))
                .collect());
        }
        let call = Call::new(
            |_: &AclFilter| Route::Any,
            1..=3,
            |filters: &[AclFilter], _, _| {
                let filters = filters.iter().map(|f| {
                    DeleteAclsFilter::default()
                        .with_resource_type_filter(f.resource_type.wire())
                        .with_resource_name_filter(f.resource_name.as_deref().map(str_bytes))
                        .with_pattern_type_filter(f.pattern_type.wire())
                        .with_principal_filter(f.principal.as_deref().map(str_bytes))
                        .with_host_filter(f.host.as_deref().map(str_bytes))
                        .with_operation(f.operation.wire())
                        .with_permission_type(f.permission.wire())
                });
                DeleteAclsRequest::default().with_filters(filters.collect())
            },
            |_, filters: &[AclFilter], response| {
                let mut answers = response.filter_results.iter();
                let done = filters.iter().map(|filter| {
                    let result = match answers.next() {
                        Some(a) => {
                            let message = a.error_message.as_ref();
                            check("DeleteAcls", a.error_code, message).map(|()| {
                                let acls = a.matching_acls.iter().map(|m| {
                                    let message = m.error_message.as_ref();
                                    check("DeleteAcls", m.error_code, message)?;
                                    Ok(Acl {
                                        resource_type: ResourceType::from_wire(m.resource_type),
                                        resource_name: m.resource_name.to_string(),
                                        pattern_type: PatternType::from_wire(m.pattern_type),
                                        principal: m.principal.to_string(),
                                        host: m.host.to_string(),
                                        operation: AclOperation::from_wire(m.operation),
                                        permission: AclPermission::from_wire(m.permission_type),
                                    })
                                });
                                acls.collect()
                            })
                        }
                        None => Err(missing("DeleteAcls")),
                    };
                    match result {
                        Err(e) if e.code() == Some(ResponseError::NotController) => Err(e),
                        result => Ok((filter.clone(), result)),
                    }
                });
                Ok(Reply {
                    done: done.collect::<Result<_>>()?,
                    ..Default::default()
                })
            },
        );
        Ok(self.run(call, filters).await)
    }

    pub async fn describe_client_quotas(
        &self,
        filter: QuotaFilter,
    ) -> Result<BTreeMap<QuotaEntity, BTreeMap<String, f64>>> {
        self.one(
            Route::Any,
            0..=1,
            |_, _| {
                let components = filter.components.iter().map(|(kind, how)| {
                    let component = ComponentData::default().with_entity_type(str_bytes(kind));
                    match how {
                        QuotaMatch::Name(name) => component
                            .with_match_type(0)
                            .with_match(Some(str_bytes(name))),
                        QuotaMatch::Default => component.with_match_type(1).with_match(None),
                        QuotaMatch::Any => component.with_match_type(2).with_match(None),
                    }
                });
                DescribeClientQuotasRequest::default()
                    .with_components(components.collect())
                    .with_strict(filter.strict)
            },
            |response| {
                let message = response.error_message.as_ref();
                if let Err(e) = check("DescribeClientQuotas", response.error_code, message) {
                    return Ok(Err(e));
                }
                let entries = response.entries.iter().flatten().map(|e| {
                    let parts = e.entity.iter().map(|p| {
                        let name = p.entity_name.as_ref().map(|n| n.as_str());
                        (p.entity_type.as_str(), name)
                    });
                    let values = e.values.iter().map(|v| (v.key.to_string(), v.value));
                    (entity(parts), values.collect())
                });
                Ok(Ok(entries.collect()))
            },
        )
        .await
    }

    pub async fn alter_client_quotas(
        &self,
        alterations: impl IntoIterator<Item = QuotaAlteration>,
    ) -> Result<Results<QuotaEntity, ()>> {
        self.alter_client_quotas_with(alterations, false).await
    }

    pub async fn alter_client_quotas_with(
        &self,
        alterations: impl IntoIterator<Item = QuotaAlteration>,
        validate_only: bool,
    ) -> Result<Results<QuotaEntity, ()>> {
        let changes: BTreeMap<QuotaEntity, Vec<(String, Option<f64>)>> = alterations
            .into_iter()
            .map(|a| (a.entity, a.changes))
            .collect();
        let call = Call::new(
            |_: &QuotaEntity| Route::Any,
            0..=1,
            |entities: &[QuotaEntity], _, _| {
                let entries = entities.iter().map(|e| {
                    let parts = e.iter().map(|(kind, name)| {
                        EntityData::default()
                            .with_entity_type(str_bytes(kind))
                            .with_entity_name(name.as_deref().map(str_bytes))
                    });
                    let ops = changes[e].iter().map(|(key, value)| {
                        OpData::default()
                            .with_key(str_bytes(key))
                            .with_value(value.unwrap_or(0.0))
                            .with_remove(value.is_none())
                    });
                    EntryData::default()
                        .with_entity(parts.collect())
                        .with_ops(ops.collect())
                });
                AlterClientQuotasRequest::default()
                    .with_entries(entries.collect())
                    .with_validate_only(validate_only)
            },
            |_, entities: &[QuotaEntity], response| {
                let answers = response.entries.iter().map(|e| {
                    let parts = e.entity.iter().map(|p| {
                        let name = p.entity_name.as_ref().map(|n| n.as_str());
                        (p.entity_type.as_str(), name)
                    });
                    let message = e.error_message.as_ref();
                    let result = check("AlterClientQuotas", e.error_code, message);
                    (entity(parts), result)
                });
                let mut answers: BTreeMap<_, _> = answers.collect();
                let done = entities.iter().map(|e| {
                    let result = answers.remove(e);
                    let result = result.unwrap_or_else(|| Err(missing("AlterClientQuotas")));
                    (e.clone(), result)
                });
                Ok(Reply {
                    done: done.collect(),
                    ..Default::default()
                })
            },
        );
        Ok(self.run(call, changes.keys().cloned()).await)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Java: AclOperationTest.testCode
    /// Java: AclOperationTest.testExhaustive
    /// Java: AclOperationTest.testIsUnknown
    #[test]
    fn operation_codes() {
        use AclOperation::*;
        let expected = [
            Unknown,
            Any,
            All,
            Read,
            Write,
            Create,
            Delete,
            Alter,
            Describe,
            ClusterAction,
            DescribeConfigs,
            AlterConfigs,
            IdempotentWrite,
            CreateTokens,
            DescribeTokens,
            TwoPhaseCommit,
        ];
        assert_eq!(AclOperation::ALL, expected);
        for (code, operation) in expected.into_iter().enumerate() {
            assert_eq!(operation.wire(), code as i8);
            let filter = AclFilter {
                operation,
                ..Default::default()
            };
            assert_eq!(filter.unknown().is_some(), code == 0);
        }
        for byte in i8::MIN..=i8::MAX {
            let value = expected.get(byte as usize).copied().unwrap_or(Unknown);
            assert_eq!(AclOperation::from_wire(byte), value);
        }
    }

    /// Java: AclPermissionTypeTest.testCode
    /// Java: AclPermissionTypeTest.testExhaustive
    /// Java: AclPermissionTypeTest.testIsUnknown
    #[test]
    fn permission_codes() {
        use AclPermission::*;
        let expected = [Unknown, Any, Deny, Allow];
        assert_eq!(AclPermission::ALL, expected);
        for (code, permission) in expected.into_iter().enumerate() {
            assert_eq!(permission.wire(), code as i8);
            let filter = AclFilter {
                permission,
                ..Default::default()
            };
            assert_eq!(filter.unknown().is_some(), code == 0);
        }
        for byte in i8::MIN..=i8::MAX {
            let value = expected.get(byte as usize).copied().unwrap_or(Unknown);
            assert_eq!(AclPermission::from_wire(byte), value);
        }
    }

    /// Java: ResourceTypeTest.testCode
    /// Java: ResourceTypeTest.testExhaustive
    /// Java: ResourceTypeTest.testIsUnknown
    #[test]
    fn resource_codes() {
        use ResourceType::*;
        let expected = [
            Unknown,
            Any,
            Topic,
            Group,
            Cluster,
            TransactionalId,
            DelegationToken,
            User,
        ];
        assert_eq!(ResourceType::ALL, expected);
        for (code, resource_type) in expected.into_iter().enumerate() {
            assert_eq!(resource_type.wire(), code as i8);
            let filter = AclFilter {
                resource_type,
                ..Default::default()
            };
            assert_eq!(filter.unknown().is_some(), code == 0);
        }
        for byte in i8::MIN..=i8::MAX {
            let value = expected.get(byte as usize).copied().unwrap_or(Unknown);
            assert_eq!(ResourceType::from_wire(byte), value);
        }
    }
}
