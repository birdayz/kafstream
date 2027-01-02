//! What a cluster knows about its users: SCRAM passwords and delegation tokens.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use bytes::Bytes;
use hmac::Hmac;
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::alter_user_scram_credentials_request::{
    ScramCredentialDeletion, ScramCredentialUpsertion,
};
use kafka_protocol::messages::create_delegation_token_request::CreatableRenewers;
use kafka_protocol::messages::describe_delegation_token_request::DescribeDelegationTokenOwner;
use kafka_protocol::messages::describe_user_scram_credentials_request::UserName;
use kafka_protocol::messages::{
    AlterUserScramCredentialsRequest, CreateDelegationTokenRequest, DescribeDelegationTokenRequest,
    DescribeUserScramCredentialsRequest, ExpireDelegationTokenRequest, RenewDelegationTokenRequest,
};
use sha2::{Sha256, Sha512};

use super::driver::{Reply, Route};
use super::run::Call;
use super::{Admin, Results, check, missing, refused, str_bytes};
use crate::Result;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ScramMechanism {
    Unknown,
    Sha256,
    Sha512,
}

impl ScramMechanism {
    fn from_wire(number: i8) -> Self {
        match number {
            1 => ScramMechanism::Sha256,
            2 => ScramMechanism::Sha512,
            _ => ScramMechanism::Unknown,
        }
    }

    /// What the broker stores instead of the password. `None` for an unknown one.
    fn salted(self, password: &[u8], salt: &[u8], iterations: u32) -> Option<Vec<u8>> {
        let mut out = match self {
            ScramMechanism::Sha256 => vec![0; 32],
            ScramMechanism::Sha512 => vec![0; 64],
            ScramMechanism::Unknown => return None,
        };
        let filled = match self {
            ScramMechanism::Sha512 => {
                pbkdf2::pbkdf2::<Hmac<Sha512>>(password, salt, iterations, &mut out)
            }
            _ => pbkdf2::pbkdf2::<Hmac<Sha256>>(password, salt, iterations, &mut out),
        };
        filled.ok().map(|()| out)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScramCredential {
    pub mechanism: ScramMechanism,
    pub iterations: i32,
}

#[derive(Clone, PartialEq, Eq)]
pub enum ScramAlteration {
    /// Sets the password of a user for one mechanism.
    Upsert {
        user: String,
        mechanism: ScramMechanism,
        iterations: i32,
        password: Vec<u8>,
        /// `None` for a random one.
        salt: Option<Vec<u8>>,
    },
    Delete {
        user: String,
        mechanism: ScramMechanism,
    },
}

/// Passwords do not get into logs.
impl std::fmt::Debug for ScramAlteration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (what, user, mechanism) = match self {
            ScramAlteration::Upsert {
                user, mechanism, ..
            } => ("Upsert", user, mechanism),
            ScramAlteration::Delete { user, mechanism } => ("Delete", user, mechanism),
        };
        write!(f, "{what}({user}, {mechanism:?})")
    }
}

impl ScramAlteration {
    pub fn upsert(
        user: impl Into<String>,
        mechanism: ScramMechanism,
        iterations: i32,
        password: impl Into<Vec<u8>>,
    ) -> Self {
        ScramAlteration::Upsert {
            user: user.into(),
            mechanism,
            iterations,
            password: password.into(),
            salt: None,
        }
    }

    pub fn delete(user: impl Into<String>, mechanism: ScramMechanism) -> Self {
        ScramAlteration::Delete {
            user: user.into(),
            mechanism,
        }
    }

    fn user(&self) -> &str {
        match self {
            ScramAlteration::Upsert { user, .. } | ScramAlteration::Delete { user, .. } => user,
        }
    }

    /// What is wrong before anything is sent, as Java finds it.
    fn invalid(&self) -> Option<(ResponseError, &'static str)> {
        let (ScramAlteration::Upsert { mechanism, .. } | ScramAlteration::Delete { mechanism, .. }) =
            self;
        if self.user().is_empty() {
            return Some((
                ResponseError::UnacceptableCredential,
                "the user name cannot be empty",
            ));
        }
        if let ScramAlteration::Upsert { password, .. } = self
            && password.is_empty()
        {
            return Some((
                ResponseError::UnacceptableCredential,
                "the password cannot be empty",
            ));
        }
        if *mechanism == ScramMechanism::Unknown {
            return Some((ResponseError::UnsupportedSaslMechanism, "unknown mechanism"));
        }
        None
    }
}

/// Who something belongs to, such as `User` and `ann`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Principal {
    pub kind: String,
    pub name: String,
}

impl Principal {
    pub fn user(name: impl Into<String>) -> Self {
        Principal {
            kind: "User".to_string(),
            name: name.into(),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CreateDelegationTokenOptions {
    /// Who else may renew it.
    pub renewers: Vec<Principal>,
    /// Instead of who asks for it. Kafka 3.3.
    pub owner: Option<Principal>,
    /// `None` for `delegation.token.max.lifetime.ms` of the broker.
    pub max_lifetime: Option<Duration>,
}

#[derive(Clone, PartialEq, Eq)]
pub struct DelegationToken {
    pub token_id: String,
    pub hmac: Bytes,
    pub owner: Principal,
    pub requester: Principal,
    pub renewers: Vec<Principal>,
    pub issued_ms: i64,
    pub expires_ms: i64,
    pub max_timestamp_ms: i64,
}

/// The HMAC is a password.
impl std::fmt::Debug for DelegationToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DelegationToken")
            .field("token_id", &self.token_id)
            .field("owner", &self.owner)
            .field("expires_ms", &self.expires_ms)
            .finish_non_exhaustive()
    }
}

fn principal(kind: &str, name: &str) -> Principal {
    Principal {
        kind: kind.to_string(),
        name: name.to_string(),
    }
}

impl Admin {
    /// The SCRAM mechanisms of these users, or of all users with `None` or an empty list.
    pub async fn describe_user_scram_credentials(
        &self,
        users: Option<Vec<String>>,
    ) -> Result<Results<String, Vec<ScramCredential>>> {
        self.one(
            Route::Any,
            0..=0,
            |_, _| {
                // Java leaves the default empty array, not null, when asking for all users.
                let names = users
                    .as_deref()
                    .unwrap_or_default()
                    .iter()
                    .map(|u| UserName::default().with_name(str_bytes(u)));
                DescribeUserScramCredentialsRequest::default().with_users(Some(names.collect()))
            },
            |response| {
                let context = "DescribeUserScramCredentials";
                let message = response.error_message.as_ref();
                if let Err(e) = check(context, response.error_code, message) {
                    return Ok(Err(e));
                }
                let users = response.results.iter().map(|r| {
                    let message = r.error_message.as_ref();
                    let credentials = check(context, r.error_code, message).map(|()| {
                        let credentials = r.credential_infos.iter().map(|c| ScramCredential {
                            mechanism: ScramMechanism::from_wire(c.mechanism),
                            iterations: c.iterations,
                        });
                        credentials.collect()
                    });
                    (r.user.to_string(), credentials)
                });
                Ok(Ok(users.collect()))
            },
        )
        .await
    }

    pub async fn alter_user_scram_credentials(
        &self,
        alterations: impl IntoIterator<Item = ScramAlteration>,
    ) -> Result<Results<String, ()>> {
        let mut results = BTreeMap::new();
        let mut users: BTreeMap<String, Vec<ScramAlteration>> = BTreeMap::new();
        for alteration in alterations {
            if let Some((error, why)) = alteration.invalid() {
                let e = refused("AlterUserScramCredentials", error, why);
                results.insert(alteration.user().to_string(), Err(e));
            }
            let user = users.entry(alteration.user().to_string()).or_default();
            user.push(alteration);
        }
        // One wrong alteration fails its user as a whole.
        users.retain(|user, _| !results.contains_key(user));
        // Once, so that each attempt sends the same.
        let mut upsertions: BTreeMap<&str, Vec<ScramCredentialUpsertion>> = BTreeMap::new();
        let mut deletions: BTreeMap<&str, Vec<ScramCredentialDeletion>> = BTreeMap::new();
        for (user, alterations) in &users {
            for alteration in alterations {
                match alteration {
                    ScramAlteration::Upsert {
                        mechanism,
                        iterations,
                        password,
                        salt,
                        ..
                    } => {
                        let network = &self.client.config().network;
                        let salt = salt.clone().unwrap_or_else(|| network.random().to_vec());
                        let rounds = (*iterations).max(1) as u32;
                        let salted = mechanism.salted(password, &salt, rounds);
                        let upsertion = ScramCredentialUpsertion::default()
                            .with_name(str_bytes(user))
                            .with_mechanism(*mechanism as i8)
                            .with_iterations(*iterations)
                            .with_salt(salt.into())
                            .with_salted_password(salted.unwrap_or_default().into());
                        upsertions.entry(user).or_default().push(upsertion);
                    }
                    ScramAlteration::Delete { mechanism, .. } => {
                        let deletion = ScramCredentialDeletion::default()
                            .with_name(str_bytes(user))
                            .with_mechanism(*mechanism as i8);
                        deletions.entry(user).or_default().push(deletion);
                    }
                }
            }
        }
        let call = Call::new(
            |_: &String| Route::Controller,
            0..=0,
            |names: &[String], _, _| {
                let upsertions = names
                    .iter()
                    .flat_map(|n| upsertions.get(n.as_str()).into_iter().flatten());
                let deletions = names
                    .iter()
                    .flat_map(|n| deletions.get(n.as_str()).into_iter().flatten());
                AlterUserScramCredentialsRequest::default()
                    .with_upsertions(upsertions.cloned().collect())
                    .with_deletions(deletions.cloned().collect())
            },
            |_, names: &[String], response| {
                let context = "AlterUserScramCredentials";
                let done = names.iter().map(|name| {
                    let own = response.results.iter().find(|r| r.user.as_str() == name);
                    let result = match own {
                        Some(r) => check(context, r.error_code, r.error_message.as_ref()),
                        None => Err(missing(context)),
                    };
                    match result {
                        Err(e) if e.code() == Some(ResponseError::NotController) => Err(e),
                        result => Ok((name.clone(), result)),
                    }
                });
                Ok(Reply {
                    done: done.collect::<Result<_>>()?,
                    ..Default::default()
                })
            },
        );
        let users: BTreeSet<String> = users.keys().cloned().collect();
        results.extend(self.run(call, users).await);
        Ok(results)
    }

    pub async fn create_delegation_token(
        &self,
        options: CreateDelegationTokenOptions,
    ) -> Result<DelegationToken> {
        let oldest = if options.owner.is_some() { 3 } else { 1 };
        self.one(
            Route::Any,
            oldest..=3,
            |version, _| {
                let renewers = options.renewers.iter().map(|p| {
                    CreatableRenewers::default()
                        .with_principal_type(str_bytes(&p.kind))
                        .with_principal_name(str_bytes(&p.name))
                });
                let lifetime = options.max_lifetime.map_or(-1, |d| d.as_millis() as i64);
                let request = CreateDelegationTokenRequest::default()
                    .with_renewers(renewers.collect())
                    .with_max_lifetime_ms(lifetime);
                match &options.owner {
                    Some(owner) if version >= 3 => request
                        .with_owner_principal_type(Some(str_bytes(&owner.kind)))
                        .with_owner_principal_name(Some(str_bytes(&owner.name))),
                    _ => request,
                }
            },
            |response| {
                if let Err(e) = check("CreateDelegationToken", response.error_code, None) {
                    return Ok(Err(e));
                }
                let owner = principal(&response.principal_type, &response.principal_name);
                // Before version 3 only the owner could have asked for it.
                let requester = match response.token_requester_principal_name.is_empty() {
                    true => owner.clone(),
                    false => principal(
                        &response.token_requester_principal_type,
                        &response.token_requester_principal_name,
                    ),
                };
                Ok(Ok(DelegationToken {
                    token_id: response.token_id.to_string(),
                    hmac: response.hmac,
                    owner,
                    requester,
                    renewers: options.renewers.clone(),
                    issued_ms: response.issue_timestamp_ms,
                    expires_ms: response.expiry_timestamp_ms,
                    max_timestamp_ms: response.max_timestamp_ms,
                }))
            },
        )
        .await
    }

    /// Returns when the token now expires, in milliseconds. `None` renews it for as long as the broker is set to.
    pub async fn renew_delegation_token(
        &self,
        hmac: &[u8],
        period: Option<Duration>,
    ) -> Result<i64> {
        let period = period.map_or(-1, |d| d.as_millis() as i64);
        self.one(
            Route::Any,
            1..=2,
            |_, _| {
                RenewDelegationTokenRequest::default()
                    .with_hmac(Bytes::copy_from_slice(hmac))
                    .with_renew_period_ms(period)
            },
            |response| {
                let result = check("RenewDelegationToken", response.error_code, None);
                Ok(result.map(|()| response.expiry_timestamp_ms))
            },
        )
        .await
    }

    /// The token expires after `period`, or now with `None`. Returns when, in milliseconds.
    pub async fn expire_delegation_token(
        &self,
        hmac: &[u8],
        period: Option<Duration>,
    ) -> Result<i64> {
        let period = period.map_or(-1, |d| d.as_millis() as i64);
        self.one(
            Route::Any,
            1..=2,
            |_, _| {
                ExpireDelegationTokenRequest::default()
                    .with_hmac(Bytes::copy_from_slice(hmac))
                    .with_expiry_time_period_ms(period)
            },
            |response| {
                let result = check("ExpireDelegationToken", response.error_code, None);
                Ok(result.map(|()| response.expiry_timestamp_ms))
            },
        )
        .await
    }

    /// The tokens of these owners, or all that may be seen with `None`.
    pub async fn describe_delegation_tokens(
        &self,
        owners: Option<Vec<Principal>>,
    ) -> Result<Vec<DelegationToken>> {
        self.one(
            Route::Any,
            1..=3,
            |_, _| {
                let owners = owners.as_ref().map(|owners| {
                    let owners = owners.iter().map(|o| {
                        DescribeDelegationTokenOwner::default()
                            .with_principal_type(str_bytes(&o.kind))
                            .with_principal_name(str_bytes(&o.name))
                    });
                    owners.collect()
                });
                DescribeDelegationTokenRequest::default().with_owners(owners)
            },
            |response| {
                if let Err(e) = check("DescribeDelegationToken", response.error_code, None) {
                    return Ok(Err(e));
                }
                let tokens = response.tokens.into_iter().map(|t| {
                    let owner = principal(&t.principal_type, &t.principal_name);
                    let requester = match t.token_requester_principal_name.is_empty() {
                        true => owner.clone(),
                        false => principal(
                            &t.token_requester_principal_type,
                            &t.token_requester_principal_name,
                        ),
                    };
                    let renewers = t.renewers.iter();
                    let renewers =
                        renewers.map(|r| principal(&r.principal_type, &r.principal_name));
                    DelegationToken {
                        token_id: t.token_id.to_string(),
                        hmac: t.hmac,
                        owner,
                        requester,
                        renewers: renewers.collect(),
                        issued_ms: t.issue_timestamp,
                        expires_ms: t.expiry_timestamp,
                        max_timestamp_ms: t.max_timestamp,
                    }
                });
                Ok(Ok(tokens.collect()))
            },
        )
        .await
    }
}
