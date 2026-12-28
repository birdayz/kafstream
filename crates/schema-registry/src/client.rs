//! The registry over HTTP.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use tokio::time::Instant;

use crate::proto::{ProtoError, ProtoSchemas, Shape, path_in};
use crate::{SchemaId, wire};

const TIMEOUT: Duration = Duration::from_secs(10);
/// So long do we try again, for example while the registry restarts.
const GIVE_UP: Duration = Duration::from_secs(30);
/// Versions of a subject that are compared with ours.
const LOOK_BACK: usize = 50;
const CONTENT_TYPE: &str = "application/vnd.schemaregistry.v1+json";

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("the schema registry cannot be reached: {0}")]
    Unreachable(String),
    #[error("the schema registry refuses the login ({0}): {1}")]
    Login(u16, String),
    #[error(
        "the new schema of {subject} does not fit to the ones before. Either change the type, or the compatibility level of the subject: {message}"
    )]
    Incompatible { subject: String, message: String },
    #[error(
        "{subject} does not have this schema, and the application may not register it (`lookup_only`). Register it first, for example with `Topology::register_schemas`:\n{schema}"
    )]
    NotRegistered { subject: String, schema: String },
    #[error(
        "the schema registry has no GUID for {0}, because it is too old for schema IDs in headers. Use `SchemaId::Prefix`"
    )]
    NoGuid(String),
    #[error("the schema registry says {status} to {what}: {message}")]
    Refused {
        status: u16,
        what: String,
        message: String,
    },
    #[error("this is not the answer of a schema registry to {what}: {message}")]
    Strange { what: String, message: String },
    #[error("{0}")]
    Config(String),
    #[error(transparent)]
    Proto(#[from] ProtoError),
}

pub struct Request {
    pub method: &'static str,
    pub url: String,
    pub authorization: Option<String>,
    pub body: Option<String>,
}

#[derive(Debug, Clone)]
pub struct Answer {
    pub status: u16,
    pub body: String,
}

/// How requests get to the registry, so that a test can replace it.
pub trait Transport: Send + Sync {
    /// An error means that there was no answer.
    fn send(&self, request: Request) -> BoxFuture<'_, Result<Answer, String>>;
}

/// The network of the operating system.
pub struct Http(reqwest::Client);

impl Http {
    /// `certificate` is a PEM file with those that sign the certificate of the registry, if they are not known anyway.
    pub fn new(certificate: Option<&[u8]>) -> Result<Self> {
        let error = |e: reqwest::Error| Error::Config(format!("schema registry: {}", chain(&e)));
        // It would get our password.
        let none = reqwest::redirect::Policy::none();
        let mut client = reqwest::Client::builder().timeout(TIMEOUT).redirect(none);
        if let Some(pem) = certificate {
            for c in reqwest::Certificate::from_pem_bundle(pem).map_err(error)? {
                client = client.add_root_certificate(c);
            }
        }
        Ok(Http(client.build().map_err(error)?))
    }
}

/// With the reasons, which `reqwest` keeps for itself.
fn chain(e: &dyn std::error::Error) -> String {
    match e.source() {
        Some(source) => format!("{e}: {}", chain(source)),
        None => e.to_string(),
    }
}

impl Transport for Http {
    fn send(&self, r: Request) -> BoxFuture<'_, Result<Answer, String>> {
        Box::pin(async move {
            let method = r.method.parse().expect("one of ours");
            let mut request = self.0.request(method, r.url);
            request = request.header("Accept", format!("{CONTENT_TYPE}, application/json"));
            if let Some(a) = r.authorization {
                request = request.header("Authorization", a);
            }
            if let Some(body) = r.body {
                request = request.header("Content-Type", CONTENT_TYPE).body(body);
            }
            let send = async {
                let response = request.send().await?;
                let status = response.status().as_u16();
                Ok(Answer {
                    status,
                    body: response.text().await?,
                })
            };
            send.await
                .map_err(|e: reqwest::Error| chain(&e.without_url()))
        })
    }
}

/// Where the schemas of topics are registered, and how records say which one they have.
#[derive(Clone)]
pub struct SchemaRegistry {
    urls: Vec<String>,
    context: Option<String>,
    authorization: Option<String>,
    certificate: Option<Arc<[u8]>>,
    lookup_only: bool,
    schema_id: SchemaId,
    transport: Option<Arc<dyn Transport>>,
}

impl fmt::Debug for SchemaRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SchemaRegistry")
            .field("urls", &self.urls)
            .field("context", &self.context)
            .field("login", &self.authorization.is_some())
            .field("lookup_only", &self.lookup_only)
            .field("schema_id", &self.schema_id)
            .finish_non_exhaustive()
    }
}

impl SchemaRegistry {
    /// `url` is like `http://localhost:8081`. With several, separated by commas, the others are used if one is away.
    pub fn new(url: impl AsRef<str>) -> Self {
        let mut registry = SchemaRegistry {
            urls: Vec::new(),
            context: None,
            authorization: None,
            certificate: None,
            lookup_only: false,
            schema_id: SchemaId::Header,
            transport: None,
        };
        for url in url
            .as_ref()
            .split(',')
            .map(str::trim)
            .filter(|u| !u.is_empty())
        {
            // A password in there must not get into a log.
            let (scheme, rest) = url.split_once("://").unwrap_or(("http", url));
            let end = rest.find('/').unwrap_or(rest.len());
            let host = match rest[..end].rfind('@') {
                Some(at) => {
                    let (user, password) = rest[..at].split_once(':').unwrap_or((&rest[..at], ""));
                    registry = registry.login(decode(user), decode(password));
                    &rest[at + 1..]
                }
                None => rest,
            };
            registry
                .urls
                .push(format!("{scheme}://{}", host.trim_end_matches('/')));
        }
        registry
    }

    /// From the environment: `SCHEMA_REGISTRY_URL`, and if they are set, `SCHEMA_REGISTRY_USERNAME` and
    /// `SCHEMA_REGISTRY_PASSWORD` or `SCHEMA_REGISTRY_TOKEN`, `SCHEMA_REGISTRY_CONTEXT`, and `SCHEMA_REGISTRY_CA` with the
    /// path of a PEM file. `None` without a URL.
    pub fn from_env() -> Result<Option<Self>> {
        Self::from_vars(|name| std::env::var(format!("SCHEMA_REGISTRY_{name}")).ok())
    }

    fn from_vars(var: impl Fn(&str) -> Option<String>) -> Result<Option<Self>> {
        let var = |name: &str| var(name).filter(|v| !v.is_empty());
        let Some(url) = var("URL") else {
            return Ok(None);
        };
        let mut registry = SchemaRegistry::new(url);
        match (var("USERNAME"), var("PASSWORD"), var("TOKEN")) {
            (None, None, None) => {}
            (Some(user), password, None) => {
                registry = registry.login(user, password.unwrap_or_default());
            }
            (None, None, Some(token)) => registry = registry.token(token),
            _ => {
                let what = "set either SCHEMA_REGISTRY_USERNAME and _PASSWORD, or _TOKEN";
                return Err(Error::Config(what.into()));
            }
        }
        if let Some(context) = var("CONTEXT") {
            registry = registry.context(context);
        }
        if let Some(path) = var("CA") {
            let pem = std::fs::read(&path)
                .map_err(|e| Error::Config(format!("SCHEMA_REGISTRY_CA {path}: {e}")))?;
            registry = registry.certificate(pem);
        }
        Ok(Some(registry))
    }

    /// Keeps all subjects in this context, such as `staging`. Several environments can share a registry like that.
    pub fn context(mut self, name: impl AsRef<str>) -> Self {
        let name = name.as_ref();
        // It is also written as ".staging", or as in a subject, ":.staging:".
        let name = name.trim_matches(':').trim_start_matches('.');
        self.context = (!name.is_empty()).then(|| name.to_string());
        self
    }

    pub fn login(mut self, user: impl AsRef<str>, password: impl AsRef<str>) -> Self {
        let both = format!("{}:{}", user.as_ref(), password.as_ref());
        self.authorization = Some(format!("Basic {}", BASE64_STANDARD.encode(both)));
        self
    }

    pub fn token(mut self, token: impl AsRef<str>) -> Self {
        self.authorization = Some(format!("Bearer {}", token.as_ref()));
        self
    }

    /// PEM with the certificates of those who sign that of the registry.
    pub fn certificate(mut self, pem: impl Into<Vec<u8>>) -> Self {
        self.certificate = Some(pem.into().into());
        self
    }

    /// Never registers anything. A schema that is not there ends the application when it starts. For systems where
    /// schemas are registered by CI.
    pub fn lookup_only(mut self) -> Self {
        self.lookup_only = true;
        self
    }

    /// Where records have the ID, if their topic does not say something else.
    pub fn schema_id(mut self, place: SchemaId) -> Self {
        self.schema_id = place;
        self
    }

    /// For tests.
    pub fn transport(mut self, transport: Arc<dyn Transport>) -> Self {
        self.transport = Some(transport);
        self
    }

    pub fn default_schema_id(&self) -> SchemaId {
        self.schema_id
    }

    /// Registers whatever is missing, also after `lookup_only`.
    pub fn registering(mut self) -> Self {
        self.lookup_only = false;
        self
    }

    fn qualified(&self, subject: &str) -> String {
        match &self.context {
            Some(context) => format!(":.{context}:{subject}"),
            // Otherwise, it would be one in a context.
            None if subject.starts_with(':') => format!(":.:{subject}"),
            None => subject.to_string(),
        }
    }
}

fn decode(text: &str) -> String {
    let mut out = Vec::new();
    let mut rest = text.as_bytes();
    while let Some((first, tail)) = rest.split_first() {
        let hex = tail.get(..2).filter(|_| *first == b'%');
        let byte = hex.and_then(|h| u8::from_str_radix(str::from_utf8(h).ok()?, 16).ok());
        out.push(byte.unwrap_or(*first));
        rest = if byte.is_some() { &tail[2..] } else { tail };
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// A subject can have slashes and colons.
fn encode(subject: &str) -> String {
    let one = |b: u8| match b {
        b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
            (b as char).to_string()
        }
        b => format!("%{b:02X}"),
    };
    subject.bytes().map(one).collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum SchemaType {
    Protobuf,
    Json,
    Avro,
}

/// Another schema that this one imports.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reference {
    pub name: String,
    pub subject: String,
    pub version: i32,
}

/// The schema of the values of a topic.
#[derive(Clone, Copy)]
pub enum Schema<'a> {
    /// An Avro schema as JSON, and whether another one is the same for whoever writes with it.
    Avro(&'a str, &'a (dyn Fn(&str) -> bool + Send + Sync)),
    /// A JSON schema.
    Json(&'a str),
    /// A message, by its full name.
    Protobuf(&'a ProtoSchemas, &'a str),
}

/// A schema from the registry, for reading.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stored {
    /// `AVRO`, `JSON` or `PROTOBUF`.
    pub kind: String,
    pub schema: String,
    /// The schemas that it needs, each after those that it needs itself.
    pub references: Vec<String>,
}

/// What the registry knows about a schema.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Registered {
    pub subject: String,
    pub version: i32,
    pub id: i32,
    pub guid: Option<wire::Guid>,
    /// Where the message is in its file.
    pub message: Vec<i32>,
}

impl Registered {
    /// What records have to have in this place.
    pub fn mark(&self, place: SchemaId) -> Result<Vec<u8>> {
        match place {
            SchemaId::Header => {
                let guid = self
                    .guid
                    .ok_or_else(|| Error::NoGuid(self.subject.clone()))?;
                Ok(wire::header(guid, &self.message))
            }
            SchemaId::Prefix => Ok(wire::prefix(self.id, &self.message)),
            SchemaId::None => Ok(Vec::new()),
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Body<'a> {
    schema_type: SchemaType,
    schema: &'a str,
    #[serde(skip_serializing_if = "<[_]>::is_empty")]
    references: &'a [Reference],
}

/// An answer with a schema. What is missing depends on the request and the version of the registry.
#[derive(Deserialize)]
struct Found {
    subject: Option<String>,
    version: Option<i32>,
    id: Option<i32>,
    guid: Option<String>,
    schema: Option<String>,
    /// Without one it is Avro, which was there first.
    #[serde(rename = "schemaType")]
    kind: Option<String>,
    references: Option<Vec<Reference>>,
}

#[derive(Deserialize, Default)]
struct Failure {
    #[serde(default)]
    error_code: i64,
    #[serde(default)]
    message: String,
}

const NO_SUBJECT: i64 = 40401;
const NO_VERSION: i64 = 40402;
const NO_SCHEMA: i64 = 40403;

struct Caller<'a> {
    registry: &'a SchemaRegistry,
    transport: Arc<dyn Transport>,
}

impl SchemaRegistry {
    fn caller(&self) -> Result<Caller<'_>> {
        let transport = match &self.transport {
            Some(t) => t.clone(),
            None => Arc::new(Http::new(self.certificate.as_deref())?),
        };
        Ok(Caller {
            registry: self,
            transport,
        })
    }

    /// The schema of a record in this topic, or `None` if the registry does not have it.
    pub async fn find(&self, topic: &str, id: wire::Id) -> Result<Option<Stored>> {
        let caller = self.caller()?;
        let subject = self.qualified(&format!("{topic}-value"));
        let path = match id {
            wire::Id::Guid(_) => format!("/schemas/guids/{id}"),
            // The subject says in which context this number is.
            wire::Id::Number(id) => format!("/schemas/ids/{id}?subject={}", encode(&subject)),
        };
        let mut answer = caller.call("GET", &path, None).await?;
        if let (404, wire::Id::Number(id), Some(_)) = (answer.status, id, &self.context) {
            // The producer may not use contexts.
            answer = caller
                .call("GET", &format!("/schemas/ids/{id}"), None)
                .await?;
        }
        if answer.status == 404 {
            return Ok(None);
        }
        let found: Found = read(&path, &answer)?;
        let mut references = Vec::new();
        if !(caller.references(&found, &mut Vec::new(), &mut references)).await? {
            // The node that we have asked has only a part of it.
            return Ok(None);
        }
        let schema = found.schema.ok_or_else(|| Error::Strange {
            what: path,
            message: "there is no schema".into(),
        })?;
        Ok(Some(Stored {
            kind: found.kind.unwrap_or_else(|| "AVRO".into()),
            schema,
            references,
        }))
    }

    /// Makes sure that the values of a topic have this schema in the registry. This can be done as often as one wants,
    /// and by several at the same time.
    pub async fn register(&self, topic: &str, schema: Schema<'_>) -> Result<Registered> {
        let caller = self.caller()?;
        let subject = self.qualified(&format!("{topic}-value"));
        match schema {
            Schema::Avro(text, same) => {
                let same = |stored: &str| same(stored).then(Vec::new);
                caller
                    .ensure(&subject, SchemaType::Avro, text, &[], &[], &same)
                    .await
            }
            Schema::Json(text) => {
                let ours: Option<serde_json::Value> = serde_json::from_str(text).ok();
                let same = |stored: &str| {
                    (serde_json::from_str(stored).ok() == ours && ours.is_some()).then(Vec::new)
                };
                caller
                    .ensure(&subject, SchemaType::Json, text, &[], &[], &same)
                    .await
            }
            Schema::Protobuf(schemas, message) => {
                let found = schemas.find(message)?;
                let mut references: Vec<Reference> = Vec::new();
                let files = schemas.with_imports(&found.file)?;
                let (file, imports) = files.split_last().expect("at least the file itself");
                for import in imports {
                    // Each import is a subject of its own with its name, as with the client for Java.
                    let subject = self.qualified(&import.name);
                    let own = pick(&references, &import.imports);
                    let same = |stored: &str| {
                        let (shape, _) = Shape::stored(stored)?;
                        import.shape.fits(&shape).then(Vec::new)
                    };
                    let r = caller
                        .ensure(
                            &subject,
                            SchemaType::Protobuf,
                            &import.text,
                            &own,
                            &[],
                            &same,
                        )
                        .await?;
                    references.push(Reference {
                        name: import.name.clone(),
                        subject: r.subject,
                        version: r.version,
                    });
                }
                let own = pick(&references, &file.imports);
                let same = |stored: &str| {
                    let (shape, theirs) = Shape::stored(stored)?;
                    path_in(&theirs, message).filter(|_| file.shape.fits(&shape))
                };
                caller
                    .ensure(
                        &subject,
                        SchemaType::Protobuf,
                        &file.text,
                        &own,
                        &found.path,
                        &same,
                    )
                    .await
            }
        }
    }
}

fn pick(all: &[Reference], names: &[String]) -> Vec<Reference> {
    all.iter()
        .filter(|r| names.contains(&r.name))
        .cloned()
        .collect()
}

type Same<'a> = &'a (dyn Fn(&str) -> Option<Vec<i32>> + Send + Sync);

impl Caller<'_> {
    /// Adds the schemas that one needs, and those that they need. Returns whether they are there.
    async fn references(
        &self,
        of: &Found,
        seen: &mut Vec<(String, i32)>,
        out: &mut Vec<String>,
    ) -> Result<bool> {
        for r in of.references.iter().flatten() {
            let subject = match r.subject.starts_with(':') {
                true => r.subject.clone(),
                false => self.registry.qualified(&r.subject),
            };
            let this = (subject, r.version);
            // Also if they go around in a circle.
            if seen.contains(&this) {
                continue;
            }
            let path = format!("/subjects/{}/versions/{}", encode(&this.0), this.1);
            seen.push(this);
            let answer = self.call("GET", &path, None).await?;
            if answer.status == 404 {
                return Ok(false);
            }
            let found: Found = read(&path, &answer)?;
            if !Box::pin(self.references(&found, seen, out)).await? {
                return Ok(false);
            }
            out.extend(found.schema);
        }
        Ok(true)
    }

    /// Finds a schema, or registers it. `same` looks at one that is stored already, and says where the message is in it.
    async fn ensure(
        &self,
        subject: &str,
        kind: SchemaType,
        schema: &str,
        references: &[Reference],
        message: &[i32],
        same: Same<'_>,
    ) -> Result<Registered> {
        let body = Body {
            schema_type: kind,
            schema,
            references,
        };
        let body = serde_json::to_string(&body).expect("only strings and numbers");
        // First without writing. So it also works if the registry or our login is read-only.
        if let Some(found) = self.lookup(subject, &body).await? {
            return self.registered(subject, found, message.to_vec());
        }
        // Somebody else may have registered the same in other words, such as the file with its comments.
        if let Some(found) = self.look_back(subject, kind, same).await? {
            return Ok(found);
        }
        if self.registry.lookup_only {
            return Err(Error::NotRegistered {
                subject: subject.into(),
                schema: schema.into(),
            });
        }
        let path = format!("/subjects/{}/versions", encode(subject));
        let answer = self.call("POST", &path, Some(&body)).await?;
        if answer.status == 409 {
            let message = failure(&answer).message;
            return Err(Error::Incompatible {
                subject: subject.into(),
                message,
            });
        }
        let new: Found = read(&path, &answer)?;
        tracing::info!("{subject}: registered a new schema");
        // Older registries only answer with the ID.
        let new = match new.version.is_some() && new.guid.is_some() {
            true => new,
            false => self.lookup(subject, &body).await?.unwrap_or(new),
        };
        self.registered(subject, new, message.to_vec())
    }

    async fn lookup(&self, subject: &str, body: &str) -> Result<Option<Found>> {
        let path = format!("/subjects/{}", encode(subject));
        let answer = self.call("POST", &path, Some(body)).await?;
        match (answer.status, failure(&answer).error_code) {
            (404, NO_SUBJECT | NO_SCHEMA) => Ok(None),
            _ => read(&path, &answer).map(Some),
        }
    }

    async fn look_back(
        &self,
        subject: &str,
        kind: SchemaType,
        same: Same<'_>,
    ) -> Result<Option<Registered>> {
        let path = format!("/subjects/{}/versions", encode(subject));
        let answer = self.call("GET", &path, None).await?;
        if answer.status == 404 && failure(&answer).error_code == NO_SUBJECT {
            return Ok(None);
        }
        let versions: Vec<i32> = read(&path, &answer)?;
        for version in versions.iter().rev().take(LOOK_BACK) {
            let format = if kind == SchemaType::Protobuf {
                "?format=serialized"
            } else {
                ""
            };
            let path = format!("{path}/{version}{format}");
            let answer = self.call("GET", &path, None).await?;
            if answer.status == 404
                && [NO_SUBJECT, NO_VERSION].contains(&failure(&answer).error_code)
            {
                // Somebody has just deleted it.
                continue;
            }
            let found: Found = read(&path, &answer)?;
            if let Some(message) = found.schema.as_deref().and_then(same) {
                let found = Found {
                    version: found.version.or(Some(*version)),
                    ..found
                };
                return self.registered(subject, found, message).map(Some);
            }
        }
        Ok(None)
    }

    fn registered(&self, subject: &str, found: Found, message: Vec<i32>) -> Result<Registered> {
        let strange = |message: String| Error::Strange {
            what: subject.into(),
            message,
        };
        if let Some(other) = found.subject.as_deref().filter(|s| *s != subject) {
            // The context is not always there.
            let plain = subject.rsplit(':').next();
            if self.registry.context.is_none() || plain != other.rsplit(':').next() {
                return Err(strange(format!("it is about {other}")));
            }
        }
        let positive = |n: Option<i32>, what: &str| {
            n.filter(|n| *n > 0)
                .ok_or_else(|| strange(format!("there is no {what}")))
        };
        let guid = match found.guid.as_deref() {
            Some(g) => {
                Some(wire::parse_guid(g).ok_or_else(|| strange(format!("{g} is not a GUID")))?)
            }
            None => None,
        };
        Ok(Registered {
            subject: subject.to_string(),
            version: positive(found.version, "version")?,
            id: positive(found.id, "ID")?,
            guid,
            message,
        })
    }

    /// Tries again if there is no answer, or if it says that it is worth it. All requests can be sent twice.
    async fn call(&self, method: &'static str, path: &str, body: Option<&str>) -> Result<Answer> {
        if self.registry.urls.is_empty() {
            return Err(Error::Config("the schema registry has no URL".into()));
        }
        let give_up = Instant::now() + GIVE_UP;
        let mut backoff = Duration::from_millis(100);
        let mut urls = self.registry.urls.iter().cycle();
        for attempt in 1.. {
            let request = Request {
                method,
                url: format!("{}{path}", urls.next().expect("there is one")),
                authorization: self.registry.authorization.clone(),
                body: body.map(str::to_string),
            };
            let result = self.transport.send(request).await;
            let last = Instant::now() + backoff >= give_up;
            let why = match result {
                Ok(a) if a.status == 401 || a.status == 403 => {
                    return Err(Error::Login(a.status, message(&a)));
                }
                Ok(a) if a.status != 429 && a.status < 500 => return Ok(a),
                Ok(a) if last => return refused(&format!("{method} {path}"), &a),
                Err(e) if last => return Err(Error::Unreachable(e)),
                Ok(a) => format!("{} {}", a.status, message(&a)),
                Err(e) => e,
            };
            tracing::warn!("the schema registry does not work, trying again: {why}");
            // The next one may be fine.
            if attempt % self.registry.urls.len() == 0 {
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(3));
            }
        }
        unreachable!("it ends at some time")
    }
}

fn failure(answer: &Answer) -> Failure {
    match answer.status {
        200..300 => Failure::default(),
        _ => serde_json::from_str(&answer.body).unwrap_or_default(),
    }
}

fn message(answer: &Answer) -> String {
    let failure = failure(answer);
    match failure.message.is_empty() {
        false => failure.message,
        true => short(&answer.body),
    }
}

fn short(text: &str) -> String {
    text.chars().take(300).collect()
}

fn refused<T>(what: &str, answer: &Answer) -> Result<T> {
    Err(Error::Refused {
        status: answer.status,
        what: what.into(),
        message: message(answer),
    })
}

fn read<T: serde::de::DeserializeOwned>(what: &str, answer: &Answer) -> Result<T> {
    if !(200..300).contains(&answer.status) {
        return refused(what, answer);
    }
    serde_json::from_str(&answer.body).map_err(|e| Error::Strange {
        what: what.into(),
        message: format!("{e}: {}", short(&answer.body)),
    })
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Mutex;

    use serde_json::{Value, json};

    use super::*;

    /// A registry in memory, with everything that can go wrong.
    #[derive(Default)]
    struct Fake(Mutex<State>);

    #[derive(Default)]
    struct State {
        /// Versions of each subject, with ID and body.
        subjects: BTreeMap<String, Vec<(i32, Value)>>,
        /// As before version 8 of Confluent.
        old: bool,
        read_only: bool,
        incompatible: bool,
        /// Answers to give before the real one.
        first: Vec<Result<Answer, String>>,
        calls: Vec<String>,
        authorization: Option<String>,
    }

    fn answer(status: u16, body: Value) -> Result<Answer, String> {
        Ok(Answer {
            status,
            body: body.to_string(),
        })
    }

    fn no(status: u16, code: i64) -> Result<Answer, String> {
        answer(
            status,
            json!({"error_code": code, "message": format!("code {code}")}),
        )
    }

    impl State {
        fn found(&self, subject: &str, i: usize) -> Value {
            let (id, body) = &self.subjects[subject][i];
            let mut v = json!({"subject": subject, "version": i + 1, "id": id, "schema": body["schema"], "references": body["references"]});
            if !self.old {
                v["guid"] = json!(format!("{id:032x}"));
            }
            v
        }

        fn handle(&mut self, r: Request) -> Result<Answer, String> {
            let path = r.url.splitn(4, '/').nth(3).unwrap();
            self.calls.push(format!("{} /{path}", r.method));
            self.authorization = r.authorization;
            if !self.first.is_empty() {
                return self.first.remove(0);
            }
            let parts: Vec<_> = path.split(['/', '?']).collect();
            let subject = decode(parts[1]);
            let body: Option<Value> = r.body.map(|b| serde_json::from_str(&b).unwrap());
            let versions = self.subjects.get(&subject).cloned().unwrap_or_default();
            if parts[0] == "schemas" {
                let id = match parts[1] {
                    "guids" => i32::from_str_radix(&parts[2].replace('-', ""), 16).unwrap(),
                    _ => parts[2].parse().unwrap(),
                };
                // Contexts have the same numbers.
                let context = path.contains("staging");
                let all = self
                    .subjects
                    .iter()
                    .filter(|s| parts[1] == "guids" || s.0.contains("staging") == context);
                let found = all.flat_map(|s| s.1).find(|v| v.0 == id);
                return match found {
                    Some((_, body)) => answer(200, body.clone()),
                    None => no(404, NO_SCHEMA),
                };
            }
            let same = |b: &Value| versions.iter().position(|v| v.1 == *b);
            match (r.method, parts.get(2), parts.get(3)) {
                ("POST", None, _) if versions.is_empty() => no(404, NO_SUBJECT),
                ("POST", None, _) => match same(&body.unwrap()) {
                    Some(i) => answer(200, self.found(&subject, i)),
                    None => no(404, NO_SCHEMA),
                },
                ("GET", Some(_), None) if versions.is_empty() => no(404, NO_SUBJECT),
                ("GET", Some(_), None) => {
                    answer(200, json!((1..=versions.len()).collect::<Vec<_>>()))
                }
                ("GET", Some(_), Some(v)) => {
                    answer(200, self.found(&subject, v.parse::<usize>().unwrap() - 1))
                }
                ("POST", Some(_), _) if self.read_only => no(422, 42205),
                ("POST", Some(_), _) if self.incompatible => no(409, 409),
                ("POST", Some(_), _) => {
                    let body = body.unwrap();
                    let i = same(&body).unwrap_or(versions.len());
                    if i == versions.len() {
                        let id = 1 + self.subjects.values().map(Vec::len).sum::<usize>() as i32;
                        self.subjects
                            .entry(subject.clone())
                            .or_default()
                            .push((id, body));
                    }
                    let mut v = self.found(&subject, i);
                    if self.old {
                        v = json!({"id": v["id"]});
                    }
                    answer(200, v)
                }
                _ => panic!("what is {} {path}?", r.method),
            }
        }
    }

    impl Transport for Fake {
        fn send(&self, r: Request) -> BoxFuture<'_, Result<Answer, String>> {
            let answer = self.0.lock().unwrap().handle(r);
            Box::pin(async move { answer })
        }
    }

    fn fake(change: impl FnOnce(&mut State)) -> (Arc<Fake>, SchemaRegistry) {
        let fake = Arc::new(Fake::default());
        change(&mut fake.0.lock().unwrap());
        (
            fake.clone(),
            SchemaRegistry::new("http://registry").transport(fake),
        )
    }

    fn protos() -> ProtoSchemas {
        let dir = std::env::temp_dir().join(format!("schema-registry-{}", std::process::id()));
        std::fs::create_dir_all(dir.join("common")).unwrap();
        let shop = r#"syntax = "proto3"; package shop; import "common/money.proto"; message First {} message Order { string id = 1; common.Money total = 2; }"#;
        std::fs::write(dir.join("shop.proto"), shop).unwrap();
        let money = r#"syntax = "proto3"; package common; message Money { int64 cents = 1; }"#;
        std::fs::write(dir.join("common/money.proto"), money).unwrap();
        let files = protox::compile(["shop.proto"], [&dir]).unwrap();
        ProtoSchemas::new(&prost::Message::encode_to_vec(&files)).unwrap()
    }

    #[tokio::test]
    async fn a_schema_is_registered_once() {
        let (fake, registry) = fake(|_| {});
        let first = registry
            .register("clicks", Schema::Json(r#"{"type": "object"}"#))
            .await
            .unwrap();
        assert_eq!(
            (&first.subject[..], first.version, first.id),
            ("clicks-value", 1, 1)
        );
        assert_eq!(
            first.mark(SchemaId::Header).unwrap(),
            [&[1u8][..], &[0; 15], &[1]].concat()
        );
        assert_eq!(first.mark(SchemaId::Prefix).unwrap(), [0, 0, 0, 0, 1]);
        fake.0.lock().unwrap().calls.clear();
        // Another instance, or the same one after a restart. Also if somebody has formatted it in another way.
        for text in [r#"{"type": "object"}"#, r#"{ "type":"object" }"#] {
            assert_eq!(
                registry
                    .register("clicks", Schema::Json(text))
                    .await
                    .unwrap(),
                first
            );
        }
        let calls = &fake.0.lock().unwrap().calls;
        assert!(
            calls
                .iter()
                .all(|c| c != "POST /subjects/clicks-value/versions"),
            "{calls:?}"
        );
        // An older instance while the new one is there already.
    }

    #[tokio::test]
    async fn an_older_application_finds_its_own_version() {
        let (_, registry) = fake(|_| {});
        let (old, new) = (
            Schema::Json(r#"{"title": "old"}"#),
            Schema::Json(r#"{"title": "new"}"#),
        );
        assert_eq!(registry.register("t", old).await.unwrap().version, 1);
        assert_eq!(registry.register("t", new).await.unwrap().version, 2);
        assert_eq!(registry.register("t", old).await.unwrap().version, 1);
        assert_eq!(registry.register("t", new).await.unwrap().version, 2);
    }

    #[tokio::test]
    async fn imports_are_schemas_of_their_own() {
        let (fake, registry) = fake(|_| {});
        let registry = registry.context("staging");
        let protos = protos();
        let order = registry
            .register("orders", Schema::Protobuf(&protos, "shop.Order"))
            .await
            .unwrap();
        assert_eq!(order.message, [1]);
        assert_eq!(order.mark(SchemaId::Prefix).unwrap(), [0, 0, 0, 0, 2, 2, 2]);
        let state = fake.0.lock().unwrap();
        let subjects: Vec<_> = state.subjects.keys().collect();
        assert_eq!(
            subjects,
            [":.staging:common/money.proto", ":.staging:orders-value"]
        );
        let references = json!([{"name": "common/money.proto", "subject": ":.staging:common/money.proto", "version": 1}]);
        assert_eq!(
            state.subjects[":.staging:orders-value"][0].1["references"],
            references
        );
        assert!(
            state
                .calls
                .contains(&"POST /subjects/%3A.staging%3Acommon%2Fmoney.proto".into()),
            "{:?}",
            state.calls
        );
    }

    #[tokio::test]
    async fn an_application_that_may_only_look_never_writes() {
        let (fake, registry) = fake(|_| {});
        let looks = registry.clone().lookup_only();
        let schema = Schema::Json("{}");
        let error = looks.register("t", schema).await.unwrap_err();
        assert!(
            matches!(&error, Error::NotRegistered { subject, .. } if subject == "t-value"),
            "{error}"
        );
        assert!(fake.0.lock().unwrap().subjects.is_empty());
        looks
            .clone()
            .registering()
            .register("t", schema)
            .await
            .unwrap();
        fake.0.lock().unwrap().read_only = true;
        // It is there, so it does not matter that nobody can write.
        for registry in [looks, registry] {
            assert_eq!(registry.register("t", schema).await.unwrap().version, 1);
        }
    }

    #[tokio::test]
    async fn an_old_registry_only_knows_numbers() {
        let (_, registry) = fake(|s| s.old = true);
        let r = registry.register("t", Schema::Json("{}")).await.unwrap();
        assert_eq!((r.version, r.id, r.guid), (1, 1, None));
        assert_eq!(r.mark(SchemaId::Prefix).unwrap(), [0, 0, 0, 0, 1]);
        let error = r.mark(SchemaId::Header).unwrap_err().to_string();
        assert!(error.contains("SchemaId::Prefix"), "{error}");
    }

    #[tokio::test]
    async fn problems_say_what_to_do() {
        let (_, registry) = fake(|s| s.incompatible = true);
        let error = registry
            .register("t", Schema::Json("{}"))
            .await
            .unwrap_err();
        assert!(matches!(error, Error::Incompatible { .. }), "{error}");
        let page = Ok(Answer {
            status: 404,
            body: "<html>not here".into(),
        });
        let (fake_page, registry) = fake(|s| s.first.push(page));
        let error = registry
            .register("t", Schema::Json("{}"))
            .await
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("404") && error.contains("not here"),
            "{error}"
        );
        assert_eq!(fake_page.0.lock().unwrap().calls.len(), 1);
        let (_, registry) = fake(|s| {
            s.first.push(Ok(Answer {
                status: 200,
                body: "hello".into(),
            }))
        });
        assert!(matches!(
            registry.register("t", Schema::Json("{}")).await,
            Err(Error::Strange { .. })
        ));
        let (_, registry) = fake(|s| s.first.push(no(401, 40101)));
        assert!(matches!(
            registry.register("t", Schema::Json("{}")).await,
            Err(Error::Login(401, _))
        ));
        let (_, registry) = fake(|s| {
            s.first.push(answer(
                200,
                json!({"subject": "other", "version": 1, "id": 1}),
            ))
        });
        assert!(matches!(
            registry.register("t", Schema::Json("{}")).await,
            Err(Error::Strange { .. })
        ));
        assert!(matches!(
            SchemaRegistry::new("")
                .register("t", Schema::Json("{}"))
                .await,
            Err(Error::Config(_))
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn a_registry_that_restarts_is_asked_again() {
        let (_, registry) = fake(|s| {
            s.first = vec![
                Err("refused".into()),
                no(503, 50301),
                no(429, 429),
                no(500, 50002),
            ];
        });
        assert_eq!(
            registry
                .register("t", Schema::Json("{}"))
                .await
                .unwrap()
                .version,
            1
        );
        let (_, registry) = fake(|s| s.first = (0..1000).map(|_| Err("refused".into())).collect());
        let start = Instant::now();
        let error = registry
            .register("t", Schema::Json("{}"))
            .await
            .unwrap_err();
        assert!(matches!(error, Error::Unreachable(_)), "{error}");
        assert!(
            (20..=30).contains(&start.elapsed().as_secs()),
            "{:?}",
            start.elapsed()
        );
    }

    #[tokio::test]
    async fn a_schema_is_found_with_what_it_needs() {
        let (fake, registry) = fake(|s| {
            let mut add = |subject: &str, id: i32, schema: &str, references: Value| {
                let body = json!({"schema": schema, "references": references});
                s.subjects.insert(subject.into(), vec![(id, body)]);
            };
            let to = |subject: &str| json!({"name": subject, "subject": subject, "version": 1});
            add(":.staging:a", 1, "A", json!([to("b"), to("c")]));
            // Both need the same one, which refers back.
            add(":.staging:b", 2, "B", json!([to(":.staging:d")]));
            add(":.staging:c", 3, "C", json!([to("d")]));
            add(":.staging:d", 4, "D", json!([to("b")]));
            add("plain", 9, "P", Value::Null);
            s.subjects.get_mut("plain").unwrap()[0].1["schemaType"] = json!("JSON");
        });
        let registry = registry.context("staging");
        let mut guid = [0; 16];
        guid[15] = 1;
        for id in [wire::Id::Number(1), wire::Id::Guid(guid)] {
            let found = registry.find("t", id).await.unwrap().unwrap();
            assert_eq!((&found.kind[..], &found.schema[..]), ("AVRO", "A"));
            assert_eq!(found.references, ["D", "B", "C"]);
        }
        // From a producer that knows no contexts.
        let plain = registry
            .find("t", wire::Id::Number(9))
            .await
            .unwrap()
            .unwrap();
        assert_eq!((&plain.kind[..], plain.references.len()), ("JSON", 0));
        assert_eq!(
            registry.find("t", wire::Id::Number(77)).await.unwrap(),
            None
        );
        let calls = &fake.0.lock().unwrap().calls;
        assert!(
            calls[0].ends_with("/schemas/ids/1?subject=%3A.staging%3At-value"),
            "{calls:?}"
        );
    }

    #[test]
    fn settings_from_the_environment() {
        let get = |vars: &'static [(&str, &str)]| {
            SchemaRegistry::from_vars(|n| vars.iter().find(|v| v.0 == n).map(|v| v.1.to_string()))
        };
        assert!(get(&[]).unwrap().is_none());
        assert!(get(&[("URL", "")]).unwrap().is_none());
        let r = get(&[
            ("URL", "https://a/, b:8081"),
            ("USERNAME", "u"),
            ("PASSWORD", "p"),
            ("CONTEXT", ":.staging:"),
        ]);
        let r = r.unwrap().unwrap();
        assert_eq!(r.urls, ["https://a", "http://b:8081"]);
        assert_eq!(r.authorization.as_deref(), Some("Basic dTpw"));
        assert_eq!(r.qualified("t-value"), ":.staging:t-value");
        assert!(get(&[("URL", "a"), ("USERNAME", "u"), ("TOKEN", "t")]).is_err());
        assert!(get(&[("URL", "a"), ("CA", "/not/there")]).is_err());
    }

    #[test]
    fn passwords_do_not_get_into_logs() {
        let r = SchemaRegistry::new("https://key:se%2Fcret@host:8081/path/");
        assert_eq!(r.urls, ["https://host:8081/path"]);
        assert_eq!(
            r.authorization,
            SchemaRegistry::new("x")
                .login("key", "se/cret")
                .authorization
        );
        let text = format!("{r:?}");
        assert!(!text.contains("cret") && !text.contains("Basic"), "{text}");
    }

    #[test]
    fn contexts() {
        for name in ["staging", ".staging", ":.staging:"] {
            assert_eq!(
                SchemaRegistry::new("x").context(name).qualified("a"),
                ":.staging:a"
            );
        }
        // The default one.
        for name in ["", ".", ":.:"] {
            assert_eq!(SchemaRegistry::new("x").context(name).qualified("a"), "a");
        }
    }
}
