//! A schema registry with several nodes, as one host sees it: slow, sometimes away, and not always up to date.

use std::collections::BTreeMap;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::future::BoxFuture;
use schema_registry::{Answer, Request, Transport};
use serde_json::{Value, json};
use tokio::time::Instant;

use crate::{Host, Sim};

const REQUEST: Duration = Duration::from_millis(10);
/// The client of the library waits so long for an answer.
const TIMEOUT: Duration = Duration::from_secs(10);
/// A node can be behind the one that takes new schemas by so much.
const BEHIND: u64 = 2000;

pub struct Registry {
    sim: Arc<Sim>,
    /// It has no GUIDs, and says little after registering.
    pub old: bool,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    /// The schemas of each context. Their numbers are the positions, from 1.
    contexts: BTreeMap<String, Vec<Value>>,
    subjects: BTreeMap<String, Vec<Version>>,
    away_until: Option<Instant>,
}

#[derive(Clone)]
struct Version {
    id: usize,
    body: Value,
    /// From then on, all nodes have it.
    everywhere: Instant,
}

/// `:.staging:orders-value` is in the context `.staging`.
fn context(subject: &str) -> &str {
    subject
        .strip_prefix(':')
        .and_then(|s| s.split_once(':'))
        .map_or(".", |(c, _)| c)
}

/// The same for the same content, in all contexts.
fn guid(body: &Value) -> [u8; 16] {
    let mut out = [0; 16];
    for (i, half) in out.chunks_mut(8).enumerate() {
        let mut hasher = DefaultHasher::new();
        (i, body.to_string()).hash(&mut hasher);
        half.copy_from_slice(&hasher.finish().to_be_bytes());
    }
    out
}

fn no(status: u16, code: u32) -> Answer {
    let body = json!({"error_code": code, "message": "simulated"}).to_string();
    Answer { status, body }
}

fn yes(body: Value) -> Answer {
    Answer {
        status: 200,
        body: body.to_string(),
    }
}

impl Registry {
    pub fn new(sim: Arc<Sim>, old: bool) -> Arc<Self> {
        Arc::new(Registry {
            sim,
            old,
            state: Mutex::default(),
        })
    }

    /// Nobody can reach it for some time.
    pub fn go_away(&self, d: Duration) {
        self.sim
            .log(format_args!("the schema registry is away for {d:?}"));
        self.state.lock().unwrap().away_until = Some(Instant::now() + d);
    }

    pub fn come_back(&self) {
        self.state.lock().unwrap().away_until = None;
    }

    /// For those who write the input, who have no problems. Returns the number and the GUID.
    pub fn register(&self, subject: &str, body: Value) -> (i32, [u8; 16]) {
        let behind = Duration::from_millis(self.sim.dice().u64(0..BEHIND));
        let mut state = self.state.lock().unwrap();
        let v = state.add(subject, body, behind);
        (v.id as i32, guid(&v.body))
    }

    /// What a reader finds. `subject` has to have it.
    pub fn schema(&self, subject: &str, id: schema_registry::wire::Id) -> Option<Value> {
        let state = self.state.lock().unwrap();
        let of = |v: &&Version| match id {
            schema_registry::wire::Id::Guid(g) => g == guid(&v.body),
            schema_registry::wire::Id::Number(n) => n == v.id as i32,
        };
        Some(state.subjects.get(subject)?.iter().find(of)?.body.clone())
    }

    /// The number of versions of each subject.
    pub fn versions(&self) -> BTreeMap<String, usize> {
        let state = self.state.lock().unwrap();
        state
            .subjects
            .iter()
            .map(|(s, v)| (s.clone(), v.len()))
            .collect()
    }

    fn show(&self, subject: &str, version: usize, v: &Version) -> Value {
        let mut out = v.body.clone();
        out["subject"] = subject.into();
        out["version"] = version.into();
        out["id"] = v.id.into();
        self.with_guid(out, &v.body)
    }

    fn with_guid(&self, mut out: Value, body: &Value) -> Value {
        if !self.old {
            out["guid"] = schema_registry::wire::Id::Guid(guid(body))
                .to_string()
                .into();
        }
        out
    }

    /// `leader` is the node that has everything.
    fn handle(&self, r: &Request, leader: bool) -> Answer {
        let path = r.url.splitn(4, '/').nth(3).unwrap_or_default();
        let (path, query) = path.split_once('?').unwrap_or((path, ""));
        let decode = |s: &str| s.replace("%3A", ":").replace("%2F", "/");
        let parts: Vec<_> = path.split('/').map(decode).collect();
        let parts: Vec<_> = parts.iter().map(String::as_str).collect();
        let body: Option<Value> = r
            .body
            .as_ref()
            .map(|b| serde_json::from_str(b).expect("JSON"));
        let behind = Duration::from_millis(self.sim.dice().u64(0..BEHIND));
        let mut state = self.state.lock().unwrap();
        let now = Instant::now();
        let knows = |v: &&Version| leader || v.everywhere <= now;
        match (r.method, &parts[..]) {
            // Goes to the leader, whoever is asked.
            ("POST", ["subjects", subject, "versions"]) => {
                let v = state.add(subject, body.expect("a schema"), behind);
                let version = state.subjects[*subject].iter().position(|o| o.id == v.id);
                match self.old {
                    true => yes(json!({"id": v.id})),
                    false => yes(self.show(subject, version.expect("just added") + 1, &v)),
                }
            }
            ("POST", ["subjects", subject]) => {
                let body = body.expect("a schema");
                let all = state.subjects.get(*subject).into_iter().flatten();
                let all: Vec<_> = all.filter(knows).collect();
                match all.iter().position(|v| v.body == body) {
                    _ if all.is_empty() => no(404, 40401),
                    None => no(404, 40403),
                    Some(i) => yes(self.show(subject, i + 1, all[i])),
                }
            }
            ("GET", ["subjects", subject, "versions", rest @ ..]) => {
                let all = state.subjects.get(*subject).into_iter().flatten();
                let all: Vec<_> = all.filter(knows).collect();
                match rest {
                    _ if all.is_empty() => no(404, 40401),
                    [] => yes((1..=all.len()).collect::<Vec<_>>().into()),
                    [version] => match version
                        .parse::<usize>()
                        .ok()
                        .and_then(|v| Some((v, all.get(v - 1)?)))
                    {
                        Some((version, v)) => yes(self.show(subject, version, v)),
                        None => no(404, 40402),
                    },
                    _ => no(404, 404),
                }
            }
            ("GET", ["schemas", "guids", id]) if !self.old => {
                let all = state.subjects.values().flatten().filter(knows);
                let found = all
                    .map(|v| &v.body)
                    .find(|b| schema_registry::wire::Id::Guid(guid(b)).to_string() == *id);
                found.map_or_else(|| no(404, 40403), |b| yes(self.with_guid(b.clone(), b)))
            }
            ("GET", ["schemas", "ids", id]) => {
                let subject = decode(query.strip_prefix("subject=").unwrap_or_default());
                let id: usize = id.parse().unwrap_or_default();
                let all = state
                    .subjects
                    .iter()
                    .filter(|s| context(s.0) == context(&subject));
                let found = all.flat_map(|s| s.1).filter(knows).find(|v| v.id == id);
                found.map_or_else(
                    || no(404, 40403),
                    |v| yes(self.with_guid(v.body.clone(), &v.body)),
                )
            }
            _ => no(404, 404),
        }
    }
}

impl State {
    fn add(&mut self, subject: &str, body: Value, behind: Duration) -> Version {
        let all = self.subjects.entry(subject.to_string()).or_default();
        if let Some(v) = all.iter().find(|v| v.body == body) {
            return v.clone();
        }
        let context = self
            .contexts
            .entry(context(subject).to_string())
            .or_default();
        let id = 1 + context.iter().position(|b| *b == body).unwrap_or_else(|| {
            context.push(body.clone());
            context.len() - 1
        });
        let v = Version {
            id,
            body,
            everywhere: Instant::now() + behind,
        };
        all.push(v.clone());
        v
    }
}

/// How an application gets there.
pub struct Link {
    pub registry: Arc<Registry>,
    pub host: Arc<Host>,
}

impl Transport for Link {
    fn send(&self, r: Request) -> BoxFuture<'_, Result<Answer, String>> {
        let sim = &self.registry.sim;
        let what = format!("{} {}", r.method, r.url);
        let send = async move {
            self.host.pass().await;
            tokio::time::sleep(sim.delay(REQUEST / 2)).await;
            // Away until then, if it is.
            let away = self
                .registry
                .state
                .lock()
                .unwrap()
                .away_until
                .filter(|at| *at > Instant::now());
            if away.is_some() {
                // A connection is refused, or nobody says anything.
                if sim.dice().bool() {
                    std::future::pending::<()>().await;
                }
                return Err("connection refused".to_string());
            }
            if sim.fault(0.03) {
                let status = [429, 500, 503][sim.dice().usize(..3)];
                return Ok(no(status, u32::from(status) * 100 + 1));
            }
            let leader = !sim.fault(0.5);
            let answer = self.registry.handle(&r, leader);
            sim.log(format_args!(
                "{}: {} {} {}",
                self.host.name, r.method, r.url, answer.status
            ));
            tokio::time::sleep(sim.delay(REQUEST / 2)).await;
            self.host.pass().await;
            if sim.fault(0.02) {
                return Err("the connection breaks".to_string());
            }
            Ok(answer)
        };
        Box::pin(async move {
            let answer = tokio::time::timeout(TIMEOUT, send).await;
            answer.unwrap_or_else(|_| Err(format!("{what} takes too long")))
        })
    }
}
