//! What the admin client decides: where the request for each key goes, what is tried again and when a call is over. It knows no
//! network and no clock (K-21). Java: `AdminApiDriver` and its lookup strategies.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::metadata_request::MetadataRequestTopic;
use kafka_protocol::messages::{
    FindCoordinatorRequest, FindCoordinatorResponse, MetadataRequest, MetadataResponse,
};
use tokio::time::Instant;

use super::{Results, check, refused, str_bytes, topic_name};
use crate::client::Coordinator;
use crate::{Error, Result, TopicPartition};

/// Who has to get the request for a key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Route {
    Any,
    Controller,
    Broker(i32),
    Leader(TopicPartition),
    Coordinator(Coordinator, String),
}

/// Where a request goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Node {
    Any,
    Controller,
    Broker(i32),
}

/// Only one request of a scope is out at a time.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Scope {
    /// Who leads these partitions?
    Leaders,
    /// Who coordinates these groups or transactional IDs? All with one request.
    Coordinators(i8),
    /// The same one at a time, for brokers that cannot do more.
    Coordinator(i8, String),
    Node(Node),
}

/// The number of the kind on the wire.
pub(crate) fn key_type(kind: Coordinator) -> i8 {
    match kind {
        Coordinator::Group => 0,
        Coordinator::Transaction => 1,
    }
}

/// What a response to a request says about its keys. A key of the request that is not named here is sent again.
#[derive(Debug)]
pub(crate) struct Reply<K, V> {
    pub done: Vec<(K, Result<V>)>,
    /// The broker does not lead or coordinate these, so it has to be looked up again.
    pub unmap: Vec<K>,
    /// The error to report for an unfinished key when the deadline or retry limit is reached.
    pub later: Vec<(K, Error)>,
    /// The others go out again right away, and this is not another attempt: the response was only a part.
    pub more: bool,
    /// Nothing before this has passed, because the broker asked for it.
    pub delay: Duration,
}

impl<K, V> Default for Reply<K, V> {
    fn default() -> Self {
        Reply {
            done: Vec::new(),
            unmap: Vec::new(),
            later: Vec::new(),
            more: false,
            delay: Duration::ZERO,
        }
    }
}

/// A request that is due.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Due<K> {
    pub scope: Scope,
    pub keys: Vec<K>,
    pub not_before: Instant,
}

struct Pending {
    route: Route,
    /// `None` while it is not known who leads or coordinates it.
    node: Option<Node>,
    attempts: u32,
    /// When the next lookup may go out, and the next request for the key itself.
    look_after: Instant,
    send_after: Instant,
    last: Option<Error>,
    later: Option<(Error, Instant)>,
}

impl Pending {
    fn give_up(self) -> Error {
        match (self.later, self.last) {
            (Some((later, _)), _) => later,
            (None, Some(last)) => Error::GaveUp(std::sync::Arc::new(last)),
            (None, None) => Error::Timeout("the admin call"),
        }
    }
}

/// The keys of one call, until each has a result.
pub(crate) struct Driver<K, V> {
    pending: BTreeMap<K, Pending>,
    results: Results<K, V>,
    busy: BTreeSet<Scope>,
    retries: Option<u32>,
    dispatched: BTreeMap<Scope, u64>,
    deadline: Instant,
    batched: bool,
    backoff: Box<dyn Fn(u32) -> Duration + Send>,
}

impl<K: Ord + Clone, V> Driver<K, V> {
    /// `backoff` says how long to wait after so many attempts, 0 for the first.
    pub fn new(
        keys: impl IntoIterator<Item = (K, Route)>,
        now: Instant,
        deadline: Instant,
        backoff: impl Fn(u32) -> Duration + Send + 'static,
    ) -> Self {
        let pending = keys.into_iter().map(|(key, route)| {
            let node = match route {
                Route::Any => Some(Node::Any),
                Route::Controller => Some(Node::Controller),
                Route::Broker(id) => Some(Node::Broker(id)),
                Route::Leader(_) | Route::Coordinator(..) => None,
            };
            let pending = Pending {
                route,
                node,
                attempts: 0,
                look_after: now,
                send_after: now,
                last: None,
                later: None,
            };
            (key, pending)
        });
        Driver {
            pending: pending.collect(),
            results: BTreeMap::new(),
            busy: BTreeSet::new(),
            retries: None,
            dispatched: BTreeMap::new(),
            deadline,
            batched: true,
            backoff: Box::new(backoff),
        }
    }

    /// A leader that is already known.
    pub fn known(&mut self, leader: impl Fn(&TopicPartition) -> Option<i32>) {
        for pending in self.pending.values_mut() {
            if let Route::Leader(partition) = &pending.route {
                pending.node = leader(partition).map(Node::Broker);
            }
        }
    }

    pub fn is_done(&self) -> bool {
        self.pending.is_empty()
    }

    pub fn route(&self, key: &K) -> Option<&Route> {
        self.pending.get(key).map(|p| &p.route)
    }

    pub fn limit_retries(&mut self, retries: Option<u32>) {
        self.retries = retries;
    }

    /// The requests that are due now or later, at most one for each scope.
    pub fn poll(&mut self) -> Vec<Due<K>> {
        let mut due: BTreeMap<Scope, (Vec<K>, Instant)> = BTreeMap::new();
        for (key, p) in &self.pending {
            let scope = match (p.node, &p.route) {
                (Some(node), _) => Scope::Node(node),
                (None, Route::Leader(_)) => Scope::Leaders,
                (None, Route::Coordinator(kind, id)) if !self.batched => {
                    Scope::Coordinator(key_type(*kind), id.clone())
                }
                (None, Route::Coordinator(kind, _)) => Scope::Coordinators(key_type(*kind)),
                (None, _) => continue,
            };
            if self.busy.contains(&scope) {
                continue;
            }
            let after = match scope {
                Scope::Node(_) => p.send_after,
                _ => p.look_after,
            };
            let (keys, not_before) = due.entry(scope).or_insert_with(|| (Vec::new(), after));
            keys.push(key.clone());
            *not_before = (*not_before).max(after);
        }
        let due = due.into_iter().filter_map(|(scope, (keys, not_before))| {
            if let Some(limit) = self.retries {
                let used = self.dispatched.entry(scope.clone()).or_default();
                if *used > u64::from(limit) {
                    for key in keys {
                        if let Some(p) = self.pending.remove(&key) {
                            self.results.insert(key, Err(p.give_up()));
                        }
                    }
                    return None;
                }
                *used += 1;
            }
            self.busy.insert(scope.clone());
            Some(Due {
                scope,
                keys,
                not_before,
            })
        });
        due.collect()
    }

    fn finish(&mut self, key: K, result: Result<V>) {
        if self.pending.remove(&key).is_some() {
            self.results.insert(key, result);
        }
    }

    fn again(&mut self, key: &K, error: Option<Error>, now: Instant, delay: Duration) {
        let backoff = &self.backoff;
        if let Some(p) = self.pending.get_mut(key) {
            p.send_after = now + backoff(p.attempts).max(delay);
            p.attempts = p.attempts.saturating_add(1);
            p.last = error.or_else(|| p.last.take());
        }
    }

    /// The answer to a lookup. A key without a result is looked up again.
    pub fn found(&mut self, scope: &Scope, keys: &[K], found: Vec<(K, Result<i32>)>, now: Instant) {
        self.busy.remove(scope);
        let mut missing: BTreeSet<&K> = keys.iter().collect();
        for (key, result) in found {
            missing.remove(&key);
            match result {
                Ok(broker) => {
                    if let Some(p) = self.pending.get_mut(&key) {
                        p.node = Some(Node::Broker(broker));
                    }
                }
                Err(e) => self.finish(key, Err(e)),
            }
        }
        // As in Java, without a pause: only an error of a lookup as a whole has one.
        for key in missing {
            if let Some(p) = self.pending.get_mut(key) {
                p.look_after = now;
            }
        }
    }

    /// The broker cannot look up several coordinators with one request.
    pub fn unbatch(&mut self, scope: &Scope) {
        self.busy.remove(scope);
        self.batched = false;
    }

    /// Re-resolve dynamic routes without redirecting fixed broker requests.
    pub fn retry_lookup(&mut self, keys: &[K], now: Instant) {
        for key in keys {
            if let Some(p) = self.pending.get_mut(key)
                && matches!(p.route, Route::Leader(_) | Route::Coordinator(..))
            {
                p.node = None;
                p.look_after = now;
            }
        }
    }

    /// The answer to a request for `keys`.
    pub fn replied(&mut self, scope: &Scope, keys: &[K], reply: Reply<K, V>, now: Instant) {
        self.busy.remove(scope);
        for (key, result) in reply.done {
            self.finish(key, result);
        }
        for (key, error) in reply.later {
            if let Some(p) = self.pending.get_mut(&key) {
                p.later = Some((error, now));
            }
        }
        self.retry_lookup(&reply.unmap, now);
        for key in keys {
            if reply.more && !reply.unmap.contains(key) {
                if let Some(p) = self.pending.get_mut(key) {
                    p.send_after = now + reply.delay;
                }
            } else {
                self.again(key, None, now, reply.delay);
            }
        }
    }

    /// A request for `keys` had no answer, or an answer that is an error as a whole.
    pub fn failed(&mut self, scope: &Scope, keys: &[K], error: Error, now: Instant) {
        self.busy.remove(scope);
        // The connection is gone, so the leader or coordinator may be as well.
        let lost = error.is_disconnect();
        let lookup = !matches!(scope, Scope::Node(_));
        if lost && !lookup {
            self.retry_lookup(keys, now);
        }
        for key in keys {
            if lost || error.is_retriable() {
                self.again(key, Some(error.clone()), now, Duration::ZERO);
                if lookup && let Some(p) = self.pending.get_mut(key) {
                    p.look_after = p.send_after;
                }
            } else {
                self.finish(key.clone(), Err(error.clone()));
            }
        }
    }

    /// Fails what is left if the time of the call is over.
    pub fn expire(&mut self, now: Instant) {
        if now < self.deadline {
            return;
        }
        for (key, mut p) in std::mem::take(&mut self.pending) {
            if let Some((
                Error::ThrottlingQuotaExceeded {
                    throttle_time_ms, ..
                },
                since,
            )) = &mut p.later
            {
                // Java narrows the delta to int before subtracting and clamping.
                let elapsed = now.duration_since(*since).as_millis() as i32;
                *throttle_time_ms = throttle_time_ms.wrapping_sub(elapsed).max(0);
            }
            self.results.insert(key, Err(p.give_up()));
        }
    }

    pub fn into_results(self) -> Results<K, V> {
        self.results
    }
}

/// Asks for the leaders of the partitions of these topics. Java: `PartitionLeaderStrategy.buildRequest`.
pub(crate) fn leaders_request(
    partitions: impl IntoIterator<Item = TopicPartition>,
) -> MetadataRequest {
    let topics: BTreeSet<String> = partitions.into_iter().map(|(topic, _)| topic).collect();
    let topics = topics
        .iter()
        .map(|t| MetadataRequestTopic::default().with_name(Some(topic_name(t))));
    MetadataRequest::default()
        .with_topics(Some(topics.collect()))
        .with_allow_auto_topic_creation(false)
}

/// Asks for the coordinators of these IDs. Before version 4 it asks for the first one only. Java:
/// `CoordinatorStrategy.buildRequest`.
pub(crate) fn coordinators_request<K>(
    keys: &[(K, String)],
    kind: i8,
    version: i16,
) -> FindCoordinatorRequest {
    let request = FindCoordinatorRequest::default().with_key_type(kind);
    match version < 4 {
        true => request.with_key(str_bytes(keys.first().map_or("", |(_, id)| id))),
        false => request.with_coordinator_keys(keys.iter().map(|(_, id)| str_bytes(id)).collect()),
    }
}

/// The leaders of partitions from a metadata response. A partition without a result is asked for again.
/// `tolerate_unknown` says whether a topic that the broker does not know may still appear. Java: `PartitionLeaderStrategy`.
pub(crate) fn leaders<K: Clone>(
    keys: &[(K, TopicPartition)],
    response: &MetadataResponse,
    tolerate_unknown: bool,
) -> Vec<(K, Result<i32>)> {
    use ResponseError::*;
    let mut found = Vec::new();
    for topic in &response.topics {
        let name = topic.name.as_ref().map_or("", |n| n.0.as_str());
        let of_topic = keys.iter().filter(|(_, (t, _))| t == name);
        if let Some(error) = ResponseError::try_from_code(topic.error_code) {
            match error {
                UnknownTopicOrPartition if tolerate_unknown => {}
                LeaderNotAvailable | BrokerNotAvailable => {}
                _ => found.extend(of_topic.map(|(k, (t, p))| {
                    let why = format!("cannot find the leader of {t}-{p}");
                    (k.clone(), Err(refused("Metadata", error, why)))
                })),
            }
            continue;
        }
        for (key, (_, partition)) in of_topic {
            let Some(p) = topic
                .partitions
                .iter()
                .find(|p| p.partition_index == *partition)
            else {
                continue;
            };
            match ResponseError::try_from_code(p.error_code) {
                None if p.leader_id.0 >= 0 => found.push((key.clone(), Ok(p.leader_id.0))),
                None
                | Some(
                    NotLeaderOrFollower
                    | ReplicaNotAvailable
                    | LeaderNotAvailable
                    | BrokerNotAvailable
                    | KafkaStorageError
                    | UnknownTopicOrPartition,
                ) => {}
                Some(error) => found.push((key.clone(), Err(refused("Metadata", error, "")))),
            }
        }
    }
    found
}

/// The coordinators from a response to FindCoordinator. Before version 4 the response is about the one key that was asked
/// for. A key without a result is asked for again. Java: `CoordinatorStrategy`.
pub(crate) fn coordinators<K: Clone>(
    keys: &[(K, String)],
    response: &FindCoordinatorResponse,
    version: i16,
) -> Vec<(K, Result<i32>)> {
    let answers: Vec<_> = match version < 4 {
        true => keys
            .iter()
            .take(1)
            .map(|(k, _)| {
                let message = response.error_message.as_ref();
                (k, response.node_id.0, response.error_code, message)
            })
            .collect(),
        false => response
            .coordinators
            .iter()
            .filter_map(|c| {
                let (key, _) = keys.iter().find(|(_, id)| *id == c.key.as_str())?;
                Some((key, c.node_id.0, c.error_code, c.error_message.as_ref()))
            })
            .collect(),
    };
    let mut found = Vec::new();
    for (key, node, code, message) in answers {
        match check("FindCoordinator", code, message) {
            Ok(()) => found.push((key.clone(), Ok(node))),
            Err(e)
                if matches!(
                    e.code(),
                    Some(
                        ResponseError::CoordinatorNotAvailable
                            | ResponseError::CoordinatorLoadInProgress
                    )
                ) => {}
            Err(e) => found.push((key.clone(), Err(e))),
        }
    }
    found
}

#[cfg(test)]
mod tests;
