//! Fetch request admission is separate from reevaluating and answering a long poll.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::Duration;

use bytes::BytesMut;
use kafka_protocol::error::ResponseError as E;
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic, ForgottenTopic};
use kafka_protocol::messages::fetch_response::{
    AbortedTransaction, EpochEndOffset, FetchableTopicResponse, LeaderIdAndEpoch, NodeEndpoint,
    PartitionData,
};
use kafka_protocol::messages::{FetchRequest, FetchResponse, TopicName};
use tokio::time::Instant;
use uuid::Uuid;

use super::{Cluster, State, text};

#[derive(Clone, Debug, Ord, PartialOrd, PartialEq, Eq)]
enum TopicKey {
    Name(TopicName),
    Id(Uuid),
}

impl TopicKey {
    fn new(by_id: bool, name: &TopicName, id: Uuid) -> Self {
        if by_id {
            Self::Id(id)
        } else {
            Self::Name(name.clone())
        }
    }

    fn resolve<'a>(&'a self, state: &'a State) -> Result<&'a str, E> {
        match self {
            Self::Name(name) => Ok(&name.0),
            Self::Id(id) => state.topic_name(*id).ok_or(E::UnknownTopicId),
        }
    }

    fn response(self, partitions: Vec<PartitionData>) -> FetchableTopicResponse {
        let answer = FetchableTopicResponse::default().with_partitions(partitions);
        match self {
            Self::Name(topic) => answer.with_topic(topic),
            Self::Id(id) => answer.with_topic_id(id),
        }
    }
}

#[derive(Clone)]
struct Part {
    topic: TopicKey,
    request: FetchPartition,
}

impl Part {
    fn same(&self, topic: &TopicKey, partition: i32) -> bool {
        self.topic == *topic && self.request.partition == partition
    }
}

#[derive(Default)]
pub(super) struct Sessions {
    next_id: i32,
    sessions: BTreeMap<i32, Session>,
    used: VecDeque<i32>,
}

struct Session {
    by_id: bool,
    next: i32,
    parts: Vec<Part>,
    sent: BTreeMap<(TopicKey, i32), (i64, i64)>,
}

struct Plan {
    parts: Vec<Part>,
    ticket: Option<Ticket>,
}

/// The epoch the session should still have when the fetch completes.
struct Ticket {
    id: i32,
    next: i32,
    full: bool,
}

fn next_after(epoch: i32) -> i32 {
    epoch.checked_add(1).filter(|n| *n > 0).unwrap_or(1)
}

fn parts(by_id: bool, topics: &[FetchTopic]) -> impl Iterator<Item = Part> + '_ {
    topics.iter().flat_map(move |t| {
        let topic = TopicKey::new(by_id, &t.topic, t.topic_id);
        t.partitions.iter().map(move |p| Part {
            topic: topic.clone(),
            request: p.clone(),
        })
    })
}

fn forget(session: &mut Session, topics: &[ForgottenTopic]) {
    for t in topics {
        let topic = TopicKey::new(session.by_id, &t.topic, t.topic_id);
        for p in &t.partitions {
            session.parts.retain(|entry| !entry.same(&topic, *p));
            session.sent.remove(&(topic.clone(), *p));
        }
    }
}

impl Sessions {
    pub(super) fn evict(&mut self) {
        self.sessions.clear();
        self.used.clear();
    }

    fn remove(&mut self, id: i32) {
        self.sessions.remove(&id);
        self.used.retain(|k| *k != id);
    }

    fn used(&mut self, id: i32) {
        self.used.retain(|k| *k != id);
        self.used.push_back(id);
    }

    fn begin(&mut self, req: &FetchRequest, version: i16) -> Result<Plan, E> {
        let by_id = version >= 13;
        let (id, epoch) = (req.session_id, req.session_epoch);
        if version < 7 || epoch <= 0 {
            let parts: Vec<_> = parts(by_id, &req.topics).collect();
            if version >= 7 && id != 0 {
                self.remove(id);
            }
            if version < 7 || epoch != 0 || parts.is_empty() {
                return Ok(Plan {
                    parts,
                    ticket: None,
                });
            }
            const CAPACITY: usize = 1000;
            if self.sessions.len() >= CAPACITY
                && let Some(old) = self.used.pop_front()
            {
                self.sessions.remove(&old);
            }
            loop {
                self.next_id = next_after(self.next_id);
                if !self.sessions.contains_key(&self.next_id) {
                    break;
                }
            }
            let id = self.next_id;
            self.sessions.insert(
                id,
                Session {
                    by_id,
                    next: 1,
                    parts: parts.clone(),
                    sent: BTreeMap::new(),
                },
            );
            self.used(id);
            return Ok(Plan {
                parts,
                ticket: Some(Ticket {
                    id,
                    next: 1,
                    full: true,
                }),
            });
        }
        let session = self
            .sessions
            .get_mut(&id)
            .ok_or(E::FetchSessionIdNotFound)?;
        if session.next != epoch {
            return Err(E::InvalidFetchSessionEpoch);
        }
        if session.by_id != by_id {
            return Err(E::FetchSessionTopicIdError);
        }
        for incoming in parts(by_id, &req.topics) {
            if let Some(old) = session
                .parts
                .iter_mut()
                .find(|p| p.same(&incoming.topic, incoming.request.partition))
            {
                *old = incoming;
            } else {
                session.parts.push(incoming);
            }
        }
        forget(session, &req.forgotten_topics_data);
        if session.parts.is_empty() {
            self.remove(id);
            return Ok(Plan {
                parts: Vec::new(),
                ticket: None,
            });
        }
        let next = next_after(epoch);
        session.next = next;
        let parts = session.parts.clone();
        self.used(id);
        Ok(Plan {
            parts,
            ticket: Some(Ticket {
                id,
                next,
                full: false,
            }),
        })
    }

    fn finish(&mut self, plan: &Plan, mut fetched: Fetched) -> Result<FetchResponse, E> {
        let mut id = 0;
        if let Some(ticket) = &plan.ticket {
            id = ticket.id;
            let session = self
                .sessions
                .get_mut(&id)
                .ok_or(E::FetchSessionIdNotFound)?;
            if session.next != ticket.next {
                return Err(E::InvalidFetchSessionEpoch);
            }
            let mut used = BTreeSet::new();
            fetched.parts.retain(|(topic, part)| {
                let key = (topic.clone(), part.partition_index);
                let records = part.records.as_ref().is_some_and(|b| !b.is_empty());
                if records {
                    used.insert(key.clone());
                }
                let bounds = if part.error_code == 0 {
                    (part.high_watermark, part.log_start_offset)
                } else {
                    (-1, -1)
                };
                let changed = session.sent.insert(key, bounds) != Some(bounds);
                ticket.full
                    || changed
                    || records
                    || part.error_code != 0
                    || part.diverging_epoch.epoch >= 0
                    || part.preferred_read_replica.0 >= 0
            });
            if !ticket.full {
                session
                    .parts
                    .sort_by_key(|p| used.contains(&(p.topic.clone(), p.request.partition)));
            }
        }
        Ok(FetchResponse::default()
            .with_session_id(id)
            .with_responses(group(fetched.parts))
            .with_node_endpoints(fetched.endpoints))
    }
}

/// Keep both topic and partition order of the first occurrence, without reordering reads.
fn group(parts: Vec<(TopicKey, PartitionData)>) -> Vec<FetchableTopicResponse> {
    let mut positions = BTreeMap::new();
    let mut out: Vec<(TopicKey, Vec<PartitionData>)> = Vec::new();
    for (topic, part) in parts {
        if let Some(&index) = positions.get(&topic) {
            let (_, response): &mut (_, Vec<_>) = &mut out[index];
            response.push(part);
        } else {
            positions.insert(topic.clone(), out.len());
            out.push((topic, vec![part]));
        }
    }
    out.into_iter()
        .map(|(topic, parts)| topic.response(parts))
        .collect()
}

#[derive(Default)]
struct Fetched {
    parts: Vec<(TopicKey, PartitionData)>,
    endpoints: Vec<NodeEndpoint>,
    bytes: usize,
    wake: bool,
}

impl Cluster {
    /// Forget the cached sessions of one broker, without closing its connections.
    pub fn evict_fetch_sessions(&self, broker: i32) {
        if let Some(cache) = self.state().fetch_sessions.get_mut(&broker) {
            cache.evict();
        }
        self.touch();
    }

    pub(super) async fn fetch(
        &self,
        broker: i32,
        version: i16,
        req: FetchRequest,
    ) -> FetchResponse {
        let reject = |error: E| FetchResponse::default().with_error_code(error.code());
        let admit = self
            .state()
            .fetch_sessions
            .entry(broker)
            .or_default()
            .begin(&req, version);
        let plan = match admit {
            Ok(plan) => plan,
            Err(error) => return reject(error),
        };
        let deadline = Instant::now() + Duration::from_millis(req.max_wait_ms.max(0) as u64);
        loop {
            let changed = self.changed.notified();
            {
                let mut state = self.state();
                let fetched = self.fetch_now(&state, broker, version, &req, &plan.parts);
                if plan.parts.is_empty()
                    || fetched.wake
                    || fetched.bytes >= req.min_bytes.max(0) as usize
                    || Instant::now() >= deadline
                {
                    return state
                        .fetch_sessions
                        .entry(broker)
                        .or_default()
                        .finish(&plan, fetched)
                        .unwrap_or_else(reject);
                }
            }
            tokio::select! {
                biased;
                () = changed => {},
                () = tokio::time::sleep_until(deadline) => {},
            }
        }
    }

    fn fetch_now(
        &self,
        state: &State,
        broker: i32,
        version: i16,
        req: &FetchRequest,
        parts: &[Part],
    ) -> Fetched {
        let mut out = Fetched::default();
        let mut hinted = BTreeSet::new();
        let consumer = if version >= 15 {
            req.replica_state.replica_id.0 < 0
        } else {
            req.replica_id.0 < 0
        };
        for Part { topic, request: p } in parts {
            let answer = PartitionData::default()
                .with_partition_index(p.partition)
                .with_high_watermark(-1);
            let local = topic.resolve(state).and_then(|name| {
                state
                    .partition_view(name, p.partition)
                    .ok_or(E::UnknownTopicOrPartition)
            });
            let access = local.and_then(|log| {
                log.check_read(
                    broker,
                    p.current_leader_epoch.max(-1),
                    consumer && version >= 11,
                )?;
                Ok(log)
            });
            let log = match access {
                Ok(log) => log,
                Err(error) => {
                    let mut answer = answer.with_error_code(error.code());
                    if version >= 16
                        && error == E::NotLeaderOrFollower
                        && let Ok(log) = local
                    {
                        hinted.insert(log.leader);
                        answer = answer.with_current_leader(
                            LeaderIdAndEpoch::default()
                                .with_leader_id(log.leader.into())
                                .with_leader_epoch(log.epoch),
                        );
                    }
                    out.parts.push((topic.clone(), answer));
                    out.wake = true;
                    continue;
                }
            };
            let offset = p.fetch_offset;
            let stable = log.stable_end();
            let answer = answer
                .with_high_watermark(log.end)
                .with_last_stable_offset(stable)
                .with_log_start_offset(log.start);
            let mut out_of_range = offset < log.start;
            if version >= 12
                && p.last_fetched_epoch >= 0
                && !out_of_range
                && self.diverging_fetch.load(super::Relaxed)
            {
                let (epoch, end) = log.epoch_end(p.last_fetched_epoch);
                if epoch == -1 {
                    out_of_range = true;
                } else if epoch < p.last_fetched_epoch || end < offset {
                    let divergence = EpochEndOffset::default()
                        .with_epoch(epoch)
                        .with_end_offset(end);
                    out.parts
                        .push((topic.clone(), answer.with_diverging_epoch(divergence)));
                    out.wake = true;
                    continue;
                }
            }
            if out_of_range || offset > log.end {
                let answer = answer.with_error_code(E::OffsetOutOfRange.code());
                let answer = if self.redpanda.load(super::Relaxed) {
                    answer
                } else {
                    answer
                        .with_high_watermark(-1)
                        .with_last_stable_offset(-1)
                        .with_log_start_offset(-1)
                };
                out.parts.push((topic.clone(), answer));
                out.wake = true;
                continue;
            }
            if consumer
                && version >= 11
                && broker == log.leader
                && state.rack_aware
                && !req.rack_id.is_empty()
            {
                let rack_matches = |id| {
                    state
                        .racks
                        .get(&id)
                        .is_some_and(|rack| rack == &req.rack_id)
                };
                if !rack_matches(broker)
                    && let Some(&replica) = state
                        .alive
                        .iter()
                        .find(|&&id| log.has_replica(id) && rack_matches(id))
                {
                    out.parts.push((
                        topic.clone(),
                        answer.with_preferred_read_replica(replica.into()),
                    ));
                    out.wake = true;
                    continue;
                }
            }
            let end = if req.isolation_level == 0 {
                log.end
            } else {
                stable
            };
            let mut data = BytesMut::new();
            let first = log.batches.partition_point(|b| b.last < offset);
            let mut upto = offset;
            let shared = (req.max_bytes.max(0) as usize).saturating_sub(out.bytes);
            let allowed = shared.min(p.partition_max_bytes.max(0) as usize);
            let most = self.sim.dice().usize(1..40);
            for b in log.batches[first..]
                .iter()
                .take(most)
                .take_while(|b| b.last < end)
            {
                if data.len() + b.data.len() > allowed && (out.bytes != 0 || !data.is_empty()) {
                    break;
                }
                data.extend_from_slice(&b.data);
                upto = b.last + 1;
            }
            out.bytes += data.len();
            let aborted = log.aborted(offset, upto).into_iter().map(|(id, first)| {
                AbortedTransaction::default()
                    .with_producer_id(id.into())
                    .with_first_offset(first)
            });
            out.parts.push((
                topic.clone(),
                answer
                    .with_records(Some(data.freeze()))
                    .with_aborted_transactions(
                        (req.isolation_level != 0).then(|| aborted.collect()),
                    ),
            ));
        }
        out.endpoints = hinted
            .into_iter()
            .map(|id| {
                NodeEndpoint::default()
                    .with_node_id(id.into())
                    .with_host(text(&format!("kafka-{id}")))
                    .with_port(9092)
                    .with_rack(state.racks.get(&id).cloned())
            })
            .collect();
        out
    }
}
