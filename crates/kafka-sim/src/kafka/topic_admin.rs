use super::{Cluster, Partition, State};
use kafka_protocol::error::ResponseError as E;
use kafka_protocol::messages::{
    CreateTopicsRequest, CreateTopicsResponse, create_topics_request::CreatableTopic,
    create_topics_response::CreatableTopicResult,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;
use tokio::time::Instant;
use uuid::Uuid;

pub(super) fn valid_topic_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 249
        && !matches!(name, "." | "..")
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

impl Cluster {
    pub(super) fn install_topic(
        &self,
        state: &mut State,
        name: &str,
        mut partitions: Vec<Partition>,
    ) -> Uuid {
        let now = Instant::now();
        for p in &mut partitions {
            p.ready_at = Some(now + self.sim.delay(Duration::from_millis(50)));
        }
        state.create_topic(name, partitions);
        // create_topic has just installed this name under the same lock.
        state.topic_id(name).unwrap_or_default()
    }

    pub(super) fn create_topics(
        &self,
        version: i16,
        req: CreateTopicsRequest,
    ) -> CreateTopicsResponse {
        let redpanda = self.redpanda.load(Relaxed);
        let mut state = self.state();
        let mut unique = BTreeMap::new();
        for t in &req.topics {
            unique
                .entry(t.name.0.as_str())
                .and_modify(|dup| *dup = true)
                .or_insert(false);
        }
        let create = |t: &CreatableTopic| {
            let result = CreatableTopicResult::default().with_name(t.name.clone());
            if unique[t.name.0.as_str()] {
                return result.with_error_code(E::InvalidRequest.code());
            }
            let name = t.name.0.as_str();
            if !valid_topic_name(name) {
                return result.with_error_code(E::InvalidTopicException.code());
            }
            if !redpanda && state.topics.contains_key(name) {
                return result.with_error_code(E::TopicAlreadyExists.code());
            }
            let (count, rf) = match validate(t, &state, redpanda) {
                Ok(v) => v,
                Err(error) => return result.with_error_code(error.code()),
            };
            if redpanda && state.topics.contains_key(name) {
                return result.with_error_code(E::TopicAlreadyExists.code());
            }
            let result = if version >= 5 {
                result
                    .with_num_partitions(count as i32)
                    .with_replication_factor(rf as i16)
            } else {
                result
            };
            if req.validate_only {
                return result;
            }
            let parts = if t.assignments.is_empty() {
                let alive = &state.alive;
                (0..count)
                    .map(|i| {
                        let mut p = Partition::new(alive[i % alive.len()]);
                        if state.rack_aware {
                            p.replicas =
                                Some((0..rf).map(|j| alive[(i + j) % alive.len()]).collect());
                        }
                        p
                    })
                    .collect()
            } else {
                let mut assignments: Vec<_> = t.assignments.iter().collect();
                assignments.sort_by_key(|a| a.partition_index);
                assignments
                    .into_iter()
                    .map(|a| {
                        let leader = a.broker_ids.iter().find(|b| state.alive.contains(&b.0));
                        let mut p = Partition::new(leader.map_or(state.alive[0], |b| b.0));
                        p.replicas = Some(a.broker_ids.iter().map(|b| b.0).collect());
                        p
                    })
                    .collect()
            };
            let id = self.install_topic(&mut state, name, parts);
            self.log(format_args!("creates {name} with {count} partitions"));
            if version >= 7 {
                result.with_topic_id(id)
            } else {
                result
            }
        };
        let mut seen = BTreeSet::new();
        let topics = req
            .topics
            .iter()
            .filter(|t| seen.insert(t.name.0.as_str()))
            .map(create)
            .collect();
        CreateTopicsResponse::default().with_topics(topics)
    }
}

fn validate(t: &CreatableTopic, state: &State, redpanda: bool) -> Result<(usize, usize), E> {
    if let Some(first) = t.assignments.first() {
        if t.num_partitions != -1 || t.replication_factor != -1 {
            return Err(E::InvalidRequest);
        }
        let count = t.assignments.len();
        let rf = first.broker_ids.len();
        let mut ids = BTreeSet::new();
        for a in &t.assignments {
            let brokers: BTreeSet<_> = a.broker_ids.iter().map(|b| b.0).collect();
            let valid = usize::try_from(a.partition_index).is_ok_and(|p| p < count)
                && ids.insert(a.partition_index)
                && rf != 0
                && rf == a.broker_ids.len()
                && brokers.len() == rf
                && brokers.iter().all(|b| (0..state.broker_count).contains(b))
                && state.alive.iter().any(|b| brokers.contains(b));
            if !valid {
                return Err(E::InvalidReplicaAssignment);
            }
        }
        return Ok((count, rf));
    }
    let invalid_count =
        t.num_partitions < -1 || t.num_partitions == 0 || t.num_partitions > 100_000;
    if redpanda && invalid_count {
        return Err(E::InvalidPartitions);
    }
    if t.replication_factor < -1 || t.replication_factor == 0 {
        return Err(E::InvalidReplicationFactor);
    }
    if invalid_count {
        return Err(E::InvalidPartitions);
    }
    let (count, rf) = (
        t.num_partitions.max(1) as usize,
        t.replication_factor.max(1) as usize,
    );
    if rf > state.broker_count as usize || (state.rack_aware && rf > state.alive.len()) {
        return Err(E::InvalidReplicationFactor);
    }
    Ok((count, rf))
}
