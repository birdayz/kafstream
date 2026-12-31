//! The consumer coordinator (KIP-848). The assignment a member wants and the
//! assignment it can currently use are different: old owners must yield first.

mod assignors;
mod migration;

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use kafka_protocol::error::ResponseError as E;
use kafka_protocol::messages::{
    ConsumerGroupDescribeRequest, ConsumerGroupDescribeResponse, ConsumerGroupHeartbeatRequest,
    ConsumerGroupHeartbeatResponse, TopicName, consumer_group_describe_response as describe,
    consumer_group_heartbeat_request as request, consumer_group_heartbeat_response as heartbeat,
};
use kafka_protocol::protocol::StrBytes;
use regex::Regex;
use tokio::time::Instant;
use uuid::Uuid;

use super::super::{Cluster, State, text};
use assignors::Assignment;

pub(super) type Topics = BTreeMap<String, (Uuid, i32)>;
const HEARTBEAT: i32 = 5000;
const SESSION: Duration = Duration::from_secs(45);
const PATTERN_REFRESH: Duration = Duration::from_secs(10);
const LEAVE: i32 = -1;
const PARK: i32 = -2;

struct Member {
    instance: Option<String>,
    rack: Option<String>,
    client_id: StrBytes,
    assignor: Option<String>,
    names: BTreeSet<String>,
    pattern: Option<(String, Regex)>,
    matches: BTreeSet<String>,
    epoch: i32,
    previous: i32,
    timeout: Duration,
    expires: Instant,
    revoke_by: Option<Instant>,
    current: Assignment,
    revoking: Assignment,
    target: Assignment,
    classic: Option<migration::Classic>,
}

impl Member {
    fn new(now: Instant) -> Self {
        Self {
            instance: None,
            rack: None,
            client_id: StrBytes::default(),
            assignor: None,
            names: BTreeSet::new(),
            pattern: None,
            matches: BTreeSet::new(),
            epoch: 0,
            previous: 0,
            timeout: Duration::ZERO,
            expires: now + SESSION,
            revoke_by: None,
            current: Assignment::new(),
            revoking: Assignment::new(),
            target: Assignment::new(),
            classic: None,
        }
    }

    fn advance(&mut self, epoch: i32) {
        // Kafka remembers the epoch before each reconciliation, even when it stays the same.
        self.previous = self.epoch;
        self.epoch = epoch;
    }
}

#[derive(Default)]
pub(super) struct ConsumerGroup {
    members: BTreeMap<String, Member>,
    epoch: i32,
    target_epoch: i32,
    next_id: u64,
    metadata: BTreeMap<Uuid, i32>,
    pattern_refresh: Option<Instant>,
}

fn subset(sent: &[request::TopicPartitions], allowed: &Assignment) -> bool {
    sent.iter().all(|t| {
        allowed
            .get(&t.topic_id)
            .is_some_and(|p| t.partitions.iter().all(|x| p.contains(x)))
    })
}

fn owns_any(sent: Option<&[request::TopicPartitions]>, revoked: &Assignment) -> bool {
    sent.is_none_or(|sent| {
        sent.iter().any(|t| {
            revoked
                .get(&t.topic_id)
                .is_some_and(|p| t.partitions.iter().any(|x| p.contains(x)))
        })
    })
}

fn reply_assignment(parts: &Assignment) -> heartbeat::Assignment {
    heartbeat::Assignment::default().with_topic_partitions(
        parts
            .iter()
            .map(|(id, p)| {
                heartbeat::TopicPartitions::default()
                    .with_topic_id(*id)
                    .with_partitions(p.iter().copied().collect())
            })
            .collect(),
    )
}

impl ConsumerGroup {
    pub(super) fn member_epoch(&self, id: &str, instance: Option<&str>) -> Option<i32> {
        let member = self.members.get(id)?;
        (member.instance.as_deref() == instance).then_some(member.epoch)
    }

    pub(super) fn validate_commit(
        &self,
        id: &str,
        instance: Option<&str>,
        epoch: i32,
        transactional: bool,
        version: i16,
    ) -> Result<(), E> {
        if epoch < 0 && self.members.is_empty()
            || transactional && epoch == -1 && id.is_empty() && instance.is_none()
        {
            return Ok(());
        }
        let member = self.members.get(id).ok_or(E::UnknownMemberId)?;
        if !transactional && member.classic.is_none() && version < 9 {
            return Err(E::UnsupportedVersion);
        }
        if member.epoch == epoch {
            Ok(())
        } else {
            Err(if member.classic.is_some() {
                E::IllegalGeneration
            } else {
                E::StaleMemberEpoch
            })
        }
    }

    pub(super) fn validate_fetch(&self, id: Option<&str>, epoch: i32) -> Result<(), E> {
        if id.is_none() && epoch < 0 {
            return Ok(());
        }
        let member = id
            .and_then(|id| self.members.get(id))
            .ok_or(E::UnknownMemberId)?;
        if member.epoch == epoch {
            Ok(())
        } else {
            Err(if member.classic.is_some() {
                E::IllegalGeneration
            } else {
                E::StaleMemberEpoch
            })
        }
    }

    fn instance_member(&self, instance: &str) -> Option<&str> {
        self.members
            .iter()
            .find(|(_, m)| m.instance.as_deref() == Some(instance))
            .map(|(id, _)| id.as_str())
    }

    fn fresh_id(&mut self) -> String {
        loop {
            self.next_id += 1;
            let id = Uuid::from_u128(self.next_id.into()).to_string();
            if !self.members.contains_key(&id) {
                return id;
            }
        }
    }

    fn assignor(&self) -> &'static str {
        let mut counts = [0, 0];
        for member in self.members.values() {
            match member.assignor.as_deref() {
                Some("range") => counts[0] += 1,
                Some("uniform") => counts[1] += 1,
                _ => {}
            }
        }
        if counts[0] > counts[1] {
            "range"
        } else {
            "uniform"
        }
    }

    fn refresh(&mut self, now: Instant, topics: &Topics, allow_patterns: bool) -> bool {
        let mut pattern_changed = false;
        if allow_patterns && self.pattern_refresh.is_some_and(|at| now >= at) {
            let mut have_patterns = false;
            for m in self.members.values_mut() {
                if let Some((_, re)) = &m.pattern {
                    have_patterns = true;
                    let matches = topics
                        .keys()
                        .filter(|name| re.is_match(name))
                        .cloned()
                        .collect();
                    pattern_changed |= m.matches != matches;
                    m.matches = matches;
                }
            }
            self.pattern_refresh = have_patterns.then_some(now + PATTERN_REFRESH);
        }
        let metadata: BTreeMap<_, _> = self
            .members
            .values()
            .flat_map(|m| m.names.union(&m.matches))
            .filter_map(|name| topics.get(name).copied())
            .collect();
        if self.metadata == metadata {
            return pattern_changed;
        }
        self.metadata = metadata;
        true
    }

    fn tick(&mut self, now: Instant, topics: &Topics) -> bool {
        let before = self.members.len();
        self.members.retain(|_, m| {
            m.expires > now
                && m.revoke_by.is_none_or(|at| at > now)
                && m.classic.as_ref().is_none_or(|c| {
                    [c.join_by, c.sync_by]
                        .into_iter()
                        .flatten()
                        .all(|at| at > now)
                })
        });
        let dirty = self.refresh(now, topics, true) || self.members.len() != before;
        if dirty {
            self.epoch += 1;
        }
        dirty
    }

    fn update_target(&mut self, topics: &Topics) {
        if self.epoch == self.target_epoch {
            return;
        }
        let members = self
            .members
            .iter()
            .map(|(id, m)| {
                let subscribed = m
                    .names
                    .union(&m.matches)
                    .filter_map(|name| topics.get(name).map(|p| p.0));
                (
                    id.clone(),
                    assignors::Member {
                        instance: m.instance.clone(),
                        topics: subscribed.collect(),
                        target: m.target.clone(),
                    },
                )
            })
            .collect();
        let mut assignments = assignors::assign(self.assignor(), &members, &self.metadata);
        for (id, member) in &mut self.members {
            member.target = assignments.remove(id).unwrap_or_default();
        }
        self.target_epoch = self.epoch;
    }

    fn reconcile(&mut self, id: &str, sent: Option<&[request::TopicPartitions]>, now: Instant) {
        let mut previous_revocation = false;
        {
            let member = self.members.get_mut(id).expect("known member");
            if !member.revoking.is_empty() {
                if owns_any(sent, &member.revoking) {
                    return;
                }
                previous_revocation = true;
                member.revoking.clear();
                member.revoke_by = None;
            } else if member.epoch == self.target_epoch && member.current == member.target {
                return;
            }
        }
        let busy = |topic, partition| {
            self.members.iter().any(|(other, m)| {
                other != id
                    && [&m.current, &m.revoking]
                        .into_iter()
                        .any(|a| a.get(topic).is_some_and(|p| p.contains(partition)))
            })
        };
        let member = &self.members[id];
        let revoked: Assignment = member
            .current
            .iter()
            .filter_map(|(id, p)| {
                let drop: BTreeSet<_> = p
                    .iter()
                    .filter(|part| !member.target.get(id).is_some_and(|t| t.contains(part)))
                    .copied()
                    .collect();
                (!drop.is_empty()).then_some((*id, drop))
            })
            .collect();
        let pending = !revoked.is_empty() && owns_any(sent, &revoked);
        let assigned = member
            .target
            .iter()
            .filter_map(|(topic, want)| {
                let p: BTreeSet<_> = want
                    .iter()
                    .filter(|part| {
                        member
                            .current
                            .get(topic)
                            .is_some_and(|old| old.contains(part))
                            || (!pending && !busy(topic, part))
                    })
                    .copied()
                    .collect();
                (!p.is_empty()).then_some((*topic, p))
            })
            .collect();
        let member = self.members.get_mut(id).expect("known member");
        member.current = assigned;
        if pending {
            member.advance(member.epoch + i32::from(previous_revocation));
            member.revoking = revoked;
            member.revoke_by = Some(now + member.timeout);
        } else {
            member.advance(self.target_epoch);
        }
    }

    fn heartbeat(
        &mut self,
        mut req: ConsumerGroupHeartbeatRequest,
        pattern: Option<(String, Regex)>,
        client: StrBytes,
        topics: &Topics,
        now: Instant,
    ) -> Result<ConsumerGroupHeartbeatResponse, E> {
        let epoch = req.member_epoch;
        let joining = epoch == 0;
        let id = if req.member_id.is_empty() {
            self.fresh_id()
        } else {
            req.member_id.to_string()
        };
        let static_id = req.instance_id.as_deref();
        let existing = static_id.and_then(|instance| self.instance_member(instance));
        if !joining && static_id.is_some() && existing != Some(id.as_str()) {
            return Err(if existing.is_some() {
                E::FencedInstanceId
            } else {
                E::UnknownMemberId
            });
        }
        if matches!(epoch, LEAVE | PARK) {
            let member = self.members.get_mut(&id).ok_or(E::UnknownMemberId)?;
            if epoch == PARK {
                member.epoch = PARK;
                member.revoking.clear();
                member.revoke_by = None;
            } else {
                self.members.remove(&id);
                self.refresh(now, topics, false);
                self.epoch += 1;
            }
            return Ok(ConsumerGroupHeartbeatResponse::default()
                .with_member_id(Some(text(&id)))
                .with_member_epoch(epoch));
        }

        let mut dirty = false;
        let replacing = joining && existing.is_some();
        if replacing {
            let old = existing.expect("static member exists").to_owned();
            if self.members[&old].epoch != PARK && self.members[&old].classic.is_none() {
                return Err(E::UnreleasedInstanceId);
            }
            if old != id && self.members.contains_key(&id) {
                return Err(E::FencedInstanceId);
            }
            let mut member = self.members.remove(&old).expect("static member exists");
            (member.epoch, member.previous) = (0, 0);
            self.members.insert(id.clone(), member);
        } else if let Some(member) = self.members.get(&id) {
            if epoch > member.epoch
                || epoch < member.epoch
                    && !(epoch == member.previous
                        && req
                            .topic_partitions
                            .as_deref()
                            .is_some_and(|p| subset(p, &member.current)))
            {
                return Err(E::FencedMemberEpoch);
            }
        } else if joining {
            self.members.insert(id.clone(), Member::new(now));
            dirty = true;
        } else {
            return Err(E::UnknownMemberId);
        }

        let full = req.rebalance_timeout_ms != -1
            && (req.subscribed_topic_names.is_some() || req.subscribed_topic_regex.is_some())
            && req.topic_partitions.is_some();
        let member = self.members.get_mut(&id).expect("known member");
        let previous = member.current.clone();
        if let Some(instance) = req.instance_id {
            member.instance = Some(instance.to_string());
        }
        if let Some(rack) = req.rack_id {
            member.rack = Some(rack.to_string());
        }
        if let Some(assignor) = req.server_assignor {
            dirty |= member.assignor.as_deref() != Some(&assignor);
            member.assignor = Some(assignor.to_string());
        }
        if let Some(names) = req.subscribed_topic_names.take() {
            let names: BTreeSet<_> = names.into_iter().map(|n| n.0.to_string()).collect();
            dirty |= member.names != names;
            member.names = names;
        }
        if req.subscribed_topic_regex.is_some()
            && member.pattern.as_ref().map(|(source, _)| source)
                != pattern.as_ref().map(|(source, _)| source)
        {
            dirty |= !member.matches.is_empty();
            member.matches.clear();
            member.pattern = pattern;
            if member.pattern.is_some() {
                self.pattern_refresh = Some(now);
            }
        }
        if req.rebalance_timeout_ms >= 0 {
            member.timeout = Duration::from_millis(req.rebalance_timeout_ms as u64);
        }
        member.client_id = client;
        member.classic = None;
        member.expires = now + SESSION;
        dirty |= self.refresh(now, topics, false);
        if self.epoch == 0 || dirty {
            self.epoch += 1;
        }
        self.update_target(topics);
        self.reconcile(&id, req.topic_partitions.as_deref(), now);
        let member = &self.members[&id];
        let parts = (joining || full || previous != member.current)
            .then(|| reply_assignment(&member.current));
        Ok(ConsumerGroupHeartbeatResponse::default()
            .with_member_id(Some(text(&id)))
            .with_member_epoch(member.epoch)
            .with_heartbeat_interval_ms(HEARTBEAT)
            .with_assignment(parts))
    }

    pub(super) fn subscribes_to(&self, topic: &str) -> bool {
        self.members
            .values()
            .any(|m| m.names.contains(topic) || m.matches.contains(topic))
    }

    pub(super) fn state_name(&self) -> &'static str {
        if self.members.is_empty() {
            "Empty"
        } else if self.epoch != self.target_epoch {
            "Assigning"
        } else if self.members.values().any(|m| {
            m.epoch != self.target_epoch || m.current != m.target || !m.revoking.is_empty()
        }) {
            "Reconciling"
        } else {
            "Stable"
        }
    }

    fn describe(
        &self,
        answer: describe::DescribedGroup,
        topics: &Topics,
        version: i16,
    ) -> describe::DescribedGroup {
        let names: BTreeMap<_, _> = topics.iter().map(|(name, (id, _))| (*id, name)).collect();
        let describe_parts = |a: &Assignment| {
            describe::Assignment::default().with_topic_partitions(
                a.iter()
                    .filter_map(|(id, p)| {
                        Some(
                            describe::TopicPartitions::default()
                                .with_topic_id(*id)
                                .with_topic_name(TopicName(text(names.get(id)?)))
                                .with_partitions(p.iter().copied().collect()),
                        )
                    })
                    .collect(),
            )
        };
        answer
            .with_group_state(text(self.state_name()))
            .with_group_epoch(self.epoch)
            .with_assignment_epoch(self.target_epoch)
            .with_assignor_name(text(self.assignor()))
            .with_members(
                self.members
                    .iter()
                    .map(|(id, m)| {
                        let mut out = describe::Member::default()
                            .with_member_id(text(id))
                            .with_member_epoch(m.epoch)
                            .with_instance_id(m.instance.as_deref().map(text))
                            .with_rack_id(m.rack.as_deref().map(text))
                            .with_client_id(m.client_id.clone())
                            .with_client_host(text("/127.0.0.1"))
                            .with_subscribed_topic_names(
                                m.names.iter().map(|n| TopicName(text(n))).collect(),
                            )
                            .with_subscribed_topic_regex(
                                m.pattern.as_ref().map(|(source, _)| text(source)),
                            )
                            .with_assignment(describe_parts(&m.current))
                            .with_target_assignment(describe_parts(&m.target));
                        if version >= 1 {
                            out.member_type = i8::from(m.classic.is_none());
                        }
                        out
                    })
                    .collect(),
            )
    }
}

fn validate(
    req: &ConsumerGroupHeartbeatRequest,
    version: i16,
) -> Result<Option<(String, Regex)>, E> {
    let blank = |x: &str| x.trim().is_empty();
    if blank(&req.group_id.0)
        || req.instance_id.as_deref().is_some_and(blank)
        || req.rack_id.as_deref().is_some_and(blank)
        || (version >= 1 || req.member_epoch != 0 && req.member_epoch != PARK)
            && blank(&req.member_id)
        || req.member_epoch < PARK
        || req.member_epoch == PARK && req.instance_id.is_none()
        || req.member_epoch == 0
            && (req.rebalance_timeout_ms == -1
                || req.topic_partitions.as_ref().is_none_or(|p| !p.is_empty())
                || req.subscribed_topic_names.is_none() && req.subscribed_topic_regex.is_none())
    {
        return Err(E::InvalidRequest);
    }
    if req
        .server_assignor
        .as_deref()
        .is_some_and(|a| !matches!(a, "range" | "uniform"))
    {
        return Err(E::UnsupportedAssignor);
    }
    req.subscribed_topic_regex
        .as_deref()
        .filter(|r| !r.is_empty())
        .map(|r| {
            Regex::new(&format!(r"\A(?:{r})\z"))
                .map(|regex| (r.to_owned(), regex))
                .map_err(|_| E::InvalidRegularExpression)
        })
        .transpose()
}

impl State {
    pub(super) fn consumer_topics(&self) -> Topics {
        self.topics
            .iter()
            .map(|(name, topic)| (name.clone(), (topic.id, topic.partitions.len() as i32)))
            .collect()
    }

    pub(in crate::kafka) fn tick_groups(&mut self) -> bool {
        let now = Instant::now();
        let topics = self
            .groups
            .values()
            .any(|g| g.consumer.is_some())
            .then(|| self.consumer_topics());
        let mut dirty = false;
        for (name, group) in &mut self.groups {
            dirty |= if let Some(consumer) = &mut group.consumer {
                let topics = topics.as_ref().expect("consumer groups exist");
                let changed = consumer.tick(now, topics);
                if changed {
                    group.downgrade(topics, true);
                }
                changed
            } else {
                let changed = group.tick();
                if changed && group.phase == super::Phase::Empty {
                    self.catalog.publish(name);
                }
                changed
            };
        }
        dirty
    }
}

impl Cluster {
    pub(in crate::kafka) fn consumer_heartbeat(
        &self,
        broker: i32,
        version: i16,
        client: StrBytes,
        req: ConsumerGroupHeartbeatRequest,
    ) -> ConsumerGroupHeartbeatResponse {
        let observed = self
            .watcher
            .as_ref()
            .map(|w| (w, req.group_id.clone(), req.instance_id.clone()));
        let respond = || {
            let pattern = validate(&req, version)?;
            let mut state = self.state();
            let name = req.group_id.0.to_string();
            if state.group_broker(&name) != broker {
                return Err(E::NotCoordinator);
            }
            let topics = state.consumer_topics();
            let now = Instant::now();
            let epoch = req.member_epoch;
            if epoch == 0 {
                let group = state.group(&name);
                if group.consumer.is_none() {
                    let mut consumer = group.upgrade(&topics, now)?;
                    let response = consumer.heartbeat(req, pattern, client, &topics, now)?;
                    group.members.clear();
                    group.announced.clear();
                    group.consumer = Some(consumer);
                    state.catalog.publish(&name);
                    return Ok(response);
                }
            }
            let group = state.groups.get_mut(&name).ok_or(E::GroupIdNotFound)?;
            let consumer = group.consumer.as_mut().ok_or(E::GroupIdNotFound)?;
            let response = consumer.heartbeat(req, pattern, client, &topics, now)?;
            if epoch == LEAVE {
                group.downgrade(&topics, true);
            }
            Ok(response)
        };
        match respond() {
            Ok(response) => {
                if let Some((watcher, group, instance)) = observed
                    && response.member_epoch > 0
                    && let Some(id) = &response.member_id
                {
                    watcher.consumer_assignment(
                        &group.0,
                        id,
                        instance.as_deref(),
                        response.member_epoch,
                    );
                }
                self.touch();
                response
            }
            Err(e) => ConsumerGroupHeartbeatResponse::default().with_error_code(e.code()),
        }
    }

    pub(in crate::kafka) fn consumer_describe(
        &self,
        broker: i32,
        version: i16,
        req: ConsumerGroupDescribeRequest,
    ) -> ConsumerGroupDescribeResponse {
        let state = self.state();
        let topics = state.consumer_topics();
        let groups = req
            .group_ids
            .into_iter()
            .map(|id| {
                let name = id.0.as_str();
                let answer = describe::DescribedGroup::default().with_group_id(id.clone());
                if state.group_broker(name) != broker {
                    return answer.with_error_code(E::NotCoordinator.code());
                }
                match state
                    .groups
                    .get(name)
                    .and_then(|group| group.consumer.as_ref())
                {
                    Some(group) => group.describe(answer, &topics, version),
                    None => answer.with_error_code(E::GroupIdNotFound.code()),
                }
            })
            .collect();
        ConsumerGroupDescribeResponse::default().with_groups(groups)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn an_empty_target_replaces_the_old_assignment() {
        let now = Instant::now();
        let topic = Uuid::from_u128(1);
        let topics = Topics::from([("t".to_owned(), (topic, 1))]);
        let mut group = ConsumerGroup::default();
        let base = ConsumerGroupHeartbeatRequest::default().with_member_id(text("a"));
        let join = base
            .clone()
            .with_member_epoch(0)
            .with_rebalance_timeout_ms(1000)
            .with_subscribed_topic_names(Some(vec![TopicName(text("t"))]))
            .with_topic_partitions(Some(Vec::new()));
        let a = group.heartbeat(join, None, text(""), &topics, now).unwrap();
        assert_eq!(a.assignment.unwrap().topic_partitions[0].partitions, [0]);
        let revoke = base
            .with_member_epoch(a.member_epoch)
            .with_subscribed_topic_names(Some(Vec::new()));
        let a = group
            .heartbeat(revoke, None, text(""), &topics, now)
            .unwrap();
        assert!(a.assignment.unwrap().topic_partitions.is_empty());
        assert_eq!(group.members["a"].revoking[&topic], BTreeSet::from([0]));
    }

    #[tokio::test(start_paused = true)]
    async fn an_expired_revocation_releases_its_partitions() {
        let now = Instant::now();
        let topic = Uuid::from_u128(1);
        let topics = Topics::from([("t".to_string(), (topic, 2))]);
        let mut group = ConsumerGroup::default();
        let beat = |id, epoch| {
            ConsumerGroupHeartbeatRequest::default()
                .with_member_id(text(id))
                .with_member_epoch(epoch)
        };
        let join = |id| {
            beat(id, 0)
                .with_rebalance_timeout_ms(1000)
                .with_server_assignor(Some(text("range")))
                .with_subscribed_topic_names(Some(vec![TopicName(text("t"))]))
                .with_topic_partitions(Some(Vec::new()))
        };
        let a = group
            .heartbeat(join("a"), None, text(""), &topics, now)
            .unwrap();
        let b = group
            .heartbeat(join("b"), None, text(""), &topics, now)
            .unwrap();
        let remains = group
            .heartbeat(beat("a", a.member_epoch), None, text(""), &topics, now)
            .unwrap();
        assert_eq!(remains.member_epoch, a.member_epoch);
        assert_eq!(group.members["a"].revoking[&topic], BTreeSet::from([1]));
        assert!(group.members["b"].current.is_empty());
        assert!(!group.tick(now + Duration::from_millis(999), &topics));
        let next = now + Duration::from_secs(1);
        assert!(group.tick(next, &topics));
        assert!(!group.members.contains_key("a"));
        let response = group
            .heartbeat(beat("b", b.member_epoch), None, text(""), &topics, next)
            .unwrap();
        assert_eq!(
            response.assignment.unwrap().topic_partitions[0].partitions,
            [0, 1]
        );
    }
}
