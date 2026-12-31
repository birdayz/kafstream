//! Translate membership, never offsets, when a group changes protocol.

use bytes::{Buf, Bytes};
use kafka_client::assignor::{Assignment as ClassicAssignment, PROTOCOL_TYPE, Subscription};
use kafka_protocol::messages::{
    HeartbeatRequest, JoinGroupRequest, JoinGroupResponse, SyncGroupRequest,
    join_group_request::JoinGroupRequestProtocol,
};

use super::super::{Group, Member as ClassicMember, Phase, refused};
use super::{
    Assignment, ConsumerGroup, Duration, E, Instant, Member, PARK, StrBytes, Topics, request, text,
};

pub(super) struct Classic {
    pub(super) session: Duration,
    protocol: StrBytes,
    metadata: Bytes,
    pub(super) join_by: Option<Instant>,
    pub(super) sync_by: Option<Instant>,
}

fn to_ids(assignment: impl IntoIterator<Item = (String, i32)>, topics: &Topics) -> Assignment {
    let mut parts = Assignment::new();
    for (name, p) in assignment {
        if let Some((id, count)) = topics.get(&name)
            && (0..*count).contains(&p)
        {
            parts.entry(*id).or_default().insert(p);
        }
    }
    parts
}

fn encode_assignment(member: &Member, old: &Classic, topics: &Topics) -> Result<Bytes, E> {
    let names: std::collections::BTreeMap<_, _> =
        topics.iter().map(|(name, (id, _))| (id, name)).collect();
    let partitions = member
        .current
        .iter()
        .flat_map(|(id, p)| {
            names
                .get(id)
                .into_iter()
                .flat_map(move |name| p.iter().map(move |part| ((*name).to_string(), *part)))
        })
        .collect();
    let mut version = old.metadata.clone();
    if version.len() < 2 {
        return Err(E::InconsistentGroupProtocol);
    }
    ClassicAssignment {
        partitions,
        user_data: None,
    }
    .encode_version(version.get_i16())
    .map_err(|_| E::UnknownServerError)
}

impl Group {
    pub(super) fn upgrade(&mut self, topics: &Topics, now: Instant) -> Result<ConsumerGroup, E> {
        if !self.members.is_empty() && self.protocol_type.as_str() != PROTOCOL_TYPE {
            return Err(E::GroupIdNotFound);
        }
        let mut next = ConsumerGroup {
            epoch: self.generation,
            target_epoch: self.generation,
            ..Default::default()
        };
        let mut claimed = std::collections::BTreeSet::new();
        for (id, old) in &self.members {
            let metadata = old.metadata(self.protocol_name.as_ref());
            let subscription =
                Subscription::decode(metadata.clone()).map_err(|_| E::GroupIdNotFound)?;
            let protocol = self.protocol_name.clone().ok_or(E::GroupIdNotFound)?;
            let current = if old.assignment.is_empty() {
                Assignment::new()
            } else {
                let decoded = ClassicAssignment::decode(old.assignment.clone())
                    .map_err(|_| E::GroupIdNotFound)?;
                if decoded.user_data.is_some_and(|data| !data.is_empty()) {
                    return Err(E::GroupIdNotFound);
                }
                to_ids(decoded.partitions, topics)
            };
            for (topic, p) in &current {
                if p.iter()
                    .any(|partition| !claimed.insert((*topic, *partition)))
                {
                    return Err(E::GroupIdNotFound);
                }
            }
            let timeout = old.session_timeout;
            next.members.insert(
                id.clone(),
                Member {
                    instance: old.instance.clone(),
                    rack: subscription.rack,
                    client_id: old.client_id.clone(),
                    names: subscription.topics.into_iter().collect(),
                    epoch: self.generation,
                    previous: self.generation,
                    timeout: old.rebalance_timeout,
                    expires: now + timeout,
                    target: current.clone(),
                    current,
                    classic: Some(Classic {
                        session: timeout,
                        protocol,
                        metadata,
                        join_by: None,
                        sync_by: None,
                    }),
                    ..Member::new(now)
                },
            );
        }
        next.refresh(now, topics, false);
        Ok(next)
    }

    pub(in crate::kafka::group) fn downgrade(&mut self, topics: &Topics, rebalance: bool) {
        let Some(consumer) = &self.consumer else {
            return;
        };
        if consumer.members.is_empty() || consumer.members.values().any(|m| m.classic.is_none()) {
            return;
        }
        let now = Instant::now();
        let members = consumer
            .members
            .iter()
            .map(|(id, m)| {
                let old = m.classic.as_ref().expect("all members are classic");
                let assignment = encode_assignment(m, old, topics)?;
                Ok((
                    id.clone(),
                    ClassicMember {
                        instance: m.instance.clone(),
                        session_timeout: old.session,
                        rebalance_timeout: m.timeout,
                        protocols: vec![
                            JoinGroupRequestProtocol::default()
                                .with_name(old.protocol.clone())
                                .with_metadata(old.metadata.clone()),
                        ],
                        client_id: m.client_id.clone(),
                        seen: now,
                        waiting: None,
                        assignment,
                    },
                ))
            })
            .collect::<Result<std::collections::BTreeMap<_, _>, E>>();
        let Ok(members) = members else { return };
        self.phase = Phase::Stable;
        self.deadline = None;
        self.generation = consumer.epoch;
        self.protocol_type = text(PROTOCOL_TYPE);
        self.leader = members.keys().next().cloned().unwrap_or_default();
        self.members = members;
        self.protocol_name = self.select_protocol();
        self.consumer = None;
        if rebalance {
            self.rebalance(now);
        }
    }
}

impl ConsumerGroup {
    pub(in crate::kafka::group) fn empty(&self) -> bool {
        self.members.is_empty()
    }

    pub(in crate::kafka::group) fn join_classic(
        &mut self,
        req: JoinGroupRequest,
        version: i16,
        client: StrBytes,
        topics: &Topics,
    ) -> (JoinGroupResponse, Option<bool>) {
        let known = !req.member_id.is_empty();
        let id = if known {
            req.member_id.to_string()
        } else {
            self.fresh_id()
        };
        let do_join = || {
            let first = req.protocols.first().ok_or(E::InconsistentGroupProtocol)?;
            if req.protocol_type.as_str() != PROTOCOL_TYPE
                || !self.members.values().all(|m| {
                    m.classic
                        .as_ref()
                        .is_none_or(|old| req.protocols.iter().any(|p| p.name == old.protocol))
                })
            {
                return Err(E::InconsistentGroupProtocol);
            }
            if !known && req.group_instance_id.is_none() && version >= 4 {
                return Err(E::MemberIdRequired);
            }
            let subscription = Subscription::decode(first.metadata.clone())
                .map_err(|_| E::InconsistentGroupProtocol)?;
            let old = if let Some(instance) = req.group_instance_id.as_deref() {
                let old = self.instance_member(instance).map(str::to_owned);
                if known && old.as_deref() != Some(&id) {
                    return Err(if old.is_some() {
                        E::FencedInstanceId
                    } else {
                        E::UnknownMemberId
                    });
                }
                old
            } else {
                None
            };
            let was_modern = old
                .as_ref()
                .is_some_and(|old| self.members[old].classic.is_none());
            let now = Instant::now();
            if let Some(old) = old.filter(|old| old != &id) {
                if self.members.contains_key(&id) {
                    return Err(E::FencedInstanceId);
                }
                let mut m = self.members.remove(&old).expect("static member exists");
                (m.epoch, m.previous) = (0, 0);
                self.members.insert(id.clone(), m);
            }
            let is_new = !self.members.contains_key(&id);
            let m = self
                .members
                .entry(id.clone())
                .or_insert_with(|| Member::new(now));
            let names = subscription.topics.into_iter().collect();
            let mut dirty = is_new || m.names != names;
            m.instance = req.group_instance_id.as_deref().map(str::to_owned);
            m.rack = subscription.rack;
            m.client_id = client;
            m.names = names;
            m.pattern = None;
            m.matches.clear();
            m.timeout = Duration::from_millis(req.rebalance_timeout_ms.max(0) as u64);
            let session = Duration::from_millis(req.session_timeout_ms.max(0) as u64);
            m.expires = now + session;
            m.classic = Some(Classic {
                session,
                protocol: first.name.clone(),
                metadata: first.metadata.clone(),
                join_by: None,
                sync_by: Some(now + m.timeout),
            });
            dirty |= self.refresh(now, topics, false);
            if dirty {
                self.epoch += 1;
            }
            self.update_target(topics);
            let owned = to_ids(subscription.owned, topics)
                .into_iter()
                .map(|(id, p)| {
                    request::TopicPartitions::default()
                        .with_topic_id(id)
                        .with_partitions(p.into_iter().collect())
                })
                .collect::<Vec<_>>();
            self.reconcile(&id, Some(&owned), now);
            let generation = self.members[&id].epoch;
            let downgrade = was_modern && self.members.values().all(|m| m.classic.is_some());
            let response = JoinGroupResponse::default()
                .with_member_id(text(&id))
                .with_generation_id(generation)
                .with_protocol_type(Some(text(PROTOCOL_TYPE)))
                .with_protocol_name(Some(first.name.clone()));
            Ok((response, downgrade.then_some(dirty)))
        };
        do_join().unwrap_or_else(|e| (refused(e, &id, version), None))
    }

    fn classic_member(
        &mut self,
        id: &str,
        instance: Option<&str>,
        generation: i32,
    ) -> Result<&mut Member, E> {
        if let Some(instance) = instance {
            match self.instance_member(instance) {
                Some(found) if found != id => return Err(E::FencedInstanceId),
                None => return Err(E::UnknownMemberId),
                _ => {}
            }
        }
        let m = self.members.get_mut(id).ok_or(E::UnknownMemberId)?;
        if m.classic.is_none() {
            return Err(E::UnknownMemberId);
        }
        if m.epoch != generation {
            return Err(E::IllegalGeneration);
        }
        Ok(m)
    }

    pub(in crate::kafka::group) fn heartbeat_classic(
        &mut self,
        req: &HeartbeatRequest,
    ) -> Result<(), E> {
        let id = req.member_id.as_str();
        let epoch = self.epoch;
        let ready = self.members.get(id).is_some_and(|m| {
            m.target.iter().any(|(topic, want)| {
                want.iter().any(|p| {
                    !m.current.get(topic).is_some_and(|parts| parts.contains(p))
                        && !self.members.iter().any(|(other, other_member)| {
                            other != id
                                && [&other_member.current, &other_member.revoking]
                                    .iter()
                                    .any(|a| a.get(topic).is_some_and(|p2| p2.contains(p)))
                        })
                })
            })
        });
        let member =
            self.classic_member(id, req.group_instance_id.as_deref(), req.generation_id)?;
        let classic = member.classic.as_mut().expect("classic member checked");
        let now = Instant::now();
        member.expires = now + classic.session;
        if member.epoch < epoch || !member.revoking.is_empty() || ready {
            classic.join_by.get_or_insert(now + member.timeout);
            Err(E::RebalanceInProgress)
        } else {
            Ok(())
        }
    }

    pub(in crate::kafka::group) fn sync_classic(
        &mut self,
        req: &SyncGroupRequest,
        topics: &Topics,
    ) -> Result<Bytes, E> {
        let epoch = self.epoch;
        let member = self.classic_member(
            &req.member_id,
            req.group_instance_id.as_deref(),
            req.generation_id,
        )?;
        let classic = member.classic.as_mut().expect("classic member checked");
        if req
            .protocol_type
            .as_ref()
            .is_some_and(|p| p.as_str() != PROTOCOL_TYPE)
            || req
                .protocol_name
                .as_ref()
                .is_some_and(|p| *p != classic.protocol)
        {
            return Err(E::InconsistentGroupProtocol);
        }
        let now = Instant::now();
        if member.epoch < epoch && member.revoking.is_empty() {
            classic.join_by.get_or_insert(now + member.timeout);
            return Err(E::RebalanceInProgress);
        }
        classic.sync_by = None;
        member.expires = now + classic.session;
        encode_assignment(
            member,
            member.classic.as_ref().expect("classic member checked"),
            topics,
        )
    }

    pub(in crate::kafka::group) fn leave_classic(&mut self, id: &str) -> Result<(), E> {
        let member = self.members.get(id).ok_or(E::UnknownMemberId)?;
        if member.epoch == PARK || member.classic.is_none() {
            return Err(E::UnknownMemberId);
        }
        self.members.remove(id);
        self.epoch += 1;
        Ok(())
    }
}
