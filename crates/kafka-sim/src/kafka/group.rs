//! The group coordinator, for the classic protocol.

use std::collections::BTreeMap;
use std::time::Duration;

use bytes::Bytes;
use kafka_protocol::error::ResponseError as E;
use kafka_protocol::messages::join_group_response::JoinGroupResponseMember;
use kafka_protocol::messages::{
    HeartbeatRequest, JoinGroupRequest, JoinGroupResponse, SyncGroupRequest,
};
use kafka_protocol::protocol::StrBytes;
use tokio::time::Instant;

use super::Cluster;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Phase {
    #[default]
    Empty,
    /// Waits for all members to join.
    Joining,
    /// Waits for the assignment of the leader.
    Syncing,
    Stable,
}

pub struct Member {
    instance: Option<String>,
    session_timeout: Duration,
    rebalance_timeout: Duration,
    metadata: Bytes,
    protocol: StrBytes,
    seen: Instant,
    /// Has joined, and waits for the others.
    waiting: bool,
    assignment: Bytes,
}

/// Topic and partition.
type Of = (String, i32);

#[derive(Default)]
pub struct Group {
    phase: Phase,
    generation: i32,
    leader: String,
    members: BTreeMap<String, Member>,
    /// IDs that were given to members that have to join again with them.
    announced: Vec<String>,
    deadline: Option<Instant>,
    next_member: u64,
    pub offsets: BTreeMap<Of, (i64, String)>,
    /// Of open transactions, by producer.
    pending: BTreeMap<i64, BTreeMap<Of, (i64, String)>>,
    epochs: BTreeMap<i64, i16>,
}

impl Group {
    pub fn txn_commit(
        &mut self,
        producer: (i64, i16),
        of: Of,
        offset: (i64, String),
    ) -> Result<(), E> {
        let epoch = self.epochs.entry(producer.0).or_insert(producer.1);
        if producer.1 < *epoch {
            return Err(E::InvalidProducerEpoch);
        }
        *epoch = producer.1;
        self.pending
            .entry(producer.0)
            .or_default()
            .insert(of, offset);
        Ok(())
    }

    pub fn end_txn(&mut self, producer_id: i64, epoch: i16, commit: bool) {
        let known = self.epochs.entry(producer_id).or_insert(epoch);
        *known = epoch.max(*known);
        let pending = self.pending.remove(&producer_id).unwrap_or_default();
        if commit {
            self.offsets.extend(pending);
        }
    }

    pub(super) fn pending_offsets(
        &self,
        producer: i64,
    ) -> impl Iterator<Item = (&Of, &(i64, String))> {
        self.pending.get(&producer).into_iter().flatten()
    }

    pub(super) fn remove_topic(&mut self, topic: &str) {
        let keep = |(name, _): &Of| name != topic;
        self.offsets.retain(|of, _| keep(of));
        for offsets in self.pending.values_mut() {
            offsets.retain(|of, _| keep(of));
        }
        self.pending.retain(|_, p| !p.is_empty());
    }

    pub fn is_pending(&self, of: &Of) -> bool {
        self.pending.values().any(|p| p.contains_key(of))
    }

    fn rebalance(&mut self) {
        if self.phase == Phase::Joining {
            return;
        }
        self.phase = Phase::Joining;
        self.members.values_mut().for_each(|m| m.waiting = false);
        let longest = self.members.values().map(|m| m.rebalance_timeout).max();
        // An empty group waits a moment for others to come.
        let wait = longest.unwrap_or(Duration::from_millis(300));
        self.deadline = Some(Instant::now() + wait);
    }

    /// Goes on when everybody has joined or time is up. Returns whether something has changed.
    pub fn tick(&mut self) -> bool {
        let now = Instant::now();
        let before = self.members.len();
        let gone = |m: &Member| !m.waiting && now - m.seen > m.session_timeout;
        self.members.retain(|_, m| !gone(m));
        let mut changed = self.members.len() < before;
        if changed && self.phase != Phase::Empty {
            self.rebalance();
        }
        let late = self.deadline.is_some_and(|d| d <= now);
        if self.phase == Phase::Joining && (late || self.members.values().all(|m| m.waiting)) {
            self.members.retain(|_, m| m.waiting);
            self.generation += 1;
            self.deadline = None;
            if !self.members.contains_key(&self.leader) {
                self.leader = self.members.keys().next().cloned().unwrap_or_default();
            }
            self.phase = match self.members.is_empty() {
                true => Phase::Empty,
                false => Phase::Syncing,
            };
            for m in self.members.values_mut() {
                (m.waiting, m.seen) = (false, now);
                m.assignment = Bytes::new();
            }
            changed = true;
        }
        changed
    }

    fn check(&mut self, member: &str, instance: Option<&str>, generation: i32) -> Result<(), E> {
        if let Some(m) = self.members.get_mut(member) {
            m.seen = Instant::now();
            return match generation == self.generation {
                true => Ok(()),
                false => Err(E::IllegalGeneration),
            };
        }
        // Somebody else has joined with the same instance ID.
        let taken = instance.is_some_and(|i| {
            self.members
                .values()
                .any(|m| m.instance.as_deref() == Some(i))
        });
        Err(if taken {
            E::FencedInstanceId
        } else {
            E::UnknownMemberId
        })
    }

    fn joined(&self, id: &str, leader: &str) -> JoinGroupResponse {
        let m = &self.members[id];
        let mut members = Vec::new();
        if id == leader {
            for (id, m) in &self.members {
                let member = JoinGroupResponseMember::default()
                    .with_member_id(StrBytes::from_string(id.clone()))
                    .with_group_instance_id(m.instance.clone().map(StrBytes::from_string))
                    .with_metadata(m.metadata.clone());
                members.push(member);
            }
        }
        JoinGroupResponse::default()
            .with_generation_id(self.generation)
            .with_protocol_name(Some(m.protocol.clone()))
            .with_leader(StrBytes::from_string(leader.to_string()))
            .with_member_id(StrBytes::from_string(id.to_string()))
            .with_members(members)
    }
}

fn refused(e: E, member: &str) -> JoinGroupResponse {
    JoinGroupResponse::default()
        .with_error_code(e.code())
        .with_generation_id(-1)
        .with_member_id(StrBytes::from_string(member.to_string()))
}

impl Cluster {
    pub async fn join(
        &self,
        broker: i32,
        version: i16,
        req: JoinGroupRequest,
    ) -> JoinGroupResponse {
        let name = req.group_id.0.to_string();
        let instance = req.group_instance_id.as_ref().map(|i| i.to_string());
        let mut id = req.member_id.to_string();
        {
            let mut state = self.state();
            if state.group_broker(&name) != broker {
                return refused(E::NotCoordinator, &id);
            }
            let group = state.group(&name);
            if req.session_timeout_ms < 1000 {
                return refused(E::InvalidSessionTimeout, &id);
            }
            let same = |m: &Member| req.protocols.iter().any(|p| p.name == m.protocol);
            if !group.members.values().all(same) {
                return refused(E::InconsistentGroupProtocol, &id);
            }
            let mut quiet = None;
            if id.is_empty() {
                group.next_member += 1;
                id = format!("member-{}", group.next_member);
                let same = |m: &&String| group.members[*m].instance == instance;
                let before = instance
                    .as_ref()
                    .and_then(|_| group.members.keys().find(same));
                if let Some(before) = before.cloned() {
                    // The same instance is back.
                    let mut m = group.members.remove(&before).expect("just found");
                    m.seen = Instant::now();
                    group.members.insert(id.clone(), m);
                    if group.phase == Phase::Stable {
                        quiet = Some(before.clone());
                    }
                    if group.leader == before {
                        group.leader = id.clone();
                    }
                } else if instance.is_none() && version >= 4 {
                    group.announced.push(id.clone());
                    return refused(E::MemberIdRequired, &id);
                }
            } else if let Some(i) = group.announced.iter().position(|a| *a == id) {
                group.announced.remove(i);
            } else if let Err(e @ (E::UnknownMemberId | E::FencedInstanceId)) =
                group.check(&id, instance.as_deref(), group.generation)
            {
                return refused(e, &id);
            }
            if let Some(before) = quiet {
                // It gets its old assignment. Naming its old self as the leader keeps it from assigning.
                let leader = if group.leader == id {
                    before
                } else {
                    group.leader.clone()
                };
                self.log(format_args!("group {name}: {id} is back"));
                return state.group(&name).joined(&id, &leader);
            }
            group.rebalance();
            let Some(protocol) = req.protocols.first() else {
                return refused(E::InconsistentGroupProtocol, &id);
            };
            let member = Member {
                instance,
                session_timeout: Duration::from_millis(req.session_timeout_ms as u64),
                rebalance_timeout: Duration::from_millis(req.rebalance_timeout_ms as u64),
                metadata: protocol.metadata.clone(),
                protocol: protocol.name.clone(),
                seen: Instant::now(),
                waiting: true,
                assignment: Bytes::new(),
            };
            group.members.insert(id.clone(), member);
        }
        self.touch();
        let done = self.wait_until(|state| {
            let group = state.group(&name);
            let waiting = group.members.get(&id).map(|m| m.waiting);
            match (waiting, group.phase) {
                (None, _) => Some(refused(E::UnknownMemberId, &id)),
                (Some(false), Phase::Syncing | Phase::Stable) => {
                    Some(group.joined(&id, &group.leader))
                }
                // The next rebalance has begun already.
                (Some(false), _) => Some(refused(E::RebalanceInProgress, &id)),
                (Some(true), _) => None,
            }
        });
        done.await
    }

    pub async fn sync(&self, broker: i32, req: SyncGroupRequest) -> Result<Bytes, E> {
        let name = req.group_id.0.to_string();
        let id = req.member_id.to_string();
        let instance = req.group_instance_id.as_ref().map(|i| i.to_string());
        {
            let mut state = self.state();
            if state.group_broker(&name) != broker {
                return Err(E::NotCoordinator);
            }
            let group = state.group(&name);
            group.check(&id, instance.as_deref(), req.generation_id)?;
            if group.phase == Phase::Joining {
                return Err(E::RebalanceInProgress);
            }
            if group.phase == Phase::Syncing && group.leader == id {
                for a in &req.assignments {
                    if let Some(m) = group.members.get_mut(&a.member_id.to_string()) {
                        m.assignment = a.assignment.clone();
                    }
                }
                group.phase = Phase::Stable;
                let (generation, members) = (group.generation, group.members.len());
                self.log(format_args!(
                    "group {name}: generation {generation}, {members} members"
                ));
            }
        }
        self.touch();
        let done = self.wait_until(|state| {
            let group = state.group(&name);
            if let Err(e) = group.check(&id, instance.as_deref(), req.generation_id) {
                return Some(Err(e));
            }
            match group.phase {
                Phase::Stable => Some(Ok(group.members[&id].assignment.clone())),
                Phase::Syncing => None,
                _ => Some(Err(E::RebalanceInProgress)),
            }
        });
        done.await
    }

    pub fn heartbeat(&self, broker: i32, req: &HeartbeatRequest) -> Result<(), E> {
        let name = req.group_id.0.to_string();
        let mut state = self.state();
        if state.group_broker(&name) != broker {
            return Err(E::NotCoordinator);
        }
        let group = state.group(&name);
        let instance = req.group_instance_id.as_ref().map(|i| i.to_string());
        group.check(&req.member_id, instance.as_deref(), req.generation_id)?;
        match group.phase {
            Phase::Joining => Err(E::RebalanceInProgress),
            _ => Ok(()),
        }
    }

    pub fn leave(&self, group: &str, member: &str) -> Result<(), E> {
        let mut state = self.state();
        let g = state.group(group);
        g.members.remove(member).ok_or(E::UnknownMemberId)?;
        g.rebalance();
        drop(state);
        self.log(format_args!("group {group}: {member} leaves"));
        self.touch();
        Ok(())
    }
}
