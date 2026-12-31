//! The group coordinator, for the classic protocol.

mod administration;
mod consumer;
mod coordinator;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use bytes::Bytes;
use kafka_protocol::error::ResponseError as E;
use kafka_protocol::messages::join_group_request::JoinGroupRequestProtocol;
use kafka_protocol::messages::join_group_response::JoinGroupResponseMember;
use kafka_protocol::messages::leave_group_request::MemberIdentity;
use kafka_protocol::messages::leave_group_response::MemberResponse;
use kafka_protocol::messages::{
    HeartbeatRequest, JoinGroupRequest, JoinGroupResponse, LeaveGroupRequest, LeaveGroupResponse,
    SyncGroupRequest, SyncGroupResponse,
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

#[derive(Debug)]
enum Displaced {
    SameMember,
    StaticReplacement,
}

pub struct Member {
    instance: Option<String>,
    session_timeout: Duration,
    rebalance_timeout: Duration,
    protocols: Vec<JoinGroupRequestProtocol>,
    client_id: StrBytes,
    seen: Instant,
    /// Has joined, and waits for the others.
    waiting: Option<Arc<OnceLock<Displaced>>>,
    assignment: Bytes,
}

/// Topic and partition.
type Of = (String, i32);

#[derive(Clone)]
pub(super) struct StoredOffset {
    pub value: (i64, String),
    pub leader_epoch: i32,
    order: u64,
}

/// Group coordinator writes see the live map. Describe and List read its committed snapshot.
#[derive(Default)]
pub(super) struct Catalog {
    unpublished: BTreeMap<u32, PendingGroups>,
}

#[derive(Default)]
struct PendingGroups {
    names: BTreeSet<String>,
    flush: Option<Instant>,
}

impl PendingGroups {
    fn published(&self, now: Instant) -> bool {
        self.flush.is_some_and(|deadline| deadline <= now)
    }
}

impl Catalog {
    // GroupCoordinatorService.partitionFor with the default __consumer_offsets partition count.
    fn shard(name: &str) -> u32 {
        let hash = name.encode_utf16().fold(0u32, |hash, c| {
            hash.wrapping_mul(31).wrapping_add(u32::from(c))
        });
        (hash & 0x7fff_ffff) % 50
    }

    pub(super) fn register(&mut self, name: &str, group: &mut Group, join: bool) {
        if group.known() {
            return;
        }
        group.registered = true;
        let now = Instant::now();
        let batch = self.unpublished.entry(Self::shard(name)).or_default();
        if batch.published(now) {
            *batch = PendingGroups::default();
        }
        batch.names.insert(name.to_owned());
        if join {
            // Join queues empty group metadata but can reply before the coordinator flushes it.
            batch.flush.get_or_insert(now + Duration::from_millis(5));
        }
    }

    pub(super) fn publish(&mut self, name: &str) {
        if !self.unpublished.is_empty() {
            self.unpublished.remove(&Self::shard(name));
        }
    }

    fn visible(&self, name: &str) -> bool {
        !self
            .unpublished
            .get(&Self::shard(name))
            .is_some_and(|batch| batch.names.contains(name) && !batch.published(Instant::now()))
    }
}

#[derive(Default)]
pub struct Group {
    phase: Phase,
    consumer: Option<consumer::ConsumerGroup>,
    generation: i32,
    leader: String,
    protocol_type: StrBytes,
    protocol_name: Option<StrBytes>,
    members: BTreeMap<String, Member>,
    /// IDs that were given to members that have to join again before their session expires.
    announced: BTreeMap<String, Instant>,
    /// An operation created group metadata even if no member has joined yet.
    registered: bool,
    deadline: Option<Instant>,
    initial_join: bool,
    next_member: u64,
    pub(super) offsets: BTreeMap<Of, StoredOffset>,
    /// Of open transactions, by producer.
    pending: BTreeMap<i64, BTreeMap<Of, StoredOffset>>,
    offset_order: u64,
    epochs: BTreeMap<i64, i16>,
    /// Redpanda validates staged offsets against the group-local enrollment until the marker.
    redpanda_enrolled: BTreeMap<i64, i16>,
}

impl Group {
    pub fn txn_commit(
        &mut self,
        producer: (i64, i16),
        of: Of,
        offset: (i64, String),
        leader_epoch: i32,
    ) -> Result<(), E> {
        let epoch = self.epochs.entry(producer.0).or_insert(producer.1);
        if producer.1 < *epoch {
            return Err(E::InvalidProducerEpoch);
        }
        *epoch = producer.1;
        let write = self.new_offset(offset, leader_epoch);
        self.pending
            .entry(producer.0)
            .or_default()
            .insert(of, write);
        Ok(())
    }

    pub fn end_txn(&mut self, producer_id: i64, epoch: i16, commit: bool, overwrite_newer: bool) {
        if overwrite_newer
            && self
                .redpanda_enrolled
                .get(&producer_id)
                .is_some_and(|known| *known <= epoch)
        {
            self.redpanda_enrolled.remove(&producer_id);
        }
        let known = self.epochs.entry(producer_id).or_insert(epoch);
        *known = epoch.max(*known);
        let pending = self.pending.remove(&producer_id).unwrap_or_default();
        if commit {
            for (of, write) in pending {
                if self.marker_replaces(&of, &write, overwrite_newer) {
                    self.offsets.insert(of, write);
                }
            }
        }
    }

    pub(super) fn pending_offsets(
        &self,
        producer: i64,
        overwrite_newer: bool,
    ) -> impl Iterator<Item = (&Of, &(i64, String))> {
        self.pending
            .get(&producer)
            .into_iter()
            .flatten()
            .filter(move |(of, write)| self.marker_replaces(of, write, overwrite_newer))
            .map(|(of, write)| (of, &write.value))
    }

    fn marker_replaces(&self, of: &Of, write: &StoredOffset, overwrite_newer: bool) -> bool {
        overwrite_newer
            || self
                .offsets
                .get(of)
                .is_none_or(|old| old.order < write.order)
    }

    fn new_offset(&mut self, value: (i64, String), leader_epoch: i32) -> StoredOffset {
        self.offset_order += 1;
        StoredOffset {
            value,
            leader_epoch,
            order: self.offset_order,
        }
    }

    pub(super) fn commit_offset(&mut self, of: Of, value: (i64, String), leader_epoch: i32) {
        let write = self.new_offset(value, leader_epoch);
        self.offsets.insert(of, write);
    }

    pub(super) fn forget_offset(&mut self, of: &Of, keep_pending: bool) {
        self.offsets.remove(of);
        if keep_pending {
            return;
        }
        for offsets in self.pending.values_mut() {
            offsets.remove(of);
        }
        self.pending.retain(|_, p| !p.is_empty());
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

    fn rebalance(&mut self, now: Instant) {
        if self.phase == Phase::Joining {
            return;
        }
        self.initial_join = self.phase == Phase::Empty;
        let wait = if self.initial_join {
            // Same initial delay as the real broker used by the conformance tests.
            Duration::ZERO
        } else {
            self.rebalance_timeout()
        };
        self.phase = Phase::Joining;
        self.members.values_mut().for_each(|m| m.waiting = None);
        self.deadline = Some(now + wait);
    }

    fn rebalance_timeout(&self) -> Duration {
        self.members
            .values()
            .map(|member| member.rebalance_timeout)
            .max()
            .unwrap_or_default()
    }

    fn supports_protocol(&self, name: &StrBytes) -> bool {
        self.members
            .values()
            .all(|member| member.protocols.iter().any(|p| p.name == *name))
    }

    fn accepts_protocols(&self, req: &JoinGroupRequest) -> bool {
        if self.phase == Phase::Empty {
            return !req.protocol_type.is_empty() && !req.protocols.is_empty();
        }
        self.protocol_type == req.protocol_type
            && req
                .protocols
                .iter()
                .any(|p| self.supports_protocol(&p.name))
    }

    fn select_protocol(&self) -> Option<StrBytes> {
        let mut votes = BTreeMap::<&str, (usize, &StrBytes)>::new();
        for member in self.members.values() {
            if let Some(p) = member
                .protocols
                .iter()
                .find(|p| self.supports_protocol(&p.name))
            {
                votes.entry(&p.name).or_insert((0, &p.name)).0 += 1;
            }
        }
        // BTreeMap gives equal votes a reproducible tie-break by name.
        votes
            .into_values()
            .max_by_key(|(count, _)| *count)
            .map(|(_, p)| p.clone())
    }

    /// Goes on when everybody has joined or time is up. Returns whether something has changed.
    pub fn tick(&mut self) -> bool {
        let now = Instant::now();
        let before = self.members.len();
        self.members
            .retain(|_, m| m.waiting.is_some() || now - m.seen < m.session_timeout);
        let changed = self.members.len() < before;
        if changed && self.phase != Phase::Empty {
            self.rebalance(now);
        }
        self.announced.retain(|_, deadline| *deadline > now);
        let late = self.deadline.is_some_and(|d| d <= now);
        self.finish_join(now, late) || changed
    }

    fn finish_join(&mut self, now: Instant, late: bool) -> bool {
        let ready = self.announced.is_empty() && self.members.values().all(|m| m.waiting.is_some());
        if self.phase != Phase::Joining || !(late || ready) {
            return false;
        }
        self.members
            .retain(|_, m| m.waiting.is_some() || m.instance.is_some());
        if !self
            .members
            .get(&self.leader)
            .is_some_and(|member| member.waiting.is_some())
        {
            self.leader = self
                .members
                .iter()
                .find(|(_, m)| m.waiting.is_some())
                .map_or_else(String::new, |(id, _)| id.clone());
        }
        if self.leader.is_empty() && !self.members.is_empty() {
            // Nonresponsive static members remain until the session expires.
            self.deadline = Some(now + self.rebalance_timeout());
            return false;
        }
        self.generation += 1;
        self.deadline = None;
        self.protocol_name = self.select_protocol();
        self.phase = if self.members.is_empty() {
            Phase::Empty
        } else {
            Phase::Syncing
        };
        for m in self.members.values_mut() {
            if m.waiting.take().is_some() {
                m.seen = now;
            }
            m.assignment = Bytes::new();
        }
        true
    }

    fn static_member(&self, instance: &str) -> Option<&str> {
        self.members
            .iter()
            .find_map(|(id, m)| (m.instance.as_deref() == Some(instance)).then_some(id.as_str()))
    }

    fn validate_member(&self, member: &str, instance: Option<&str>) -> Result<(), E> {
        if let Some(instance) = instance {
            let known = self.static_member(instance).ok_or(E::UnknownMemberId)?;
            if known != member {
                return Err(E::FencedInstanceId);
            }
        }
        if !self.members.contains_key(member) {
            return Err(E::UnknownMemberId);
        }
        Ok(())
    }

    fn check(&self, member: &str, instance: Option<&str>, generation: i32) -> Result<(), E> {
        self.validate_member(member, instance)?;
        if generation != self.generation {
            return Err(E::IllegalGeneration);
        }
        Ok(())
    }

    pub(super) fn member_generation(&self, id: &str, instance: Option<&str>) -> Option<i32> {
        match &self.consumer {
            Some(consumer) => consumer.member_epoch(id, instance),
            None => Some(self.generation),
        }
    }

    pub(super) fn validate_txn_commit(
        &self,
        member: &str,
        instance: Option<&str>,
        generation: i32,
        version: i16,
    ) -> Result<(), E> {
        if let Some(consumer) = &self.consumer {
            return consumer.validate_commit(member, instance, generation, true, version);
        }
        if generation < 0
            && (self.phase == Phase::Empty || (member.is_empty() && instance.is_none()))
        {
            return Ok(());
        }
        self.check(member, instance, generation)
    }

    pub(super) fn may_enlist_redpanda_txn(&self) -> Result<(), E> {
        if self.phase == Phase::Syncing {
            return Err(E::ConcurrentTransactions);
        }
        Ok(())
    }

    pub(super) fn enlist_redpanda_producer(&mut self, (id, epoch): (i64, i16)) {
        self.registered = true;
        self.redpanda_enrolled.insert(id, epoch);
    }

    pub(super) fn verify_redpanda_producer(&self, (id, epoch): (i64, i16)) -> Result<(), E> {
        if self.redpanda_enrolled.get(&id) != Some(&epoch) {
            return Err(E::InvalidProducerEpoch);
        }
        Ok(())
    }

    fn validate_commit(
        &mut self,
        member: &str,
        instance: Option<&str>,
        generation: i32,
        version: i16,
    ) -> Result<(), E> {
        if let Some(consumer) = &self.consumer {
            return consumer.validate_commit(member, instance, generation, false, version);
        }
        if generation < 0 && self.phase == Phase::Empty {
            return Ok(());
        }
        self.check(member, instance, generation)?;
        if self.phase == Phase::Syncing {
            return Err(E::RebalanceInProgress);
        }
        self.members.get_mut(member).expect("validated member").seen = Instant::now();
        Ok(())
    }

    fn joined(&self, id: &str, leader: &str, version: i16) -> JoinGroupResponse {
        let mut members = Vec::new();
        if id == leader {
            for (id, m) in &self.members {
                let member = JoinGroupResponseMember::default()
                    .with_member_id(StrBytes::from_string(id.clone()))
                    .with_group_instance_id(m.instance.clone().map(StrBytes::from_string))
                    .with_metadata(m.metadata(self.protocol_name.as_ref()));
                members.push(member);
            }
        }
        JoinGroupResponse::default()
            .with_generation_id(self.generation)
            .with_protocol_type(Some(self.protocol_type.clone()))
            .with_protocol_name(protocol_name(self.protocol_name.clone(), version))
            .with_leader(StrBytes::from_string(leader.to_string()))
            .with_member_id(StrBytes::from_string(id.to_string()))
            .with_members(members)
    }

    /// Returns whether a live member (rather than an announced ID) was removed.
    fn remove_member(&mut self, member: &MemberIdentity, now: Instant) -> Result<bool, E> {
        let id = member.member_id.as_str();
        let instance = member.group_instance_id.as_deref();
        let id = if id.is_empty() {
            instance
                .and_then(|instance| self.static_member(instance))
                .ok_or(E::UnknownMemberId)?
                .to_owned()
        } else if self
            .announced
            .remove(id)
            .is_some_and(|deadline| deadline > now)
        {
            return Ok(false);
        } else {
            self.validate_member(id, instance)?;
            id.to_owned()
        };
        self.members.remove(&id);
        Ok(true)
    }
}

impl Member {
    fn metadata(&self, protocol: Option<&StrBytes>) -> Bytes {
        self.protocols
            .iter()
            .find(|p| Some(&p.name) == protocol)
            .map_or_else(Bytes::new, |p| p.metadata.clone())
    }
}

/// The wire field is non-nullable below v7, and Kafka normalizes an empty name to null from v7.
fn protocol_name(name: Option<StrBytes>, version: i16) -> Option<StrBytes> {
    if version < 7 {
        Some(name.unwrap_or_default())
    } else {
        name.filter(|name| !name.is_empty())
    }
}

fn refused(e: E, member: &str, version: i16) -> JoinGroupResponse {
    JoinGroupResponse::default()
        .with_error_code(e.code())
        .with_generation_id(-1)
        .with_protocol_name(protocol_name(None, version))
        .with_member_id(StrBytes::from_string(member.to_string()))
}

impl Cluster {
    pub(super) fn uses_group_snapshots(&self) -> bool {
        self.era == super::Era::Kafka4_1 && !self.redpanda.load(Relaxed)
    }

    pub(super) fn check_offset_metadata(
        &self,
        metadata: Option<&str>,
        transactional: bool,
    ) -> Result<(), E> {
        if let Some(metadata) = metadata {
            let too_large = if self.uses_group_snapshots() {
                // Kafka uses Java String.length(), not the size on the wire.
                metadata.encode_utf16().nth(4096).is_some()
            } else {
                !transactional && metadata.len() > 4096
            };
            if too_large {
                return Err(E::OffsetMetadataTooLarge);
            }
        }
        Ok(())
    }

    pub async fn join(
        &self,
        broker: i32,
        version: i16,
        client_id: StrBytes,
        req: JoinGroupRequest,
    ) -> JoinGroupResponse {
        match self.join_reply(broker, version, client_id, req).await {
            Some(response) => response,
            None => std::future::pending().await,
        }
    }

    /// None means that a later join took the original request's place.
    pub(super) async fn join_reply(
        &self,
        broker: i32,
        version: i16,
        client_id: StrBytes,
        mut req: JoinGroupRequest,
    ) -> Option<JoinGroupResponse> {
        let name = req.group_id.0.to_string();
        let instance = req.group_instance_id.as_deref().map(str::to_owned);
        let mut id = req.member_id.to_string();
        let refuse = |e, id: &str| Some(refused(e, id, version));
        if name.is_empty() {
            return refuse(E::InvalidGroupId, &id);
        }
        let minimum = self.min_session_timeout_ms.load(Relaxed);
        if !(minimum..=1_800_000).contains(&req.session_timeout_ms) {
            return refuse(E::InvalidSessionTimeout, &id);
        }
        let displaced = Arc::new(OnceLock::new());
        // JoinGroupRequest.maybeOverrideRebalanceTimeout runs before either coordinator path.
        if version == 0 {
            req.rebalance_timeout_ms = req.session_timeout_ms;
        }
        let session = Duration::from_millis(req.session_timeout_ms as u64);
        let rebalance = Duration::from_millis(req.rebalance_timeout_ms.max(0) as u64);
        {
            let mut state = self.state();
            if state.group_broker(&name) != broker {
                return refuse(E::NotCoordinator, "");
            }
            if state
                .groups
                .get(&name)
                .is_some_and(|g| g.consumer.is_some())
            {
                let topics = state.consumer_topics();
                let group = state.group(&name);
                let consumer = group.consumer.as_mut().expect("modern group");
                if consumer.empty() {
                    group.consumer = None;
                    group.phase = Phase::Empty;
                    group.deadline = None;
                } else {
                    let (response, downgrade) =
                        consumer.join_classic(req, version, client_id, &topics);
                    if let Some(rebalance) = downgrade {
                        group.downgrade(&topics, rebalance);
                    }
                    self.touch();
                    return Some(response);
                }
            }
            let super::State {
                groups, catalog, ..
            } = &mut *state;
            let group = groups.entry(name.clone()).or_default();
            if !id.is_empty() && !group.known() {
                return refuse(E::UnknownMemberId, &id);
            }
            if self.uses_group_snapshots() {
                catalog.register(&name, group, true);
            } else {
                group.registered = true;
            }
            if !group.accepts_protocols(&req) {
                return refuse(E::InconsistentGroupProtocol, &id);
            }

            let now = Instant::now();
            let previous = if id.is_empty() {
                group.next_member += 1;
                id = format!("member-{}", group.next_member);
                if instance.is_none() && version >= 4 {
                    group.announced.insert(id.clone(), now + session);
                    return refuse(E::MemberIdRequired, &id);
                }
                instance
                    .as_deref()
                    .and_then(|instance| group.static_member(instance))
                    .map(str::to_owned)
            } else if group
                .announced
                .get(&id)
                .is_some_and(|deadline| *deadline > now)
            {
                if instance.is_some() {
                    return refuse(E::UnknownServerError, "");
                }
                group.announced.remove(&id);
                None
            } else {
                if let Err(e) = group.validate_member(&id, instance.as_deref()) {
                    return refuse(e, &id);
                }
                let m = &group.members[&id];
                let replay = group.phase == Phase::Syncing
                    || (group.phase == Phase::Stable && group.leader != id);
                if replay
                    && m.protocols
                        .iter()
                        .map(|p| (&p.name, &p.metadata))
                        .eq(req.protocols.iter().map(|p| (&p.name, &p.metadata)))
                {
                    return Some(group.joined(&id, &group.leader, version));
                }
                Some(id.clone())
            };

            let member = if let Some(previous) = &previous {
                let mut m = group.members.remove(previous).expect("validated member");
                if self.uses_group_snapshots()
                    && let Some(old) = &m.waiting
                {
                    // ClassicGroup.updateMember replaces the callback without completing it.
                    // replaceStaticMember completes the old callback with its own member ID.
                    let reason = if previous == &id {
                        Displaced::SameMember
                    } else {
                        Displaced::StaticReplacement
                    };
                    old.set(reason)
                        .expect("only the current join can be displaced");
                }
                m.session_timeout = session;
                m.rebalance_timeout = rebalance;
                m.protocols = req.protocols;
                m.seen = now;
                m
            } else {
                Member {
                    instance: instance.clone(),
                    session_timeout: session,
                    rebalance_timeout: rebalance,
                    protocols: req.protocols,
                    client_id,
                    seen: now,
                    waiting: None,
                    assignment: Bytes::new(),
                }
            };
            if let Some(previous) = &previous
                && group.leader == *previous
            {
                group.leader.clone_from(&id);
            }
            if group.leader.is_empty() {
                group.leader.clone_from(&id);
            }
            group.protocol_type = req.protocol_type;
            group.members.insert(id.clone(), member);

            if let Some(previous) = previous.as_deref().filter(|previous| *previous != id)
                && group.phase == Phase::Stable
                && group.select_protocol() == group.protocol_name
            {
                // Kafka uses the old leader to keep pre-v9 clients from assigning; Redpanda does not.
                let leader = if version < 9 && group.leader == id && !self.redpanda.load(Relaxed) {
                    previous
                } else {
                    &group.leader
                };
                self.log(format_args!("group {name}: {id} is back"));
                return Some(
                    group
                        .joined(&id, leader, version)
                        .with_skip_assignment(version >= 9 && leader == id),
                );
            }
            group.rebalance(now);
            group.members.get_mut(&id).expect("joining member").waiting = Some(displaced.clone());
            // A zero initial delay expires before the periodic session scan.
            if self.uses_group_snapshots() && group.initial_join {
                group.finish_join(now, true);
            }
        }
        self.touch();
        self.wait_until(|state| {
            match displaced.get() {
                Some(Displaced::SameMember) => return Some(None),
                Some(Displaced::StaticReplacement) => {
                    return Some(refuse(E::FencedInstanceId, &id));
                }
                None => {}
            }
            let group = state.group(&name);
            if group.consumer.is_some() {
                return Some(refuse(E::RebalanceInProgress, &id));
            }
            let waiting = group.members.get(&id).map(|m| m.waiting.is_some());
            match (waiting, group.phase) {
                (None, _) => Some(refuse(
                    group.validate_member(&id, instance.as_deref()).unwrap_err(),
                    "",
                )),
                (Some(false), Phase::Syncing | Phase::Stable) => {
                    Some(Some(group.joined(&id, &group.leader, version)))
                }
                // The next rebalance has begun already.
                (Some(false), _) => Some(refuse(E::RebalanceInProgress, &id)),
                (Some(true), _) => None,
            }
        })
        .await
    }

    pub async fn sync(
        &self,
        broker: i32,
        version: i16,
        req: SyncGroupRequest,
    ) -> SyncGroupResponse {
        self.sync_assignment(broker, version, req)
            .await
            .unwrap_or_else(|e| SyncGroupResponse::default().with_error_code(e.code()))
    }

    async fn sync_assignment(
        &self,
        broker: i32,
        version: i16,
        req: SyncGroupRequest,
    ) -> Result<SyncGroupResponse, E> {
        if version >= 5 && (req.protocol_type.is_none() || req.protocol_name.is_none()) {
            return Err(E::InconsistentGroupProtocol);
        }
        let name = req.group_id.0.as_str();
        if name.is_empty() {
            return Err(E::InvalidGroupId);
        }
        let id = req.member_id.as_str();
        let instance = req.group_instance_id.as_deref();
        {
            let mut state = self.state();
            if state.group_broker(name) != broker {
                return Err(E::NotCoordinator);
            }
            if state.groups.get(name).is_some_and(|g| g.consumer.is_some()) {
                let topics = state.consumer_topics();
                let group = state.group(name);
                let assignment = group
                    .consumer
                    .as_mut()
                    .expect("modern group")
                    .sync_classic(&req, &topics)?;
                let mut response = SyncGroupResponse::default().with_assignment(assignment);
                if version >= 5 {
                    response = response
                        .with_protocol_type(req.protocol_type)
                        .with_protocol_name(req.protocol_name);
                }
                return Ok(response);
            }
            let group = state.groups.get_mut(name).ok_or(E::UnknownMemberId)?;
            group.check(id, instance, req.generation_id)?;
            if req
                .protocol_type
                .as_ref()
                .is_some_and(|t| t != &group.protocol_type)
                || req
                    .protocol_name
                    .as_ref()
                    .zip(group.protocol_name.as_ref())
                    .is_some_and(|(a, b)| a != b)
            {
                return Err(E::InconsistentGroupProtocol);
            }
            if group.phase == Phase::Joining {
                return Err(E::RebalanceInProgress);
            }
            if group.phase == Phase::Syncing && group.leader == id {
                for a in &req.assignments {
                    if let Some(m) = group.members.get_mut(a.member_id.as_str()) {
                        m.assignment = a.assignment.clone();
                    }
                }
                group.phase = Phase::Stable;
                let (generation, members) = (group.generation, group.members.len());
                state.catalog.publish(name);
                self.log(format_args!(
                    "group {name}: generation {generation}, {members} members"
                ));
            }
        }
        self.touch();
        self.wait_until(|state| {
            let Some(group) = state.groups.get_mut(name) else {
                return Some(Err(E::UnknownMemberId));
            };
            if group.consumer.is_some() {
                return Some(Err(E::RebalanceInProgress));
            }
            if let Err(e) = group.validate_member(id, instance) {
                return Some(Err(e));
            }
            if group.generation != req.generation_id || group.phase == Phase::Joining {
                return Some(Err(E::RebalanceInProgress));
            }
            match group.phase {
                Phase::Stable => {
                    let member = group.members.get_mut(id).expect("validated member");
                    member.seen = Instant::now();
                    if let Some(watcher) = &self.watcher {
                        watcher.classic_assignment(&req);
                    }
                    Some(Ok(SyncGroupResponse::default()
                        .with_protocol_type(Some(group.protocol_type.clone()))
                        .with_protocol_name(group.protocol_name.clone())
                        .with_assignment(member.assignment.clone())))
                }
                Phase::Syncing => None,
                _ => Some(Err(E::RebalanceInProgress)),
            }
        })
        .await
    }

    pub fn heartbeat(&self, broker: i32, req: &HeartbeatRequest) -> Result<(), E> {
        let name = req.group_id.0.as_str();
        if name.is_empty() {
            return Err(E::InvalidGroupId);
        }
        let mut state = self.state();
        if state.group_broker(name) != broker {
            return Err(E::NotCoordinator);
        }
        let group = state.groups.get_mut(name).ok_or(E::UnknownMemberId)?;
        if let Some(consumer) = &mut group.consumer {
            return consumer.heartbeat_classic(req);
        }
        let instance = req.group_instance_id.as_deref().filter(|instance| {
            self.redpanda.load(Relaxed)
                || self.era == super::Era::Kafka4_1
                || group.static_member(instance).is_some()
        });
        group.check(&req.member_id, instance, req.generation_id)?;
        group
            .members
            .get_mut(req.member_id.as_str())
            .expect("validated member")
            .seen = Instant::now();
        match group.phase {
            Phase::Joining => Err(E::RebalanceInProgress),
            _ => Ok(()),
        }
    }

    pub fn leave(&self, broker: i32, version: i16, req: LeaveGroupRequest) -> LeaveGroupResponse {
        let name = req.group_id.0.as_str();
        let refused = |e: E| LeaveGroupResponse::default().with_error_code(e.code());
        if name.is_empty() {
            return refused(E::InvalidGroupId);
        }
        let mut state = self.state();
        if state.group_broker(name) != broker {
            return refused(E::NotCoordinator);
        }
        let topics = state
            .groups
            .get(name)
            .and_then(|g| g.consumer.as_ref())
            .map(|_| state.consumer_topics());
        let now = Instant::now();
        let mut group = state.groups.get_mut(name);
        let (mut removed_classic, mut removed_active) = (false, false);
        let mut remove = |m: &MemberIdentity| {
            let result = group
                .as_deref_mut()
                .ok_or(E::UnknownMemberId)
                .and_then(|g| {
                    if let Some(consumer) = &mut g.consumer {
                        consumer.leave_classic(&m.member_id)?;
                        if let Some(topics) = &topics {
                            g.downgrade(topics, true);
                        }
                        Ok(())
                    } else {
                        let active = g.remove_member(m, now)?;
                        removed_classic = true;
                        removed_active |= active;
                        Ok(())
                    }
                });
            if result.is_ok() {
                self.log(format_args!("group {name}: {} leaves", m.member_id));
            }
            super::code(result)
        };
        let response = if version < 3 {
            LeaveGroupResponse::default().with_error_code(remove(
                &MemberIdentity::default().with_member_id(req.member_id),
            ))
        } else {
            LeaveGroupResponse::default().with_members(
                req.members
                    .into_iter()
                    .map(|m| {
                        MemberResponse::default()
                            .with_error_code(remove(&m))
                            .with_member_id(m.member_id)
                            .with_group_instance_id(m.group_instance_id)
                    })
                    .collect(),
            )
        };
        let immediate = self.era == super::Era::Kafka4_1 && !self.redpanda.load(Relaxed);
        if let Some(group) = group
            && group.phase != Phase::Empty
            && (removed_active || (immediate && removed_classic))
        {
            group.rebalance(now);
            if immediate
                && !group.initial_join
                && group.finish_join(now, false)
                && group.phase == Phase::Empty
            {
                state.catalog.publish(name);
            }
        }
        drop(state);
        self.touch();
        response
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn join_precedes_catalog_publication() {
        use kafka_protocol::messages::{DescribeGroupsRequest, ListGroupsRequest};

        let cluster = Cluster::start(crate::Sim::new(1));
        let name = StrBytes::from_static_str("Aa");
        let broker = cluster.state().group_broker(&name);
        let request = JoinGroupRequest::default()
            .with_group_id(name.clone().into())
            .with_session_timeout_ms(45_000)
            .with_group_instance_id(Some(StrBytes::from_static_str("static")))
            .with_protocol_type(StrBytes::from_static_str("example"))
            .with_protocols(vec![
                JoinGroupRequestProtocol::default().with_name(StrBytes::from_static_str("range")),
            ]);
        let join = cluster
            .join(broker, 9, StrBytes::default(), request.clone())
            .await;
        assert_eq!(join.error_code, 0);
        assert_eq!(join.generation_id, 1);
        let describe = DescribeGroupsRequest::default().with_groups(vec![name.into()]);
        let visible = || {
            let response = cluster.describe_groups(broker, 6, describe.clone());
            let list = cluster.list_groups(broker, ListGroupsRequest::default());
            (response.groups[0].error_code, list.groups.len())
        };
        assert_eq!(visible(), (E::GroupIdNotFound.code(), 0));
        tokio::time::advance(Duration::from_millis(4)).await;
        // A second creation on the same offsets partition shares the first deadline.
        let other = request
            .with_group_id(StrBytes::from_static_str("BB").into())
            .with_protocols(vec![]);
        let refused = cluster.join(broker, 9, StrBytes::default(), other).await;
        assert_eq!(refused.error_code, E::InconsistentGroupProtocol.code());
        assert_eq!(visible(), (E::GroupIdNotFound.code(), 0));
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(visible(), (0, 2));
    }

    /// Java: JoinGroupRequestTest.testRebalanceTimeoutDefaultsToSessionTimeoutV0
    /// Java: RequestResponseTest.testJoinGroupRequestV0RebalanceTimeout
    #[tokio::test(start_paused = true)]
    async fn join_timeouts_on_the_wire() {
        use kafka_protocol::protocol::{Decodable, Encodable};

        for version in [0, 1] {
            let cluster = Cluster::start(crate::Sim::new(1));
            let broker = cluster.state().group_broker("g");
            let request = JoinGroupRequest::default()
                .with_group_id(StrBytes::from_static_str("g").into())
                .with_session_timeout_ms(30_000)
                .with_rebalance_timeout_ms(60_000)
                .with_protocol_type(StrBytes::from_static_str("example"))
                .with_protocols(vec![
                    JoinGroupRequestProtocol::default()
                        .with_name(StrBytes::from_static_str("range")),
                ]);
            let mut wire = bytes::BytesMut::new();
            request.encode(&mut wire, version).unwrap();
            let request = JoinGroupRequest::decode(&mut wire.freeze(), version).unwrap();
            let joined = cluster
                .join(broker, version, StrBytes::default(), request)
                .await;
            assert_eq!(joined.error_code, 0);
            let state = cluster.state();
            let member = &state.groups["g"].members[joined.member_id.as_str()];
            assert_eq!(member.session_timeout, Duration::from_secs(30));
            assert_eq!(
                member.rebalance_timeout,
                Duration::from_secs(if version == 0 { 30 } else { 60 })
            );
        }
    }

    /// Java: JoinGroupResponseTest.testProtocolNameBackwardCompatibility
    /// Java: JoinGroupResponseTest.testProtocolNameComplianceWithVersion7AndAbove
    #[test]
    fn join_protocol_name_on_the_wire() {
        use kafka_protocol::protocol::{Decodable, Encodable};

        for version in 0..=9 {
            for name in [None, Some(""), Some("range")] {
                let group = Group {
                    protocol_name: name.map(StrBytes::from_static_str),
                    ..Group::default()
                };
                let response = group.joined("a", "a", version);
                let mut wire = bytes::BytesMut::new();
                response.encode(&mut wire, version).unwrap();
                let parsed = JoinGroupResponse::decode(&mut wire.freeze(), version).unwrap();
                let expected = if name == Some("range") {
                    name
                } else {
                    (version < 7).then_some("")
                };
                assert_eq!(
                    parsed.protocol_name.as_deref(),
                    expected,
                    "v{version} {name:?}"
                );
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn short_sessions_require_a_configured_broker() {
        async fn join(cluster: &Cluster, timeout: i32) -> i16 {
            let broker = cluster.state().group_broker("g");
            let request = JoinGroupRequest::default()
                .with_group_id(StrBytes::from_static_str("g").into())
                .with_session_timeout_ms(timeout)
                .with_protocol_type(StrBytes::from_static_str("example"))
                .with_protocols(vec![
                    JoinGroupRequestProtocol::default()
                        .with_name(StrBytes::from_static_str("range")),
                ]);
            cluster
                .join(broker, 9, StrBytes::default(), request)
                .await
                .error_code
        }
        let short = Cluster::start(crate::Sim::new(1));
        let normal = Cluster::start(crate::Sim::new(2));
        let rejected = E::InvalidSessionTimeout.code();
        let accepted = E::MemberIdRequired.code();
        assert_eq!(join(&short, 2_000).await, rejected);
        short.set_min_session_timeout(Duration::from_secs(2));
        assert_eq!(join(&short, 1_999).await, rejected);
        assert_eq!(join(&short, 2_000).await, accepted);
        assert_eq!(join(&short, 1_800_001).await, rejected);
        assert_eq!(join(&normal, 5_999).await, rejected);
        assert_eq!(join(&normal, 6_000).await, accepted);
    }

    #[test]
    fn members_vote_only_for_protocols_with_common_support() {
        let member = |offers: &[&'static str]| Member {
            instance: None,
            session_timeout: Duration::from_secs(30),
            rebalance_timeout: Duration::from_secs(30),
            protocols: offers
                .iter()
                .map(|name| {
                    JoinGroupRequestProtocol::default()
                        .with_name(StrBytes::from_static_str(name))
                        .with_metadata(Bytes::from_static(name.as_bytes()))
                })
                .collect(),
            client_id: StrBytes::default(),
            seen: Instant::now(),
            waiting: Some(Arc::default()),
            assignment: Bytes::new(),
        };
        let mut group = Group {
            phase: Phase::Joining,
            protocol_type: StrBytes::from_static_str("consumer"),
            members: BTreeMap::from([
                ("a".into(), member(&["range", "sticky"])),
                ("b".into(), member(&["sticky", "range"])),
            ]),
            ..Group::default()
        };
        let c = member(&["roundrobin", "range"]);
        assert!(
            group.accepts_protocols(
                &JoinGroupRequest::default()
                    .with_protocol_type(group.protocol_type.clone())
                    .with_protocols(c.protocols.clone())
            )
        );
        group.members.insert("c".into(), c);
        assert!(group.tick());
        assert_eq!(group.protocol_name.as_deref(), Some("range"));
        let join = group.joined("a", "a", 9);
        assert_eq!(join.members.len(), 3);
        assert!(join.members.iter().all(|m| m.metadata.as_ref() == b"range"));
    }
}
