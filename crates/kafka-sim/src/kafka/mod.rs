//! A Kafka cluster, as far as our client uses one.

mod decided;
mod group;
mod log;
mod sasl;
mod txn;
mod versions;

use std::any::Any;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering::Relaxed};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use kafka_client::records::{BatchBuilder, HeadersRef, Stamp, batches, committed};
use kafka_protocol::error::ResponseError as E;
use kafka_protocol::messages::add_partitions_to_txn_response::{
    AddPartitionsToTxnPartitionResult, AddPartitionsToTxnTopicResult,
};
use kafka_protocol::messages::create_topics_response::CreatableTopicResult;
use kafka_protocol::messages::delete_topics_response::DeletableTopicResult;
use kafka_protocol::messages::fetch_response::{
    AbortedTransaction, EpochEndOffset, FetchableTopicResponse, PartitionData,
};
use kafka_protocol::messages::list_offsets_response::{
    ListOffsetsPartitionResponse, ListOffsetsTopicResponse,
};
use kafka_protocol::messages::metadata_response::{
    MetadataResponseBroker, MetadataResponsePartition, MetadataResponseTopic,
};
use kafka_protocol::messages::offset_fetch_request::OffsetFetchRequestTopic;
use kafka_protocol::messages::offset_fetch_response::{
    OffsetFetchResponsePartition, OffsetFetchResponseTopic,
};
use kafka_protocol::messages::offset_for_leader_epoch_response::{
    EpochEndOffset as LeaderEpochEnd, OffsetForLeaderTopicResult,
};
use kafka_protocol::messages::produce_response::{PartitionProduceResponse, TopicProduceResponse};
use kafka_protocol::messages::txn_offset_commit_response::{
    TxnOffsetCommitResponsePartition, TxnOffsetCommitResponseTopic,
};
use kafka_protocol::messages::*;
use kafka_protocol::protocol::{Decodable, Encodable, HeaderVersion, Request, StrBytes};
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
use tokio::sync::watch;
use tokio::time::Instant;
use uuid::Uuid;

use crate::Sim;
use group::Group;
use log::{Header, Partition};
pub use sasl::SaslConfig;
use txn::Txn;
pub use versions::Era;

pub const BROKERS: i32 = 3;

/// A partition with its old and its new offset and metadata.
pub struct Moved<'a> {
    pub of: &'a (String, i32),
    pub before: Option<&'a (i64, String)>,
    pub after: &'a (i64, String),
}

/// Checks what an application commits.
pub trait Watcher: Any + Send + Sync {
    /// The offsets of a transaction are about to count. What is wrong with them fails the run.
    fn commits(&self, producer: (i64, i16), group: &str, moved: &[Moved<'_>]) -> Vec<String>;
}

pub struct Cluster {
    watcher: Option<Arc<dyn Watcher>>,
    sim: Arc<Sim>,
    era: Era,
    sasl: Option<SaslConfig>,
    throttle_ms: AtomicI32,
    diverging_fetch: AtomicBool,
    state: Mutex<State>,
    /// Changes with everything that somebody may wait for.
    changed: watch::Sender<u64>,
    up: watch::Sender<BTreeSet<i32>>,
}

#[derive(Default)]
pub struct State {
    topics: BTreeMap<String, Topic>,
    names_by_id: BTreeMap<Uuid, String>,
    next_topic_id: u128,
    txns: BTreeMap<String, Txn>,
    groups: BTreeMap<String, Group>,
    next_producer_id: i64,
    decided: Option<decided::Archive>,
    /// Added to the numbers of coordinators, so they can move.
    shift: i32,
    /// Without those that are down.
    alive: Vec<i32>,
}

struct Topic {
    id: Uuid,
    partitions: Vec<Partition>,
}

impl State {
    fn partition(&mut self, topic: &str, partition: i32) -> Option<&mut Partition> {
        self.topics
            .get_mut(topic)?
            .partitions
            .get_mut(usize::try_from(partition).ok()?)
    }

    fn partition_view(&self, topic: &str, partition: i32) -> Option<&Partition> {
        self.topics
            .get(topic)?
            .partitions
            .get(usize::try_from(partition).ok()?)
    }

    fn topic_id(&self, name: &str) -> Option<Uuid> {
        self.topics.get(name).map(|t| t.id)
    }

    fn topic_name(&self, id: Uuid) -> Option<&str> {
        self.names_by_id.get(&id).map(String::as_str)
    }

    fn create_topic(&mut self, name: &str, partitions: Vec<Partition>) {
        self.delete_topic(name);
        self.next_topic_id += 1;
        let id = Uuid::from_u128(self.next_topic_id);
        self.topics.insert(name.into(), Topic { id, partitions });
        self.names_by_id.insert(id, name.into());
    }

    fn delete_topic(&mut self, name: &str) -> Option<Uuid> {
        let topic = self.topics.remove(name)?;
        self.names_by_id.remove(&topic.id);
        for g in self.groups.values_mut() {
            g.remove_topic(name);
        }
        Some(topic.id)
    }

    fn group(&mut self, name: &str) -> &mut Group {
        self.groups.entry(name.to_string()).or_default()
    }

    fn coordinator(&self, key: &str) -> i32 {
        let sum = key.bytes().map(i32::from).sum::<i32>() + self.shift;
        self.alive[sum as usize % self.alive.len()]
    }

    fn group_broker(&self, name: &str) -> i32 {
        self.coordinator(name)
    }

    fn txn_broker(&self, id: &str) -> i32 {
        self.coordinator(id)
    }
}

fn text(s: &str) -> StrBytes {
    StrBytes::from_string(s.to_string())
}

fn code(r: Result<(), E>) -> i16 {
    r.err().map_or(0, |e| e.code())
}

/// A record as readers see it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Seen {
    pub offset: i64,
    pub key: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
}

/// What is in a partition.
pub enum Raw {
    /// The producer, and what it has written.
    Record(i64, Seen),
    /// The end of a transaction, and whether it was committed.
    Marker(bool),
}

fn seen(r: kafka_client::records::Record<'_>) -> Seen {
    Seen {
        offset: r.offset,
        key: r.key.map(<[u8]>::to_vec),
        value: r.value.map(<[u8]>::to_vec),
    }
}

impl Cluster {
    pub fn start(sim: Arc<Sim>) -> Arc<Self> {
        Self::start_watched(sim, None)
    }

    /// Use the simulated API ranges of a particular Kafka release.
    pub fn start_in(sim: Arc<Sim>, era: Era) -> Arc<Self> {
        Self::start_with(sim, era, None, None)
    }

    pub fn start_secured(sim: Arc<Sim>, era: Era, sasl: SaslConfig) -> Arc<Self> {
        Self::start_with(sim, era, None, Some(sasl))
    }

    /// `watcher` hears of each commit of offsets in a transaction.
    pub fn start_watched(sim: Arc<Sim>, watcher: Option<Arc<dyn Watcher>>) -> Arc<Self> {
        Self::start_with(sim, Era::default(), watcher, None)
    }

    fn start_with(
        sim: Arc<Sim>,
        era: Era,
        watcher: Option<Arc<dyn Watcher>>,
        sasl: Option<SaslConfig>,
    ) -> Arc<Self> {
        let state = State {
            alive: (0..BROKERS).collect(),
            ..Default::default()
        };
        let cluster = Arc::new(Cluster {
            watcher,
            sim,
            era,
            sasl,
            throttle_ms: AtomicI32::new(0),
            diverging_fetch: AtomicBool::new(true),
            state: Mutex::new(state),
            changed: watch::Sender::new(0),
            up: watch::Sender::new((0..BROKERS).collect()),
        });
        let weak = Arc::downgrade(&cluster);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(100)).await;
                let Some(cluster) = weak.upgrade() else {
                    return;
                };
                cluster.expire_txns();
                let mut changed = false;
                for g in cluster.state().groups.values_mut() {
                    changed |= g.tick();
                }
                if changed {
                    cluster.touch();
                }
            }
        });
        cluster
    }

    /// For `Client::connect`.
    /// The one that it was started with.
    pub fn watcher<T: Watcher>(&self) -> Option<&T> {
        let watcher: &dyn Any = &**self.watcher.as_ref()?;
        watcher.downcast_ref()
    }

    pub fn address() -> String {
        let all: Vec<_> = (0..BROKERS).map(|b| format!("kafka-{b}:9092")).collect();
        all.join(",")
    }

    pub fn parse(addr: &str) -> Option<i32> {
        let broker = addr.strip_prefix("kafka-")?.strip_suffix(":9092")?;
        broker.parse().ok()
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect("no panics while it is locked")
    }

    fn log(&self, step: fmt::Arguments<'_>) {
        self.sim.log(format_args!("kafka: {step}"));
    }

    fn touch(&self) {
        self.changed.send_modify(|n| *n += 1);
    }

    async fn wait_until<T>(&self, mut f: impl FnMut(&mut State) -> Option<T>) -> T {
        let mut changed = self.changed.subscribe();
        loop {
            changed.mark_unchanged();
            if let Some(done) = f(&mut self.state()) {
                return done;
            }
            // The sender lives as long as `self`.
            let _ = changed.changed().await;
        }
    }

    // What happens to the cluster.

    pub fn is_up(&self, broker: i32) -> bool {
        self.up.borrow().contains(&broker)
    }

    pub async fn down(&self, broker: i32) {
        let mut up = self.up.subscribe();
        let _ = up.wait_for(|up| !up.contains(&broker)).await;
    }

    /// Its partitions and coordinators move to others.
    pub fn stop_broker(&self, broker: i32) {
        let mut state = self.state();
        if state.alive.len() == 1 || !state.alive.contains(&broker) {
            return;
        }
        state.alive.retain(|b| *b != broker);
        let alive = state.alive.clone();
        for p in state.topics.values_mut().flat_map(|t| &mut t.partitions) {
            if p.leader == broker {
                p.elect(alive[self.sim.dice().usize(..alive.len())]);
            }
        }
        drop(state);
        self.log(format_args!("broker {broker} stops"));
        self.up.send_modify(|up| up.retain(|b| *b != broker));
        self.touch();
    }

    pub fn start_brokers(&self) {
        self.state().alive = (0..BROKERS).collect();
        self.up.send_modify(|up| up.extend(0..BROKERS));
        self.log(format_args!("all brokers are up"));
        self.touch();
    }

    pub fn move_leaders(&self) {
        let mut state = self.state();
        let alive = state.alive.clone();
        for p in state.topics.values_mut().flat_map(|t| &mut t.partitions) {
            if self.sim.dice().u8(..3) == 0 {
                p.elect(alive[self.sim.dice().usize(..alive.len())]);
            }
        }
        state.shift += self.sim.dice().i32(0..3);
        drop(state);
        self.log(format_args!("leaders and coordinators move"));
        self.touch();
    }

    // For the test itself, without any connection.

    /// Use Apache Kafka’s diverging Fetch replies (the default), or ignore the
    /// last-fetched epoch like Redpanda.
    pub fn set_diverging_fetch(&self, enabled: bool) {
        self.diverging_fetch.store(enabled, Relaxed);
    }

    /// Explicitly move one partition without losing data.
    pub fn elect_leader(&self, topic: &str, partition: i32, leader: i32) -> bool {
        self.elect(topic, partition, leader, None)
    }

    /// Move to a stale replica that lacks the batches containing or following `from_offset`.
    pub fn elect_unclean(
        &self,
        topic: &str,
        partition: i32,
        leader: i32,
        from_offset: i64,
    ) -> bool {
        self.elect(topic, partition, leader, Some(from_offset))
    }

    fn elect(&self, topic: &str, partition: i32, leader: i32, truncate: Option<i64>) -> bool {
        let mut state = self.state();
        if !state.alive.contains(&leader) {
            return false;
        }
        let Some(log) = state.partition(topic, partition) else {
            return false;
        };
        if log.leader == leader || truncate.is_some_and(|o| o < 0 || o > log.end) {
            return false;
        }
        if let Some(offset) = truncate {
            log.rewind(offset);
        }
        log.elect(leader);
        drop(state);
        self.touch();
        true
    }

    pub fn create_topic(&self, topic: &str, partitions: i32) {
        let mut state = self.state();
        let alive = state.alive.clone();
        let all = (0..partitions).map(|p| Partition::new(alive[p as usize % alive.len()]));
        state.create_topic(topic, all.collect());
    }

    pub fn partitions(&self, topic: &str) -> i32 {
        self.state()
            .topics
            .get(topic)
            .map_or(0, |t| t.partitions.len() as i32)
    }

    pub fn append(
        &self,
        topic: &str,
        partition: i32,
        time: i64,
        key: Option<&[u8]>,
        value: Option<&[u8]>,
    ) {
        self.append_with(topic, partition, time, key, value, HeadersRef::default());
    }

    pub fn append_with(
        &self,
        topic: &str,
        partition: i32,
        time: i64,
        key: Option<&[u8]>,
        value: Option<&[u8]>,
        headers: HeadersRef<'_>,
    ) {
        let mut b = BatchBuilder::default();
        b.push_with(time, key, value, headers);
        let data = b.finish(
            kafka_client::compression::KafkaCompression::None,
            Stamp::NONE,
        );
        let data = data.expect("nothing to compress");
        let header = Header::read(&data).expect("we wrote it");
        let mut state = self.state();
        let p = state.partition(topic, partition).expect("the topic exists");
        p.produce(&data, &header).expect("without a producer ID");
        drop(state);
        self.touch();
    }

    /// Everything in a partition, for those who do not wait for a commit.
    pub fn raw(&self, topic: &str, partition: i32) -> Result<Vec<Raw>> {
        let mut state = self.state();
        let p = state
            .partition(topic, partition)
            .context("no such partition")?;
        let mut data = BytesMut::new();
        p.batches
            .iter()
            .for_each(|b| data.extend_from_slice(&b.data));
        drop(state);
        let (mut all, mut buf) = (Vec::new(), Vec::new());
        for b in batches(data.freeze())? {
            if let Some(commits) = b.marker()? {
                all.push(Raw::Marker(commits));
                continue;
            }
            for r in b.records(&mut buf)? {
                all.push(Raw::Record(b.producer_id, seen(r?)));
            }
        }
        Ok(all)
    }

    pub fn topics(&self) -> Vec<String> {
        self.state().topics.keys().cloned().collect()
    }

    /// Everything in a partition that is committed.
    pub fn read(&self, topic: &str, partition: i32) -> Result<Vec<Seen>> {
        self.records(topic, partition, seen)
    }

    pub fn records<T>(
        &self,
        topic: &str,
        partition: i32,
        map: impl Fn(kafka_client::records::Record<'_>) -> T,
    ) -> Result<Vec<T>> {
        let mut state = self.state();
        let p = state
            .partition(topic, partition)
            .context("no such partition")?;
        let stable = p.stable_end();
        let mut data = BytesMut::new();
        for b in p.batches.iter().filter(|b| b.last < stable) {
            data.extend_from_slice(&b.data);
        }
        let aborted = p.aborted(0, stable);
        drop(state);
        let (mut all, mut buf) = (Vec::new(), Vec::new());
        for b in committed(batches(data.freeze())?, &aborted)? {
            for r in b.records(&mut buf)? {
                all.push(map(r?));
            }
        }
        Ok(all)
    }

    /// Committed offset and metadata, and the end of the partition.
    pub fn progress(
        &self,
        group: &str,
        topic: &str,
        partition: i32,
    ) -> (Option<(i64, String)>, i64) {
        let mut state = self.state();
        let of = (topic.to_string(), partition);
        let committed = state.group(group).offsets.get(&of).cloned();
        let end = state.partition(topic, partition).map_or(0, |p| p.end);
        (committed, end)
    }

    /// The coordinator's decision can reach the sink before the group sees its marker.
    pub fn decided_checkpoint(&self, group: &str, sub: &str, partition: i32) -> u64 {
        let mut state = self.state();
        let id = format!("{group}-{sub}-{partition}");
        let pending = state
            .txns
            .get(&id)
            .filter(|t| t.phase == txn::Phase::Ending(true))
            .map(|t| t.producer_id);
        let group = state.group(group);
        group
            .offsets
            .iter()
            .chain(pending.into_iter().flat_map(|id| group.pending_offsets(id)))
            .filter(|((_, p), _)| *p == partition)
            .filter_map(|(_, (_, meta))| {
                let (fields, by) = meta.split_once(' ')?;
                let epoch = fields.strip_prefix("t2:")?.split_once(':')?.0;
                (by == sub).then(|| epoch.parse().expect("checkpoint metadata"))
            })
            .max()
            .unwrap_or(0)
    }

    /// Whether no transaction is open, and all markers are written.
    pub fn is_settled(&self) -> bool {
        let state = self.state();
        state.txns.values().all(Txn::is_settled)
    }

    /// Delay reading the next request on a connection after each answer.
    pub fn set_throttle(&self, delay: Duration) {
        self.throttle_ms
            .store(delay.as_millis().min(i32::MAX as u128) as i32, Relaxed);
    }

    // The protocol.

    /// Answers the requests of one connection, one after the other.
    pub async fn serve(self: Arc<Self>, broker: i32, mut io: DuplexStream) {
        let serve = async {
            let mut login = sasl::Login::new(self.sasl.is_some());
            loop {
                let len = io.read_i32().await?;
                let bounds = if login.raw() {
                    0..=512 << 10
                } else {
                    8..=256 << 20
                };
                if !bounds.contains(&len) {
                    return Err(io::Error::from(io::ErrorKind::InvalidData).into());
                }
                let mut frame = vec![0; len as usize];
                io.read_exact(&mut frame).await?;
                let (answer, throttle) = if login.raw() {
                    let reply = login.authenticate(self.sasl.as_ref(), &frame, &self.sim);
                    if reply.error_code != 0 {
                        return Err(io::Error::from(io::ErrorKind::PermissionDenied).into());
                    }
                    (reply.auth_bytes, Duration::ZERO)
                } else {
                    self.answer(broker, frame.into(), &mut login).await?
                };
                let resume = Instant::now() + throttle;
                let mut out = BytesMut::with_capacity(answer.len() + 4);
                out.put_i32(answer.len() as i32);
                out.extend_from_slice(&answer);
                io.write_all(&out).await?;
                if login.rejected() {
                    return Err(io::Error::from(io::ErrorKind::PermissionDenied).into());
                }
                if !throttle.is_zero() {
                    tokio::time::sleep_until(resume).await;
                }
            }
        };
        let result: Result<()> = tokio::select! {
            biased;
            () = self.down(broker) => return,
            r = serve => r,
        };
        let e = result.expect_err("the loop only ends with an error");
        if e.downcast_ref::<std::io::Error>().is_none() {
            // Something that the simulation does not know (D-6).
            self.sim.fail(format!("kafka: {e:#}"));
        }
    }

    async fn answer(
        self: &Arc<Self>,
        broker: i32,
        mut frame: Bytes,
        login: &mut sasl::Login,
    ) -> Result<(Bytes, Duration)> {
        // The fixed prefix is present even when we cannot decode the header or body version.
        let mut prefix = frame.clone();
        let key = prefix.get_i16();
        let version = prefix.get_i16();
        let id = prefix.get_i32();
        let unsupported = || io::Error::from(io::ErrorKind::InvalidData);
        let api = ApiKey::try_from(key).map_err(|()| unsupported())?;
        if !login.accepts(api) {
            return Err(io::Error::from(io::ErrorKind::PermissionDenied).into());
        }
        if !self.era.accepts(api, version) {
            return match api {
                ApiKey::ApiVersions => encode::<ApiVersionsRequest>(id, 0, &self.era.unsupported())
                    .map(|frame| (frame, Duration::ZERO)),
                _ => Err(unsupported().into()),
            };
        }
        let header = RequestHeader::decode(&mut frame, api.request_header_version(version))?;
        let id = header.correlation_id;
        macro_rules! answer {
            ($request:ty, |$req:ident| $f:expr) => {{
                let $req = <$request>::decode(&mut frame, version)?;
                let mut response: <$request as Request>::Response = $f;
                let throttle = self.throttle_ms.load(Relaxed);
                response.throttle_time_ms = throttle;
                encode::<$request>(id, version, &response)
                    .map(|frame| (frame, Duration::from_millis(throttle as u64)))
            }};
        }
        match api {
            ApiKey::ApiVersions => answer!(ApiVersionsRequest, |_req| self.era.versions()),
            ApiKey::SaslHandshake => {
                let req = SaslHandshakeRequest::decode(&mut frame, version)?;
                let response = login.handshake(self.sasl.as_ref(), &req.mechanism, version);
                Ok((
                    encode::<SaslHandshakeRequest>(id, version, &response)?,
                    Duration::ZERO,
                ))
            }
            ApiKey::SaslAuthenticate => {
                let req = SaslAuthenticateRequest::decode(&mut frame, version)?;
                let response = login.authenticate(self.sasl.as_ref(), &req.auth_bytes, &self.sim);
                Ok((
                    encode::<SaslAuthenticateRequest>(id, version, &response)?,
                    Duration::ZERO,
                ))
            }
            ApiKey::Metadata => answer!(MetadataRequest, |req| self.metadata(version, req)),
            ApiKey::CreateTopics => answer!(CreateTopicsRequest, |req| self.create_topics(req)),
            ApiKey::DeleteTopics => {
                answer!(DeleteTopicsRequest, |req| self.delete_topics(version, req))
            }
            ApiKey::ListOffsets => {
                answer!(ListOffsetsRequest, |req| self.list_offsets(broker, req))
            }
            ApiKey::Produce => answer!(ProduceRequest, |req| self.produce(broker, version, req)?),
            ApiKey::Fetch => answer!(FetchRequest, |req| self.fetch(broker, version, req).await),
            ApiKey::OffsetForLeaderEpoch => answer!(OffsetForLeaderEpochRequest, |req| self
                .offset_for_leader_epoch(broker, req)),
            ApiKey::FindCoordinator => {
                answer!(FindCoordinatorRequest, |req| {
                    let node = self.state().coordinator(&req.key);
                    FindCoordinatorResponse::default()
                        .with_node_id(node.into())
                        .with_host(text(&format!("kafka-{node}")))
                        .with_port(9092)
                })
            }
            ApiKey::InitProducerId => {
                answer!(InitProducerIdRequest, |req| self
                    .init_producer_id(broker, req))
            }
            ApiKey::AddPartitionsToTxn => {
                answer!(AddPartitionsToTxnRequest, |req| self
                    .add_partitions(broker, req))
            }
            ApiKey::AddOffsetsToTxn => answer!(AddOffsetsToTxnRequest, |req| {
                let id = req.transactional_id.0.to_string();
                let producer = (req.producer_id.0, req.producer_epoch);
                let mut state = self.state();
                let result = match state.txn_broker(&id) == broker {
                    true => state.add_group(&id, producer, &req.group_id.0),
                    false => Err(E::NotCoordinator),
                };
                AddOffsetsToTxnResponse::default().with_error_code(code(result))
            }),
            ApiKey::TxnOffsetCommit => {
                answer!(TxnOffsetCommitRequest, |req| self
                    .txn_offset_commit(broker, req))
            }
            ApiKey::EndTxn => answer!(EndTxnRequest, |req| {
                let id = req.transactional_id.0.to_string();
                let here = self.state().txn_broker(&id) == broker;
                let result = match here {
                    true => {
                        self.end_txn(&id, (req.producer_id.0, req.producer_epoch), req.committed)
                    }
                    false => Err(E::NotCoordinator),
                };
                EndTxnResponse::default().with_error_code(code(result))
            }),
            ApiKey::OffsetFetch => {
                answer!(OffsetFetchRequest, |req| self.offset_fetch(broker, req))
            }
            ApiKey::JoinGroup => answer!(JoinGroupRequest, |req| self
                .join(broker, version, req)
                .await),
            ApiKey::SyncGroup => answer!(SyncGroupRequest, |req| {
                match self.sync(broker, req).await {
                    Ok(a) => SyncGroupResponse::default().with_assignment(a),
                    Err(e) => SyncGroupResponse::default().with_error_code(e.code()),
                }
            }),
            ApiKey::Heartbeat => answer!(HeartbeatRequest, |req| {
                let result = self.heartbeat(broker, &req);
                HeartbeatResponse::default().with_error_code(code(result))
            }),
            ApiKey::LeaveGroup => answer!(LeaveGroupRequest, |req| {
                let leave = |m: &leave_group_request::MemberIdentity| {
                    self.leave(&req.group_id.0, &m.member_id)
                };
                let result = if version < 3 {
                    self.leave(&req.group_id.0, &req.member_id)
                } else {
                    req.members.iter().try_for_each(leave)
                };
                LeaveGroupResponse::default().with_error_code(code(result))
            }),
            other => bail!("{other:?} is not simulated"),
        }
    }

    fn metadata(&self, version: i16, req: MetadataRequest) -> MetadataResponse {
        let state = self.state();
        let broker = |b: &i32| {
            MetadataResponseBroker::default()
                .with_node_id((*b).into())
                .with_host(text(&format!("kafka-{b}")))
                .with_port(9092)
        };
        let topic = |name: &str| {
            let t = MetadataResponseTopic::default().with_name(Some(TopicName(text(name))));
            let Some(topic) = state.topics.get(name) else {
                return t.with_error_code(E::UnknownTopicOrPartition.code());
            };
            let parts = topic.partitions.iter().enumerate().map(|(i, p)| {
                MetadataResponsePartition::default()
                    .with_partition_index(i as i32)
                    .with_leader_id(p.leader.into())
                    .with_leader_epoch(p.epoch)
            });
            t.with_topic_id(topic.id).with_partitions(parts.collect())
        };
        let topics = match req.topics {
            Some(asked) if version >= 12 && asked.iter().any(|t| !t.topic_id.is_nil()) => asked
                .iter()
                .filter(|t| !t.topic_id.is_nil())
                .map(|t| match state.topic_name(t.topic_id) {
                    Some(name) => topic(name),
                    None => MetadataResponseTopic::default()
                        .with_name(None)
                        .with_topic_id(t.topic_id)
                        .with_error_code(E::UnknownTopicId.code()),
                })
                .collect(),
            Some(asked) if version > 0 || !asked.is_empty() => asked
                .iter()
                .map(|t| match &t.name {
                    Some(name) if t.topic_id.is_nil() => topic(&name.0),
                    name => MetadataResponseTopic::default()
                        .with_name(name.clone())
                        .with_topic_id(t.topic_id)
                        .with_error_code(E::InvalidRequest.code()),
                })
                .collect(),
            _ => state.topics.keys().map(|t| topic(t)).collect(),
        };
        MetadataResponse::default()
            .with_brokers(state.alive.iter().map(broker).collect())
            .with_controller_id(state.alive[0].into())
            .with_topics(topics)
    }

    fn create_topics(&self, req: CreateTopicsRequest) -> CreateTopicsResponse {
        let create = |t: &create_topics_request::CreatableTopic| {
            let result = CreatableTopicResult::default().with_name(t.name.clone());
            if self.partitions(&t.name.0) > 0 {
                return result.with_error_code(E::TopicAlreadyExists.code());
            }
            if t.num_partitions == 0 || t.num_partitions < -1 {
                return result.with_error_code(E::InvalidPartitions.code());
            }
            if req.validate_only {
                return result;
            }
            let count = t.num_partitions.max(1);
            self.create_topic(&t.name.0, count);
            // Metadata has the leaders before they know it themselves.
            let mut state = self.state();
            let Some(topic) = state.topics.get_mut(&*t.name.0) else {
                return result;
            };
            for p in &mut topic.partitions {
                let wait = self.sim.delay(Duration::from_millis(50));
                p.ready_at = Some(Instant::now() + wait);
            }
            let id = topic.id;
            drop(state);
            self.log(format_args!(
                "creates {} with {} partitions",
                &*t.name.0, count
            ));
            result.with_topic_id(id)
        };
        CreateTopicsResponse::default().with_topics(req.topics.iter().map(create).collect())
    }

    fn delete_topics(&self, version: i16, req: DeleteTopicsRequest) -> DeleteTopicsResponse {
        let mut state = self.state();
        let names = req.topic_names.into_iter().map(|n| (Some(n), Uuid::nil()));
        let ids = req.topics.into_iter().map(|t| (t.name, t.topic_id));
        let responses = names
            .chain(ids)
            .map(|(name, id)| {
                let (name, id, result) = match (name, id.is_nil()) {
                    (Some(name), true) => {
                        let id = state.delete_topic(&name.0);
                        (
                            Some(name),
                            id.unwrap_or_default(),
                            id.map(|_| ()).ok_or(E::UnknownTopicOrPartition),
                        )
                    }
                    (None, false) => match state.topic_name(id).map(text) {
                        Some(name) => {
                            state.delete_topic(&name);
                            (Some(TopicName(name)), id, Ok(()))
                        }
                        None => (None, id, Err(E::UnknownTopicId)),
                    },
                    (name, _) => (name, id, Err(E::InvalidRequest)),
                };
                DeletableTopicResult::default()
                    .with_name(name)
                    .with_topic_id(if version >= 6 { id } else { Uuid::nil() })
                    .with_error_code(code(result))
            })
            .collect();
        drop(state);
        self.touch();
        DeleteTopicsResponse::default().with_responses(responses)
    }

    fn list_offsets(&self, broker: i32, req: ListOffsetsRequest) -> ListOffsetsResponse {
        let mut state = self.state();
        let mut topics = Vec::new();
        for t in &req.topics {
            let mut parts = Vec::new();
            for p in &t.partitions {
                let answer =
                    ListOffsetsPartitionResponse::default().with_partition_index(p.partition_index);
                let result = state
                    .partition(&t.name.0, p.partition_index)
                    .ok_or(E::UnknownTopicOrPartition)
                    .and_then(|log| {
                        log.check_leader(broker, p.current_leader_epoch)?;
                        let offset = match (p.timestamp, req.isolation_level) {
                            (-1, 0) => log.end,
                            (-1, _) => log.stable_end(),
                            _ => 0,
                        };
                        Ok((offset, log.epoch_at(offset)))
                    });
                parts.push(match result {
                    Ok((offset, epoch)) => answer.with_offset(offset).with_leader_epoch(epoch),
                    Err(error) => answer
                        .with_error_code(error.code())
                        .with_offset(-1)
                        .with_leader_epoch(-1),
                });
            }
            topics.push(
                ListOffsetsTopicResponse::default()
                    .with_name(t.name.clone())
                    .with_partitions(parts),
            );
        }
        ListOffsetsResponse::default().with_topics(topics)
    }

    fn offset_for_leader_epoch(
        &self,
        broker: i32,
        req: OffsetForLeaderEpochRequest,
    ) -> OffsetForLeaderEpochResponse {
        let mut state = self.state();
        let topics = req
            .topics
            .into_iter()
            .map(|t| {
                let partitions = t
                    .partitions
                    .into_iter()
                    .map(|p| {
                        let result = state
                            .partition(&t.topic, p.partition)
                            .ok_or(E::UnknownTopicOrPartition)
                            .and_then(|log| {
                                log.check_leader(broker, p.current_leader_epoch)?;
                                Ok(log.epoch_end(p.leader_epoch))
                            });
                        let answer = LeaderEpochEnd::default().with_partition(p.partition);
                        match result {
                            Ok((epoch, end)) => {
                                answer.with_leader_epoch(epoch).with_end_offset(end)
                            }
                            Err(error) => answer
                                .with_error_code(error.code())
                                .with_leader_epoch(-1)
                                .with_end_offset(-1),
                        }
                    })
                    .collect();
                OffsetForLeaderTopicResult::default()
                    .with_topic(t.topic)
                    .with_partitions(partitions)
            })
            .collect();
        OffsetForLeaderEpochResponse::default().with_topics(topics)
    }

    fn produce(&self, broker: i32, version: i16, req: ProduceRequest) -> Result<ProduceResponse> {
        let mut state = self.state();
        let txn = req.transactional_id.as_ref().map(|t| t.0.to_string());
        let mut topics = Vec::new();
        let mut hinted = BTreeSet::new();
        for t in &req.topic_data {
            let mut parts = Vec::new();
            let name = if version >= 13 {
                state.topic_name(t.topic_id).map(str::to_string)
            } else {
                Some(t.name.0.to_string())
            };
            for p in &t.partition_data {
                let mut answer = PartitionProduceResponse::default()
                    .with_index(p.index)
                    .with_base_offset(-1);
                let Some(name) = &name else {
                    parts.push(answer.with_error_code(E::UnknownTopicId.code()));
                    continue;
                };
                let of = (name.clone(), p.index);
                let data = p.records.as_ref().context("a request without records")?;
                let h = Header::read(data).context("not exactly one batch")?;
                let allowed = match &txn {
                    Some(id) if h.transactional => state.verify(id, (h.producer_id, h.epoch), &of),
                    _ => Ok(()),
                };
                let result = match state.partition(&of.0, of.1) {
                    None => Err(E::UnknownTopicOrPartition),
                    Some(log) if !log.is_led_by(broker) => {
                        if version >= 10 {
                            hinted.insert(log.leader);
                            answer = answer.with_current_leader(
                                produce_response::LeaderIdAndEpoch::default()
                                    .with_leader_id(log.leader.into())
                                    .with_leader_epoch(log.epoch),
                            );
                        }
                        Err(E::NotLeaderOrFollower)
                    }
                    // The replicas are away, before or after the leader has stored the batch.
                    Some(_) if self.sim.fault(0.002) => Err(E::NotEnoughReplicas),
                    Some(log) => allowed.and_then(|()| log.produce(data, &h)),
                };
                let result = match result {
                    Ok(_) if self.sim.fault(0.002) => Err(E::NotEnoughReplicasAfterAppend),
                    result => result,
                };
                if let Err(e) = result {
                    self.log(format_args!("refuses a batch for {of:?}: {e:?}"));
                }
                parts.push(match result {
                    Ok(offset) => answer.with_base_offset(offset),
                    Err(e) => answer.with_error_code(e.code()),
                });
            }
            topics.push(
                TopicProduceResponse::default()
                    .with_name(t.name.clone())
                    .with_topic_id(t.topic_id)
                    .with_partition_responses(parts),
            );
        }
        drop(state);
        self.touch();
        let endpoints = hinted
            .into_iter()
            .map(|id| {
                produce_response::NodeEndpoint::default()
                    .with_node_id(id.into())
                    .with_host(text(&format!("kafka-{id}")))
                    .with_port(9092)
            })
            .collect();
        Ok(ProduceResponse::default()
            .with_responses(topics)
            .with_node_endpoints(endpoints))
    }

    async fn fetch(&self, broker: i32, version: i16, req: FetchRequest) -> FetchResponse {
        let deadline = Instant::now() + Duration::from_millis(req.max_wait_ms.max(0) as u64);
        let mut changed = self.changed.subscribe();
        loop {
            changed.mark_unchanged();
            let (response, bytes) = self.fetch_now(broker, version, &req);
            if bytes >= req.min_bytes.max(0) as usize {
                return response;
            }
            tokio::select! {
                biased;
                _ = changed.changed() => {}
                () = tokio::time::sleep_until(deadline) => return self.fetch_now(broker, version, &req).0,
            }
        }
    }

    /// What is there now, and how much. An error counts as something.
    fn fetch_now(&self, broker: i32, version: i16, req: &FetchRequest) -> (FetchResponse, usize) {
        let state = self.state();
        let (mut topics, mut total) = (Vec::new(), 0);
        let mut hinted = BTreeSet::new();
        for t in &req.topics {
            let name = if version >= 13 {
                state.topic_name(t.topic_id).ok_or(E::UnknownTopicId)
            } else {
                Ok(t.topic.0.as_str())
            };
            let mut parts = Vec::new();
            for p in &t.partitions {
                let answer = PartitionData::default()
                    .with_partition_index(p.partition)
                    .with_high_watermark(-1);
                let local = name.and_then(|name| {
                    state
                        .partition_view(name, p.partition)
                        .ok_or(E::UnknownTopicOrPartition)
                });
                let leader = local.and_then(|log| {
                    log.check_leader(broker, p.current_leader_epoch.max(-1))?;
                    Ok(log)
                });
                let log = match leader {
                    Ok(log) => log,
                    Err(error) => {
                        total += 1 << 20;
                        let mut answer = answer.with_error_code(error.code());
                        if version >= 16
                            && error == E::NotLeaderOrFollower
                            && let Ok(log) = local
                        {
                            hinted.insert(log.leader);
                            answer = answer.with_current_leader(
                                fetch_response::LeaderIdAndEpoch::default()
                                    .with_leader_id(log.leader.into())
                                    .with_leader_epoch(log.epoch),
                            );
                        }
                        parts.push(answer);
                        continue;
                    }
                };
                let mut divergence = None;
                let mut out_of_range = p.fetch_offset < 0;
                if version >= 12
                    && p.last_fetched_epoch >= 0
                    && !out_of_range
                    && self.diverging_fetch.load(Relaxed)
                {
                    let (epoch, end) = log.epoch_end(p.last_fetched_epoch);
                    if epoch == -1 {
                        out_of_range = true;
                    } else if epoch < p.last_fetched_epoch || end < p.fetch_offset {
                        divergence = Some(
                            EpochEndOffset::default()
                                .with_epoch(epoch)
                                .with_end_offset(end),
                        );
                    }
                }
                let stable = log.stable_end();
                let answer = answer
                    .with_high_watermark(log.end)
                    .with_last_stable_offset(stable)
                    .with_log_start_offset(0);
                if let Some(epoch) = divergence {
                    total += 1 << 20;
                    parts.push(answer.with_diverging_epoch(epoch));
                    continue;
                }
                if out_of_range || p.fetch_offset > log.end {
                    total += 1 << 20;
                    parts.push(answer.with_error_code(E::OffsetOutOfRange.code()));
                    continue;
                }
                let end = if req.isolation_level == 0 {
                    log.end
                } else {
                    stable
                };
                let mut data = BytesMut::new();
                let first = log.batches.partition_point(|b| b.last < p.fetch_offset);
                let mut upto = p.fetch_offset;
                // Not always as much as possible, so that tasks see chunks of all sizes.
                let most = self.sim.dice().usize(1..40);
                for b in log.batches[first..]
                    .iter()
                    .take(most)
                    .take_while(|b| b.last < end)
                {
                    if !data.is_empty()
                        && data.len() + b.data.len() > p.partition_max_bytes as usize
                    {
                        break;
                    }
                    data.extend_from_slice(&b.data);
                    upto = b.last + 1;
                }
                total += data.len();
                let aborted = log
                    .aborted(p.fetch_offset, upto)
                    .into_iter()
                    .map(|(id, first)| {
                        AbortedTransaction::default()
                            .with_producer_id(id.into())
                            .with_first_offset(first)
                    });
                parts.push(
                    answer
                        .with_high_watermark(log.end)
                        .with_last_stable_offset(stable)
                        .with_aborted_transactions(
                            (req.isolation_level != 0).then(|| aborted.collect()),
                        )
                        .with_records(Some(data.freeze())),
                );
            }
            topics.push(
                FetchableTopicResponse::default()
                    .with_topic(t.topic.clone())
                    .with_topic_id(t.topic_id)
                    .with_partitions(parts),
            );
        }
        let endpoints = hinted
            .into_iter()
            .map(|id| {
                fetch_response::NodeEndpoint::default()
                    .with_node_id(id.into())
                    .with_host(text(&format!("kafka-{id}")))
                    .with_port(9092)
            })
            .collect();
        (
            FetchResponse::default()
                .with_responses(topics)
                .with_node_endpoints(endpoints),
            total,
        )
    }

    fn init_producer_id(
        self: &Arc<Self>,
        broker: i32,
        req: InitProducerIdRequest,
    ) -> InitProducerIdResponse {
        let result = match &req.transactional_id {
            None => {
                let mut state = self.state();
                state.next_producer_id += 1;
                Ok((state.next_producer_id - 1, 0))
            }
            Some(id) => {
                let here = self.state().txn_broker(&id.0) == broker;
                let timeout = Duration::from_millis(req.transaction_timeout_ms as u64);
                let known =
                    (req.producer_id.0 >= 0).then_some((req.producer_id.0, req.producer_epoch));
                match here {
                    true => self.init_producer(&id.0, known, timeout),
                    false => Err(E::NotCoordinator),
                }
            }
        };
        let answer = InitProducerIdResponse::default();
        match result {
            Ok((id, epoch)) => answer
                .with_producer_id(id.into())
                .with_producer_epoch(epoch),
            Err(e) => answer.with_error_code(e.code()),
        }
    }

    fn add_partitions(
        &self,
        broker: i32,
        req: AddPartitionsToTxnRequest,
    ) -> AddPartitionsToTxnResponse {
        let id = req.v3_and_below_transactional_id.0.to_string();
        let producer = (
            req.v3_and_below_producer_id.0,
            req.v3_and_below_producer_epoch,
        );
        let mut state = self.state();
        let here = state.txn_broker(&id) == broker;
        let topic = |t: &add_partitions_to_txn_request::AddPartitionsToTxnTopic| {
            let mut add = |p: &i32| {
                let result = match here {
                    true => state.add_partition(&id, producer, (t.name.0.to_string(), *p)),
                    false => Err(E::NotCoordinator),
                };
                AddPartitionsToTxnPartitionResult::default()
                    .with_partition_index(*p)
                    .with_partition_error_code(code(result))
            };
            let parts = t.partitions.iter().map(&mut add).collect();
            AddPartitionsToTxnTopicResult::default()
                .with_name(t.name.clone())
                .with_results_by_partition(parts)
        };
        let topics = req.v3_and_below_topics.iter().map(topic).collect();
        AddPartitionsToTxnResponse::default().with_results_by_topic_v3_and_below(topics)
    }

    fn txn_offset_commit(
        &self,
        broker: i32,
        req: TxnOffsetCommitRequest,
    ) -> TxnOffsetCommitResponse {
        let name = req.group_id.0.to_string();
        let producer = (req.producer_id.0, req.producer_epoch);
        let mut state = self.state();
        let here = state.group_broker(&name) == broker;
        let group = state.group(&name);
        let mut topics = Vec::new();
        for t in &req.topics {
            let mut parts = Vec::new();
            for p in &t.partitions {
                let metadata = p.committed_metadata.as_ref().map_or("", |m| m).to_string();
                let of = (t.name.0.to_string(), p.partition_index);
                let result = match here {
                    true => group.txn_commit(producer, of, (p.committed_offset, metadata)),
                    false => Err(E::NotCoordinator),
                };
                parts.push(
                    TxnOffsetCommitResponsePartition::default()
                        .with_partition_index(p.partition_index)
                        .with_error_code(code(result)),
                );
            }
            topics.push(
                TxnOffsetCommitResponseTopic::default()
                    .with_name(t.name.clone())
                    .with_partitions(parts),
            );
        }
        TxnOffsetCommitResponse::default().with_topics(topics)
    }

    fn offset_fetch(&self, broker: i32, req: OffsetFetchRequest) -> OffsetFetchResponse {
        let name = req.group_id.0.to_string();
        let mut state = self.state();
        if state.group_broker(&name) != broker {
            return OffsetFetchResponse::default().with_error_code(E::NotCoordinator.code());
        }
        let group = state.group(&name);
        let mut topics = Vec::new();
        let asked = req.topics.unwrap_or_else(|| {
            // Without topics, it is about everything that the group has.
            let mut all = BTreeMap::<String, Vec<i32>>::new();
            for (topic, p) in group.offsets.keys() {
                all.entry(topic.clone()).or_default().push(*p);
            }
            let all = all.into_iter().map(|(topic, parts)| {
                OffsetFetchRequestTopic::default()
                    .with_name(TopicName(text(&topic)))
                    .with_partition_indexes(parts)
            });
            all.collect()
        });
        for t in asked {
            let mut parts = Vec::new();
            for p in &t.partition_indexes {
                let of = (t.name.0.to_string(), *p);
                let answer = OffsetFetchResponsePartition::default()
                    .with_partition_index(*p)
                    .with_committed_offset(-1);
                parts.push(match group.offsets.get(&of) {
                    _ if req.require_stable && group.is_pending(&of) => {
                        answer.with_error_code(E::UnstableOffsetCommit.code())
                    }
                    Some((offset, metadata)) => answer
                        .with_committed_offset(*offset)
                        .with_metadata(Some(text(metadata))),
                    None => answer,
                });
            }
            topics.push(
                OffsetFetchResponseTopic::default()
                    .with_name(t.name.clone())
                    .with_partitions(parts),
            );
        }
        OffsetFetchResponse::default().with_topics(topics)
    }
}

fn encode<R: Request>(id: i32, version: i16, response: &R::Response) -> Result<Bytes> {
    let mut out = BytesMut::new();
    ResponseHeader::default()
        .with_correlation_id(id)
        .encode(&mut out, R::Response::header_version(version))?;
    response.encode(&mut out, version)?;
    Ok(out.freeze())
}
