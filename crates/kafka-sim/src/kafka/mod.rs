//! A Kafka cluster, as far as our client uses one.

mod decided;
mod fetch;
mod group;
mod log;
mod sasl;
mod topic_admin;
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
use kafka_protocol::messages::create_partitions_response::CreatePartitionsTopicResult;
use kafka_protocol::messages::delete_records_response::{
    DeleteRecordsPartitionResult, DeleteRecordsTopicResult,
};
use kafka_protocol::messages::delete_topics_response::DeletableTopicResult;
use kafka_protocol::messages::list_offsets_response::{
    ListOffsetsPartitionResponse, ListOffsetsTopicResponse,
};
use kafka_protocol::messages::metadata_response::{
    MetadataResponseBroker, MetadataResponsePartition, MetadataResponseTopic,
};
use kafka_protocol::messages::offset_for_leader_epoch_response::{
    EpochEndOffset as LeaderEpochEnd, OffsetForLeaderTopicResult,
};
use kafka_protocol::messages::produce_response::{PartitionProduceResponse, TopicProduceResponse};
use kafka_protocol::messages::*;
use kafka_protocol::protocol::{Decodable, Encodable, HeaderVersion, Request, StrBytes};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::Notify;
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

    /// A classic member successfully synced at this generation.
    fn classic_assignment(&self, _request: &SyncGroupRequest) {}

    /// A consumer heartbeat returned this epoch to a member.
    fn consumer_assignment(
        &self,
        _group: &str,
        _member: &str,
        _instance: Option<&str>,
        _epoch: i32,
    ) {
    }

    /// The coordinator rejected the wire request after advancing beyond the member's generation or epoch.
    fn stale_transaction_offsets(&self, _request: &TxnOffsetCommitRequest, _current: i32) {}
}

enum Reply {
    Frame(Bytes),
    NoAck,
    SupersededJoin,
}

pub struct Cluster {
    watcher: Option<Arc<dyn Watcher>>,
    sim: Arc<Sim>,
    era: Era,
    sasl: Mutex<Option<Arc<SaslConfig>>>,
    tls: Mutex<Option<Arc<rustls::ServerConfig>>>,
    throttle_ms: AtomicI32,
    min_session_timeout_ms: AtomicI32,
    diverging_fetch: AtomicBool,
    transaction_v2: AtomicBool,
    auto_topic_creation: AtomicBool,
    redpanda: AtomicBool,
    state: Mutex<State>,
    /// Wake in registration order. A watch channel shards waiters at random.
    changed: Notify,
    /// Connections need not wake up for every record.
    stopped: Notify,
}

#[derive(Default)]
pub struct State {
    topics: BTreeMap<String, Topic>,
    names_by_id: BTreeMap<Uuid, String>,
    fetch_sessions: BTreeMap<i32, fetch::Sessions>,
    racks: BTreeMap<i32, StrBytes>,
    rack_aware: bool,
    next_topic_id: u128,
    txns: BTreeMap<String, Txn>,
    groups: BTreeMap<String, Group>,
    catalog: group::Catalog,
    next_producer_id: i64,
    decided: Option<decided::Archive>,
    /// Added to the numbers of coordinators, so they can move.
    shift: i32,
    broker_count: i32,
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
        Self::start_with(sim, era, None, None, BROKERS)
    }

    pub fn start_secured(sim: Arc<Sim>, era: Era, sasl: SaslConfig) -> Arc<Self> {
        Self::start_with(sim, era, None, Some(sasl), BROKERS)
    }

    /// From now on, logins need these passwords and tokens. Whoever is in stays in.
    pub fn set_sasl(&self, sasl: SaslConfig) {
        *self.sasl.lock().expect("no panics here") = Some(Arc::new(sasl));
    }

    /// New connections are with TLS from now on.
    pub fn set_tls(&self, listener: &crate::tls::Listener<'_>) {
        self.set_tls_config(listener.config(&self.sim));
    }

    pub fn set_tls_config(&self, config: Arc<rustls::ServerConfig>) {
        *self.tls.lock().expect("no panics here") = Some(config);
    }

    fn sasl(&self) -> Option<Arc<SaslConfig>> {
        self.sasl.lock().expect("no panics here").clone()
    }

    /// `watcher` hears of each commit of offsets in a transaction.
    pub fn start_watched(sim: Arc<Sim>, watcher: Option<Arc<dyn Watcher>>) -> Arc<Self> {
        Self::start_with(sim, Era::default(), watcher, None, BROKERS)
    }

    #[cfg(feature = "containers")]
    pub(crate) fn start_single(sim: Arc<Sim>, era: Era) -> Arc<Self> {
        Self::start_with(sim, era, None, None, 1)
    }

    fn start_with(
        sim: Arc<Sim>,
        era: Era,
        watcher: Option<Arc<dyn Watcher>>,
        sasl: Option<SaslConfig>,
        broker_count: i32,
    ) -> Arc<Self> {
        let state = State {
            broker_count,
            alive: (0..broker_count).collect(),
            ..Default::default()
        };
        let cluster = Arc::new(Cluster {
            watcher,
            sim,
            era,
            sasl: Mutex::new(sasl.map(Arc::new)),
            tls: Mutex::default(),
            throttle_ms: AtomicI32::new(0),
            min_session_timeout_ms: AtomicI32::new(6_000),
            diverging_fetch: AtomicBool::new(true),
            transaction_v2: AtomicBool::new(false),
            auto_topic_creation: AtomicBool::new(false),
            redpanda: AtomicBool::new(false),
            state: Mutex::new(state),
            changed: Notify::new(),
            stopped: Notify::new(),
        });
        let weak = Arc::downgrade(&cluster);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(100)).await;
                let Some(cluster) = weak.upgrade() else {
                    return;
                };
                cluster.expire_txns();
                if cluster.state().tick_groups() {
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
        self.changed.notify_waiters();
    }

    async fn wait_until<T>(&self, mut f: impl FnMut(&mut State) -> Option<T>) -> T {
        loop {
            let changed = self.changed.notified();
            if let Some(done) = f(&mut self.state()) {
                return done;
            }
            changed.await;
        }
    }

    // What happens to the cluster.

    pub fn is_up(&self, broker: i32) -> bool {
        self.state().alive.contains(&broker)
    }

    pub async fn down(&self, broker: i32) {
        loop {
            let stopped = self.stopped.notified();
            if !self.is_up(broker) {
                return;
            }
            stopped.await;
        }
    }

    /// Its partitions and coordinators move to others.
    pub fn stop_broker(&self, broker: i32) {
        let mut state = self.state();
        if state.alive.len() == 1 || !state.alive.contains(&broker) {
            return;
        }
        state.alive.retain(|b| *b != broker);
        if let Some(cache) = state.fetch_sessions.get_mut(&broker) {
            cache.evict();
        }
        let alive = state.alive.clone();
        for p in state.topics.values_mut().flat_map(|t| &mut t.partitions) {
            if p.leader == broker {
                self.move_partition(p, &alive);
            }
        }
        drop(state);
        self.log(format_args!("broker {broker} stops"));
        self.stopped.notify_waiters();
        self.touch();
    }

    pub fn start_brokers(&self) {
        let mut state = self.state();
        let count = state.broker_count;
        state.alive = (0..count).collect();
        drop(state);
        self.log(format_args!("all brokers are up"));
        self.touch();
    }

    pub fn move_leaders(&self) {
        let mut state = self.state();
        let alive = state.alive.clone();
        for p in state.topics.values_mut().flat_map(|t| &mut t.partitions) {
            if self.sim.dice().u8(..3) == 0 {
                self.move_partition(p, &alive);
            }
        }
        state.shift += self.sim.dice().i32(0..3);
        drop(state);
        self.log(format_args!("leaders and coordinators move"));
        self.touch();
    }

    fn move_partition(&self, log: &mut Partition, alive: &[i32]) {
        let eligible: Vec<_> = alive
            .iter()
            .copied()
            .filter(|id| log.has_replica(*id))
            .collect();
        if !eligible.is_empty() {
            log.elect(eligible[self.sim.dice().usize(..eligible.len())]);
        }
    }

    // For the test itself, without any connection.

    pub fn set_broker_rack(&self, broker: i32, rack: &str) {
        self.state().racks.insert(broker, text(rack));
    }

    /// Enables rack-aware reads and honors replication assignments for topics created over the wire.
    pub fn set_rack_aware_reads(&self, enabled: bool) {
        self.state().rack_aware = enabled;
    }

    /// Set `group.min.session.timeout.ms` for subsequent classic joins. The default is six seconds.
    /// Panics unless the minimum is between one millisecond and the broker maximum of 30 minutes.
    pub fn set_min_session_timeout(&self, minimum: Duration) {
        assert!((Duration::from_millis(1)..=Duration::from_secs(1800)).contains(&minimum));
        self.min_session_timeout_ms
            .store(minimum.as_millis() as i32, Relaxed);
    }

    /// Enable KIP-890 on a 4.1 cluster before connecting any clients.
    pub fn set_transaction_v2(&self, enabled: bool) {
        self.transaction_v2
            .store(enabled && self.era == Era::Kafka4_1, Relaxed);
    }

    /// Allow a named Metadata request to create a missing topic.
    pub fn set_auto_topic_creation(&self, enabled: bool) {
        self.auto_topic_creation.store(enabled, Relaxed);
    }

    /// Choose Redpanda-specific wire semantics instead of Apache Kafka’s.
    pub fn set_redpanda_mode(&self, enabled: bool) {
        self.redpanda.store(enabled, Relaxed);
        self.set_diverging_fetch(!enabled);
    }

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
        if log.leader == leader
            || !log.has_replica(leader)
            || truncate.is_some_and(|o| o < log.start || o > log.end)
        {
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
        self.append_batch(topic, partition, b);
    }

    /// A fetch may stop between batches but never in the middle of one.
    pub fn append_batch(&self, topic: &str, partition: i32, mut b: BatchBuilder) {
        let data = b.finish(
            kafka_client::compression::KafkaCompression::None,
            Stamp::NONE,
        );
        let data = data.expect("nothing to compress");
        let header = Header::read(&data).expect("we wrote it");
        let mut state = self.state();
        let p = state.partition(topic, partition).expect("the topic exists");
        p.produce(&data, &header, false)
            .expect("without a producer ID");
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
        let start = p.start;
        p.batches
            .iter()
            .filter(|b| b.last >= start)
            .for_each(|b| data.extend_from_slice(&b.data));
        drop(state);
        let (mut all, mut buf) = (Vec::new(), Vec::new());
        for b in batches(data.freeze())? {
            if let Some(commits) = b.marker()? {
                all.push(Raw::Marker(commits));
                continue;
            }
            for r in b.records(&mut buf)? {
                let r = r?;
                if r.offset >= start {
                    all.push(Raw::Record(b.producer_id, seen(r)));
                }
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
        let (start, stable) = (p.start, p.stable_end());
        let mut data = BytesMut::new();
        for b in p
            .batches
            .iter()
            .filter(|b| b.last >= start && b.last < stable)
        {
            data.extend_from_slice(&b.data);
        }
        let aborted = p.aborted(start, stable);
        drop(state);
        let (mut all, mut buf) = (Vec::new(), Vec::new());
        for b in committed(batches(data.freeze())?, &aborted)? {
            for r in b.records(&mut buf)? {
                let r = r?;
                if r.offset >= start {
                    all.push(map(r));
                }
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
        let committed = state.group(group).offsets.get(&of).map(|p| p.value.clone());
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
            .map(|(of, offset)| (of, &offset.value))
            .chain(
                pending
                    .into_iter()
                    .flat_map(|id| group.pending_offsets(id, false)),
            )
            .filter(|((_, p), _)| *p == partition)
            .filter_map(|(_, (_, meta))| {
                let (fields, by) = meta.split_once(' ')?;
                let epoch = fields
                    .strip_prefix("t2:")
                    .or_else(|| fields.strip_prefix("t3:"))?
                    .split_once(':')?
                    .0;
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
    pub async fn serve(
        self: Arc<Self>,
        broker: i32,
        io: impl AsyncRead + AsyncWrite + Send + Unpin + 'static,
    ) {
        let tls = self.tls.lock().expect("no panics here").clone();
        let Some(config) = tls else {
            return self.talk(broker, io).await;
        };
        let io = tokio::select! {
            biased;
            () = self.down(broker) => return,
            io = tokio_rustls::TlsAcceptor::from(config).accept(io) => io,
        };
        match io {
            Ok(io) => self.talk(broker, io).await,
            Err(e) => self.log(format_args!("no TLS with a client: {e}")),
        }
    }

    async fn talk(
        self: Arc<Self>,
        broker: i32,
        mut io: impl AsyncRead + AsyncWrite + Send + Unpin,
    ) {
        let serve = async {
            let mut login = sasl::Login::new(self.sasl().is_some());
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
                    let reply = login.authenticate(self.sasl().as_deref(), &frame, &self.sim);
                    if reply.error_code != 0 {
                        return Err(io::Error::from(io::ErrorKind::PermissionDenied).into());
                    }
                    (Reply::Frame(reply.auth_bytes), Duration::ZERO)
                } else {
                    self.answer(broker, frame.into(), &mut login).await?
                };
                let resume = Instant::now() + throttle;
                match answer {
                    Reply::NoAck => continue,
                    Reply::SupersededJoin => {
                        // The callback is gone. Keep this connection muted until the peer
                        // closes, without dispatching any requests queued behind the join.
                        tokio::io::copy(&mut io, &mut tokio::io::sink()).await?;
                        return Ok(());
                    }
                    Reply::Frame(answer) => {
                        let mut out = BytesMut::with_capacity(answer.len() + 4);
                        out.put_i32(answer.len() as i32);
                        out.extend_from_slice(&answer);
                        io.write_all(&out).await?;
                    }
                }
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
        // The end is announced, unless the broker is gone.
        let _ = io.shutdown().await;
        if let Err(e) = result
            && e.downcast_ref::<std::io::Error>().is_none()
        {
            // Something that the simulation does not know (D-6).
            self.sim.fail(format!("kafka: {e:#}"));
        }
    }

    async fn answer(
        self: &Arc<Self>,
        broker: i32,
        mut frame: Bytes,
        login: &mut sasl::Login,
    ) -> Result<(Reply, Duration)> {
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
        let redpanda = self.redpanda.load(Relaxed);
        let transaction_v2 = !redpanda && self.transaction_v2.load(Relaxed);
        if !self.era.accepts(api, version, transaction_v2, redpanda) {
            return match api {
                ApiKey::ApiVersions => {
                    encode::<ApiVersionsRequest>(id, 0, &self.era.unsupported(redpanda))
                        .map(|frame| (Reply::Frame(frame), Duration::ZERO))
                }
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
                    .map(|frame| (Reply::Frame(frame), Duration::from_millis(throttle as u64)))
            }};
        }
        match api {
            ApiKey::ApiVersions => {
                answer!(ApiVersionsRequest, |req| self.era.api_versions(
                    version,
                    &req,
                    transaction_v2,
                    redpanda
                ))
            }
            ApiKey::SaslHandshake => {
                let req = SaslHandshakeRequest::decode(&mut frame, version)?;
                let response = login.handshake(self.sasl().as_deref(), &req.mechanism, version);
                Ok((
                    Reply::Frame(encode::<SaslHandshakeRequest>(id, version, &response)?),
                    Duration::ZERO,
                ))
            }
            ApiKey::SaslAuthenticate => {
                let req = SaslAuthenticateRequest::decode(&mut frame, version)?;
                let response =
                    login.authenticate(self.sasl().as_deref(), &req.auth_bytes, &self.sim);
                Ok((
                    Reply::Frame(encode::<SaslAuthenticateRequest>(id, version, &response)?),
                    Duration::ZERO,
                ))
            }
            ApiKey::Metadata => answer!(MetadataRequest, |req| self.metadata(version, req)),
            ApiKey::CreateTopics => {
                answer!(CreateTopicsRequest, |req| self.create_topics(version, req))
            }
            ApiKey::DeleteRecords => {
                answer!(DeleteRecordsRequest, |req| self.delete_records(broker, req))
            }
            ApiKey::DeleteTopics => {
                answer!(DeleteTopicsRequest, |req| self.delete_topics(version, req))
            }
            ApiKey::ListOffsets => {
                answer!(ListOffsetsRequest, |req| self
                    .list_offsets(broker, version, req))
            }
            ApiKey::Produce => {
                let req = ProduceRequest::decode(&mut frame, version)?;
                let acks = req.acks;
                let mut response = self.produce(broker, version, req).await;
                if acks == 0 {
                    let failed = response
                        .responses
                        .iter()
                        .any(|topic| topic.partition_responses.iter().any(|p| p.error_code != 0));
                    if failed {
                        return Err(io::Error::from(io::ErrorKind::ConnectionAborted).into());
                    }
                    return Ok((Reply::NoAck, Duration::ZERO));
                }
                let throttle = self.throttle_ms.load(Relaxed);
                response.throttle_time_ms = throttle;
                Ok((
                    Reply::Frame(encode::<ProduceRequest>(id, version, &response)?),
                    Duration::from_millis(throttle as u64),
                ))
            }
            ApiKey::Fetch => answer!(FetchRequest, |req| self.fetch(broker, version, req).await),
            ApiKey::OffsetForLeaderEpoch => answer!(OffsetForLeaderEpochRequest, |req| self
                .offset_for_leader_epoch(broker, req)),
            ApiKey::FindCoordinator => answer!(FindCoordinatorRequest, |req| self
                .find_coordinator(version, req)),
            ApiKey::InitProducerId => {
                answer!(InitProducerIdRequest, |req| self
                    .handle_init_producer_id(broker, version, req))
            }
            ApiKey::AddPartitionsToTxn => {
                answer!(AddPartitionsToTxnRequest, |req| self
                    .handle_add_partitions(broker, version, req))
            }
            ApiKey::AddOffsetsToTxn => {
                answer!(AddOffsetsToTxnRequest, |req| self
                    .handle_add_offsets(broker, version, req))
            }
            ApiKey::TxnOffsetCommit => {
                answer!(TxnOffsetCommitRequest, |req| self
                    .handle_txn_offset_commit(broker, version, req))
            }
            ApiKey::EndTxn => answer!(EndTxnRequest, |req| {
                let id = req.transactional_id.0.as_str();
                let here = self.state().txn_broker(id) == broker;
                let identity = (req.producer_id.0, req.producer_epoch);
                let result = if !here {
                    Err(E::NotCoordinator)
                } else if version >= 5 {
                    self.end_txn_v2(id, identity, req.committed)
                } else {
                    self.end_txn(id, identity, req.committed).map(|()| (-1, -1))
                };
                match result {
                    Ok((pid, epoch)) => EndTxnResponse::default()
                        .with_producer_id(pid.into())
                        .with_producer_epoch(epoch),
                    Err(error) => EndTxnResponse::default()
                        .with_error_code(txn::wire_fenced(error, version, 2).code())
                        .with_producer_id((-1).into())
                        .with_producer_epoch(-1),
                }
            }),
            ApiKey::OffsetCommit => {
                answer!(OffsetCommitRequest, |req| self
                    .offset_commit(broker, version, req))
            }
            ApiKey::DeleteGroups => {
                answer!(DeleteGroupsRequest, |req| self.delete_groups(broker, req))
            }
            ApiKey::OffsetDelete => {
                answer!(OffsetDeleteRequest, |req| self.offset_delete(broker, req))
            }
            ApiKey::ConsumerGroupHeartbeat => answer!(ConsumerGroupHeartbeatRequest, |req| self
                .consumer_heartbeat(broker, version, header.client_id.unwrap_or_default(), req)),
            ApiKey::ConsumerGroupDescribe => answer!(ConsumerGroupDescribeRequest, |req| self
                .consumer_describe(broker, version, req)),
            ApiKey::DescribeGroups => answer!(DescribeGroupsRequest, |req| self
                .describe_groups(broker, version, req)),
            ApiKey::ListGroups => answer!(ListGroupsRequest, |req| self.list_groups(broker, req)),
            ApiKey::CreatePartitions => answer!(CreatePartitionsRequest, |req| self
                .create_partitions(broker, req)),
            ApiKey::OffsetFetch => {
                answer!(OffsetFetchRequest, |req| self
                    .offset_fetch(broker, version, req))
            }
            ApiKey::JoinGroup => answer!(JoinGroupRequest, |req| {
                let Some(response) = self
                    .join_reply(broker, version, header.client_id.unwrap_or_default(), req)
                    .await
                else {
                    return Ok((Reply::SupersededJoin, Duration::ZERO));
                };
                response
            }),
            ApiKey::SyncGroup => answer!(SyncGroupRequest, |req| self
                .sync(broker, version, req)
                .await),
            ApiKey::Heartbeat => answer!(HeartbeatRequest, |req| {
                let result = self.heartbeat(broker, &req);
                HeartbeatResponse::default().with_error_code(code(result))
            }),
            ApiKey::LeaveGroup => {
                answer!(LeaveGroupRequest, |req| self.leave(broker, version, req))
            }
            other => bail!("{other:?} is not simulated"),
        }
    }

    fn metadata(&self, version: i16, req: MetadataRequest) -> MetadataResponse {
        let mut state = self.state();
        let mut creating = BTreeSet::new();
        if self.auto_topic_creation.load(Relaxed)
            && req.allow_auto_topic_creation
            && let Some(asked) = &req.topics
            && asked.iter().all(|t| t.topic_id.is_nil())
        {
            for name in asked.iter().filter_map(|t| t.name.as_ref()) {
                if topic_admin::valid_topic_name(&name.0)
                    && !state.topics.contains_key(name.0.as_str())
                {
                    let leader = state.alive[0];
                    self.install_topic(&mut state, &name.0, vec![Partition::new(leader)]);
                    creating.insert(name.0.as_str());
                }
            }
        }
        let broker = |b: &i32| {
            MetadataResponseBroker::default()
                .with_node_id((*b).into())
                .with_host(text(&format!("kafka-{b}")))
                .with_port(9092)
                .with_rack(if version >= 1 {
                    state.racks.get(b).cloned()
                } else {
                    None
                })
        };
        let topic = |name: &str| {
            let t = MetadataResponseTopic::default().with_name(Some(TopicName(text(name))));
            if creating.contains(name) {
                return t.with_error_code(E::UnknownTopicOrPartition.code());
            }
            let Some(topic) = state.topics.get(name) else {
                let error = if topic_admin::valid_topic_name(name) {
                    E::UnknownTopicOrPartition
                } else {
                    E::InvalidTopicException
                };
                return t.with_error_code(error.code());
            };
            let parts = topic.partitions.iter().enumerate().map(|(i, p)| {
                MetadataResponsePartition::default()
                    .with_partition_index(i as i32)
                    .with_leader_id(p.leader.into())
                    .with_leader_epoch(if version >= 7 { p.epoch } else { -1 })
                    .with_replica_nodes(
                        (0..state.broker_count)
                            .filter(|id| p.has_replica(*id))
                            .map(Into::into)
                            .collect(),
                    )
                    .with_isr_nodes(
                        state
                            .alive
                            .iter()
                            .filter(|id| p.has_replica(**id))
                            .map(|&id| id.into())
                            .collect(),
                    )
                    .with_offline_replicas(
                        (0..state.broker_count)
                            .filter(|id| {
                                version >= 5 && p.has_replica(*id) && !state.alive.contains(id)
                            })
                            .map(Into::into)
                            .collect(),
                    )
                    .with_error_code(if state.alive.contains(&p.leader) {
                        0
                    } else {
                        E::LeaderNotAvailable.code()
                    })
            });
            t.with_topic_id(if version >= 10 { topic.id } else { Uuid::nil() })
                .with_partitions(parts.collect())
        };
        let topics = match &req.topics {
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
            .with_controller_id(if version >= 1 {
                state.alive[0].into()
            } else {
                (-1).into()
            })
            .with_topics(topics)
    }

    fn create_partitions(
        &self,
        broker: i32,
        req: CreatePartitionsRequest,
    ) -> CreatePartitionsResponse {
        let mut state = self.state();
        let alive = state.alive.clone();
        let broker_count = state.broker_count;
        let mut grow = |t: create_partitions_request::CreatePartitionsTopic| -> Result<(), E> {
            if alive[0] != broker {
                return Err(E::NotController);
            }
            let topic = state
                .topics
                .get_mut(t.name.0.as_str())
                .ok_or(E::UnknownTopicOrPartition)?;
            let before = topic.partitions.len();
            let count = usize::try_from(t.count).map_err(|_| E::InvalidPartitions)?;
            if count <= before || count > 100_000 {
                return Err(E::InvalidPartitions);
            }
            let replicas = topic
                .partitions
                .first()
                .and_then(|p| p.replicas.as_ref())
                .map(BTreeSet::len);
            let n = count - before;
            if t.assignments.as_ref().is_some_and(|a| a.len() != n) {
                return Err(E::InvalidReplicaAssignment);
            }
            let mut add = Vec::new();
            for i in before..count {
                let mut p = Partition::new(alive[i % alive.len()]);
                if let Some(assignments) = &t.assignments {
                    let ids = &assignments[i - before].broker_ids;
                    let assigned: BTreeSet<_> = ids.iter().map(|b| b.0).collect();
                    if ids.is_empty()
                        || assigned.len() != ids.len()
                        || replicas.is_some_and(|n| n != ids.len())
                        || ids.iter().any(|b| !(0..broker_count).contains(&b.0))
                    {
                        return Err(E::InvalidReplicaAssignment);
                    }
                    p.leader = ids[0].0;
                    p.replicas = Some(assigned);
                } else if let Some(n) = replicas {
                    if n > alive.len() {
                        return Err(E::InvalidReplicationFactor);
                    }
                    p.replicas = Some((0..n).map(|j| alive[(i + j) % alive.len()]).collect());
                }
                add.push(p);
            }
            if !req.validate_only {
                topic.partitions.extend(add);
            }
            Ok(())
        };
        let results = req
            .topics
            .into_iter()
            .map(|t| {
                let answer = CreatePartitionsTopicResult::default().with_name(t.name.clone());
                answer.with_error_code(code(grow(t)))
            })
            .collect();
        drop(state);
        self.touch();
        CreatePartitionsResponse::default().with_results(results)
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

    fn delete_records(&self, broker: i32, req: DeleteRecordsRequest) -> DeleteRecordsResponse {
        let mut state = self.state();
        let topics = req
            .topics
            .into_iter()
            .map(|t| {
                let partitions = t
                    .partitions
                    .into_iter()
                    .map(|p| {
                        let answer = DeleteRecordsPartitionResult::default()
                            .with_partition_index(p.partition_index);
                        let low = state
                            .partition(&t.name, p.partition_index)
                            .ok_or(E::UnknownTopicOrPartition)
                            .and_then(|log| {
                                log.check_leader(broker, -1)?;
                                log.delete_records(p.offset)
                            });
                        match low {
                            Ok(offset) => answer.with_low_watermark(offset),
                            Err(error) => {
                                answer.with_low_watermark(-1).with_error_code(error.code())
                            }
                        }
                    })
                    .collect();
                DeleteRecordsTopicResult::default()
                    .with_name(t.name)
                    .with_partitions(partitions)
            })
            .collect();
        drop(state);
        self.touch();
        DeleteRecordsResponse::default().with_topics(topics)
    }

    fn list_offsets(
        &self,
        broker: i32,
        version: i16,
        req: ListOffsetsRequest,
    ) -> ListOffsetsResponse {
        let state = self.state();
        let old_timestamps =
            !self.redpanda.load(Relaxed) && matches!(self.era, Era::Kafka2_1 | Era::Kafka2_8);
        let mut topics = Vec::new();
        for t in &req.topics {
            let mut parts = Vec::new();
            for p in &t.partitions {
                let missing = ListOffsetsPartitionResponse::default()
                    .with_partition_index(p.partition_index)
                    .with_offset(-1)
                    .with_timestamp(-1)
                    .with_leader_epoch(-1);
                let min_version = match p.timestamp {
                    _ if old_timestamps => 0,
                    -3 => 7,
                    -4 => 8,
                    -5 => 9,
                    -2.. => 0,
                    _ => i16::MAX,
                };
                let result = if version < min_version {
                    Err(E::UnsupportedVersion)
                } else {
                    state
                        .partition_view(&t.name, p.partition_index)
                        .ok_or(E::UnknownTopicOrPartition)
                        .and_then(|log| {
                            log.check_read(broker, p.current_leader_epoch, req.replica_id.0 == -2)?;
                            let end = if req.replica_id.0 == -1 && req.isolation_level != 0 {
                                log.stable_end()
                            } else {
                                log.end
                            };
                            match p.timestamp {
                                -1 => Ok(Some((end, -1, log.epoch))),
                                -2 => Ok(Some((log.start, -1, log.epoch_at(log.start)))),
                                -4 if !old_timestamps => {
                                    Ok(Some((log.start, -1, log.epoch_at(log.start))))
                                }
                                -5 if !old_timestamps => Ok(None), // There is no remote tier.
                                time => log
                                    .offset_by_timestamp(time, !old_timestamps && time == -3)
                                    .map(|result| result.filter(|(o, _, _)| *o < end)),
                            }
                        })
                };
                parts.push(match result {
                    Ok(Some((offset, time, epoch))) => missing
                        .with_offset(offset)
                        .with_timestamp(time)
                        .with_leader_epoch(if version >= 4 { epoch } else { -1 }),
                    Ok(None) => missing,
                    Err(error) => missing.with_error_code(error.code()),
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

    // A pending marker is the only source of ConcurrentTransactions in add_partition_v2.
    // Start the leader guards before waiting, but do not append even unrelated batches yet.
    fn pending_verification(
        &self,
        broker: i32,
        version: i16,
        req: &ProduceRequest,
        id: &str,
    ) -> bool {
        let mut state = self.state();
        let Some(txn) = state
            .txns
            .get(id)
            .filter(|txn| matches!(txn.phase, txn::Phase::Ending(_)))
        else {
            return false;
        };
        let current = (txn.producer_id, txn.epoch);
        let mut pending = false;
        for topic in &req.topic_data {
            let name = if version >= 13 {
                let Some(name) = state.topic_name(topic.topic_id) else {
                    continue;
                };
                name.to_string()
            } else {
                topic.name.0.to_string()
            };
            for part in &topic.partition_data {
                if let Some(h) = part.records.as_ref().and_then(|data| Header::read(data))
                    && h.transactional
                    && (h.producer_id, h.epoch) == current
                    && let Some(log) = state.partition(&name, part.index)
                    && log.is_led_by(broker)
                    && log.start_verification(&h, true).is_ok()
                {
                    pending = true;
                }
            }
        }
        pending
    }

    async fn produce(&self, broker: i32, version: i16, req: ProduceRequest) -> ProduceResponse {
        if version >= 12
            && !self.redpanda.load(Relaxed)
            && self.transaction_v2.load(Relaxed)
            && let Some(id) = &req.transactional_id
        {
            // ReplicaManager retries verification, not the Produce request. The broker's
            // default retry budget is independent of the client's Produce timeout.
            let start = Instant::now();
            while start.elapsed() < Duration::from_millis(100)
                && self.pending_verification(broker, version, &req, &id.0)
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
        let mut state = self.state();
        let txn = req.transactional_id.as_ref().map(|t| t.0.to_string());
        let redpanda = self.redpanda.load(Relaxed);
        let verifies = redpanda || matches!(self.era, Era::Kafka3_9 | Era::Kafka4_1);
        let v2 = version >= 12 && !redpanda && self.transaction_v2.load(Relaxed);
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
                if state.partition_view(&of.0, of.1).is_none() {
                    parts.push(answer.with_error_code(E::UnknownTopicOrPartition.code()));
                    continue;
                }
                let Some((data, h)) = p
                    .records
                    .as_ref()
                    .and_then(|data| Header::read(data).map(|header| (data, header)))
                else {
                    parts.push(answer.with_error_code(E::InvalidRecord.code()));
                    continue;
                };
                if version < 7 && data[22] & 7 == 4 {
                    parts.push(answer.with_error_code(E::UnsupportedCompressionType.code()));
                    continue;
                }
                if redpanda && !matches!(req.acks, -1..=1) {
                    parts.push(answer.with_error_code(E::InvalidRequiredAcks.code()));
                    continue;
                }
                let allowed = (|| {
                    if let Some(id) = &txn
                        && h.transactional
                        && verifies
                        && let Some(log) = state
                            .partition(&of.0, of.1)
                            .filter(|log| log.is_led_by(broker))
                    {
                        if !redpanda {
                            log.start_verification(&h, v2)?;
                        }
                        if v2 {
                            state.add_partition_v2(id, (h.producer_id, h.epoch), &of)?;
                        } else {
                            state.verify(id, (h.producer_id, h.epoch), &of, version)?;
                        }
                    }
                    Ok::<_, E>(())
                })();
                if let Err(e) = allowed {
                    parts.push(answer.with_error_code(e.code()));
                    continue;
                }
                if !matches!(req.acks, -1..=1) {
                    parts.push(answer.with_error_code(E::InvalidRequiredAcks.code()));
                    continue;
                }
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
                    Some(_) if !Header::checksum_matches(data) => Err(E::CorruptMessage),
                    Some(log) => log.produce(data, &h, self.era == Era::Kafka4_1 && !redpanda),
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
        ProduceResponse::default()
            .with_responses(topics)
            .with_node_endpoints(endpoints)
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

#[cfg(test)]
mod tests {
    use std::task::{Context, Wake, Waker};

    use super::*;
    use crate::Host;
    use crate::host::Health;

    fn check_order<F: Future>(wait: impl Fn() -> F, change: impl FnOnce()) {
        struct Record(usize, Arc<Mutex<Vec<usize>>>);

        impl Wake for Record {
            fn wake(self: Arc<Self>) {
                self.1.lock().unwrap().push(self.0);
            }
        }

        let seen = Arc::new(Mutex::new(Vec::new()));
        // More than one batch of wakers. Some requests time out before the change.
        let mut waiting: Vec<_> = (0..80).map(|_| Box::pin(wait())).collect();
        for (i, pending) in waiting.iter_mut().enumerate() {
            let wake = Waker::from(Arc::new(Record(i, seen.clone())));
            let mut cx = Context::from_waker(&wake);
            assert!(pending.as_mut().poll(&mut cx).is_pending());
        }
        waiting.drain(5..10);
        change();
        assert_eq!(
            *seen.lock().unwrap(),
            (0..5).chain(10..80).collect::<Vec<_>>()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn cluster_changes_wake_waiters_in_order() {
        let cluster = Cluster::start(Sim::new(1));
        check_order(|| cluster.wait_until(|_| None::<()>), || cluster.touch());
    }

    #[tokio::test(start_paused = true)]
    async fn connections_wake_in_order() {
        let cluster = Cluster::start(Sim::new(1));
        check_order(|| cluster.down(0), || cluster.stop_broker(0));
    }

    #[tokio::test(start_paused = true)]
    async fn a_connection_waits_for_its_own_broker() {
        let cluster = Cluster::start_with(Sim::new(1), Era::default(), None, None, 2);
        let mut down = Box::pin(cluster.down(1));
        assert!(futures::poll!(&mut down).is_pending());
        cluster.stop_broker(0);
        assert!(futures::poll!(&mut down).is_pending());
        cluster.start_brokers();
        assert!(cluster.is_up(0));
        assert!(!cluster.is_up(2));
        cluster.stop_broker(1);
        assert!(futures::poll!(&mut down).is_ready());
        assert!(!cluster.is_up(1));
    }

    #[tokio::test(start_paused = true)]
    async fn a_host_must_be_up_and_connected() {
        let host = Host::new("host".into());
        host.cut(1);
        host.set(Health::Hanging);
        let mut pass = Box::pin(host.pass_to(1));
        assert!(futures::poll!(&mut pass).is_pending());
        host.set(Health::Up);
        assert!(futures::poll!(&mut pass).is_pending());
        host.mend();
        assert!(futures::poll!(&mut pass).is_ready());
    }

    #[tokio::test(start_paused = true)]
    async fn hosts_wake_in_order() {
        let host = Host::new("host".into());
        host.set(Health::Hanging);
        check_order(|| host.pass(), || host.set(Health::Up));
    }
}
