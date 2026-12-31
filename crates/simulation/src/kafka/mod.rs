//! A Kafka cluster, as far as our client uses one.

mod decided;
mod group;
mod log;
mod txn;

use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use kafka_client::records::{BatchBuilder, HeadersRef, Stamp, batches, committed};
use kafka_protocol::error::ResponseError as E;
use kafka_protocol::messages::add_partitions_to_txn_response::{
    AddPartitionsToTxnPartitionResult, AddPartitionsToTxnTopicResult,
};
use kafka_protocol::messages::api_versions_response::ApiVersion;
use kafka_protocol::messages::create_topics_response::CreatableTopicResult;
use kafka_protocol::messages::fetch_response::{
    AbortedTransaction, FetchableTopicResponse, PartitionData,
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
use kafka_protocol::messages::produce_response::{PartitionProduceResponse, TopicProduceResponse};
use kafka_protocol::messages::txn_offset_commit_response::{
    TxnOffsetCommitResponsePartition, TxnOffsetCommitResponseTopic,
};
use kafka_protocol::messages::*;
use kafka_protocol::protocol::{Decodable, Encodable, HeaderVersion, Request, StrBytes};
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
use tokio::sync::Notify;
use tokio::time::Instant;

use crate::Sim;
use group::Group;
use log::{Header, Partition};
use txn::Txn;

pub const BROKERS: i32 = 3;

pub struct Cluster {
    pub(crate) histories: crate::ticks::Histories,
    sim: Arc<Sim>,
    state: Mutex<State>,
    /// Wake in registration order. A watch channel spreads waiters over random queues.
    changed: Notify,
    /// Connections need not wake up for every record.
    stopped: Notify,
}

#[derive(Default)]
pub struct State {
    topics: BTreeMap<String, Vec<Partition>>,
    txns: BTreeMap<String, Txn>,
    groups: BTreeMap<String, Group>,
    next_producer_id: i64,
    decided: Option<decided::Archive>,
    /// Added to the numbers of coordinators, so they can move.
    shift: i32,
    /// Without those that are down.
    alive: Vec<i32>,
}

impl State {
    fn partition(&mut self, topic: &str, partition: i32) -> Option<&mut Partition> {
        self.topics
            .get_mut(topic)?
            .get_mut(usize::try_from(partition).ok()?)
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
        let state = State {
            alive: (0..BROKERS).collect(),
            ..Default::default()
        };
        let cluster = Arc::new(Cluster {
            histories: Default::default(),
            sim,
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
        let alive = state.alive.clone();
        for p in state.topics.values_mut().flatten() {
            if p.leader == broker {
                p.leader = alive[self.sim.dice().usize(..alive.len())];
            }
        }
        drop(state);
        self.log(format_args!("broker {broker} stops"));
        self.stopped.notify_waiters();
        self.touch();
    }

    pub fn start_brokers(&self) {
        self.state().alive = (0..BROKERS).collect();
        self.log(format_args!("all brokers are up"));
        self.touch();
    }

    pub fn move_leaders(&self) {
        let mut state = self.state();
        let alive = state.alive.clone();
        for p in state.topics.values_mut().flatten() {
            if self.sim.dice().u8(..3) == 0 {
                p.leader = alive[self.sim.dice().usize(..alive.len())];
            }
        }
        state.shift += self.sim.dice().i32(0..3);
        drop(state);
        self.log(format_args!("leaders and coordinators move"));
        self.touch();
    }

    // For the test itself, without any connection.

    pub fn create_topic(&self, topic: &str, partitions: i32) {
        let mut state = self.state();
        let alive = state.alive.clone();
        let all = (0..partitions).map(|p| Partition::new(alive[p as usize % alive.len()]));
        state.topics.insert(topic.to_string(), all.collect());
    }

    pub fn partitions(&self, topic: &str) -> i32 {
        self.state().topics.get(topic).map_or(0, |t| t.len() as i32)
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

    pub(crate) fn records<T>(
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
    pub(crate) fn decided_checkpoint(&self, group: &str, sub: &str, partition: i32) -> u64 {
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

    // The protocol.

    /// Answers the requests of one connection, one after the other.
    pub async fn serve(self: Arc<Self>, broker: i32, mut io: DuplexStream) {
        let serve = async {
            loop {
                let len = io.read_i32().await? as usize;
                let mut frame = vec![0; len];
                io.read_exact(&mut frame).await?;
                let answer = self.answer(broker, frame.into()).await?;
                let mut out = BytesMut::with_capacity(answer.len() + 4);
                out.put_i32(answer.len() as i32);
                out.extend_from_slice(&answer);
                io.write_all(&out).await?;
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

    async fn answer(self: &Arc<Self>, broker: i32, mut frame: Bytes) -> Result<Bytes> {
        let (key, version) = ((&frame[..2]).get_i16(), (&frame[2..4]).get_i16());
        let api = ApiKey::try_from(key).map_err(|()| anyhow::anyhow!("unknown API {key}"))?;
        let header = RequestHeader::decode(&mut frame, api.request_header_version(version))?;
        let id = header.correlation_id;
        macro_rules! answer {
            ($request:ty, |$req:ident| $f:expr) => {{
                let $req = <$request>::decode(&mut frame, version)?;
                let response: <$request as Request>::Response = $f;
                encode::<$request>(id, version, &response)
            }};
        }
        match api {
            ApiKey::ApiVersions => answer!(ApiVersionsRequest, |_req| versions()),
            ApiKey::Metadata => answer!(MetadataRequest, |req| self.metadata(req)),
            ApiKey::CreateTopics => answer!(CreateTopicsRequest, |req| self.create_topics(req)),
            ApiKey::ListOffsets => {
                answer!(ListOffsetsRequest, |req| self.list_offsets(broker, req))
            }
            ApiKey::Produce => answer!(ProduceRequest, |req| self.produce(broker, req)?),
            ApiKey::Fetch => answer!(FetchRequest, |req| self.fetch(broker, req).await),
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
            ApiKey::JoinGroup => answer!(JoinGroupRequest, |req| self.join(broker, req).await),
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
                let result = req.members.iter().try_for_each(leave);
                LeaveGroupResponse::default().with_error_code(code(result))
            }),
            other => bail!("{other:?} is not simulated"),
        }
    }

    fn metadata(&self, req: MetadataRequest) -> MetadataResponse {
        let state = self.state();
        let broker = |b: &i32| {
            MetadataResponseBroker::default()
                .with_node_id((*b).into())
                .with_host(text(&format!("kafka-{b}")))
                .with_port(9092)
        };
        let topic = |name: &str| {
            let t = MetadataResponseTopic::default().with_name(Some(TopicName(text(name))));
            let Some(parts) = state.topics.get(name) else {
                return t.with_error_code(E::UnknownTopicOrPartition.code());
            };
            let parts = parts.iter().enumerate().map(|(i, p)| {
                MetadataResponsePartition::default()
                    .with_partition_index(i as i32)
                    .with_leader_id(p.leader.into())
            });
            t.with_partitions(parts.collect())
        };
        let names = req.topics.unwrap_or_default();
        let names = names.iter().filter_map(|t| t.name.as_ref());
        MetadataResponse::default()
            .with_brokers(state.alive.iter().map(broker).collect())
            .with_topics(names.map(|n| topic(&n.0)).collect())
    }

    fn create_topics(&self, req: CreateTopicsRequest) -> CreateTopicsResponse {
        let create = |t: &create_topics_request::CreatableTopic| {
            let result = CreatableTopicResult::default().with_name(t.name.clone());
            if self.partitions(&t.name.0) > 0 {
                return result.with_error_code(E::TopicAlreadyExists.code());
            }
            self.create_topic(&t.name.0, t.num_partitions);
            // Metadata has the leaders before they know it themselves.
            let mut state = self.state();
            for p in state.topics.get_mut(&*t.name.0).into_iter().flatten() {
                let wait = self.sim.delay(Duration::from_millis(50));
                p.ready_at = Some(Instant::now() + wait);
            }
            drop(state);
            self.log(format_args!(
                "creates {} with {} partitions",
                &*t.name.0, t.num_partitions
            ));
            result
        };
        CreateTopicsResponse::default().with_topics(req.topics.iter().map(create).collect())
    }

    fn list_offsets(&self, broker: i32, req: ListOffsetsRequest) -> ListOffsetsResponse {
        let mut state = self.state();
        let mut topics = Vec::new();
        for t in &req.topics {
            let mut parts = Vec::new();
            for p in &t.partitions {
                let answer =
                    ListOffsetsPartitionResponse::default().with_partition_index(p.partition_index);
                parts.push(match state.partition(&t.name.0, p.partition_index) {
                    None => answer.with_error_code(E::UnknownTopicOrPartition.code()),
                    Some(log) if !log.is_led_by(broker) => {
                        answer.with_error_code(E::NotLeaderOrFollower.code())
                    }
                    Some(log) => answer.with_offset(match (p.timestamp, req.isolation_level) {
                        (-1, 0) => log.end,
                        (-1, _) => log.stable_end(),
                        _ => 0,
                    }),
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

    fn produce(&self, broker: i32, req: ProduceRequest) -> Result<ProduceResponse> {
        let mut state = self.state();
        let txn = req.transactional_id.as_ref().map(|t| t.0.to_string());
        let mut topics = Vec::new();
        for t in &req.topic_data {
            let mut parts = Vec::new();
            for p in &t.partition_data {
                let of = (t.name.0.to_string(), p.index);
                let data = p.records.as_ref().context("a request without records")?;
                let h = Header::read(data).context("not exactly one batch")?;
                let allowed = match &txn {
                    Some(id) if h.transactional => state.verify(id, (h.producer_id, h.epoch), &of),
                    _ => Ok(()),
                };
                let result = match state.partition(&of.0, of.1) {
                    None => Err(E::UnknownTopicOrPartition),
                    Some(log) if !log.is_led_by(broker) => Err(E::NotLeaderOrFollower),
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
                let answer = PartitionProduceResponse::default().with_index(p.index);
                parts.push(match result {
                    Ok(offset) => answer.with_base_offset(offset),
                    Err(e) => answer.with_error_code(e.code()),
                });
            }
            topics.push(
                TopicProduceResponse::default()
                    .with_name(t.name.clone())
                    .with_partition_responses(parts),
            );
        }
        drop(state);
        self.touch();
        Ok(ProduceResponse::default().with_responses(topics))
    }

    async fn fetch(&self, broker: i32, req: FetchRequest) -> FetchResponse {
        let deadline = Instant::now() + Duration::from_millis(req.max_wait_ms as u64);
        loop {
            let changed = self.changed.notified();
            let (response, bytes) = self.fetch_now(broker, &req);
            if bytes >= req.min_bytes as usize {
                return response;
            }
            tokio::select! {
                biased;
                () = changed => {}
                () = tokio::time::sleep_until(deadline) => return self.fetch_now(broker, &req).0,
            }
        }
    }

    /// What is there now, and how much. An error counts as something.
    fn fetch_now(&self, broker: i32, req: &FetchRequest) -> (FetchResponse, usize) {
        let mut state = self.state();
        let (mut topics, mut total) = (Vec::new(), 0);
        for t in &req.topics {
            let mut parts = Vec::new();
            for p in &t.partitions {
                let answer = PartitionData::default().with_partition_index(p.partition);
                let (log, error) = match state.partition(&t.topic.0, p.partition) {
                    None => (None, Some(E::UnknownTopicOrPartition)),
                    Some(log) if !log.is_led_by(broker) => (None, Some(E::NotLeaderOrFollower)),
                    Some(log) if p.fetch_offset > log.end => (None, Some(E::OffsetOutOfRange)),
                    Some(log) => (Some(log), None),
                };
                let Some(log) = log else {
                    total += 1 << 20;
                    parts.push(answer.with_error_code(error.map_or(0, |e| e.code())));
                    continue;
                };
                let stable = log.stable_end();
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
                    .with_partitions(parts),
            );
        }
        (FetchResponse::default().with_responses(topics), total)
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

fn versions() -> ApiVersionsResponse {
    macro_rules! all {
        ($($r:ty),* $(,)?) => {
            vec![$(
                ApiVersion::default()
                    .with_api_key(<$r>::KEY)
                    .with_min_version(<$r>::VERSIONS.min)
                    .with_max_version(<$r>::VERSIONS.max)
            ),*]
        };
    }
    use kafka_protocol::protocol::Message;
    ApiVersionsResponse::default().with_api_keys(all![
        ApiVersionsRequest,
        MetadataRequest,
        CreateTopicsRequest,
        ListOffsetsRequest,
        ProduceRequest,
        FetchRequest,
        FindCoordinatorRequest,
        InitProducerIdRequest,
        AddPartitionsToTxnRequest,
        AddOffsetsToTxnRequest,
        TxnOffsetCommitRequest,
        EndTxnRequest,
        OffsetFetchRequest,
        JoinGroupRequest,
        SyncGroupRequest,
        HeartbeatRequest,
        LeaveGroupRequest,
    ])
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
    async fn requests_wake_in_order() {
        let cluster = Cluster::start(Sim::new(1));
        check_order(|| cluster.wait_until(|_| None::<()>), || cluster.touch());
    }

    #[tokio::test(start_paused = true)]
    async fn connections_wake_in_order() {
        let cluster = Cluster::start(Sim::new(1));
        check_order(|| cluster.down(0), || cluster.stop_broker(0));
    }

    #[tokio::test(start_paused = true)]
    async fn hosts_wake_in_order() {
        let host = Host::new("host".into());
        host.set(Health::Hanging);
        check_order(|| host.pass(), || host.set(Health::Up));
    }
}
