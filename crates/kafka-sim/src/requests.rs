//! Random sequences of requests, right ones and wrong ones, for a simulated and a real cluster. The answers have to be the
//! same, so that the simulation is not nicer than Kafka is (K-26 in `docs/spec`).
//!
//! A sequence names producers and members by numbers. What they are called is up to the cluster, and is not compared.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use fastrand::Rng;
use kafka_client::assignor::{Assignment, PROTOCOL_TYPE, Subscription};
use kafka_client::compression::KafkaCompression;
use kafka_client::network::{Network, ReadHalf, Socket, WriteHalf};
use kafka_client::records::{BatchBuilder, Stamp, batches};
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::add_partitions_to_txn_request::AddPartitionsToTxnTopic;
use kafka_protocol::messages::create_topics_request::CreatableTopic;
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
use kafka_protocol::messages::join_group_request::JoinGroupRequestProtocol;
use kafka_protocol::messages::leave_group_request::MemberIdentity;
use kafka_protocol::messages::list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
use kafka_protocol::messages::metadata_request::MetadataRequestTopic;
use kafka_protocol::messages::offset_commit_request::{
    OffsetCommitRequestPartition, OffsetCommitRequestTopic,
};
use kafka_protocol::messages::offset_fetch_request::{
    OffsetFetchRequestGroup, OffsetFetchRequestTopic, OffsetFetchRequestTopics,
};
use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
use kafka_protocol::messages::sync_group_request::SyncGroupRequestAssignment;
use kafka_protocol::messages::txn_offset_commit_request::{
    TxnOffsetCommitRequestPartition, TxnOffsetCommitRequestTopic,
};
use kafka_protocol::messages::*;
use kafka_protocol::protocol::StrBytes;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::task::JoinSet;
use uuid::Uuid;

use crate::faults::answers::Frame;

mod coverage;
mod extra;
pub use coverage::{Coverage, Probe, coverage, sequence_for};
pub use extra::{Extra, SessionStep, TopicRef};

/// A cluster to ask.
#[derive(Clone)]
pub struct Side {
    pub network: Arc<dyn Network>,
    /// `host:port` of any broker.
    pub broker: String,
    /// Makes the names of topics, groups and producers different from others.
    pub run: String,
    /// So long do requests that wait for others get before the next one is sent.
    pub grace: Duration,
}

/// The producer that a request says it comes from.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Who {
    pub producer: u8,
    /// Added to its epoch.
    pub epoch: i16,
    /// Somebody that the broker has never heard of.
    pub stranger: bool,
}

/// The member of a group that a request says it comes from.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Member {
    pub member: u8,
    /// Added to its generation.
    pub generation: i32,
    pub stranger: bool,
    /// Whether it says its instance ID.
    pub instance: bool,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum At {
    Start,
    /// Behind the first ones.
    Middle,
    End,
    Beyond,
    Negative,
}

/// Topics 0 and 1 have two partitions, others do not exist.
type Part = (u8, i32);

#[derive(Debug, Clone, PartialEq)]
pub enum Ask {
    /// Producers 0 and 1 are transactional, the others only idempotent.
    Init {
        producer: u8,
        /// Says who it is, with this change of its epoch.
        known: Option<i16>,
        timeout_ms: i32,
    },
    AddPartitions {
        who: Who,
        parts: Vec<Part>,
    },
    AddOffsets {
        who: Who,
        group: u8,
    },
    CommitInTxn {
        who: Who,
        group: u8,
        part: Part,
        offset: i64,
        member: Option<Member>,
    },
    End {
        who: Who,
        commit: bool,
    },
    Produce {
        /// `None` for a batch without a producer ID.
        who: Option<Who>,
        part: Part,
        /// Added to the next sequence number.
        sequence: i32,
        count: u8,
        acks: i16,
        broken: bool,
    },
    Fetch {
        part: Part,
        at: At,
        committed: bool,
    },
    ListOffsets {
        part: Part,
        time: i64,
        committed: bool,
    },
    Join {
        group: u8,
        member: u8,
        /// Does not say who it is.
        new: bool,
        stranger: bool,
        is_static: bool,
        kind: &'static str,
        protocols: Vec<&'static str>,
        session_ms: i32,
    },
    Sync {
        group: u8,
        member: Member,
        /// Whether it names the kind of the group and its protocol.
        protocol: Option<(&'static str, &'static str)>,
    },
    Heartbeat {
        group: u8,
        member: Member,
    },
    Leave {
        group: u8,
        member: Member,
    },
    Commit {
        group: u8,
        /// `None` for somebody who is not a member of anything.
        member: Option<Member>,
        part: Part,
        offset: i64,
        metadata: usize,
    },
    Committed {
        group: u8,
        parts: Option<Vec<Part>>,
        stable: bool,
    },
    Metadata {
        topic: u8,
    },
    CreateTopic {
        topic: u8,
        partitions: i32,
        replicas: i16,
    },
    DeleteTopic {
        topic: u8,
    },
    DescribeGroup {
        group: u8,
    },
    DeleteGroup {
        group: u8,
    },
    Extra(Extra),
}

/// A random history keeps its choices when replayed on an older broker;
/// version probes instead name an exact version and must never fall back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Version {
    Percent(u8),
    Exact(i16),
}

impl std::fmt::Display for Version {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Percent(p) => write!(f, "{p}%"),
            Self::Exact(v) => write!(f, "{v}"),
        }
    }
}

const LATEST: Version = Version::Percent(100);

#[derive(Debug, Clone, PartialEq)]
pub struct Request {
    pub ask: Ask,
    pub version: Version,
}

impl Who {
    fn random(r: &mut Rng, producer: u8) -> Self {
        Who {
            producer,
            epoch: match r.u8(..12) {
                0 => -1,
                1 => 1,
                _ => 0,
            },
            stranger: r.u8(..20) == 0,
        }
    }
}

impl Member {
    fn random(r: &mut Rng, member: u8) -> Self {
        Member {
            member,
            generation: match r.u8(..12) {
                0 => -1,
                1 => 1,
                _ => 0,
            },
            stranger: r.u8(..20) == 0,
            instance: r.u8(..4) == 0,
        }
    }
}

const KINDS: [&str; 2] = ["consumer", "other"];
const PROTOCOLS: [&str; 3] = ["range", "sticky", "own"];

fn part(r: &mut Rng) -> Part {
    match r.u8(..20) {
        0 => (9, 0),
        1 => (0, 7),
        _ => (r.u8(..2), r.i32(0..2)),
    }
}

/// Mostly what a client could do, and every now and then something wrong.
pub fn sequence(seed: u64) -> Vec<Request> {
    let r = &mut Rng::with_seed(seed);
    // Few of them, so that they get in each other's way.
    let producers: Vec<u8> = (0..r.usize(1..=2)).map(|_| r.u8(..4)).collect();
    let (with_groups, with_producers) = match r.u8(..5) {
        0 | 1 => (false, true),
        2 | 3 => (true, false),
        _ => (true, true),
    };
    let mut all = Vec::new();
    if with_producers {
        for producer in &producers {
            all.push(Ask::Init {
                producer: *producer,
                known: None,
                timeout_ms: 60_000,
            });
        }
    }
    for _ in 0..r.usize(5..40) {
        let producer = producers[r.usize(..producers.len())];
        let who = Who::random(r, producer);
        let member = r.u8(..3);
        let of = Member::random(r, member);
        let group = u8::from(r.u8(..8) == 0);
        let what = match (with_producers, with_groups) {
            (true, true) => r.u8(..30),
            (true, false) => r.u8(..18),
            _ => r.u8(15..30),
        };
        all.push(match what {
            0 => Ask::Init {
                producer,
                known: match r.u8(..5) {
                    0 => Some(-1),
                    1 | 2 => Some(0),
                    3 => Some(1),
                    _ => None,
                },
                timeout_ms: [60_000, 60_000, 60_000, 0, 2_000_000_000][r.usize(..5)],
            },
            1..3 => Ask::AddPartitions {
                who,
                parts: (0..r.u8(1..3)).map(|_| part(r)).collect(),
            },
            3 => Ask::AddOffsets { who, group },
            4 | 5 => Ask::CommitInTxn {
                who,
                group,
                part: part(r),
                offset: r.i64(0..5),
                member: r.bool().then_some(of),
            },
            6 | 7 => Ask::End {
                who,
                commit: r.bool(),
            },
            8..13 => Ask::Produce {
                who: (r.u8(..10) > 0).then_some(who),
                part: part(r),
                sequence: match r.u8(..10) {
                    0 => 1,
                    1 => r.i32(1..10),
                    2 | 3 => -r.i32(1..10),
                    _ => 0,
                },
                count: r.u8(1..4),
                acks: [-1, -1, -1, -1, -1, -1, -1, 1, 0, 2][r.usize(..10)],
                broken: r.u8(..30) == 0,
            },
            13 | 14 => Ask::Fetch {
                part: part(r),
                at: match r.u8(..8) {
                    0 => At::Middle,
                    1 => At::End,
                    2 => At::Beyond,
                    3 => At::Negative,
                    _ => At::Start,
                },
                committed: r.bool(),
            },
            15 => Ask::ListOffsets {
                part: part(r),
                time: [-1, -1, -2, -3, 0, 1_700_000_000_005, i64::MAX, -9][r.usize(..8)],
                committed: r.bool(),
            },
            16 => Ask::Metadata { topic: part(r).0 },
            17 => match r.u8(..4) {
                0 => Ask::DeleteTopic {
                    topic: r.u8(1..4) * 3,
                },
                _ => Ask::CreateTopic {
                    topic: r.u8(..4),
                    partitions: r.i32(-1..4),
                    replicas: r.i16(-1..=1),
                },
            },
            18..22 => Ask::Join {
                group,
                member,
                new: r.u8(..5) == 0,
                stranger: r.u8(..20) == 0,
                is_static: r.u8(..4) == 0,
                kind: KINDS[usize::from(r.u8(..15) == 0)],
                protocols: match r.u8(..12) {
                    0 => vec![],
                    1 => vec![PROTOCOLS[2]],
                    2..5 => vec![PROTOCOLS[1], PROTOCOLS[0]],
                    _ => vec![PROTOCOLS[0], PROTOCOLS[1]],
                },
                session_ms: [45_000, 45_000, 45_000, 45_000, 1, i32::MAX][r.usize(..6)],
            },
            22 | 23 => Ask::Sync {
                group,
                member: of,
                protocol: (r.u8(..3) > 0).then(|| {
                    let odd = r.u8(..8) == 0;
                    (KINDS[usize::from(odd)], PROTOCOLS[0])
                }),
            },
            24 => Ask::Heartbeat { group, member: of },
            25 => Ask::Leave { group, member: of },
            26 | 27 => Ask::Commit {
                group,
                member: r.bool().then_some(of),
                part: part(r),
                offset: r.i64(-1..5),
                metadata: match r.u8(..10) {
                    0 => 5_000,
                    _ => r.usize(..5),
                },
            },
            28 => Ask::Committed {
                group,
                parts: r.bool().then(|| vec![part(r)]),
                stable: r.bool(),
            },
            _ => match r.u8(..3) {
                0 => Ask::DeleteGroup { group },
                _ => Ask::DescribeGroup { group },
            },
        });
    }
    let version = |r: &mut Rng| match r.u8(..3) {
        0 => r.u8(..=100),
        _ => 100,
    };
    (all.into_iter())
        .map(|ask| Request {
            ask,
            version: Version::Percent(version(r)),
        })
        .collect()
}

/// The lowest and the highest version of each API.
pub type Versions = BTreeMap<i16, (i16, i16)>;

#[derive(Debug)]
pub struct Capabilities {
    /// What the broker actually advertised, before intersecting with our codec.
    pub advertised: Versions,
    pub transaction_v2: bool,
}

fn client_range(api: ApiKey) -> (i16, i16) {
    let codec = api.valid_versions();
    // Beginning with v4 the RPC is only broker-to-broker. V2 clients enlist
    // partitions implicitly by sending Produce, not the new wire shape here.
    let hi = if api == ApiKey::AddPartitionsToTxn {
        codec.max.min(3)
    } else {
        codec.max
    };
    (codec.min, hi)
}

/// What both know.
pub fn common(a: &Versions, b: &Versions) -> Versions {
    let mut all = Versions::new();
    for (api, (lo, hi)) in a {
        if let Some((l, h)) = b.get(api) {
            let both = (*lo.max(l), *hi.min(h));
            if both.0 <= both.1 {
                all.insert(*api, both);
            }
        }
    }
    all
}

struct Conn {
    r: ReadHalf,
    w: WriteHalf,
    next: i32,
}

pub type Sent = BTreeSet<(usize, i16, i16)>;
type WireTrace = Arc<Mutex<Sent>>;

impl Conn {
    async fn open(side: &Side, broker: &str) -> std::io::Result<Self> {
        let (r, w) = side.network.connect(broker, &Socket::default()).await?;
        Ok(Conn { r, w, next: 0 })
    }

    /// `Ok(None)` if there is no answer to this one.
    async fn ask(
        &mut self,
        api: ApiKey,
        version: i16,
        body: &RequestKind,
        trace: Option<(usize, &WireTrace)>,
    ) -> anyhow::Result<Option<ResponseKind>> {
        self.next += 1;
        let head = Frame {
            api,
            version,
            id: self.next,
            client: Some("requests".into()),
        };
        let frame = head.encode_request(body)?;
        self.w.write_i32(frame.len() as i32).await?;
        self.w.write_all(&frame).await?;
        self.w.flush().await?;
        if let Some((step, sent)) = trace {
            sent.lock()
                .expect("no panics here")
                .insert((step, api as i16, version));
        }
        if matches!(body, RequestKind::Produce(p) if p.acks == 0) {
            return Ok(None);
        }
        let len = self.r.read_i32().await?;
        anyhow::ensure!(
            (4..=64 * 1024 * 1024).contains(&len),
            "invalid response frame length {len}"
        );
        let mut answer = vec![0; len as usize];
        self.r.read_exact(&mut answer).await?;
        let correlation = i32::from_be_bytes(answer[..4].try_into().expect("four header bytes"));
        anyhow::ensure!(
            correlation == self.next,
            "unexpected correlation ID {correlation}, expected {}",
            self.next
        );
        Ok(Some(head.answer(answer.into())?))
    }
}

#[derive(Default, Clone)]
struct Producer {
    id: i64,
    epoch: i16,
    next: BTreeMap<Part, i32>,
}

#[derive(Default, Clone)]
struct Joined {
    id: String,
    generation: i32,
    /// Of the leader.
    others: Vec<String>,
}

fn join_metadata(kind: &str, member: u8, protocol: &str) -> Bytes {
    let tag = Bytes::from(format!("{member} {protocol}"));
    if kind != PROTOCOL_TYPE {
        return tag;
    }
    Subscription {
        user_data: Some(tag),
        ..Subscription::default()
    }
    .encode_version(0)
    .expect("a fixture subscription encodes")
}

fn sync_assignment(step: usize) -> Bytes {
    Assignment {
        partitions: Vec::new(),
        user_data: Some(Bytes::from(format!("from {step}"))),
    }
    .encode_version(0)
    .expect("a fixture assignment encodes")
}

/// Waits for a member: the number of the request, and who it is.
type Waiting = (usize, u8, u8, Result<ResponseKind, String>);

pub struct Player {
    side: Side,
    versions: Versions,
    brokers: BTreeMap<i32, String>,
    conns: BTreeMap<String, Conn>,
    ids: BTreeMap<u8, Uuid>,
    producers: BTreeMap<u8, Producer>,
    known_producers: BTreeMap<i64, u8>,
    members: BTreeMap<(u8, u8), Joined>,
    waiting: JoinSet<Waiting>,
    sessions: BTreeMap<Part, extra::Session>,
    saved_ids: BTreeMap<u8, Uuid>,
    touched_topics: BTreeSet<u8>,
    step: Option<usize>,
    sent: WireTrace,
}

fn text(s: impl Into<String>) -> StrBytes {
    StrBytes::from_string(s.into())
}

fn code(c: i16) -> String {
    match ResponseError::try_from_code(c) {
        None if c == 0 => "ok".into(),
        None => format!("code {c}"),
        Some(e) => format!("{e:?}"),
    }
}

fn api_versions_request(version: i16) -> ApiVersionsRequest {
    let request = ApiVersionsRequest::default();
    if version < 3 {
        return request;
    }
    request
        .with_client_software_name(text("requests"))
        .with_client_software_version(text("1"))
}

pub async fn versions(side: &Side) -> anyhow::Result<Capabilities> {
    async fn ask(side: &Side, version: i16) -> anyhow::Result<ApiVersionsResponse> {
        let mut conn = Conn::open(side, &side.broker).await?;
        let request = api_versions_request(version).into();
        match tokio::time::timeout(
            Duration::from_secs(10),
            conn.ask(ApiKey::ApiVersions, version, &request, None),
        )
        .await??
        {
            Some(ResponseKind::ApiVersions(r)) => Ok(r),
            _ => anyhow::bail!("no versions"),
        }
    }
    // The non-flexible handshake works even before KIP-511. Use the broker's
    // advertised shape for the feature tags rather than decoding a v0 fallback as v3.
    let plain = ask(side, 0).await?;
    anyhow::ensure!(
        plain.error_code == 0,
        "ApiVersions v0: {}",
        code(plain.error_code)
    );
    let advertised: Versions = plain
        .api_keys
        .into_iter()
        .map(|k| (k.api_key, (k.min_version, k.max_version)))
        .collect();
    let mut transaction_v2 = false;
    if let Some(&(lo, hi)) = advertised.get(&(ApiKey::ApiVersions as i16)) {
        let version = hi.min(client_range(ApiKey::ApiVersions).1);
        if version >= lo.max(3) {
            let r = ask(side, version).await?;
            anyhow::ensure!(
                r.error_code == 0,
                "ApiVersions v{version}: {}",
                code(r.error_code)
            );
            transaction_v2 = r.finalized_features_epoch >= 0
                && r.finalized_features.iter().any(|f| {
                    f.name.as_str() == "transaction.version"
                        && f.min_version_level <= 2
                        && f.max_version_level >= 2
                });
        }
    }
    Ok(Capabilities {
        advertised,
        transaction_v2,
    })
}

impl Player {
    /// `versions` are those that both sides know.
    pub fn new(side: Side, versions: Versions) -> Self {
        Player {
            brokers: BTreeMap::new(),
            conns: BTreeMap::new(),
            ids: BTreeMap::new(),
            producers: BTreeMap::new(),
            known_producers: BTreeMap::new(),
            members: BTreeMap::new(),
            waiting: JoinSet::new(),
            sessions: BTreeMap::new(),
            saved_ids: BTreeMap::new(),
            touched_topics: BTreeSet::new(),
            step: None,
            sent: WireTrace::default(),
            side,
            versions,
        }
    }

    pub async fn setup(&mut self) -> anyhow::Result<()> {
        let p = self;
        let any = p.side.broker.clone();
        for topic in [0, 1] {
            let made = p.create(LATEST, topic, 2, 1).await;
            anyhow::ensure!(made == "ok", "cannot create a topic: {made}");
        }
        let request = MetadataRequest::default().with_topics(Some(Vec::new()));
        let answer = p
            .ask_at(&any, ApiKey::Metadata, LATEST, request.into())
            .await;
        if let Ok(Some(ResponseKind::Metadata(r))) = answer {
            for b in &r.brokers {
                let addr = format!("{}:{}", b.host.as_str(), b.port);
                p.brokers.insert(b.node_id.0, addr);
            }
        }
        for topic in [0, 1] {
            for partition in [0, 1] {
                p.ready((topic, partition)).await?;
            }
        }
        p.warm_group_coordinator().await
    }

    #[cfg(feature = "containers")]
    pub(super) async fn warm_producer_id_allocator(&mut self) -> anyhow::Result<()> {
        let broker = self.side.broker.clone();
        let request = InitProducerIdRequest::default()
            .with_transactional_id(None)
            .with_producer_id((-1).into())
            .with_producer_epoch(-1)
            .with_transaction_timeout_ms(60_000);
        let api = ApiKey::InitProducerId;
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match self
                    .ask_at(&broker, api, LATEST, request.clone().into())
                    .await
                {
                    Ok(Some(ResponseKind::InitProducerId(r))) => {
                        match ResponseError::try_from_code(r.error_code) {
                            None if r.error_code == 0 => {
                                anyhow::ensure!(
                                    r.producer_id.0 >= 0 && r.producer_epoch == 0,
                                    "invalid anonymous producer identity"
                                );
                                return Ok(());
                            }
                            Some(
                                ResponseError::CoordinatorLoadInProgress
                                | ResponseError::CoordinatorNotAvailable
                                | ResponseError::NotCoordinator,
                            ) => {}
                            _ => anyhow::bail!(
                                "producer ID allocator readiness: {}",
                                code(r.error_code)
                            ),
                        }
                    }
                    Err(error) => anyhow::bail!("producer ID allocator readiness: {error}"),
                    Ok(_) => {
                        anyhow::bail!("producer ID allocator readiness: no InitProducerId response")
                    }
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .map_err(|_| anyhow::anyhow!("producer ID allocator not ready"))?
    }

    #[cfg(feature = "containers")]
    pub(super) async fn warm_transaction_coordinators(
        &mut self,
        requests: &[Request],
    ) -> anyhow::Result<()> {
        let producers: BTreeSet<_> = requests
            .iter()
            .filter_map(|r| match r.ask {
                Ask::Init { producer, .. } if producer < 2 => Some(producer),
                _ => None,
            })
            .collect();
        for producer in producers {
            let id = self.txn(producer);
            let request = DescribeTransactionsRequest::default()
                .with_transactional_ids(vec![id.clone()])
                .into();
            tokio::time::timeout(Duration::from_secs(5), async {
                let broker = self.coordinator(&id.0, true).await;
                let mut conn = Conn::open(&self.side, &broker).await?;
                loop {
                    let Some(ResponseKind::DescribeTransactions(answer)) = conn
                        .ask(ApiKey::DescribeTransactions, 0, &request, None)
                        .await?
                    else {
                        anyhow::bail!("no DescribeTransactions response");
                    };
                    let [txn] = &answer.transaction_states[..] else {
                        anyhow::bail!("expected one transaction status");
                    };
                    anyhow::ensure!(
                        txn.transactional_id == id,
                        "returned a different transactional ID"
                    );
                    match ResponseError::try_from_code(txn.error_code) {
                        None if txn.error_code == 0 => return Ok(()),
                        Some(ResponseError::TransactionalIdNotFound) => return Ok(()),
                        Some(
                            ResponseError::CoordinatorLoadInProgress
                            | ResponseError::CoordinatorNotAvailable
                            | ResponseError::NotCoordinator,
                        ) => {}
                        _ => anyhow::bail!(
                            "DescribeTransactions readiness: {}",
                            code(txn.error_code)
                        ),
                    }
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            })
            .await
            .map_err(|_| anyhow::anyhow!("transaction coordinator not ready for {}", id.0))??;
        }
        Ok(())
    }

    async fn warm_group_coordinator(&mut self) -> anyhow::Result<()> {
        let api = ApiKey::DescribeGroups;
        if self.version(api, LATEST).is_none() {
            return Ok(());
        }
        // Finding a coordinator can start creating __consumer_offsets, but does not mean it is readable.
        let group = GroupId(text(format!("{}-ready", self.side.run)));
        let broker = self.coordinator(&group.0, false).await;
        let until = tokio::time::Instant::now() + Duration::from_secs(5);
        let request = DescribeGroupsRequest::default().with_groups(vec![group]);
        loop {
            match self
                .ask_at(&broker, api, LATEST, request.clone().into())
                .await
            {
                Ok(Some(ResponseKind::DescribeGroups(answer))) => {
                    if answer.groups.first().is_some_and(|group| {
                        group.error_code == 0
                            || group.error_code == ResponseError::GroupIdNotFound.code()
                    }) {
                        return Ok(());
                    }
                }
                Err(error) => anyhow::bail!("group readiness: {error}"),
                Ok(_) => anyhow::bail!("group readiness: no DescribeGroups response"),
            }
            anyhow::ensure!(
                tokio::time::Instant::now() < until,
                "group coordinator is not ready"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    /// Delete only this run's topics, after all observations, on a fresh connection.
    pub async fn cleanup(&mut self) -> Result<(), String> {
        if self.touched_topics.is_empty() {
            return Ok(());
        }
        self.waiting.abort_all();
        // Init without an expected epoch fences and aborts unfinished work before the topics disappear.
        let producers: Vec<_> = self.producers.keys().copied().collect();
        for producer in producers {
            let answer = tokio::time::timeout(
                Duration::from_secs(3),
                self.init(LATEST, producer, None, 60_000),
            )
            .await
            .map_err(|_| format!("timeout settling producer {producer}"))?;
            if !answer.starts_with("ok") {
                return Err(format!("cannot settle producer {producer}: {answer}"));
            }
        }
        let api = ApiKey::DeleteTopics;
        let v = self
            .version(api, LATEST)
            .ok_or("DeleteTopics unavailable for cleanup")?;
        let names = self.touched_topics.iter().map(|t| self.topic(*t));
        let req = DeleteTopicsRequest::default().with_timeout_ms(10_000);
        let req = if v >= 6 {
            req.with_topics(
                names
                    .map(|t| delete_topics_request::DeleteTopicState::default().with_name(Some(t)))
                    .collect(),
            )
        } else {
            req.with_topic_names(names.collect())
        };
        let mut conn = Conn::open(&self.side, &self.side.broker)
            .await
            .map_err(|e| e.to_string())?;
        let Some(ResponseKind::DeleteTopics(r)) =
            tokio::time::timeout(Duration::from_secs(10), conn.ask(api, v, &req.into(), None))
                .await
                .map_err(|e| e.to_string())?
                .map_err(|e| e.to_string())?
        else {
            return Err("no DeleteTopics reply".into());
        };
        if r.responses.len() != self.touched_topics.len() {
            return Err(format!(
                "expected {} DeleteTopics results, got {}",
                self.touched_topics.len(),
                r.responses.len()
            ));
        }
        let errors: Vec<_> = r
            .responses
            .iter()
            .map(|t| t.error_code)
            .filter(|e| *e != 0 && *e != ResponseError::UnknownTopicOrPartition.code())
            .map(code)
            .collect();
        if errors.is_empty() {
            Ok(())
        } else {
            Err(format!("{errors:?}"))
        }
    }

    /// Waits until a partition takes requests.
    async fn ready(&mut self, part: Part) -> anyhow::Result<()> {
        for _ in 0..200 {
            if self
                .list_offsets(LATEST, part, -1, false)
                .await
                .starts_with("ok")
            {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        anyhow::bail!("{part:?} does not take requests")
    }

    fn topic(&self, topic: u8) -> TopicName {
        TopicName(text(format!("{}-t{topic}", self.side.run)))
    }

    fn group(&self, group: u8) -> GroupId {
        GroupId(text(format!("{}-g{group}", self.side.run)))
    }

    fn txn(&self, producer: u8) -> TransactionalId {
        TransactionalId(text(format!("{}-p{producer}", self.side.run)))
    }

    fn version(&self, api: ApiKey, selection: Version) -> Option<i16> {
        let (lo, hi) = *self.versions.get(&(api as i16))?;
        let (client_lo, client_hi) = client_range(api);
        let (lo, hi) = (lo.max(client_lo), hi.min(client_hi));
        if lo > hi {
            return None;
        }
        match selection {
            Version::Percent(p) => Some(lo + (hi - lo) * i16::from(p.min(100)) / 100),
            Version::Exact(v) => (lo..=hi).contains(&v).then_some(v),
        }
    }

    async fn ask_at(
        &mut self,
        broker: &str,
        api: ApiKey,
        v: Version,
        body: RequestKind,
    ) -> Result<Option<ResponseKind>, String> {
        let Some(version) = self.version(api, v) else {
            return Err(format!("unavailable: {api:?} version {v}"));
        };
        if !self.conns.contains_key(broker) {
            let new = Conn::open(&self.side, broker).await;
            let new = new.map_err(|e| format!("cannot connect: {e}"))?;
            self.conns.insert(broker.to_string(), new);
        }
        let conn = self.conns.get_mut(broker).expect("just made");
        let trace = self.step.map(|step| (step, &self.sent));
        let answer = tokio::time::timeout(
            Duration::from_secs(10),
            conn.ask(api, version, &body, trace),
        );
        match answer.await {
            Ok(Ok(answer)) => Ok(answer),
            Ok(Err(e)) => {
                self.conns.remove(broker);
                match e.downcast_ref::<std::io::Error>() {
                    Some(_) => Err("closed".into()),
                    None => Err(format!("{api:?} {version}: {e}")),
                }
            }
            Err(_) => {
                self.conns.remove(broker);
                Err("no answer".into())
            }
        }
    }

    async fn leader(&mut self, part: Part) -> String {
        let any = self.side.broker.clone();
        let request = MetadataRequest::default()
            .with_topics(Some(vec![
                MetadataRequestTopic::default().with_name(Some(self.topic(part.0))),
            ]))
            .with_allow_auto_topic_creation(false);
        let step = self.step.take();
        let answer = self
            .ask_at(&any, ApiKey::Metadata, LATEST, request.into())
            .await;
        self.step = step;
        if let Ok(Some(ResponseKind::Metadata(r))) = answer {
            for t in &r.topics {
                if t.error_code == 0 {
                    self.ids.insert(part.0, t.topic_id);
                } else if t.error_code == ResponseError::UnknownTopicOrPartition.code() {
                    self.ids.remove(&part.0);
                }
                let of = t.partitions.iter().find(|p| p.partition_index == part.1);
                let leader = of.and_then(|p| self.brokers.get(&p.leader_id.0));
                if let Some(addr) = leader {
                    return addr.clone();
                }
            }
        }
        any
    }

    async fn coordinator(&mut self, key: &str, of_txn: bool) -> String {
        let any = self.side.broker.clone();
        for _ in 0..200 {
            let step = self.step.take();
            let found = self.find_coordinator(LATEST, &[text(key)], of_txn).await;
            self.step = step;
            match found {
                Ok(found) => {
                    if let Some((0, broker)) = found.into_iter().next() {
                        return broker;
                    }
                }
                Err(_) => break,
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        any
    }

    /// Tries again as long as the cluster is not ready.
    async fn ask_until(
        &mut self,
        broker: &str,
        api: ApiKey,
        v: Version,
        body: RequestKind,
        code: impl Fn(&ResponseKind) -> i16,
    ) -> Result<ResponseKind, String> {
        let mut tries = 0;
        loop {
            let answer = self.ask_at(broker, api, v, body.clone()).await?;
            let answer = answer.ok_or("no answer is wanted")?;
            let again = matches!(
                ResponseError::try_from_code(code(&answer)),
                Some(
                    ResponseError::ConcurrentTransactions
                        | ResponseError::CoordinatorLoadInProgress
                        | ResponseError::CoordinatorNotAvailable
                        | ResponseError::NotCoordinator
                        | ResponseError::UnstableOffsetCommit
                )
            );
            tries += 1;
            if !again || tries > 20 {
                return Ok(answer);
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    fn identity(&self, who: Who) -> (i64, i16) {
        let p = self.producers.get(&who.producer);
        let (id, epoch) = p.map_or((1_000_000, 0), |p| (p.id, p.epoch));
        let id = if who.stranger { id + 1_000_000 } else { id };
        (id, epoch.wrapping_add(who.epoch))
    }

    fn who_is(&self, group: u8, m: Member) -> (StrBytes, i32, Option<StrBytes>) {
        let known = self.members.get(&(group, m.member));
        let id = match known {
            _ if m.stranger => "stranger".to_string(),
            Some(j) => j.id.clone(),
            None => "nobody".into(),
        };
        let generation = known.map_or(0, |j| j.generation) + m.generation;
        let instance = m.instance.then(|| text(format!("instance-{}", m.member)));
        (text(id), generation, instance)
    }

    /// Asks one after the other, and returns the answers without what may be different.
    pub async fn play(&mut self, requests: &[Request], group_grace: Duration) -> Vec<String> {
        let mut out: Vec<String> = Vec::new();
        for (n, r) in requests.iter().enumerate() {
            self.step = Some(n);
            out.push(self.answer(n, r).await);
            let mut late = Vec::new();
            while !self.waiting.is_empty() {
                let next = tokio::time::timeout(group_grace, self.waiting.join_next());
                let Ok(Some(Ok(done))) = next.await else {
                    break;
                };
                late.push(done);
            }
            late.sort_by_key(|x| x.0);
            for done in late {
                let i = done.0;
                out[i] = self.member_answer(done);
            }
        }
        self.step = None;
        out
    }

    pub fn sent(&self) -> Sent {
        self.sent.lock().expect("no panics here").clone()
    }

    async fn answer(&mut self, n: usize, r: &Request) -> String {
        let v = r.version;
        match &r.ask {
            Ask::Init {
                producer,
                known,
                timeout_ms,
            } => self.init(v, *producer, *known, *timeout_ms).await,
            Ask::AddPartitions { who, parts } => {
                let (id, epoch) = self.identity(*who);
                let mut topics: BTreeMap<u8, Vec<i32>> = BTreeMap::new();
                for (t, p) in parts {
                    let of = topics.entry(*t).or_default();
                    if !of.contains(p) {
                        of.push(*p);
                    }
                }
                let topics = topics.into_iter().map(|(t, ps)| {
                    AddPartitionsToTxnTopic::default()
                        .with_name(self.topic(t))
                        .with_partitions(ps)
                });
                let request = AddPartitionsToTxnRequest::default()
                    .with_v3_and_below_transactional_id(self.txn(who.producer))
                    .with_v3_and_below_producer_id(id.into())
                    .with_v3_and_below_producer_epoch(epoch)
                    .with_v3_and_below_topics(topics.collect());
                let broker = self.coordinator(&self.txn(who.producer).0, true).await;
                let codes = |r: &ResponseKind| {
                    let ResponseKind::AddPartitionsToTxn(r) = r else {
                        return Vec::new();
                    };
                    let mut codes: Vec<(String, i32, i16)> = Vec::new();
                    for t in &r.results_by_topic_v3_and_below {
                        for p in &t.results_by_partition {
                            let name = t.name.0.to_string();
                            codes.push((name, p.partition_index, p.partition_error_code));
                        }
                    }
                    codes.sort();
                    codes
                };
                let first = |r: &ResponseKind| codes(r).first().map_or(0, |c| c.2);
                let api = ApiKey::AddPartitionsToTxn;
                match self.ask_until(&broker, api, v, request.into(), first).await {
                    Ok(r) => {
                        let all = codes(&r);
                        let prefix = format!("{}-", self.side.run);
                        let all: Vec<_> = all
                            .iter()
                            .map(|(t, p, c)| (t.strip_prefix(&prefix).unwrap_or(t), p, code(*c)))
                            .collect();
                        format!("{all:?}")
                    }
                    Err(e) => e,
                }
            }
            Ask::AddOffsets { who, group } => {
                let (id, epoch) = self.identity(*who);
                let request = AddOffsetsToTxnRequest::default()
                    .with_transactional_id(self.txn(who.producer))
                    .with_producer_id(id.into())
                    .with_producer_epoch(epoch)
                    .with_group_id(self.group(*group));
                let broker = self.coordinator(&self.txn(who.producer).0, true).await;
                let of = |r: &ResponseKind| match r {
                    ResponseKind::AddOffsetsToTxn(r) => r.error_code,
                    _ => 0,
                };
                let api = ApiKey::AddOffsetsToTxn;
                let r = self.ask_until(&broker, api, v, request.into(), of).await;
                r.map_or_else(|e| e, |r| code(of(&r)))
            }
            Ask::CommitInTxn {
                who,
                group,
                part,
                offset,
                member,
            } => {
                let (id, epoch) = self.identity(*who);
                let mut request = TxnOffsetCommitRequest::default()
                    .with_transactional_id(self.txn(who.producer))
                    .with_producer_id(id.into())
                    .with_producer_epoch(epoch)
                    .with_group_id(self.group(*group))
                    .with_topics(vec![
                        TxnOffsetCommitRequestTopic::default()
                            .with_name(self.topic(part.0))
                            .with_partitions(vec![
                                TxnOffsetCommitRequestPartition::default()
                                    .with_partition_index(part.1)
                                    .with_committed_offset(*offset),
                            ]),
                    ]);
                if self.version(ApiKey::TxnOffsetCommit, v) >= Some(3)
                    && let Some(m) = member
                {
                    let (id, generation, instance) = self.who_is(*group, *m);
                    request = request
                        .with_member_id(id)
                        .with_generation_id_or_member_epoch(generation)
                        .with_group_instance_id(instance);
                }
                let broker = self.coordinator(&self.group(*group).0, false).await;
                let of = |r: &ResponseKind| match r {
                    ResponseKind::TxnOffsetCommit(r) => {
                        let p = r.topics.first().and_then(|t| t.partitions.first());
                        p.map_or(0, |p| p.error_code)
                    }
                    _ => 0,
                };
                let api = ApiKey::TxnOffsetCommit;
                let r = self.ask_until(&broker, api, v, request.into(), of).await;
                r.map_or_else(|e| e, |r| code(of(&r)))
            }
            Ask::End { who, commit } => {
                let (id, epoch) = self.identity(*who);
                let request = EndTxnRequest::default()
                    .with_transactional_id(self.txn(who.producer))
                    .with_producer_id(id.into())
                    .with_producer_epoch(epoch)
                    .with_committed(*commit);
                let broker = self.coordinator(&self.txn(who.producer).0, true).await;
                let of = |r: &ResponseKind| match r {
                    ResponseKind::EndTxn(r) => r.error_code,
                    _ => 0,
                };
                let api = ApiKey::EndTxn;
                let r = self.ask_until(&broker, api, v, request.into(), of).await;
                // Until the markers are there.
                tokio::time::sleep(self.side.grace).await;
                match r {
                    Ok(ResponseKind::EndTxn(r)) => {
                        let mut epochs = String::new();
                        // From version 5 on, each transaction has a new epoch.
                        if r.error_code == 0 && r.producer_id.0 >= 0 {
                            let same = r.producer_id.0 == id;
                            epochs = format!(
                                ", epoch {} of the {} id",
                                r.producer_epoch,
                                if same { "same" } else { "next" }
                            );
                            let new = Producer {
                                id: r.producer_id.0,
                                epoch: r.producer_epoch,
                                next: BTreeMap::new(),
                            };
                            self.producers.insert(who.producer, new);
                            self.known_producers.insert(r.producer_id.0, who.producer);
                        }
                        code(r.error_code) + &epochs
                    }
                    Ok(_) => unreachable!("an answer to something else"),
                    Err(e) => e,
                }
            }
            Ask::Produce {
                who,
                part,
                sequence,
                count,
                acks,
                broken,
            } => {
                let what = (*sequence, *count, *acks, *broken);
                self.produce(n, v, *who, *part, what).await
            }
            Ask::Fetch {
                part,
                at,
                committed,
            } => self.fetch(v, *part, *at, *committed).await,
            Ask::ListOffsets {
                part,
                time,
                committed,
            } => self.list_offsets(v, *part, *time, *committed).await,
            Ask::Join { .. } | Ask::Sync { .. } => self.member(n, r).await,
            Ask::Heartbeat { group, member } => {
                let (id, generation, instance) = self.who_is(*group, *member);
                let mut request = HeartbeatRequest::default()
                    .with_group_id(self.group(*group))
                    .with_member_id(id)
                    .with_generation_id(generation);
                if self.version(ApiKey::Heartbeat, v) >= Some(3) {
                    request.group_instance_id = instance;
                }
                let broker = self.coordinator(&self.group(*group).0, false).await;
                let of = |r: &ResponseKind| match r {
                    ResponseKind::Heartbeat(r) => r.error_code,
                    _ => 0,
                };
                let api = ApiKey::Heartbeat;
                let r = self.ask_until(&broker, api, v, request.into(), of).await;
                r.map_or_else(|e| e, |r| code(of(&r)))
            }
            Ask::Leave { group, member } => {
                let (id, _, instance) = self.who_is(*group, *member);
                let request = LeaveGroupRequest::default().with_group_id(self.group(*group));
                let request = match self.version(ApiKey::LeaveGroup, v) >= Some(3) {
                    true => request.with_members(vec![
                        MemberIdentity::default()
                            .with_member_id(id)
                            .with_group_instance_id(instance),
                    ]),
                    false => request.with_member_id(id),
                };
                let broker = self.coordinator(&self.group(*group).0, false).await;
                let of = |r: &ResponseKind| match r {
                    ResponseKind::LeaveGroup(r) => r.error_code,
                    _ => 0,
                };
                let api = ApiKey::LeaveGroup;
                match self.ask_until(&broker, api, v, request.into(), of).await {
                    Ok(ResponseKind::LeaveGroup(r)) => {
                        let of: Vec<_> = r.members.iter().map(|m| code(m.error_code)).collect();
                        format!("{} {of:?}", code(r.error_code))
                    }
                    Ok(_) => unreachable!("an answer to something else"),
                    Err(e) => e,
                }
            }
            Ask::Commit {
                group,
                member,
                part,
                offset,
                metadata,
            } => {
                let version = self.version(ApiKey::OffsetCommit, v).unwrap_or(0);
                let _ = self.leader(*part).await;
                let mut topic = OffsetCommitRequestTopic::default().with_partitions(vec![
                    OffsetCommitRequestPartition::default()
                        .with_partition_index(part.1)
                        .with_committed_offset(*offset)
                        .with_committed_metadata(Some(text("m".repeat(*metadata)))),
                ]);
                match version >= 10 {
                    true => topic.topic_id = self.id(part.0),
                    false => topic.name = self.topic(part.0),
                }
                let mut request = OffsetCommitRequest::default()
                    .with_group_id(self.group(*group))
                    .with_generation_id_or_member_epoch(-1)
                    .with_topics(vec![topic]);
                if let Some(m) = member {
                    let (id, generation, instance) = self.who_is(*group, *m);
                    request = request
                        .with_member_id(id)
                        .with_generation_id_or_member_epoch(generation);
                    if version >= 7 {
                        request.group_instance_id = instance;
                    }
                }
                let broker = self.coordinator(&self.group(*group).0, false).await;
                let of = |r: &ResponseKind| match r {
                    ResponseKind::OffsetCommit(r) => {
                        let p = r.topics.first().and_then(|t| t.partitions.first());
                        p.map_or(0, |p| p.error_code)
                    }
                    _ => 0,
                };
                let api = ApiKey::OffsetCommit;
                let r = self.ask_until(&broker, api, v, request.into(), of).await;
                r.map_or_else(|e| e, |r| code(of(&r)))
            }
            Ask::Committed {
                group,
                parts,
                stable,
            } => self.committed(v, *group, parts.as_deref(), *stable).await,
            Ask::Metadata { topic } => {
                let any = self.side.broker.clone();
                let request = MetadataRequest::default().with_topics(Some(vec![
                    MetadataRequestTopic::default().with_name(Some(self.topic(*topic))),
                ]));
                let request = match self.version(ApiKey::Metadata, v) >= Some(4) {
                    true => request.with_allow_auto_topic_creation(false),
                    false => {
                        self.touched_topics.insert(*topic);
                        request.with_allow_auto_topic_creation(true)
                    }
                };
                match self.ask_at(&any, ApiKey::Metadata, v, request.into()).await {
                    Ok(Some(ResponseKind::Metadata(r))) => {
                        let of = r.topics.iter().map(|t| {
                            let mut parts: Vec<_> = (t.partitions.iter())
                                .map(|p| (p.partition_index, code(p.error_code)))
                                .collect();
                            parts.sort();
                            (code(t.error_code), parts)
                        });
                        format!("{:?}", of.collect::<Vec<_>>())
                    }
                    Ok(_) => unreachable!("an answer to something else"),
                    Err(e) => e,
                }
            }
            Ask::CreateTopic {
                topic,
                partitions,
                replicas,
            } => {
                let made = self.create(v, *topic, *partitions, *replicas).await;
                if made == "ok" {
                    for p in 0..*partitions {
                        let _ = self.ready((*topic, p)).await;
                    }
                }
                made
            }
            Ask::DeleteTopic { topic } => {
                let any = self.side.broker.clone();
                let request = DeleteTopicsRequest::default().with_timeout_ms(10_000);
                let name = self.topic(*topic);
                let request = match self.version(ApiKey::DeleteTopics, v) >= Some(6) {
                    true => request.with_topics(vec![
                        delete_topics_request::DeleteTopicState::default().with_name(Some(name)),
                    ]),
                    false => request.with_topic_names(vec![name]),
                };
                let api = ApiKey::DeleteTopics;
                match self.ask_at(&any, api, v, request.into()).await {
                    Ok(Some(ResponseKind::DeleteTopics(r))) => {
                        let of: Vec<_> = r.responses.iter().map(|t| code(t.error_code)).collect();
                        if r.responses.iter().any(|t| t.error_code == 0)
                            && let Err(e) = self.wait_deleted(*topic).await
                        {
                            return e;
                        }
                        format!("{of:?}")
                    }
                    Ok(_) => unreachable!("an answer to something else"),
                    Err(e) => e,
                }
            }
            Ask::DescribeGroup { group } => {
                let request =
                    DescribeGroupsRequest::default().with_groups(vec![self.group(*group)]);
                let broker = self.coordinator(&self.group(*group).0, false).await;
                let api = ApiKey::DescribeGroups;
                match self.ask_at(&broker, api, v, request.into()).await {
                    Ok(Some(ResponseKind::DescribeGroups(r))) => {
                        let of = r.groups.iter().map(|g| {
                            format!(
                                "{} {:?} {:?} {:?} {}",
                                code(g.error_code),
                                g.group_state.as_str(),
                                g.protocol_type.as_str(),
                                g.protocol_data.as_str(),
                                g.members.len()
                            )
                        });
                        of.collect::<Vec<_>>().join(", ")
                    }
                    Ok(_) => unreachable!("an answer to something else"),
                    Err(e) => e,
                }
            }
            Ask::DeleteGroup { group } => {
                let request =
                    DeleteGroupsRequest::default().with_groups_names(vec![self.group(*group)]);
                let broker = self.coordinator(&self.group(*group).0, false).await;
                let api = ApiKey::DeleteGroups;
                match self.ask_at(&broker, api, v, request.into()).await {
                    Ok(Some(ResponseKind::DeleteGroups(r))) => {
                        let of: Vec<_> = r.results.iter().map(|g| code(g.error_code)).collect();
                        format!("{of:?}")
                    }
                    Ok(_) => unreachable!("an answer to something else"),
                    Err(e) => e,
                }
            }
            Ask::Extra(extra) => self.extra(v, extra).await,
        }
    }

    fn id(&self, topic: u8) -> Uuid {
        let unknown = Uuid::from_u128(0x1234_5678 + u128::from(topic));
        self.ids.get(&topic).copied().unwrap_or(unknown)
    }

    async fn create(&mut self, v: Version, topic: u8, partitions: i32, replicas: i16) -> String {
        self.touched_topics.insert(topic);
        let any = self.side.broker.clone();
        let request = CreateTopicsRequest::default()
            .with_timeout_ms(10_000)
            .with_topics(vec![
                CreatableTopic::default()
                    .with_name(self.topic(topic))
                    .with_num_partitions(partitions)
                    .with_replication_factor(replicas),
            ]);
        let api = ApiKey::CreateTopics;
        match self.ask_at(&any, api, v, request.into()).await {
            Ok(Some(ResponseKind::CreateTopics(r))) => r
                .topics
                .first()
                .map_or("nothing".into(), |t| code(t.error_code)),
            Ok(_) => unreachable!("an answer to something else"),
            Err(e) => e,
        }
    }

    async fn init(
        &mut self,
        v: Version,
        producer: u8,
        known: Option<i16>,
        timeout_ms: i32,
    ) -> String {
        let transactional = producer < 2;
        let of_txn = transactional.then(|| self.txn(producer));
        let mut request = InitProducerIdRequest::default()
            .with_transactional_id(of_txn.clone())
            .with_transaction_timeout_ms(timeout_ms)
            .with_producer_id((-1).into())
            .with_producer_epoch(-1);
        let before = self.producers.get(&producer).cloned();
        if let (Some(change), Some(p)) = (known, &before)
            && self.version(ApiKey::InitProducerId, v) >= Some(3)
        {
            request = request
                .with_producer_id(p.id.into())
                .with_producer_epoch(p.epoch.wrapping_add(change));
        }
        let broker = match &of_txn {
            Some(id) => self.coordinator(&id.0.clone(), true).await,
            None => self.side.broker.clone(),
        };
        let of = |r: &ResponseKind| match r {
            ResponseKind::InitProducerId(r) => r.error_code,
            _ => 0,
        };
        let api = ApiKey::InitProducerId;
        match self.ask_until(&broker, api, v, request.into(), of).await {
            Ok(ResponseKind::InitProducerId(r)) => {
                if r.error_code != 0 {
                    return code(r.error_code);
                }
                let same = before.is_some_and(|b| b.id == r.producer_id.0);
                let new = Producer {
                    id: r.producer_id.0,
                    epoch: r.producer_epoch,
                    next: BTreeMap::new(),
                };
                self.producers.insert(producer, new);
                self.known_producers.insert(r.producer_id.0, producer);
                let id = if same { "the same" } else { "a new" };
                format!("ok, {id} id, epoch {}", r.producer_epoch)
            }
            Ok(_) => unreachable!("an answer to something else"),
            Err(e) => e,
        }
    }

    async fn produce(
        &mut self,
        n: usize,
        v: Version,
        who: Option<Who>,
        part: Part,
        (sequence, count, acks, broken): (i32, u8, i16, bool),
    ) -> String {
        let version = self.version(ApiKey::Produce, v).unwrap_or(0);
        let broker = self.leader(part).await;
        let transactional = who.is_some_and(|w| w.producer < 2);
        let mut b = BatchBuilder::default();
        for i in 0..count {
            let value = format!("{n}.{i}");
            let time = 1_700_000_000_000 + n as i64;
            b.push(time, None, Some(value.as_bytes()));
        }
        let mut next = 0;
        let stamp = match who {
            None => Stamp::NONE,
            Some(w) => {
                let (producer_id, producer_epoch) = self.identity(w);
                let p = self.producers.get(&w.producer);
                next = p.and_then(|p| p.next.get(&part)).copied().unwrap_or(0);
                Stamp {
                    producer_id,
                    producer_epoch,
                    base_sequence: (next + sequence).max(0),
                    transactional,
                }
            }
        };
        let base = stamp.base_sequence;
        let data = b.finish(KafkaCompression::None, stamp);
        let mut data = data.expect("nothing to compress").to_vec();
        if broken {
            let last = data.len() - 1;
            data[last] ^= 0x55;
        }
        let mut topic = TopicProduceData::default().with_partition_data(vec![
            PartitionProduceData::default()
                .with_index(part.1)
                .with_records(Some(Bytes::from(data))),
        ]);
        match version >= 13 {
            true => topic.topic_id = self.id(part.0),
            false => topic.name = self.topic(part.0),
        }
        let txn = who.filter(|_| transactional);
        let request = ProduceRequest::default()
            .with_transactional_id(txn.map(|w| self.txn(w.producer)))
            .with_acks(acks)
            .with_timeout_ms(10_000)
            .with_topic_data(vec![topic]);
        let of = |r: &ResponseKind| match r {
            ResponseKind::Produce(r) => {
                let t = r.responses.first();
                let p = t.and_then(|t| t.partition_responses.first());
                p.map_or((0, -1), |p| (p.error_code, p.base_offset))
            }
            _ => (0, -1),
        };
        let api = ApiKey::Produce;
        let answer = self
            .ask_until(&broker, api, v, request.into(), |r| of(r).0)
            .await;
        let unanswered = acks == 0 && matches!(&answer, Err(e) if e == "no answer is wanted");
        if unanswered {
            // Probe the same stream before Metadata or another request can reopen it.
            let step = self.step.take();
            let outcome = self
                .ask_at(
                    &broker,
                    ApiKey::ApiVersions,
                    Version::Exact(0),
                    ApiVersionsRequest::default().into(),
                )
                .await;
            self.step = step;
            if !matches!(outcome, Ok(Some(ResponseKind::ApiVersions(_)))) {
                return match outcome {
                    Err(e) => format!("after unanswered Produce: {e}"),
                    _ => "after unanswered Produce: no ApiVersions reply".into(),
                };
            }
        }
        let ok = unanswered || matches!(&answer, Ok(r) if of(r).0 == 0);
        if ok
            && sequence == 0
            && let Some(w) = who
            && let Some(p) = self.producers.get_mut(&w.producer)
            && !w.stranger
            && w.epoch == 0
        {
            p.next.insert(part, next + i32::from(count));
        }
        match answer {
            Ok(r) => match of(&r) {
                (0, offset) => format!("ok at {offset}, sequence {base}"),
                (e, _) => code(e),
            },
            Err(_) if unanswered => "unanswered; connection open".into(),
            Err(e) => e,
        }
    }

    async fn fetch(&mut self, v: Version, part: Part, at: At, committed: bool) -> String {
        let version = self.version(ApiKey::Fetch, v).unwrap_or(0);
        let broker = self.leader(part).await;
        let end = async |p: &mut Self| {
            let end = p.list_offsets(LATEST, part, -1, false).await;
            end.rsplit(' ').next().and_then(|n| n.parse().ok())
        };
        let offset = match at {
            At::Start => 0,
            At::Middle => 2,
            At::End => end(self).await.unwrap_or(0),
            At::Beyond => end(self).await.unwrap_or(0) + 3,
            At::Negative => -5,
        };
        let mut topic = FetchTopic::default().with_partitions(vec![
            FetchPartition::default()
                .with_partition(part.1)
                .with_current_leader_epoch(-1)
                .with_fetch_offset(offset)
                .with_partition_max_bytes(1 << 20),
        ]);
        match version >= 13 {
            true => topic.topic_id = self.id(part.0),
            false => topic.topic = self.topic(part.0),
        }
        let request = FetchRequest::default()
            .with_max_wait_ms(0)
            .with_min_bytes(0)
            .with_max_bytes(1 << 20)
            .with_isolation_level(committed.into())
            .with_session_epoch(-1)
            .with_topics(vec![topic]);
        // A random-history read observes the whole log, even when a broker
        // sends it in smaller batches. An exact-version probe compares the
        // single wire reply, not the result of reading to completion.
        let mut all = String::new();
        let mut aborted = BTreeSet::new();
        let mut at = offset;
        for _ in 0..200 {
            let mut request = request.clone();
            request.topics[0].partitions[0].fetch_offset = at;
            let answer = self.ask_at(&broker, ApiKey::Fetch, v, request.into()).await;
            let r = match answer {
                Ok(Some(ResponseKind::Fetch(r))) => r,
                Ok(_) => unreachable!("an answer to something else"),
                Err(e) => return e,
            };
            if r.error_code != 0 {
                return format!("all of it: {}", code(r.error_code));
            }
            let Some(p) = r.responses.first().and_then(|t| t.partitions.first()) else {
                return "nothing".into();
            };
            if r.responses.len() != 1
                || r.responses[0].partitions.len() != 1
                || p.partition_index != part.1
            {
                return format!(
                    "unexpected Fetch response shape: {} topics, {} partitions, first partition {}",
                    r.responses.len(),
                    r.responses[0].partitions.len(),
                    p.partition_index
                );
            }
            let t = &r.responses[0];
            if version >= 13 && t.topic_id != self.id(part.0) {
                return format!(
                    "Fetch response did not echo topic ID: {}",
                    code(p.error_code)
                );
            }
            if version < 13 && t.topic != self.topic(part.0) {
                return format!(
                    "Fetch response did not echo topic name: {}",
                    code(p.error_code)
                );
            }
            for txn in p.aborted_transactions.iter().flatten() {
                let id = self.known_producers.get(&txn.producer_id.0).map_or_else(
                    || format!("unexpected ID {}", txn.producer_id.0),
                    |p| format!("p{p}"),
                );
                aborted.insert((txn.first_offset, id));
            }
            let records = p.records.clone().unwrap_or_default();
            let batches = match batches(records) {
                Ok(b) => b,
                Err(e) => return format!("cannot be read: {e}"),
            };
            let before = at;
            let mut buf = Vec::new();
            for b in &batches {
                at = b.last_offset + 1;
                if b.is_control() {
                    let commits = match b.marker() {
                        Ok(Some(commits)) => commits,
                        Ok(None) => return "control batch missing marker".into(),
                        Err(e) => return format!("cannot read marker: {e}"),
                    };
                    let _ = write!(
                        all,
                        " {}:{}",
                        b.base_offset,
                        if commits { "C" } else { "A" }
                    );
                    continue;
                }
                let records = match b.records(&mut buf) {
                    Ok(records) => records,
                    Err(e) => return format!("cannot read records: {e}"),
                };
                for r in records {
                    let r = match r {
                        Ok(r) => r,
                        Err(e) => return format!("cannot read record: {e}"),
                    };
                    let value = r.value.map(String::from_utf8_lossy);
                    let _ = write!(all, " {}:{value:?}", r.offset);
                }
            }
            if matches!(v, Version::Exact(_)) || at == before || p.error_code != 0 {
                return format!(
                    "{} end {} stable {} from {} aborted {aborted:?}{all}",
                    code(p.error_code),
                    p.high_watermark,
                    p.last_stable_offset,
                    p.log_start_offset,
                );
            }
        }
        "did not finish reading the partition".into()
    }

    async fn list_offsets(&mut self, v: Version, part: Part, time: i64, committed: bool) -> String {
        let broker = self.leader(part).await;
        let version = self.version(ApiKey::ListOffsets, v).unwrap_or(0);
        let mut request = ListOffsetsRequest::default()
            .with_replica_id((-1).into())
            .with_topics(vec![
                ListOffsetsTopic::default()
                    .with_name(self.topic(part.0))
                    .with_partitions(vec![
                        ListOffsetsPartition::default()
                            .with_partition_index(part.1)
                            .with_timestamp(time),
                    ]),
            ]);
        if version >= 2 {
            request.isolation_level = committed.into();
        }
        let api = ApiKey::ListOffsets;
        match self.ask_at(&broker, api, v, request.into()).await {
            Ok(Some(ResponseKind::ListOffsets(r))) => {
                let p = r.topics.first().and_then(|t| t.partitions.first());
                p.map_or("nothing".into(), |p| match p.error_code {
                    0 => format!("ok, time {}, offset {}", p.timestamp, p.offset),
                    e => code(e),
                })
            }
            Ok(_) => unreachable!("an answer to something else"),
            Err(e) => e,
        }
    }

    async fn committed(
        &mut self,
        v: Version,
        group: u8,
        parts: Option<&[Part]>,
        stable: bool,
    ) -> String {
        let version = self.version(ApiKey::OffsetFetch, v).unwrap_or(0);
        for p in parts.into_iter().flatten() {
            let _ = self.leader(*p).await;
        }
        for t in [0, 1] {
            let _ = self.leader((t, 0)).await;
        }
        let mut request = OffsetFetchRequest::default();
        if version >= 7 {
            request.require_stable = stable;
        }
        if version >= 8 {
            let topics = parts.map(|parts| {
                let topic = |p: &Part| {
                    let t = OffsetFetchRequestTopics::default().with_partition_indexes(vec![p.1]);
                    match version >= 10 {
                        true => t.with_topic_id(self.id(p.0)),
                        false => t.with_name(self.topic(p.0)),
                    }
                };
                parts.iter().map(topic).collect()
            });
            request.groups = vec![
                OffsetFetchRequestGroup::default()
                    .with_group_id(self.group(group))
                    .with_topics(topics),
            ];
        } else {
            request.group_id = self.group(group);
            let all: [Part; 1] = [(0, 0)];
            // Before version 2, there is no way to ask for everything.
            let parts = if version < 2 {
                parts.or(Some(&all[..]))
            } else {
                parts
            };
            request.topics = parts.map(|parts| {
                let topic = |p: &Part| {
                    OffsetFetchRequestTopic::default()
                        .with_name(self.topic(p.0))
                        .with_partition_indexes(vec![p.1])
                };
                parts.iter().map(topic).collect()
            });
        }
        // Error of all, and topic, partition, error, offset and metadata of each.
        type Found = (i16, Vec<(String, i32, i16, i64, String)>);
        let names: BTreeMap<Uuid, String> = (self.ids.iter())
            .map(|(t, id)| (*id, self.topic(*t).0.to_string()))
            .collect();
        let of = |r: &ResponseKind| -> Found {
            let ResponseKind::OffsetFetch(r) = r else {
                return (0, Vec::new());
            };
            let mut all = Vec::new();
            let mut error = r.error_code;
            for t in &r.topics {
                for p in &t.partitions {
                    let metadata = p.metadata.as_ref().map_or("-".into(), |m| m.to_string());
                    let name = t.name.0.to_string();
                    all.push((
                        name,
                        p.partition_index,
                        p.error_code,
                        p.committed_offset,
                        metadata,
                    ));
                }
            }
            for g in &r.groups {
                error = g.error_code;
                for t in &g.topics {
                    for p in &t.partitions {
                        let metadata = p.metadata.as_ref().map_or("-".into(), |m| m.to_string());
                        let known = names.get(&t.topic_id).cloned();
                        let name = known.unwrap_or_else(|| t.name.0.to_string());
                        all.push((
                            name,
                            p.partition_index,
                            p.error_code,
                            p.committed_offset,
                            metadata,
                        ));
                    }
                }
            }
            all.sort();
            (error, all)
        };
        let broker = self.coordinator(&self.group(group).0, false).await;
        let api = ApiKey::OffsetFetch;
        let answer = self.ask_until(&broker, api, v, request.into(), |r| of(r).0);
        match answer.await {
            Ok(r) => {
                let (error, all) = of(&r);
                let run = format!("{}-", self.side.run);
                let all: Vec<_> = (all.iter())
                    .map(|(t, p, e, offset, metadata)| {
                        let name = t.strip_prefix(&run).unwrap_or(t);
                        format!("{name}/{p} {} {offset} {metadata:?}", code(*e))
                    })
                    .collect();
                format!("{} {all:?}", code(error))
            }
            Err(e) => e,
        }
    }

    /// Requests that wait for other members have a connection of their own.
    async fn member(&mut self, n: usize, r: &Request) -> String {
        let (api, group, member, body): (_, _, _, RequestKind) = match &r.ask {
            Ask::Join {
                group,
                member,
                new,
                stranger,
                is_static,
                kind,
                protocols,
                session_ms,
            } => {
                let version = self.version(ApiKey::JoinGroup, r.version).unwrap_or(0);
                let known = self.members.get(&(*group, *member));
                let id = match known {
                    _ if *stranger => "stranger".into(),
                    Some(j) if !new => j.id.clone(),
                    _ => String::new(),
                };
                let protocols = protocols.iter().map(|p| {
                    JoinGroupRequestProtocol::default()
                        .with_name(text(*p))
                        .with_metadata(join_metadata(kind, *member, p))
                });
                let mut request = JoinGroupRequest::default()
                    .with_group_id(self.group(*group))
                    .with_session_timeout_ms(*session_ms)
                    .with_member_id(text(id))
                    .with_protocol_type(text(*kind))
                    .with_protocols(protocols.collect());
                if version >= 1 {
                    request.rebalance_timeout_ms = 60_000;
                }
                if version >= 5 && *is_static {
                    request.group_instance_id = Some(text(format!("instance-{member}")));
                }
                (ApiKey::JoinGroup, *group, *member, request.into())
            }
            Ask::Sync {
                group,
                member,
                protocol,
            } => {
                let version = self.version(ApiKey::SyncGroup, r.version).unwrap_or(0);
                let (id, generation, instance) = self.who_is(*group, *member);
                let known = self.members.get(&(*group, member.member));
                let others = known.map_or(&[][..], |j| &j.others);
                let assignments = others.iter().map(|o| {
                    SyncGroupRequestAssignment::default()
                        .with_member_id(text(o.clone()))
                        .with_assignment(sync_assignment(n))
                });
                let mut request = SyncGroupRequest::default()
                    .with_group_id(self.group(*group))
                    .with_generation_id(generation)
                    .with_member_id(id)
                    .with_assignments(assignments.collect());
                if version >= 3 {
                    request.group_instance_id = instance;
                }
                if version >= 5
                    && let Some((kind, name)) = protocol
                {
                    request.protocol_type = Some(text(*kind));
                    request.protocol_name = Some(text(*name));
                }
                (ApiKey::SyncGroup, *group, member.member, request.into())
            }
            _ => unreachable!("nobody else waits"),
        };
        let broker = self.coordinator(&self.group(group).0, false).await;
        let Some(version) = self.version(api, r.version) else {
            return format!("unavailable: {api:?} version {}", r.version);
        };
        let side = self.side.clone();
        let sent = self.sent.clone();
        self.waiting.spawn(async move {
            let answer = async {
                let mut conn = Conn::open(&side, &broker)
                    .await
                    .map_err(|e| e.to_string())?;
                for _ in 0..50 {
                    let answer = conn.ask(api, version, &body, Some((n, &sent))).await;
                    let answer = answer.map_err(|e| match e.is::<std::io::Error>() {
                        true => "closed".to_string(),
                        false => e.to_string(),
                    })?;
                    let answer = answer.expect("it has one");
                    let error = match &answer {
                        ResponseKind::JoinGroup(r) => r.error_code,
                        ResponseKind::SyncGroup(r) => r.error_code,
                        _ => 0,
                    };
                    let loading = matches!(
                        ResponseError::try_from_code(error),
                        Some(
                            ResponseError::CoordinatorLoadInProgress
                                | ResponseError::CoordinatorNotAvailable
                                | ResponseError::NotCoordinator
                        )
                    );
                    if !loading {
                        return Ok(answer);
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                Err("never ready".to_string())
            };
            (n, group, member, answer.await)
        });
        "pending".into()
    }

    fn member_answer(&mut self, (_, group, member, answer): Waiting) -> String {
        match answer {
            Err(e) => e,
            Ok(ResponseKind::JoinGroup(r)) => {
                let known = self.members.entry((group, member)).or_default();
                if !r.member_id.is_empty() && &*r.member_id != "stranger" {
                    known.id = r.member_id.to_string();
                }
                let leads = r.leader == r.member_id && !r.leader.is_empty();
                if r.error_code == 0 {
                    known.generation = r.generation_id;
                    known.others = match leads {
                        true => r.members.iter().map(|m| m.member_id.to_string()).collect(),
                        false => Vec::new(),
                    };
                }
                let mut metadata: Vec<_> = (r.members.iter()).map(|m| m.metadata.clone()).collect();
                metadata.sort();
                format!(
                    "{} generation {}, {:?} {:?}, leads: {leads}, skips: {}, has an id: {}, members {metadata:?}",
                    code(r.error_code),
                    r.generation_id,
                    r.protocol_type.as_deref().unwrap_or("-"),
                    r.protocol_name.as_deref().unwrap_or("-"),
                    r.skip_assignment,
                    !r.member_id.is_empty(),
                )
            }
            Ok(ResponseKind::SyncGroup(r)) => format!(
                "{} {:?} {:?} {:?}",
                code(r.error_code),
                r.protocol_type.as_deref().unwrap_or("-"),
                r.protocol_name.as_deref().unwrap_or("-"),
                r.assignment
            ),
            Ok(_) => unreachable!("an answer to something else"),
        }
    }
}

#[cfg(test)]
mod membership_fixture_tests {
    use super::*;

    #[test]
    fn classic_consumer_fixtures_use_wire_subscription_and_assignment() {
        let subscription = Subscription::decode(join_metadata(PROTOCOL_TYPE, 2, "range")).unwrap();
        assert_eq!(subscription.user_data, Some(Bytes::from_static(b"2 range")));
        assert_eq!(join_metadata("other", 2, "range"), b"2 range"[..]);
        let assignment = Assignment::decode(sync_assignment(5)).unwrap();
        assert_eq!(assignment.user_data, Some(Bytes::from_static(b"from 5")));
    }
}
