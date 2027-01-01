//! One connection to a broker, with many requests at a time.

use std::any::Any;
use std::collections::{BTreeMap, VecDeque};
use std::io::{self, IoSlice};
use std::marker::PhantomData;
use std::ops::RangeInclusive;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicI32, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::{
    ApiKey, ApiVersionsRequest, ApiVersionsResponse, ProduceResponse, RequestHeader, ResponseHeader,
};
use kafka_protocol::protocol::{Decodable, Encodable, HeaderVersion, Request, StrBytes};
use parking_lot::Mutex;
use tokio::io::{AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::task::AbortHandle;
use tokio::time::Instant;

use crate::config::ClientConfig;
use crate::network::{ReadHalf, WriteHalf};
use crate::security::Secured;
use crate::{Error, Result};

/// Protects against allocating whatever a corrupt length header asks for.
const MAX_FRAME: usize = 256 << 20;
/// Room for small answers. Larger ones get memory of their own size.
const READ_BUFFER: usize = 32 << 10;
/// What waits is written together, up to so many requests.
const WRITE_TOGETHER: usize = 32;
/// How long to look for the reason when nothing can be written any more.
const LAST_WORDS: Duration = Duration::from_millis(100);
/// The one that Apache Kafka 4.1 has.
const API_VERSIONS: i16 = 4;

/// What a broker can do (KIP-35, KIP-584).
#[derive(Debug, Clone, Default)]
pub struct Versions {
    apis: BTreeMap<i16, (i16, i16)>,
    /// Features and their level, for the whole cluster.
    pub(crate) features: BTreeMap<String, i16>,
    /// Larger for newer features. Negative if the broker does not know.
    pub(crate) features_epoch: i64,
}

impl Versions {
    fn read(resp: &ApiVersionsResponse) -> Self {
        let apis = resp.api_keys.iter();
        let features = resp.finalized_features.iter();
        Versions {
            apis: apis
                .map(|k| (k.api_key, (k.min_version, k.max_version)))
                .collect(),
            features: features
                .map(|f| (f.name.to_string(), f.max_version_level))
                .collect(),
            features_epoch: resp.finalized_features_epoch,
        }
    }

    /// The newest version that the broker and we know.
    fn newest(&self, api: i16, name: &str, ours: RangeInclusive<i16>) -> Result<i16> {
        let Some((lo, hi)) = self.apis.get(&api).copied() else {
            return Err(Error::UnsupportedVersion(format!(
                "it does not know {name}"
            )));
        };
        let version = hi.min(*ours.end());
        if version < lo.max(*ours.start()) {
            let (from, to) = ours.into_inner();
            return Err(Error::UnsupportedVersion(format!(
                "it has {name} in versions {lo} to {hi}, and {from} to {to} are needed"
            )));
        }
        Ok(version)
    }
}

/// "Fetch" for a `FetchRequest`.
pub(crate) fn name_of<R: Request>() -> &'static str {
    let name = std::any::type_name::<R>();
    let name = name.rsplit("::").next().unwrap_or(name);
    name.strip_suffix("Request").unwrap_or(name)
}

enum Waiter {
    /// For the answer.
    Answer(oneshot::Sender<Result<Bytes>>),
    /// The broker sends no answer, so this is for the end of the write.
    Written(oneshot::Sender<Result<Bytes>>),
}

struct Outgoing {
    id: i32,
    /// Only internal ApiVersions during setup bypasses an earlier probe throttle.
    probe: bool,
    api: i16,
    version: i16,
    head: Bytes,
    parts: Vec<Bytes>,
    /// From when it is written.
    timeout: Duration,
    /// It must not be sent after that.
    until: Option<Instant>,
    waiter: Waiter,
}

/// A request that has been written.
struct Sent {
    id: i32,
    api: i16,
    version: i16,
    until: Instant,
    /// A broker throttle may extend the ordinary request timeout, but not this limit.
    expires: Option<Instant>,
    reply: oneshot::Sender<Result<Bytes>>,
}

struct State {
    /// Since when.
    closed: Option<Instant>,
    /// Nothing can be sent any more, but there can still be answers to read.
    broken: bool,
    /// Requests that are not written yet.
    queued: usize,
    /// In the order in which they were written, which is that of the answers.
    sent: VecDeque<Sent>,
    /// When what is being written has to be done.
    write_until: Option<Instant>,
    /// The broker asks to send nothing before that (KIP-219).
    throttled_until: Option<Instant>,
    /// The last request or answer.
    used: Instant,
    /// When `watch` looks at all this again.
    look_at: Instant,
}

struct Shared {
    state: Mutex<State>,
    /// `watch` has to look sooner.
    sooner: Notify,
    /// There may be nothing more to wait for.
    answered: Notify,
    /// The same, for those who only look.
    drained: Notify,
    max_idle: Option<Duration>,
    patience: Option<Duration>,
    write_limit: Arc<Mutex<Option<Instant>>>,
}

impl Shared {
    fn close(&self, timed_out: bool) {
        let mut state = self.state.lock();
        state.closed.get_or_insert_with(Instant::now);
        state.queued = 0;
        for sent in state.sent.drain(..) {
            // Without a word, they get `Closed`. As in Java, all of them have waited in vain, not only the first one.
            if timed_out {
                let _ = sent.reply.send(Err(Error::Timeout("an answer")));
            }
        }
        self.drained.notify_waiters();
    }

    fn answer(&self, frame: Bytes) -> Result<()> {
        let id = (&frame[..4]).get_i32();
        let mut state = self.state.lock();
        state.used = Instant::now();
        // Reads win a tie with the timer in run(). Leave an expired request for close().
        let expires = state.sent.front().and_then(|s| s.expires);
        if expires.is_some_and(|at| state.used >= at) {
            return Err(Error::Timeout("an answer"));
        }
        let Some(sent) = state.sent.pop_front().filter(|s| s.id == id) else {
            return Err(Error::protocol("an answer that nobody has asked for"));
        };
        let throttle = throttle_time(sent.api, sent.version, &frame);
        state.throttle(throttle);
        if state.sent.is_empty() {
            self.answered.notify_one();
            self.drained.notify_waiters();
        }
        drop(state);
        // A dropped receiver only means that nobody wants the answer any more.
        let _ = sent.reply.send(Ok(frame));
        Ok(())
    }
}

impl State {
    fn throttle(&mut self, time: Duration) {
        if time.is_zero() {
            return;
        }
        let until = Instant::now() + time;
        self.throttled_until = self.throttled_until.max(Some(until));
        // The broker takes its time for those as well.
        self.sent.iter_mut().for_each(|s| s.until += time);
    }

    fn next_timeout(&self) -> Option<Instant> {
        let sent = self
            .sent
            .iter()
            .map(|s| s.expires.map_or(s.until, |at| at.min(s.until)));
        sent.chain(self.write_until).min()
    }
}

/// How long the broker wants us to wait. Older versions do that on the side of the broker, and must not wait twice.
fn throttle_time(api: i16, version: i16, frame: &Bytes) -> Duration {
    let Ok(api) = ApiKey::try_from(api) else {
        return Duration::ZERO;
    };
    let since = match api {
        ApiKey::Fetch => 8,
        ApiKey::Metadata => 6,
        ApiKey::OffsetCommit | ApiKey::OffsetFetch => 4,
        ApiKey::ListOffsets | ApiKey::JoinGroup | ApiKey::CreateTopics => 3,
        ApiKey::FindCoordinator
        | ApiKey::Heartbeat
        | ApiKey::LeaveGroup
        | ApiKey::SyncGroup
        | ApiKey::DescribeGroups
        | ApiKey::ListGroups
        | ApiKey::DeleteTopics
        | ApiKey::ApiVersions
        | ApiKey::OffsetForLeaderEpoch
        | ApiKey::DescribeConfigs => 2,
        ApiKey::DeleteRecords
        | ApiKey::InitProducerId
        | ApiKey::AddPartitionsToTxn
        | ApiKey::AddOffsetsToTxn
        | ApiKey::EndTxn
        | ApiKey::TxnOffsetCommit
        | ApiKey::DescribeAcls
        | ApiKey::CreateAcls
        | ApiKey::DeleteAcls
        | ApiKey::AlterConfigs
        | ApiKey::AlterReplicaLogDirs
        | ApiKey::DescribeLogDirs
        | ApiKey::CreatePartitions
        | ApiKey::CreateDelegationToken
        | ApiKey::DescribeDelegationToken
        | ApiKey::RenewDelegationToken
        | ApiKey::ExpireDelegationToken
        | ApiKey::DeleteGroups => 1,
        ApiKey::OffsetDelete
        | ApiKey::ElectLeaders
        | ApiKey::IncrementalAlterConfigs
        | ApiKey::AlterPartitionReassignments
        | ApiKey::ListPartitionReassignments
        | ApiKey::DescribeUserScramCredentials
        | ApiKey::AlterUserScramCredentials
        | ApiKey::DescribeTopicPartitions
        | ApiKey::ConsumerGroupHeartbeat
        | ApiKey::ConsumerGroupDescribe
        | ApiKey::DescribeClientQuotas
        | ApiKey::AlterClientQuotas
        | ApiKey::UpdateFeatures
        | ApiKey::DescribeCluster
        | ApiKey::DescribeProducers
        | ApiKey::DescribeTransactions
        | ApiKey::ListTransactions
        | ApiKey::ListConfigResources
        | ApiKey::ShareGroupDescribe
        | ApiKey::StreamsGroupDescribe
        | ApiKey::DescribeShareGroupOffsets
        | ApiKey::AlterShareGroupOffsets
        | ApiKey::DeleteShareGroupOffsets
        | ApiKey::AddRaftVoter
        | ApiKey::RemoveRaftVoter
        | ApiKey::ShareGroupHeartbeat
        | ApiKey::StreamsGroupHeartbeat
        | ApiKey::ShareFetch
        | ApiKey::ShareAcknowledge
        | ApiKey::GetTelemetrySubscriptions
        | ApiKey::PushTelemetry
        | ApiKey::UpdateRaftVoter
        | ApiKey::StreamsGroupTopologyDescriptionUpdate
        | ApiKey::UnregisterController
        | ApiKey::UnregisterBroker => 0,
        // The reader of `Produce` handles its own throttle field.
        _ => return Duration::ZERO,
    };
    if version < since {
        return Duration::ZERO;
    }
    let mut rest = frame.clone();
    if ResponseHeader::decode(&mut rest, api.response_header_version(version)).is_err() {
        return Duration::ZERO;
    }
    // OffsetDelete starts with the top-level error, even on success.
    if api == ApiKey::OffsetDelete && rest.try_get_i16().is_err() {
        return Duration::ZERO;
    }
    // These responses put the duration after the result, before any tags. Decode
    // these infrequent admin replies here too, since the caller may never read them.
    use kafka_protocol::messages as wire;
    let millis = match api {
        // A v0 fallback has no throttle, so a failed decode needs no retry here.
        ApiKey::ApiVersions => {
            ApiVersionsResponse::decode(&mut rest, version).map_or(0, |r| r.throttle_time_ms)
        }
        ApiKey::CreateDelegationToken => {
            wire::CreateDelegationTokenResponse::decode(&mut rest, version)
                .map_or(0, |r| r.throttle_time_ms)
        }
        ApiKey::DescribeDelegationToken => {
            wire::DescribeDelegationTokenResponse::decode(&mut rest, version)
                .map_or(0, |r| r.throttle_time_ms)
        }
        ApiKey::RenewDelegationToken => {
            wire::RenewDelegationTokenResponse::decode(&mut rest, version)
                .map_or(0, |r| r.throttle_time_ms)
        }
        ApiKey::ExpireDelegationToken => {
            wire::ExpireDelegationTokenResponse::decode(&mut rest, version)
                .map_or(0, |r| r.throttle_time_ms)
        }
        _ => rest.try_get_i32().unwrap_or(0),
    };
    Duration::from_millis(millis.max(0) as u64)
}

/// Only connection handles and outstanding replies own the task, never the task itself.
struct ConnectionTask(AbortHandle);

impl Drop for ConnectionTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

pub struct Conn {
    tx: mpsc::UnboundedSender<Outgoing>,
    shared: Arc<Shared>,
    client_id: StrBytes,
    request_timeout: Duration,
    next_id: AtomicI32,
    versions: Versions,
    task: Arc<ConnectionTask>,
    /// If the login ends: when to open another connection, and when not to use this one any more.
    login_ends: Option<(Instant, Instant)>,
    /// Versions are known, and the login is done.
    is_open: bool,
}

impl Drop for Conn {
    fn drop(&mut self) {
        // Nobody wants the answers of an attempt that has failed or took too long.
        if !self.is_open {
            self.close();
        }
    }
}

/// A response that is still on its way.
pub struct Reply<T> {
    _task: Arc<ConnectionTask>,
    rx: oneshot::Receiver<Result<Bytes>>,
    shared: Arc<Shared>,
    version: i16,
    _response: PhantomData<fn() -> T>,
}

impl<T: Decodable + HeaderVersion + 'static> Reply<T> {
    /// With a time limit that starts when the request is written. When that is over, the connection is closed: what comes
    /// behind it would have to wait as well, and nobody knows whether the broker is still there (K-11).
    pub async fn recv(self) -> Result<T> {
        let mut frame = self.rx.await.map_err(|_| Error::Closed)??;
        ResponseHeader::decode(&mut frame, T::header_version(self.version))
            .map_err(Error::protocol)?;
        let resp = T::decode(&mut frame, self.version).map_err(Error::protocol)?;
        if let Some(produced) = (&resp as &dyn Any).downcast_ref::<ProduceResponse>()
            && self.version >= 6
        {
            let millis = produced.throttle_time_ms.max(0) as u64;
            let mut state = self.shared.state.lock();
            state.throttle(Duration::from_millis(millis));
        }
        Ok(resp)
    }
}

/// A request that the broker does not answer.
pub struct Written {
    _task: Arc<ConnectionTask>,
    rx: oneshot::Receiver<Result<Bytes>>,
}

impl Written {
    /// Waits until the operating system has all of it. Nobody knows whether it arrives.
    pub async fn done(self) -> Result<()> {
        self.rx.await.map_err(|_| Error::Closed)?.map(drop)
    }
}

impl Conn {
    /// A connection without a [`Client`](crate::Client), to `host:port`. Nobody opens it again.
    pub async fn connect(config: &ClientConfig, broker: &str) -> Result<Self> {
        let secured = Secured::new(&config.security, config.network.clone())?;
        let attempt = Self::open(config, &secured, broker, broker);
        let attempt = tokio::time::timeout(config.socket_connection_setup_timeout, attempt);
        attempt.await.map_err(|_| Error::Timeout("a connection"))?
    }

    /// `host` is `host:port` as the cluster names it, and `address` is where that is.
    pub(crate) async fn open(
        config: &ClientConfig,
        secured: &Secured,
        host: &str,
        address: &str,
    ) -> Result<Self> {
        let network = &*config.network;
        let (r, w) = network.connect(address, &config.socket()).await?;
        let write_limit = Arc::default();
        let w = DeadlineWriter {
            inner: w,
            limit: Arc::clone(&write_limit),
        };
        let (r, w, handshake) = secured.encrypt(host, r, Box::new(w)).await?;
        let now = Instant::now();
        let shared = Arc::new(Shared {
            state: Mutex::new(State {
                closed: None,
                broken: false,
                queued: 0,
                sent: VecDeque::new(),
                write_until: None,
                throttled_until: None,
                used: now,
                look_at: now,
            }),
            sooner: Notify::new(),
            answered: Notify::new(),
            drained: Notify::new(),
            max_idle: config.connections_max_idle,
            patience: config.patience,
            write_limit,
        });
        let (tx, rx) = mpsc::unbounded_channel();
        let task = tokio::spawn(run(r, w, rx, shared.clone()));
        let mut conn = Conn {
            tx,
            shared,
            client_id: StrBytes::from_string(config.client_id.clone()),
            request_timeout: config.request_timeout,
            next_id: AtomicI32::new(0),
            versions: Versions {
                apis: BTreeMap::from([(ApiVersionsRequest::KEY, (0, API_VERSIONS))]),
                ..Versions::default()
            },
            task: Arc::new(ConnectionTask(task.abort_handle())),
            login_ends: None,
            is_open: false,
        };
        let versions = conn.ask_for_versions().await;
        // With TLS 1.3, this is where we get to know that the broker does not take our certificate.
        conn.versions = versions.map_err(|e| handshake.refused().unwrap_or(e))?;
        // The time that the login itself takes may count as well.
        let begin = Instant::now();
        if let Some(lifetime) = secured.log_in(&conn).await? {
            // Not all at once, if many connections were made at the same time.
            let part = 0.8 + 0.1 * f64::from(network.random()[0]) / 256.0;
            let after = |part| begin + lifetime.mul_f64(part);
            conn.login_ends = Some((after(part), after(0.95)));
        }
        conn.is_open = true;
        Ok(conn)
    }

    async fn ask_for_versions(&self) -> Result<Versions> {
        let mut version = API_VERSIONS;
        loop {
            let mut req = ApiVersionsRequest::default();
            if version >= 3 {
                req.client_software_name = StrBytes::from_static_str("kafstream");
                req.client_software_version = StrBytes::from_static_str(env!("CARGO_PKG_VERSION"));
            }
            let reply = self.start(&req, version, self.request_timeout)?;
            let mut frame = reply.rx.await.map_err(|_| Error::Closed)??;
            // This one always has the oldest header, because the client does not know the version yet.
            frame.advance(4);
            // As in Java, try the requested version first, then the oldest (KIP-511).
            let resp = match ApiVersionsResponse::decode(&mut frame.clone(), version) {
                Err(_) if version > 0 => ApiVersionsResponse::decode(&mut frame, 0),
                result => result,
            }
            .map_err(Error::protocol)?;
            if resp.error_code == ResponseError::UnsupportedVersion.code() && version > 0 {
                let mut keys = resp.api_keys.iter();
                let known = keys.find(|k| k.api_key == ApiVersionsRequest::KEY);
                let maximum = known.map_or(0, |k| k.max_version);
                if !(0..=API_VERSIONS).contains(&maximum) {
                    tracing::debug!(
                        version,
                        maximum,
                        code = resp.error_code,
                        "cannot retry ApiVersions"
                    );
                    // Like Java, send nothing more. Our setup deadline still bounds this wait.
                    self.tx.closed().await;
                    return Err(Error::Closed);
                }
                version = maximum;
                continue;
            }
            if resp.error_code != 0 {
                tracing::debug!(
                    version,
                    code = resp.error_code,
                    "broker refused ApiVersions"
                );
                // The broker refused the probe, not the request waiting for this connection.
                return Err(Error::Closed);
            }
            return Ok(Versions::read(&resp));
        }
    }

    pub fn is_closed(&self) -> bool {
        let state = self.shared.state.lock();
        state.closed.is_some() || state.broken
    }

    /// Since when it is closed.
    pub(crate) fn closed_at(&self) -> Option<Instant> {
        let state = self.shared.state.lock();
        let broken = state.broken.then(Instant::now);
        state.closed.or(broken)
    }

    /// Whether new requests can use it.
    pub fn is_usable(&self) -> bool {
        !self.is_closed() && !self.is_expired()
    }

    /// The broker closes the connection at the next request, or will do so very soon.
    pub(crate) fn is_expired(&self) -> bool {
        self.login_ends
            .is_some_and(|(_, over)| Instant::now() >= over)
    }

    /// It is time to open another connection, while this one still works.
    pub(crate) fn needs_successor(&self) -> bool {
        self.login_ends
            .is_some_and(|(soon, _)| Instant::now() >= soon)
    }

    /// Waits until every request has its answer.
    pub(crate) async fn drained(&self) {
        loop {
            let answered = self.shared.drained.notified();
            if self.in_flight() == 0 || self.is_closed() {
                return;
            }
            answered.await;
        }
    }

    /// Ends the connection. Whoever waits for an answer gets [`Error::Closed`]. Without this, it ends when nobody has it any
    /// more and all replies and write receipts have been received or dropped.
    pub fn close(&self) {
        self.task.0.abort();
        self.shared.close(false);
    }

    /// The requests that have no answer yet, also those that were not sent yet.
    pub fn in_flight(&self) -> usize {
        let state = self.shared.state.lock();
        state.queued + state.sent.len()
    }

    /// The broker has asked for less. Requests are held back until then.
    pub fn throttled_until(&self) -> Option<Instant> {
        let state = self.shared.state.lock();
        state.throttled_until.filter(|at| Instant::now() < *at)
    }

    pub fn versions(&self) -> &Versions {
        &self.versions
    }

    /// Version range the broker supports for an API, if it knows the API at all.
    pub fn broker_versions(&self, api_key: i16) -> Option<(i16, i16)> {
        self.versions.apis.get(&api_key).copied()
    }

    /// The newest version that the broker and we know.
    pub fn version<R: Request>(&self) -> Result<i16> {
        self.version_in::<R>(R::VERSIONS.min..=R::VERSIONS.max)
    }

    /// The same if we can only use some of them.
    pub fn version_in<R: Request>(&self, ours: RangeInclusive<i16>) -> Result<i16> {
        let (from, to) = ours.into_inner();
        let ours = from.max(R::VERSIONS.min)..=to.min(R::VERSIONS.max);
        self.versions.newest(R::KEY, name_of::<R>(), ours)
    }

    /// Queues a request and returns a handle for the response. `max_version` is the highest version
    /// the caller can handle.
    pub fn send<R: Request>(&self, req: &R, max_version: i16) -> Result<Reply<R::Response>> {
        self.send_until(req, max_version, None)
    }

    /// The same for a request that must not be sent after a certain time, also if the process stands still meanwhile. Then
    /// the answer is [`Error::Timeout`]. What has been sent before that can still arrive late, see
    /// [`Socket::patience`](crate::network::Socket::patience).
    pub fn send_until<R: Request>(
        &self,
        req: &R,
        max_version: i16,
        until: Option<Instant>,
    ) -> Result<Reply<R::Response>> {
        let version = self.version_in::<R>(0..=max_version)?;
        let head = self.head(req, version)?;
        self.queue_answered::<R>(version, head, Vec::new(), self.request_timeout, until)
    }

    /// Queues a request in this version. `timeout` counts from when it is written.
    pub fn start<R: Request>(
        &self,
        req: &R,
        version: i16,
        timeout: Duration,
    ) -> Result<Reply<R::Response>> {
        let head = self.head(req, version)?;
        self.queue_answered::<R>(version, head, Vec::new(), timeout, None)
    }

    /// The same for a body that is encoded already. It is written without another copy.
    pub fn start_parts<R: Request>(
        &self,
        version: i16,
        body: Vec<Bytes>,
        timeout: Duration,
    ) -> Result<Reply<R::Response>> {
        self.start_parts_until::<R>(version, body, timeout, None)
    }

    pub(crate) fn start_parts_until<R: Request>(
        &self,
        version: i16,
        body: Vec<Bytes>,
        timeout: Duration,
        until: Option<Instant>,
    ) -> Result<Reply<R::Response>> {
        let head = self.begin::<R>(version, 0)?;
        self.queue_answered::<R>(version, head, body, timeout, until)
    }

    /// The same for a request that the broker does not answer, such as `Produce` with `acks=0`.
    pub fn start_unanswered<R: Request>(
        &self,
        version: i16,
        body: Vec<Bytes>,
        timeout: Duration,
    ) -> Result<Written> {
        let head = self.begin::<R>(version, 0)?;
        let (tx, rx) = oneshot::channel();
        self.queue::<R>(version, head, body, timeout, None, Waiter::Written(tx))?;
        Ok(Written {
            _task: self.task.clone(),
            rx,
        })
    }

    /// Room for the length, and the header.
    fn begin<R: Request>(&self, version: i16, body: usize) -> Result<(i32, BytesMut)> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let mut head = BytesMut::with_capacity(body + 32 + self.client_id.len());
        head.put_i32(0);
        RequestHeader::default()
            .with_request_api_key(R::KEY)
            .with_request_api_version(version)
            .with_correlation_id(id)
            .with_client_id(Some(self.client_id.clone()))
            .encode(&mut head, R::header_version(version))
            .map_err(Error::protocol)?;
        Ok((id, head))
    }

    fn head<R: Request>(&self, req: &R, version: i16) -> Result<(i32, BytesMut)> {
        // It fails for a field that this version does not have.
        let wrong = |e| Error::UnsupportedVersion(format!("{} {version}: {e}", name_of::<R>()));
        let size = req.compute_size(version).map_err(wrong)?;
        let (id, mut head) = self.begin::<R>(version, size)?;
        req.encode(&mut head, version).map_err(wrong)?;
        Ok((id, head))
    }

    fn queue_answered<R: Request>(
        &self,
        version: i16,
        head: (i32, BytesMut),
        parts: Vec<Bytes>,
        timeout: Duration,
        until: Option<Instant>,
    ) -> Result<Reply<R::Response>> {
        let (tx, rx) = oneshot::channel();
        self.queue::<R>(version, head, parts, timeout, until, Waiter::Answer(tx))?;
        Ok(Reply {
            _task: self.task.clone(),
            rx,
            shared: self.shared.clone(),
            version,
            _response: PhantomData,
        })
    }

    fn queue<R: Request>(
        &self,
        version: i16,
        (id, mut head): (i32, BytesMut),
        parts: Vec<Bytes>,
        timeout: Duration,
        until: Option<Instant>,
        waiter: Waiter,
    ) -> Result<()> {
        let len = head.len() - 4 + parts.iter().map(Bytes::len).sum::<usize>();
        let len = i32::try_from(len).map_err(|_| Error::protocol("the request is too large"))?;
        head[..4].copy_from_slice(&len.to_be_bytes());
        let out = Outgoing {
            id,
            probe: !self.is_open && R::KEY == ApiVersionsRequest::KEY,
            api: R::KEY,
            version,
            head: head.freeze(),
            parts,
            timeout,
            until,
            waiter,
        };
        // Under the lock, so that it is counted before it is written.
        let mut state = self.shared.state.lock();
        if state.closed.is_some() || state.broken {
            return Err(Error::Closed);
        }
        self.tx.send(out).map_err(|_| Error::Closed)?;
        state.queued += 1;
        Ok(())
    }
}

/// The task of a connection. It ends with an error, when nobody has used the connection for some time, or when nobody has it any
/// more and all replies and write receipts have been received or dropped.
async fn run(
    r: ReadHalf,
    w: WriteHalf,
    rx: mpsc::UnboundedReceiver<Outgoing>,
    shared: Arc<Shared>,
) {
    let end = tokio::select! {
        biased;
        end = read(r, &shared) => end,
        end = write(w, rx, &shared) => end,
        end = watch(&shared) => end,
    };
    match &end {
        Ok(()) => tracing::debug!("connection ends"),
        Err(e) => tracing::debug!("connection lost: {e}"),
    }
    shared.close(matches!(end, Err(Error::Timeout(_))));
}

/// Pieces of requests that are written with as few system calls as possible.
#[derive(Default)]
struct Frames {
    pieces: VecDeque<Bytes>,
    len: usize,
}

impl Frames {
    fn push(&mut self, piece: Bytes) {
        if !piece.is_empty() {
            self.len += piece.len();
            self.pieces.push_back(piece);
        }
    }
}

impl Buf for Frames {
    fn remaining(&self) -> usize {
        self.len
    }

    fn chunk(&self) -> &[u8] {
        self.pieces.front().map_or(&[], |p| p)
    }

    fn chunks_vectored<'a>(&'a self, dst: &mut [IoSlice<'a>]) -> usize {
        let mut n = 0;
        for (slot, piece) in dst.iter_mut().zip(&self.pieces) {
            *slot = IoSlice::new(piece);
            n += 1;
        }
        n
    }

    fn advance(&mut self, mut n: usize) {
        self.len -= n;
        while let Some(front) = self.pieces.front_mut() {
            if n < front.len() {
                front.advance(n);
                return;
            }
            n -= front.len();
            self.pieces.pop_front();
        }
    }
}

/// The connection timer may be ready at the same time as the socket, and TLS may need several
/// socket writes in one poll. Check the clock below TLS, before each call into the network.
struct DeadlineWriter {
    inner: WriteHalf,
    limit: Arc<Mutex<Option<Instant>>>,
}

impl DeadlineWriter {
    fn ready(&mut self) -> io::Result<Pin<&mut WriteHalf>> {
        if self.limit.lock().is_some_and(|at| Instant::now() >= at) {
            return Err(io::ErrorKind::TimedOut.into());
        }
        Ok(Pin::new(&mut self.inner))
    }
}

impl AsyncWrite for DeadlineWriter {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.ready()?.poll_write(cx, buf)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.ready()?.poll_write_vectored(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.ready()?.poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.ready()?.poll_shutdown(cx)
    }
}

async fn write(
    mut w: WriteHalf,
    mut rx: mpsc::UnboundedReceiver<Outgoing>,
    shared: &Shared,
) -> Result<()> {
    let mut frames = Frames::default();
    let mut written = Vec::new();
    while let Some(first) = rx.recv().await {
        if !first.probe {
            loop {
                let throttled = shared.state.lock().throttled_until;
                match throttled {
                    Some(at) if Instant::now() < at => tokio::time::sleep_until(at).await,
                    _ => break,
                }
            }
        }
        let mut next = Some(first);
        let mut together = 0;
        let mut limited = false;
        {
            let now = Instant::now();
            let mut state = shared.state.lock();
            // A close may have cleared the count after the receive or during throttling.
            if state.closed.is_some() {
                return Err(Error::Closed);
            }
            while let Some(out) = next {
                state.queued -= 1;
                together += 1;
                let timeout = now + out.timeout;
                if out.until.is_some_and(|until| until <= now) {
                    let (Waiter::Answer(reply) | Waiter::Written(reply)) = out.waiter;
                    let _ = reply.send(Err(Error::Timeout("its turn to be sent")));
                } else {
                    limited |= out.until.is_some();
                    let until = out.until.map_or(timeout, |until| until.min(timeout));
                    let all = state.write_until.map_or(until, |all| all.min(until));
                    state.write_until = Some(all);
                    frames.push(out.head);
                    out.parts.into_iter().for_each(|p| frames.push(p));
                    match out.waiter {
                        Waiter::Written(reply) => written.push(reply),
                        Waiter::Answer(reply) => state.sent.push_back(Sent {
                            id: out.id,
                            api: out.api,
                            version: out.version,
                            until: timeout,
                            expires: out
                                .until
                                .zip(shared.patience)
                                .and_then(|(until, patience)| until.checked_add(patience)),
                            reply,
                        }),
                    }
                }
                next = match together < WRITE_TOGETHER {
                    true => rx.try_recv().ok(),
                    false => None,
                };
            }
            if limited {
                *shared.write_limit.lock() = state.write_until;
            }
            state.used = now;
            if state.next_timeout().is_some_and(|at| at < state.look_at) {
                shared.sooner.notify_one();
            }
        }
        if !frames.has_remaining() {
            continue;
        }
        // With TLS, a part can still be in a buffer after the write.
        let result = async {
            w.write_all_buf(&mut frames).await?;
            w.flush().await
        };
        let result = result.await;
        if limited {
            // On failure keep the limit while reading the broker's last words: TLS can buffer output.
            let mut limit = shared.write_limit.lock();
            if result.is_ok() {
                *limit = None;
            } else if limit.is_some_and(|at| Instant::now() >= at) {
                return Err(Error::Timeout("a batch write"));
            }
        }
        if !limited || result.is_ok() {
            shared.state.lock().write_until = None;
        }
        if let Err(e) = result {
            tracing::debug!("cannot send: {e}");
            shared.state.lock().broken = true;
            // The broker may have said why before it went away. If so, that can be read, and this ends sooner.
            tokio::time::sleep(LAST_WORDS).await;
            return Err(Error::Closed);
        }
        for reply in written.drain(..) {
            let _ = reply.send(Ok(Bytes::new()));
        }
        shared.drained.notify_waiters();
    }
    // Nobody has this connection any more, but maybe replies of it.
    while !shared.state.lock().sent.is_empty() {
        shared.answered.notified().await;
    }
    // With TLS, this says goodbye.
    let _ = w.shutdown().await;
    Ok(())
}

/// Ends when an answer has not come in time, or when nobody uses the connection.
async fn watch(shared: &Shared) -> Result<()> {
    loop {
        let at = {
            let now = Instant::now();
            let mut state = shared.state.lock();
            let timeout = state.next_timeout();
            if timeout.is_some_and(|at| at <= now) {
                return Err(Error::Timeout("an answer"));
            }
            let idle = shared.max_idle.map(|max| state.used + max);
            let is_idle = timeout.is_none() && state.queued == 0;
            if is_idle && idle.is_some_and(|at| at <= now) {
                return Ok(());
            }
            let far = now + Duration::from_secs(3600);
            // It is not idle while a request waits for its answer or for the end of throttling.
            let idle = idle.map(|at| at.max(now + Duration::from_secs(1)));
            state.look_at = timeout.into_iter().chain(idle).min().unwrap_or(far);
            state.look_at
        };
        tokio::select! {
            biased;
            () = shared.sooner.notified() => {}
            () = tokio::time::sleep_until(at) => {}
        }
    }
}

async fn read(mut r: ReadHalf, shared: &Shared) -> Result<()> {
    let mut buf = BytesMut::new();
    loop {
        // Often there are several small answers at once.
        while buf.len() < 4 {
            if buf.capacity() - buf.len() < 1 << 10 {
                buf.reserve(READ_BUFFER);
            }
            if r.read_buf(&mut buf).await? == 0 {
                return Err(Error::Closed);
            }
        }
        let len = buf.get_i32() as usize;
        if !(4..=MAX_FRAME).contains(&len) {
            // This is how an alert of TLS begins.
            let hint = match len >> 16 {
                0x1503 => ", the broker wants TLS",
                _ => "",
            };
            return Err(Error::protocol(format!("bad frame length {len}{hint}")));
        }
        if buf.len() < len {
            buf.reserve(len - buf.len());
        }
        while buf.len() < len {
            if r.read_buf(&mut buf).await? == 0 {
                return Err(Error::Closed);
            }
        }
        shared.answer(buf.split_to(len).freeze())?;
    }
}

#[cfg(test)]
mod tests {
    //! Ported from Apache Kafka, see `tests/java/LICENSE-kafka`.

    use kafka_protocol::messages::api_versions_response::ApiVersion;
    use tokio::io::DuplexStream;

    use super::*;

    #[tokio::test(start_paused = true)]
    async fn an_expired_socket_is_not_polled() {
        let (near, mut peer) = tokio::io::duplex(1);
        let until = Instant::now() + Duration::from_secs(1);
        let mut writer = DeadlineWriter {
            inner: Box::new(near),
            limit: Arc::new(Mutex::new(Some(until))),
        };
        writer.write_all(b"a").await.unwrap();
        let mut rest = Box::pin(writer.write_all(b"b"));
        assert!(futures::poll!(&mut rest).is_pending());
        tokio::time::sleep_until(until).await;
        assert_eq!(peer.read_u8().await.unwrap(), b'a');
        // The socket is writable again and the timeout is due in the same turn.
        assert_eq!(rest.await.unwrap_err().kind(), io::ErrorKind::TimedOut);
        let more = writer.write_vectored(&[IoSlice::new(b"c")]).await;
        assert_eq!(more.unwrap_err().kind(), io::ErrorKind::TimedOut);
        assert_eq!(
            writer.flush().await.unwrap_err().kind(),
            io::ErrorKind::TimedOut
        );
        drop(writer);
        assert_eq!(peer.read(&mut [0]).await.unwrap(), 0);
    }

    struct Split(Mutex<Option<DuplexStream>>);
    impl crate::network::Network for Split {
        fn random(&self) -> [u8; 24] {
            [0; 24]
        }

        fn now_ms(&self) -> i64 {
            0
        }

        fn connect<'a>(
            &'a self,
            _: &'a str,
            _: &'a crate::network::Socket,
        ) -> futures::future::BoxFuture<'a, std::io::Result<(ReadHalf, WriteHalf)>> {
            let (r, w) = tokio::io::split(self.0.lock().take().unwrap());
            Box::pin(async move { Ok((Box::new(r) as ReadHalf, Box::new(w) as WriteHalf)) })
        }
    }

    async fn answer(peer: &mut DuplexStream) {
        let len = peer.read_i32().await.unwrap();
        let mut frame = vec![0; len as usize];
        peer.read_exact(&mut frame).await.unwrap();
        let id = (&frame[4..]).get_i32();
        let version = (&frame[2..]).get_i16();
        let mut out = BytesMut::new();
        ResponseHeader::default()
            .with_correlation_id(id)
            .encode(&mut out, ApiVersionsResponse::header_version(version))
            .unwrap();
        let versions = ApiVersion::default()
            .with_api_key(ApiVersionsRequest::KEY)
            .with_max_version(3);
        ApiVersionsResponse::default()
            .with_api_keys(vec![versions])
            .encode(&mut out, version)
            .unwrap();
        peer.write_i32(out.len() as i32).await.unwrap();
        peer.write_all(&out).await.unwrap();
    }

    async fn split_connection() -> (Conn, DuplexStream) {
        let (stream, mut peer) = tokio::io::duplex(4096);
        let config = ClientConfig {
            network: Arc::new(Split(Mutex::new(Some(stream)))),
            patience: Some(Duration::from_secs(2)),
            ..ClientConfig::new("test:9092")
        };
        let connect = Conn::connect(&config, "test:9092");
        let (conn, ()) = tokio::join!(biased; connect, answer(&mut peer));
        (conn.unwrap(), peer)
    }

    #[tokio::test(start_paused = true)]
    async fn an_overdue_answer_cannot_beat_the_timer() {
        let (conn, mut peer) = split_connection().await;
        let until = Instant::now() + Duration::from_secs(1);
        let reply = conn
            .send_until(&ApiVersionsRequest::default(), 3, Some(until))
            .unwrap();
        answer(&mut peer).await;
        // When the connection runs again both the answer and the timeout are ready.
        tokio::time::advance(Duration::from_secs(4)).await;
        assert!(reply.recv().await.unwrap_err().is_timeout());
        assert!(conn.is_closed());
    }

    #[tokio::test(start_paused = true)]
    async fn the_last_reply_closes_both_halves() {
        let (conn, mut peer) = split_connection().await;
        let reply = conn.send(&ApiVersionsRequest::default(), 3).unwrap();
        drop(conn);
        let finish = async {
            answer(&mut peer).await;
            reply.recv().await.unwrap();
            // A generic split, as for TLS, keeps the socket open until the reader goes away too.
            assert_eq!(peer.read(&mut [0]).await.unwrap(), 0);
        };
        tokio::time::timeout(Duration::from_secs(1), finish)
            .await
            .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn an_abandoned_reply_does_not_wait_for_the_peer() {
        let (conn, mut peer) = split_connection().await;
        let reply = conn.send(&ApiVersionsRequest::default(), 3).unwrap();
        let len = peer.read_i32().await.unwrap();
        peer.read_exact(&mut vec![0; len as usize]).await.unwrap();
        drop(conn);
        drop(reply);
        let eof = tokio::time::timeout(Duration::from_secs(1), peer.read(&mut [0])).await;
        assert_eq!(eof.unwrap().unwrap(), 0);
    }

    #[test]
    fn modern_response_throttles() {
        use kafka_protocol::messages as wire;
        use kafka_protocol::protocol::Message;

        // The entire supported range carries a leading throttle for these APIs.
        macro_rules! check {
            ($request:ident) => {{
                type R = wire::$request;
                type Answer = <R as Request>::Response;
                for version in R::VERSIONS.min..=R::VERSIONS.max {
                    let mut frame = BytesMut::new();
                    ResponseHeader::default()
                        .with_correlation_id(7)
                        .encode(&mut frame, Answer::header_version(version))
                        .unwrap();
                    Answer::default()
                        .with_throttle_time_ms(100)
                        .encode(&mut frame, version)
                        .unwrap();
                    assert_eq!(
                        throttle_time(R::KEY, version, &frame.freeze()),
                        Duration::from_millis(100),
                        "{} v{version}",
                        stringify!($request)
                    );
                }
            }};
        }
        check!(OffsetForLeaderEpochRequest);
        check!(ConsumerGroupHeartbeatRequest);
        check!(ConsumerGroupDescribeRequest);
        check!(DescribeClientQuotasRequest);
        check!(AlterClientQuotasRequest);
        check!(UpdateFeaturesRequest);
        check!(DescribeClusterRequest);
        check!(DescribeProducersRequest);
        check!(DescribeTransactionsRequest);
        check!(ListTransactionsRequest);
        check!(ListConfigResourcesRequest);
        check!(ShareGroupDescribeRequest);
        check!(StreamsGroupDescribeRequest);
        check!(DescribeShareGroupOffsetsRequest);
        check!(AlterShareGroupOffsetsRequest);
        check!(DeleteShareGroupOffsetsRequest);
        check!(AddRaftVoterRequest);
        check!(RemoveRaftVoterRequest);
        check!(ShareGroupHeartbeatRequest);
        check!(StreamsGroupHeartbeatRequest);
        check!(ShareFetchRequest);
        check!(ShareAcknowledgeRequest);
        check!(GetTelemetrySubscriptionsRequest);
        check!(PushTelemetryRequest);
        check!(UpdateRaftVoterRequest);
        check!(StreamsGroupTopologyDescriptionUpdateRequest);
        check!(UnregisterControllerRequest);
    }

    fn versions(all: &[(i16, i16, i16)]) -> Versions {
        let all = all.iter().map(|(api, min, max)| {
            ApiVersion::default()
                .with_api_key(*api)
                .with_min_version(*min)
                .with_max_version(*max)
        });
        Versions::read(&ApiVersionsResponse::default().with_api_keys(all.collect()))
    }

    /// Java: NodeApiVersionsTest.testLatestUsableVersion
    #[test]
    fn the_newest_version_that_both_know() {
        let v = versions(&[(0, 8, 10)]);
        for (ours, newest) in [
            (0..=13, 10),
            (7..=8, 8),
            (8..=8, 8),
            (8..=9, 9),
            (8..=10, 10),
            (9..=9, 9),
            (9..=10, 10),
            (10..=10, 10),
            (10..=11, 10),
        ] {
            assert_eq!(v.newest(0, "Produce", ours).unwrap(), newest);
        }
    }

    /// Java: NodeApiVersionsTest.testLatestUsableVersionOutOfRangeLow
    /// Java: NodeApiVersionsTest.testLatestUsableVersionOutOfRangeHigh, NodeApiVersionsTest.testLatestUsableVersionOutOfRange
    /// Java: NodeApiVersionsTest.testUsableVersionCalculationNoKnownVersions
    #[test]
    fn no_common_version_is_an_error() {
        for (theirs, ours) in [
            (&[(0, 1, 2)][..], 3..=4),
            (&[(0, 2, 3)], 0..=1),
            (&[(0, 300, 300)], 0..=13),
            (&[], 0..=13),
        ] {
            let result = versions(theirs).newest(0, "Produce", ours);
            assert!(matches!(result, Err(Error::UnsupportedVersion(_))));
        }
    }

    /// Java: NodeApiVersionsTest.testUsableVersionLatestVersions
    /// Java: NodeApiVersionsTest.testConstructionFromApiVersionsResponse
    #[test]
    fn an_api_that_we_do_not_know_does_no_harm() {
        let v = versions(&[(0, 3, 13), (1, 4, 18), (337, 0, 1)]);
        assert_eq!(v.newest(0, "Produce", 3..=13).unwrap(), 13);
        assert_eq!(v.newest(1, "Fetch", 4..=18).unwrap(), 18);
        assert_eq!(v.apis[&337], (0, 1));
    }

    #[tokio::test(start_paused = true)]
    async fn the_writer_stops_if_close_wins_the_accounting_race() {
        let now = Instant::now();
        let shared = Shared {
            state: Mutex::new(State {
                closed: None,
                broken: false,
                queued: 1,
                sent: VecDeque::new(),
                write_until: None,
                throttled_until: Some(now + Duration::from_secs(1)),
                used: now,
                look_at: now,
            }),
            sooner: Notify::new(),
            answered: Notify::new(),
            drained: Notify::new(),
            max_idle: None,
            patience: None,
            write_limit: Arc::default(),
        };
        let (tx, rx) = mpsc::unbounded_channel();
        let (reply, result) = oneshot::channel();
        assert!(
            tx.send(Outgoing {
                id: 1,
                probe: false,
                api: ApiVersionsRequest::KEY,
                version: 0,
                head: Bytes::from_static(b"frame"),
                parts: Vec::new(),
                timeout: Duration::from_secs(1),
                until: None,
                waiter: Waiter::Answer(reply),
            })
            .is_ok()
        );
        let (near, mut far) = tokio::io::duplex(16);
        let mut writer = Box::pin(write(Box::new(near), rx, &shared));
        // The writer took the request but is waiting outside the lock before counting it as sent.
        assert!(futures::poll!(&mut writer).is_pending());
        shared.close(false);
        // Poll it after close, as if task cancellation had not taken effect on the writer yet.
        let end = tokio::time::timeout(Duration::from_secs(2), &mut writer).await;
        assert!(matches!(end, Ok(Err(Error::Closed))));
        assert!(result.await.is_err());
        assert_eq!(far.read(&mut [0]).await.unwrap(), 0);
        assert_eq!(shared.state.lock().queued, 0);
        assert!(shared.state.lock().sent.is_empty());
    }

    #[test]
    fn requests_have_names() {
        assert_eq!(name_of::<ApiVersionsRequest>(), "ApiVersions");
    }
}
