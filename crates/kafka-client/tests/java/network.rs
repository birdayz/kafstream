//! `NetworkClientTest` and `SelectorTest`: connections and metadata, with brokers that do what a test tells them.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use futures::future::BoxFuture;
use kafka_client::client::{Client, Coordinator, Lane, To};
use kafka_client::compression::KafkaCompression;
use kafka_client::consumer::{Consumer, ConsumerConfig, GroupProtocol};
use kafka_client::network::{Network, ReadHalf, Socket, Tcp, WriteHalf};
use kafka_client::producer::BatchProducer;
use kafka_client::{ClientConfig, Error, Login, Recovery, Result};
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::api_versions_response::{ApiVersion, FinalizedFeatureKey};
use kafka_protocol::messages::find_coordinator_response::Coordinator as Found;
use kafka_protocol::messages::metadata_response::{
    MetadataResponseBroker, MetadataResponsePartition, MetadataResponseTopic,
};
use kafka_protocol::messages::{
    ApiKey, ApiVersionsResponse, FindCoordinatorRequest, FindCoordinatorResponse, HeartbeatRequest,
    HeartbeatResponse, InitProducerIdResponse, MetadataRequest, MetadataResponse, ProduceRequest,
    ProduceResponse, RequestHeader, ResponseHeader, SaslAuthenticateRequest,
    SaslAuthenticateResponse, SaslHandshakeResponse,
};
use kafka_protocol::protocol::{Decodable, Encodable, Request, StrBytes};
use std::sync::Mutex;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
use tokio::time::Instant;

const MS: Duration = Duration::from_millis(1);
const SEC: Duration = Duration::from_secs(1);

/// What a broker does with a request.
enum Do {
    Answer(Bytes),
    AnswerAfter(Duration, Bytes),
    Silence,
    /// Stop reading without closing the connection.
    PauseReads(Duration),
    /// Sends these bytes and closes the connection.
    Close(Bytes),
}

/// A request that has arrived.
#[derive(Clone)]
struct Seen {
    at: Duration,
    /// Which connection, counted from 0.
    conn: usize,
    address: String,
    api: ApiKey,
    version: i16,
    id: i32,
    body: Bytes,
}

impl Seen {
    fn read<R: Request>(&self) -> R {
        R::decode(&mut self.body.clone(), self.version).unwrap()
    }

    /// In the version of the request.
    fn answer(&self, body: &impl Encodable) -> Do {
        self.answer_in(self.version, body)
    }

    fn answer_in(&self, version: i16, body: &impl Encodable) -> Do {
        Do::Answer(self.frame(version, body))
    }

    fn frame(&self, version: i16, body: &impl Encodable) -> Bytes {
        let mut out = BytesMut::new();
        out.put_i32(0);
        let header = ResponseHeader::default().with_correlation_id(self.id);
        let of = self.api.response_header_version(version);
        header.encode(&mut out, of).unwrap();
        body.encode(&mut out, version).unwrap();
        let len = out.len() as i32 - 4;
        out[..4].copy_from_slice(&len.to_be_bytes());
        out.freeze()
    }
}

type Script = Box<dyn FnMut(&Seen) -> Option<Do> + Send>;

#[derive(Default)]
struct State {
    /// Addresses of hosts. Others are their own address.
    names: BTreeMap<String, Vec<String>>,
    lookups: usize,
    refuses: BTreeSet<String>,
    hangs: BTreeSet<String>,
    /// Each attempt to connect.
    attempts: Vec<(Duration, String)>,
    seen: Vec<Seen>,
    script: Option<Script>,
    /// What metadata says.
    brokers: Vec<(i32, String)>,
    /// Topic with the leader of its only partition.
    topics: BTreeMap<String, i32>,
    open: Arc<AtomicUsize>,
}

struct Net {
    start: Instant,
    state: Arc<Mutex<State>>,
}

impl Net {
    /// One broker, with the ID 0 and the name `b0`.
    fn new() -> Arc<Self> {
        let net = Net {
            start: Instant::now(),
            state: Arc::default(),
        };
        net.with(|s| s.brokers.push((0, "b0".into())));
        Arc::new(net)
    }

    fn with<T>(&self, f: impl FnOnce(&mut State) -> T) -> T {
        f(&mut self.state.lock().unwrap())
    }

    /// Whatever it does not answer is done as a healthy broker would.
    fn script(&self, script: impl FnMut(&Seen) -> Option<Do> + Send + 'static) {
        self.with(|s| s.script = Some(Box::new(script)));
    }

    fn client(self: &Arc<Self>, change: impl FnOnce(&mut ClientConfig)) -> Client {
        let mut config = ClientConfig {
            network: self.clone(),
            ..ClientConfig::new("b0:9092")
        };
        change(&mut config);
        Client::new(config).unwrap()
    }

    /// How many requests of this kind there were.
    fn count(&self, api: ApiKey) -> usize {
        self.with(|s| s.seen.iter().filter(|r| r.api == api).count())
    }

    /// Where somebody has tried to connect to.
    fn addresses(&self) -> Vec<String> {
        self.with(|s| s.attempts.iter().map(|a| a.1.clone()).collect())
    }

    fn open(&self) -> usize {
        self.with(|s| s.open.load(Relaxed))
    }
}

impl Network for Net {
    fn now_ms(&self) -> i64 {
        self.start.elapsed().as_millis() as i64
    }

    fn connect<'a>(
        &'a self,
        addr: &'a str,
        _: &'a Socket,
    ) -> BoxFuture<'a, io::Result<(ReadHalf, WriteHalf)>> {
        Box::pin(async move {
            let at = self.start.elapsed();
            let ip = addr.trim_end_matches(":9092").to_string();
            let (n, refuses, hangs, open) = self.with(|s| {
                s.attempts.push((at, ip.clone()));
                let (refuses, hangs) = (s.refuses.contains(&ip), s.hangs.contains(&ip));
                (s.attempts.len() - 1, refuses, hangs, s.open.clone())
            });
            if hangs {
                std::future::pending::<()>().await;
            }
            if refuses {
                return Err(io::ErrorKind::ConnectionRefused.into());
            }
            let (near, far) = tokio::io::duplex(1 << 16);
            open.fetch_add(1, Relaxed);
            let (state, start) = (self.state.clone(), self.start);
            tokio::spawn(async move {
                let _ = serve(state, start, n, ip, far).await;
                open.fetch_sub(1, Relaxed);
            });
            let (r, w) = tokio::io::split(near);
            Ok((Box::new(r) as ReadHalf, Box::new(w) as WriteHalf))
        })
    }

    fn resolve<'a>(&'a self, host: &'a str) -> BoxFuture<'a, io::Result<Vec<String>>> {
        Box::pin(async move {
            self.with(|s| {
                s.lookups += 1;
                match s.names.get(host) {
                    None => Ok(vec![host.to_string()]),
                    Some(ips) if ips.is_empty() => Err(io::ErrorKind::NotFound.into()),
                    Some(ips) => Ok(ips.clone()),
                }
            })
        })
    }

    fn random(&self) -> [u8; 24] {
        [7; 24]
    }
}

async fn serve(
    state: Arc<Mutex<State>>,
    start: Instant,
    conn: usize,
    address: String,
    mut io: DuplexStream,
) -> io::Result<()> {
    loop {
        let len = io.read_i32().await? as usize;
        let mut frame = vec![0; len];
        io.read_exact(&mut frame).await?;
        let mut body = Bytes::from(frame);
        let key = i16::from_be_bytes([body[0], body[1]]);
        let version = i16::from_be_bytes([body[2], body[3]]);
        let api = ApiKey::try_from(key).unwrap();
        let header = RequestHeader::decode(&mut body, api.request_header_version(version)).unwrap();
        let seen = Seen {
            at: start.elapsed(),
            conn,
            address: address.clone(),
            api,
            version,
            id: header.correlation_id,
            body,
        };
        let answer = {
            let mut state = state.lock().unwrap();
            state.seen.push(seen.clone());
            let mut script = state.script.take();
            let answer = script.as_mut().and_then(|s| s(&seen));
            state.script = script;
            answer.unwrap_or_else(|| healthy(&state, &seen))
        };
        match answer {
            Do::Answer(bytes) => io.write_all(&bytes).await?,
            Do::AnswerAfter(delay, bytes) => {
                tokio::time::sleep(delay).await;
                io.write_all(&bytes).await?;
            }
            Do::Silence => {}
            Do::PauseReads(duration) => tokio::time::sleep(duration).await,
            Do::Close(bytes) => {
                io.write_all(&bytes).await?;
                return Ok(());
            }
        }
    }
}

fn text(s: &str) -> StrBytes {
    StrBytes::from_string(s.to_string())
}

/// All that we know, or less.
fn versions(change: impl Fn(ApiKey) -> Option<(i16, i16)>) -> ApiVersionsResponse {
    let all = (0..100).filter_map(|key| ApiKey::try_from(key).ok());
    let all = all.map(|api| {
        let known = api.valid_versions();
        let (min, max) = change(api).unwrap_or((known.min, known.max));
        ApiVersion::default()
            .with_api_key(api as i16)
            .with_min_version(min)
            .with_max_version(max)
    });
    ApiVersionsResponse::default().with_api_keys(all.collect())
}

fn healthy(state: &State, seen: &Seen) -> Do {
    match seen.api {
        ApiKey::ApiVersions => seen.answer(&versions(|_| None)),
        ApiKey::Metadata => {
            let brokers = state.brokers.iter().map(|(id, host)| {
                MetadataResponseBroker::default()
                    .with_node_id((*id).into())
                    .with_host(text(host))
                    .with_port(9092)
            });
            let asked = seen.read::<MetadataRequest>().topics.unwrap_or_default();
            let topics = asked.into_iter().map(|t| {
                let name = t.name.unwrap();
                let answer = MetadataResponseTopic::default();
                match state.topics.get(name.as_str()) {
                    None => answer.with_error_code(ResponseError::UnknownTopicOrPartition.code()),
                    Some(leader) => answer.with_partitions(vec![
                        MetadataResponsePartition::default().with_leader_id((*leader).into()),
                    ]),
                }
                .with_name(Some(name))
            });
            seen.answer(
                &MetadataResponse::default()
                    .with_controller_id(0.into())
                    .with_brokers(brokers.collect())
                    .with_topics(topics.collect()),
            )
        }
        ApiKey::Produce => seen.answer(&ProduceResponse::default()),
        ApiKey::InitProducerId => seen.answer(&InitProducerIdResponse::default()),
        ApiKey::Heartbeat => seen.answer(&HeartbeatResponse::default()),
        // Gives back what it got.
        ApiKey::SaslAuthenticate => {
            let sent = seen.read::<SaslAuthenticateRequest>().auth_bytes;
            seen.answer(&SaslAuthenticateResponse::default().with_auth_bytes(sent))
        }
        _ => Do::Silence,
    }
}

fn produce() -> ProduceRequest {
    ProduceRequest::default().with_acks(1).with_timeout_ms(1000)
}

fn throttled(time: Duration) -> ProduceResponse {
    ProduceResponse::default().with_throttle_time_ms(time.as_millis() as i32)
}

/// Until everything that can happen now has happened.
async fn settle() {
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
}

/// Java: NetworkClientTest.testSimpleRequestResponse, NetworkClientTest.testSimpleRequestResponseWithStaticNodes
/// Java: NetworkClientTest.testApiVersionsRequest
#[tokio::test(start_paused = true)]
async fn a_request_gets_its_answer() {
    let net = Net::new();
    let client = net.client(|_| {});
    client.update_metadata(&[]).await.unwrap();
    let conn = client.conn(0, Lane::Control).await.unwrap();
    let version = conn.version::<ProduceRequest>().unwrap();
    let reply = conn.start(&produce(), version, SEC).unwrap();
    assert_eq!(conn.in_flight(), 1);
    reply.recv().await.unwrap();
    assert_eq!(conn.in_flight(), 0);
    let seen = net.with(|s| s.seen.pop().unwrap());
    assert_eq!((seen.api, seen.version), (ApiKey::Produce, version));
    // All of it was on one connection, which began with a question for the versions.
    let apis = net.with(|s| s.seen.iter().map(|r| (r.api, r.conn)).collect::<Vec<_>>());
    assert_eq!(apis, [(ApiKey::ApiVersions, 0), (ApiKey::Metadata, 0)]);
}

fn heartbeat() -> HeartbeatRequest {
    HeartbeatRequest::default()
        .with_group_id(text("group").into())
        .with_generation_id(1)
        .with_member_id(text("member"))
}

/// Java: ConsumerNetworkClientTest.send, ConsumerNetworkClientTest.multiSend
#[tokio::test(start_paused = true)]
async fn queued_heartbeats_get_their_answers() {
    for count in [1, 2] {
        let net = Net::new();
        let client = net.client(|_| {});
        client.update_metadata(&[]).await.unwrap();
        let conn = client.conn(0, Lane::Group).await.unwrap();
        let replies: Vec<_> = (0..count)
            .map(|_| conn.send(&heartbeat(), 4).unwrap())
            .collect();
        assert_eq!(conn.in_flight(), count);
        assert_eq!(net.count(ApiKey::Heartbeat), 0);
        for reply in replies {
            assert_eq!(reply.recv().await.unwrap().error_code, 0);
        }
        assert_eq!(net.count(ApiKey::Heartbeat), count);
        assert_eq!(conn.in_flight(), 0);
    }
}

/// Java: ConsumerNetworkClientTest.testDisconnectWithUnsentRequests
#[tokio::test(start_paused = true)]
async fn disconnect_discards_a_queued_heartbeat() {
    let net = Net::new();
    let client = net.client(|_| {});
    client.update_metadata(&[]).await.unwrap();
    let conn = client.conn(0, Lane::Group).await.unwrap();
    let reply = conn.send(&heartbeat(), 4).unwrap();
    assert_eq!(conn.in_flight(), 1);
    assert_eq!(net.count(ApiKey::Heartbeat), 0);
    conn.close();
    assert!(matches!(reply.recv().await, Err(Error::Closed)));
    settle().await;
    assert!(conn.is_closed());
    assert_eq!(net.count(ApiKey::Heartbeat), 0);
}

#[tokio::test(start_paused = true)]
async fn closing_clears_queued_and_sent_requests() {
    let net = Net::new();
    let client = net.client(|_| {});
    client.update_metadata(&[]).await.unwrap();
    let conn = client.conn(0, Lane::Group).await.unwrap();
    net.script(|r| (r.api == ApiKey::Heartbeat).then_some(Do::Silence));
    let sent = conn.send(&heartbeat(), 4).unwrap();
    settle().await;
    assert_eq!(net.count(ApiKey::Heartbeat), 1);
    let queued = conn.send(&heartbeat(), 4).unwrap();
    assert_eq!(conn.in_flight(), 2);
    conn.close();
    assert_eq!(conn.in_flight(), 0);
    assert!(matches!(sent.recv().await, Err(Error::Closed)));
    assert!(matches!(queued.recv().await, Err(Error::Closed)));
    assert_eq!(net.count(ApiKey::Heartbeat), 1);
}

/// Java: ConsumerNetworkClientTest.testDisconnectWithInFlightRequests, ConsumerNetworkClientTest.testDisconnectWakesUpPoll
#[tokio::test(start_paused = true)]
async fn disconnect_wakes_the_task_waiting_for_a_heartbeat() {
    let net = Net::new();
    let client = net.client(|_| {});
    client.update_metadata(&[]).await.unwrap();
    let conn = client.conn(0, Lane::Group).await.unwrap();
    net.script(|r| (r.api == ApiKey::Heartbeat).then_some(Do::Silence));
    let reply = conn.send(&heartbeat(), 4).unwrap();
    let waiting = tokio::spawn(reply.recv());
    settle().await;
    assert_eq!(conn.in_flight(), 1);
    assert_eq!(net.count(ApiKey::Heartbeat), 1);
    assert!(!waiting.is_finished());
    conn.close();
    settle().await;
    assert!(waiting.is_finished());
    assert!(matches!(waiting.await.unwrap(), Err(Error::Closed)));
    assert_eq!(conn.in_flight(), 0);
}

/// Java: ConsumerNetworkClientTest.testTimeoutUnsentRequest, ConsumerNetworkClientTest.sendExpiry
#[tokio::test(start_paused = true)]
async fn a_request_can_expire_without_holding_up_the_next_one() {
    let net = Net::new();
    let client = net.client(|_| {});
    client.update_metadata(&[]).await.unwrap();
    net.script(|r| {
        (r.api == ApiKey::ApiVersions)
            .then(|| Do::AnswerAfter(50 * MS, r.frame(r.version, &versions(|_| None))))
    });
    let call = |lane, member| {
        client
            .call(To::Broker(0), move |_| {
                heartbeat().with_member_id(text(member))
            })
            .lane(lane)
            .once()
    };
    let mut first = Box::pin(call(Lane::Group, "expired").timeout(10 * MS).send());
    assert!(futures::poll!(&mut first).is_pending());
    assert_eq!(net.count(ApiKey::Heartbeat), 0);
    tokio::time::sleep(11 * MS).await;
    let mut second = Box::pin(call(Lane::Group, "sent").timeout(SEC).send());
    assert!(futures::poll!(&mut second).is_pending());
    assert!(first.await.unwrap_err().is_timeout());
    assert_eq!(net.count(ApiKey::Heartbeat), 0);
    assert_eq!(second.await.unwrap().error_code, 0);
    let sent = net.with(|s| {
        s.seen
            .iter()
            .filter(|r| r.api == ApiKey::Heartbeat)
            .map(|r| r.read::<HeartbeatRequest>().member_id.to_string())
            .collect::<Vec<_>>()
    });
    assert_eq!(sent, ["sent"]);

    let lane = client.own_lane();
    let mut third = Box::pin(call(lane, "disconnected").send());
    assert!(futures::poll!(&mut third).is_pending());
    client.close_lane(lane);
    assert!(matches!(third.await, Err(Error::Closed)));
    assert_eq!(net.count(ApiKey::Heartbeat), 1);
}

/// Java: ConsumerNetworkClientTest.testTrySend
#[tokio::test(start_paused = true)]
async fn waiting_heartbeats_can_share_one_pending_dial() {
    let net = Net::new();
    let client = net.client(|_| {});
    client.update_metadata(&[]).await.unwrap();
    net.script(|r| match r.api {
        ApiKey::ApiVersions => Some(Do::AnswerAfter(
            50 * MS,
            r.frame(r.version, &versions(|_| None)),
        )),
        ApiKey::Heartbeat => Some(Do::Silence),
        _ => None,
    });
    let send = || {
        client
            .call(To::Broker(0), |_| heartbeat())
            .lane(Lane::Group)
            .once()
            .send()
    };
    let mut first = Box::pin(send());
    let mut second = Box::pin(send());
    assert!(futures::poll!(&mut first).is_pending());
    assert!(futures::poll!(&mut second).is_pending());
    settle().await;
    assert_eq!(net.addresses().len(), 2); // One bootstrap connection and one pending dial.
    assert!(client.ready_conn(0, Lane::Group).is_none());
    assert_eq!(net.count(ApiKey::Heartbeat), 0);

    tokio::time::sleep(50 * MS).await;
    let conn = client.conn(0, Lane::Group).await.unwrap();
    assert!(futures::poll!(&mut first).is_pending());
    assert!(futures::poll!(&mut second).is_pending());
    settle().await;
    assert_eq!(conn.in_flight(), 2);
    assert_eq!(net.count(ApiKey::Heartbeat), 2);
    assert_eq!(net.addresses().len(), 2);
    conn.close();
    assert!(matches!(first.await, Err(Error::Closed)));
    assert!(matches!(second.await, Err(Error::Closed)));
}

/// Java: NetworkClientTest.testCorrelationId
#[tokio::test(start_paused = true)]
async fn each_request_has_a_number_of_its_own() {
    let net = Net::new();
    let client = net.client(|_| {});
    for _ in 0..100 {
        client.call(To::Any, |_| produce()).send().await.unwrap();
    }
    let ids: BTreeSet<_> = net.with(|s| s.seen.iter().map(|r| r.id).collect());
    assert_eq!(ids.len(), net.with(|s| s.seen.len()));
}

/// Java: KafkaAdminClientTest.testAdminConstructorFailsWithConfigExceptionOnUnresolvableBootstrapWhenTimeoutZero
#[tokio::test(start_paused = true)]
async fn admin_needs_a_resolvable_bootstrap_before_it_returns() {
    use kafka_client::admin::Admin;
    use kafka_client::settings::Settings;

    let net = Net::new();
    net.with(|s| s.names.insert("unresolvable.invalid".into(), vec![]));
    for timeout in ["", "bootstrap.resolve.timeout.ms=0"] {
        let mut settings = Settings::parse(&format!(
            "bootstrap.servers=unresolvable.invalid:9092\n{timeout}"
        ))
        .unwrap();
        let mut config = ClientConfig::from_admin_settings(&mut settings).unwrap();
        settings.finish().unwrap();
        config.network = net.clone();
        assert!(
            matches!(Admin::from_config(config).await, Err(Error::Config(message))
            if message.contains("No resolvable bootstrap urls given in bootstrap.servers"))
        );
    }
    let mut positive = Settings::parse("bootstrap.resolve.timeout.ms=1").unwrap();
    assert!(matches!(
        ClientConfig::from_admin_settings(&mut positive),
        Err(Error::Config(_))
    ));
    assert_eq!(net.with(|s| s.lookups), 2);
    assert!(net.addresses().is_empty());

    net.with(|s| s.names.insert("b0".into(), vec!["old".into()]));
    let config = ClientConfig {
        network: net.clone(),
        ..ClientConfig::new("unresolvable.invalid:9092,b0:9092")
    };
    let admin = Admin::from_config(config).await.unwrap();
    assert_eq!(net.with(|s| s.lookups), 4);
    // The failed name now works. If retained it would rescue the call.
    net.with(|s| {
        s.names.remove("unresolvable.invalid");
        s.names.insert("b0".into(), vec!["new".into()]);
        s.refuses.insert("new".into());
    });
    let error = admin.with_timeout(SEC).list_topics().await.unwrap_err();
    assert!(error.is_timeout(), "{error}");
    let attempts = net.addresses();
    assert!(!attempts.is_empty());
    assert!(attempts.iter().all(|ip| ip == "new"), "{attempts:?}");
}

/// Java: NetworkClientTest.testDnsLookupFailure, SelectorTest.testNoRouteToHost
#[tokio::test(start_paused = true)]
async fn a_host_without_an_address() {
    let net = Net::new();
    net.with(|s| s.names.insert("b0".into(), vec![]));
    let client = net.client(|_| {});
    let e = client.update_metadata(&[]).await.unwrap_err();
    assert!(matches!(&e, Error::Io(_)) && e.is_retriable(), "{e}");
    // It can get one later.
    net.with(|s| s.names.clear());
    let call = client.call(To::Any, |_| produce());
    call.send().await.unwrap();
}

/// Java: NetworkClientTest.testClose, NetworkClientTest.testCallDisconnect
/// Java: NetworkClientTest.testDisconnectWithMultipleInFlights, NetworkClientTest.testDisconnectDuringUserMetadataRequest
#[tokio::test(start_paused = true)]
async fn a_connection_that_we_close() {
    let net = Net::new();
    let client = net.client(|_| {});
    client.update_metadata(&[]).await.unwrap();
    let conn = client.conn(0, Lane::Control).await.unwrap();
    net.script(|r| (r.api == ApiKey::Metadata).then_some(Do::Silence));
    let ask = || conn.start(&MetadataRequest::default(), 9, SEC).unwrap();
    let (first, second) = (ask(), ask());
    settle().await;
    assert_eq!(conn.in_flight(), 2);
    let before = Instant::now();
    conn.close();
    assert_eq!(conn.in_flight(), 0);
    assert!(!conn.is_usable());
    assert!(matches!(first.recv().await, Err(Error::Closed)));
    assert!(matches!(second.recv().await, Err(Error::Closed)));
    assert!(matches!(conn.start(&produce(), 9, SEC), Err(Error::Closed)));
    // The next one waits for reconnect.backoff.ms.
    assert!(client.ready_conn(0, Lane::Control).is_none());
    let next = client.conn(0, Lane::Control).await.unwrap();
    assert!(next.is_usable());
    let waited = before.elapsed();
    assert!(waited >= 40 * MS && waited <= 60 * MS, "{waited:?}");
}

/// Java: NetworkClientTest.testInvalidApiVersionsRequest
#[tokio::test(start_paused = true)]
async fn a_broker_that_does_not_say_its_versions() {
    for error in [
        ResponseError::InvalidRequest,
        ResponseError::ProducerFenced,
        ResponseError::UnsupportedVersion,
    ] {
        let net = Net::new();
        net.script(move |r| {
            let answer = ApiVersionsResponse::default().with_error_code(error.code());
            (r.api == ApiKey::ApiVersions && r.conn == 0).then(|| {
                if error == ResponseError::UnsupportedVersion {
                    r.answer_in(0, &answer)
                } else {
                    r.answer(&answer)
                }
            })
        });
        let client = net.client(|_| {});
        let e = client.update_metadata(&[]).await.unwrap_err();
        assert!(matches!(e, Error::Closed), "{e}");
        settle().await;
        assert_eq!(net.open(), 0);
        assert_eq!(net.count(ApiKey::Metadata), 0);
        if error == ResponseError::UnsupportedVersion {
            assert_eq!(net.count(ApiKey::ApiVersions), 2);
            assert_eq!(net.with(|s| s.seen[1].version), 0);
        }
        client.update_metadata(&[]).await.unwrap();
        assert_eq!(net.with(|s| s.seen.last().unwrap().conn), 1);
    }
}

fn unsupported_versions(maximum: Option<i16>) -> ApiVersionsResponse {
    let known = maximum.map(|max| {
        ApiVersion::default()
            .with_api_key(ApiKey::ApiVersions as i16)
            .with_max_version(max)
    });
    ApiVersionsResponse::default()
        .with_error_code(ResponseError::UnsupportedVersion.code())
        .with_api_keys(known.into_iter().collect())
}

/// Java: NetworkClientTest.testUnsupportedApiVersionsRequestWithVersionProvidedByTheBroker
/// Java: NetworkClientTest.testUnsupportedApiVersionsRequestWithoutVersionProvidedByTheBroker
#[tokio::test(start_paused = true)]
async fn a_broker_that_does_not_know_our_way_to_ask_for_versions() {
    for (named, reply, second) in [
        (Some(2), 0, 2),
        (Some(4), 0, 4),
        (Some(5), 0, 5),
        (None, 0, 0),
        (Some(1), 4, 1),
    ] {
        let net = Net::new();
        let mut first = true;
        net.script(move |r| {
            if r.api != ApiKey::ApiVersions || !std::mem::take(&mut first) {
                return None;
            }
            Some(r.answer_in(reply, &unsupported_versions(named)))
        });
        let client = net.client(|_| {});
        client.update_metadata(&[]).await.unwrap();
        let asked = net.with(|s| {
            s.seen
                .iter()
                .map(|r| (r.api, r.version))
                .collect::<Vec<_>>()
        });
        assert_eq!(asked[0], (ApiKey::ApiVersions, 4));
        if second == 5 {
            let probe =
                net.with(|s| s.seen[1].read::<kafka_protocol::messages::ApiVersionsRequest>());
            assert_eq!(probe.cluster_id, None);
            assert_eq!(probe.node_id, -1);
            assert_eq!(probe.client_software_name.as_str(), "kafstream");
            assert_eq!(
                probe.client_software_version.as_str(),
                env!("CARGO_PKG_VERSION")
            );
        }
        assert_eq!(asked[1], (ApiKey::ApiVersions, second));
        assert_eq!(asked[2].0, ApiKey::Metadata);
        assert_eq!(net.addresses().len(), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn explicit_api_versions_accepts_a_v0_reply() {
    use kafka_client::admin::Admin;
    use kafka_protocol::messages::ApiVersionsRequest;

    let net = Net::new();
    let client = net.client(|_| {});
    client.update_metadata(&[]).await.unwrap();
    let conn = client.conn(0, Lane::Control).await.unwrap();
    let before = net.count(ApiKey::ApiVersions);
    net.script(|r| {
        (r.api == ApiKey::ApiVersions).then(|| r.answer_in(0, &unsupported_versions(Some(4))))
    });
    for version in 1..=5 {
        let answer = conn
            .start(&ApiVersionsRequest::default(), version, SEC)
            .unwrap()
            .recv()
            .await
            .unwrap();
        assert_eq!(answer.error_code, ResponseError::UnsupportedVersion.code());
        assert_eq!(answer.api_keys[0].max_version, 4);
    }
    let error = Admin::new(client).describe_features().await.unwrap_err();
    assert_eq!(error.code(), Some(ResponseError::UnsupportedVersion));
    assert_eq!(net.count(ApiKey::ApiVersions), before + 6);
}

#[tokio::test(start_paused = true)]
async fn api_versions_throttles_on_receipt() {
    use kafka_protocol::messages::ApiVersionsRequest;

    let net = Net::new();
    let client = net.client(|_| {});
    client.update_metadata(&[]).await.unwrap();
    let conn = client.conn(0, Lane::Control).await.unwrap();
    for version in 1..=5 {
        net.script(|r| {
            (r.api == ApiKey::ApiVersions)
                .then(|| r.answer(&versions(|_| None).with_throttle_time_ms(100)))
        });
        let reply = conn
            .start(&ApiVersionsRequest::default(), version, SEC)
            .unwrap();
        drop(reply);
        settle().await;
        net.script(|_| None);
        let begin = Instant::now();
        conn.start(&ApiVersionsRequest::default(), version, SEC)
            .unwrap()
            .recv()
            .await
            .unwrap();
        assert_eq!(
            begin.elapsed(),
            if version >= 2 {
                100 * MS
            } else {
                Duration::ZERO
            },
            "v{version}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_probe_retry_preserves_the_throttle() {
    for (first, second) in [(100, 25), (25, 100)] {
        let net = Net::new();
        let mut initial = true;
        net.script(move |r| {
            if r.api != ApiKey::ApiVersions {
                return None;
            }
            let answer = if std::mem::take(&mut initial) {
                unsupported_versions(Some(2)).with_throttle_time_ms(first)
            } else {
                versions(|_| None).with_throttle_time_ms(second)
            };
            Some(r.answer(&answer))
        });
        let client = net.client(|_| {});
        client.update_metadata(&[]).await.unwrap();
        net.with(|s| {
            let initial = &s.seen[0];
            let retry = &s.seen[1];
            assert_eq!((retry.api, retry.version), (ApiKey::ApiVersions, 2));
            assert_eq!(retry.at, initial.at);
            assert_eq!(s.seen[2].api, ApiKey::Metadata);
            assert_eq!(s.seen[2].at - initial.at, 100 * MS);
        });
    }
}

#[tokio::test(start_paused = true)]
async fn an_impossible_version_sends_no_retry() {
    for (maximum, disconnect) in [(6, false), (-1, false), (6, true), (-1, true)] {
        let net = Net::new();
        net.script(move |r| {
            if r.conn != 0 {
                return None;
            }
            if r.id != 0 {
                return Some(Do::Close(Bytes::new()));
            }
            let frame = r.frame(0, &unsupported_versions(Some(maximum)));
            Some(if disconnect {
                Do::Close(frame)
            } else {
                Do::Answer(frame)
            })
        });
        if disconnect {
            let client = net.client(|_| {});
            let result = client.update_metadata(&[]).await;
            assert!(matches!(result, Err(Error::Closed)));
            assert_eq!(net.count(ApiKey::ApiVersions), 1);
            assert_eq!(net.count(ApiKey::Metadata), 0);
            client.update_metadata(&[]).await.unwrap();
            assert_eq!(net.with(|s| s.seen.last().unwrap().conn), 1);
        } else {
            let config = ClientConfig {
                network: net.clone(),
                ..ClientConfig::new("b0:9092")
            };
            let result = kafka_client::conn::Conn::connect(&config, "b0:9092").await;
            assert!(matches!(result, Err(Error::Timeout("a connection"))));
            assert_eq!(net.count(ApiKey::ApiVersions), 1);
        }
    }
}

/// Java: RequestResponseTest.testApiVersionResponseParsing, RequestResponseTest.testApiVersionResponseParsingFallback
/// Java: RequestResponseTest.testApiVersionResponseParsingFallbackException
#[tokio::test(start_paused = true)]
async fn a_version_reply_can_be_in_the_requested_version_or_zero_but_not_empty() {
    for version in 0..=5 {
        for reply in [Some(version), Some(0), None] {
            let net = Net::new();
            net.script(move |r| {
                if r.version != version {
                    return Some(r.answer_in(0, &unsupported_versions(Some(version))));
                }
                match reply {
                    Some(v) => Some(r.answer_in(v, &versions(|_| None))),
                    None => {
                        let mut frame = BytesMut::new();
                        frame.put_i32(4);
                        frame.put_i32(r.id);
                        Some(Do::Answer(frame.freeze()))
                    }
                }
            });
            let config = ClientConfig {
                network: net.clone(),
                ..ClientConfig::new("b0:9092")
            };
            let result = kafka_client::conn::Conn::connect(&config, "b0:9092").await;
            if reply.is_some() {
                assert!(result.unwrap().is_usable());
            } else {
                assert!(matches!(result, Err(Error::Protocol(_))));
            }
            assert_eq!(net.with(|s| s.seen.last().unwrap().version), version);
        }
    }
}

/// Java: NetworkClientTest.testUnsupportedVersionDuringInternalMetadataRequest
#[tokio::test(start_paused = true)]
async fn a_broker_that_is_too_old_for_metadata() {
    let net = Net::new();
    // Before version 4, a request creates the topics in it, and nobody has allowed that.
    net.script(|r| {
        let old = versions(|api| (api == ApiKey::Metadata).then_some((0, 3)));
        (r.api == ApiKey::ApiVersions).then(|| r.answer(&old))
    });
    let client = net.client(|_| {});
    let e = client.update_metadata(&["topic_1"]).await.unwrap_err();
    assert!(matches!(e, Error::UnsupportedVersion(_)), "{e}");
    assert_eq!(net.count(ApiKey::Metadata), 0);
}

/// Java: ApiVersionsTest.testFinalizedFeaturesUpdate, NodeApiVersionsTest.testFeatures
#[tokio::test(start_paused = true)]
async fn the_newest_features_of_the_cluster_count() {
    let net = Net::new();
    net.with(|s| s.brokers = (0..3).map(|n| (n, format!("b{n}"))).collect());
    net.script(|r| {
        // Broker, epoch and level.
        let (epoch, level) = match &r.address[..] {
            "b0" => (1, 2),
            "b1" => (0, 1),
            _ => (2, 3),
        };
        let feature = FinalizedFeatureKey::default()
            .with_name(text("transaction.version"))
            .with_max_version_level(level)
            .with_min_version_level(level);
        let answer = versions(|_| None)
            .with_finalized_features_epoch(epoch)
            .with_finalized_features(vec![feature]);
        (r.api == ApiKey::ApiVersions).then(|| r.answer(&answer))
    });
    let client = net.client(|_| {});
    assert_eq!(client.feature("transaction.version"), None);
    client.update_metadata(&[]).await.unwrap();
    for (broker, level) in [(0, 2), (1, 2), (2, 3), (0, 3)] {
        client.conn(broker, Lane::Group).await.unwrap();
        assert_eq!(client.feature("transaction.version"), Some(level));
    }
    assert_eq!(client.feature("group.version"), None);
}

/// Java: NetworkClientTest.testDefaultRequestTimeout, NetworkClientTest.testRequestTimeout
/// Java: InFlightRequestsTest.testTimedOutNodes
#[tokio::test(start_paused = true)]
async fn requests_time_out() {
    let net = Net::new();
    let client = net.client(|c| c.request_timeout = SEC);
    client.update_metadata(&[]).await.unwrap();
    let conn = client.conn(0, Lane::Control).await.unwrap();
    for timeout in [SEC, 6 * SEC] {
        let conn = client.conn(0, Lane::Control).await.unwrap();
        let version = client.metadata().version;
        conn.start(&produce(), 9, timeout)
            .unwrap()
            .recv()
            .await
            .unwrap();
        settle().await;
        assert_eq!(
            client.metadata().version,
            version,
            "no reason for new metadata"
        );
        net.script(|r| (r.api == ApiKey::Produce).then_some(Do::Silence));
        let before = Instant::now();
        let slow = conn.start(&produce(), 9, timeout).unwrap();
        let behind = conn.start(&produce(), 9, 60 * SEC).unwrap();
        let e = slow.recv().await.map(drop).unwrap_err();
        assert!(matches!(e, Error::Timeout(_)) && e.is_disconnect(), "{e}");
        assert_eq!(before.elapsed(), timeout);
        // Those behind it have waited in vain as well.
        assert!(matches!(behind.recv().await, Err(Error::Timeout(_))));
        assert!(conn.is_closed());
        net.script(|_| None);
        client.conn(0, Lane::Control).await.unwrap();
        tokio::time::sleep(SEC).await;
        assert!(
            client.metadata().version > version,
            "the broker may be gone"
        );
    }
    assert!(conn.is_closed());
}

/// A long request does not make a short one behind it wait, and the other way around.
#[tokio::test(start_paused = true)]
async fn the_shortest_timeout_counts() {
    let net = Net::new();
    net.script(|r| (r.api == ApiKey::Produce).then_some(Do::Silence));
    let client = net.client(|_| {});
    client.update_metadata(&[]).await.unwrap();
    let conn = client.conn(0, Lane::Control).await.unwrap();
    let long = conn.start(&produce(), 9, 60 * SEC).unwrap();
    settle().await;
    let before = Instant::now();
    let short = conn.start(&produce(), 9, 2 * SEC).unwrap();
    assert!(short.recv().await.is_err());
    assert_eq!(before.elapsed(), 2 * SEC);
    assert!(long.recv().await.is_err());
    assert_eq!(before.elapsed(), 2 * SEC);
}

/// Java: NetworkClientTest.testConnectionSetupTimeout, ClusterConnectionStatesTest.testTimedOutConnections
#[tokio::test(start_paused = true)]
async fn a_connection_that_does_not_come() {
    let net = Net::new();
    net.with(|s| s.brokers.push((1, "b1".into())));
    let client = net.client(|c| c.socket_connection_setup_timeout = 5 * SEC);
    client.update_metadata(&[]).await.unwrap();
    net.with(|s| s.hangs = ["b0".into(), "b1".into()].into());
    let before = Instant::now();
    let open = |broker| {
        let client = &client;
        async move {
            let e = client
                .conn(broker, Lane::Group)
                .await
                .map(drop)
                .unwrap_err();
            assert!(e.is_timeout(), "{e}");
            before.elapsed()
        }
    };
    let later = async {
        tokio::time::sleep(2 * SEC).await;
        open(1).await - 2 * SEC
    };
    let (first, second) = tokio::join!(open(0), later);
    for took in [first, second] {
        assert!(took >= 4 * SEC && took <= 6 * SEC, "{took:?}");
    }
    // The next attempt gets more time.
    let took = open(0).await - first;
    assert!(took >= 8 * SEC && took <= 12 * SEC + 100 * MS, "{took:?}");
}

/// Java: NetworkClientTest.testConnectionDoesNotRemainStuckInCheckingApiVersionsStateIfChannelNeverBecomesReady
#[tokio::test(start_paused = true)]
async fn a_broker_that_accepts_and_says_nothing() {
    let net = Net::new();
    net.script(|_| Some(Do::Silence));
    let client = net.client(|_| {});
    let before = Instant::now();
    let e = client.update_metadata(&[]).await.unwrap_err();
    assert!(e.is_timeout(), "{e}");
    assert!(before.elapsed() <= 12 * SEC);
    settle().await;
    assert_eq!(net.open(), 0);
}

/// Java: NetworkClientTest.testConnectionThrottling, ClusterConnectionStatesTest.testThrottled
#[tokio::test(start_paused = true)]
async fn a_throttled_connection_holds_requests_back() {
    let net = Net::new();
    let client = net.client(|_| {});
    client.update_metadata(&[]).await.unwrap();
    let conn = client.conn(0, Lane::Control).await.unwrap();
    // Brokers of Kafka before 2.0 have waited themselves already.
    for (version, waits) in [(5, false), (6, true), (9, true)] {
        net.script(|r| (r.api == ApiKey::Produce).then(|| r.answer(&throttled(100 * MS))));
        conn.start(&produce(), version, SEC)
            .unwrap()
            .recv()
            .await
            .unwrap();
        net.script(|_| None);
        let begin = Instant::now();
        assert_eq!(conn.throttled_until().is_some(), waits);
        assert_eq!(client.ready_conn(0, Lane::Control).is_none(), waits);
        let next = conn.start(&produce(), version, SEC).unwrap();
        next.recv().await.unwrap();
        assert_eq!(
            begin.elapsed(),
            if waits { 100 * MS } else { Duration::ZERO }
        );
        assert!(client.ready_conn(0, Lane::Control).is_some());
    }
}

#[tokio::test(start_paused = true)]
async fn produce_throttles_before_the_caller_reads() {
    use kafka_protocol::messages::produce_response::{
        PartitionProduceResponse, TopicProduceResponse,
    };

    let net = Net::new();
    let client = net.client(|_| {});
    client.update_metadata(&[]).await.unwrap();
    let conn = client.conn(0, Lane::Control).await.unwrap();
    for version in 3..=13 {
        net.script(move |r| {
            let part = PartitionProduceResponse::default().with_base_offset(37);
            let topic = TopicProduceResponse::default().with_partition_responses(vec![part]);
            let mut answer = throttled(100 * MS).with_responses(vec![topic]);
            if version >= 9 {
                answer
                    .unknown_tagged_fields
                    .insert(42, Bytes::from_static(b"extra"));
            }
            (r.api == ApiKey::Produce).then(|| r.answer(&answer))
        });
        let first = conn.start(&produce(), version, SEC).unwrap();
        settle().await;
        net.script(|_| None);
        let begin = Instant::now();
        assert_eq!(conn.throttled_until().is_some(), version >= 6, "v{version}");
        let first = if version == 6 {
            drop(first);
            None
        } else {
            Some(first)
        };
        conn.start(&produce(), version, SEC)
            .unwrap()
            .recv()
            .await
            .unwrap();
        if let Some(first) = first {
            let answer = first.recv().await.unwrap();
            assert_eq!(answer.responses[0].partition_responses[0].base_offset, 37);
            assert_eq!(conn.throttled_until(), None);
        }
        assert_eq!(
            begin.elapsed(),
            if version >= 6 {
                100 * MS
            } else {
                Duration::ZERO
            }
        );
    }
}

/// The same for an answer that says so at its beginning, also if nobody reads it.
#[tokio::test(start_paused = true)]
async fn a_throttle_counts_without_a_reader() {
    let net = Net::new();
    let client = net.client(|_| {});
    client.update_metadata(&[]).await.unwrap();
    let conn = client.conn(0, Lane::Control).await.unwrap();
    for (version, waits) in [(1, false), (2, true), (4, true)] {
        net.script(move |r| {
            let answer = HeartbeatResponse::default().with_throttle_time_ms(100);
            (r.api == ApiKey::Heartbeat).then(|| r.answer(&answer))
        });
        drop(conn.start(&HeartbeatRequest::default(), version, SEC));
        settle().await;
        net.script(|_| None);
        assert_eq!(conn.throttled_until().is_some(), waits, "{version}");
        tokio::time::sleep(100 * MS).await;
        assert_eq!(conn.throttled_until(), None);
    }
}

/// Java: EndTxnRequestTest.testConstructor
#[tokio::test(start_paused = true)]
async fn end_txn_commit_error() {
    use kafka_protocol::messages::{EndTxnRequest, ProducerId};

    let net = Net::new();
    let client = net.client(|_| {});
    client.update_metadata(&[]).await.unwrap();
    let conn = client.conn(0, Lane::Control).await.unwrap();
    let commit = EndTxnRequest::default()
        .with_transactional_id(text("txn_id").into())
        .with_producer_id(ProducerId(1))
        .with_producer_epoch(0)
        .with_committed(true);
    for version in 0..=5 {
        net.script(move |r| {
            if r.api != ApiKey::EndTxn {
                return None;
            }
            // Kafka 4.4.0: build(version).serialize() and getErrorResponse(10, NOT_COORDINATOR).
            assert_eq!(r.version, version);
            let expected = if version < 3 {
                b"\x00\x06txn_id\0\0\0\0\0\0\0\x01\0\0\x01"
            } else {
                b"\x07txn_id\0\0\0\0\0\0\0\x01\0\0\x01\0"
            };
            assert_eq!(&r.body[..], expected);
            assert!(r.read::<EndTxnRequest>().committed);
            let mut wire = BytesMut::new();
            wire.put_i32(0);
            wire.put_i32(r.id);
            if version >= 3 {
                wire.put_u8(0); // response header tags
            }
            wire.put_i32(10);
            wire.put_i16(16);
            if version == 5 {
                wire.put_i64(-1);
                wire.put_i16(-1);
            }
            if version >= 3 {
                wire.put_u8(0);
            }
            let len = wire.len() as i32 - 4;
            wire[..4].copy_from_slice(&len.to_be_bytes());
            Some(Do::Answer(wire.freeze()))
        });
        let reply = conn
            .start(&commit, version, SEC)
            .unwrap()
            .recv()
            .await
            .unwrap();
        assert_eq!(reply.error_code, ResponseError::NotCoordinator.code());
        assert_eq!(reply.throttle_time_ms, 10);
        if version == 5 {
            assert_eq!((reply.producer_id.0, reply.producer_epoch), (-1, -1));
        }
        assert_eq!(
            conn.throttled_until(),
            (version >= 1).then(|| Instant::now() + 10 * MS)
        );
    }
}

/// OffsetDelete v0 puts its top-level error before the throttle duration.
#[tokio::test(start_paused = true)]
async fn offset_delete_throttle_follows_the_error_code() {
    use kafka_protocol::messages::{OffsetDeleteRequest, OffsetDeleteResponse};

    let net = Net::new();
    let client = net.client(|_| {});
    client.update_metadata(&[]).await.unwrap();
    let conn = client.conn(0, Lane::Control).await.unwrap();
    for code in [0, ResponseError::NotCoordinator.code()] {
        for ms in [0, 100, -1] {
            net.script(move |r| {
                let answer = OffsetDeleteResponse::default()
                    .with_error_code(code)
                    .with_throttle_time_ms(ms);
                (r.api == ApiKey::OffsetDelete).then(|| r.answer(&answer))
            });
            let reply = conn.start(&OffsetDeleteRequest::default(), 0, SEC).unwrap();
            if code == 0 {
                assert_eq!(reply.recv().await.unwrap().throttle_time_ms, ms);
            } else {
                drop(reply);
                settle().await;
            }
            net.script(|_| None);
            assert_eq!(conn.throttled_until().is_some(), ms > 0, "{code} {ms}");
            let begin = Instant::now();
            conn.start(&produce(), 9, SEC)
                .unwrap()
                .recv()
                .await
                .unwrap();
            assert_eq!(begin.elapsed(), ms.max(0) as u32 * MS);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn delegation_token_throttles_follow_the_result() {
    use kafka_protocol::messages as wire;
    use kafka_protocol::protocol::Message;

    let net = Net::new();
    let client = net.client(|_| {});
    client.update_metadata(&[]).await.unwrap();
    let conn = client.conn(0, Lane::Control).await.unwrap();
    macro_rules! check {
        ($request:ident) => {{
            type R = wire::$request;
            type Answer = <R as Request>::Response;
            for version in R::VERSIONS.min..=R::VERSIONS.max {
                net.script(move |r| {
                    let mut answer = Answer::default()
                        .with_error_code(31)
                        .with_throttle_time_ms(100);
                    if version >= 2 {
                        answer
                            .unknown_tagged_fields
                            .insert(42, Bytes::from_static(b"extra"));
                    }
                    (r.api as i16 == R::KEY).then(|| r.answer(&answer))
                });
                let reply = conn.start(&R::default(), version, SEC).unwrap();
                if version == 1 {
                    drop(reply);
                    settle().await;
                } else {
                    let answer = reply.recv().await.unwrap();
                    assert_eq!(answer.error_code, 31);
                    assert_eq!(answer.throttle_time_ms, 100);
                }
                net.script(|_| None);
                let begin = Instant::now();
                conn.start(&produce(), 9, SEC)
                    .unwrap()
                    .recv()
                    .await
                    .unwrap();
                assert_eq!(
                    begin.elapsed(),
                    100 * MS,
                    "{} v{version}",
                    stringify!($request)
                );
            }
        }};
    }
    check!(CreateDelegationTokenRequest);
    check!(DescribeDelegationTokenRequest);
    check!(RenewDelegationTokenRequest);
    check!(ExpireDelegationTokenRequest);
}

/// Java: NetworkClientTest.testConnectionTimeoutAfterThrottling
#[tokio::test(start_paused = true)]
async fn throttling_does_not_count_for_timeouts() {
    let net = Net::new();
    let client = net.client(|_| {});
    client.update_metadata(&[]).await.unwrap();
    let conn = client.conn(0, Lane::Control).await.unwrap();
    let mut n = 0;
    net.script(move |r| {
        if r.api != ApiKey::Produce {
            return None;
        }
        n += 1;
        Some(if n == 1 {
            r.answer(&throttled(5 * SEC))
        } else {
            Do::Silence
        })
    });
    let begin = Instant::now();
    let first = conn.start(&produce(), 9, SEC).unwrap();
    let sent = conn.start(&produce(), 9, SEC).unwrap();
    first.recv().await.unwrap();
    let held_back = conn.start(&produce(), 9, 10 * SEC).unwrap();
    // This one was with the broker already, and that takes its time.
    assert!(sent.recv().await.is_err());
    assert_eq!(begin.elapsed(), 6 * SEC);
    assert!(held_back.recv().await.is_err());
    assert_eq!(net.count(ApiKey::Produce), 3);
}

/// Java: NetworkClientTest.testServerDisconnectAfterInternalApiVersionRequest
#[tokio::test(start_paused = true)]
async fn a_broker_that_hangs_up_at_once() {
    let net = Net::new();
    net.script(|r| (r.api == ApiKey::ApiVersions).then(|| Do::Close(Bytes::new())));
    let client = net.client(|_| {});
    let call = client.call(To::Any, |_| produce()).timeout(5 * SEC);
    let e = call.send().await.unwrap_err();
    assert!(matches!(e, Error::GaveUp(_)), "{e}");
    let times: Vec<_> = net.with(|s| s.attempts.iter().map(|a| a.0).collect());
    // At least the time that a connection waits.
    let expected = [40, 80, 160, 320, 640, 800, 800];
    for (pair, least) in times.windows(2).zip(expected) {
        let wait = pair[1] - pair[0];
        assert!(wait >= least * MS, "{wait:?} is less than {least}");
        assert!(wait <= 2 * SEC, "{wait:?}");
    }
    assert!(times.len() > 5);
    // As soon as the broker works, the client does.
    net.script(|_| None);
    client.call(To::Any, |_| produce()).send().await.unwrap();
}

/// Java: NetworkClientTest.testReconnectAfterAddressChange
#[tokio::test(start_paused = true)]
async fn a_host_that_moves() {
    let net = Net::new();
    let ips = |all: &[&str]| all.iter().map(|a| a.to_string()).collect::<Vec<_>>();
    net.with(|s| s.names.insert("b0".into(), ips(&["old1", "old2"])));
    let client = net.client(|_| {});
    client.update_metadata(&[]).await.unwrap();
    net.with(|s| s.names.insert("b0".into(), ips(&["new1", "new2"])));
    client.conn(0, Lane::Control).await.unwrap().close();
    client.conn(0, Lane::Control).await.unwrap();
    assert_eq!(net.addresses(), ["old1", "new1"]);
    assert_eq!(net.with(|s| s.lookups), 2);
}

/// Java: NetworkClientTest.testFailedConnectionToFirstAddress
#[tokio::test(start_paused = true)]
async fn the_second_address_is_tried_without_another_lookup() {
    let net = Net::new();
    let ips = |all: &[&str]| all.iter().map(|a| a.to_string()).collect::<Vec<_>>();
    net.with(|s| {
        s.names.insert("b0".into(), ips(&["old1", "old2"]));
        s.refuses.insert("old1".into());
    });
    let client = net.client(|_| {});
    client.call(To::Any, |_| produce()).send().await.unwrap();
    assert_eq!(net.addresses(), ["old1", "old2"]);
    assert_eq!(net.with(|s| s.lookups), 1);
}

/// Java: NetworkClientTest.testFailedConnectionToFirstAddressAfterReconnect
#[tokio::test(start_paused = true)]
async fn the_second_address_of_a_host_that_moves() {
    let net = Net::new();
    let ips = |all: &[&str]| all.iter().map(|a| a.to_string()).collect::<Vec<_>>();
    net.with(|s| s.names.insert("b0".into(), ips(&["old1", "old2"])));
    let client = net.client(|_| {});
    client.update_metadata(&[]).await.unwrap();
    net.with(|s| {
        s.names.insert("b0".into(), ips(&["new1", "new2"]));
        s.refuses.insert("new1".into());
    });
    client.conn(0, Lane::Control).await.unwrap().close();
    client.call(To::Any, |_| produce()).send().await.unwrap();
    assert_eq!(net.addresses(), ["old1", "new1", "new2"]);
    assert_eq!(net.with(|s| s.lookups), 2);
}

/// Java: NetworkClientTest.testCloseConnectingNode
#[tokio::test(start_paused = true)]
async fn a_lane_that_is_closed_while_it_connects() {
    let net = Net::new();
    net.with(|s| s.brokers.push((1, "b1".into())));
    let client = net.client(|_| {});
    client.update_metadata(&[]).await.unwrap();
    net.with(|s| s.hangs.insert("b0".into()));
    let lane = client.own_lane();
    assert!(client.ready_conn(0, lane).is_none());
    settle().await;
    client.close_lane(lane);
    assert!(client.ready_conn(1, lane).is_none());
    client.conn(1, lane).await.unwrap();
    net.with(|s| s.hangs.clear());
    client.conn(0, lane).await.unwrap();
    assert!(client.ready_conn(0, lane).is_some());
    let open = net.open();
    client.close_lane(lane);
    settle().await;
    assert_eq!(net.open(), open - 2);
}

/// Java: NetworkClientTest.testInflightRequestsDuringRebootstrap, NetworkClientTest.testRebootstrap
/// Java: AdminMetadataManagerTest.testNeedsRebootstrap
#[tokio::test(start_paused = true)]
async fn it_begins_again_without_metadata_for_too_long() {
    let net = Net::new();
    net.with(|s| {
        s.brokers = vec![(1, "b1".into())];
        s.topics.insert("t".into(), 1);
    });
    let client = net.client(|c| {
        c.metadata_recovery_rebootstrap_trigger = 10 * SEC;
        c.metadata_max_age = 60 * SEC;
    });
    client.update_metadata(&["t"]).await.unwrap();
    assert_eq!(client.metadata().leader("t", 0).unwrap().id, 1);
    // Only the one of bootstrap.servers knows who is there now.
    net.with(|s| s.brokers = vec![(2, "b2".into())]);
    net.script(|r| (r.address == "b1" && r.api != ApiKey::ApiVersions).then_some(Do::Silence));
    let conn = client.conn(1, Lane::Group).await.unwrap();
    let waiting = conn.start(&produce(), 9, 3600 * SEC).unwrap();
    let before = net.start.elapsed();
    client.request_metadata(&[]);
    // A request for metadata has no answer, so the connection that it is on ends when that is over.
    assert!(matches!(waiting.recv().await, Err(Error::Closed)));
    let took = net.start.elapsed() - before;
    assert!(took >= 10 * SEC && took <= 11 * SEC, "{took:?}");
    let mut metadata = client.watch_metadata();
    let there = metadata.wait_for(|m| m.brokers.contains_key(&2));
    tokio::time::timeout(10 * SEC, there)
        .await
        .unwrap()
        .unwrap();
}

/// Java: NetworkClientTest.testRebootstrap
#[tokio::test(start_paused = true)]
async fn a_broker_can_ask_to_begin_again() {
    let net = Net::new();
    net.with(|s| s.brokers = vec![(1, "b1".into())]);
    let client = net.client(|_| {});
    client.update_metadata(&[]).await.unwrap();
    net.script(|r| {
        let code = ResponseError::RebootstrapRequired.code();
        let answer = MetadataResponse::default().with_error_code(code);
        (r.address == "b1" && r.api == ApiKey::Metadata).then(|| r.answer(&answer))
    });
    net.with(|s| s.brokers = vec![(2, "b2".into())]);
    let mut metadata = client.watch_metadata();
    client.request_metadata(&[]);
    let there = metadata.wait_for(|m| m.brokers.contains_key(&2));
    tokio::time::timeout(10 * SEC, there)
        .await
        .unwrap()
        .unwrap();
    // The first connection is still there.
    assert_eq!(net.addresses(), ["b0", "b1"]);
}

/// KIP-899
#[tokio::test(start_paused = true)]
async fn it_begins_again_when_no_broker_can_be_reached() {
    for strategy in [Recovery::Rebootstrap, Recovery::None] {
        let net = Net::new();
        net.with(|s| s.brokers = vec![(1, "b1".into())]);
        let client = net.client(|c| c.metadata_recovery_strategy = strategy);
        client.update_metadata(&[]).await.unwrap();
        client
            .call(To::Broker(1), |_| produce())
            .send()
            .await
            .unwrap();
        // The whole cluster is replaced.
        net.with(|s| {
            s.refuses.insert("b1".into());
            s.brokers = vec![(2, "b2".into())];
        });
        if let Some(conn) = client.ready_conn(1, Lane::Control) {
            conn.close();
        }
        let call = client.call(To::Any, |_| produce()).timeout(20 * SEC);
        let result = call.send().await;
        assert_eq!(result.is_ok(), strategy == Recovery::Rebootstrap);
    }
}

/// Java: NetworkClientTest.testAuthenticationFailureWithInFlightMetadataRequest
#[tokio::test(start_paused = true)]
async fn a_failure_of_one_broker_does_not_lose_the_answer_of_another() {
    let net = Net::new();
    net.with(|s| s.brokers.push((1, "b1".into())));
    let client = net.client(|_| {});
    client.update_metadata(&[]).await.unwrap();
    let version = client.metadata().version;
    let update = client.update_metadata(&[]);
    let mut update = std::pin::pin!(update);
    assert!(futures::poll!(&mut update).is_pending());
    net.with(|s| s.refuses.insert("b1".into()));
    assert!(client.conn(1, Lane::Control).await.is_err());
    update.await.unwrap();
    assert!(client.metadata().version > version);
}

/// Java: SelectorTest.testServerDisconnect
#[tokio::test(start_paused = true)]
async fn a_connection_that_the_broker_closes() {
    let net = Net::new();
    let client = net.client(|_| {});
    client.update_metadata(&[]).await.unwrap();
    assert_eq!(echo(&client, b"hello").await.unwrap(), "hello");
    net.script(|r| (r.api == ApiKey::Produce).then(|| Do::Close(Bytes::new())));
    let conn = client.conn(0, Lane::Control).await.unwrap();
    let e = conn.start(&produce(), 9, SEC).unwrap().recv().await;
    assert!(matches!(e, Err(Error::Closed)));
    assert!(conn.is_closed());
    assert_eq!(echo(&client, b"hello").await.unwrap(), "hello");
    assert_eq!(net.addresses().len(), 2);
}

async fn echo(client: &Client, message: &[u8]) -> Result<Bytes> {
    let conn = client.conn(0, Lane::Control).await?;
    let message = Bytes::copy_from_slice(message);
    let req = SaslAuthenticateRequest::default().with_auth_bytes(message);
    Ok(conn.start(&req, 2, 60 * SEC)?.recv().await?.auth_bytes)
}

/// Java: SelectorTest.testSendLargeRequest, SelectorTest.testLargeMessageSequence, SelectorTest.testEmptyRequest
#[tokio::test(start_paused = true)]
async fn messages_of_all_sizes() {
    let net = Net::new();
    let client = net.client(|_| {});
    client.update_metadata(&[]).await.unwrap();
    for n in [0, 1, 40 << 10, 32 << 10, 3 << 20] {
        let message: Vec<u8> = (0..n).map(|i| (i * 7 % 251) as u8).collect();
        assert_eq!(echo(&client, &message).await.unwrap(), message);
    }
    // Many at once, with sizes that end anywhere in a buffer.
    let conn = client.conn(0, Lane::Control).await.unwrap();
    let mut waiting = Vec::new();
    for i in 0..50 {
        let message = Bytes::from(vec![i as u8; (512 << 10) + i * 977]);
        let req = SaslAuthenticateRequest::default().with_auth_bytes(message.clone());
        waiting.push((message, conn.start(&req, 2, 60 * SEC).unwrap()));
    }
    for (message, reply) in waiting {
        assert_eq!(reply.recv().await.unwrap().auth_bytes, message);
    }
}

/// Java: SelectorTest.testNormalOperation
#[tokio::test(start_paused = true)]
async fn many_requests_on_some_connections() {
    let net = Net::new();
    let client = net.client(|_| {});
    client.update_metadata(&[]).await.unwrap();
    let work = (0..5).map(|n| {
        let client = &client;
        async move {
            let conn = client.conn(0, client.own_lane()).await.unwrap();
            let mut waiting = Vec::new();
            for i in 0..500 {
                let message = Bytes::from(format!("{n}-{i}"));
                let req = SaslAuthenticateRequest::default().with_auth_bytes(message.clone());
                waiting.push((message, conn.start(&req, 2, SEC).unwrap()));
            }
            for (message, reply) in waiting {
                assert_eq!(reply.recv().await.unwrap().auth_bytes, message);
            }
        }
    });
    futures::future::join_all(work).await;
    assert_eq!(net.addresses().len(), 6);
}

/// Java: SelectorTest.testCloseOldestConnection, SelectorTest.testIdleExpiryWithoutReadyKeys
#[tokio::test(start_paused = true)]
async fn connections_that_nobody_uses_are_closed() {
    let net = Net::new();
    let client = net.client(|c| {
        c.connections_max_idle = Some(5 * SEC);
        c.metadata_max_age = 3600 * SEC;
    });
    client.update_metadata(&[]).await.unwrap();
    let conn = client.conn(0, Lane::Group).await.unwrap();
    for _ in 0..5 {
        tokio::time::sleep(4 * SEC).await;
        conn.start(&produce(), 9, SEC)
            .unwrap()
            .recv()
            .await
            .unwrap();
    }
    // This one is used, and the first one is not.
    assert_eq!(net.open(), 1);
    // Somebody still waits for an answer.
    net.script(|r| (r.api == ApiKey::Produce).then_some(Do::Silence));
    let long = conn.start(&produce(), 9, 20 * SEC).unwrap();
    tokio::time::sleep(19 * SEC).await;
    assert!(!conn.is_closed());
    assert!(long.recv().await.is_err());
    net.script(|_| None);
    let conn = client.conn(0, Lane::Group).await.unwrap();
    tokio::time::sleep(6 * SEC).await;
    assert!(conn.is_closed());
    assert_eq!(net.open(), 0);
    // The next one connects again.
    client.call(To::Any, |_| produce()).send().await.unwrap();
}

/// Java: SelectorTest.testGracefulClose, InFlightRequestsTest.testCompleteNext, InFlightRequestsTest.testClearAll
#[tokio::test(start_paused = true)]
async fn what_was_answered_before_the_end_arrives() {
    let net = Net::new();
    let client = net.client(|_| {});
    client.update_metadata(&[]).await.unwrap();
    let mut n = 0;
    net.script(move |r| {
        n += 1;
        (n > 10 && r.api != ApiKey::ApiVersions).then(|| Do::Close(Bytes::new()))
    });
    let conn = client.conn(0, Lane::Control).await.unwrap();
    let all: Vec<_> = (0..20)
        .map(|_| conn.start(&produce(), 9, SEC).unwrap())
        .collect();
    for (i, reply) in all.into_iter().enumerate() {
        assert_eq!(reply.recv().await.is_ok(), i < 10, "{i}");
    }
}

/// Java: SelectorTest.testPartialReceiveGracefulClose
#[tokio::test(start_paused = true)]
async fn a_part_of_an_answer_is_none() {
    // Also what no broker should send. It must not be trusted.
    for bytes in [
        &[0, 1, 0x86, 0xa0, 1, 2][..],
        &[0, 0],
        &[0xff, 0xff, 0xff, 0xff, 0],
        &[0, 0, 0, 3, 0, 0, 0],
        &[0x7f, 0xff, 0xff, 0xff, 0, 0, 0],
        // Nobody has asked for this one.
        &[0, 0, 0, 4, 0, 0, 1, 0],
        // This one is for us, and too short.
        &[0, 0, 0, 4, 0, 0, 0, 2],
    ] {
        let net = Net::new();
        let client = net.client(|_| {});
        client.update_metadata(&[]).await.unwrap();
        net.script(move |r| {
            (r.api == ApiKey::Produce).then(|| Do::Close(Bytes::from_static(bytes)))
        });
        let conn = client.conn(0, Lane::Control).await.unwrap();
        let reply = conn.start(&produce(), 9, SEC).unwrap().recv();
        assert!(reply.await.is_err(), "{bytes:?}");
        assert!(conn.is_closed());
    }
}

/// Java: SelectorTest.testConnectionRefused
#[tokio::test]
async fn nobody_listens_at_this_port() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let (r, w) = Tcp.connect(&address, &Socket::default()).await.unwrap();
    drop((r, w, listener));
    let e = Tcp.connect(&address, &Socket::default()).await.map(drop);
    assert_eq!(e.unwrap_err().kind(), io::ErrorKind::ConnectionRefused);
}

/// Requests that wait are written together, and a body in pieces is the same as a whole one.
#[tokio::test(start_paused = true)]
async fn bodies_can_come_in_pieces() {
    let net = Net::new();
    let client = net.client(|_| {});
    client.update_metadata(&[]).await.unwrap();
    let conn = client.conn(0, Lane::Control).await.unwrap();
    let mut body = BytesMut::new();
    let req = SaslAuthenticateRequest::default().with_auth_bytes(vec![7; 100_000].into());
    req.encode(&mut body, 2).unwrap();
    let body = body.freeze();
    for cut in [0, 1, 5, 99_999, body.len()] {
        let parts = vec![body.slice(..cut), body.slice(cut..)];
        let reply = conn.start_parts::<SaslAuthenticateRequest>(2, parts, SEC);
        let resp = reply.unwrap().recv().await.unwrap();
        assert_eq!(resp.auth_bytes, req.auth_bytes);
    }
    // The broker does not answer this one, and the next one gets its own answer.
    net.script(|r| {
        let acks = (r.api == ApiKey::Produce).then(|| r.read::<ProduceRequest>().acks);
        (acks == Some(0)).then_some(Do::Silence)
    });
    let mut body = BytesMut::new();
    produce().with_acks(0).encode(&mut body, 9).unwrap();
    let written = conn.start_unanswered::<ProduceRequest>(9, vec![body.freeze()], SEC);
    let next = conn.start(&produce(), 9, SEC).unwrap();
    written.unwrap().done().await.unwrap();
    next.recv().await.unwrap();
    assert_eq!(net.count(ApiKey::Produce), 2);
}

/// Nothing is left when nobody has the client any more (K-26).
#[tokio::test(start_paused = true)]
async fn dropping_the_client_ends_everything() {
    let net = Net::new();
    let client = net.client(|_| {});
    client.update_metadata(&[]).await.unwrap();
    client.conn(0, Lane::Group).await.unwrap();
    assert_eq!(net.open(), 2);
    net.with(|s| s.hangs.insert("b0".into()));
    assert!(client.ready_conn(0, Lane::Fetch(0)).is_none());
    drop(client);
    settle().await;
    assert_eq!(net.open(), 0);
    let tasks = tokio::runtime::Handle::current()
        .metrics()
        .num_alive_tasks();
    assert_eq!(tasks, 0);
}

/// Whoever wants the same at the same time shares a request.
///
/// Java: ProducerMetadataTest.testMetadata
#[tokio::test(start_paused = true)]
async fn many_callers_need_few_requests() {
    let net = Net::new();
    net.with(|s| s.topics = (0..100).map(|n| (format!("t{n}"), 0)).collect());
    let client = net.client(|_| {});
    let all = (0..100).map(|n| {
        let client = client.clone();
        async move { client.leader(&format!("t{n}"), 0).await }
    });
    for leader in futures::future::join_all(all).await {
        assert_eq!(leader.unwrap(), 0);
    }
    let n = net.count(ApiKey::Metadata);
    assert!(n <= 2, "{n} requests");
    // The same when all of them find out that the leader has moved.
    for n in 0..100 {
        client.forget_leaders(&format!("t{n}"));
    }
    let all = (0..100).map(|n| {
        let client = client.clone();
        async move { client.leader(&format!("t{n}"), 0).await }
    });
    let all = futures::future::join_all(all).await;
    assert!(all.iter().all(Result::is_ok));
    assert_eq!(net.count(ApiKey::Metadata), n + 1);
}

/// Metadata is loaded again after `metadata.max.age.ms`, also when nobody asks for it.
///
/// Java: AdminMetadataManagerTest.testMetadataReady
#[tokio::test(start_paused = true)]
async fn metadata_gets_old() {
    let net = Net::new();
    let client = net.client(|c| c.metadata_max_age = 60 * SEC);
    assert!(client.metadata().is_bootstrap());
    client.update_metadata(&[]).await.unwrap();
    assert!(!client.metadata().is_bootstrap());
    let begin = net.count(ApiKey::Metadata);
    tokio::time::sleep(60 * SEC - MS).await;
    assert_eq!(net.count(ApiKey::Metadata), begin);
    tokio::time::sleep(MS).await;
    settle().await;
    assert_eq!(net.count(ApiKey::Metadata), begin + 1);
    tokio::time::sleep(541 * SEC).await;
    assert_eq!(net.count(ApiKey::Metadata), begin + 10);
}

/// The coordinator is elected after more lookups than there are attempts to leave (K-15).
#[tokio::test(start_paused = true)]
async fn a_moving_coordinator_does_not_cost_membership_or_leave_attempts() {
    use kafka_client::group::{self, Assignor, GroupConfig};
    use kafka_protocol::messages::{JoinGroupResponse, LeaveGroupResponse, SyncGroupResponse};
    use tokio::sync::{Notify, watch};

    struct Member(Arc<Notify>);
    impl Assignor for Member {
        fn metadata(&mut self) -> Bytes {
            Bytes::new()
        }
        fn assign(&mut self, _: &[(String, Bytes)]) -> Vec<(String, Bytes)> {
            unreachable!()
        }
        fn assigned(&mut self, _: Option<Bytes>) {}
        fn confirmed(&mut self, _: Instant) {
            self.0.notify_one();
        }
    }

    let net = Net::new();
    let unavailable = Arc::new(AtomicUsize::new(0));
    let left = unavailable.clone();
    net.script(move |r| match r.api {
        ApiKey::FindCoordinator => {
            let mut found = Found::default()
                .with_key(text("g"))
                .with_node_id(0.into())
                .with_host(text("b0"))
                .with_port(9092);
            if left.load(Relaxed) > 0 {
                left.fetch_sub(1, Relaxed);
                found.error_code = ResponseError::CoordinatorNotAvailable.code();
            }
            Some(r.answer(&FindCoordinatorResponse::default().with_coordinators(vec![found])))
        }
        ApiKey::JoinGroup => Some(
            r.answer(
                &JoinGroupResponse::default()
                    .with_member_id(text("m"))
                    .with_leader(text("other")),
            ),
        ),
        ApiKey::SyncGroup => Some(r.answer(&SyncGroupResponse::default())),
        ApiKey::LeaveGroup => Some(r.answer(&LeaveGroupResponse::default())),
        _ => None,
    });
    let client = net.client(|_| {});
    let check = Arc::new(Notify::new());
    let confirmed = Arc::new(Notify::new());
    let config = GroupConfig {
        group: "g".into(),
        protocol: "p".into(),
        instance_id: None,
        session_timeout: 45 * SEC,
        rebalance_timeout: 45 * SEC,
        check: check.clone(),
    };
    let (stop, rx) = watch::channel(false);
    let run = tokio::spawn(group::run(
        client.clone(),
        config,
        Member(confirmed.clone()),
        rx,
    ));
    tokio::time::timeout(SEC, confirmed.notified())
        .await
        .unwrap();
    let election = || {
        client.forget_coordinator(Coordinator::Group, "g");
        unavailable.store(4, Relaxed);
        Instant::now()
    };
    let begin = election();
    check.notify_one();
    tokio::time::timeout(SEC, confirmed.notified())
        .await
        .unwrap();
    assert!(begin.elapsed() >= 4 * MS);
    assert_eq!(net.count(ApiKey::JoinGroup), 1);
    assert_eq!(net.count(ApiKey::Heartbeat), 1);
    let begin = election();
    stop.send(true).unwrap();
    tokio::time::timeout(SEC, run)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(begin.elapsed() >= 4 * MS);
    assert_eq!(net.count(ApiKey::LeaveGroup), 1);
}

/// The coordinator moves, and the request goes to the new one.
#[tokio::test(start_paused = true)]
async fn a_call_finds_the_new_coordinator() {
    for newest in [3, 6] {
        let net = Net::new();
        net.with(|s| s.brokers.push((1, "b1".into())));
        net.script(move |r| match r.api {
            ApiKey::ApiVersions => {
                let known = |api| (api == ApiKey::FindCoordinator).then_some((0, newest));
                Some(r.answer(&versions(known)))
            }
            ApiKey::FindCoordinator => {
                let req: FindCoordinatorRequest = r.read();
                // The first answer is out of date.
                let now = if r.at < 50 * MS { 0 } else { 1 };
                let host = text(&format!("b{now}"));
                Some(r.answer(&if r.version >= 4 {
                    assert_eq!(req.coordinator_keys, [text("g")]);
                    let found = Found::default()
                        .with_key(text("g"))
                        .with_node_id(now.into())
                        .with_host(host)
                        .with_port(9092);
                    FindCoordinatorResponse::default().with_coordinators(vec![found])
                } else {
                    assert_eq!(req.key, text("g"));
                    FindCoordinatorResponse::default()
                        .with_node_id(now.into())
                        .with_host(host)
                        .with_port(9092)
                }))
            }
            ApiKey::Heartbeat if r.address == "b0" => {
                let code = ResponseError::NotCoordinator.code();
                Some(r.answer(&HeartbeatResponse::default().with_error_code(code)))
            }
            _ => None,
        });
        let client = net.client(|_| {});
        let to = To::Coordinator(Coordinator::Group, "g");
        let call = client.call(to, |_| HeartbeatRequest::default());
        call.lane(Lane::Group)
            .code(|r| r.error_code)
            .send()
            .await
            .unwrap();
        assert_eq!(net.count(ApiKey::Heartbeat), 2);
        assert_eq!(net.count(ApiKey::FindCoordinator), 2);
        // What does not get better by asking again is not asked again.
        net.script(|r| {
            let code = ResponseError::IllegalGeneration.code();
            let answer = HeartbeatResponse::default().with_error_code(code);
            (r.api == ApiKey::Heartbeat).then(|| r.answer(&answer))
        });
        let call = client.call(to, |_| HeartbeatRequest::default());
        let e = call.code(|r| r.error_code).send().await.unwrap_err();
        assert_eq!(e.code(), Some(ResponseError::IllegalGeneration));
        assert_eq!(net.count(ApiKey::Heartbeat), 3);
    }
}

/// A call ends after its time, and says what was wrong.
#[tokio::test(start_paused = true)]
async fn a_call_gives_up() {
    let net = Net::new();
    let client = net.client(|_| {});
    net.script(|r| {
        let code = ResponseError::CoordinatorLoadInProgress.code();
        let answer = HeartbeatResponse::default().with_error_code(code);
        (r.api == ApiKey::Heartbeat).then(|| r.answer(&answer))
    });
    let begin = Instant::now();
    let call = client.call(To::Any, |_| HeartbeatRequest::default());
    let e = call
        .code(|r| r.error_code)
        .timeout(10 * SEC)
        .send()
        .await
        .unwrap_err();
    assert!(matches!(e, Error::GaveUp(_)));
    assert_eq!(e.code(), Some(ResponseError::CoordinatorLoadInProgress));
    assert!(begin.elapsed() <= 10 * SEC && begin.elapsed() >= 8 * SEC);
    // 100, 200, 400, 800 and then 1000 ms.
    let n = net.count(ApiKey::Heartbeat);
    assert!((12..=16).contains(&n), "{n}");
    // Without an answer it is the same.
    net.script(|r| (r.api == ApiKey::Heartbeat).then_some(Do::Silence));
    let begin = Instant::now();
    let call = client.call(To::Any, |_| HeartbeatRequest::default());
    let e = call.timeout(10 * SEC).send().await.unwrap_err();
    assert!(e.is_timeout(), "{e}");
    assert_eq!(begin.elapsed(), 10 * SEC);
}

mod deadlines {
    use kafka_client::producer::Topic;
    use kafka_client::records::BatchBuilder;
    use kafka_protocol::messages::produce_response::{
        PartitionProduceResponse, TopicProduceResponse,
    };

    use super::*;

    async fn setup() -> (Arc<Net>, BatchProducer, Topic) {
        let net = Net::new();
        net.with(|s| s.topics.insert("t".into(), 0));
        let client = net.client(|c| c.patience = Some(2 * SEC));
        client.update_metadata(&["t"]).await.unwrap();
        let producer = BatchProducer::idempotent(client, KafkaCompression::None)
            .await
            .unwrap();
        (net, producer, "t".into())
    }

    fn batch() -> BatchBuilder {
        let mut b = BatchBuilder::default();
        b.push(0, None, Some(b"data"));
        b
    }

    fn answer(r: &Seen, delay: Duration, error: i16) -> Option<Do> {
        if r.api != ApiKey::Produce {
            return None;
        }
        let part = PartitionProduceResponse::default().with_error_code(error);
        let topic = TopicProduceResponse::default()
            .with_name(text("t").into())
            .with_partition_responses(vec![part]);
        let response = ProduceResponse::default().with_responses(vec![topic]);
        Some(Do::AnswerAfter(delay, r.frame(r.version, &response)))
    }

    #[tokio::test(start_paused = true)]
    async fn a_retry_keeps_the_original_deadline() {
        let (net, mut p, t) = setup().await;
        net.script(|r| answer(r, 2 * SEC, ResponseError::NotLeaderOrFollower.code()));
        let until = Instant::now() + SEC;
        p.send_until([(&t, 0, &mut batch())], until).await.unwrap();
        settle().await;
        net.script(|r| answer(r, Duration::ZERO, 0));
        let later = until + 5 * SEC;
        let result = p.send_until([(&t, 0, &mut batch())], later).await;
        assert!(result.unwrap_err().is_timeout());
        assert!(p.flush().await.is_err());
        assert!(p.seal().is_err());
        assert_eq!(net.count(ApiKey::Produce), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn an_unsent_batch_keeps_its_deadline() {
        let (net, mut p, t) = setup().await;
        net.script(|r| answer(r, 2 * SEC, 0));
        let until = Instant::now() + SEC;
        p.send_until([(&t, 0, &mut batch())], until + 5 * SEC)
            .await
            .unwrap();
        // Cannot pipeline until the first acknowledgement. Stop waiting after admission.
        let mut b = batch();
        let mut blocked = Box::pin(p.send_until([(&t, 0, &mut b)], until));
        assert!(futures::poll!(&mut blocked).is_pending());
        drop(blocked);
        assert!(b.is_empty());
        assert!(p.flush().await.unwrap_err().is_timeout());
        assert_eq!(net.count(ApiKey::Produce), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn sealing_requires_all_acknowledgements() {
        let (net, mut p, t) = setup().await;
        net.script(|r| answer(r, 2 * SEC, 0));
        let until = Instant::now() + SEC;
        p.send_until([(&t, 0, &mut batch())], until).await.unwrap();
        assert!(p.seal().is_err());
        p.flush().await.unwrap();
        assert!(Instant::now() > until);
        p.seal().unwrap();
        let mut b = batch();
        assert!(p.send([(&t, 0, &mut b)]).await.is_err());
        assert!(
            p.send_until([(&t, 0, &mut b)], until + 9 * SEC)
                .await
                .is_err()
        );
        assert!(!b.is_empty());
        assert_eq!(net.count(ApiKey::Produce), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn patience_bounds_a_silent_produce() {
        let (net, mut p, t) = setup().await;
        net.script(|r| (r.api == ApiKey::Produce).then_some(Do::Silence));
        let until = Instant::now() + SEC;
        p.send_until([(&t, 0, &mut batch())], until).await.unwrap();
        assert!(p.flush().await.unwrap_err().is_timeout());
        assert!(Instant::now() <= until + 2 * SEC + MS);
        settle().await;
        assert_eq!(net.count(ApiKey::Produce), 1);
        assert_eq!(net.open(), 1);
    }
}

/// Requests with a deadline are not sent after it (L-4 in `docs/spec`).
#[tokio::test(start_paused = true)]
async fn what_is_too_late_is_not_sent() {
    let net = Net::new();
    let client = net.client(|_| {});
    client.update_metadata(&[]).await.unwrap();
    let conn = client.conn(0, Lane::Control).await.unwrap();
    let sent = conn.send_until(&produce(), 9, Some(Instant::now() + SEC));
    // The process stands still between the call and the write.
    let late = conn.send_until(&produce(), 9, Some(Instant::now()));
    sent.unwrap().recv().await.unwrap();
    let e = late.unwrap().recv().await.unwrap_err();
    assert!(matches!(e, Error::Timeout(_)));
    assert_eq!(net.count(ApiKey::Produce), 1);
    // While the connection is throttled, time goes on as well.
    net.script(|r| (r.api == ApiKey::Produce).then(|| r.answer(&throttled(5 * SEC))));
    conn.send(&produce(), 9).unwrap().recv().await.unwrap();
    let late = conn.send_until(&produce(), 9, Some(Instant::now() + SEC));
    assert!(late.unwrap().recv().await.is_err());
    assert_eq!(net.count(ApiKey::Produce), 2);
    assert!(!conn.is_closed());
}

/// If a frame is already partly written at its deadline, the connection cannot be reused.
#[tokio::test(start_paused = true)]
async fn a_write_that_cannot_finish_before_its_deadline_closes_the_connection() {
    use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};

    let net = Net::new();
    let client = net.client(|_| {});
    client.update_metadata(&[]).await.unwrap();
    let conn = client.conn(0, Lane::Group).await.unwrap();
    net.script(|r| (r.api == ApiKey::Produce).then_some(Do::PauseReads(5 * SEC)));
    let outstanding = conn.send(&produce(), 9).unwrap();
    settle().await;
    assert_eq!(net.count(ApiKey::Produce), 1);

    // More than the duplex buffer: the writer can send a prefix, but not the whole frame.
    let part = PartitionProduceData::default().with_records(Some(Bytes::from(vec![0; 1 << 17])));
    let topic = TopicProduceData::default().with_partition_data(vec![part]);
    let req = produce().with_topic_data(vec![topic]);
    let begin = Instant::now();
    let reply = conn.send_until(&req, 9, Some(begin + SEC)).unwrap();
    assert!(reply.recv().await.unwrap_err().is_timeout());
    assert_eq!(begin.elapsed(), SEC);
    assert!(outstanding.recv().await.is_err());
    assert!(conn.is_closed());
    tokio::time::sleep(5 * SEC).await;
    assert_eq!(net.count(ApiKey::Produce), 1);
}

fn login_answer(net: &Net, result: Result<i64, ResponseError>) {
    net.script(move |r| match r.api {
        ApiKey::SaslHandshake => Some(r.answer(&SaslHandshakeResponse::default())),
        ApiKey::SaslAuthenticate => {
            let answer = SaslAuthenticateResponse::default();
            Some(r.answer(&match result {
                Ok(ms) => answer.with_session_lifetime_ms(ms),
                Err(error) => answer.with_error_code(error.code()),
            }))
        }
        _ => None,
    });
}

async fn login_client(net: &Arc<Net>) -> Client {
    login_answer(net, Ok(0));
    let client = net.client(|c| {
        c.security.login = Some(Login::plain("ann", "secret"));
        c.reconnect_backoff = 300 * MS;
        c.reconnect_backoff_max = 300 * MS;
    });
    client.update_metadata(&[]).await.unwrap();
    client
}

/// Java: ConsumerNetworkClientTest.sendWithinBackoffPeriodAfterAuthenticationFailure
#[tokio::test(start_paused = true)]
async fn a_refused_login_applies_during_reconnect_backoff() {
    for background in [false, true] {
        let net = Net::new();
        let client = login_client(&net).await;
        let send = || {
            client
                .call(To::Broker(0), |_| heartbeat())
                .lane(Lane::Group)
                .send()
        };
        login_answer(&net, Err(ResponseError::SaslAuthenticationFailed));
        let first = send().await.unwrap_err();
        assert!(matches!(first, Error::Login(_)));
        let failed = Instant::now();
        login_answer(&net, Ok(0));
        tokio::time::advance(30 * MS).await;
        if background {
            assert!(client.ready_conn(0, Lane::Group).is_none());
            settle().await;
        }
        let second = send().await.unwrap_err();
        assert!(matches!(second, Error::Login(_)));
        assert_eq!(second.to_string(), first.to_string());
        assert_eq!(failed.elapsed(), 30 * MS);
        assert_eq!(net.count(ApiKey::SaslAuthenticate), 2);
        assert_eq!(net.count(ApiKey::Heartbeat), 0);
        tokio::time::advance(270 * MS).await;
        settle().await;
        assert_eq!(
            net.count(ApiKey::SaslAuthenticate),
            2 + usize::from(background)
        );
        send().await.unwrap();
        assert_eq!(net.count(ApiKey::Heartbeat), 1);
        assert_eq!(net.count(ApiKey::SaslAuthenticate), 3);
    }
}

#[tokio::test(start_paused = true)]
async fn a_refused_replacement_does_not_spoil_the_old_login() {
    let net = Net::new();
    let client = login_client(&net).await;
    login_answer(&net, Ok(1000));
    let old = client.conn(0, Lane::Group).await.unwrap();
    login_answer(&net, Err(ResponseError::SaslAuthenticationFailed));
    tokio::time::advance(910 * MS).await;
    assert!(Arc::ptr_eq(
        &old,
        &client.conn(0, Lane::Group).await.unwrap()
    ));
    settle().await;
    assert_eq!(net.count(ApiKey::SaslAuthenticate), 3);
    assert!(Arc::ptr_eq(
        &old,
        &client.conn(0, Lane::Group).await.unwrap()
    ));
    tokio::time::advance(100 * MS).await;
    let start = Instant::now();
    let next = client.conn(0, Lane::Group).await;
    assert!(matches!(next, Err(Error::Login(_))));
    assert_eq!(start.elapsed(), Duration::ZERO);
    assert_eq!(net.count(ApiKey::SaslAuthenticate), 3);
}

/// Java: ClusterConnectionStatesTest.testAuthorizationFailed
/// Java: ProducerMetadataTest.testMetadataWaitAbortedOnFatalException
/// Java: AdminMetadataManagerTest.testAuthenticationFailure
#[tokio::test(start_paused = true)]
async fn a_login_that_fails_is_final() {
    let net = Net::new();
    net.script(|r| {
        let code = ResponseError::UnsupportedSaslMechanism.code();
        let answer = SaslHandshakeResponse::default().with_error_code(code);
        (r.api == ApiKey::SaslHandshake).then(|| r.answer(&answer))
    });
    let client = net.client(|c| c.security.login = Some(Login::plain("ann", "secret")));
    let begin = Instant::now();
    // Nobody waits until it works.
    let e = client.call(To::Any, |_| produce()).send().await;
    assert!(matches!(e, Err(Error::Login(_))));
    let e = client.update_metadata(&[]).await;
    assert!(matches!(e, Err(Error::Login(_))));
    assert!(begin.elapsed() < SEC);
    // But it is not tried all the time.
    tokio::time::sleep(10 * SEC).await;
    let n = net.addresses().len();
    assert!(n < 20, "{n}");
    // The password can be put right without a new client.
    net.script(|r| {
        let answer = SaslHandshakeResponse::default();
        (r.api == ApiKey::SaslHandshake).then(|| r.answer(&answer))
    });
    tokio::time::sleep(2 * SEC).await;
    client.update_metadata(&[]).await.unwrap();
}

/// Set up known metadata and then make the next login at its leader fail.
async fn offset_login_fixture(two_leaders: bool) -> (Arc<Net>, Client) {
    let net = Net::new();
    net.with(|s| {
        s.topics.insert("t".into(), 0);
        if two_leaders {
            s.brokers.push((1, "b1".into()));
            s.topics.insert("u".into(), 1);
        }
    });
    net.script(|r| match r.api {
        ApiKey::SaslHandshake => Some(r.answer(&SaslHandshakeResponse::default())),
        ApiKey::SaslAuthenticate => Some(r.answer(&SaslAuthenticateResponse::default())),
        _ => None,
    });
    let client = net.client(|c| {
        c.security.login = Some(Login::plain("ann", "secret"));
        c.default_api_timeout = SEC;
    });
    let topics: &[_] = if two_leaders { &["t", "u"] } else { &["t"] };
    let metadata = client.update_metadata(topics).await.unwrap();
    assert_eq!(metadata.partition("t", 0).unwrap().leader, Some(0));
    if two_leaders {
        assert_eq!(metadata.partition("u", 0).unwrap().leader, Some(1));
    }
    client.close_lane(Lane::Control);
    net.script(|r| match r.api {
        ApiKey::SaslHandshake => Some(r.answer(&SaslHandshakeResponse::default())),
        ApiKey::SaslAuthenticate => {
            let code = if r.address == "b0" {
                ResponseError::SaslAuthenticationFailed.code()
            } else {
                0
            };
            Some(r.answer(&SaslAuthenticateResponse::default().with_error_code(code)))
        }
        // No later reply may overtake the unanswered ListOffsets on this connection.
        ApiKey::ListOffsets => Some(Do::PauseReads(5 * SEC)),
        _ => None,
    });
    if two_leaders {
        client.conn(1, Lane::Control).await.unwrap();
    }
    (net, client)
}

fn offset_consumer(client: Client, group_protocol: GroupProtocol) -> Consumer {
    let mut config = ConsumerConfig::group("offset-tests");
    config.group_protocol = group_protocol;
    Consumer::new(client, config).unwrap()
}

/// Java: AsyncKafkaConsumerTest.testAssign, AsyncKafkaConsumerTest.testUnsubscribeWithoutGroupId
/// Java: AsyncKafkaConsumerTest.testGroupMetadataAfterCreationWithGroupIdIsNull
/// Java: AsyncKafkaConsumerTest.testSubscribeToRe2JPatternThrowsIfNoGroupId
#[tokio::test(start_paused = true)]
async fn a_manual_assignment_needs_no_group() {
    let net = Net::new();
    let config = ConsumerConfig {
        group_protocol: GroupProtocol::Consumer,
        ..ConsumerConfig::default()
    };
    let mut consumer = Consumer::new(net.client(|_| {}), config).unwrap();
    assert!(matches!(consumer.group_metadata(), Err(Error::Config(_))));
    assert!(matches!(
        consumer.subscribe_pattern("t*"),
        Err(Error::Config(_))
    ));
    consumer.assign([("foo", 3)]).unwrap();
    assert!(consumer.subscription().is_empty());
    assert_eq!(consumer.assignment(), BTreeSet::from([("foo".into(), 3)]));
    consumer.unsubscribe();
    assert!(consumer.assignment().is_empty());
    assert!(consumer.subscription().is_empty());
    settle().await;
    assert_eq!(net.count(ApiKey::FindCoordinator), 0);
}

/// Java: AsyncKafkaConsumerTest.testOffsetsForTimesFailsOnNegativeTargetTimes
#[tokio::test(start_paused = true)]
async fn a_timestamp_cannot_be_a_special_offset() {
    use kafka_client::consumer::ConsumerError;

    let net = Net::new();
    let mut consumer = offset_consumer(net.client(|_| {}), GroupProtocol::Consumer);
    for time in [-2, -1, -3] {
        let times = BTreeMap::from([(("topic1".into(), 1), time)]);
        let error = consumer.offsets_for_times(&times).await.unwrap_err();
        assert!(matches!(error, Error::Consumer(ConsumerError::State(_))));
    }
    assert_eq!(net.count(ApiKey::ListOffsets), 0);
}

/// Java: AsyncKafkaConsumerTest.testSubscribeToRe2JPatternValidation
/// Java: AsyncKafkaConsumerTest.testSubscribePatternAgainstBrokerNotSupportingRegex
#[tokio::test(start_paused = true)]
async fn broker_patterns_need_heartbeat_version_one() {
    let net = Net::new();
    net.script(|r| match r.api {
        ApiKey::ApiVersions => {
            let known = |api| (api == ApiKey::ConsumerGroupHeartbeat).then_some((0, 0));
            Some(r.answer(&versions(known)))
        }
        ApiKey::FindCoordinator => {
            let found = Found::default()
                .with_key(text("offset-tests"))
                .with_node_id(0.into())
                .with_host(text("b0"))
                .with_port(9092);
            Some(r.answer(&FindCoordinatorResponse::default().with_coordinators(vec![found])))
        }
        _ => None,
    });
    let mut consumer = offset_consumer(net.client(|_| {}), GroupProtocol::Consumer);
    assert!(consumer.subscribe_pattern("").is_err());
    consumer.subscribe_pattern("t*").unwrap();
    let result = tokio::time::timeout(SEC, consumer.poll()).await.unwrap();
    assert!(
        matches!(result, Err(Error::UnsupportedVersion(_))),
        "{result:?}"
    );
    assert_eq!(net.count(ApiKey::ConsumerGroupHeartbeat), 0);
}

/// Java: OffsetFetcherTest.testListOffsetNoUpdateMissingEpoch, OffsetFetcherTest.testListOffsetUpdateEpoch
#[tokio::test(start_paused = true)]
async fn an_offset_can_advance_a_known_leader_epoch() {
    use kafka_protocol::messages::list_offsets_response::{
        ListOffsetsPartitionResponse, ListOffsetsTopicResponse,
    };
    use kafka_protocol::messages::{ListOffsetsRequest, ListOffsetsResponse};

    for epoch in [-1, 1] {
        let net = Net::new();
        net.script(move |r| match r.api {
            ApiKey::Metadata => {
                let leader = MetadataResponseBroker::default()
                    .with_node_id(0.into())
                    .with_host(text("b0"))
                    .with_port(9092);
                let part = MetadataResponsePartition::default()
                    .with_leader_id(0.into())
                    .with_leader_epoch(epoch);
                let topic = MetadataResponseTopic::default()
                    .with_name(Some(text("t").into()))
                    .with_partitions(vec![part]);
                let answer = MetadataResponse::default()
                    .with_brokers(vec![leader])
                    .with_topics(vec![topic]);
                Some(r.answer(&answer))
            }
            ApiKey::ListOffsets => {
                let request = r.read::<ListOffsetsRequest>();
                let asked = &request.topics[0].partitions[0];
                assert_eq!((asked.timestamp, asked.current_leader_epoch), (-1, epoch));
                let part = ListOffsetsPartitionResponse::default()
                    .with_offset(5)
                    .with_leader_epoch(2);
                let topic = ListOffsetsTopicResponse::default()
                    .with_name(text("t").into())
                    .with_partitions(vec![part]);
                Some(r.answer(&ListOffsetsResponse::default().with_topics(vec![topic])))
            }
            _ => None,
        });
        let client = net.client(|_| {});
        client.update_metadata(&["t"]).await.unwrap();
        let mut consumer = Consumer::new(client.clone(), ConsumerConfig::default()).unwrap();
        consumer.assign([("t", 0)]).unwrap();
        consumer.seek_to_end(&[]).unwrap();
        assert_eq!(consumer.position("t", 0).await.unwrap(), 5);
        let picture = client.metadata();
        let p = picture.partition("t", 0).unwrap();
        if epoch < 0 {
            assert_eq!((p.leader, p.epoch), (Some(0), None));
        } else {
            assert_eq!((p.leader, p.epoch), (None, Some(2)));
        }
        tokio::time::advance(SEC).await;
        settle().await;
        assert_eq!(net.count(ApiKey::Metadata) > 1, epoch >= 0);
    }
}

/// Java: OffsetFetcherTest.testresetPositionsMetadataRefresh
#[tokio::test(start_paused = true)]
async fn a_reset_follows_the_leader() {
    use kafka_protocol::messages::ListOffsetsResponse;
    use kafka_protocol::messages::list_offsets_response::{
        ListOffsetsPartitionResponse, ListOffsetsTopicResponse,
    };

    let net = Net::new();
    net.with(|s| s.topics.insert("t".into(), 0));
    let mut first = true;
    net.script(move |r| {
        if r.api != ApiKey::ListOffsets {
            return None;
        }
        let part = ListOffsetsPartitionResponse::default();
        let part = if std::mem::take(&mut first) {
            part.with_error_code(ResponseError::NotLeaderOrFollower.code())
        } else {
            part.with_offset(5)
        };
        let topic = ListOffsetsTopicResponse::default()
            .with_name(text("t").into())
            .with_partitions(vec![part]);
        Some(r.answer(&ListOffsetsResponse::default().with_topics(vec![topic])))
    });
    let client = net.client(|c| c.retry_backoff = 100 * MS);
    let mut consumer = Consumer::new(client, ConsumerConfig::default()).unwrap();
    consumer.assign([("t", 0)]).unwrap();
    consumer.seek_to_end(&[]).unwrap();
    assert_eq!(consumer.position("t", 0).await.unwrap(), 5);
    net.with(|s| {
        let times: Vec<_> = s
            .seen
            .iter()
            .filter(|r| r.api == ApiKey::ListOffsets)
            .map(|r| r.at)
            .collect();
        assert_eq!(times.len(), 2);
        assert_eq!(times[0], Duration::ZERO);
        assert!(times[1] >= 100 * MS);
        assert!(s.seen.iter().filter(|r| r.api == ApiKey::Metadata).count() >= 2);
    });
}

/// Java: KafkaConsumerTest.testFetchProgressWithMissingPartitionPosition
#[tokio::test(start_paused = true)]
async fn a_partial_reset_does_not_hold_back_fetches() {
    use kafka_client::records::{BatchBuilder, Stamp};
    use kafka_protocol::messages::fetch_response::{FetchableTopicResponse, PartitionData};
    use kafka_protocol::messages::list_offsets_response::{
        ListOffsetsPartitionResponse, ListOffsetsTopicResponse,
    };
    use kafka_protocol::messages::{
        FetchRequest, FetchResponse, ListOffsetsRequest, ListOffsetsResponse,
    };

    let mut batch = BatchBuilder::default();
    for i in 0..5 {
        batch.push(i, None, Some(b"value"));
    }
    let bytes = batch.finish(KafkaCompression::None, Stamp::NONE).unwrap();
    let mut records = BytesMut::from(&bytes[..]);
    records[..8].copy_from_slice(&50_i64.to_be_bytes());
    let part = PartitionData::default()
        .with_high_watermark(55)
        .with_last_stable_offset(55)
        .with_records(Some(records.freeze()));
    let topic = FetchableTopicResponse::default()
        .with_topic(text("t").into())
        .with_partitions(vec![part]);
    let fetch = FetchResponse::default().with_responses(vec![topic]);

    for group_protocol in [GroupProtocol::Classic, GroupProtocol::Consumer] {
        for silent in [false, true] {
            let net = Net::new();
            net.with(|s| {
                s.brokers.push((1, "b1".into()));
                s.topics.insert("t".into(), 0);
                s.topics.insert("u".into(), i32::from(silent));
            });
            let response = fetch.clone();
            net.script(move |r| match r.api {
                ApiKey::ApiVersions => {
                    Some(r.answer(&versions(|a| (a == ApiKey::Fetch).then_some((4, 11)))))
                }
                ApiKey::ListOffsets if r.address == "b1" => Some(Do::PauseReads(5 * SEC)),
                ApiKey::ListOffsets => {
                    let topics = r.read::<ListOffsetsRequest>().topics.into_iter().map(|t| {
                        let part = ListOffsetsPartitionResponse::default();
                        let part = if t.name.as_str() == "t" {
                            part.with_offset(50)
                        } else {
                            part.with_error_code(ResponseError::NotLeaderOrFollower.code())
                        };
                        ListOffsetsTopicResponse::default()
                            .with_name(t.name)
                            .with_partitions(vec![part])
                    });
                    Some(r.answer(&ListOffsetsResponse::default().with_topics(topics.collect())))
                }
                ApiKey::Fetch => Some(r.answer(&response)),
                _ => None,
            });
            let client = net.client(|_| {});
            client.update_metadata(&["t", "u"]).await.unwrap();
            let config = ConsumerConfig {
                group_protocol,
                ..ConsumerConfig::default()
            };
            let mut consumer = Consumer::new(client, config).unwrap();
            consumer.assign([("t", 0), ("u", 0)]).unwrap();
            consumer.seek_to_end(&[("t".into(), 0)]).unwrap();
            consumer.seek_to_beginning(&[("u".into(), 0)]).unwrap();
            let records = tokio::time::timeout(SEC, consumer.poll())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(records.len(), 5);
            assert_eq!(records.partitions().len(), 1);
            let part = &records.partitions()[0];
            assert_eq!(
                (&*part.topic, part.partition, part.next.offset),
                ("t", 0, 55)
            );
            assert_eq!(consumer.position("t", 0).await.unwrap(), 55);
            assert_eq!(net.count(ApiKey::ListOffsets), if silent { 2 } else { 1 });
            net.with(|s| {
                let mut asked = BTreeMap::new();
                for r in s.seen.iter().filter(|r| r.api == ApiKey::ListOffsets) {
                    for topic in r.read::<ListOffsetsRequest>().topics {
                        assert!(
                            asked
                                .insert(topic.name.to_string(), topic.partitions[0].timestamp)
                                .is_none()
                        );
                    }
                }
                assert_eq!(asked, BTreeMap::from([("t".into(), -1), ("u".into(), -2)]));
                let first = s.seen.iter().find(|r| r.api == ApiKey::Fetch).unwrap();
                let topics = first.read::<FetchRequest>().topics;
                assert_eq!(topics.len(), 1);
                assert_eq!(topics[0].topic.as_str(), "t");
                assert_eq!(topics[0].partitions[0].fetch_offset, 50);
            });
        }
    }
}

fn reading_bytes(records: Bytes) -> (Arc<Net>, Consumer) {
    use kafka_protocol::messages::FetchResponse;
    use kafka_protocol::messages::fetch_response::{FetchableTopicResponse, PartitionData};

    let part = PartitionData::default()
        .with_high_watermark(5)
        .with_last_stable_offset(5)
        .with_records(Some(records));
    let topic = FetchableTopicResponse::default()
        .with_topic(text("t").into())
        .with_partitions(vec![part]);
    let response = FetchResponse::default().with_responses(vec![topic]);
    let net = Net::new();
    net.with(|s| s.topics.insert("t".into(), 0));
    net.script(move |r| match r.api {
        ApiKey::ApiVersions => {
            Some(r.answer(&versions(|a| (a == ApiKey::Fetch).then_some((4, 11)))))
        }
        ApiKey::Fetch => Some(r.answer(&response)),
        _ => None,
    });
    let client = net.client(|_| {});
    let mut consumer = Consumer::new(client, ConsumerConfig::default()).unwrap();
    consumer.assign([("t", 0)]).unwrap();
    (net, consumer)
}

/// Java: FetchRequestManagerTest.testInvalidDefaultRecordBatch, FetcherTest.testInvalidDefaultRecordBatch
/// Java: FetchRequestManagerTest.testParseInvalidRecordBatch, FetcherTest.testParseInvalidRecordBatch
#[tokio::test(start_paused = true)]
async fn corruption_blocks_the_whole_v2_batch() {
    use kafka_client::consumer::ConsumerError;
    use kafka_client::records::{BatchBuilder, Stamp};

    for (count, change) in [(1, 17), (3, 32)] {
        let mut batch = BatchBuilder::default();
        for i in 0..count {
            batch.push(i, None, Some(b"value"));
        }
        let bytes = batch.finish(KafkaCompression::None, Stamp::NONE).unwrap();
        let mut data = BytesMut::from(&bytes[..]);
        data[change] ^= 1;
        let (net, mut consumer) = reading_bytes(data.freeze());
        consumer.seek("t", 0, 0).unwrap();
        for _ in 0..2 {
            let error = tokio::time::timeout(SEC, consumer.poll())
                .await
                .unwrap()
                .unwrap_err();
            assert!(matches!(
                error,
                Error::Consumer(ConsumerError::Unreadable { offset: 0, .. })
            ));
            assert_eq!(consumer.position("t", 0).await.unwrap(), 0);
        }
        // A second poll must not issue another request at the bad offset.
        let starts = net.with(|s| {
            s.seen
                .iter()
                .filter(|r| r.api == ApiKey::Fetch)
                .filter(|r| {
                    let request = r.read::<kafka_protocol::messages::FetchRequest>();
                    request
                        .topics
                        .iter()
                        .flat_map(|t| &t.partitions)
                        .any(|p| p.fetch_offset == 0)
                })
                .count()
        });
        assert_eq!(starts, 1);
    }
}

/// Java: FetcherTest.testParseCorruptedRecord, FetchRequestManagerTest.testParseCorruptedRecord
#[tokio::test(start_paused = true)]
async fn a_corrupt_record_blocks_until_a_seek() {
    use kafka_client::consumer::ConsumerError;
    use tokio::time::timeout;

    let mut records = BytesMut::new();
    for offset in 0..5 {
        records.put_i64(offset);
        if offset == 3 {
            // No reliable way to find the start of the next record.
            records.put_i32(1);
            continue;
        }
        let mut body = BytesMut::new();
        body.extend_from_slice(&[1, 0]); // magic 1, uncompressed
        body.put_i64(500);
        body.put_i32(3);
        body.extend_from_slice(b"foo");
        body.put_i32(3);
        body.extend_from_slice(b"baz");
        records.put_i32(4 + body.len() as i32);
        records.put_u32(crc32fast::hash(&body) ^ u32::from(offset == 1));
        records.extend_from_slice(&body);
    }
    let (_, mut consumer) = reading_bytes(records.freeze());
    for start in [0, 2, 4] {
        consumer.seek("t", 0, start).unwrap();
        if start != 4 {
            let records = timeout(SEC, consumer.poll()).await.unwrap().unwrap();
            assert_eq!(records.len(), 1);
            assert_eq!(records.iter().next().unwrap().unwrap().offset, start);
        }
        let blocked = (start + 1).min(4);
        assert_eq!(consumer.position("t", 0).await.unwrap(), blocked);
        for _ in 0..2 {
            let error = timeout(SEC, consumer.poll()).await.unwrap().unwrap_err();
            assert!(
                matches!(error, Error::Consumer(ConsumerError::Unreadable { offset, .. }) if offset == blocked)
            );
            assert_eq!(consumer.position("t", 0).await.unwrap(), blocked);
        }
    }
}

/// Java: KafkaConsumerTest.testBeginningOffsetsAuthenticationFailure
#[tokio::test(start_paused = true)]
async fn beginning_offsets_report_a_login_failure() {
    let (_, client) = offset_login_fixture(false).await;
    let mut consumer = offset_consumer(client, GroupProtocol::Classic);
    let result = consumer.beginning_offsets(&[("t".into(), 0)]).await;
    assert!(matches!(result, Err(Error::Login(_))), "{result:?}");
}

/// Java: KafkaConsumerTest.testEndOffsetsAuthenticationFailure
#[tokio::test(start_paused = true)]
async fn end_offsets_report_a_login_failure() {
    let (_, client) = offset_login_fixture(false).await;
    let mut consumer = offset_consumer(client, GroupProtocol::Classic);
    let result = consumer.end_offsets(&[("t".into(), 0)]).await;
    assert!(matches!(result, Err(Error::Login(_))), "{result:?}");
}

/// Java: KafkaConsumerTest.testOffsetsForTimesAuthenticationFailure
#[tokio::test(start_paused = true)]
async fn offsets_for_times_report_a_login_failure() {
    let (_, client) = offset_login_fixture(false).await;
    let mut consumer = offset_consumer(client, GroupProtocol::Classic);
    let times = BTreeMap::from([(("t".into(), 0), 0)]);
    let result = consumer.offsets_for_times(&times).await;
    assert!(matches!(result, Err(Error::Login(_))), "{result:?}");
}

/// Java: KafkaConsumerTest.testPartitionsForAuthenticationFailure
#[tokio::test(start_paused = true)]
async fn partitions_for_reports_a_login_failure() {
    for protocol in [GroupProtocol::Classic, GroupProtocol::Consumer] {
        let (_, client) = offset_login_fixture(false).await;
        let mut consumer = offset_consumer(client, protocol);
        let result = consumer.partitions_for("some other topic").await;
        assert!(matches!(result, Err(Error::Login(_))), "{result:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn offsets_report_a_login_failure_without_waiting_for_other_leaders() {
    let (net, client) = offset_login_fixture(true).await;
    let mut consumer = offset_consumer(client, GroupProtocol::Classic);
    let start = Instant::now();
    let result = consumer
        .end_offsets(&[("t".into(), 0), ("u".into(), 0)])
        .await;
    assert_eq!(net.count(ApiKey::ListOffsets), 1);
    assert!(matches!(result, Err(Error::Login(_))), "{result:?}");
    assert_eq!(start.elapsed(), Duration::ZERO);
}

/// Java: ClusterConnectionStatesTest.testNodeWithNewHostname
/// Java: MetadataTest.testClusterListenerGetsNotifiedOfUpdate
#[tokio::test(start_paused = true)]
async fn a_broker_that_gets_another_name() {
    let net = Net::new();
    let client = net.client(|_| {});
    let mut seen = client.watch_metadata();
    assert!(seen.borrow_and_update().is_bootstrap());
    client.update_metadata(&[]).await.unwrap();
    assert!(seen.has_changed().unwrap());
    client.conn(0, Lane::Group).await.unwrap();
    net.with(|s| s.brokers = vec![(0, "b9".into())]);
    client.update_metadata(&[]).await.unwrap();
    client.conn(0, Lane::Group).await.unwrap();
    assert_eq!(net.addresses(), ["b0", "b0", "b9"]);
}

/// Java: ProducerMetadataTest.testMetadataUpdateWaitTime
#[tokio::test(start_paused = true)]
async fn nobody_waits_forever_for_metadata() {
    let net = Net::new();
    net.script(|r| (r.api == ApiKey::Metadata).then_some(Do::Silence));
    let client = net.client(|_| {});
    for timeout in [Duration::ZERO, 2 * SEC] {
        let begin = Instant::now();
        let call = client.call(To::Leader("t", 0), |_| produce());
        let e = call.timeout(timeout).send().await.unwrap_err();
        assert!(e.is_timeout(), "{e}");
        assert_eq!(begin.elapsed(), timeout);
    }
}

/// Java: ConsumerNetworkClientTest.testAwaitForMetadataUpdateWithTimeout
#[tokio::test(start_paused = true)]
async fn a_metadata_refresh_can_outlast_its_waiter() {
    let net = Net::new();
    net.script(|r| (r.api == ApiKey::Metadata).then_some(Do::Silence));
    let client = net.client(|_| {});
    let start = Instant::now();
    let result = tokio::time::timeout(10 * MS, client.update_metadata(&["topic"])).await;
    assert!(result.is_err());
    assert_eq!(start.elapsed(), 10 * MS);
    assert_eq!(net.count(ApiKey::Metadata), 1);
    assert!(client.metadata().is_bootstrap());
}

async fn poll_after_seek(login: bool) {
    let net = Net::new();
    net.with(|s| {
        s.topics.insert("known".into(), 0);
        s.topics.insert("new".into(), 0);
    });
    let client = login_client(&net).await;
    client.update_metadata(&["known"]).await.unwrap();
    let reader = |topic| {
        let mut consumer = Consumer::new(client.clone(), ConsumerConfig::default()).unwrap();
        consumer.assign([(topic, 0)]).unwrap();
        consumer.seek(topic, 0, 3).unwrap();
        consumer
    };
    // This consumer shares the client but does not need any more metadata.
    let mut other = reader("known");
    assert!(tokio::time::timeout(5 * MS, other.poll()).await.is_err());
    let before = net.count(ApiKey::Fetch);
    assert!(before > 0);
    if login {
        client.close_lane(Lane::Control);
        login_answer(&net, Err(ResponseError::SaslAuthenticationFailed));
    } else {
        net.script(|r| {
            let code = ResponseError::ClusterAuthorizationFailed.code();
            (r.api == ApiKey::Metadata)
                .then(|| r.answer(&MetadataResponse::default().with_error_code(code)))
        });
    }
    let mut consumer = reader("new");
    let error = tokio::time::timeout(50 * MS, consumer.poll())
        .await
        .expect("poll waited for a leader despite a terminal metadata error")
        .unwrap_err();
    if login {
        assert!(matches!(error, Error::Login(_)), "{error}");
    } else {
        assert_eq!(
            error.code(),
            Some(ResponseError::ClusterAuthorizationFailed)
        );
    }
    assert_eq!(consumer.position("new", 0).await.unwrap(), 3);
    assert_eq!(net.count(ApiKey::Fetch), before);
    assert!(tokio::time::timeout(5 * MS, other.poll()).await.is_err());
    // The error is consumed. The next poll can fetch at the original position.
    login_answer(&net, Ok(0));
    client.update_metadata(&["new"]).await.unwrap();
    assert!(
        tokio::time::timeout(50 * MS, consumer.poll())
            .await
            .is_err()
    );
    assert!(net.count(ApiKey::Fetch) > before);
    assert_eq!(consumer.position("new", 0).await.unwrap(), 3);
}

/// Java: ConsumerNetworkClientTest.testAuthenticationExceptionPropagatedFromMetadata
#[tokio::test(start_paused = true)]
async fn a_seek_does_not_hide_a_login_failure() {
    poll_after_seek(true).await;
}

/// Java: ConsumerNetworkClientTest.testMetadataFailurePropagated
#[tokio::test(start_paused = true)]
async fn a_seek_does_not_hide_a_metadata_failure() {
    poll_after_seek(false).await;
}

async fn consumer_poll_with_metadata_error(code: ResponseError) -> Error {
    let net = Net::new();
    net.script(move |r| {
        if r.api != ApiKey::Metadata
            || !r
                .read::<MetadataRequest>()
                .topics
                .into_iter()
                .flatten()
                .any(|t| t.name.as_ref().is_some_and(|t| t.as_str() == "topic"))
        {
            return None;
        }
        let broker = MetadataResponseBroker::default()
            .with_node_id(0.into())
            .with_host(text("b0"))
            .with_port(9092);
        let topic = MetadataResponseTopic::default()
            .with_name(Some(text("topic").into()))
            .with_error_code(code.code());
        Some(
            r.answer(
                &MetadataResponse::default()
                    .with_brokers(vec![broker])
                    .with_topics(vec![topic]),
            ),
        )
    });
    let mut consumer = Consumer::new(net.client(|_| {}), ConsumerConfig::default()).unwrap();
    consumer.assign([("topic", 0)]).unwrap();
    tokio::time::timeout(SEC, consumer.poll())
        .await
        .expect("metadata error did not reach poll")
        .expect_err("poll returned records instead of an error")
}

/// Java: ConsumerNetworkClientTest.testInvalidTopicExceptionPropagatedFromMetadata
#[tokio::test(start_paused = true)]
async fn polling_reports_invalid_topics_from_metadata() {
    use kafka_client::consumer::ConsumerError;
    let e = consumer_poll_with_metadata_error(ResponseError::InvalidTopicException).await;
    assert!(
        matches!(&e, Error::Consumer(ConsumerError::InvalidTopics(topics)) if topics == &["topic"]),
        "{e}"
    );
}

/// Java: ConsumerNetworkClientTest.testTopicAuthorizationExceptionPropagatedFromMetadata
#[tokio::test(start_paused = true)]
async fn polling_reports_topic_authorization_from_metadata() {
    use kafka_client::consumer::ConsumerError;
    let e = consumer_poll_with_metadata_error(ResponseError::TopicAuthorizationFailed).await;
    assert!(
        matches!(&e, Error::Consumer(ConsumerError::TopicAuthorization(topics)) if topics == &["topic"]),
        "{e}"
    );
}

#[tokio::test]
async fn localhost_prefers_ipv4() {
    let mut system = tokio::net::lookup_host(("localhost", 0)).await.unwrap();
    let Some(ip) = system.find(|a| a.is_ipv4()).map(|a| a.ip()) else {
        return; // IPv6-only localhost.
    };
    let resolved = Tcp.resolve("localhost").await.unwrap();
    assert_eq!(resolved.first(), Some(&ip.to_string()));
    assert!(
        resolved
            .iter()
            .all(|a| a.parse::<std::net::Ipv4Addr>().is_ok())
    );

    let listener = tokio::net::TcpListener::bind((ip, 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let address = format!("localhost:{port}");
    let (_r, _w) = Tcp.connect(&address, &Socket::default()).await.unwrap();
}

/// Java: ClientUtilsTest.testResolveDnsLookup, ClientUtilsTest.testResolveUnknownHostException
#[tokio::test]
async fn names_of_the_system() {
    assert!(!Tcp.resolve("localhost").await.unwrap().is_empty());
    assert_eq!(Tcp.resolve("::1").await.unwrap(), ["::1"]);
    assert!(
        Tcp.resolve("some.invalid.hostname.foo.bar.local")
            .await
            .is_err()
    );
}

#[tokio::test(start_paused = true)]
async fn abandoned_connections_do_not_start() {
    let net = Net::new();
    let client = net.client(|_| {});
    client.update_metadata(&[]).await.unwrap();
    net.script(|r| (r.api == ApiKey::ApiVersions).then_some(Do::Silence));
    let mut connects = [(); 2].map(|_| Box::pin(client.conn(0, Lane::Group)));
    for c in &mut connects {
        assert!(futures::poll!(c).is_pending());
    }
    settle().await;
    assert_eq!(net.open(), 2);
    drop(connects);
    client.close_lane(Lane::Group);
    settle().await;
    assert_eq!(net.open(), 1);
}

#[tokio::test(start_paused = true)]
async fn dropping_the_last_subscription_stops_discovery() {
    let net = Net::new();
    net.with(|s| s.hangs.insert("b0".into()));
    let fetcher = kafka_client::fetcher::Fetcher::new(net.client(|_| {}), Default::default());
    let stream = fetcher.subscribe("topic", 0, 0);
    drop(fetcher);
    settle().await;
    assert_eq!(net.addresses().len(), 1);
    drop(stream);
    settle().await;
    assert_eq!(
        tokio::runtime::Handle::current()
            .metrics()
            .num_alive_tasks(),
        0
    );
}

/// Nobody else waits when the first one who has asked for a connection does something else (K-14).
#[tokio::test(start_paused = true)]
async fn a_connection_does_not_depend_on_who_asked_first() {
    let net = Net::new();
    let client = net.client(|_| {});
    client.update_metadata(&[]).await.unwrap();
    net.script(|r| (r.api == ApiKey::ApiVersions).then_some(Do::Silence));
    let mut first = Box::pin(client.conn(0, Lane::Group));
    assert!(futures::poll!(&mut first).is_pending());
    // From here on, nobody looks at the first one.
    let second = tokio::time::timeout(60 * SEC, client.conn(0, Lane::Group)).await;
    assert!(second.expect("it does not hang").is_err());
    assert!(first.await.is_err());
    assert_eq!(net.addresses().len(), 2);
}

/// One producer leaving cannot close the lane shared with another (K-20).
#[tokio::test(start_paused = true)]
async fn a_producer_lane_ends_after_its_last_producer() {
    let net = Net::new();
    let client = net.client(|_| {});
    client.update_metadata(&[]).await.unwrap();
    let mut owners = Vec::new();
    for _ in 0..33 {
        owners.push(
            BatchProducer::idempotent(client.clone(), KafkaCompression::None)
                .await
                .unwrap(),
        );
    }
    let lane = Lane::Produce(0);
    let conn = client.conn(0, lane).await.unwrap();
    let open = net.open();
    drop(owners.remove(0));
    settle().await;
    assert!(Arc::ptr_eq(&conn, &client.conn(0, lane).await.unwrap()));
    let reply = conn.send(&produce(), 9).unwrap();
    drop(conn);
    drop(owners.pop());
    reply.recv().await.unwrap();
    settle().await;
    assert_eq!(net.open(), open - 1);
}

/// The zero-owner dial cannot linger or take the slot of the next owner (K-20).
#[tokio::test(start_paused = true)]
async fn a_released_producer_lane_cancels_its_dial() {
    let net = Net::new();
    let client = net.client(|_| {});
    client.update_metadata(&[]).await.unwrap();
    let mut owners = Vec::new();
    for _ in 0..32 {
        owners.push(
            BatchProducer::idempotent(client.clone(), KafkaCompression::None)
                .await
                .unwrap(),
        );
    }
    let lane = Lane::Produce(0);
    let mut old = Box::pin(client.conn(0, lane));
    let open = net.open();
    net.script(|r| (r.api == ApiKey::ApiVersions).then_some(Do::Silence));
    assert!(futures::poll!(&mut old).is_pending());
    settle().await;
    assert_eq!(net.open(), open + 1);
    drop(owners.remove(0));
    net.script(|_| None);
    let replacement = BatchProducer::idempotent(client.clone(), KafkaCompression::None)
        .await
        .unwrap();
    let begin = Instant::now();
    let conn = client.conn(0, lane).await.unwrap();
    assert!(old.await.is_err());
    assert_eq!(begin.elapsed(), Duration::ZERO);
    settle().await;
    assert_eq!(net.open(), open + 1);
    assert!(Arc::ptr_eq(&conn, &client.conn(0, lane).await.unwrap()));
    drop(replacement);
}

/// A successful connection is shared even if its first caller is not polling (K-14).
#[tokio::test(start_paused = true)]
async fn an_unpolled_caller_does_not_hold_up_a_successful_connection() {
    let net = Net::new();
    let client = net.client(|_| {});
    client.update_metadata(&[]).await.unwrap();
    let handshakes = net.count(ApiKey::ApiVersions);
    let mut first = Box::pin(client.conn(0, Lane::Group));
    assert!(futures::poll!(&mut first).is_pending());
    settle().await;
    assert_eq!(net.count(ApiKey::ApiVersions), handshakes + 1);
    let second = tokio::time::timeout(SEC, client.conn(0, Lane::Group))
        .await
        .expect("the first caller is not driving the connection")
        .unwrap();
    assert!(Arc::ptr_eq(&first.await.unwrap(), &second));
    assert_eq!(net.addresses().len(), 2);
}
