//! Brokers that answer with what a test has written down, like the `MockClient` of the Java tests. They speak the real
//! protocol on connections in memory, so with simulated time a test does the same in each run.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io;
use std::sync::Arc;
use std::time::Duration;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use futures::future::BoxFuture;
use kafka_client::admin::Admin;
use kafka_client::network::{Network, ReadHalf, Socket, WriteHalf};
use kafka_client::{Client, ClientConfig};
use kafka_protocol::messages::api_versions_response::ApiVersion;
use kafka_protocol::messages::find_coordinator_response::Coordinator;
use kafka_protocol::messages::metadata_response::{
    MetadataResponseBroker, MetadataResponsePartition, MetadataResponseTopic,
};
use kafka_protocol::messages::{
    ApiKey, ApiVersionsResponse, BrokerId, FindCoordinatorRequest, FindCoordinatorResponse,
    MetadataRequest, MetadataResponse, RequestHeader, ResponseHeader, TopicName,
};
use kafka_protocol::protocol::{Decodable, Encodable, HeaderVersion, Request, StrBytes};
use parking_lot::Mutex;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use uuid::Uuid;

/// What a broker does with a request.
pub enum Action<T> {
    Reply(T),
    /// The connection breaks.
    Disconnect,
    /// No answer ever comes.
    Silent,
}

/// The bytes of the request and the broker that got it.
type Script = Box<dyn FnMut(i32, i16, Bytes) -> Action<Bytes> + Send>;

pub struct State {
    pub brokers: BTreeSet<i32>,
    pub controller: i32,
    pub transaction_v2: bool,
    /// The leader of each partition.
    pub topics: BTreeMap<String, Vec<i32>>,
    /// Of groups and transactional IDs, broker 0 if not named.
    pub coordinators: BTreeMap<String, i32>,
    /// Instead of all versions that there are. `None` for an API that the brokers do not have.
    versions: BTreeMap<i16, Option<(i16, i16)>>,
    scripts: BTreeMap<i16, VecDeque<Script>>,
    seen: Vec<(i32, i16, i16)>,
    /// The metadata requests that name topics: the client's own ones name none.
    lookups: usize,
    /// Requests that no script was there for.
    unexpected: Vec<(i32, i16)>,
}

#[derive(Clone)]
pub struct Mock(Arc<Mutex<State>>);

fn str_bytes(s: &str) -> StrBytes {
    StrBytes::from_string(s.to_string())
}

pub fn topic_id(topic: &str) -> Uuid {
    let sum = topic
        .bytes()
        .fold(1u128, |sum, b| sum * 257 + u128::from(b));
    Uuid::from_u128(sum)
}

fn encode<R: Encodable + HeaderVersion>(correlation: i32, version: i16, response: &R) -> Bytes {
    let mut frame = BytesMut::new();
    frame.put_i32(0);
    ResponseHeader::default()
        .with_correlation_id(correlation)
        .encode(&mut frame, R::header_version(version))
        .expect("a header");
    response.encode(&mut frame, version).expect("a response");
    let len = (frame.len() - 4) as i32;
    frame[..4].copy_from_slice(&len.to_be_bytes());
    frame.freeze()
}

impl State {
    pub(super) fn api_versions(&self) -> ApiVersionsResponse {
        let keys = ApiKey::iter().filter_map(|key| {
            let all = key.valid_versions();
            let (min, max) = match self.versions.get(&(key as i16)) {
                Some(None) => return None,
                Some(Some(versions)) => *versions,
                None => (all.min, all.max),
            };
            Some(
                ApiVersion::default()
                    .with_api_key(key as i16)
                    .with_min_version(min)
                    .with_max_version(max),
            )
        });
        let response = ApiVersionsResponse::default().with_api_keys(keys.collect());
        if !self.transaction_v2 {
            return response;
        }
        use kafka_protocol::messages::api_versions_response::FinalizedFeatureKey;
        let feature = FinalizedFeatureKey::default()
            .with_name(str_bytes("transaction.version"))
            .with_min_version_level(2)
            .with_max_version_level(2);
        response
            .with_finalized_features_epoch(1)
            .with_finalized_features(vec![feature])
    }

    pub fn metadata(&self, request: &MetadataRequest) -> MetadataResponse {
        let brokers = self.brokers.iter().map(|&id| {
            MetadataResponseBroker::default()
                .with_node_id(BrokerId(id))
                .with_host(str_bytes(&format!("broker{id}")))
                .with_port(9092)
        });
        let topic = |name: &str, leaders: &[i32]| {
            let partitions = leaders.iter().enumerate().map(|(p, &leader)| {
                MetadataResponsePartition::default()
                    .with_partition_index(p as i32)
                    .with_leader_id(BrokerId(leader))
                    .with_replica_nodes(vec![BrokerId(leader)])
                    .with_isr_nodes(vec![BrokerId(leader)])
            });
            MetadataResponseTopic::default()
                .with_name(Some(TopicName(str_bytes(name))))
                .with_topic_id(topic_id(name))
                .with_partitions(partitions.collect())
        };
        let unknown = |name: Option<&str>, id: Uuid, code: i16| {
            MetadataResponseTopic::default()
                .with_name(name.map(|n| TopicName(str_bytes(n))))
                .with_topic_id(id)
                .with_error_code(code)
        };
        let topics = match &request.topics {
            None => self.topics.iter().map(|(n, l)| topic(n, l)).collect(),
            Some(asked) => asked
                .iter()
                .map(|t| match &t.name {
                    Some(name) => match self.topics.get(name.0.as_str()) {
                        Some(leaders) => topic(&name.0, leaders),
                        // UNKNOWN_TOPIC_OR_PARTITION
                        None => unknown(Some(&name.0), Uuid::nil(), 3),
                    },
                    None => {
                        let mut all = self.topics.iter();
                        match all.find(|(name, _)| topic_id(name) == t.topic_id) {
                            Some((name, leaders)) => topic(name, leaders),
                            // UNKNOWN_TOPIC_ID
                            None => unknown(None, t.topic_id, 100),
                        }
                    }
                })
                .collect(),
        };
        MetadataResponse::default()
            .with_brokers(brokers.collect())
            .with_controller_id(BrokerId(self.controller))
            .with_cluster_id(Some(str_bytes("mock")))
            .with_topics(topics)
    }

    fn coordinator(
        &self,
        request: &FindCoordinatorRequest,
        version: i16,
    ) -> FindCoordinatorResponse {
        let of = |key: &str| self.coordinators.get(key).copied().unwrap_or(0);
        if version < 4 {
            let id = of(&request.key);
            return FindCoordinatorResponse::default()
                .with_node_id(BrokerId(id))
                .with_host(str_bytes(&format!("broker{id}")))
                .with_port(9092);
        }
        let coordinators = request.coordinator_keys.iter().map(|key| {
            let id = of(key);
            Coordinator::default()
                .with_key(key.clone())
                .with_node_id(BrokerId(id))
                .with_host(str_bytes(&format!("broker{id}")))
                .with_port(9092)
        });
        FindCoordinatorResponse::default().with_coordinators(coordinators.collect())
    }

    /// What happens without a script.
    fn answer(
        &mut self,
        broker: i32,
        id: i32,
        mut frame: Bytes,
        api: ApiKey,
        version: i16,
    ) -> Action<Bytes> {
        match api {
            ApiKey::ApiVersions => Action::Reply(encode(id, version.min(4), &self.api_versions())),
            ApiKey::Metadata => {
                let request = MetadataRequest::decode(&mut frame, version).expect("metadata");
                if request.topics.as_ref().is_some_and(|t| !t.is_empty()) {
                    self.lookups += 1;
                }
                Action::Reply(encode(id, version, &self.metadata(&request)))
            }
            ApiKey::FindCoordinator => {
                let request =
                    FindCoordinatorRequest::decode(&mut frame, version).expect("a lookup");
                Action::Reply(encode(id, version, &self.coordinator(&request, version)))
            }
            _ => {
                self.unexpected.push((broker, api as i16));
                Action::Disconnect
            }
        }
    }
}

impl Mock {
    fn answer(&self, broker: i32, mut frame: Bytes) -> Action<Bytes> {
        let key = (&frame[..2]).get_i16();
        let version = (&frame[2..4]).get_i16();
        let api = ApiKey::try_from(key).expect("an API");
        let header = RequestHeader::decode(&mut frame, api.request_header_version(version))
            .expect("a request header");
        let id = header.correlation_id;
        let script = {
            let mut state = self.0.lock();
            if api != ApiKey::ApiVersions {
                state.seen.push((broker, key, version));
            }
            state.scripts.get_mut(&key).and_then(VecDeque::pop_front)
        };
        // Without the lock, so that a script can change the brokers.
        let Some(mut script) = script else {
            return self.0.lock().answer(broker, id, frame, api, version);
        };
        match script(broker, version, frame) {
            Action::Reply(body) => {
                let mut reply = BytesMut::new();
                ResponseHeader::default()
                    .with_correlation_id(id)
                    .encode(&mut reply, api.response_header_version(version))
                    .expect("a header");
                reply.put(body);
                let mut framed = BytesMut::new();
                framed.put_i32(reply.len() as i32);
                framed.put(reply);
                Action::Reply(framed.freeze())
            }
            other => other,
        }
    }
}

struct Wire(Mock);

impl Network for Wire {
    fn random(&self) -> [u8; 24] {
        [7; 24]
    }

    fn now_ms(&self) -> i64 {
        0
    }

    fn connect<'a>(
        &'a self,
        addr: &'a str,
        _: &'a Socket,
    ) -> BoxFuture<'a, io::Result<(ReadHalf, WriteHalf)>> {
        Box::pin(async move {
            let broker: i32 = addr
                .strip_prefix("broker")
                .and_then(|a| a.split(':').next()?.parse().ok())
                .ok_or(io::ErrorKind::AddrNotAvailable)?;
            tokio::time::sleep(Duration::from_millis(1)).await;
            if !self.0.0.lock().brokers.contains(&broker) {
                return Err(io::ErrorKind::ConnectionRefused.into());
            }
            let (near, far) = tokio::io::duplex(1 << 16);
            tokio::spawn(serve(self.0.clone(), broker, far));
            let (read, write) = tokio::io::split(near);
            Ok((Box::new(read) as ReadHalf, Box::new(write) as WriteHalf))
        })
    }
}

async fn serve(mock: Mock, broker: i32, mut stream: tokio::io::DuplexStream) {
    loop {
        let Ok(len) = stream.read_i32().await else {
            return;
        };
        let mut frame = vec![0; len as usize];
        if stream.read_exact(&mut frame).await.is_err() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
        let action = mock.answer(broker, frame.into());
        match action {
            Action::Reply(reply) => {
                if stream.write_all(&reply).await.is_err() {
                    return;
                }
            }
            Action::Disconnect => return,
            Action::Silent => {}
        }
    }
}

impl Mock {
    /// Three brokers, of which broker 0 is the controller.
    pub fn new() -> Self {
        Mock(Arc::new(Mutex::new(State {
            brokers: BTreeSet::from([0, 1, 2]),
            controller: 0,
            transaction_v2: false,
            topics: BTreeMap::new(),
            coordinators: BTreeMap::new(),
            versions: BTreeMap::new(),
            scripts: BTreeMap::new(),
            seen: Vec::new(),
            lookups: 0,
            unexpected: Vec::new(),
        })))
    }

    pub fn state(&self) -> parking_lot::MutexGuard<'_, State> {
        self.0.lock()
    }

    pub fn client(&self) -> Client {
        self.client_with(|_| {})
    }

    /// A client with other settings.
    pub fn client_with(&self, change: impl FnOnce(&mut ClientConfig)) -> Client {
        let mut config = ClientConfig {
            bootstrap_servers: vec!["broker0:9092".to_string()],
            network: Arc::new(Wire(self.clone())),
            ..Default::default()
        };
        change(&mut config);
        Client::new(config).expect("a client")
    }

    /// One metadata lookup for topic a, with independent topic and partition errors.
    pub fn lookup_errors(&self, topic_error: i16, partition_error: i16) {
        let state = self.clone();
        self.on::<MetadataRequest>(move |_, request| {
            let mut reply = state.state().metadata(&request);
            assert_eq!(reply.topics.len(), 1);
            let topic = &mut reply.topics[0];
            assert_eq!(topic.name, Some(super::topic("a")));
            topic.error_code = topic_error;
            for partition in &mut topic.partitions {
                partition.error_code = partition_error;
            }
            reply
        });
    }

    pub fn admin(&self) -> Admin {
        Admin::new(self.client())
    }

    fn script<R: Request>(&self, script: Script) {
        let mut state = self.0.lock();
        state.scripts.entry(R::KEY).or_default().push_back(script);
    }

    /// What the next request of this kind does, after those that are already written down.
    pub fn act<R>(&self, mut act: impl FnMut(i32, i16, R) -> Action<R::Response> + Send + 'static)
    where
        R: Request,
        R::Response: Encodable,
    {
        self.script::<R>(Box::new(move |broker, version, mut body| {
            let request = R::decode(&mut body, version).expect("a request");
            match act(broker, version, request) {
                Action::Reply(response) => {
                    let mut bytes = BytesMut::new();
                    response.encode(&mut bytes, version).expect("a response");
                    Action::Reply(bytes.freeze())
                }
                Action::Disconnect => Action::Disconnect,
                Action::Silent => Action::Silent,
            }
        }));
    }

    /// The answer to the next request of this kind.
    pub fn on<R>(&self, mut answer: impl FnMut(i32, R) -> R::Response + Send + 'static)
    where
        R: Request,
        R::Response: Encodable,
    {
        self.act::<R>(move |broker, _, request| Action::Reply(answer(broker, request)));
    }

    pub fn disconnect<R>(&self)
    where
        R: Request,
        R::Response: Encodable,
    {
        self.act::<R>(|_, _, _| Action::Disconnect);
    }

    pub fn silent<R>(&self)
    where
        R: Request,
        R::Response: Encodable,
    {
        self.act::<R>(|_, _, _| Action::Silent);
    }

    /// The brokers have these versions of an API.
    pub fn versions<R: Request>(&self, min: i16, max: i16) {
        self.0.lock().versions.insert(R::KEY, Some((min, max)));
    }

    pub fn without<R: Request>(&self) {
        self.0.lock().versions.insert(R::KEY, None);
    }

    /// The brokers that got requests of this kind, in order.
    pub fn seen<R: Request>(&self) -> Vec<i32> {
        let state = self.0.lock();
        let seen = state.seen.iter().filter(|(_, key, _)| *key == R::KEY);
        seen.map(|(broker, ..)| *broker).collect()
    }

    /// How often the leaders of topics were looked up.
    pub fn lookups(&self) -> usize {
        self.0.lock().lookups
    }

    /// Every request had a script, and every script a request.
    #[track_caller]
    pub fn done(&self) {
        let state = self.0.lock();
        assert_eq!(
            state.unexpected,
            [],
            "requests without a script (broker, API)"
        );
        let left: Vec<i16> = state
            .scripts
            .iter()
            .filter(|(_, s)| !s.is_empty())
            .map(|(key, _)| *key)
            .collect();
        assert_eq!(left, [] as [i16; 0], "scripts without a request (API)");
    }
}
