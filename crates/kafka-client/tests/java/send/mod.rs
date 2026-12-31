//! The producer for single records, against the simulated Kafka.

mod cold;
mod java;
mod life;
mod order;
mod pace;

use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, ready};
use std::time::Duration;

use bytes::{Buf, BytesMut};
use futures::future::BoxFuture;
use kafka_client::network::{Network, ReadHalf, Socket, TlsWorld, WriteHalf};
use kafka_client::send::{Acks, Producer, ProducerConfig, Record, Sent};
use kafka_client::{Client, ClientConfig, Error, Result};
use kafka_protocol::error::ResponseError as E;
use kafka_protocol::messages::{ApiKey, RequestKind};
use kafka_sim::faults::answers::Frame;
use kafka_sim::faults::{Fault, Faults, Faulty, Happens, Rule, What, Which};
use kafka_sim::network::Wire;
use kafka_sim::{Cluster, Era, Host, Sim};
use tokio::io::AsyncWrite;
use tokio::time::{Instant, sleep, timeout};

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

fn secs(n: u64) -> Duration {
    Duration::from_secs(n)
}

/// The nth request of this kind.
fn nth(n: u32, api: ApiKey, happens: Happens) -> Fault {
    rule(0, api, Which::Nth(n), happens)
}

/// All requests of this kind that are sent in this time.
fn between(from: u32, to: u32, api: ApiKey, happens: Happens) -> Fault {
    let which = Which::Some {
        percent: 100,
        ms: to - from,
    };
    rule(from, api, which, happens)
}

fn all(api: ApiKey, happens: Happens) -> Fault {
    between(0, u32::MAX, api, happens)
}

fn rule(at: u32, api: ApiKey, which: Which, happens: Happens) -> Fault {
    let what = What::Request(Rule {
        client: None,
        api: Some(api as i16),
        which,
        happens,
    });
    Fault { at, what }
}

/// A request that was sent to a broker.
#[derive(Debug, Clone)]
struct Asked {
    at: Instant,
    version: i16,
    body: RequestKind,
}

type All = Arc<Mutex<Vec<Asked>>>;

/// A network that remembers all requests.
struct Spy {
    inner: Faulty,
    asked: All,
}

impl Network for Spy {
    fn connect<'a>(
        &'a self,
        addr: &'a str,
        socket: &'a Socket,
    ) -> BoxFuture<'a, io::Result<(ReadHalf, WriteHalf)>> {
        Box::pin(async move {
            let (r, w) = self.inner.connect(addr, socket).await?;
            let w = Listening {
                inner: w,
                bytes: BytesMut::new(),
                asked: self.asked.clone(),
            };
            Ok((r, Box::new(w) as WriteHalf))
        })
    }

    fn random(&self) -> [u8; 24] {
        self.inner.random()
    }

    fn now_ms(&self) -> i64 {
        self.inner.now_ms()
    }

    fn tls(&self) -> Option<TlsWorld> {
        self.inner.tls()
    }
}

struct Listening {
    inner: WriteHalf,
    /// What does not make a whole request yet.
    bytes: BytesMut,
    asked: All,
}

impl AsyncWrite for Listening {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let n = ready!(Pin::new(&mut self.inner).poll_write(cx, buf))?;
        let me = &mut *self;
        me.bytes.extend_from_slice(&buf[..n]);
        while let Some(len) = me.bytes.first_chunk::<4>() {
            let len = i32::from_be_bytes(*len) as usize;
            if me.bytes.len() < len + 4 {
                break;
            }
            me.bytes.advance(4);
            let frame = me.bytes.split_to(len).freeze();
            let (head, body) = Frame::request(frame).expect("a request that can be read");
            me.asked.lock().unwrap().push(Asked {
                at: Instant::now(),
                version: head.version,
                body,
            });
        }
        Poll::Ready(Ok(n))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

struct World {
    sim: Arc<Sim>,
    cluster: Arc<Cluster>,
    host: Arc<Host>,
    faults: Arc<Faults>,
    asked: All,
    /// So many there were before the first client.
    tasks: usize,
}

impl World {
    /// A client that has not talked to anybody yet.
    fn client_with(&self, change: impl FnOnce(&mut ClientConfig)) -> Client {
        let wire = Wire {
            sim: self.sim.clone(),
            host: self.host.clone(),
            cluster: self.cluster.clone(),
        };
        let network = Spy {
            inner: Faulty {
                inner: Arc::new(wire),
                faults: self.faults.clone(),
                client: 0,
                buffer: 1 << 20,
                clock: 0,
            },
            asked: self.asked.clone(),
        };
        let mut config = ClientConfig {
            client_id: "test".into(),
            network: Arc::new(network),
            ..ClientConfig::new(&Cluster::address())
        };
        change(&mut config);
        Client::new(config).unwrap()
    }

    fn client(&self) -> Client {
        self.client_with(|_| {})
    }

    /// With a client of its own, which ends with it.
    fn producer(&self, config: ProducerConfig) -> Producer {
        Producer::new(self.client(), config).unwrap()
    }

    /// All requests of this kind until now.
    fn asked(&self, api: ApiKey) -> Vec<Asked> {
        let all = self.asked.lock().unwrap();
        let of = |a: &&Asked| kind(&a.body) == api;
        all.iter().filter(of).cloned().collect()
    }

    fn count(&self, api: ApiKey) -> usize {
        self.asked(api).len()
    }

    /// The committed records of a partition.
    fn values(&self, topic: &str, partition: i32) -> Vec<String> {
        let text = |v: Option<&[u8]>| String::from_utf8(v.unwrap().to_vec()).unwrap();
        let read = |r: kafka_client::records::Record<'_>| text(r.value);
        self.cluster.records(topic, partition, read).unwrap()
    }

    /// Of all partitions, sorted.
    fn all_values(&self, topic: &str) -> Vec<String> {
        let partitions = 0..self.cluster.partitions(topic);
        let mut all: Vec<_> = partitions.flat_map(|p| self.values(topic, p)).collect();
        all.sort();
        all
    }

    /// Everybody who had a client or a producer has dropped it, and nothing is left of them.
    async fn nothing_is_left(&self) {
        // Some of it may still be on its way.
        sleep(secs(32)).await;
        assert_eq!(self.faults.open(), 0, "connections");
        let tasks = tokio::runtime::Handle::current().metrics();
        assert_eq!(tasks.num_alive_tasks(), self.tasks, "tasks");
    }
}

fn kind(body: &RequestKind) -> ApiKey {
    match body {
        RequestKind::Produce(_) => ApiKey::Produce,
        RequestKind::Metadata(_) => ApiKey::Metadata,
        RequestKind::FindCoordinator(_) => ApiKey::FindCoordinator,
        RequestKind::InitProducerId(_) => ApiKey::InitProducerId,
        RequestKind::AddPartitionsToTxn(_) => ApiKey::AddPartitionsToTxn,
        RequestKind::AddOffsetsToTxn(_) => ApiKey::AddOffsetsToTxn,
        RequestKind::TxnOffsetCommit(_) => ApiKey::TxnOffsetCommit,
        RequestKind::EndTxn(_) => ApiKey::EndTxn,
        _ => ApiKey::ApiVersions,
    }
}

/// Runs in simulated time. The cluster has `t` with two partitions.
fn run_in<T>(
    seed: u64,
    calm: bool,
    era: Era,
    faults: &[Fault],
    test: impl AsyncFnOnce(&World) -> T,
) -> T {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .rng_seed(tokio::runtime::RngSeed::from_bytes(&seed.to_be_bytes()))
        .build()
        .unwrap();
    let result = runtime.block_on(async {
        let sim = Sim::new(seed);
        if calm {
            sim.calm();
        }
        let cluster = Cluster::start_in(sim.clone(), era);
        cluster.create_topic("t", 2);
        let log = sim.clone();
        let faults = Faults::new(
            seed,
            faults,
            move |what| log.log(format_args!("{what}")),
            |_, _| {},
        );
        let world = World {
            sim,
            cluster,
            host: Arc::new(Host::new("client".into())),
            faults: Arc::new(faults),
            asked: All::default(),
            tasks: tokio::runtime::Handle::current()
                .metrics()
                .num_alive_tasks(),
        };
        let result = timeout(secs(3600), test(&world)).await;
        let result = result.expect("nobody waits for ever");
        assert_eq!(world.sim.failures(), Vec::<String>::new());
        result
    });
    runtime.shutdown_background();
    result
}

fn run(faults: &[Fault], test: impl AsyncFnOnce(&World)) {
    run_in(1, true, Era::default(), faults, test);
}

/// The ways to write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    /// `acks=0`
    NoAnswer,
    /// `acks=1`
    Leader,
    /// `acks=all`, and nothing else.
    Plain,
    Idempotent,
    /// Transactions before Kafka 4.
    V1,
    V2,
}

const MODES: [Mode; 6] = [
    Mode::NoAnswer,
    Mode::Leader,
    Mode::Plain,
    Mode::Idempotent,
    Mode::V1,
    Mode::V2,
];

impl Mode {
    fn is_transactional(self) -> bool {
        matches!(self, Mode::V1 | Mode::V2)
    }

    fn config(self) -> ProducerConfig {
        let acks = match self {
            Mode::NoAnswer => Acks::None,
            Mode::Leader => Acks::Leader,
            _ => Acks::All,
        };
        ProducerConfig {
            acks,
            enable_idempotence: (self == Mode::Plain).then_some(false),
            transactional_id: self.is_transactional().then(|| "id".into()),
            ..Default::default()
        }
    }

    /// A producer that can send, in a transaction if it has them.
    async fn start(self, world: &World, config: ProducerConfig) -> Producer {
        world.cluster.set_transaction_v2(self == Mode::V2);
        let producer = world.producer(config);
        if self.is_transactional() {
            producer.init_transactions().await.unwrap();
            producer.begin().await.unwrap();
        }
        producer
    }

    /// Everything until here counts now.
    async fn end(self, producer: &Producer) {
        if self.is_transactional() {
            producer.commit().await.unwrap();
            producer.begin().await.unwrap();
        } else {
            producer.flush().await;
        }
    }
}

fn to(partition: i32, value: &str) -> Record<'_> {
    Record::new("t").partition(partition).value(value)
}

/// Stops waiting after so many polls. `None` if it was not done by then.
async fn give_up_after<T>(polls: usize, f: impl Future<Output = T>) -> Option<T> {
    let mut f = std::pin::pin!(f);
    let mut left = polls;
    std::future::poll_fn(|cx| {
        if left == 0 {
            return Poll::Ready(None);
        }
        left -= 1;
        match f.as_mut().poll(cx) {
            Poll::Ready(v) => Poll::Ready(Some(v)),
            Poll::Pending if left == 0 => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    })
    .await
}

fn is_expired<T>(result: Result<T>) -> bool {
    matches!(result, Err(Error::Expired(_)))
}

fn is_state<T>(result: Result<T>) -> bool {
    matches!(result, Err(Error::State(_)))
}

fn code<T>(result: Result<T>) -> Option<E> {
    result.err()?.code()
}
