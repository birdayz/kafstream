//! Logins that end after a while: new connections take over, and nobody notices (K-7 in `docs/spec`).

use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::Duration;

use futures::future::BoxFuture;
use kafka_client::client::{Client, Lane};
use kafka_client::compression::KafkaCompression;
use kafka_client::network::{Network, ReadHalf, Socket, TlsWorld, WriteHalf};
use kafka_client::producer::Producer;
use kafka_client::records::BatchBuilder;
use kafka_client::{Login, Security, Tls};
use kafka_protocol::messages::MetadataRequest;
use kafka_sim::network::Wire;
use kafka_sim::tls::{Authority, Listener, Subject};
use kafka_sim::{Cluster, Host, SaslConfig, Sim};
use tokio::time::Instant;

const MINUTE: Duration = Duration::from_secs(60);

/// Counts connections.
struct Counted(Wire, AtomicUsize);

impl Network for Counted {
    fn connect<'a>(
        &'a self,
        addr: &'a str,
        socket: &'a Socket,
    ) -> BoxFuture<'a, io::Result<(ReadHalf, WriteHalf)>> {
        self.1.fetch_add(1, Relaxed);
        self.0.connect(addr, socket)
    }

    fn random(&self) -> [u8; 24] {
        self.0.random()
    }

    fn now_ms(&self) -> i64 {
        self.0.now_ms()
    }

    fn tls(&self) -> Option<TlsWorld> {
        self.0.tls()
    }
}

async fn secured(lifetime: Duration) -> (Arc<Sim>, Arc<Counted>, Client) {
    let sim = Sim::new(1);
    sim.calm();
    let cluster = Cluster::start(sim.clone());
    cluster.create_topic("t", 1);
    cluster.set_sasl(SaslConfig {
        passwords: [("ann".into(), "secret".into())].into(),
        session_lifetime: lifetime,
        ..Default::default()
    });
    let ca = Authority::new(&sim, "ca");
    let brokers = ca.issue(&sim, &Subject::brokers());
    cluster.set_tls(&Listener::new(&brokers));
    let wire = Wire {
        sim: sim.clone(),
        host: Arc::new(Host::new("client".into())),
        cluster,
    };
    let network = Arc::new(Counted(wire, AtomicUsize::new(0)));
    let security = Security {
        tls: Some(Tls::with_ca(ca.certificate.as_bytes()).unwrap()),
        login: Some(Login::scram_sha256("ann", "secret")),
    };
    let brokers = Cluster::address();
    let client = Client::connect_on(network.clone(), &brokers, "test", security).await;
    (sim, network, client.unwrap())
}

/// Asks for a minute, and returns the longest time of a request and the number of connections.
async fn slowest(lifetime: Duration) -> (Duration, usize) {
    let (sim, network, client) = secured(lifetime).await;
    let request = MetadataRequest::default().with_topics(Some(vec![]));
    let mut slowest = Duration::ZERO;
    client.conn(0, Lane::Control).await.unwrap();
    let start = Instant::now();
    while start.elapsed() < MINUTE {
        let sent = Instant::now();
        let conn = client.conn(0, Lane::Control).await.unwrap();
        // The broker ends the connection if a request comes after the end of the login.
        let answer = conn.send(&request, 9).unwrap().recv().await;
        assert_eq!(answer.unwrap().brokers.len(), 3);
        slowest = slowest.max(sent.elapsed());
        tokio::time::sleep(Duration::from_millis(3)).await;
    }
    assert_eq!(sim.failures(), Vec::<String>::new());
    (slowest, network.1.load(Relaxed))
}

#[tokio::test(start_paused = true)]
async fn no_request_is_lost_or_late() {
    let (forever, few) = slowest(Duration::ZERO).await;
    let (second, many) = slowest(Duration::from_secs(1)).await;
    assert!(few <= 4 && many > 60, "{few} and {many} connections");
    // One more round trip would already be too long.
    let most = forever + Duration::from_micros(500);
    assert!(second <= most, "{second:?} instead of {forever:?}");
}

/// The batches of a producer stay in their order without being sent again, so also a producer without sequence numbers would
/// keep it.
#[tokio::test(start_paused = true)]
async fn a_producer_goes_on() {
    let mut slowest = Vec::new();
    for lifetime in [Duration::ZERO, Duration::from_secs(1)] {
        let (sim, network, client) = secured(lifetime).await;
        let cluster = network.0.cluster.clone();
        let p = Producer::idempotent(client, KafkaCompression::None);
        let mut p = p.await.unwrap();
        let topic: Arc<str> = "t".into();
        let send = async |n: u64, p: &mut Producer| {
            let sent = Instant::now();
            let mut b = BatchBuilder::default();
            b.push(0, None, Some(&n.to_be_bytes()));
            p.send([(&topic, 0, &mut b)]).await.unwrap();
            sent.elapsed()
        };
        send(0, &mut p).await;
        p.flush().await.unwrap();
        let (start, mut n, mut longest) = (Instant::now(), 1, Duration::ZERO);
        while start.elapsed() < MINUTE {
            longest = longest.max(send(n, &mut p).await);
            n += 1;
            // Several are on their way at the same time.
            if n.is_multiple_of(4) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
        p.flush().await.unwrap();
        let all = cluster.read("t", 0).unwrap();
        let all: Vec<_> = all.into_iter().map(|r| r.value.unwrap()).collect();
        let expected: Vec<_> = (0..n).map(|n| n.to_be_bytes().to_vec()).collect();
        assert!(all == expected, "{} of {n}", all.len());
        assert_eq!(sim.failures(), Vec::<String>::new());
        // The cluster has not refused any batch.
        assert_eq!(sim.trace().0, 0);
        slowest.push(longest);
    }
    // It waits for the answers on the old connection, and not for a new connection and a login.
    let most = slowest[0] + Duration::from_millis(3);
    assert!(slowest[1] <= most, "{slowest:?}");
}
