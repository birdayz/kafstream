//! TLS, against the simulated Kafka. From `SslTransportLayerTest`, `SslTransportTls12Tls13Test`, `SslVersionsTransportLayerTest`,
//! `SslFactoryTest` and `DefaultSslEngineFactoryTest`.

use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use futures::future::BoxFuture;
use kafka_client::conn::Conn;
use kafka_client::network::{Network, ReadHalf, Socket, TlsWorld, WriteHalf};
use kafka_client::security::TlsConfig;
use kafka_client::settings::Settings;
use kafka_client::{Client, ClientConfig, Error, Result, Security, Tls};
use kafka_protocol::messages::MetadataRequest;
use kafka_sim::network::Wire;
use kafka_sim::tls::{Authority, ClientAuth, Identity, KeyKind, Listener, Subject};
use kafka_sim::{Cluster, Host, Sim};
use rustls::version::{TLS12, TLS13};
use rustls::{CipherSuite, SupportedProtocolVersion};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

const CA1: &str = include_str!("pem/ca1.pem");
const CA2: &str = include_str!("pem/ca2.pem");
const CHAIN: &str = include_str!("pem/chain.pem");
const KEY: &str = include_str!("pem/key.pem");
const ENCRYPTED_KEY: &str = include_str!("pem/encrypted-key.pem");
const KEY_PASSWORD: &str = "key-password";

pub const BROKER: &str = "kafka-0:9092";

/// A cluster and those who issue certificates.
pub struct World {
    pub sim: Arc<Sim>,
    pub cluster: Arc<Cluster>,
    /// Of the brokers.
    pub ca: Authority,
    /// Of the clients.
    pub client_ca: Authority,
}

impl World {
    pub fn new(seed: u64) -> Self {
        let sim = Sim::new(seed);
        sim.calm();
        World {
            ca: Authority::new(&sim, "brokers"),
            client_ca: Authority::new(&sim, "clients"),
            cluster: Cluster::start(sim.clone()),
            sim,
        }
    }

    pub fn brokers(&self) -> Identity {
        self.ca.issue(&self.sim, &Subject::brokers())
    }

    fn client(&self) -> Identity {
        self.client_ca
            .issue(&self.sim, &Subject::new("client", &[]))
    }

    pub fn network(&self) -> Net {
        Net {
            wire: Wire {
                sim: self.sim.clone(),
                host: Arc::new(Host::new("client".into())),
                cluster: self.cluster.clone(),
            },
            cut: None,
            bytes: Arc::default(),
        }
    }

    async fn connect(&self, config: TlsConfig) -> Result<()> {
        self.connect_to(BROKER, config).await
    }

    async fn connect_to(&self, addr: &str, config: TlsConfig) -> Result<()> {
        let tls = Some(Tls::new(&config)?);
        let security = Security {
            tls,
            ..Default::default()
        };
        self.connect_with(addr, &security).await
    }

    pub async fn connect_set(&self, settings: Result<Security>) -> Result<()> {
        self.connect_with(BROKER, &settings?).await
    }

    pub async fn connect_with(&self, addr: &str, security: &Security) -> Result<()> {
        talk(self.network(), addr, security).await.map(drop)
    }

    pub fn trusting(&self) -> TlsConfig {
        TlsConfig {
            trusted: Some(self.ca.certificate.clone().into()),
            ..Default::default()
        }
    }

    pub fn with_certificate(&self, identity: &Identity) -> TlsConfig {
        TlsConfig {
            certificate: Some(identity.certificate.clone().into()),
            key: Some(identity.key.clone().into()),
            ..self.trusting()
        }
    }
}

pub fn config(network: Arc<dyn Network>, security: &Security) -> ClientConfig {
    ClientConfig {
        client_id: "test".into(),
        security: security.clone(),
        network,
        ..ClientConfig::new(BROKER)
    }
}

/// Connects and asks for something, because with TLS 1.3 a refusal comes late.
async fn talk(network: Net, addr: &str, security: &Security) -> Result<Conn> {
    let conn = Conn::connect(&config(Arc::new(network), security), addr).await?;
    ask(&conn).await?;
    Ok(conn)
}

pub async fn ask(conn: &Conn) -> Result<()> {
    let all = MetadataRequest::default().with_topics(None);
    let answer = conn.send(&all, 9)?.recv().await?;
    assert_eq!(answer.brokers.len(), 3);
    Ok(())
}

/// The network of the simulation, where each name leads to a broker, and which can break after some bytes.
pub struct Net {
    wire: Wire,
    cut: Option<Cut>,
    /// How many were read and written.
    bytes: Arc<[AtomicUsize; 2]>,
}

#[derive(Clone, Copy, Debug)]
struct Cut {
    after: usize,
    /// Or of those that are written.
    of_read: bool,
    /// Or it breaks with an error.
    graceful: bool,
}

impl Network for Net {
    fn connect<'a>(
        &'a self,
        addr: &'a str,
        socket: &'a Socket,
    ) -> BoxFuture<'a, io::Result<(ReadHalf, WriteHalf)>> {
        Box::pin(async move {
            let broker = Cluster::parse(addr).unwrap_or(0);
            let (r, w) = self
                .wire
                .connect(&format!("kafka-{broker}:9092"), socket)
                .await?;
            let side = |of_read| Counted {
                bytes: self.bytes.clone(),
                of_read,
                cut: self.cut.filter(|c| c.of_read == of_read),
                inner: (),
            };
            let (r, w) = (side(true).with(r), side(false).with(w));
            Ok((Box::new(r) as ReadHalf, Box::new(w) as WriteHalf))
        })
    }

    fn random(&self) -> [u8; 24] {
        self.wire.random()
    }

    fn now_ms(&self) -> i64 {
        self.wire.now_ms()
    }

    fn tls(&self) -> Option<TlsWorld> {
        self.wire.tls()
    }
}

struct Counted<T> {
    bytes: Arc<[AtomicUsize; 2]>,
    of_read: bool,
    cut: Option<Cut>,
    inner: T,
}

impl Counted<()> {
    fn with<T>(self, inner: T) -> Counted<T> {
        Counted {
            bytes: self.bytes,
            of_read: self.of_read,
            cut: self.cut,
            inner,
        }
    }
}

impl<T> Counted<T> {
    fn count(&self) -> &AtomicUsize {
        &self.bytes[usize::from(self.of_read)]
    }

    /// How many bytes are left, or what happens because there are none.
    fn left(&self) -> Result<usize, io::Result<()>> {
        let Some(cut) = self.cut else {
            return Ok(usize::MAX);
        };
        match cut.after - self.count().load(Relaxed).min(cut.after) {
            0 if cut.graceful => Err(Ok(())),
            0 => Err(Err(io::ErrorKind::ConnectionReset.into())),
            left => Ok(left),
        }
    }
}

impl AsyncRead for Counted<ReadHalf> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let left = match self.left() {
            Ok(left) => left,
            Err(end) => return Poll::Ready(end),
        };
        let mut part = buf.take(left);
        let result = Pin::new(&mut self.inner).poll_read(cx, &mut part);
        let filled = part.filled().len();
        // Safe code only: `take` has an own cursor, and what it has filled is initialized.
        let new = part.filled().to_vec();
        buf.put_slice(&new);
        self.count().fetch_add(filled, Relaxed);
        result
    }
}

impl AsyncWrite for Counted<WriteHalf> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let left = match self.left() {
            Ok(left) => left.min(buf.len()),
            Err(_) => return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into())),
        };
        let result = Pin::new(&mut self.inner).poll_write(cx, &buf[..left]);
        if let Poll::Ready(Ok(n)) = result {
            self.count().fetch_add(n, Relaxed);
        }
        result
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

pub fn run<T>(test: impl AsyncFnOnce() -> T) -> T {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .rng_seed(tokio::runtime::RngSeed::from_bytes(b"security"))
        .build()
        .unwrap();
    runtime.block_on(test())
}

/// Once with TLS 1.2, and once with 1.3.
fn each_version(test: impl AsyncFn(World, &'static [&'static SupportedProtocolVersion])) {
    const ONLY: [&[&SupportedProtocolVersion]; 2] = [&[&TLS12], &[&TLS13]];
    for versions in ONLY {
        run(async || test(World::new(1), versions).await);
    }
}

/// It does not help to try again, and the error says why.
#[track_caller]
pub fn refused<T>(result: Result<T>, why: &str) {
    match result {
        Err(e @ Error::Login(_)) if e.to_string().contains(why) => assert!(!e.is_retriable()),
        Err(e) => panic!("not because of {why:?}, but {e:?}"),
        Ok(_) => panic!("it was not refused"),
    }
}

#[track_caller]
pub fn wrong_setting<T>(result: Result<T>, why: &str) {
    match result {
        Err(e @ Error::Config(_)) if e.to_string().contains(why) => {}
        Err(e) => panic!("not because of {why:?}, but {e:?}"),
        Ok(_) => panic!("it was accepted"),
    }
}

/// As in a properties file.
pub fn settings(all: &[(&str, &str)]) -> Result<Security> {
    let mut all = Settings::from_iter(all.iter().copied());
    let security = Security::from_settings(&mut all)?;
    all.finish()?;
    Ok(security)
}

/// Java: SslTransportLayerTest.testValidEndpointIdentificationSanDns, SslTransportLayerTest.testValidEndpointIdentificationSanIp
#[test]
fn a_certificate_names_hosts_and_addresses() {
    each_version(async |world, versions| {
        let identity = world.ca.issue(
            &world.sim,
            &Subject::new("server", &["broker.example.com", "127.0.0.1", "::1"]),
        );
        world.cluster.set_tls(&Listener {
            versions,
            ..Listener::new(&identity)
        });
        for addr in ["broker.example.com:9092", "127.0.0.1:9092", "[::1]:9092"] {
            world.connect_to(addr, world.trusting()).await.unwrap();
        }
    });
}

/// Java: SslTransportLayerTest.testValidEndpointIdentificationCN
#[test]
fn the_common_name_counts_if_there_is_no_other() {
    each_version(async |world, versions| {
        for (common_name, hosts, addr, ok) in [
            ("localhost", &[][..], "localhost:9092", true),
            ("LocalHost", &[], "localhost:9092", true),
            ("*.example.com", &[], "b1.example.com:9092", true),
            ("*.example.com", &[], "a.b1.example.com:9092", false),
            ("other", &[], "localhost:9092", false),
            ("localhost", &["other"], "localhost:9092", false),
            // An address is only in the list.
            ("127.0.0.1", &[], "127.0.0.1:9092", false),
        ] {
            let identity = world
                .ca
                .issue(&world.sim, &Subject::new(common_name, hosts));
            world.cluster.set_tls(&Listener {
                versions,
                ..Listener::new(&identity)
            });
            let result = world.connect_to(addr, world.trusting()).await;
            match ok {
                true => result.unwrap(),
                false => refused(result, "not valid for name"),
            }
        }
    });
}

/// Java: SslTransportLayerTest.testEndpointIdentificationNoReverseLookup, SslTransportLayerTest.testInvalidEndpointIdentification
#[test]
fn a_wrong_name_is_refused() {
    each_version(async |world, versions| {
        let identity = world
            .ca
            .issue(&world.sim, &Subject::new("server", &["localhost"]));
        world.cluster.set_tls(&Listener {
            versions,
            ..Listener::new(&identity)
        });
        for addr in ["127.0.0.1:9092", "nothost:9092"] {
            refused(
                world.connect_to(addr, world.trusting()).await,
                "not valid for name",
            );
        }
    });
}

/// Java: SslTransportLayerTest.testEndpointIdentificationDisabled
#[test]
fn the_check_of_the_name_can_be_switched_off() {
    each_version(async |world, versions| {
        let identity = world
            .ca
            .issue(&world.sim, &Subject::new("server", &["notahost"]));
        world.cluster.set_tls(&Listener {
            versions,
            ..Listener::new(&identity)
        });
        let with = |algorithm: &str| {
            settings(&[
                ("security.protocol", "SSL"),
                ("ssl.truststore.certificates", &world.ca.certificate),
                ("ssl.endpoint.identification.algorithm", algorithm),
            ])
        };
        world.connect_set(with("")).await.unwrap();
        refused(world.connect_set(with("HTTPS")).await, "not valid for name");
        wrong_setting(world.connect_set(with("none")).await, "https or empty");
        // Still nobody else can say to be the broker.
        let stranger = Authority::new(&world.sim, "somebody");
        let identity = stranger.issue(&world.sim, &Subject::brokers());
        world.cluster.set_tls(&Listener::new(&identity));
        refused(world.connect_set(with("")).await, "ssl.truststore.location");
    });
}

#[test]
fn certificates_of_strangers_and_old_ones_are_refused() {
    each_version(async |world, versions| {
        let day = 24 * 3600;
        let issue = |valid| {
            let subject = Subject {
                valid,
                ..Subject::brokers()
            };
            world.ca.issue(&world.sim, &subject)
        };
        for (identity, why) in [
            (issue((-day, day)), ""),
            (issue((-2 * day, -day)), "expired"),
            (issue((day, 2 * day)), "not valid yet"),
            (
                world.client_ca.issue(&world.sim, &Subject::brokers()),
                "Nobody that we trust",
            ),
            (
                Identity::self_signed(&world.sim, &Subject::brokers()),
                "Nobody that we trust",
            ),
        ] {
            world.cluster.set_tls(&Listener {
                versions,
                ..Listener::new(&identity)
            });
            let result = world.connect(world.trusting()).await;
            match why {
                "" => result.unwrap(),
                why => refused(result, why),
            }
        }
        // It was good for a while.
        let identity = issue((-day, day));
        world.cluster.set_tls(&Listener {
            versions,
            ..Listener::new(&identity)
        });
        tokio::time::sleep(std::time::Duration::from_secs(2 * day as u64)).await;
        refused(world.connect(world.trusting()).await, "expired");
    });
}

/// In Java, a store of those that we trust often has the certificate of the broker itself.
#[test]
fn the_certificate_of_the_broker_itself_can_be_trusted() {
    each_version(async |world, versions| {
        let day = 24 * 3600;
        for (valid, why) in [((-day, day), ""), ((-2 * day, -day), "expired")] {
            let subject = Subject {
                valid,
                ..Subject::brokers()
            };
            for identity in [
                Identity::self_signed(&world.sim, &subject),
                world.client_ca.issue(&world.sim, &subject),
            ] {
                world.cluster.set_tls(&Listener {
                    versions,
                    ..Listener::new(&identity)
                });
                let config = TlsConfig {
                    trusted: Some(identity.certificate.clone().into()),
                    ..Default::default()
                };
                let result = world.connect(config.clone()).await;
                match why {
                    "" => {
                        result.unwrap();
                        refused(
                            world.connect_to("other:9092", config).await,
                            "not valid for name",
                        );
                    }
                    why => refused(result, why),
                }
            }
        }
    });
}

/// Java: SslTransportLayerTest.testClientAuthenticationRequiredValidProvided, SslTransportLayerTest.testClientAuthenticationRequiredUntrustedProvided, SslTransportLayerTest.testClientAuthenticationRequiredNotProvided, SslTransportLayerTest.testClientAuthenticationDisabledUntrustedProvided, SslTransportLayerTest.testClientAuthenticationDisabledNotProvided, SslTransportLayerTest.testClientAuthenticationRequestedValidProvided, SslTransportLayerTest.testClientAuthenticationRequestedNotProvided
#[test]
fn brokers_can_want_a_certificate_of_the_client() {
    each_version(async |world, versions| {
        let brokers = world.brokers();
        let trusted = world.with_certificate(&world.client());
        let stranger = Authority::new(&world.sim, "somebody");
        let stranger = stranger.issue(&world.sim, &Subject::new("client", &[]));
        let untrusted = world.with_certificate(&stranger);
        let none = world.trusting();
        let ca = world.client_ca.certificate.as_str();
        for (client_auth, config, ok) in [
            (ClientAuth::Required(ca), &trusted, true),
            (ClientAuth::Required(ca), &untrusted, false),
            (ClientAuth::Required(ca), &none, false),
            (ClientAuth::None, &trusted, true),
            (ClientAuth::None, &untrusted, true),
            (ClientAuth::None, &none, true),
            (ClientAuth::Requested(ca), &trusted, true),
            (ClientAuth::Requested(ca), &none, true),
        ] {
            world.cluster.set_tls(&Listener {
                client_auth,
                versions,
                ..Listener::new(&brokers)
            });
            let result = world.connect(config.clone()).await;
            match ok {
                true => result.unwrap(),
                false => refused(result, "certificate"),
            }
        }
    });
}

/// The refusal gets through, and is not only a connection that has ended.
///
/// Java: SslTransportLayerTest.testPeerNotifiedOfHandshakeFailure, SslTransportLayerTest.testPeerNotifiedOfHandshakeFailureWithClientSideDelay
#[test]
fn a_client_gets_to_know_why_it_is_refused() {
    each_version(async |world, versions| {
        let brokers = world.brokers();
        world.cluster.set_tls(&Listener {
            client_auth: ClientAuth::Required(&world.client_ca.certificate),
            versions,
            ..Listener::new(&brokers)
        });
        for _ in 0..50 {
            refused(
                world.connect(world.trusting()).await,
                "The broker wants a certificate from us",
            );
        }
    });
}

/// Java: SslTransportLayerTest.testECKeyPair
#[test]
fn all_kinds_of_keys() {
    each_version(async |world, versions| {
        for key in [KeyKind::Ec, KeyKind::Rsa, KeyKind::Ed25519] {
            let with = |subject| Subject { key, ..subject };
            let brokers = world.ca.issue(&world.sim, &with(Subject::brokers()));
            let client = Subject::new("client", &[]);
            let client = world.client_ca.issue(&world.sim, &with(client));
            world.cluster.set_tls(&Listener {
                client_auth: ClientAuth::Required(&world.client_ca.certificate),
                versions,
                ..Listener::new(&brokers)
            });
            world
                .connect(world.with_certificate(&client))
                .await
                .unwrap();
        }
    });
}

/// Each version of the client with each of the broker.
///
/// Java: SslVersionsTransportLayerTest.testTlsDefaults, SslTransportLayerTest.testTlsDefaults
#[test]
fn versions_of_both_sides() {
    run(async || {
        let world = World::new(1);
        let brokers = world.brokers();
        for (versions, theirs) in [
            (&[&TLS12][..], &["TLSv1.2"][..]),
            (&[&TLS13], &["TLSv1.3"]),
            (&[&TLS12, &TLS13], &["TLSv1.2", "TLSv1.3"]),
        ] {
            world.cluster.set_tls(&Listener {
                versions,
                ..Listener::new(&brokers)
            });
            for (protocol, enabled, ours) in [
                ("TLSv1.2", "TLSv1.2", &["TLSv1.2"][..]),
                ("TLSv1.3", "TLSv1.3", &["TLSv1.3"]),
                ("TLSv1.3", "TLSv1.2", &["TLSv1.2"]),
                ("TLSv1.3", "TLSv1.2,TLSv1.3", &["TLSv1.2", "TLSv1.3"]),
                ("", "", &["TLSv1.2", "TLSv1.3"]),
                ("", "TLSv1.1, TLSv1.2", &["TLSv1.2"]),
                // Never something newer than `ssl.protocol`.
                ("TLSv1.2", "TLSv1.2,TLSv1.3", &["TLSv1.2"]),
            ] {
                let security = settings(&[
                    ("security.protocol", "SSL"),
                    ("ssl.truststore.certificates", &world.ca.certificate),
                    ("ssl.protocol", protocol),
                    ("ssl.enabled.protocols", enabled),
                ]);
                let result = world.connect_set(security).await;
                match ours.iter().any(|v| theirs.contains(v)) {
                    true => result.unwrap(),
                    false => refused(result, "none of our TLS versions"),
                }
            }
        }
        for (protocol, enabled, why) in [
            ("TLSv1.2", "TLSv1.3", "leave no version"),
            ("TLSv1.3", "TLSv1.1", "leave no version"),
            ("TLSv1.1", "", "leave no version"),
            ("TLSv1.4", "", "ssl.protocol has \"TLSv1.4\""),
            ("", "tls", "ssl.enabled.protocols has \"tls\""),
        ] {
            let security = settings(&[
                ("security.protocol", "SSL"),
                ("ssl.truststore.certificates", &world.ca.certificate),
                ("ssl.protocol", protocol),
                ("ssl.enabled.protocols", enabled),
            ]);
            wrong_setting(world.connect_set(security).await, why);
        }
    });
}

/// Java: SslTransportLayerTest.testUnsupportedCiphers, SslTransportTls12Tls13Test.testCiphersSuiteForTls12FailsForTls13, SslTransportTls12Tls13Test.testCiphersSuiteFailForServerTls12ClientTls13, SslTransportTls12Tls13Test.testCiphersSuiteForTls13, SslTransportTls12Tls13Test.testCiphersSuiteForTls12
#[test]
fn cipher_suites_of_both_sides() {
    const OLD: &str = "TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384";
    const OTHER: &str = "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256";
    const NEW: &str = "TLS_AES_128_GCM_SHA256";
    run(async || {
        let world = World::new(1);
        let subject = Subject {
            key: KeyKind::Rsa,
            ..Subject::brokers()
        };
        let brokers = world.ca.issue(&world.sim, &subject);
        let old = CipherSuite::TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384;
        let new = CipherSuite::TLS13_AES_128_GCM_SHA256;
        let both: &[&SupportedProtocolVersion] = &[&TLS12, &TLS13];
        for (versions, suite, enabled, suites, ok) in [
            (both, new, "TLSv1.3", NEW, true),
            (both, new, "TLSv1.2,TLSv1.3", NEW, true),
            (both, old, "TLSv1.2,TLSv1.3", OLD, true),
            (both, old, "TLSv1.2,TLSv1.3", OTHER, false),
            (&[&TLS12], old, "TLSv1.3", NEW, false),
        ] {
            world.cluster.set_tls(&Listener {
                versions,
                cipher_suites: &[suite],
                ..Listener::new(&brokers)
            });
            let security = settings(&[
                ("security.protocol", "SSL"),
                ("ssl.truststore.certificates", &world.ca.certificate),
                ("ssl.enabled.protocols", enabled),
                ("ssl.cipher.suites", suites),
            ]);
            let result = world.connect_set(security).await;
            match ok {
                true => result.unwrap(),
                false => refused(result, "none of our TLS versions and cipher suites"),
            }
        }
        for (enabled, suites, why) in [
            ("TLSv1.3", OLD, "TLS versions and cipher suites"),
            ("", "TLS_RSA_WITH_AES_128_CBC_SHA", NEW),
        ] {
            let security = settings(&[
                ("security.protocol", "SSL"),
                ("ssl.truststore.certificates", &world.ca.certificate),
                ("ssl.enabled.protocols", enabled),
                ("ssl.cipher.suites", suites),
            ]);
            wrong_setting(world.connect_set(security).await, why);
        }
    });
}

/// A broker without TLS, and a client without it.
#[test]
fn only_one_side_with_tls() {
    run(async || {
        let world = World::new(1);
        // It reads a wrong length and ends the connection, which could also have another reason.
        let e = world.connect(world.trusting()).await.unwrap_err();
        assert!(e.to_string().contains("may not speak TLS"), "{e}");
        assert!(e.is_retriable());
        let brokers = world.brokers();
        world.cluster.set_tls(&Listener::new(&brokers));
        assert!(
            world
                .connect_with(BROKER, &Security::default())
                .await
                .is_err()
        );
    });
}

/// Wherever the connection breaks during the handshake, it is worth another attempt.
///
/// Java: SslTransportLayerTest.testIOExceptionsDuringHandshakeRead, SslTransportLayerTest.testIOExceptionsDuringHandshakeWrite, SslTransportLayerTest.testUngracefulRemoteCloseDuringHandshakeRead, SslTransportLayerTest.testUngracefulRemoteCloseDuringHandshakeWrite, SslTransportLayerTest.testGracefulRemoteCloseDuringHandshakeRead, SslTransportLayerTest.testGracefulRemoteCloseDuringHandshakeWrite
#[test]
fn a_handshake_that_breaks_is_tried_again() {
    each_version(async |world, versions| {
        let brokers = world.brokers();
        world.cluster.set_tls(&Listener {
            client_auth: ClientAuth::Required(&world.client_ca.certificate),
            versions,
            ..Listener::new(&brokers)
        });
        let tls = Tls::new(&world.with_certificate(&world.client())).unwrap();
        let security = Security {
            tls: Some(tls),
            ..Default::default()
        };
        let whole = world.network();
        let bytes = whole.bytes.clone();
        let conn = talk(whole, BROKER, &security).await.unwrap();
        // Without the goodbye at the end.
        let bytes = [0, 1].map(|n| bytes[n].load(Relaxed));
        drop(conn);
        for of_read in [true, false] {
            let all = bytes[usize::from(of_read)];
            assert!(all > 500, "{all}");
            for graceful in [true, false] {
                for after in (0..all).step_by(13) {
                    let cut = Cut {
                        after,
                        of_read,
                        graceful,
                    };
                    let network = Net {
                        cut: Some(cut),
                        ..world.network()
                    };
                    let result = talk(network, BROKER, &security).await;
                    let e = result
                        .err()
                        .unwrap_or_else(|| panic!("{cut:?} has no effect"));
                    assert!(e.is_retriable(), "{cut:?}: {e:?}");
                }
            }
        }
    });
}

/// Requests that were written before the end are all worked on, and the broker hears that it is the end.
#[test]
fn an_end_without_a_goodbye_is_only_a_broken_connection() {
    each_version(async |world, versions| {
        let brokers = world.brokers();
        world.cluster.set_tls(&Listener {
            versions,
            ..Listener::new(&brokers)
        });
        let security = Security {
            tls: Some(Tls::new(&world.trusting()).unwrap()),
            ..Default::default()
        };
        let conn = talk(world.network(), BROKER, &security).await.unwrap();
        // The broker is gone, so there is no `close_notify`.
        world.cluster.stop_broker(0);
        let e = ask(&conn).await.unwrap_err();
        assert!(e.is_retriable(), "{e:?}");
        assert!(conn.is_closed());
    });
}

/// New connections see another certificate, and old ones stay.
///
/// Java: SslTransportLayerTest.testServerKeystoreDynamicUpdate, SslTransportLayerTest.testServerKeystoreDynamicUpdateWithNewSubjectAltName, SslTransportLayerTest.testServerTruststoreDynamicUpdate
#[test]
fn brokers_change_their_certificates() {
    each_version(async |world, versions| {
        let brokers = world.brokers();
        world.cluster.set_tls(&Listener {
            versions,
            ..Listener::new(&brokers)
        });
        let security = Security {
            tls: Some(Tls::new(&world.trusting()).unwrap()),
            ..Default::default()
        };
        let old = talk(world.network(), BROKER, &security).await.unwrap();

        let new_ca = Authority::new(&world.sim, "new");
        let hosts = ["kafka-0", "*.example.com"];
        let new = new_ca.issue(&world.sim, &Subject::new("server", &hosts));
        world.cluster.set_tls(&Listener {
            versions,
            ..Listener::new(&new)
        });
        refused(
            world.connect(world.trusting()).await,
            "Nobody that we trust",
        );
        let trusting = TlsConfig {
            trusted: Some(new_ca.certificate.clone().into()),
            ..Default::default()
        };
        world.connect(trusting.clone()).await.unwrap();
        world
            .connect_to("b7.example.com:9092", trusting.clone())
            .await
            .unwrap();
        ask(&old).await.unwrap();

        // The same for those that brokers trust.
        let client = world.client();
        let with_certificate = |client: &Identity| TlsConfig {
            certificate: Some(client.certificate.clone().into()),
            key: Some(client.key.clone().into()),
            ..trusting.clone()
        };
        world.cluster.set_tls(&Listener {
            client_auth: ClientAuth::Required(&new_ca.certificate),
            versions,
            ..Listener::new(&new)
        });
        refused(
            world.connect(with_certificate(&client)).await,
            "certificate",
        );
        let client = new_ca.issue(&world.sim, &Subject::new("client", &[]));
        world.connect(with_certificate(&client)).await.unwrap();
        ask(&old).await.unwrap();
    });
}

/// Files are read as they are, so a test needs some.
pub struct TempFile(std::path::PathBuf);

impl TempFile {
    pub fn new(text: &str) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let n = NEXT.fetch_add(1, Relaxed);
        let name = format!("kafka-client-{}-{n}.pem", std::process::id());
        let path = std::env::temp_dir().join(name);
        std::fs::write(&path, text).unwrap();
        TempFile(path)
    }

    pub fn path(&self) -> &str {
        self.0.to_str().unwrap()
    }
}

impl Drop for TempFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// A broker that has the certificate of the test, and wants one of the client from the same authority.
async fn with_pem(all: &[(&str, &str)]) -> Result<()> {
    let world = World::new(1);
    let brokers = Identity::from_pem(CHAIN, KEY);
    world.cluster.set_tls(&Listener {
        client_auth: ClientAuth::Required(CA1),
        ..Listener::new(&brokers)
    });
    let security = settings(&[&[("security.protocol", "SSL")], all].concat())?;
    world.connect_with("localhost:9092", &security).await
}

/// Java: DefaultSslEngineFactoryTest.testPemKeyStoreConfigNoPassword, DefaultSslEngineFactoryTest.testPemKeyStoreConfigWithKeyPassword, DefaultSslEngineFactoryTest.testTrailingNewLines, DefaultSslEngineFactoryTest.testLeadingNewLines, DefaultSslEngineFactoryTest.testCarriageReturnLineFeed, SslFactoryTest.testSslFactoryConfiguration
#[test]
fn certificates_and_keys_as_text() {
    run(async || {
        for (key, password) in [
            (KEY.to_string(), ""),
            (ENCRYPTED_KEY.to_string(), KEY_PASSWORD),
            (format!("{ENCRYPTED_KEY}\n\n"), KEY_PASSWORD),
            (format!("\n\n{ENCRYPTED_KEY}"), KEY_PASSWORD),
            (ENCRYPTED_KEY.replace('\n', "\r\n"), KEY_PASSWORD),
        ] {
            with_pem(&[
                ("ssl.keystore.type", "PEM"),
                ("ssl.keystore.key", &key),
                ("ssl.keystore.certificate.chain", CHAIN),
                ("ssl.key.password", password),
                ("ssl.truststore.type", "PEM"),
                ("ssl.truststore.certificates", CA1),
            ])
            .await
            .unwrap();
        }
    });
}

/// Java: DefaultSslEngineFactoryTest.testPemKeyStoreFileNoKeyPassword, DefaultSslEngineFactoryTest.testPemKeyStoreFileWithKeyPassword, DefaultSslEngineFactoryTest.testPemTrustStoreFile, SslTransportLayerTest.testPemFiles, SslTransportLayerTest.testPemFilesWithoutClientKeyPassword
#[test]
fn certificates_and_keys_in_files() {
    run(async || {
        let trusted = TempFile::new(CA1);
        for (key, password) in [(KEY, ""), (ENCRYPTED_KEY, KEY_PASSWORD)] {
            let store = TempFile::new(&format!("{key}\n{CHAIN}"));
            with_pem(&[
                ("ssl.keystore.location", store.path()),
                ("ssl.key.password", password),
                ("ssl.truststore.location", trusted.path()),
            ])
            .await
            .unwrap();
        }
    });
}

/// Java: DefaultSslEngineFactoryTest.testPemTrustStoreConfigWithOneCert, DefaultSslEngineFactoryTest.testPemTrustStoreConfigWithMultipleCerts
#[test]
fn several_authorities_can_be_trusted() {
    run(async || {
        let own = [
            ("ssl.keystore.key", KEY),
            ("ssl.keystore.certificate.chain", CHAIN),
        ];
        for (trusted, ok) in [
            (CA1.to_string(), true),
            (CA2.to_string(), false),
            (format!("{CA1}\n{CA2}"), true),
            (format!("{CA2}\n{CA1}"), true),
        ] {
            let all = [own[0], own[1], ("ssl.truststore.certificates", &*trusted)];
            let result = with_pem(&all).await;
            match ok {
                true => result.unwrap(),
                false => refused(result, "Nobody that we trust"),
            }
        }
    });
}

/// The combinations that `DefaultSslEngineFactory` refuses, and what is wrong in the files.
///
/// Java: SslTransportLayerTest.testInvalidKeyPassword
#[test]
fn wrong_certificates_and_keys_are_explained() {
    run(async || {
        let trusted = ("ssl.truststore.certificates", CA1);
        let chain = ("ssl.keystore.certificate.chain", CHAIN);
        let not_pem = TempFile::new("\u{0}");
        let two = format!("{KEY}\n{KEY}");
        let store = TempFile::new(&format!("{KEY}\n{CHAIN}"));
        for (all, why) in [
            (
                &[
                    trusted,
                    chain,
                    ("ssl.keystore.key", ENCRYPTED_KEY),
                    ("ssl.key.password", "wrong"),
                ][..],
                "the password of the private key is wrong",
            ),
            (
                &[trusted, chain, ("ssl.keystore.key", ENCRYPTED_KEY)],
                "there is no password for it",
            ),
            (
                &[
                    trusted,
                    chain,
                    ("ssl.keystore.key", KEY),
                    ("ssl.key.password", "x"),
                ],
                "the key is not encrypted",
            ),
            (&[trusted, chain], "but not ssl.keystore.key"),
            (
                &[trusted, ("ssl.keystore.key", KEY)],
                "but not ssl.keystore.certificate.chain",
            ),
            (
                &[
                    trusted,
                    chain,
                    ("ssl.keystore.key", KEY),
                    ("ssl.keystore.location", store.path()),
                ],
                "there are both",
            ),
            (
                &[trusted, chain, ("ssl.keystore.key", &two)],
                "there are 2 private keys",
            ),
            (
                &[
                    trusted,
                    ("ssl.keystore.certificate.chain", CA2),
                    ("ssl.keystore.key", KEY),
                ],
                "our certificate and its private key",
            ),
            (&[("ssl.truststore.certificates", KEY)], "no certificate"),
            (
                &[("ssl.truststore.location", not_pem.path())],
                "no certificate",
            ),
            (
                &[("ssl.truststore.location", "/not/there.pem")],
                "ssl.truststore.location /not/there.pem",
            ),
            (
                &[trusted, ("ssl.truststore.type", "JKS")],
                "only PEM is supported",
            ),
            (
                &[trusted, ("ssl.truststore.password", "x")],
                "ssl.truststore.password is not for PEM",
            ),
        ] {
            wrong_setting(with_pem(all).await, why);
        }
        wrong_setting(
            settings(&[("ssl.engine.factory.class", "com.example.Factory")]),
            "Tls::custom",
        );
        wrong_setting(
            settings(&[("ssl.truststore.locaton", "x")]),
            "ssl.truststore.locaton",
        );
    });
}

/// Random numbers, keys, certificates and the clock all come from the seed, so each byte is the same (K-18).
#[test]
fn the_same_seed_does_the_same_with_tls() {
    let once = |seed| {
        run(async || {
            let world = World::new(seed);
            let brokers = world.brokers();
            let client = world.with_certificate(&world.client());
            let mut out = Vec::new();
            for versions in [&[&TLS12][..], &[&TLS13]] {
                world.cluster.set_tls(&Listener {
                    client_auth: ClientAuth::Required(&world.client_ca.certificate),
                    versions,
                    ..Listener::new(&brokers)
                });
                let network = Arc::new(world.network());
                let security = Security {
                    tls: Some(Tls::new(&client).unwrap()),
                    ..Default::default()
                };
                let client = Client::new(config(network.clone(), &security)).unwrap();
                client.update_metadata(&[]).await.unwrap();
                // The second one goes on with the session of the first.
                for lane in [client.own_lane(), client.own_lane()] {
                    ask(&client.conn(0, lane).await.unwrap()).await.unwrap();
                }
                out.push(network.bytes[0].load(Relaxed));
            }
            (world.sim.trace(), out)
        })
    };
    let first = once(7);
    assert_eq!(first, once(7));
    assert_ne!(first.0, once(8).0);
}

#[test]
fn the_broker_hears_which_host_is_meant() {
    #[derive(Debug)]
    struct Names(Mutex<Vec<Option<String>>>, Arc<rustls::sign::CertifiedKey>);
    impl rustls::server::ResolvesServerCert for Names {
        fn resolve(
            &self,
            hello: rustls::server::ClientHello<'_>,
        ) -> Option<Arc<rustls::sign::CertifiedKey>> {
            let name = hello.server_name().map(String::from);
            self.0.lock().unwrap().push(name);
            Some(self.1.clone())
        }
    }
    run(async || {
        let world = World::new(1);
        let subject = Subject::new("server", &["b1.example.com", "127.0.0.1"]);
        let identity = world.ca.issue(&world.sim, &subject);
        let names = Arc::new(Names(Mutex::default(), identity.certified_key(&world.sim)));
        let mut config = (*Listener::new(&identity).config(&world.sim)).clone();
        config.cert_resolver = names.clone();
        world.cluster.set_tls_config(Arc::new(config));
        for addr in ["b1.example.com:9092", "127.0.0.1:9092"] {
            world.connect_to(addr, world.trusting()).await.unwrap();
        }
        // An address is not a name.
        assert_eq!(
            *names.0.lock().unwrap(),
            [Some("b1.example.com".into()), None]
        );
    });
}
