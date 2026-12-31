//! TLS that can be repeated from a seed: random numbers, keys, certificates and the time of day (K-18).

use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use aws_lc_rs::agreement::{self, PrivateKey, UnparsedPublicKey};
use fastrand::Rng;
use kafka_client::network::TlsWorld;
use rcgen::{
    BasicConstraints, CertificateParams, DistinguishedName, DnType, IsCa, Issuer, KeyPair,
    KeyUsagePurpose,
};
use rustls::crypto::{
    ActiveKeyExchange, CryptoProvider, GetRandomFailed, SecureRandom, SharedSecret,
    SupportedKxGroup,
};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, UnixTime};
use rustls::server::{NoClientAuth, WebPkiClientVerifier};
use rustls::sign::CertifiedKey;
use rustls::time_provider::TimeProvider;
use rustls::{Error, NamedGroup, RootCertStore, ServerConfig, SupportedProtocolVersion};
use time::OffsetDateTime;
use tokio::time::Instant;

use crate::Sim;
use crate::sim::EPOCH;

/// Random numbers that everybody can guess who knows the seed.
struct Seeded(Mutex<Rng>);

impl Seeded {
    fn bytes(&self, out: &mut [u8]) {
        self.0
            .lock()
            .expect("no panics while it is locked")
            .fill(out);
    }
}

impl fmt::Debug for Seeded {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Seeded")
    }
}

impl SecureRandom for Seeded {
    fn fill(&self, out: &mut [u8]) -> Result<(), GetRandomFailed> {
        self.bytes(out);
        Ok(())
    }
}

/// X25519 with a private key from the seed.
#[derive(Debug)]
struct Exchange(&'static Seeded);

impl SupportedKxGroup for Exchange {
    fn start(&self) -> Result<Box<dyn ActiveKeyExchange>, Error> {
        let mut private = [0; 32];
        self.0.bytes(&mut private);
        let failed = |_| Error::General("X25519".into());
        let private = PrivateKey::from_private_key(&agreement::X25519, &private)
            .map_err(|_| Error::General("X25519".into()))?;
        let public = private.compute_public_key().map_err(failed)?;
        Ok(Box::new(Started { private, public }))
    }

    fn name(&self) -> NamedGroup {
        NamedGroup::X25519
    }
}

struct Started {
    private: PrivateKey,
    public: agreement::PublicKey,
}

impl ActiveKeyExchange for Started {
    fn complete(self: Box<Self>, peer: &[u8]) -> Result<SharedSecret, Error> {
        let peer = UnparsedPublicKey::new(&agreement::X25519, peer);
        let failed = Error::PeerMisbehaved(rustls::PeerMisbehaved::InvalidKeyShare);
        agreement::agree(&self.private, peer, failed, |secret| Ok(secret.into()))
    }

    fn pub_key(&self) -> &[u8] {
        self.public.as_ref()
    }

    fn group(&self) -> NamedGroup {
        NamedGroup::X25519
    }
}

#[derive(Debug)]
struct Clock(Instant);

impl TimeProvider for Clock {
    fn current_time(&self) -> Option<UnixTime> {
        let now = Duration::from_secs(EPOCH as u64) + self.0.elapsed();
        Some(UnixTime::since_unix_epoch(now))
    }
}

pub(crate) fn world(sim: &Sim) -> TlsWorld {
    let rng = Rng::with_seed(sim.dice().u64(..));
    // rustls wants them to live forever. These are some bytes for each run that uses TLS.
    let random: &'static Seeded = Box::leak(Box::new(Seeded(Mutex::new(rng))));
    let exchange: &'static Exchange = Box::leak(Box::new(Exchange(random)));
    let provider = CryptoProvider {
        kx_groups: vec![exchange],
        secure_random: random,
        ..rustls::crypto::aws_lc_rs::default_provider()
    };
    TlsWorld {
        provider: Arc::new(provider),
        time: Arc::new(Clock(sim.start())),
    }
}

/// Only signatures with Ed25519 are the same each time. The others have random numbers of their own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyKind {
    Ed25519,
    Ec,
    Rsa,
}

/// What is in a certificate.
#[derive(Debug, Clone)]
pub struct Subject {
    pub common_name: String,
    /// Names and addresses of hosts.
    pub hosts: Vec<String>,
    /// From when to when it is valid, in seconds after the beginning of the run.
    pub valid: (i64, i64),
    pub key: KeyKind,
}

impl Subject {
    pub fn new(common_name: &str, hosts: &[&str]) -> Self {
        const YEAR: i64 = 365 * 24 * 3600;
        Subject {
            common_name: common_name.into(),
            hosts: hosts.iter().map(|h| h.to_string()).collect(),
            valid: (-YEAR, YEAR),
            key: KeyKind::Ed25519,
        }
    }

    /// The simulated brokers, with all of their names.
    pub fn brokers() -> Self {
        Self::new("kafka", &["kafka-0", "kafka-1", "kafka-2"])
    }

    fn params(&self) -> CertificateParams {
        let mut params = CertificateParams::new(self.hosts.clone()).expect("names of hosts");
        let mut name = DistinguishedName::new();
        name.push(DnType::CommonName, self.common_name.as_str());
        params.distinguished_name = name;
        let time = |t| OffsetDateTime::from_unix_timestamp(EPOCH + t).expect("a date");
        (params.not_before, params.not_after) = (time(self.valid.0), time(self.valid.1));
        params
    }

    fn key(&self, sim: &Sim) -> KeyPair {
        let made = match self.key {
            KeyKind::Ed25519 => {
                // The beginning of a private key in PKCS#8.
                let mut der =
                    b"\x30\x2e\x02\x01\x00\x30\x05\x06\x03\x2b\x65\x70\x04\x22\x04\x20".to_vec();
                let mut seed = [0; 32];
                sim.dice().fill(&mut seed);
                der.extend(seed);
                KeyPair::try_from(&PrivatePkcs8KeyDer::from(der))
            }
            KeyKind::Ec => KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256),
            KeyKind::Rsa => KeyPair::generate_for(&rcgen::PKCS_RSA_SHA256),
        };
        made.expect("a valid key")
    }
}

/// A certificate with its private key, in PEM format.
#[derive(Clone)]
pub struct Identity {
    pub certificate: String,
    pub key: String,
    chain: Vec<CertificateDer<'static>>,
    private: Vec<u8>,
}

impl Identity {
    fn new(certificate: &rcgen::Certificate, key: &KeyPair) -> Self {
        Identity {
            certificate: certificate.pem(),
            key: key.serialize_pem(),
            chain: vec![certificate.der().clone()],
            private: key.serialize_der(),
        }
    }

    pub fn from_pem(certificates: &str, key: &str) -> Self {
        let chain = CertificateDer::pem_slice_iter(certificates.as_bytes());
        let private = PrivatePkcs8KeyDer::from_pem_slice(key.as_bytes());
        Identity {
            certificate: certificates.into(),
            key: key.into(),
            chain: chain.map(|c| c.expect("PEM")).collect(),
            private: private.expect("PEM").secret_pkcs8_der().to_vec(),
        }
    }

    fn private_key(&self) -> PrivateKeyDer<'static> {
        PrivatePkcs8KeyDer::from(self.private.clone()).into()
    }

    /// For a configuration of rustls of one's own.
    pub fn certified_key(&self, sim: &Sim) -> Arc<CertifiedKey> {
        let key =
            CertifiedKey::from_der(self.chain.clone(), self.private_key(), &sim.tls().provider);
        Arc::new(key.expect("a certificate with its key"))
    }

    /// A certificate that nobody else has signed.
    pub fn self_signed(sim: &Sim, subject: &Subject) -> Self {
        let key = subject.key(sim);
        let certificate = subject.params().self_signed(&key);
        Self::new(&certificate.expect("a valid certificate"), &key)
    }
}

/// Issues certificates.
pub struct Authority {
    issuer: Issuer<'static, KeyPair>,
    /// Its own certificate, for those who trust it.
    pub certificate: String,
}

impl Authority {
    pub fn new(sim: &Sim, name: &str) -> Self {
        Self::with(sim, &Subject::new(name, &[]))
    }

    pub fn with(sim: &Sim, subject: &Subject) -> Self {
        let (mut params, key) = (subject.params(), subject.key(sim));
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.key_usages = vec![
            KeyUsagePurpose::KeyCertSign,
            KeyUsagePurpose::DigitalSignature,
        ];
        let certificate = params.self_signed(&key).expect("a valid certificate");
        Authority {
            certificate: certificate.pem(),
            issuer: Issuer::new(params, key),
        }
    }

    pub fn issue(&self, sim: &Sim, subject: &Subject) -> Identity {
        let key = subject.key(sim);
        let certificate = subject.params().signed_by(&key, &self.issuer);
        Identity::new(&certificate.expect("a valid certificate"), &key)
    }
}

/// Whether brokers want a certificate from clients (`ssl.client.auth`).
#[derive(Default)]
pub enum ClientAuth<'a> {
    #[default]
    None,
    /// From one of these authorities, if there is one.
    Requested(&'a str),
    Required(&'a str),
}

/// How brokers speak TLS.
pub struct Listener<'a> {
    pub identity: &'a Identity,
    pub client_auth: ClientAuth<'a>,
    pub versions: &'a [&'static SupportedProtocolVersion],
    /// With the names of rustls. Empty: all.
    pub cipher_suites: &'a [rustls::CipherSuite],
}

impl<'a> Listener<'a> {
    pub fn new(identity: &'a Identity) -> Self {
        Listener {
            identity,
            client_auth: ClientAuth::None,
            versions: rustls::ALL_VERSIONS,
            cipher_suites: &[],
        }
    }

    pub fn config(&self, sim: &Sim) -> Arc<ServerConfig> {
        let world = sim.tls();
        let mut provider = (*world.provider).clone();
        if !self.cipher_suites.is_empty() {
            let suites = &mut provider.cipher_suites;
            suites.retain(|s| self.cipher_suites.contains(&s.suite()));
        }
        let provider = Arc::new(provider);
        let verifier = |pem: &str| {
            let mut roots = RootCertStore::empty();
            for certificate in CertificateDer::pem_slice_iter(pem.as_bytes()) {
                roots.add(certificate.expect("PEM")).expect("a certificate");
            }
            WebPkiClientVerifier::builder_with_provider(roots.into(), provider.clone())
        };
        let verifier = match self.client_auth {
            ClientAuth::None => Arc::new(NoClientAuth),
            ClientAuth::Requested(pem) => {
                let some = verifier(pem).allow_unauthenticated().build();
                some.expect("an authority")
            }
            ClientAuth::Required(pem) => verifier(pem).build().expect("an authority"),
        };
        let config = ServerConfig::builder_with_details(provider, world.time.clone())
            .with_protocol_versions(self.versions)
            .expect("a version with a cipher suite")
            .with_client_cert_verifier(verifier)
            .with_single_cert(self.identity.chain.clone(), self.identity.private_key());
        Arc::new(config.expect("a certificate with its key"))
    }
}
