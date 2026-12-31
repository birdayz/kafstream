//! Encrypted connections: what `ssl.*` says in Java, as a configuration of rustls.

use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};

use parking_lot::Mutex;
use rustls::client::WebPkiServerVerifier;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::server::ParsedCertificate;
use rustls::time_provider::DefaultTimeProvider;
use rustls::{
    AlertDescription, CertificateError, ClientConfig, DigitallySignedStruct, InvalidMessage,
    RootCertStore, SignatureScheme, SupportedProtocolVersion,
};
use tokio::io::{AsyncRead, ReadBuf};
use x509_cert::der::{Decode, asn1};
use x509_cert::ext::pkix::{SubjectAltName, name::GeneralName};

use super::pem;
use crate::network::{ReadHalf, TlsWorld, WriteHalf};
use crate::{Error, Result};

/// Encrypted connections. The certificate of the broker is always checked, and also its name if nobody has switched that off.
#[derive(Clone)]
pub struct Tls {
    config: Arc<ClientConfig>,
    /// To make it again with other random numbers and another clock. Not for [`Tls::custom`].
    recipe: Option<Arc<Recipe>>,
}

/// Everything that can be said about TLS, with the defaults of Java. Certificates and keys are in PEM format.
#[derive(Clone)]
pub struct TlsConfig {
    /// Whom we trust: authorities, or certificates of brokers themselves. Without it, whom the operating system trusts.
    pub trusted: Option<Vec<u8>>,
    /// Our own certificate, with those between it and the authority, for brokers that want one (mTLS).
    pub certificate: Option<Vec<u8>>,
    /// The private key of `certificate`: PKCS#8, also with a password, PKCS#1 or SEC1.
    pub key: Option<Vec<u8>>,
    pub key_password: Option<String>,
    /// Whether the certificate of a broker has to be for the name that we connect to
    /// (`ssl.endpoint.identification.algorithm`). Without it, everybody with a certificate that we trust can say to be
    /// the broker.
    pub check_name: bool,
    pub versions: Vec<TlsVersion>,
    /// The allowed ones with their names in Java and OpenSSL's TLS 1.3, the best first. Empty: all that are safe.
    pub cipher_suites: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TlsVersion {
    V1_2,
    V1_3,
}

impl Default for TlsConfig {
    fn default() -> Self {
        TlsConfig {
            trusted: None,
            certificate: None,
            key: None,
            key_password: None,
            check_name: true,
            versions: vec![TlsVersion::V1_2, TlsVersion::V1_3],
            cipher_suites: Vec::new(),
        }
    }
}

impl Tls {
    pub fn new(config: &TlsConfig) -> Result<Self> {
        let recipe = Recipe::new(config)?;
        // Not the default of the process, which others may have set or not.
        let real = TlsWorld {
            provider: Arc::new(rustls::crypto::aws_lc_rs::default_provider()),
            time: Arc::new(DefaultTimeProvider),
        };
        Ok(Tls {
            config: Arc::new(recipe.make(&real)?),
            recipe: Some(Arc::new(recipe)),
        })
    }

    /// Trusts whom the operating system trusts.
    pub fn system() -> Result<Self> {
        Self::new(&TlsConfig::default())
    }

    /// Trusts these certificates only, in PEM format.
    pub fn with_ca(pem: &[u8]) -> Result<Self> {
        Self::new(&TlsConfig {
            trusted: Some(pem.to_vec()),
            ..Default::default()
        })
    }

    /// The same, and shows a certificate of its own. The broker can take that as the login (mTLS).
    pub fn with_ca_and_certificate(ca: &[u8], certificate: &[u8], key: &[u8]) -> Result<Self> {
        Self::new(&TlsConfig {
            trusted: Some(ca.to_vec()),
            certificate: Some(certificate.to_vec()),
            key: Some(key.to_vec()),
            ..Default::default()
        })
    }

    /// For everything else.
    pub fn custom(config: Arc<ClientConfig>) -> Self {
        Tls {
            config,
            recipe: None,
        }
    }

    /// For other clients that should trust the same.
    pub fn config(&self) -> &Arc<ClientConfig> {
        &self.config
    }

    /// The one for a network that has its own random numbers.
    pub(super) fn within(&self, world: Option<TlsWorld>) -> Result<Arc<ClientConfig>> {
        match (world, &self.recipe) {
            (Some(world), Some(recipe)) => Ok(Arc::new(recipe.make(&world)?)),
            _ => Ok(self.config.clone()),
        }
    }
}

struct Recipe {
    roots: Arc<RootCertStore>,
    /// The same certificates. If one of them is that of the broker, nobody has to vouch for it.
    trusted: Vec<CertificateDer<'static>>,
    own: Option<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)>,
    check_name: bool,
    versions: Vec<&'static SupportedProtocolVersion>,
    cipher_suites: Vec<String>,
}

impl Recipe {
    fn new(config: &TlsConfig) -> Result<Self> {
        let mut roots = RootCertStore::empty();
        let trusted = match &config.trusted {
            Some(pem) => {
                let all = pem::certificates(pem)?;
                for certificate in &all {
                    let added = roots.add(certificate.clone());
                    added.map_err(|e| wrong(format!("a certificate to trust is invalid: {e}")))?;
                }
                all
            }
            None => {
                let found = rustls_native_certs::load_native_certs();
                roots.add_parsable_certificates(found.certs);
                if roots.is_empty() {
                    return Err(wrong(format!(
                        "the operating system has no certificates to trust: {:?}",
                        found.errors
                    )));
                }
                Vec::new()
            }
        };
        let own = match (&config.certificate, &config.key) {
            (Some(certificate), Some(key)) => Some((
                pem::certificates(certificate)?,
                pem::private_key(key, config.key_password.as_deref())?,
            )),
            (None, None) => None,
            (Some(_), None) => return Err(wrong("there is a certificate, but no private key")),
            (None, Some(_)) => return Err(wrong("there is a private key, but no certificate")),
        };
        let version = |v: &TlsVersion| match v {
            TlsVersion::V1_2 => &rustls::version::TLS12,
            TlsVersion::V1_3 => &rustls::version::TLS13,
        };
        Ok(Recipe {
            roots: Arc::new(roots),
            trusted,
            own,
            check_name: config.check_name,
            versions: config.versions.iter().map(version).collect(),
            cipher_suites: config.cipher_suites.clone(),
        })
    }

    fn make(&self, world: &TlsWorld) -> Result<ClientConfig> {
        let mut provider = (*world.provider).clone();
        if !self.cipher_suites.is_empty() {
            let known = std::mem::take(&mut provider.cipher_suites);
            let name = |s: &rustls::SupportedCipherSuite| {
                format!("{:?}", s.suite()).replace("TLS13_", "TLS_")
            };
            for wanted in &self.cipher_suites {
                let found = known.iter().find(|s| name(s) == *wanted);
                provider.cipher_suites.push(*found.ok_or_else(|| {
                    let known: Vec<_> = known.iter().map(name).collect();
                    wrong(format!(
                        "the cipher suite {wanted} is unknown or not safe. There are {}",
                        known.join(", ")
                    ))
                })?);
            }
        }
        let provider = Arc::new(provider);
        let webpki =
            WebPkiServerVerifier::builder_with_provider(self.roots.clone(), provider.clone());
        let verifier = Verifier {
            webpki: webpki.build().map_err(wrong)?,
            trusted: self.trusted.clone(),
            check_name: self.check_name,
        };
        let config = ClientConfig::builder_with_details(provider, world.time.clone())
            .with_protocol_versions(&self.versions)
            .map_err(|e| wrong(format!("TLS versions and cipher suites: {e}")))?
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(verifier));
        match &self.own {
            None => Ok(config.with_no_client_auth()),
            Some((certificates, key)) => config
                .with_client_auth_cert(certificates.clone(), key.clone_key())
                .map_err(|e| wrong(format!("our certificate and its private key: {e}"))),
        }
    }
}

fn wrong(what: impl std::fmt::Display) -> Error {
    Error::Config(what.to_string())
}

/// That of rustls, and what Java accepts as well:
///
/// - the certificate of the broker itself can be among those that we trust, also if it is no authority;
/// - if a certificate has no list of host names, its common name counts (RFC 2818);
/// - the check of the name can be switched off.
#[derive(Debug)]
struct Verifier {
    webpki: Arc<WebPkiServerVerifier>,
    trusted: Vec<CertificateDer<'static>>,
    check_name: bool,
}

impl ServerCertVerifier for Verifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        name: &ServerName<'_>,
        ocsp: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        let mut result = self
            .webpki
            .verify_server_cert(end_entity, intermediates, name, ocsp, now);
        if result.is_err() && self.trusted.iter().any(|t| t == end_entity) {
            result = in_time(end_entity, now)
                .and_then(|()| {
                    let parsed = ParsedCertificate::try_from(end_entity)?;
                    rustls::client::verify_server_name(&parsed, name)
                })
                .map(|()| ServerCertVerified::assertion());
        }
        match result {
            // Everything else was right, because the name is checked last.
            Err(rustls::Error::InvalidCertificate(
                CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. },
            )) if !self.check_name || is_common_name(end_entity, name) => {
                Ok(ServerCertVerified::assertion())
            }
            result => result,
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.webpki.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.webpki.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.webpki.supported_verify_schemes()
    }
}

fn parse(certificate: &CertificateDer<'_>) -> Option<x509_cert::Certificate> {
    x509_cert::Certificate::from_der(certificate).ok()
}

fn in_time(certificate: &CertificateDer<'_>, now: UnixTime) -> Result<(), rustls::Error> {
    let parsed = parse(certificate).ok_or(CertificateError::BadEncoding)?;
    let valid = parsed.tbs_certificate.validity;
    let seconds = |t: x509_cert::time::Time| UnixTime::since_unix_epoch(t.to_unix_duration());
    let (not_before, not_after) = (seconds(valid.not_before), seconds(valid.not_after));
    if now < not_before {
        return Err(CertificateError::NotValidYetContext {
            time: now,
            not_before,
        }
        .into());
    }
    if now > not_after {
        return Err(CertificateError::ExpiredContext {
            time: now,
            not_after,
        }
        .into());
    }
    Ok(())
}

/// Whether the certificate has no names of hosts except for the common name of its owner, and that is the right one.
fn is_common_name(certificate: &CertificateDer<'_>, name: &ServerName<'_>) -> bool {
    let ServerName::DnsName(name) = name else {
        return false;
    };
    let Some(parsed) = parse(certificate) else {
        return false;
    };
    match parsed.tbs_certificate.get::<SubjectAltName>() {
        Ok(None) => {}
        Ok(Some((_, names))) if !names.0.iter().any(|n| matches!(n, GeneralName::DnsName(_))) => {}
        _ => return false,
    }
    let attributes = parsed.tbs_certificate.subject.0.iter();
    // The most specific one is the last.
    let common = attributes
        .flat_map(|rdn| rdn.0.iter())
        .rfind(|a| a.oid == x509_cert::der::oid::db::rfc4519::CN);
    let Some(value) = common.map(|a| &a.value) else {
        return false;
    };
    let text = value
        .decode_as::<asn1::Utf8StringRef<'_>>()
        .map(|s| s.as_str().to_string())
        .or_else(|_| {
            value
                .decode_as::<asn1::PrintableStringRef<'_>>()
                .map(|s| s.as_str().to_string())
        });
    text.is_ok_and(|text| matches(&text, name.as_ref()))
}

/// `*` stands for the whole first part of a name, as in the names of a certificate.
fn matches(pattern: &str, name: &str) -> bool {
    match pattern.strip_prefix("*.") {
        None => pattern.eq_ignore_ascii_case(name),
        Some(rest) => {
            rest.contains('.')
                && name
                    .split_once('.')
                    .is_some_and(|(_, name)| rest.eq_ignore_ascii_case(name))
        }
    }
}

/// Says what a broker had against us after our side was done.
///
/// With TLS 1.3, a client is done before the broker has seen its certificate. So the refusal is the first thing that one
/// reads, and it is as final as one during the handshake.
pub struct Handshake {
    addr: String,
    refused: Arc<Mutex<Option<Error>>>,
}

impl Handshake {
    pub(super) fn none() -> Self {
        Handshake {
            addr: String::new(),
            refused: Arc::default(),
        }
    }

    /// To be asked when the first request fails.
    pub fn refused(&self) -> Option<Error> {
        self.refused.lock().take()
    }
}

pub(super) async fn connect(
    config: Arc<ClientConfig>,
    addr: &str,
    r: ReadHalf,
    w: WriteHalf,
) -> Result<(ReadHalf, WriteHalf, Handshake)> {
    let host = addr.rsplit_once(':').map_or(addr, |(host, _)| host);
    let host = host.trim_start_matches('[').trim_end_matches(']');
    let name = ServerName::try_from(host.to_string());
    let name = name.map_err(|e| wrong(format!("TLS with {host:?}: {e}")))?;
    let connector = tokio_rustls::TlsConnector::from(config);
    let stream = connector.connect(name, tokio::io::join(r, w)).await;
    let stream = stream.map_err(|e| explain(addr, e))?;
    let (r, w) = tokio::io::split(stream);
    let handshake = Handshake {
        addr: addr.into(),
        refused: Arc::default(),
    };
    let r = FirstRead {
        inner: r,
        addr: handshake.addr.clone(),
        refused: Some(handshake.refused.clone()),
    };
    Ok((Box::new(r), Box::new(w), handshake))
}

struct FirstRead<R> {
    inner: R,
    addr: String,
    /// Until something was read.
    refused: Option<Arc<Mutex<Option<Error>>>>,
}

impl<R: AsyncRead + Unpin> AsyncRead for FirstRead<R> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let result = ready!(Pin::new(&mut this.inner).poll_read(cx, buf));
        if let Some(refused) = this.refused.take()
            && let Err(e) = &result
            && e.kind() == io::ErrorKind::InvalidData
        {
            let copy = match e.get_ref().and_then(|e| e.downcast_ref::<rustls::Error>()) {
                Some(tls) => io::Error::new(e.kind(), tls.clone()),
                None => io::Error::new(e.kind(), e.to_string()),
            };
            *refused.lock() = Some(explain(&this.addr, copy));
        }
        Poll::Ready(result)
    }
}

/// What rustls complains about is final, as in Java: it does not help to try again. A connection that breaks is not.
fn explain(addr: &str, e: io::Error) -> Error {
    use rustls::Error as Tls;
    let tls = e.get_ref().and_then(|e| e.downcast_ref::<Tls>());
    let hint = match tls {
        // What a broker does that waits for something else than TLS, but it can also have been stopped.
        None if e.kind() == io::ErrorKind::UnexpectedEof => {
            let why = "the broker has ended the connection during the TLS handshake. If it does so each time, it may not \
                       speak TLS at this port";
            return io::Error::new(e.kind(), format!("{addr}: {why}")).into();
        }
        None if e.kind() != io::ErrorKind::InvalidData => return Error::from(e),
        // The second one is somebody with the same name and another key.
        Some(Tls::InvalidCertificate(
            CertificateError::UnknownIssuer | CertificateError::BadSignature,
        )) => ". Nobody that we trust has issued it, see ssl.truststore.location",
        Some(Tls::InvalidMessage(InvalidMessage::InvalidContentType)) => {
            ". Maybe the broker does not speak TLS at this port"
        }
        Some(Tls::AlertReceived(AlertDescription::CertificateRequired)) => {
            ". The broker wants a certificate from us, see ssl.keystore.location"
        }
        Some(Tls::AlertReceived(
            AlertDescription::UnknownCA
            | AlertDescription::BadCertificate
            | AlertDescription::CertificateUnknown
            | AlertDescription::CertificateExpired
            | AlertDescription::UnsupportedCertificate,
        )) => ". The broker does not accept our certificate",
        Some(Tls::AlertReceived(
            AlertDescription::HandshakeFailure | AlertDescription::ProtocolVersion,
        )) => {
            ". Maybe the broker wants a certificate from us, or knows none of our TLS versions and cipher suites"
        }
        _ => "",
    };
    Error::Login(format!("TLS with {addr}: {e}{hint}"))
}
