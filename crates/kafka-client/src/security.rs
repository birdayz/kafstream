//! TLS and logins (K-7).

use std::sync::Arc;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use bytes::Bytes;
use futures::future::BoxFuture;
use hmac::digest::KeyInit;
use hmac::{Hmac, Mac};
use kafka_protocol::messages::{SaslAuthenticateRequest, SaslHandshakeRequest};
use kafka_protocol::protocol::StrBytes;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::{ClientConfig, RootCertStore};
use sha2::{Digest, Sha256, Sha512};

use crate::conn::Conn;
use crate::error::check;
use crate::network::{Network, ReadHalf, WriteHalf};
use crate::{Error, Result};

/// How to connect to brokers. The default is neither encrypted nor with a login.
#[derive(Clone, Default)]
pub struct Security {
    pub tls: Option<Tls>,
    pub login: Option<Login>,
}

impl std::fmt::Debug for Security {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // No passwords in logs.
        f.debug_struct("Security")
            .field("tls", &self.tls.is_some())
            .field("login", &self.login.as_ref().map(Login::mechanism))
            .finish()
    }
}

/// Encrypted connections. The certificate of the broker is always checked, also its name.
#[derive(Clone)]
pub struct Tls(Arc<ClientConfig>);

/// Who we are, for SASL.
#[derive(Clone)]
pub enum Login {
    /// Sends the password itself, so use it only with TLS.
    Plain {
        user: String,
        password: String,
    },
    ScramSha256 {
        user: String,
        password: String,
    },
    ScramSha512 {
        user: String,
        password: String,
    },
    /// Gets a token for each connection. For the tokens of AWS MSK, Azure Event Hubs and others.
    OAuthBearer(Arc<dyn Fn() -> BoxFuture<'static, Result<String>> + Send + Sync>),
}

impl Login {
    pub fn plain(user: &str, password: &str) -> Self {
        Login::Plain {
            user: user.into(),
            password: password.into(),
        }
    }

    pub fn scram_sha256(user: &str, password: &str) -> Self {
        Login::ScramSha256 {
            user: user.into(),
            password: password.into(),
        }
    }

    pub fn scram_sha512(user: &str, password: &str) -> Self {
        Login::ScramSha512 {
            user: user.into(),
            password: password.into(),
        }
    }

    /// `token` is called for each connection, and before a token expires.
    pub fn oauth_bearer<F>(token: impl Fn() -> F + Send + Sync + 'static) -> Self
    where
        F: Future<Output = Result<String>> + Send + 'static,
    {
        Login::OAuthBearer(Arc::new(move || Box::pin(token())))
    }

    fn mechanism(&self) -> &'static str {
        match self {
            Login::Plain { .. } => "PLAIN",
            Login::ScramSha256 { .. } => "SCRAM-SHA-256",
            Login::ScramSha512 { .. } => "SCRAM-SHA-512",
            Login::OAuthBearer(_) => "OAUTHBEARER",
        }
    }
}

impl Tls {
    /// Trusts whom the operating system trusts.
    pub fn system() -> Result<Self> {
        let mut roots = RootCertStore::empty();
        let found = rustls_native_certs::load_native_certs();
        roots.add_parsable_certificates(found.certs);
        if roots.is_empty() {
            return Err(Error::protocol(format!(
                "the operating system has no certificates to trust: {:?}",
                found.errors
            )));
        }
        Self::new(roots, None)
    }

    /// Trusts these certificates only, in PEM format.
    pub fn with_ca(pem: &[u8]) -> Result<Self> {
        Self::new(roots(pem)?, None)
    }

    /// The same, and shows a certificate of its own. The broker can take that as the login (mTLS).
    pub fn with_ca_and_certificate(ca: &[u8], certificate: &[u8], key: &[u8]) -> Result<Self> {
        let key = PrivateKeyDer::from_pem_slice(key).map_err(Error::protocol)?;
        Self::new(roots(ca)?, Some((certificates(certificate)?, key)))
    }

    /// For everything else.
    pub fn custom(config: Arc<ClientConfig>) -> Self {
        Tls(config)
    }

    /// For other clients that should trust the same.
    pub fn config(&self) -> &Arc<ClientConfig> {
        &self.0
    }

    fn new(
        roots: RootCertStore,
        own: Option<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)>,
    ) -> Result<Self> {
        // Not the default of the process, which others may have set or not.
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let config = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(Error::protocol)?
            .with_root_certificates(roots);
        let config = match own {
            None => config.with_no_client_auth(),
            Some((certificates, key)) => config
                .with_client_auth_cert(certificates, key)
                .map_err(Error::protocol)?,
        };
        Ok(Tls(Arc::new(config)))
    }
}

fn certificates(pem: &[u8]) -> Result<Vec<CertificateDer<'static>>> {
    let all: Result<Vec<_>, _> = CertificateDer::pem_slice_iter(pem).collect();
    let all = all.map_err(Error::protocol)?;
    match all.is_empty() {
        true => Err(Error::protocol("there is no certificate in PEM format")),
        false => Ok(all),
    }
}

fn roots(pem: &[u8]) -> Result<RootCertStore> {
    let mut roots = RootCertStore::empty();
    for certificate in certificates(pem)? {
        roots.add(certificate).map_err(Error::protocol)?;
    }
    Ok(roots)
}

impl Security {
    /// From the environment, with the names that many clients use:
    ///
    /// - `KAFKA_SECURITY_PROTOCOL`: `PLAINTEXT` (default), `SSL`, `SASL_PLAINTEXT` or `SASL_SSL`
    /// - `KAFKA_SASL_MECHANISM`: `PLAIN`, `SCRAM-SHA-256` or `SCRAM-SHA-512`
    /// - `KAFKA_SASL_USERNAME` and `KAFKA_SASL_PASSWORD`
    /// - `KAFKA_SSL_CA_LOCATION`: a file with certificates to trust, instead of those of the operating system
    pub fn from_env() -> Result<Self> {
        Self::from_variables(|name| std::env::var(name).ok())
    }

    fn from_variables(get: impl Fn(&str) -> Option<String>) -> Result<Self> {
        let need =
            |name: &str| get(name).ok_or_else(|| Error::protocol(format!("{name} is not set")));
        let protocol = get("KAFKA_SECURITY_PROTOCOL").unwrap_or("PLAINTEXT".into());
        let (tls, sasl) = match protocol.to_ascii_uppercase().as_str() {
            "PLAINTEXT" => (false, false),
            "SSL" => (true, false),
            "SASL_PLAINTEXT" => (false, true),
            "SASL_SSL" => (true, true),
            _ => {
                return Err(Error::protocol(format!(
                    "KAFKA_SECURITY_PROTOCOL is {protocol:?}, and not PLAINTEXT, SSL, SASL_PLAINTEXT or SASL_SSL"
                )));
            }
        };
        let tls = match (tls, get("KAFKA_SSL_CA_LOCATION")) {
            (false, _) => None,
            (true, None) => Some(Tls::system()?),
            (true, Some(file)) => Some(Tls::with_ca(&std::fs::read(file)?)?),
        };
        let login = match sasl {
            false => None,
            true => {
                let (user, password) = (need("KAFKA_SASL_USERNAME")?, need("KAFKA_SASL_PASSWORD")?);
                let mechanism = need("KAFKA_SASL_MECHANISM")?;
                Some(match mechanism.to_ascii_uppercase().as_str() {
                    "PLAIN" => Login::Plain { user, password },
                    "SCRAM-SHA-256" => Login::ScramSha256 { user, password },
                    "SCRAM-SHA-512" => Login::ScramSha512 { user, password },
                    _ => {
                        return Err(Error::protocol(format!(
                            "KAFKA_SASL_MECHANISM is {mechanism:?}, and not PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512"
                        )));
                    }
                })
            }
        };
        Ok(Security { tls, login })
    }

    pub(crate) async fn encrypt(
        &self,
        addr: &str,
        r: ReadHalf,
        w: WriteHalf,
    ) -> Result<(ReadHalf, WriteHalf)> {
        let Some(Tls(config)) = &self.tls else {
            return Ok((r, w));
        };
        let host = addr.rsplit_once(':').map_or(addr, |(host, _)| host);
        let host = host
            .trim_start_matches('[')
            .trim_end_matches(']')
            .to_string();
        let name = ServerName::try_from(host).map_err(Error::protocol)?;
        let connector = tokio_rustls::TlsConnector::from(config.clone());
        let stream = connector.connect(name, tokio::io::join(r, w)).await;
        let stream = stream.map_err(|e| match e.kind() {
            // Such as a certificate that we do not trust. It does not help to try again.
            std::io::ErrorKind::InvalidData => Error::Login(e.to_string()),
            _ => Error::Io(e),
        })?;
        let (r, w) = tokio::io::split(stream);
        Ok((Box::new(r), Box::new(w)))
    }

    /// Returns how long the login is valid, if the broker says so.
    pub(crate) async fn log_in(
        &self,
        conn: &Conn,
        network: &dyn Network,
    ) -> Result<Option<Duration>> {
        let Some(login) = &self.login else {
            return Ok(None);
        };
        let mechanism = login.mechanism();
        let req =
            SaslHandshakeRequest::default().with_mechanism(StrBytes::from_static_str(mechanism));
        let resp = conn.send(&req, 1)?.recv().await?;
        if let Err(e) = check("SaslHandshake", resp.error_code) {
            let known: Vec<_> = resp.mechanisms.iter().map(|m| m.as_str()).collect();
            return Err(Error::Login(format!("{e}. The broker has {known:?}")));
        }
        match login {
            Login::Plain { user, password } => {
                let message = format!("\0{user}\0{password}");
                Ok(send(conn, message.into()).await?.1)
            }
            Login::ScramSha256 { user, password } => {
                scram::<Sha256>(conn, network.random(), user, password).await
            }
            Login::ScramSha512 { user, password } => {
                scram::<Sha512>(conn, network.random(), user, password).await
            }
            Login::OAuthBearer(token) => {
                let token = token().await?;
                let message = format!("n,,\u{1}auth=Bearer {token}\u{1}\u{1}");
                let (answer, lifetime) = send(conn, message.into()).await?;
                match answer.is_empty() {
                    true => Ok(lifetime),
                    // Then it is a reason in JSON.
                    false => Err(Error::Login(String::from_utf8_lossy(&answer).into_owned())),
                }
            }
        }
    }
}

async fn send(conn: &Conn, message: Bytes) -> Result<(Bytes, Option<Duration>)> {
    let req = SaslAuthenticateRequest::default().with_auth_bytes(message);
    let resp = conn.send(&req, 2)?.recv().await?;
    if let Err(e) = check("SaslAuthenticate", resp.error_code) {
        let why = resp.error_message.as_ref().map_or("", |m| m.as_str());
        return Err(Error::Login(format!("{e} {why}")));
    }
    let ms = u64::try_from(resp.session_lifetime_ms).unwrap_or(0);
    let lifetime = (ms > 0).then(|| Duration::from_millis(ms));
    Ok((resp.auth_bytes, lifetime))
}

/// The hash functions of SCRAM (RFC 5802).
trait Hash {
    fn hash(data: &[u8]) -> Vec<u8>;
    fn hmac(key: &[u8], data: &[u8]) -> Vec<u8>;
    fn salted(password: &str, salt: &[u8], rounds: u32) -> Vec<u8>;
}

macro_rules! hash {
    ($t:ty, $len:expr) => {
        impl Hash for $t {
            fn hash(data: &[u8]) -> Vec<u8> {
                <$t>::digest(data).to_vec()
            }

            fn hmac(key: &[u8], data: &[u8]) -> Vec<u8> {
                let mut mac = <Hmac<$t> as KeyInit>::new_from_slice(key).expect("any length");
                mac.update(data);
                mac.finalize().into_bytes().to_vec()
            }

            fn salted(password: &str, salt: &[u8], rounds: u32) -> Vec<u8> {
                let mut out = vec![0; $len];
                pbkdf2::pbkdf2::<Hmac<$t>>(password.as_bytes(), salt, rounds, &mut out)
                    .expect("any length");
                out
            }
        }
    };
}
hash!(Sha256, 32);
hash!(Sha512, 64);

async fn scram<H: Hash>(
    conn: &Conn,
    random: [u8; 24],
    user: &str,
    password: &str,
) -> Result<Option<Duration>> {
    let nonce = BASE64.encode(random);
    let first = Scram::new(user, &nonce);
    let (answer, _) = send(conn, first.message()).await?;
    let (last, signature) = first.answer::<H>(password, &answer)?;
    let (answer, lifetime) = send(conn, last).await?;
    // Otherwise it does not know the password either, and is somebody else.
    let expected = format!("v={signature}");
    let actual = String::from_utf8_lossy(&answer).into_owned();
    match actual.split(',').any(|part| part == expected) {
        true => Ok(lifetime),
        false => Err(Error::Login(format!(
            "the broker could not show that it knows the password: {actual}"
        ))),
    }
}

/// The messages of the client, without the network.
struct Scram {
    nonce: String,
    /// The first message without its header.
    bare: String,
}

impl Scram {
    fn new(user: &str, nonce: &str) -> Self {
        let user = user.replace('=', "=3D").replace(',', "=2C");
        Scram {
            nonce: nonce.into(),
            bare: format!("n={user},r={nonce}"),
        }
    }

    fn message(&self) -> Bytes {
        format!("n,,{}", self.bare).into()
    }

    /// The last message, and what the broker has to answer if it knows the password.
    fn answer<H: Hash>(&self, password: &str, server: &[u8]) -> Result<(Bytes, String)> {
        let wrong = |what: &str| Error::Login(format!("SCRAM: {what}"));
        let server = str::from_utf8(server).map_err(|_| wrong("the answer is not text"))?;
        let part = |name: &str| {
            let mut parts = server.split(',');
            parts.find_map(|p| p.strip_prefix(name)?.strip_prefix('='))
        };
        let nonce = part("r").ok_or_else(|| wrong("no nonce"))?;
        if !nonce.starts_with(&self.nonce) || nonce.len() == self.nonce.len() {
            return Err(wrong("the nonce is not ours"));
        }
        let salt = part("s").and_then(|s| BASE64.decode(s).ok());
        let salt = salt.ok_or_else(|| wrong("no salt"))?;
        let rounds = part("i").and_then(|i| i.parse::<u32>().ok());
        // Fewer would make it easy to guess the password from the proof, and more would keep us busy forever.
        let rounds = rounds.filter(|i| (4096..=1_000_000).contains(i));
        let rounds = rounds.ok_or_else(|| wrong("not 4096 to 1000000 iterations"))?;
        let salted = H::salted(password, &salt, rounds);
        let client_key = H::hmac(&salted, b"Client Key");
        let stored_key = H::hash(&client_key);
        // `biws` is the header `n,,`.
        let last = format!("c=biws,r={nonce}");
        let all = format!("{},{server},{last}", self.bare);
        let signature = H::hmac(&stored_key, all.as_bytes());
        let proof: Vec<u8> = client_key
            .iter()
            .zip(&signature)
            .map(|(a, b)| a ^ b)
            .collect();
        let server_key = H::hmac(&salted, b"Server Key");
        let expected = BASE64.encode(H::hmac(&server_key, all.as_bytes()));
        Ok((
            format!("{last},p={}", BASE64.encode(proof)).into(),
            expected,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The example of RFC 7677.
    #[test]
    fn scram_messages_are_those_of_the_rfc() {
        let first = Scram::new("user", "rOprNGfwEbeRWgbNEkqO");
        assert_eq!(first.message(), "n,,n=user,r=rOprNGfwEbeRWgbNEkqO");
        let server = "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096";
        let (last, signature) = first.answer::<Sha256>("pencil", server.as_bytes()).unwrap();
        assert_eq!(
            last,
            "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,\
             p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ="
        );
        assert_eq!(signature, "6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=");
    }

    #[test]
    fn a_broker_cannot_make_it_easy_for_itself() {
        let first = Scram::new("a,b=c", "abc");
        assert_eq!(first.message(), "n,,n=a=2Cb=3Dc,r=abc");
        for (server, why) in [
            ("r=abcd,s=AAAA,i=1", "4096"),
            ("r=abcd,s=AAAA,i=4000000000", "4096"),
            ("r=xyz,s=AAAA,i=4096", "not ours"),
            ("r=abc,s=AAAA,i=4096", "not ours"),
            ("r=abcd,i=4096", "salt"),
        ] {
            let e = first.answer::<Sha512>("x", server.as_bytes()).unwrap_err();
            assert!(e.to_string().contains(why), "{e}");
        }
    }

    #[test]
    fn the_environment_says_how_to_connect() {
        let read = |all: &[(&str, &str)]| {
            Security::from_variables(|name| {
                let mut all = all.iter();
                all.find(|(n, _)| *n == name).map(|(_, v)| v.to_string())
            })
        };
        assert_eq!(
            format!("{:?}", read(&[]).unwrap()),
            "Security { tls: false, login: None }"
        );
        let sasl = [
            ("KAFKA_SECURITY_PROTOCOL", "sasl_plaintext"),
            ("KAFKA_SASL_MECHANISM", "SCRAM-SHA-256"),
            ("KAFKA_SASL_USERNAME", "ann"),
            ("KAFKA_SASL_PASSWORD", "secret"),
        ];
        let shown = format!("{:?}", read(&sasl).unwrap());
        assert_eq!(
            shown,
            "Security { tls: false, login: Some(\"SCRAM-SHA-256\") }"
        );
        assert!(
            read(&sasl[..3])
                .unwrap_err()
                .to_string()
                .contains("KAFKA_SASL_PASSWORD")
        );
        assert!(read(&[("KAFKA_SECURITY_PROTOCOL", "TLS")]).is_err());
    }
}
