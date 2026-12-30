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
use subtle::ConstantTimeEq;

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
                let (answer, lifetime) = send(conn, oauth_initial_response(&token)?).await?;
                match answer.is_empty() {
                    true => Ok(lifetime),
                    // Then it is a reason in JSON.
                    false => Err(Error::Login(String::from_utf8_lossy(&answer).into_owned())),
                }
            }
        }
    }
}

fn oauth_initial_response(token: &str) -> Result<Bytes> {
    let body = token.trim_end_matches('=');
    if body.is_empty()
        || !body
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-._~+/".contains(&b))
    {
        return Err(Error::Login("OAUTHBEARER: invalid token characters".into()));
    }
    Ok(format!("n,,\u{1}auth=Bearer {token}\u{1}\u{1}").into())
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
    verify_scram_server(&answer, &signature)?;
    Ok(lifetime)
}

fn scram_error(what: &str) -> Error {
    Error::Login(format!("SCRAM: {what}"))
}

fn scram_value(value: &str) -> bool {
    !value.is_empty() && value.bytes().all(|b| (1..=0x7f).contains(&b) && b != b',')
}

fn scram_extension(part: &str) -> bool {
    part.split_once('=').is_some_and(|(key, value)| {
        !key.is_empty() && key.bytes().all(|b| b.is_ascii_alphabetic()) && scram_value(value)
    })
}

fn verify_scram_server(message: &[u8], expected: &[u8]) -> Result<()> {
    let message = str::from_utf8(message).map_err(|_| scram_error("the answer is not text"))?;
    if let Some(reason) = message.strip_prefix("e=") {
        if scram_value(reason) && !reason.contains('=') {
            return Err(scram_error(&format!(
                "the broker rejected authentication ({reason:?})"
            )));
        }
        return Err(scram_error("malformed error"));
    }
    let mut parts = message.split(',');
    let signature = parts
        .next()
        .and_then(|part| part.strip_prefix("v="))
        .and_then(|sig| BASE64.decode(sig).ok())
        .ok_or_else(|| scram_error("malformed verifier"))?;
    if !parts.all(scram_extension) {
        return Err(scram_error("malformed extension"));
    }
    if !bool::from(signature.as_slice().ct_eq(expected)) {
        return Err(scram_error(
            "the broker could not show that it knows the password",
        ));
    }
    Ok(())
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
    fn answer<H: Hash>(&self, password: &str, server: &[u8]) -> Result<(Bytes, Vec<u8>)> {
        let server = str::from_utf8(server).map_err(|_| scram_error("the answer is not text"))?;
        let mut parts = server.split(',');
        let mut first = parts.next().unwrap_or_default();
        if let Some(reserved) = first.strip_prefix("m=") {
            if !scram_value(reserved) {
                return Err(scram_error("malformed reserved field"));
            }
            first = parts.next().unwrap_or_default();
        }
        let nonce = first
            .strip_prefix("r=")
            .ok_or_else(|| scram_error("no nonce"))?;
        if !nonce.starts_with(&self.nonce)
            || nonce.len() == self.nonce.len()
            || !nonce.bytes().all(|b| (0x21..=0x7e).contains(&b))
        {
            return Err(scram_error("the nonce is not ours"));
        }
        let salt = parts
            .next()
            .and_then(|p| p.strip_prefix("s="))
            .and_then(|s| BASE64.decode(s).ok())
            .ok_or_else(|| scram_error("no salt"))?;
        let rounds = parts
            .next()
            .and_then(|p| p.strip_prefix("i="))
            .filter(|i| i.bytes().all(|b| b.is_ascii_digit()))
            .and_then(|i| i.parse::<u32>().ok());
        // Do not accept weak parameters or let the broker tie up this runtime.
        let rounds = rounds
            .filter(|i| (4096..=1_000_000).contains(i))
            .ok_or_else(|| scram_error("not 4096 to 1000000 iterations"))?;
        if !parts.all(scram_extension) {
            return Err(scram_error("malformed extension"));
        }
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
        let expected = H::hmac(&server_key, all.as_bytes());
        Ok((
            format!("{last},p={}", BASE64.encode(proof)).into(),
            expected,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Java: ScramFormatterTest.rfc7677Example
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
        let expected = "6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=";
        assert_eq!(BASE64.encode(&signature), expected);
        let server_final = format!("v={expected}");
        assert!(verify_scram_server(server_final.as_bytes(), &signature).is_ok());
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

    /// Java: ScramMessagesTest.validServerFirstMessage, ScramMessagesTest.invalidServerFirstMessage
    #[test]
    fn scram_server_first_message_grammar() {
        let first = Scram::new("user", "abcd");
        let base = "r=abcdef,s=AAE=,i=4096";
        for valid in [
            base.into(),
            format!("m=one=two,{base}"),
            format!("{base},ext=one=two,second=123"),
        ] {
            let (last, _) = first.answer::<Sha256>("pencil", valid.as_bytes()).unwrap();
            assert!(last.starts_with(b"c=biws,r=abcdef,p="));
        }
        for invalid in [
            "r=abcdef,s==123,i=4096".into(),
            "r=abcdef,s=AAE=,i=0".into(),
            "r=abcdef,invalid,s=AAE=,i=4096".into(),
            "r=abcdef,s=AAE=,i=+4096".into(),
            format!("m=,{base}"),
            format!("m=one,two,{base}"),
            format!("m,{base}"),
            format!("{base},ext1=value"),
            format!("{base},ext"),
            format!("{base},ext=one,two"),
            format!("{base},ext=,"),
            format!("{base},ext =value"),
        ] {
            assert!(
                first
                    .answer::<Sha256>("pencil", invalid.as_bytes())
                    .is_err(),
                "{invalid}"
            );
        }
    }

    /// Java: ScramMessagesTest.validServerFinalMessage
    #[test]
    fn scram_accepts_valid_verifiers_and_reports_server_errors() {
        let expected = &[0, 1];
        for valid in [
            "v=AAE=",
            "v=AAE=,ext=val1",
            "v=AAE=,first=val1,second=name1 = value ,third=123",
        ] {
            assert!(verify_scram_server(valid.as_bytes(), expected).is_ok());
        }
        for reason in ["unknown-user", "other-error"] {
            let message = format!("e={reason}");
            let error = verify_scram_server(message.as_bytes(), expected).unwrap_err();
            assert!(error.to_string().contains(reason));
        }
    }

    /// Java: ScramMessagesTest.invalidServerFinalMessage
    #[test]
    fn scram_rejects_bad_server_final_messages() {
        for invalid in [
            "e=error1,error2",
            "v=1=23",
            "v=AAE=,ext1=value",
            "v=AAE=,ext",
            "v=AAE=,ext=one,two",
            "v=AAE=,ext=,",
            "v=AAE=,ext =value",
            "e=failed,v=AAE=",
        ] {
            assert!(
                verify_scram_server(invalid.as_bytes(), &[0, 1]).is_err(),
                "{invalid}"
            );
        }
        assert!(verify_scram_server(b"v=AAE=", &[0, 2]).is_err());
        assert!(verify_scram_server(b"v=AAE=,ext=one=two,second=123", &[0, 1]).is_ok());
    }

    #[test]
    fn oauth_sends_a_token_without_extensions() {
        assert_eq!(
            oauth_initial_response("vF-9.df_t4qm~Tc2Nvb3RlckBhbHR+hdmlzdGEuY29/tCg==").unwrap(),
            Bytes::from_static(
                b"n,,\x01auth=Bearer vF-9.df_t4qm~Tc2Nvb3RlckBhbHR+hdmlzdGEuY29/tCg==\x01\x01"
            )
        );
        for token in ["", "=", "a=b", "abc\u{1}ext=one"] {
            assert!(oauth_initial_response(token).is_err());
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
