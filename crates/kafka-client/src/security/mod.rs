//! TLS and logins (K-7).

use std::sync::Arc;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use bytes::Bytes;
use kafka_protocol::messages::{SaslAuthenticateRequest, SaslHandshakeRequest};
use kafka_protocol::protocol::StrBytes;
use rustls::ClientConfig;

use crate::conn::Conn;
use crate::error::check;
use crate::network::{Network, ReadHalf, WriteHalf};
use crate::settings::Settings;
use crate::{Error, Result};

mod oauth;
#[cfg(feature = "oidc")]
mod oidc;
mod pem;
mod scram;
mod settings;
mod tls;

pub use oauth::{Refresh, Token};
#[cfg(feature = "oidc")]
pub use oidc::ClientCredentials;
pub use tls::{Handshake, Tls, TlsConfig, TlsVersion};

use oauth::{Source, Tokens};
use scram::{Hash, Scram};
use settings::SecuritySettings;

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

impl Security {
    /// Takes `security.protocol` and what begins with `ssl.` or `sasl.`, and reads the files that are named there.
    ///
    /// They have the names, defaults and limits of the Java client, except that
    ///
    /// - `ssl.keystore.type` and `ssl.truststore.type` are `PEM`, which is the only format,
    /// - `sasl.mechanism` has no default, because there is no Kerberos (`GSSAPI`),
    /// - classes of Java cannot be loaded. [`Login::oauth_bearer`] takes a function instead.
    ///
    /// `sasl.username`, `sasl.password` and `ssl.ca.location` are there as in librdkafka.
    pub fn from_settings(all: &mut Settings) -> Result<Self> {
        SecuritySettings::take(all)?.security()
    }

    /// From the environment, with the names of [`Security::from_settings`] in capital letters after `KAFKA_`:
    ///
    /// - `KAFKA_SECURITY_PROTOCOL`: `PLAINTEXT` (default), `SSL`, `SASL_PLAINTEXT` or `SASL_SSL`
    /// - `KAFKA_SASL_MECHANISM`: `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512` or `OAUTHBEARER`
    /// - `KAFKA_SASL_USERNAME` and `KAFKA_SASL_PASSWORD`
    /// - `KAFKA_SSL_CA_LOCATION`: a file with certificates to trust, instead of those of the operating system
    /// - and all others, such as `KAFKA_SSL_KEYSTORE_LOCATION` for `ssl.keystore.location`
    pub fn from_env() -> Result<Self> {
        Self::from_variables(|name| std::env::var(name).ok())
    }

    fn from_variables(get: impl Fn(&str) -> Option<String>) -> Result<Self> {
        SecuritySettings::from_variables(get)?.security()
    }
}

/// Who we are, for SASL.
#[derive(Clone)]
pub struct Login(Kind);

#[derive(Clone)]
enum Kind {
    Plain {
        user: String,
        password: String,
    },
    Scram {
        hash: Hash,
        user: String,
        password: String,
        /// They are the ID and the HMAC of a delegation token.
        token: bool,
    },
    OAuth {
        source: Source,
        refresh: Refresh,
    },
}

impl Login {
    /// Sends the password itself, so use it only with TLS.
    pub fn plain(user: &str, password: &str) -> Self {
        Login(Kind::Plain {
            user: user.into(),
            password: password.into(),
        })
    }

    pub fn scram_sha256(user: &str, password: &str) -> Self {
        Self::scram(Hash::Sha256, user, password, false)
    }

    pub fn scram_sha512(user: &str, password: &str) -> Self {
        Self::scram(Hash::Sha512, user, password, false)
    }

    /// A delegation token of Kafka: its ID, and its HMAC in base64 as brokers and their tools show it.
    pub fn delegation_token(id: &str, hmac: &str) -> Self {
        Self::scram(Hash::Sha256, id, hmac, true)
    }

    fn scram(hash: Hash, user: &str, password: &str, token: bool) -> Self {
        Login(Kind::Scram {
            hash,
            user: user.into(),
            password: password.into(),
            token,
        })
    }

    /// `token` gets a token from somewhere. A task calls it when the first connection needs one, and again some time before
    /// it expires, see [`Refresh`]. If that fails, it tries again after 10 seconds, and the old token stays in use as long as
    /// it is good. A token without [`Token::expires_at`], or only a `String`, is for one connection.
    ///
    /// An [`Error::Login`] of the function is final for whoever needs the connection. After others, such as [`Error::Io`],
    /// it is tried again.
    ///
    /// For AWS MSK with IAM, the crate `aws-msk-iam-sasl-signer` makes the tokens. The connection also needs TLS:
    ///
    /// ```ignore
    /// use aws_msk_iam_sasl_signer::generate_auth_token;
    /// use kafka_client::{Error, Login, Security, Tls, security::Token};
    ///
    /// let login = Login::oauth_bearer(|| async {
    ///     let region = aws_types::region::Region::from_static("eu-central-1");
    ///     let (token, expires_ms) = generate_auth_token(region).await.map_err(|e| Error::Login(e.to_string()))?;
    ///     Ok(Token::new(token).expires_at(expires_ms))
    /// });
    /// let security = Security { tls: Some(Tls::system()?), login: Some(login), ..Security::default() };
    /// ```
    pub fn oauth_bearer<F, T>(token: impl Fn() -> F + Send + Sync + 'static) -> Self
    where
        F: Future<Output = Result<T>> + Send + 'static,
        T: Into<Token>,
    {
        Self::tokens(Arc::new(move |_| {
            let token = token();
            Box::pin(async move { Ok(token.await?.into()) })
        }))
    }

    /// A token that says who we are, and that nobody has signed. Only for brokers for development, which believe
    /// everybody.
    pub fn unsecured(user: &str) -> Self {
        let claims = vec![("sub".to_string(), user.into())];
        Self::unsecured_with(claims, Duration::from_secs(3600), Default::default())
    }

    fn unsecured_with(
        claims: Vec<(String, serde_json::Value)>,
        lifetime: Duration,
        extensions: std::collections::BTreeMap<String, String>,
    ) -> Self {
        Self::tokens(Arc::new(move |network| {
            let token = oauth::unsecured(network.now_ms(), lifetime, &claims);
            let extensions = extensions.clone().into_iter();
            let token =
                token.map(|t| extensions.fold(t, |t, (name, value)| t.extension(name, value)));
            Box::pin(async move { token })
        }))
    }

    /// Gets tokens with the secret of this client from an OAuth or OpenID provider (KIP-768).
    #[cfg(feature = "oidc")]
    pub fn client_credentials(credentials: ClientCredentials) -> Result<Self> {
        Ok(Self::tokens(credentials.source()?))
    }

    fn tokens(source: Source) -> Self {
        Login(Kind::OAuth {
            source,
            refresh: Refresh::default(),
        })
    }

    /// When to get a new token. Changes nothing for passwords.
    pub fn refresh(mut self, when: Refresh) -> Result<Self> {
        when.check()?;
        if let Kind::OAuth { refresh, .. } = &mut self.0 {
            *refresh = when;
        }
        Ok(self)
    }

    fn mechanism(&self) -> &'static str {
        match &self.0 {
            Kind::Plain { .. } => "PLAIN",
            Kind::Scram { hash, .. } => match hash {
                Hash::Sha256 => "SCRAM-SHA-256",
                Hash::Sha512 => "SCRAM-SHA-512",
            },
            Kind::OAuth { .. } => "OAUTHBEARER",
        }
    }

    /// What a broker would not understand is better said before.
    fn check(&self) -> Result<()> {
        let (Kind::Plain { user, password } | Kind::Scram { user, password, .. }) = &self.0 else {
            return Ok(());
        };
        let wrong = |what: &str| Err(Error::Config(format!("{}: {what}", self.mechanism())));
        match () {
            () if user.is_empty() => wrong("there is no user"),
            () if password.is_empty() => wrong("there is no password"),
            () if user.contains('\0') || password.contains('\0') => {
                wrong("a user or a password cannot have a zero in it")
            }
            () => Ok(()),
        }
    }
}

/// The security of one client, on its network.
pub struct Secured {
    tls: Option<Arc<ClientConfig>>,
    login: Option<Login>,
    /// For OAUTHBEARER.
    tokens: Option<Tokens>,
    network: Arc<dyn Network>,
}

impl Secured {
    pub fn new(security: &Security, network: Arc<dyn Network>) -> Result<Self> {
        let Security { tls, login } = security.clone();
        login.as_ref().map(Login::check).transpose()?;
        let tokens = match &login {
            Some(Login(Kind::OAuth { source, refresh })) => {
                let (source, refresh) = (source.clone(), refresh.clone());
                Some(Tokens::new(source, refresh, network.clone()))
            }
            _ => None,
        };
        Ok(Secured {
            tls: tls.map(|t| t.within(network.tls())).transpose()?,
            login,
            tokens,
            network,
        })
    }

    pub(crate) async fn encrypt(
        &self,
        addr: &str,
        r: ReadHalf,
        w: WriteHalf,
    ) -> Result<(ReadHalf, WriteHalf, Handshake)> {
        match &self.tls {
            None => Ok((r, w, Handshake::none())),
            Some(config) => tls::connect(config.clone(), addr, r, w).await,
        }
    }

    /// Returns how long the login is valid, if the broker says so.
    pub(crate) async fn log_in(&self, conn: &Conn) -> Result<Option<Duration>> {
        let Some(login) = &self.login else {
            return Ok(None);
        };
        let mechanism = login.mechanism();
        let req =
            SaslHandshakeRequest::default().with_mechanism(StrBytes::from_static_str(mechanism));
        let resp = conn.send(&req, 1)?.recv().await?;
        if let Err(e) = check("SaslHandshake", resp.error_code) {
            let known: Vec<_> = resp.mechanisms.iter().map(|m| m.as_str()).collect();
            return Err(Error::Login(format!(
                "{e}. We use {mechanism}, and the broker has {known:?}"
            )));
        }
        match &login.0 {
            Kind::Plain { user, password } => {
                let message = format!("\0{user}\0{password}");
                Ok(send(conn, message.into()).await?.1)
            }
            Kind::Scram {
                hash,
                user,
                password,
                token,
            } => {
                let nonce = BASE64.encode(self.network.random());
                let first = Scram::new(*hash, user, &nonce, *token);
                let (answer, _) = send(conn, first.message()).await?;
                let (last, expected) = first.answer(password, &answer)?;
                let (answer, lifetime) = send(conn, last).await?;
                expected.check(&answer)?;
                Ok(lifetime)
            }
            Kind::OAuth { .. } => {
                let tokens = self.tokens.as_ref().expect("made together with the login");
                let token = tokens.get().await?;
                let (answer, lifetime) = send(conn, token.message()?).await?;
                if answer.is_empty() {
                    return Ok(lifetime);
                }
                // Then it is a reason in JSON. The broker ends the login when we have confirmed that (RFC 7628).
                let why = String::from_utf8_lossy(&answer).into_owned();
                match send(conn, Bytes::from_static(b"\x01")).await {
                    Err(Error::Login(e)) if e.contains(&why) => Err(Error::Login(e)),
                    Err(Error::Login(e)) => Err(Error::Login(format!("{e} {why}"))),
                    _ => Err(Error::Login(why)),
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

#[cfg(test)]
mod tests {
    use super::*;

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
