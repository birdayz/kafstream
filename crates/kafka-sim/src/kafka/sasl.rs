use std::collections::BTreeMap;
use std::time::Duration;

use base64::{Engine, engine::general_purpose::STANDARD as BASE64};
use bytes::Bytes;
use hmac::{Hmac, Mac};
use kafka_protocol::error::ResponseError as E;
use kafka_protocol::messages::{ApiKey, SaslAuthenticateResponse, SaslHandshakeResponse};
use sha2::{Digest, Sha256, Sha512};
use subtle::ConstantTimeEq;
use tokio::time::Instant;

use super::text;
use crate::Sim;

/// The test credentials accepted by a SASL listener.
#[derive(Default)]
pub struct SaslConfig {
    /// Enables PLAIN and both SCRAM mechanisms when nonempty.
    pub passwords: BTreeMap<String, String>,
    /// Enables OAUTHBEARER with this exact token; no external issuer is consulted.
    pub oauth_token: Option<String>,
    /// Zero means that the session does not expire.
    pub session_lifetime: Duration,
}

#[derive(Clone, Copy)]
enum Mechanism {
    Plain,
    Scram256,
    Scram512,
    OAuth,
}

impl Mechanism {
    fn name(self) -> &'static str {
        match self {
            Self::Plain => "PLAIN",
            Self::Scram256 => "SCRAM-SHA-256",
            Self::Scram512 => "SCRAM-SHA-512",
            Self::OAuth => "OAUTHBEARER",
        }
    }

    fn enabled(self, config: &SaslConfig) -> bool {
        match self {
            Self::OAuth => config.oauth_token.is_some(),
            _ => !config.passwords.is_empty(),
        }
    }
}

enum Exchange {
    First(Mechanism),
    Scram(ScramChallenge),
}

#[derive(Default)]
pub(super) struct Login {
    state: LoginState,
    raw: bool,
}

#[derive(Default)]
enum LoginState {
    #[default]
    Disabled,
    Handshake,
    Token(Exchange),
    Ready(Option<Instant>),
    Rejected,
}

impl Login {
    pub(super) fn new(required: bool) -> Self {
        if required {
            Self {
                state: LoginState::Handshake,
                raw: false,
            }
        } else {
            Self::default()
        }
    }

    pub(super) fn raw(&self) -> bool {
        self.raw && matches!(self.state, LoginState::Token(_))
    }

    pub(super) fn rejected(&self) -> bool {
        matches!(self.state, LoginState::Rejected)
    }

    pub(super) fn accepts(&self, api: ApiKey) -> bool {
        match self.state {
            LoginState::Disabled => true,
            LoginState::Handshake => matches!(api, ApiKey::ApiVersions | ApiKey::SaslHandshake),
            LoginState::Token(_) => api == ApiKey::SaslAuthenticate,
            LoginState::Ready(at) => at.is_none_or(|at| Instant::now() < at),
            LoginState::Rejected => false,
        }
    }

    pub(super) fn handshake(
        &mut self,
        config: Option<&SaslConfig>,
        name: &str,
        version: i16,
    ) -> SaslHandshakeResponse {
        if !matches!(self.state, LoginState::Handshake) {
            return SaslHandshakeResponse::default().with_error_code(E::IllegalSaslState.code());
        }
        let enabled: Vec<_> = [
            Mechanism::Plain,
            Mechanism::Scram256,
            Mechanism::Scram512,
            Mechanism::OAuth,
        ]
        .into_iter()
        .filter(|m| config.is_some_and(|c| m.enabled(c)))
        .collect();
        let response = SaslHandshakeResponse::default()
            .with_mechanisms(enabled.iter().map(|m| text(m.name())).collect());
        if let Some(mechanism) = enabled.into_iter().find(|m| name == m.name()) {
            self.raw = version == 0;
            self.state = LoginState::Token(Exchange::First(mechanism));
            response
        } else {
            self.state = LoginState::Rejected;
            response.with_error_code(E::UnsupportedSaslMechanism.code())
        }
    }

    pub(super) fn authenticate(
        &mut self,
        config: Option<&SaslConfig>,
        data: &[u8],
        sim: &Sim,
    ) -> SaslAuthenticateResponse {
        if !matches!(self.state, LoginState::Token(_)) {
            return SaslAuthenticateResponse::default().with_error_code(E::IllegalSaslState.code());
        }
        let state = std::mem::replace(&mut self.state, LoginState::Rejected);
        let result = match (config, state, std::str::from_utf8(data)) {
            (Some(config), LoginState::Token(exchange), Ok(input)) => {
                exchange.token(config, input, sim)
            }
            _ => None,
        };
        match result {
            Some(Ok(bytes)) => {
                let ms = config.map_or(0, |c| {
                    c.session_lifetime.as_millis().min(i32::MAX as u128) as i64
                });
                self.state = LoginState::Ready(
                    (ms != 0).then(|| Instant::now() + Duration::from_millis(ms as u64)),
                );
                SaslAuthenticateResponse::default()
                    .with_auth_bytes(bytes)
                    .with_session_lifetime_ms(ms)
            }
            Some(Err((scram, challenge))) => {
                self.state = LoginState::Token(Exchange::Scram(scram));
                SaslAuthenticateResponse::default().with_auth_bytes(challenge)
            }
            None => SaslAuthenticateResponse::default()
                .with_error_code(E::SaslAuthenticationFailed.code())
                .with_error_message(Some(text("invalid credentials"))),
        }
    }
}

impl Exchange {
    // Ok is a successful login; Err is a challenge, with the login still in progress.
    fn token(
        self,
        config: &SaslConfig,
        input: &str,
        sim: &Sim,
    ) -> Option<Result<Bytes, (ScramChallenge, Bytes)>> {
        match self {
            Self::First(Mechanism::Plain) => {
                let mut fields = input.splitn(3, '\0');
                let authz = fields.next()?;
                let user = fields.next()?;
                let password = fields.next()?;
                let expected = config.passwords.get(user)?;
                (authz.is_empty() || authz == user).then_some(())?;
                matches(password.as_bytes(), expected.as_bytes()).then(|| Ok(Bytes::new()))
            }
            Self::First(Mechanism::OAuth) => {
                let fields = input
                    .strip_prefix("n,,\u{1}auth=Bearer ")?
                    .strip_suffix("\u{1}\u{1}")?;
                let token = fields.split('\u{1}').next()?;
                matches(token.as_bytes(), config.oauth_token.as_ref()?.as_bytes())
                    .then(|| Ok(Bytes::new()))
            }
            Self::First(mechanism) => ScramChallenge::new(mechanism, config, input, sim).map(Err),
            Self::Scram(challenge) => challenge.answer(input).map(Ok),
        }
    }
}

struct ScramChallenge {
    final_prefix: String,
    expected: Vec<u8>,
    signature: String,
}

impl ScramChallenge {
    fn new(
        mechanism: Mechanism,
        config: &SaslConfig,
        input: &str,
        sim: &Sim,
    ) -> Option<(Self, Bytes)> {
        let first = input.strip_prefix("n,,")?;
        let (user, nonce) = first.strip_prefix("n=")?.split_once(",r=")?;
        if nonce.is_empty() || !nonce.bytes().all(|c| c.is_ascii_graphic() && c != b',') {
            return None;
        }
        let user = unescape_user(user)?;
        let password = config.passwords.get(&user)?;
        let mut random = [0; 32];
        sim.dice().fill(&mut random);
        let salt = &random[..16];
        let nonce = format!("{nonce}{}", BASE64.encode(&random[16..]));
        let challenge = format!("r={nonce},s={},i=4096", BASE64.encode(salt));
        let final_prefix = format!("c=biws,r={nonce}");
        let transcript = format!("{first},{challenge},{final_prefix}");
        // RFC 5802: derive the expected proof and the server's signature using the same transcript.
        macro_rules! signatures {
            ($hash:ty, $size:expr) => {{
                let mut salted = [0; $size];
                pbkdf2::pbkdf2_hmac::<$hash>(password.as_bytes(), salt, 4096, &mut salted);
                let hmac = |key: &[u8], data: &[u8]| {
                    let mut mac =
                        Hmac::<$hash>::new_from_slice(key).expect("HMAC accepts any key size");
                    mac.update(data);
                    mac.finalize().into_bytes()
                };
                let client = hmac(&salted, b"Client Key");
                let proof = hmac(&<$hash>::digest(client), transcript.as_bytes());
                let expected = client
                    .iter()
                    .zip(proof)
                    .map(|(key, sig)| key ^ sig)
                    .collect();
                let server = hmac(&salted, b"Server Key");
                (
                    expected,
                    BASE64.encode(hmac(&server, transcript.as_bytes())),
                )
            }};
        }
        let (expected, signature) = match mechanism {
            Mechanism::Scram256 => signatures!(Sha256, 32),
            Mechanism::Scram512 => signatures!(Sha512, 64),
            _ => return None,
        };
        Some((
            Self {
                final_prefix,
                expected,
                signature,
            },
            challenge.into(),
        ))
    }

    fn answer(self, input: &str) -> Option<Bytes> {
        let proof = BASE64
            .decode(
                input
                    .strip_prefix(&self.final_prefix)?
                    .strip_prefix(",p=")?,
            )
            .ok()?;
        matches(&proof, &self.expected).then(|| format!("v={}", self.signature).into())
    }
}

fn matches(actual: &[u8], expected: &[u8]) -> bool {
    bool::from(actual.ct_eq(expected))
}

fn unescape_user(mut name: &str) -> Option<String> {
    let mut out = String::new();
    while let Some((prefix, remaining)) = name.split_once('=') {
        out.push_str(prefix);
        if let Some(rest) = remaining.strip_prefix("3D") {
            name = rest;
            out.push('=');
        } else if let Some(rest) = remaining.strip_prefix("2C") {
            name = rest;
            out.push(',');
        } else {
            return None;
        }
    }
    out.push_str(name);
    Some(out)
}
