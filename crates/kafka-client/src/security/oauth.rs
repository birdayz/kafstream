//! Tokens for OAUTHBEARER: where they come from, and new ones before the old ones expire.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use bytes::Bytes;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use serde_json::Value;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::network::Network;
use crate::{Error, Result};

/// So long after an attempt without a new token comes the next one, as in Java.
const RETRY: Duration = Duration::from_secs(10);

/// Shows the broker who we are.
#[derive(Clone)]
pub struct Token {
    value: String,
    /// In milliseconds since 1970.
    issued: Option<i64>,
    expires: Option<i64>,
    extensions: BTreeMap<String, String>,
}

impl std::fmt::Debug for Token {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Who knows the token can use it.
        f.debug_struct("Token")
            .field("issued", &self.issued)
            .field("expires", &self.expires)
            .field("extensions", &self.extensions)
            .finish()
    }
}

impl Token {
    /// Without [`Token::expires_at`] it is used for one connection only.
    pub fn new(value: impl Into<String>) -> Self {
        Token {
            value: value.into().trim().to_string(),
            issued: None,
            expires: None,
            extensions: BTreeMap::new(),
        }
    }

    /// A token that says itself when it expires (JSON Web Token). Only the broker checks its signature.
    pub fn jwt(value: impl Into<String>) -> Result<Self> {
        let mut token = Token::new(value);
        let wrong = |what: &str| Error::Login(format!("the token is not valid: {what}"));
        let parts: Vec<&str> = token.value.split('.').collect();
        let [header, claims, _] = parts[..] else {
            return Err(wrong("a JWT has three parts with dots between them"));
        };
        if header.is_empty() || claims.is_empty() {
            return Err(wrong("a JWT has a header and claims"));
        }
        let claims = URL_SAFE_NO_PAD.decode(claims.trim_end_matches('=')).ok();
        let claims = claims.and_then(|c| serde_json::from_slice::<Value>(&c).ok());
        let claims = claims.ok_or_else(|| wrong("its claims are not in JSON"))?;
        // In seconds, and maybe with a fraction.
        let time = |name: &str| match claims.get(name) {
            None | Some(Value::Null) => Ok(None),
            Some(at) => match at.as_f64() {
                Some(at) if (0.0..1e14).contains(&at) => Ok(Some((at * 1000.0).round() as i64)),
                _ => Err(wrong(&format!("{name:?} is not a time"))),
            },
        };
        token.issued = time("iat")?;
        token.expires = Some(time("exp")?.ok_or_else(|| wrong("there is no \"exp\""))?);
        Ok(token)
    }

    /// When it was made, in milliseconds since 1970.
    pub fn issued_at(mut self, ms: i64) -> Self {
        self.issued = Some(ms);
        self
    }

    /// When it ends, in milliseconds since 1970. Until shortly before that, all connections use it.
    pub fn expires_at(mut self, ms: i64) -> Self {
        self.expires = Some(ms);
        self
    }

    /// Something more for the broker (KIP-342), such as the cluster that is meant.
    pub fn extension(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.extensions.insert(name.into(), value.into());
        self
    }

    /// The first message of the client.
    pub(super) fn message(&self) -> Result<Bytes> {
        let value = self.value.trim_end_matches('=');
        let allowed = |b: u8| b.is_ascii_alphanumeric() || b"-_~+/.".contains(&b);
        if value.is_empty() || !value.bytes().all(allowed) {
            return Err(Error::Login(
                "the token is empty or has characters that a token cannot have".into(),
            ));
        }
        check_extensions(&self.extensions)?;
        let mut message = format!("n,,\u{1}auth=Bearer {}", self.value);
        for (name, value) in &self.extensions {
            message += &format!("\u{1}{name}={value}");
        }
        Ok((message + "\u{1}\u{1}").into())
    }
}

pub(super) fn check_extensions(extensions: &BTreeMap<String, String>) -> Result<()> {
    for (name, value) in extensions {
        let named = !name.is_empty() && name.bytes().all(|b| b.is_ascii_alphabetic());
        if !named || name == "auth" {
            return Err(Error::Config(format!(
                "{name:?} is not a name for a SASL extension"
            )));
        }
        let allowed = |b: u8| matches!(b, b'!'..=b'~' | b' ' | b'\t' | b'\r' | b'\n');
        if value.is_empty() || !value.bytes().all(allowed) {
            return Err(Error::Config(format!(
                "the SASL extension {name} is empty or has characters that it cannot have"
            )));
        }
    }
    Ok(())
}

/// A token that is only known to be a text.
impl From<String> for Token {
    fn from(value: String) -> Self {
        Token::new(value)
    }
}

impl From<&str> for Token {
    fn from(value: &str) -> Self {
        Token::new(value)
    }
}

/// When to get a new token before the old one expires, with the defaults and limits of Java (`sasl.login.refresh.*`).
#[derive(Debug, Clone, PartialEq)]
pub struct Refresh {
    /// After this part of its lifetime, 0.5 to 1.
    pub window: f64,
    /// Up to this part of its lifetime later, 0 to 0.25, so that not everybody asks at once.
    pub jitter: f64,
    /// Not earlier than this after the last one, up to 15 minutes.
    pub min_period: Duration,
    /// So long before it expires at the latest, up to an hour.
    pub buffer: Duration,
}

impl Default for Refresh {
    fn default() -> Self {
        Refresh {
            window: 0.8,
            jitter: 0.05,
            min_period: Duration::from_secs(60),
            buffer: Duration::from_secs(300),
        }
    }
}

impl Refresh {
    pub(super) fn check(&self) -> Result<()> {
        let ok = (0.5..=1.0).contains(&self.window)
            && (0.0..=0.25).contains(&self.jitter)
            && self.min_period <= Duration::from_secs(900)
            && self.buffer <= Duration::from_secs(3600);
        match ok {
            true => Ok(()),
            false => Err(Error::Config(format!(
                "sasl.login.refresh.*: the window is 0.5 to 1, the jitter 0 to 0.25, the shortest period up to 900 seconds \
                 and the buffer up to 3600 seconds, and not {self:?}"
            ))),
        }
    }

    /// The time for the next token, if this one expires at all. `random` is from 0 to 1.
    fn next(&self, now: i64, token: &Token, random: f64) -> Option<i64> {
        let expires = token.expires?;
        let retry = now + RETRY.as_millis() as i64;
        if now > expires {
            return Some(retry);
        }
        let part = self.window + self.jitter * random;
        let after = |from: i64| from + ((expires - from) as f64 * part) as i64;
        let (min, buffer) = (
            self.min_period.as_millis() as i64,
            self.buffer.as_millis() as i64,
        );
        if now + min + buffer > expires {
            // There is not enough time for both, so neither counts.
            return Some(after(now));
        }
        let at = after(token.issued.unwrap_or(now));
        let at = at.min(expires - buffer).max(now + min);
        // Java asks again and again without a pause if the token is always so old and there is no shortest period.
        Some(if at <= now { retry } else { at })
    }
}

pub(super) type Source =
    Arc<dyn Fn(Arc<dyn Network>) -> BoxFuture<'static, Result<Token>> + Send + Sync>;

#[derive(Clone)]
enum State {
    /// Somebody needs a token, and there is none.
    Wanted,
    Here(Token),
    Failed(Error),
}

/// The tokens of a client. A task gets them, from the first connection until this is dropped.
pub(super) struct Tokens {
    shared: Arc<Shared>,
    task: Mutex<Option<JoinHandle<()>>>,
}

struct Shared {
    source: Source,
    refresh: Refresh,
    network: Arc<dyn Network>,
    state: watch::Sender<State>,
}

impl Tokens {
    pub fn new(source: Source, refresh: Refresh, network: Arc<dyn Network>) -> Self {
        Tokens {
            shared: Arc::new(Shared {
                source,
                refresh,
                network,
                state: watch::Sender::new(State::Wanted),
            }),
            task: Mutex::default(),
        }
    }

    /// The current token, or a new one if it has expired.
    ///
    /// Whoever stops waiting does not disturb the others, because the task goes on.
    pub async fn get(&self) -> Result<Token> {
        let shared = &self.shared;
        let mut state = shared.state.subscribe();
        {
            let mut task = self.task.lock();
            // It also ends together with the runtime of whoever was first.
            let runs = task.as_ref().is_some_and(|t| !t.is_finished());
            let now = shared.network.now_ms();
            shared.state.send_if_modified(|state| {
                let wanted = match state {
                    State::Wanted => false,
                    State::Failed(_) => true,
                    State::Here(token) => token.expires.is_none_or(|at| at <= now),
                };
                if wanted {
                    *state = State::Wanted;
                }
                wanted
            });
            if !runs {
                *task = Some(tokio::spawn(shared.clone().run()));
            }
        }
        let done = state.wait_for(|s| !matches!(s, State::Wanted)).await;
        match &*done.map_err(|_| Error::Closed)? {
            State::Here(token) => Ok(token.clone()),
            State::Failed(e) => Err(e.clone()),
            State::Wanted => unreachable!("we have waited until it is not"),
        }
    }
}

impl Drop for Tokens {
    fn drop(&mut self) {
        if let Some(task) = self.task.lock().take() {
            task.abort();
        }
    }
}

impl Shared {
    async fn run(self: Arc<Self>) {
        let mut state = self.state.subscribe();
        loop {
            let result = (self.source)(self.network.clone()).await;
            let now = self.network.now_ms();
            let pause = match result {
                Ok(token) => {
                    if token.expires.is_some_and(|at| at <= now) {
                        tracing::warn!(
                            "the new token for the login has expired already. Is a clock wrong?"
                        );
                    }
                    let next = self.refresh.next(now, &token, self.fraction());
                    self.state.send_replace(State::Here(token));
                    next.map(|at| Duration::from_millis((at - now).max(0) as u64))
                }
                Err(e) => {
                    // The old token may be good for some more time, and nobody has to know.
                    let waiting = self.state.send_if_modified(|state| {
                        let wanted = matches!(state, State::Wanted);
                        if wanted {
                            *state = State::Failed(e.clone());
                        }
                        wanted
                    });
                    if !waiting {
                        tracing::warn!("no new token for the login, trying again: {e}");
                    }
                    Some(RETRY)
                }
            };
            tokio::select! {
                biased;
                _ = state.wait_for(|s| matches!(s, State::Wanted)) => {}
                () = tokio::time::sleep(pause.unwrap_or_default()), if pause.is_some() => {}
            }
        }
    }

    fn fraction(&self) -> f64 {
        let random = self.network.random();
        let random = u32::from_be_bytes([random[0], random[1], random[2], random[3]]);
        f64::from(random) / f64::from(u32::MAX)
    }
}

/// Claims of a token without a signature, for a broker that is only there for development.
pub(super) fn unsecured(now: i64, lifetime: Duration, claims: &[(String, Value)]) -> Result<Token> {
    let issued = now as f64 / 1000.0;
    let mut all = serde_json::Map::from_iter(claims.iter().cloned());
    all.insert("iat".into(), issued.into());
    all.insert("exp".into(), (issued + lifetime.as_secs_f64()).into());
    let encode = |json: &str| URL_SAFE_NO_PAD.encode(json);
    let claims = encode(&Value::Object(all).to_string());
    Token::jwt(format!("{}.{claims}.", encode(r#"{"alg":"none"}"#)))
}

#[cfg(test)]
mod tests {
    //! Many of these come from Apache Kafka 4.1.1, see `tests/java/LICENSE-kafka`.

    use std::io;
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

    use tokio::time::Instant;

    use super::*;
    use crate::network::{ReadHalf, Socket, WriteHalf};

    const MINUTE: u64 = 60;
    const NOW: i64 = 1_800_000_000_000;

    /// Only a clock.
    struct Clock(Instant);

    impl Network for Clock {
        fn connect<'a>(
            &'a self,
            _: &'a str,
            _: &'a Socket,
        ) -> BoxFuture<'a, io::Result<(ReadHalf, WriteHalf)>> {
            unreachable!()
        }

        fn random(&self) -> [u8; 24] {
            [0; 24]
        }

        fn now_ms(&self) -> i64 {
            NOW + self.0.elapsed().as_millis() as i64
        }
    }

    /// Says how many seconds after the beginning it is asked for tokens, during that time.
    async fn asked(
        refresh: Refresh,
        during: u64,
        answer: impl Fn(usize, i64) -> Result<Token> + Send + Sync + 'static,
    ) -> Vec<u64> {
        let times = Arc::new(Mutex::new(Vec::new()));
        let start = Instant::now();
        let source: Source = {
            let times = times.clone();
            Arc::new(move |network| {
                let mut times = times.lock();
                times.push(start.elapsed().as_secs());
                let token = answer(times.len(), network.now_ms());
                Box::pin(async move { token })
            })
        };
        let tokens = Tokens::new(source, refresh, Arc::new(Clock(start)));
        tokens.get().await.unwrap();
        tokio::time::sleep(Duration::from_secs(during)).await;
        drop(tokens);
        let asked = times.lock().clone();
        // The task has ended as well.
        tokio::time::sleep(Duration::from_secs(during * 10)).await;
        assert_eq!(*times.lock(), asked);
        asked
    }

    fn refresh(window: f64, min_period: u64, buffer: u64) -> Refresh {
        Refresh {
            window,
            jitter: 0.0,
            min_period: Duration::from_secs(min_period),
            buffer: Duration::from_secs(buffer),
        }
    }

    fn good_for(minutes: u64) -> impl Fn(usize, i64) -> Result<Token> {
        move |_, now| {
            Ok(Token::new("t")
                .issued_at(now)
                .expires_at(now + (minutes * MINUTE * 1000) as i64))
        }
    }

    /// Java: ExpiringCredentialRefreshingLoginTest.testRefresh
    #[tokio::test(start_paused = true)]
    async fn a_new_token_comes_after_a_part_of_the_lifetime() {
        for refreshes in 0..3 {
            let during = (refreshes * 80 + 40) * MINUTE;
            let asked = asked(refresh(0.8, 0, 0), during, good_for(100)).await;
            let expected: Vec<_> = (0..=refreshes).map(|n| n * 80 * MINUTE).collect();
            assert_eq!(asked, expected);
        }
    }

    /// Java: ExpiringCredentialRefreshingLoginTest.testRefreshWithExpirationSmallerThanConfiguredBuffers
    #[tokio::test(start_paused = true)]
    async fn a_short_lifetime_has_no_room_for_the_limits() {
        let limits = refresh(0.8, 1 + 5 * MINUTE, 1 + 5 * MINUTE);
        let asked = asked(limits, 12 * MINUTE, good_for(10)).await;
        assert_eq!(asked, [0, 8 * MINUTE]);
    }

    /// Java: ExpiringCredentialRefreshingLoginTest.testRefreshWithExpirationSmallerThanConfiguredBuffersAndOlderCreateTime
    #[tokio::test(start_paused = true)]
    async fn a_short_lifetime_counts_from_now() {
        let limits = refresh(0.8, 1 + 5 * MINUTE, 1 + 5 * MINUTE);
        let old = |_, now: i64| {
            Ok(Token::new("t")
                .issued_at(now - 3_600_000)
                .expires_at(now + 600_000))
        };
        assert_eq!(asked(limits, 12 * MINUTE, old).await, [0, 8 * MINUTE]);
    }

    /// Java: ExpiringCredentialRefreshingLoginTest.testRefreshWithMinPeriodIntrusion
    #[tokio::test(start_paused = true)]
    async fn not_earlier_than_the_shortest_period() {
        let limits = refresh(0.8, 8 * MINUTE + 1, 0);
        let asked = asked(limits, 12 * MINUTE, good_for(10)).await;
        assert_eq!(asked, [0, 8 * MINUTE + 1]);
    }

    /// Java: ExpiringCredentialRefreshingLoginTest.testRefreshWithPreExpirationBufferIntrusion
    #[tokio::test(start_paused = true)]
    async fn not_later_than_the_buffer_before_the_end() {
        let limits = refresh(0.8, 0, 2 * MINUTE + 1);
        let asked = asked(limits, 12 * MINUTE, good_for(10)).await;
        assert_eq!(asked, [0, 8 * MINUTE - 1]);
    }

    #[test]
    fn the_time_of_the_next_token() {
        let at = |refresh: &Refresh, token: Token, random| refresh.next(NOW, &token, random);
        let hour = Token::new("t").expires_at(NOW + 3_600_000);
        let java = Refresh::default();
        assert_eq!(at(&java, hour.clone(), 0.0), Some(NOW + 2_880_000));
        assert_eq!(at(&java, hour.clone(), 1.0), Some(NOW + 3_060_000));
        assert_eq!(at(&java, Token::new("t"), 0.0), None);
        let over = Token::new("t").expires_at(NOW - 1);
        assert_eq!(at(&java, over, 0.0), Some(NOW + 10_000));
        // It is long past the time already.
        let old = hour.issued_at(NOW - 100 * 3_600_000);
        assert_eq!(at(&java, old.clone(), 0.0), Some(NOW + 60_000));
        assert_eq!(at(&refresh(0.8, 0, 0), old, 0.0), Some(NOW + 10_000));
    }

    /// If there is no new token, the old one stays, and the next attempt comes after 10 seconds.
    #[tokio::test(start_paused = true)]
    async fn a_failure_in_the_background_disturbs_nobody() {
        let answer = |n, now: i64| match n {
            2 | 3 => Err(Error::Closed),
            _ => Ok(Token::new("t").expires_at(now + 100_000)),
        };
        let asked = asked(refresh(0.8, 0, 0), 150, answer).await;
        assert_eq!(asked, [0, 80, 90, 100]);
    }

    #[tokio::test(start_paused = true)]
    async fn whoever_needs_a_token_gets_the_error_or_the_next_one() {
        let n = Arc::new(AtomicUsize::new(0));
        let source: Source = {
            let n = n.clone();
            Arc::new(move |network| {
                let n = n.fetch_add(1, Relaxed);
                Box::pin(async move {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    match n {
                        0 | 2 => Err(Error::Login("no".into())),
                        _ => Ok(Token::new("t").expires_at(network.now_ms() + 100_000)),
                    }
                })
            })
        };
        let start = Instant::now();
        let tokens = Tokens::new(source, refresh(1.0, 0, 0), Arc::new(Clock(start)));
        // One request is for all who wait, and somebody who has stopped to wait changes nothing.
        let quick = tokio::time::timeout(Duration::from_millis(500), tokens.get());
        assert!(quick.await.is_err());
        let (a, b) = tokio::join!(tokens.get(), tokens.get());
        assert!(a.is_err() && b.is_err());
        assert_eq!(n.load(Relaxed), 1);
        let (a, b) = tokio::join!(tokens.get(), tokens.get());
        assert!(a.is_ok() && b.is_ok());
        assert_eq!((n.load(Relaxed), start.elapsed().as_secs()), (2, 2));
        tokio::time::sleep(Duration::from_secs(99)).await;
        tokens.get().await.unwrap();
        assert_eq!(n.load(Relaxed), 2);
        // Now it has expired, and the attempt at that time fails. Nobody gets the old one.
        tokio::time::sleep(Duration::from_millis(1500)).await;
        assert!(tokens.get().await.is_err());
        tokens.get().await.unwrap();
        assert_eq!(n.load(Relaxed), 4);
    }

    #[tokio::test(start_paused = true)]
    async fn a_token_without_an_end_is_for_one_connection() {
        let n = Arc::new(AtomicUsize::new(0));
        let source: Source = {
            let n = n.clone();
            Arc::new(move |_| {
                let n = n.fetch_add(1, Relaxed);
                Box::pin(async move { Ok(Token::new(format!("t{n}"))) })
            })
        };
        let tokens = Tokens::new(source, Refresh::default(), Arc::new(Clock(Instant::now())));
        for n in 0..3 {
            assert_eq!(tokens.get().await.unwrap().value, format!("t{n}"));
        }
        tokio::time::sleep(Duration::from_secs(86_400)).await;
        assert_eq!(n.load(Relaxed), 3);
    }

    fn text(token: &Token) -> String {
        String::from_utf8(token.message().unwrap().to_vec()).unwrap()
    }

    /// Java: OAuthBearerClientInitialResponseTest.testBuildClientResponseToBytes, OAuthBearerSaslClientTest.testAttachesExtensionsToFirstClientMessage, OAuthBearerSaslClientTest.testNoExtensionsDoesNotAttachAnythingToFirstClientMessage
    #[test]
    fn the_first_message() {
        let token = Token::new("123.345.567");
        assert_eq!(text(&token), "n,,\u{1}auth=Bearer 123.345.567\u{1}\u{1}");
        let token = token.extension("nineteen", "42");
        assert_eq!(
            text(&token),
            "n,,\u{1}auth=Bearer 123.345.567\u{1}nineteen=42\u{1}\u{1}"
        );
    }

    /// Java: OAuthBearerClientInitialResponseTest.testThrowsSaslExceptionOnInvalidExtensionKey, OAuthBearerSaslClientTest.testWrapsExtensionsCallbackHandlingErrorInSaslExceptionInFirstClientMessage
    #[test]
    fn extensions_with_wrong_names_or_values() {
        for (name, value) in [
            ("19", "42"),
            ("", "42"),
            ("a.b", "42"),
            ("auth", "42"),
            ("a", ""),
            ("a", "Çalifornia"),
            ("a", "1\u{1}auth=Bearer x"),
        ] {
            let token = Token::new("t").extension(name, value);
            assert!(token.message().is_err(), "{name}={value}");
        }
        text(&Token::new("t").extension("propA", "valueA1, valueA2"));
    }

    /// Java: OAuthBearerClientInitialResponseTest.testCharSupportForRfc6750Token
    #[test]
    fn characters_of_a_token() {
        text(&Token::new(
            "vF-9.df_t4qm~Tc2Nvb3RlckBhbHR+hdmlzdGEuY29/tCg==",
        ));
        text(&Token::new(" abc\n"));
        for wrong in ["", "=", "a b", "a=b", "a\u{1}b", "ä"] {
            let e = Token::new(wrong).message().unwrap_err();
            assert!(matches!(e, Error::Login(_)), "{wrong}");
        }
    }

    fn jwt(claims: &str) -> String {
        let part = |json: &str| URL_SAFE_NO_PAD.encode(json);
        format!("{}.{}.sign", part(r#"{"alg":"none"}"#), part(claims))
    }

    /// Java: JwtValidatorTest.testNull, JwtValidatorTest.testEmptyString, JwtValidatorTest.testWhitespace, JwtValidatorTest.testEmptySections, JwtValidatorTest.testMissingHeader, JwtValidatorTest.testMissingPayload
    #[test]
    fn a_token_that_is_no_jwt() {
        let right = jwt(r#"{"exp":1}"#);
        let [header, claims, _] = right.split('.').collect::<Vec<_>>()[..] else {
            unreachable!()
        };
        for wrong in [
            "".to_string(),
            "    ".into(),
            "..".into(),
            "abc".into(),
            format!(".{claims}."),
            format!("{header}.."),
            format!("{header}.{claims}"),
            format!("{header}.!."),
            format!("{header}.{}.", URL_SAFE_NO_PAD.encode("text")),
        ] {
            let e = Token::jwt(&*wrong).unwrap_err().to_string();
            assert!(e.contains("the token is not valid"), "{wrong}: {e}");
        }
        Token::jwt(right).unwrap();
    }

    /// Java: ClaimValidationUtilsTest.testValidateExpiration, ClaimValidationUtilsTest.testValidateExpirationAllowsZero, ClaimValidationUtilsTest.testValidateExpirationDisallowsNegatives, ClaimValidationUtilsTest.testValidateExpirationDisallowsNull, ClaimValidationUtilsTest.testValidateIssuedAt, ClaimValidationUtilsTest.testValidateIssuedAtAllowsNull, ClaimValidationUtilsTest.testValidateIssuedAtAllowsZero, ClaimValidationUtilsTest.testValidateIssuedAtDisallowsNegatives, OAuthBearerUnsecuredJwsTest.validClaims
    #[test]
    fn the_times_in_a_jwt() {
        let read = |claims: &str| Token::jwt(jwt(claims)).map(|t| (t.issued, t.expires));
        for (claims, issued, expires) in [
            (r#"{"exp":0}"#, None, 0),
            (r#"{"exp":100}"#, None, 100_000),
            (r#"{"exp":100,"iat":null}"#, None, 100_000),
            (r#"{"exp":100,"iat":0}"#, Some(0), 100_000),
            (r#"{"exp":300.3,"iat":100.1}"#, Some(100_100), 300_300),
        ] {
            assert_eq!(read(claims).unwrap(), (issued, Some(expires)), "{claims}");
        }
        for claims in [
            "{}",
            r#"{"exp":null}"#,
            r#"{"exp":-1}"#,
            r#"{"exp":"1"}"#,
            r#"{"exp":1e300}"#,
            r#"{"exp":1,"iat":-1}"#,
            "[]",
        ] {
            assert!(read(claims).is_err(), "{claims}");
        }
    }

    #[test]
    fn a_token_is_not_in_a_log() {
        let token = Token::new("secret").expires_at(1);
        assert!(!format!("{token:?}").contains("secret"));
    }
}
