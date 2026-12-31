//! Tokens from an OAuth or OpenID provider, for the secret of this client (KIP-768).

use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{Request, StatusCode, Uri};
use hyper_util::rt::TokioIo;
use serde_json::Value;
use tokio::time::{Instant, timeout};

use super::oauth::{Source, Token, check_extensions};
use super::tls::{self, Tls};
use crate::network::{Network, Socket};
use crate::{Error, Result};

/// An answer with a token is much smaller.
const MAX_ANSWER: usize = 1 << 20;

/// How to get tokens with the grant `client_credentials`, with the defaults of Java.
#[derive(Clone)]
pub struct ClientCredentials {
    /// With `http` or `https` (`sasl.oauthbearer.token.endpoint.url`).
    pub endpoint: String,
    pub client_id: String,
    pub client_secret: String,
    pub scope: Option<String>,
    /// For the endpoint. Without it, we trust whom the operating system trusts.
    pub tls: Option<Tls>,
    /// For the broker, together with each token (KIP-342).
    pub extensions: BTreeMap<String, String>,
    /// Whether the ID and the secret are encoded as in a URL, as RFC 6749 wants it (`sasl.oauthbearer.header.urlencode`).
    pub url_encode_header: bool,
    pub connect_timeout: Duration,
    /// For the whole answer.
    pub read_timeout: Duration,
    /// The first pause after a failure. Each is twice as long as the one before.
    pub retry_backoff: Duration,
    /// After this time there is no other attempt.
    pub retry_backoff_max: Duration,
}

impl ClientCredentials {
    pub fn new(
        endpoint: impl Into<String>,
        client_id: impl Into<String>,
        client_secret: impl Into<String>,
    ) -> Self {
        ClientCredentials {
            endpoint: endpoint.into(),
            client_id: client_id.into(),
            client_secret: client_secret.into(),
            scope: None,
            tls: None,
            extensions: BTreeMap::new(),
            url_encode_header: false,
            // Java has no limits here, and waits forever.
            connect_timeout: Duration::from_secs(10),
            read_timeout: Duration::from_secs(30),
            retry_backoff: Duration::from_millis(100),
            retry_backoff_max: Duration::from_secs(10),
        }
    }

    pub(super) fn source(self) -> Result<Source> {
        let wrong = |what: String| Error::Config(what);
        let uri: Uri = self.endpoint.trim().parse().map_err(|e| {
            wrong(format!(
                "the token endpoint {:?} is no URL: {e}",
                self.endpoint
            ))
        })?;
        let https = match uri.scheme_str() {
            Some("https") => true,
            Some("http") => false,
            _ => {
                return Err(wrong(format!(
                    "the token endpoint {:?} is not with http or https",
                    self.endpoint
                )));
            }
        };
        let host = uri.host().unwrap_or_default();
        let addr = format!(
            "{host}:{}",
            uri.port_u16().unwrap_or(if https { 443 } else { 80 })
        );
        if self.retry_backoff_max < self.retry_backoff {
            return Err(wrong(
                "sasl.login.retry.backoff.max.ms is less than sasl.login.retry.backoff.ms".into(),
            ));
        }
        check_extensions(&self.extensions)?;
        let (authorization, body) = self.format()?;
        let tls = match https {
            true => Some(self.tls.clone().map_or_else(Tls::system, Ok)?),
            false => None,
        };
        let post = Arc::new(Post {
            uri,
            addr,
            tls,
            authorization,
            body,
            config: self,
        });
        Ok(Arc::new(move |network| {
            let post = post.clone();
            Box::pin(async move { post.token(network).await })
        }))
    }

    /// The header that says who we are, and the body.
    fn format(&self) -> Result<(String, String)> {
        let (mut id, mut secret) = (
            self.client_id.trim().into(),
            self.client_secret.trim().into(),
        );
        for (value, name) in [(&id, "ID"), (&secret, "secret")] {
            let value: &String = value;
            if value.is_empty() {
                return Err(Error::Config(format!(
                    "the {name} of the OAuth client is empty"
                )));
            }
        }
        let scope = self
            .scope
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let mut scope = scope.map(String::from);
        if self.url_encode_header {
            (id, secret) = (url_encode(&id), url_encode(&secret));
            scope = scope.map(|s| url_encode(&s));
        }
        let header = format!("Basic {}", BASE64.encode(format!("{id}:{secret}")));
        let mut body = "grant_type=client_credentials".to_string();
        if let Some(scope) = scope {
            body += &format!("&scope={scope}");
        }
        Ok((header, body))
    }
}

/// As `java.net.URLEncoder` does it.
fn url_encode(text: &str) -> String {
    let mut out = String::new();
    for b in text.bytes() {
        match b {
            b' ' => out.push('+'),
            b if b.is_ascii_alphanumeric() || b"-_.*".contains(&b) => out.push(b.into()),
            b => out += &format!("%{b:02X}"),
        }
    }
    out
}

struct Post {
    uri: Uri,
    addr: String,
    tls: Option<Tls>,
    authorization: String,
    body: String,
    config: ClientCredentials,
}

impl Post {
    async fn token(&self, network: Arc<dyn Network>) -> Result<Token> {
        let c = &self.config;
        let answer = retry(c.retry_backoff, c.retry_backoff_max, || {
            self.attempt(&*network)
        });
        let token = Token::jwt(access_token(&answer.await?)?)?;
        let extensions = c.extensions.iter();
        Ok(extensions.fold(token, |t, (name, value)| t.extension(name, value)))
    }

    async fn attempt(&self, network: &dyn Network) -> Result<Bytes> {
        let connect = async {
            let (r, w) = network.connect(&self.addr, &Socket::default()).await?;
            match &self.tls {
                None => Ok::<_, Error>((r, w)),
                Some(tls) => {
                    let config = tls.within(network.tls())?;
                    let (r, w, _) = tls::connect(config, &self.addr, r, w).await?;
                    Ok((r, w))
                }
            }
        };
        let connected = timeout(self.config.connect_timeout, connect).await;
        let (r, w) =
            connected.map_err(|_| Error::Timeout("a connection to the token endpoint"))??;
        let exchange = async {
            let io = TokioIo::new(tokio::io::join(r, w));
            let (mut sender, conn) = hyper::client::conn::http1::handshake(io).await?;
            let mut path = self.uri.path_and_query().map_or("/", |p| p.as_str());
            if path.is_empty() {
                path = "/";
            }
            let host = self.uri.authority().map_or("", |a| a.as_str());
            // Without a user and a password before it.
            let host = host.rsplit_once('@').map_or(host, |(_, host)| host);
            let request = Request::post(path)
                .header("Host", host)
                .header("Accept", "application/json")
                .header("Authorization", &self.authorization)
                .header("Cache-Control", "no-cache")
                .header("Content-Type", "application/x-www-form-urlencoded")
                .header("Connection", "close")
                .body(Full::new(Bytes::from(self.body.clone())))?;
            let answer = async {
                let answer = sender.send_request(request).await?;
                let status = answer.status();
                let body = Limited::new(answer.into_body(), MAX_ANSWER);
                Ok::<_, Failure>((status, body.collect().await?.to_bytes()))
            };
            // The connection only moves while somebody polls it.
            tokio::pin!(answer);
            let mut conn = std::pin::pin!(conn);
            tokio::select! {
                biased;
                answer = &mut answer => answer,
                // Many providers just close the connection after the answer. That is no reason to throw it away.
                end = &mut conn => match (answer.await, end) {
                    (Err(_), Err(end)) => Err(end.into()),
                    (answer, _) => answer,
                },
            }
        };
        let answer = timeout(self.config.read_timeout, exchange).await;
        let answer = answer.map_err(|_| Error::Timeout("an answer of the token endpoint"))?;
        let (status, body) = answer.map_err(|e| Error::from(io::Error::other(e)))?;
        check(&self.uri, status, body)
    }
}

type Failure = Box<dyn std::error::Error + Send + Sync>;

fn check(uri: &Uri, status: StatusCode, body: Bytes) -> Result<Bytes> {
    let failed = |why: String| format!("the token endpoint {uri} answers {status}: {why}");
    match status.as_u16() {
        200 | 201 if !body.is_empty() => Ok(body),
        200 | 201 => Err(io::Error::other(failed("nothing".into())).into()),
        // These will be the same the next time. All others are tried again, as in Java.
        400..=407 | 409..=415 | 501 | 505 => Err(Error::Login(failed(reason(&body)))),
        _ => Err(io::Error::other(failed(reason(&body))).into()),
    }
}

/// What the provider says about an error, in one of the two usual forms.
fn reason(body: &[u8]) -> String {
    let text = String::from_utf8_lossy(body);
    let json: Value = serde_json::from_slice(body).unwrap_or_default();
    for (error, more) in [
        ("error", "error_description"),
        ("errorCode", "errorSummary"),
    ] {
        if let Some(error) = json.get(error) {
            let more = json.get(more).unwrap_or(&Value::Null);
            return format!("{error} - {more}");
        }
    }
    match text.trim() {
        "" => "no reason".into(),
        text => text.chars().take(1000).collect(),
    }
}

fn access_token(answer: &[u8]) -> Result<String> {
    let json: Value = serde_json::from_slice(answer)
        .map_err(|e| Error::Login(format!("the answer of the token endpoint is not JSON: {e}")))?;
    let names = ["access_token", "id_token"];
    let mut tokens = names
        .iter()
        .filter_map(|n| json.get(n)?.as_str().map(str::trim));
    let token = tokens.find(|t| !t.is_empty()).map(String::from);
    // The answer itself can have something secret in it.
    token.ok_or_else(|| Error::Login("the answer of the token endpoint has no access_token".into()))
}

/// Tries again with longer and longer pauses, until `max` is over in total. Then it returns the first error, or the one that
/// is final.
async fn retry<T, F: Future<Output = Result<T>>>(
    first_pause: Duration,
    max: Duration,
    mut attempt: impl FnMut() -> F,
) -> Result<T> {
    let end = Instant::now() + max;
    let mut pause = first_pause;
    let mut first = None;
    loop {
        let error = match attempt().await {
            Ok(done) => return Ok(done),
            Err(e) => e,
        };
        let left = end.saturating_duration_since(Instant::now());
        if !error.is_retriable() {
            return Err(error);
        }
        let again = !pause.min(left).is_zero();
        tracing::debug!("no token: {error}");
        let error = first.get_or_insert(error);
        if !again {
            return Err(error.clone());
        }
        tokio::time::sleep(pause.min(left)).await;
        pause *= 2;
    }
}

#[cfg(test)]
mod tests {
    //! Many of these come from Apache Kafka 4.1.1, see `tests/java/LICENSE-kafka`.

    use super::*;

    fn credentials(id: &str, secret: &str) -> ClientCredentials {
        ClientCredentials::new("http://localhost/token", id, secret)
    }

    /// Java: ClientCredentialsRequestFormatterTest.testFormatAuthorizationHeaderEncoding, DefaultJwtRetrieverTest.testUrlencodeHeader
    #[test]
    fn the_header_with_the_secret() {
        let secret = "9Q|0`8i~ute-n9ksjLWb\\50\"AX@UUED5E";
        let c = credentials("SOME_RANDOM_LONG_USER_01234", secret);
        assert_eq!(
            c.format().unwrap().0,
            "Basic U09NRV9SQU5ET01fTE9OR19VU0VSXzAxMjM0OjlRfDBgOGl+dXRlLW45a3NqTFdiXDUwIkFYQFVVRUQ1RQ=="
        );
        let mut c = credentials("user!@~'", "secret-(*)!");
        c.url_encode_header = true;
        assert_eq!(
            c.format().unwrap().0,
            "Basic dXNlciUyMSU0MCU3RSUyNzpzZWNyZXQtJTI4KiUyOSUyMQ=="
        );
    }

    /// Java: ClientCredentialsRequestFormatterTest.testFormatterMissingValues
    #[test]
    fn an_id_and_a_secret_are_needed() {
        for id in ["", "  ", "jdoe"] {
            for secret in ["", "  ", "secret"] {
                let ok = credentials(id, secret).format().is_ok();
                assert_eq!(ok, id == "jdoe" && secret == "secret");
            }
        }
    }

    /// Java: ClientCredentialsRequestFormatterTest.testScopeEscaping, ClientCredentialsRequestFormatterTest.testMissingScopes
    #[test]
    fn the_body_with_the_scope() {
        for (scope, encode, sent) in [
            (Some("earth is great!"), true, "&scope=earth+is+great%21"),
            (
                Some("what on earth?!?!?"),
                true,
                "&scope=what+on+earth%3F%21%3F%21%3F",
            ),
            (Some("earth is great!"), false, "&scope=earth is great!"),
            (None, true, ""),
            (Some(""), false, ""),
            (Some("  "), true, ""),
        ] {
            let mut c = credentials("jdoe", "secret");
            c.scope = scope.map(String::from);
            c.url_encode_header = encode;
            let body = c.format().unwrap().1;
            assert_eq!(body, format!("grant_type=client_credentials{sent}"));
        }
    }

    /// Java: ConfigurationUtilsTest.testUrl, ConfigurationUtilsTest.testUrlWithSuperfluousWhitespace, ConfigurationUtilsTest.testUrlCaseInsensitivity, ConfigurationUtilsTest.testUrlFullPath, ConfigurationUtilsTest.testUrlMissingProtocol, ConfigurationUtilsTest.testUrlInvalidProtocol, ConfigurationUtilsTest.testUrlEmptyString, ConfigurationUtilsTest.testUrlWhitespace
    #[test]
    fn urls_of_a_token_endpoint() {
        for (url, ok) in [
            ("http://www.example.com", true),
            ("  http://www.example.com  ", true),
            ("HTTPS://WWW.EXAMPLE.COM", true),
            ("https://myidp.example.com/oauth2/default/v1/token", true),
            ("www.example.com", false),
            ("ftp://ftp.example.com", false),
            ("", false),
            ("    ", false),
        ] {
            let c = ClientCredentials::new(url, "id", "secret");
            assert_eq!(c.source().is_ok(), ok, "{url:?}");
        }
    }

    /// Java: JwtResponseParserTest.testParseJwt, JwtResponseParserTest.testParseJwtEmptyAccessToken, JwtResponseParserTest.testParseJwtInvalidJson, JwtResponseParserTest.testParseJwtMissingAccessToken
    #[test]
    fn the_token_in_an_answer() {
        for (answer, token) in [
            (r#"{"access_token":"abc"}"#, Some("abc")),
            (r#"{"access_token":" abc ","id_token":"x"}"#, Some("abc")),
            (r#"{"access_token":"","id_token":"x"}"#, Some("x")),
            (r#"{"access_token":""}"#, None),
            (r#"{"access_token":7}"#, None),
            (r#"{"sub":"jdoe"}"#, None),
            ("not valid JSON", None),
        ] {
            let read = access_token(answer.as_bytes());
            assert_eq!(read.ok().as_deref(), token, "{answer}");
        }
    }

    /// Java: HttpJwtRetrieverTest.test, HttpJwtRetrieverTest.testEmptyResponse, HttpJwtRetrieverTest.testErrorResponseUnretryableCode, HttpJwtRetrieverTest.testErrorResponseRetryableCode, HttpJwtRetrieverTest.testErrorResponseIsInvalidJson
    #[test]
    fn answers_that_are_final() {
        let uri = Uri::from_static("http://localhost/token");
        let read = |status: u16, body: &'static str| {
            check(&uri, StatusCode::from_u16(status).unwrap(), body.into())
        };
        assert_eq!(read(200, "Hiya, buddy").unwrap(), "Hiya, buddy");
        assert!(read(200, "").unwrap_err().is_retriable());
        let body = r#"{"error":"some_arg", "error_description":"some problem with arg"}"#;
        for (status, again) in [
            (400, false),
            (401, false),
            (500, true),
            (503, true),
            (429, true),
            (408, true),
        ] {
            let e = read(status, body).unwrap_err();
            assert_eq!(e.is_retriable(), again, "{status}");
            let why = r#""some_arg" - "some problem with arg""#;
            assert!(e.to_string().contains(why), "{e}");
        }
        let body = r#"{"errorCode":"some_arg", "errorSummary":"some problem"}"#;
        let e = read(500, body).unwrap_err().to_string();
        assert!(e.contains(r#""some_arg" - "some problem""#), "{e}");
        let e = read(500, "non json error output").unwrap_err().to_string();
        assert!(e.contains("non json error output"), "{e}");
    }

    /// Calls with these results, one after the other. Says how long it took.
    async fn attempts(pause: u64, max: u64, results: &[Result<()>]) -> (Result<()>, u64) {
        let start = Instant::now();
        let mut results = results.iter().cloned();
        let ms = Duration::from_millis;
        let result = retry(ms(pause), ms(max), || {
            let next = results.next().expect("no more attempts");
            async move { next }
        });
        (result.await, start.elapsed().as_millis() as u64)
    }

    /// Java: RetryTest.test, RetryTest.testIOExceptionFailure, RetryTest.testUseMaxTimeout, RetryTest.testRuntimeExceptionFailureOnFirstAttempt, RetryTest.testRuntimeExceptionFailureOnLastAttempt
    #[tokio::test(start_paused = true)]
    async fn pauses_between_attempts() {
        let lost = || Err(Error::Closed);
        let last = || Err(Error::Login("no".into()));
        let (result, ms) = attempts(1000, 10_000, &[lost(), lost(), lost(), Ok(())]).await;
        assert!(result.is_ok());
        assert_eq!(ms, 7000);
        let (result, ms) = attempts(1000, 6999, &[lost(), lost(), lost(), lost()]).await;
        assert!(matches!(result, Err(Error::Closed)));
        assert_eq!(ms, 6999);
        let (result, ms) = attempts(5000, 5000, &[lost(), lost()]).await;
        assert!(result.is_err());
        assert_eq!(ms, 5000);
        let (result, ms) = attempts(1000, 10_000, &[last()]).await;
        assert!(result.is_err());
        assert_eq!(ms, 0);
        // The last error decides that it is over.
        let (result, ms) = attempts(1000, 10_000, &[lost(), lost(), last()]).await;
        assert!(matches!(result, Err(Error::Login(_))));
        assert_eq!(ms, 3000);
    }
}
