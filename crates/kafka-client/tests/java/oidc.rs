//! Tokens from an OAuth provider over HTTP, in the simulation. From `HttpJwtRetrieverTest` and others.

use std::collections::VecDeque;
use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use futures::future::BoxFuture;
use kafka_client::client::Lane;
use kafka_client::conn::Conn;
use kafka_client::network::{Network, ReadHalf, Socket, TlsWorld, WriteHalf};
use kafka_client::{Client, Result, Security};
use kafka_sim::SaslConfig;
use kafka_sim::tls::{Listener, Subject};
use rustls::ServerConfig;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::ssl::{BROKER, Net, World, config, refused, run, settings};

/// What the provider does with a request.
#[derive(Clone)]
enum Answer {
    /// Status and body.
    Http(u16, String),
    /// Ends the connection.
    Closes,
    Hangs,
}

/// The network of the simulation, with a provider at `idp.example.com`.
struct WithProvider {
    net: Net,
    tls: Option<Arc<ServerConfig>>,
    /// The last one is for all further requests.
    answers: Mutex<VecDeque<Answer>>,
    requests: Arc<Mutex<Vec<(String, String)>>>,
}

impl WithProvider {
    fn new(world: &World, answers: &[Answer]) -> Self {
        WithProvider {
            net: world.network(),
            tls: None,
            answers: Mutex::new(answers.iter().cloned().collect()),
            requests: Arc::default(),
        }
    }

    fn requests(&self) -> Vec<(String, String)> {
        self.requests.lock().unwrap().clone()
    }
}

impl Network for WithProvider {
    fn connect<'a>(
        &'a self,
        addr: &'a str,
        socket: &'a Socket,
    ) -> BoxFuture<'a, io::Result<(ReadHalf, WriteHalf)>> {
        if !addr.starts_with("idp.example.com:") {
            return self.net.connect(addr, socket);
        }
        let mut answers = self.answers.lock().unwrap();
        let answer = match answers.len() {
            1 => answers[0].clone(),
            _ => answers.pop_front().unwrap(),
        };
        let (near, far) = tokio::io::duplex(1 << 16);
        let (requests, tls) = (self.requests.clone(), self.tls.clone());
        tokio::spawn(async move {
            match tls {
                None => serve(far, answer, &requests).await,
                Some(tls) => {
                    if let Ok(io) = tokio_rustls::TlsAcceptor::from(tls).accept(far).await {
                        serve(io, answer, &requests).await;
                    }
                }
            }
        });
        let (r, w) = tokio::io::split(near);
        Box::pin(async { Ok((Box::new(r) as ReadHalf, Box::new(w) as WriteHalf)) })
    }

    fn random(&self) -> [u8; 24] {
        self.net.random()
    }

    fn now_ms(&self) -> i64 {
        self.net.now_ms()
    }

    fn tls(&self) -> Option<TlsWorld> {
        self.net.tls()
    }
}

async fn serve(
    mut io: impl AsyncRead + AsyncWrite + Unpin,
    answer: Answer,
    requests: &Mutex<Vec<(String, String)>>,
) {
    let mut all = Vec::new();
    let (head, body) = loop {
        let mut buf = [0; 1024];
        let n = io.read(&mut buf).await.unwrap_or(0);
        if n == 0 {
            return;
        }
        all.extend(&buf[..n]);
        let text = String::from_utf8(all.clone()).unwrap();
        let Some((head, body)) = text.split_once("\r\n\r\n") else {
            continue;
        };
        let lower = head.to_ascii_lowercase();
        let length = lower.split("content-length: ").nth(1).unwrap();
        let length = length.lines().next().unwrap().parse::<usize>().unwrap();
        if body.len() == length {
            break (head.to_string(), body.to_string());
        }
    };
    requests.lock().unwrap().push((head, body));
    match answer {
        Answer::Http(status, body) => {
            let head = format!(
                "HTTP/1.1 {status} X\r\nContent-Length: {}\r\n\r\n",
                body.len()
            );
            io.write_all((head + &body).as_bytes()).await.unwrap();
            let _ = io.shutdown().await;
        }
        Answer::Closes => {}
        Answer::Hangs => std::future::pending().await,
    }
}

/// A token for an hour, as brokers for development believe it.
fn token(world: &World) -> String {
    let part = |json: String| URL_SAFE_NO_PAD.encode(json);
    let now = world.sim.now_ms() / 1000;
    let claims = format!(r#"{{"sub":"me","iat":{now},"exp":{}}}"#, now + 3600);
    format!("{}.{}.", part(r#"{"alg":"none"}"#.into()), part(claims))
}

fn good(world: &World) -> Answer {
    Answer::Http(200, format!(r#"{{"access_token":"{}"}}"#, token(world)))
}

fn world() -> World {
    let world = World::new(1);
    world.cluster.set_sasl(SaslConfig {
        oauth_unsecured: true,
        ..Default::default()
    });
    world
}

fn with(url: &str, more: &[(&str, &str)]) -> Security {
    let all = [
        ("security.protocol", "SASL_PLAINTEXT"),
        ("sasl.mechanism", "OAUTHBEARER"),
        ("sasl.oauthbearer.token.endpoint.url", url),
        ("sasl.oauthbearer.client.credentials.client.id", "me"),
        (
            "sasl.oauthbearer.client.credentials.client.secret",
            "secret",
        ),
    ];
    settings(&[&all, more].concat()).unwrap()
}

async fn connect(network: &Arc<WithProvider>, security: &Security) -> Result<Conn> {
    Conn::connect(&config(network.clone(), security), BROKER).await
}

/// Java: OAuthBearerLoginCallbackHandlerTest.testHandleTokenCallback, DefaultJwtRetrieverTest.testConfigureWithAccessClientCredentials
#[test]
fn a_token_for_a_secret() {
    run(async || {
        let world = world();
        let network = Arc::new(WithProvider::new(&world, &[good(&world)]));
        let security = with(
            "http://idp.example.com/oauth2/token?tenant=1",
            &[("sasl.oauthbearer.scope", "kafka")],
        );
        let client = Client::new(config(network.clone(), &security)).unwrap();
        client.update_metadata(&[]).await.unwrap();
        for broker in 0..3 {
            client.conn(broker, Lane::Control).await.unwrap();
        }
        // One token is enough for all.
        let [(head, body)] = &network.requests()[..] else {
            panic!("{:?}", network.requests());
        };
        assert!(head.starts_with("POST /oauth2/token?tenant=1 HTTP/1.1\r\n"));
        let head = head.to_ascii_lowercase();
        for line in [
            "host: idp.example.com",
            "accept: application/json",
            "content-type: application/x-www-form-urlencoded",
            // me:secret
            "authorization: basic bwu6c2vjcmv0",
        ] {
            assert!(head.lines().any(|l| l == line), "{line} in {head}");
        }
        assert_eq!(body, "grant_type=client_credentials&scope=kafka");
    });
}

/// Java: HttpJwtRetrieverTest.testErrorReadingResponse, OAuthBearerLoginCallbackHandlerTest.testInvalidAccessToken, OAuthBearerLoginCallbackHandlerTest.testMissingAccessToken
#[test]
fn a_provider_with_problems() {
    run(async || {
        let world = world();
        let security = with("http://idp.example.com/token", &[]);
        let error = |status| {
            let body = r#"{"error":"invalid_client","error_description":"who?"}"#;
            Answer::Http(status, body.into())
        };
        let network = |answers: &[Answer]| Arc::new(WithProvider::new(&world, answers));
        // It comes back.
        let all = [error(503), Answer::Closes, error(500), good(&world)];
        let some = network(&all);
        connect(&some, &security).await.unwrap();
        assert_eq!(some.requests().len(), 4);
        // It does not know us, so there is no second attempt.
        let some = network(&[error(401)]);
        refused(
            connect(&some, &security).await,
            r#""invalid_client" - "who?""#,
        );
        assert_eq!(some.requests().len(), 1);
        // Something else than a token.
        for body in [
            "<html>",
            "{}",
            r#"{"access_token":"this isn't valid"}"#,
            r#"{"access_token":"this.isn't.valid"}"#,
            // Claims that are {}.
            r#"{"access_token":"e30.e30.e30"}"#,
        ] {
            let some = network(&[Answer::Http(200, body.into())]);
            refused(connect(&some, &security).await, "token");
        }
        // It never comes back. Somebody may try again later.
        for answer in [error(503), Answer::Closes, Answer::Hangs] {
            let e = connect(&network(&[answer]), &security).await;
            assert!(e.err().unwrap().is_retriable());
        }
    });
}

/// Java: JaasOptionsUtilsTest.testSSLClientConfig, JaasOptionsUtilsTest.testShouldUseSslClientConfig
#[test]
fn a_provider_with_tls() {
    run(async || {
        let world = world();
        let idp = Subject::new("idp", &["idp.example.com"]);
        let idp = world.client_ca.issue(&world.sim, &idp);
        let network = Arc::new(WithProvider {
            tls: Some(Listener::new(&idp).config(&world.sim)),
            ..WithProvider::new(&world, &[good(&world)])
        });
        let trusting = |ca: &str| {
            let jaas = format!(
                "a.OAuthBearerLoginModule required ssl.truststore.certificates=\"{ca}\" extension_cluster=\"c1\";"
            );
            with(
                "https://idp.example.com/token",
                &[("sasl.jaas.config", &jaas)],
            )
        };
        let security = trusting(&world.client_ca.certificate);
        connect(&network, &security).await.unwrap();
        assert_eq!(network.requests().len(), 1);
        // The secret goes to nobody else.
        let security = trusting(&world.ca.certificate);
        refused(connect(&network, &security).await, "idp.example.com");
        assert_eq!(network.requests().len(), 1);
    });
}

/// Java: OAuthBearerLoginCallbackHandlerTest.testFileTokenRetrieverHandlesNewline, DefaultJwtRetrieverTest.testConfigureWithAccessTokenFile, ConfigurationUtilsTest.testUrlFile, DefaultJwtRetrieverTest.testConfigureRefreshingFileJwtRetriever, DefaultJwtRetrieverTest.testConfigureRefreshingFileJwtRetrieverWithInvalidDirectory
#[test]
fn a_token_in_a_file() {
    run(async || {
        let world = world();
        let network = Arc::new(WithProvider::new(&world, &[Answer::Closes]));
        let file = crate::ssl::TempFile::new(&format!("{}\n", token(&world)));
        let url = format!("file://{}", file.path());
        connect(&network, &with(&url, &[])).await.unwrap();
        let e = connect(&network, &with("file:///not/there", &[])).await;
        let e = e.err().unwrap().to_string();
        assert!(e.contains("/not/there"), "{e}");
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(network.requests().is_empty());
    });
}
