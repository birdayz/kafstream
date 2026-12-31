//! TLS, logins and tokens with real brokers and a real OAuth provider: run with `--features containers`.
#![cfg(feature = "containers")]

use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use kafka_client::client::Lane;
use kafka_client::security::{ClientCredentials, TlsConfig, TlsVersion};
use kafka_client::{Client, ClientConfig, Error, Login, Result, Security, Tls};
use kafka_protocol::messages::MetadataRequest;
use kafka_sim::Sim;
use kafka_sim::tls::{Authority, Identity, KeyKind, Subject};
use testcontainers_modules::kafka::apache::{KAFKA_PORT, Kafka};
use testcontainers_modules::testcontainers::core::wait::HttpWaitStrategy;
use testcontainers_modules::testcontainers::core::{ContainerRequest, IntoContainerPort, WaitFor};
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::{ContainerAsync, GenericImage, ImageExt};
use tokio::time::Instant;

const LOGIN: &str = "KAFKA_LISTENER_NAME_PLAINTEXT";

fn kafka(protocol: &str, mechanisms: &str) -> ContainerRequest<Kafka> {
    let map = format!("BROKER:PLAINTEXT,PLAINTEXT:{protocol},CONTROLLER:PLAINTEXT");
    Kafka::default()
        .with_jvm_image()
        .with_tag("4.1.1")
        .with_env_var("KAFKA_LISTENER_SECURITY_PROTOCOL_MAP", map)
        .with_env_var("KAFKA_SASL_ENABLED_MECHANISMS", mechanisms)
        .with_env_var(
            format!("{LOGIN}_PLAIN_SASL_JAAS_CONFIG"),
            "org.apache.kafka.common.security.plain.PlainLoginModule required user_user=\"test-password\";",
        )
}

/// Java takes PEM without line breaks as well, and those are difficult in a variable.
fn one_line(pem: &str) -> String {
    pem.lines().collect::<Vec<_>>().join(" ")
}

fn with_tls(
    kafka: ContainerRequest<Kafka>,
    broker: &Identity,
    clients: &str,
) -> ContainerRequest<Kafka> {
    [
        ("KAFKA_SSL_KEYSTORE_TYPE", "PEM".to_string()),
        ("KAFKA_SSL_KEYSTORE_KEY", one_line(&broker.key)),
        (
            "KAFKA_SSL_KEYSTORE_CERTIFICATE_CHAIN",
            one_line(&broker.certificate),
        ),
        ("KAFKA_SSL_TRUSTSTORE_TYPE", "PEM".into()),
        ("KAFKA_SSL_TRUSTSTORE_CERTIFICATES", one_line(clients)),
        (
            "KAFKA_LISTENER_NAME_PLAINTEXT_SSL_CLIENT_AUTH",
            "required".into(),
        ),
    ]
    .into_iter()
    .fold(kafka, |k, (name, value)| k.with_env_var(name, value))
}

async fn address(broker: &ContainerAsync<Kafka>) -> String {
    let port = broker.get_host_port_ipv4(KAFKA_PORT).await.unwrap();
    format!("127.0.0.1:{port}")
}

/// Connects to the cluster, and asks for something.
async fn talk(brokers: &str, security: Security) -> Result<Client> {
    let client = Client::new(ClientConfig {
        security,
        ..ClientConfig::new(brokers)
    })?;
    client.update_metadata(&[]).await?;
    ask(&client).await?;
    Ok(client)
}

async fn ask(client: &Client) -> Result<()> {
    let brokers = client.metadata();
    let (id, _) = brokers.brokers.first_key_value().expect("one broker");
    let conn = client.conn(*id, Lane::Control).await?;
    let request = MetadataRequest::default().with_topics(Some(vec![]));
    let answer = conn.send(&request, 9)?.recv().await?;
    assert_eq!(answer.brokers.len(), 1);
    Ok(())
}

#[track_caller]
fn refused(result: Result<Client>, why: &str) {
    match result {
        Err(Error::Login(e)) if e.contains(why) => {}
        Err(e) => panic!("not because of {why:?}, but {e:?}"),
        Ok(_) => panic!("it was not refused"),
    }
}

struct Certificates {
    ca: Authority,
    broker: Identity,
    client: Identity,
}

impl Certificates {
    fn new(ca_name: &str) -> Self {
        let sim = Sim::new(1);
        // Java cannot read Ed25519 keys in PEM.
        let ec = |subject| Subject {
            key: KeyKind::Ec,
            ..subject
        };
        let ca = Authority::with(&sim, &ec(Subject::new(ca_name, &[])));
        Certificates {
            broker: ca.issue(&sim, &ec(Subject::new("broker", &["127.0.0.1"]))),
            client: ca.issue(&sim, &ec(Subject::new("client", &[]))),
            ca,
        }
    }

    fn tls(&self) -> TlsConfig {
        TlsConfig {
            trusted: Some(self.ca.certificate.clone().into()),
            certificate: Some(self.client.certificate.clone().into()),
            key: Some(self.client.key.clone().into()),
            ..Default::default()
        }
    }
}

#[tokio::test]
async fn apache_with_tls() {
    let all = Certificates::new("ca");
    let broker = with_tls(kafka("SSL", "PLAIN"), &all.broker, &all.ca.certificate);
    let broker = broker.start().await.unwrap();
    let brokers = address(&broker).await;
    let connect = async |tls: TlsConfig| {
        let security = Security {
            tls: Some(Tls::new(&tls)?),
            ..Default::default()
        };
        talk(&brokers, security).await
    };
    for versions in [vec![TlsVersion::V1_2], vec![TlsVersion::V1_3]] {
        let right = TlsConfig {
            versions,
            ..all.tls()
        };
        connect(right.clone()).await.unwrap();
        let without = TlsConfig {
            certificate: None,
            key: None,
            ..right.clone()
        };
        refused(connect(without).await, "certificate");
        let other = Certificates::new("ca");
        let stranger = TlsConfig {
            certificate: Some(other.client.certificate.clone().into()),
            key: Some(other.client.key.clone().into()),
            ..right.clone()
        };
        refused(connect(stranger).await, "certificate");
        // A different CA can have the same issuer name, but cannot verify the broker's signature.
        for ca in [other.ca, Certificates::new("other-ca").ca] {
            let wrong_ca = TlsConfig {
                trusted: Some(ca.certificate.into()),
                ..right.clone()
            };
            refused(connect(wrong_ca).await, "Nobody that we trust");
        }
    }
    // The certificate is only for the address.
    let localhost = brokers.replace("127.0.0.1", "localhost");
    let security = |check_name| Security {
        tls: Some(
            Tls::new(&TlsConfig {
                check_name,
                ..all.tls()
            })
            .unwrap(),
        ),
        ..Default::default()
    };
    refused(talk(&localhost, security(true)).await, "not valid for name");
    talk(&localhost, security(false)).await.unwrap();
    // A client without TLS.
    let plain = talk(&brokers, Security::default());
    let plain = tokio::time::timeout(Duration::from_secs(20), plain).await;
    assert!(plain.unwrap().is_err());
}

/// With a certificate, a password, and a login that ends each 2 seconds.
#[tokio::test]
async fn apache_with_everything() {
    let all = Certificates::new("ca");
    let broker = kafka("SASL_SSL", "PLAIN").with_env_var("KAFKA_CONNECTIONS_MAX_REAUTH_MS", "2000");
    let broker = with_tls(broker, &all.broker, &all.ca.certificate);
    let broker = broker.start().await.unwrap();
    let brokers = address(&broker).await;
    let with = |password| Security {
        tls: Some(Tls::new(&all.tls()).unwrap()),
        login: Some(Login::plain("user", password)),
    };
    refused(
        talk(&brokers, with("wrong")).await,
        "Authentication failed: Invalid username or password",
    );
    let client = talk(&brokers, with("test-password")).await.unwrap();
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(10) {
        // Not one of them is refused.
        ask(&client).await.unwrap();
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test]
async fn apache_with_a_token_of_a_provider() {
    let network = format!("kafka-client-{}", std::process::id());
    let provider = GenericImage::new("ghcr.io/navikt/mock-oauth2-server", "2.1.10")
        .with_exposed_port(8080.tcp())
        .with_wait_for(WaitFor::http(
            HttpWaitStrategy::new("/default/jwks").with_expected_status_code(200u16),
        ))
        .with_network(&network)
        .with_container_name(format!("{network}-idp"));
    let provider = provider.start().await.unwrap();
    let keys = format!("http://{network}-idp:8080/default/jwks");
    let broker = kafka("SASL_PLAINTEXT", "OAUTHBEARER")
        .with_network(&network)
        .with_env_var(
            format!("{LOGIN}_OAUTHBEARER_SASL_JAAS_CONFIG"),
            "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required;",
        )
        .with_env_var(
            format!("{LOGIN}_OAUTHBEARER_SASL_SERVER_CALLBACK_HANDLER_CLASS"),
            "org.apache.kafka.common.security.oauthbearer.OAuthBearerValidatorCallbackHandler",
        )
        // Kafka 4.1.1's default validator only checks the token as a client would.
        .with_env_var(
            "KAFKA_SASL_OAUTHBEARER_JWT_VALIDATOR_CLASS",
            "org.apache.kafka.common.security.oauthbearer.BrokerJwtValidator",
        )
        .with_env_var("KAFKA_SASL_OAUTHBEARER_JWKS_ENDPOINT_URL", &keys)
        .with_env_var("KAFKA_SASL_OAUTHBEARER_EXPECTED_AUDIENCE", "kafka")
        .with_env_var(
            "KAFKA_OPTS",
            format!("-Dorg.apache.kafka.sasl.oauthbearer.allowed.urls={keys}"),
        );
    let broker = broker.start().await.unwrap();
    let brokers = address(&broker).await;
    let port = provider.get_host_port_ipv4(8080.tcp()).await.unwrap();
    let connect = async |login| {
        let security = Security {
            login: Some(login),
            ..Default::default()
        };
        talk(&brokers, security).await
    };
    let endpoint = format!("http://127.0.0.1:{port}/default/token");
    let signed = |audience: &str| {
        let mut credentials = ClientCredentials::new(&endpoint, "me", "secret");
        // This provider uses the scope as the audience.
        credentials.scope = Some(audience.into());
        Login::client_credentials(credentials).unwrap()
    };
    connect(signed("kafka")).await.unwrap();
    refused(connect(signed("not-kafka")).await, "invalid_token");

    // The audience is right, but the provider has not signed this token.
    let unsigned = Login::oauth_bearer(|| async {
        let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"none"}"#);
        let claims = URL_SAFE_NO_PAD
            .encode(br#"{"sub":"me","aud":"kafka","iat":1577836800,"exp":4102444800}"#);
        Ok(format!("{header}.{claims}."))
    });
    refused(connect(unsigned).await, "invalid_token");
}
