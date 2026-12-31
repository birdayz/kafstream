//! Logins, against the simulated Kafka. From `SaslAuthenticatorTest`.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::Duration;

use kafka_client::admin::Admin;
use kafka_client::network::Network;
use kafka_client::security::Token;
use kafka_client::send::{Producer, ProducerConfig};
use kafka_client::{Client, Consumer, ConsumerConfig, Error, Login, Result, Security, Tls};
use kafka_sim::SaslConfig;
use kafka_sim::tls::{ClientAuth, Listener, Subject};
use tokio::time::Instant;

use crate::ssl::{BROKER, World, ask, config, refused, run, settings, wrong_setting};

const USER: &str = "myuser";
const PASSWORD: &str = "mypassword";
const MECHANISMS: [&str; 3] = ["PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"];

fn passwords() -> SaslConfig {
    SaslConfig {
        passwords: [(USER.into(), PASSWORD.into())].into(),
        ..Default::default()
    }
}

/// `sasl.jaas.config` with a user.
fn jaas(user: &str, password: &str) -> String {
    let escape = |s: &str| s.replace('\\', "\\\\").replace('"', "\\\"");
    format!(
        "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"{}\" password=\"{}\";",
        escape(user),
        escape(password)
    )
}

impl World {
    async fn log_in(&self, protocol: &str, mechanism: &str, jaas: &str) -> Result<()> {
        let security = settings(&[
            ("security.protocol", protocol),
            ("ssl.truststore.certificates", &self.ca.certificate),
            ("sasl.mechanism", mechanism),
            ("sasl.jaas.config", jaas),
        ]);
        self.connect_set(security).await
    }

    async fn log_in_with(&self, login: Login) -> Result<()> {
        let security = Security {
            login: Some(login),
            ..Default::default()
        };
        self.connect_with(BROKER, &security).await
    }
}

/// Java: SaslAuthenticatorTest.testValidSaslPlainOverSsl, SaslAuthenticatorTest.testValidSaslPlainOverPlaintext, SaslAuthenticatorTest.testValidSaslScramSha256, SaslAuthenticatorTest.testValidSaslScramMechanisms, SaslAuthenticatorTest.testMultipleServerMechanisms
#[test]
fn passwords_with_and_without_tls() {
    run(async || {
        let world = World::new(1);
        world.cluster.set_sasl(passwords());
        for protocol in ["SASL_PLAINTEXT", "SASL_SSL"] {
            if protocol == "SASL_SSL" {
                let brokers = world.brokers();
                world.cluster.set_tls(&Listener::new(&brokers));
            }
            for mechanism in MECHANISMS {
                let jaas = jaas(USER, PASSWORD);
                world.log_in(protocol, mechanism, &jaas).await.unwrap();
            }
        }
        assert!(world.sim.failures().is_empty());
    });
}

/// The error says as much as the broker does, and is final.
///
/// Java: SaslAuthenticatorTest.testInvalidPasswordSaslPlain, SaslAuthenticatorTest.testInvalidUsernameSaslPlain, SaslAuthenticatorTest.testInvalidPasswordSaslScram, SaslAuthenticatorTest.testUnknownUserSaslScram
#[test]
fn wrong_users_and_passwords() {
    run(async || {
        let world = World::new(1);
        world.cluster.set_sasl(passwords());
        for mechanism in MECHANISMS {
            let why = match mechanism {
                "PLAIN" => "Authentication failed: Invalid username or password".to_string(),
                _ => format!(
                    "Authentication failed during authentication due to invalid credentials with SASL mechanism {mechanism}"
                ),
            };
            for (user, password) in [(USER, "invalidpassword"), ("invaliduser", PASSWORD)] {
                let result = world
                    .log_in("SASL_PLAINTEXT", mechanism, &jaas(user, password))
                    .await;
                assert!(!format!("{result:?}").contains(password));
                refused(result, &why);
            }
        }
    });
}

#[test]
fn invalid_scram_server_signature() {
    run(async || {
        let world = World::new(1);
        world.cluster.set_sasl(SaslConfig {
            scram_bad_signature: true,
            ..passwords()
        });
        for login in [
            Login::scram_sha256(USER, PASSWORD),
            Login::scram_sha512(USER, PASSWORD),
        ] {
            refused(
                world.log_in_with(login).await,
                "the broker could not show that it knows the password",
            );
        }
    });
}

/// Nobody even connects.
///
/// Java: SaslAuthenticatorTest.testMissingUsernameSaslPlain, SaslAuthenticatorTest.testMissingPasswordSaslPlain, SaslAuthenticatorTest.testInvalidMechanism
#[test]
fn a_login_that_cannot_work() {
    run(async || {
        let world = World::new(1);
        world.cluster.set_sasl(passwords());
        for (mechanism, options, why) in [
            ("PLAIN", "password=x", "sasl.jaas.config has no username"),
            ("PLAIN", "username=x", "sasl.jaas.config has no password"),
            ("INVALID", "username=x password=y", "\"INVALID\""),
        ] {
            let jaas = format!("a.PlainLoginModule required {options};");
            wrong_setting(world.log_in("SASL_PLAINTEXT", mechanism, &jaas).await, why);
        }
        for login in [Login::plain("", "x"), Login::scram_sha256("x", "")] {
            wrong_setting(world.log_in_with(login).await, "there is no");
        }
        assert_eq!(world.sim.trace().0, 0);
    });
}

/// Java: SaslAuthenticatorTest.testScramUsernameWithSpecialCharacters
#[test]
fn special_characters_in_users_and_passwords() {
    let user = "special user= test,scram\"\\ä";
    let password = format!("{user}-password");
    run(async || {
        let world = World::new(1);
        world.cluster.set_sasl(SaslConfig {
            passwords: [(user.into(), password.clone())].into(),
            ..Default::default()
        });
        for mechanism in MECHANISMS {
            world
                .log_in("SASL_PLAINTEXT", mechanism, &jaas(user, &password))
                .await
                .unwrap();
        }
    });
}

/// Java: SaslAuthenticatorTest.testDisabledMechanism
#[test]
fn a_mechanism_that_the_broker_does_not_have() {
    run(async || {
        let world = World::new(1);
        world.cluster.set_sasl(SaslConfig {
            oauth_unsecured: true,
            ..Default::default()
        });
        let jaas = jaas(USER, PASSWORD);
        let result = world.log_in("SASL_PLAINTEXT", "PLAIN", &jaas).await;
        refused(result, "We use PLAIN, and the broker has [\"OAUTHBEARER\"]");
    });
}

/// Java: SaslAuthenticatorTest.testClientDynamicJaasConfiguration
#[test]
fn each_client_has_its_own_user() {
    run(async || {
        let world = World::new(1);
        world.cluster.set_sasl(SaslConfig {
            passwords: [("user1", "user1-secret"), ("user2", "user2-secret")]
                .map(|(u, p)| (u.into(), p.into()))
                .into(),
            ..Default::default()
        });
        for (user, password, ok) in [
            ("user1", "user1-secret", true),
            ("user1", "user2-secret", false),
            ("user2", "user2-secret", true),
        ] {
            let result = world
                .log_in("SASL_PLAINTEXT", "PLAIN", &jaas(user, password))
                .await;
            match ok {
                true => result.unwrap(),
                false => refused(result, "Invalid username or password"),
            }
        }
        let two = format!(
            "{} {}",
            jaas("user1", "user1-secret"),
            jaas("user2", "user2-secret")
        );
        wrong_setting(
            world.log_in("SASL_PLAINTEXT", "PLAIN", &two).await,
            "more than one login module",
        );
    });
}

/// Java: SaslAuthenticatorTest.testTokenAuthenticationOverSaslScram
#[test]
fn delegation_tokens() {
    run(async || {
        let world = World::new(1);
        world.cluster.set_sasl(passwords());
        let jaas = "org.apache.kafka.common.security.scram.ScramLoginModule required \
                    username=\"token1\" password=\"abcdefghijkl\" tokenauth=true;";
        let result = world.log_in("SASL_PLAINTEXT", "SCRAM-SHA-256", jaas).await;
        refused(result, "invalid credentials");
        world.cluster.set_sasl(SaslConfig {
            delegation_tokens: [("token1".into(), "abcdefghijkl".into())].into(),
            ..passwords()
        });
        world
            .log_in("SASL_PLAINTEXT", "SCRAM-SHA-256", jaas)
            .await
            .unwrap();
        let login = Login::delegation_token("token1", "abcdefghijkl");
        world.log_in_with(login).await.unwrap();
        // It is no user with a password, and a user is no token.
        let login = Login::scram_sha256("token1", "abcdefghijkl");
        refused(world.log_in_with(login).await, "invalid credentials");
        let login = Login::delegation_token(USER, PASSWORD);
        refused(world.log_in_with(login).await, "invalid credentials");
    });
}

/// Java: SaslAuthenticatorTest.testValidSaslOauthBearerMechanism, SaslAuthenticatorTest.testValidSaslOauthBearerMechanismWithoutServerTokens, SaslAuthenticatorTest.testInsufficientScopeSaslOauthBearerMechanism
#[test]
fn unsecured_tokens() {
    run(async || {
        let world = World::new(1);
        let config = SaslConfig {
            oauth_unsecured: true,
            ..Default::default()
        };
        world.cluster.set_sasl(config.clone());
        let jaas = |options: &str| {
            format!(
                "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required {options};"
            )
        };
        let user = jaas("unsecuredLoginStringClaim_sub=\"myuser\"");
        let log_in = async |jaas: &str| world.log_in("SASL_PLAINTEXT", "OAUTHBEARER", jaas).await;
        log_in(&user).await.unwrap();
        world.log_in_with(Login::unsecured("ann")).await.unwrap();
        wrong_setting(log_in(&jaas("")).await, "sasl.oauthbearer.token.endpoint");
        world.cluster.set_sasl(SaslConfig {
            oauth_scope: Some("LOGIN_TO_KAFKA".into()),
            ..config
        });
        refused(
            log_in(&user).await,
            r#"{"status":"insufficient_scope", "scope":"[LOGIN_TO_KAFKA]"}"#,
        );
        let scope = "unsecuredLoginStringClaim_sub=\"myuser\" unsecuredLoginStringClaim_scope=\"LOGIN_TO_KAFKA\"";
        log_in(&jaas(scope)).await.unwrap();
    });
}

/// All connections use the same token until there is a new one, and what the function says is what the caller gets.
#[test]
fn tokens_of_a_function() {
    run(async || {
        let world = World::new(1);
        world.cluster.set_sasl(SaslConfig {
            oauth_token: Some("good".into()),
            ..Default::default()
        });
        let asked = Arc::new(AtomicUsize::new(0));
        let network = Arc::new(world.network());
        let login = {
            let (asked, clock) = (asked.clone(), network.clone());
            Login::oauth_bearer(move || {
                let n = asked.fetch_add(1, Relaxed);
                let expires = clock.now_ms() + 3_600_000;
                async move {
                    match n {
                        0 => Err(Error::Closed),
                        1 => Err(Error::Login("no account".into())),
                        2 => Ok(Token::new("bad")),
                        _ => Ok(Token::new("good")
                            .expires_at(expires)
                            .extension("logicalCluster", "lkc-1")),
                    }
                }
            })
        };
        let security = Security {
            login: Some(login),
            ..Default::default()
        };
        let client = Client::new(config(network.clone(), &security)).unwrap();
        let e = client.update_metadata(&[]).await.unwrap_err();
        assert!(e.is_retriable(), "{e}");
        refused(client.update_metadata(&[]).await, "no account");
        refused(client.update_metadata(&[]).await, "invalid_token");
        client.update_metadata(&[]).await.unwrap();
        let connect = async || client.conn(0, client.own_lane()).await.unwrap();
        for _ in 0..5 {
            ask(&*connect().await).await.unwrap();
        }
        assert_eq!(asked.load(Relaxed), 4);
        // After 80 to 85% of an hour.
        tokio::time::sleep(Duration::from_secs(47 * 60)).await;
        assert_eq!(asked.load(Relaxed), 4);
        tokio::time::sleep(Duration::from_secs(5 * 60)).await;
        assert_eq!(asked.load(Relaxed), 5);
        ask(&*connect().await).await.unwrap();
        assert_eq!(asked.load(Relaxed), 5);
        // Nobody needs tokens any more.
        drop(client);
        tokio::time::sleep(Duration::from_secs(86_400)).await;
        assert_eq!(asked.load(Relaxed), 5);
    });
}

/// A certificate and a password together.
#[test]
fn a_password_and_a_certificate() {
    run(async || {
        let world = World::new(1);
        world.cluster.set_sasl(passwords());
        let brokers = world.brokers();
        world.cluster.set_tls(&Listener {
            client_auth: ClientAuth::Required(&world.client_ca.certificate),
            ..Listener::new(&brokers)
        });
        let client = Subject::new("client", &[]);
        let client = world.client_ca.issue(&world.sim, &client);
        let with = |tls| Security {
            tls: Some(Tls::new(&tls).unwrap()),
            login: Some(Login::scram_sha512(USER, PASSWORD)),
        };
        let both = with(world.with_certificate(&client));
        world.connect_with(BROKER, &both).await.unwrap();
        let only_login = with(world.trusting());
        refused(
            world.connect_with(BROKER, &only_login).await,
            "The broker wants a certificate",
        );
    });
}

/// Whoever uses the client gets to know that the password is wrong, without waiting for the end of all attempts.
///
/// Java: ClientAuthenticationFailureTest.testConsumerWithInvalidCredentials, ClientAuthenticationFailureTest.testAdminClientWithInvalidCredentials, ClientAuthenticationFailureTest.testTransactionalProducerWithInvalidCredentials
#[test]
fn everybody_hears_of_a_wrong_password() {
    run(async || {
        let world = World::new(1);
        world.cluster.set_sasl(passwords());
        world.cluster.create_topic("test", 1);
        let client = || {
            let security = Security {
                login: Some(Login::plain(USER, "anotherpassword")),
                ..Default::default()
            };
            Client::new(config(Arc::new(world.network()), &security)).unwrap()
        };
        let why = "Invalid username or password";
        let start = Instant::now();

        let mut consumer = Consumer::new(client(), ConsumerConfig::default()).unwrap();
        consumer.assign([("test", 0)]).unwrap();
        refused(consumer.poll().await, why);

        let admin = Admin::new(client());
        refused(admin.describe_cluster().await, why);

        let transactional = ProducerConfig {
            transactional_id: Some("txclient-1".into()),
            ..Default::default()
        };
        let producer = Producer::new(client(), transactional).unwrap();
        refused(producer.init_transactions().await, why);
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "{:?}",
            start.elapsed()
        );
    });
}
