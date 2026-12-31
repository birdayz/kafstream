//! The simulated Kafka has to behave like a real one. Both pass the same checks.

use std::sync::Arc;
use std::time::Duration;

use kafka_client::Client;
use kafka_client::client::{LATEST, Lane};
use kafka_client::compression::KafkaCompression;
use kafka_client::producer::Producer;
use kafka_client::records::BatchBuilder;
use kafka_sim::conformance::{
    Env, a_fetch_respects_the_shared_byte_limit, a_late_marker_cannot_replace_an_ordinary_commit,
    all, deleted_records_are_not_fetchable, fetch_sessions_keep_requests, leaders_fence_epochs,
    topic_ids_survive_no_name_reuse,
};
use kafka_sim::network::Wire;
use kafka_sim::{Cluster, Host, Sim};

#[test]
fn simulated_kafka() {
    for seed in 0..20 {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .rng_seed(tokio::runtime::RngSeed::from_bytes(&[seed]))
            .build()
            .unwrap();
        runtime.block_on(async {
            let sim = Sim::new(seed.into());
            sim.calm();
            let wire = Wire {
                cluster: Cluster::start(sim.clone()),
                host: Arc::new(Host::new("test".into())),
                sim: sim.clone(),
            };
            let env = Env {
                network: Arc::new(wire),
                brokers: Cluster::address(),
                run: "sim".into(),
            };
            leaders_fence_epochs(&env, true).await;
            topic_ids_survive_no_name_reuse(&env, true).await;
            fetch_sessions_keep_requests(&env, true).await;
            a_fetch_respects_the_shared_byte_limit(&env, false).await;
            deleted_records_are_not_fetchable(&env).await;
            kafka_sim::conformance::list_offsets_search_timestamps(&env, true).await;
            a_late_marker_cannot_replace_an_ordinary_commit(&env, true).await;
            kafka_sim::conformance::completed_legacy_transaction_rejects_a_fresh_offset_commit(
                &env,
            )
            .await;
            kafka_sim::conformance::api_versions_software_fields(&env).await;
            kafka_sim::conformance::classic_group_parity(&env).await;
            kafka_sim::conformance::coordinator_batch_parity(&env).await;
            kafka_sim::conformance::legacy_static_replacement_and_group_delete(&env, false).await;
            kafka_sim::conformance::topic_admin_wire_versions(&env, true).await;
            kafka_sim::conformance::produce_wire_outcomes(&env, true).await;
            kafka_sim::conformance::consumer_groups_revoke_before_new_ownership(&env).await;
            kafka_sim::conformance::consumer_static_members_can_pause_and_resume(&env).await;
            kafka_sim::conformance::consumer_group_migration_keeps_offsets(&env).await;
            all(env).await;
            assert_eq!(sim.failures(), Vec::<String>::new());
        });
    }
}

#[tokio::test(start_paused = true)]
async fn simulated_redpanda_wire() {
    let sim = Sim::new(1);
    sim.calm();
    let cluster = Cluster::start(sim.clone());
    cluster.set_redpanda_mode(true);
    let env = Env {
        network: Arc::new(Wire {
            cluster,
            host: Arc::new(Host::new("redpanda".into())),
            sim: sim.clone(),
        }),
        brokers: Cluster::address(),
        run: "redpanda-sim".into(),
    };
    kafka_sim::conformance::legacy_static_replacement_and_group_delete(&env, true).await;
    kafka_sim::conformance::topic_admin_wire_versions(&env, false).await;
    kafka_sim::conformance::produce_wire_outcomes(&env, false).await;
    assert!(sim.failures().is_empty());
}

/// Against real brokers in containers: run with `--features containers`.
#[cfg(feature = "containers")]
mod real {
    use kafka_client::network::Tcp;
    use redpanda::redpanda::{Redpanda, RedpandaAsyncExt};
    use testcontainers_modules::kafka::apache::{KAFKA_PORT, Kafka};
    use testcontainers_modules::testcontainers::ImageExt;
    use testcontainers_modules::testcontainers::runners::AsyncRunner;

    use super::*;

    async fn check(brokers: String, diverging_fetch: bool) {
        let env = Env {
            network: Arc::new(Tcp),
            brokers,
            run: "real".into(),
        };
        leaders_fence_epochs(&env, diverging_fetch).await;
        topic_ids_survive_no_name_reuse(&env, diverging_fetch).await;
        fetch_sessions_keep_requests(&env, diverging_fetch).await;
        a_fetch_respects_the_shared_byte_limit(&env, !diverging_fetch).await;
        deleted_records_are_not_fetchable(&env).await;
        kafka_sim::conformance::list_offsets_search_timestamps(&env, diverging_fetch).await;
        a_late_marker_cannot_replace_an_ordinary_commit(&env, diverging_fetch).await;
        if diverging_fetch {
            kafka_sim::conformance::completed_legacy_transaction_rejects_a_fresh_offset_commit(
                &env,
            )
            .await;
            kafka_sim::conformance::api_versions_software_fields(&env).await;
            kafka_sim::conformance::classic_group_parity(&env).await;
            kafka_sim::conformance::coordinator_batch_parity(&env).await;
            kafka_sim::conformance::metadata_auto_creation_is_opt_in(&env).await;
        }
        kafka_sim::conformance::legacy_static_replacement_and_group_delete(&env, !diverging_fetch)
            .await;
        kafka_sim::conformance::topic_admin_wire_versions(&env, diverging_fetch).await;
        kafka_sim::conformance::produce_wire_outcomes(&env, diverging_fetch).await;
        all(env).await;
    }

    #[tokio::test]
    async fn redpanda() {
        let broker = Redpanda::default().start().await.unwrap();
        check(broker.bootstrap_servers().await.unwrap(), false).await;
    }

    #[tokio::test]
    async fn apache_kafka() {
        // It has one broker, and the defaults are for three.
        let broker = Kafka::default()
            .with_tag("4.1.1")
            // Fixed record timestamps keep the fixture deterministic; they are not testing retention.
            .with_env_var("KAFKA_LOG_RETENTION_MS", "-1")
            .with_env_var("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "true")
            .with_env_var("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
            .with_env_var("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1");
        let broker = broker.start().await.unwrap();
        let port = broker.get_host_port_ipv4(KAFKA_PORT).await.unwrap();
        let brokers = format!("127.0.0.1:{port}");
        let env = Env {
            network: Arc::new(Tcp),
            brokers: brokers.clone(),
            run: "quota".into(),
        };
        kafka_sim::conformance::transactions_v2_fence_the_previous_epoch(&env).await;
        check(brokers, true).await;
        request_quota(&env).await;
    }

    #[tokio::test]
    async fn apache_consumer_groups() {
        let broker = Kafka::default().with_tag("4.1.1").start().await.unwrap();
        let port = broker.get_host_port_ipv4(KAFKA_PORT).await.unwrap();
        let env = Env {
            network: Arc::new(Tcp),
            brokers: format!("127.0.0.1:{port}"),
            run: "consumer-groups".into(),
        };
        kafka_sim::conformance::consumer_groups_revoke_before_new_ownership(&env).await;
        kafka_sim::conformance::consumer_static_members_can_pause_and_resume(&env).await;
        kafka_sim::conformance::consumer_group_migration_keeps_offsets(&env).await;
    }

    #[tokio::test]
    async fn apache_sasl() {
        use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
        use kafka_client::Login;
        use kafka_sim::conformance::{sasl_logins, the_sasl_session_ends};

        let broker = Kafka::default()
            .with_jvm_image()
            .with_tag("4.1.1")
            .with_env_var("KAFKA_LISTENER_SECURITY_PROTOCOL_MAP", "BROKER:PLAINTEXT,PLAINTEXT:SASL_PLAINTEXT,CONTROLLER:PLAINTEXT")
            .with_env_var("KAFKA_SASL_ENABLED_MECHANISMS", "PLAIN,SCRAM-SHA-256,SCRAM-SHA-512,OAUTHBEARER")
            .with_env_var("KAFKA_LISTENER_NAME_PLAINTEXT_PLAIN_SASL_JAAS_CONFIG", "org.apache.kafka.common.security.plain.PlainLoginModule required user_user=\"test-password\";")
            .with_env_var("KAFKA_LISTENER_NAME_PLAINTEXT_SCRAM___SHA___256_SASL_JAAS_CONFIG", "org.apache.kafka.common.security.scram.ScramLoginModule required;")
            .with_env_var("KAFKA_LISTENER_NAME_PLAINTEXT_SCRAM___SHA___512_SASL_JAAS_CONFIG", "org.apache.kafka.common.security.scram.ScramLoginModule required;")
            .with_env_var("KAFKA_LISTENER_NAME_PLAINTEXT_OAUTHBEARER_SASL_JAAS_CONFIG", "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required unsecuredLoginStringClaim_sub=\"user\";")
            .with_env_var("KAFKA_CONNECTIONS_MAX_REAUTH_MS", "2000");
        let broker = broker.start().await.unwrap();
        let env = Env {
            network: Arc::new(Tcp),
            brokers: format!(
                "127.0.0.1:{}",
                broker.get_host_port_ipv4(KAFKA_PORT).await.unwrap()
            ),
            run: "apache-sasl".into(),
        };
        provision_scram(&env).await;
        for login in [Login::plain, Login::scram_sha256, Login::scram_sha512] {
            sasl_logins(&env, login("user", "test-password"), login("user", "wrong")).await;
        }
        // Kafka's test-only, local validator: no token service is needed for this fixture.
        let jwt = format!(
            "{}.{}.",
            URL_SAFE_NO_PAD.encode(br#"{"alg":"none"}"#),
            URL_SAFE_NO_PAD.encode(br#"{"sub":"user","exp":4000000000}"#)
        );
        let bearer = Login::oauth_bearer(move || {
            let token = jwt.clone();
            async move { Ok::<String, kafka_client::Error>(token) }
        });
        let bad = Login::oauth_bearer(|| async move {
            Ok::<String, kafka_client::Error>("not-a-token".into())
        });
        sasl_logins(&env, bearer, bad).await;
        the_sasl_session_ends(
            &env,
            Login::plain("user", "test-password"),
            Duration::from_secs(2),
        )
        .await;
    }

    async fn provision_scram(env: &Env) {
        use bytes::Bytes;
        use kafka_client::{ClientConfig, Login, Security, conn::Conn};
        use kafka_protocol::messages::{
            AlterUserScramCredentialsRequest,
            alter_user_scram_credentials_request::ScramCredentialUpsertion,
        };
        use kafka_protocol::protocol::StrBytes;
        use sha2::{Sha256, Sha512};

        let security = Security {
            login: Some(Login::plain("user", "test-password")),
            ..Default::default()
        };
        let config = ClientConfig {
            client_id: "set-scram-credentials".into(),
            security,
            ..ClientConfig::default()
        };
        let conn = Conn::connect(&config, &env.brokers).await.unwrap();
        let mut sha256 = [0; 32];
        let mut sha512 = [0; 64];
        let salt = b"fixture-for-scram";
        pbkdf2::pbkdf2_hmac::<Sha256>(b"test-password", salt, 4096, &mut sha256);
        pbkdf2::pbkdf2_hmac::<Sha512>(b"test-password", salt, 4096, &mut sha512);
        let entries = [
            (1, Bytes::copy_from_slice(&sha256)),
            (2, Bytes::copy_from_slice(&sha512)),
        ];
        for (mechanism, salted) in entries {
            let credential = ScramCredentialUpsertion::default()
                .with_name(StrBytes::from_static_str("user"))
                .with_mechanism(mechanism)
                .with_iterations(4096)
                .with_salt(Bytes::from_static(salt))
                .with_salted_password(salted);
            let req = AlterUserScramCredentialsRequest::default().with_upsertions(vec![credential]);
            let res = conn.send(&req, 0).unwrap().recv().await.unwrap();
            assert_eq!(res.results.len(), 1);
            assert_eq!(res.results[0].error_code, 0, "{res:?}");
        }
    }

    #[tokio::test]
    async fn redpanda_sasl() {
        use kafka_client::Login;
        use redpanda::redpanda::Sasl;
        let broker = Redpanda::default()
            .with_cluster_property("sasl_mechanisms", "[SCRAM, PLAIN]")
            .with_sasl(Sasl::new("user", "test-password"))
            .start()
            .await
            .unwrap();
        let env = Env {
            network: Arc::new(Tcp),
            brokers: broker.bootstrap_servers().await.unwrap(),
            run: "redpanda-sasl".into(),
        };
        // The Redpanda fixture provisions one SCRAM mechanism per user and no OIDC issuer.
        for login in [Login::plain, Login::scram_sha256] {
            kafka_sim::conformance::sasl_logins(
                &env,
                login("user", "test-password"),
                login("user", "wrong"),
            )
            .await;
        }
    }

    // Redpanda does not provide Kafka's request-percentage quota.
    async fn request_quota(env: &Env) {
        use kafka_client::{ClientConfig, conn::Conn};
        use kafka_protocol::messages::{
            AlterClientQuotasRequest,
            alter_client_quotas_request::{EntityData, EntryData, OpData},
        };
        use kafka_protocol::protocol::StrBytes;

        let config = ClientConfig {
            client_id: "quota-admin".into(),
            ..ClientConfig::default()
        };
        let conn = Conn::connect(&config, &env.brokers).await.unwrap();
        let id = "conformance-request-quota";
        let text = StrBytes::from_static_str;
        let request = AlterClientQuotasRequest::default().with_entries(vec![
            EntryData::default()
                .with_entity(vec![
                    EntityData::default()
                        .with_entity_type(text("client-id"))
                        .with_entity_name(Some(text(id))),
                ])
                .with_ops(vec![
                    OpData::default()
                        .with_key(text("request_percentage"))
                        .with_value(0.001),
                ]),
        ]);
        let reply = conn.send(&request, 1).unwrap().recv().await.unwrap();
        assert_eq!(reply.entries[0].error_code, 0, "{reply:?}");
        kafka_sim::conformance::quota_throttles_the_connection(env, id).await;
    }
}

fn simulated<F: Future<Output = ()>>(
    test: impl FnOnce(Arc<Sim>, Arc<Cluster>, Arc<Host>, Client) -> F,
) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap();
    runtime.block_on(async {
        let sim = Sim::new(1);
        sim.calm();
        let (cluster, host) = (
            Cluster::start(sim.clone()),
            Arc::new(Host::new("test".into())),
        );
        let wire = Wire {
            cluster: cluster.clone(),
            host: host.clone(),
            sim: sim.clone(),
        };
        let client = {
            let (brokers, none) = (Cluster::address(), kafka_client::Security::default());
            Client::connect_on(Arc::new(wire), &brokers, "test", none).await
        };
        test(sim, cluster, host, client.unwrap()).await;
    });
}

#[test]
fn a_moved_leader_is_found_again() {
    simulated(async |_, cluster, _, client| {
        let topic: Arc<str> = "t".into();
        client.create_topic(&topic, 3, 1, &[]).await.unwrap();
        for round in 0..20 {
            match round % 2 {
                0 => cluster.move_leaders(),
                _ => cluster.stop_broker(round % 3),
            }
            // An error is fine, but not the same one forever.
            let mut errors = 0;
            while let Err(e) = send_everywhere(&client, &topic).await {
                errors += 1;
                assert!(errors <= 3, "round {round}: {e}");
            }
            for p in 0..3 {
                client.list_offset(&topic, p, LATEST, true).await.unwrap();
            }
            cluster.start_brokers();
        }
    });
}

async fn send_everywhere(client: &Client, topic: &Arc<str>) -> kafka_client::Result<()> {
    let mut p = Producer::idempotent(client.clone(), KafkaCompression::None).await?;
    for partition in 0..3 {
        let mut b = BatchBuilder::default();
        b.push(0, None, Some(b"x"));
        p.send([(topic, partition, &mut b)]).await?;
    }
    p.flush().await
}

#[test]
fn a_silent_connection_is_closed() {
    simulated(async |sim, _, host, client| {
        client.refresh_metadata(&[]).await.unwrap();
        host.cut(0);
        // The first one waits for broker 0, and the others do not.
        let _ = client.refresh_metadata(&[]).await;
        while client.refresh_metadata(&[]).await.is_err() {}
        let before = sim.elapsed();
        for _ in 0..10 {
            client.refresh_metadata(&[]).await.unwrap();
        }
        assert!(sim.elapsed() - before < Duration::from_secs(1));
        host.mend();
        let slow = sim.elapsed();
        client.conn(0, Lane::Control).await.unwrap();
        assert!(sim.elapsed() - slow < Duration::from_secs(1));
    });
}

/// Collects what a member is told.
struct Told(tokio::sync::mpsc::UnboundedSender<Option<bytes::Bytes>>);

impl kafka_client::group::Assignor for Told {
    fn metadata(&mut self) -> bytes::Bytes {
        "me".into()
    }

    fn assign(&mut self, members: &[(String, bytes::Bytes)]) -> Vec<(String, bytes::Bytes)> {
        let n = members.len();
        let share = |m: &(String, bytes::Bytes)| (m.0.clone(), format!("one of {n}").into());
        members.iter().map(share).collect()
    }

    fn assigned(&mut self, assignment: Option<bytes::Bytes>) {
        let _ = self.0.send(assignment);
    }
}

/// The group forgets a member that is cut off for too long. That alone is no reason to stop working (R-16).
#[test]
fn a_forgotten_member_keeps_its_assignment() {
    simulated(async |sim, _, host, client| {
        let (tx, mut told) = tokio::sync::mpsc::unbounded_channel();
        let (_stop, stopped) = tokio::sync::watch::channel(false);
        let config = kafka_client::group::GroupConfig {
            group: "g".into(),
            protocol: "p".into(),
            instance_id: None,
            session_timeout: Duration::from_secs(6),
            rebalance_timeout: Duration::from_secs(6),
            check: Arc::default(),
        };
        tokio::spawn(kafka_client::group::run(client, config, Told(tx), stopped));
        assert_eq!(
            told.recv().await.unwrap().as_deref(),
            Some(&b"one of 1"[..])
        );
        (0..3).for_each(|broker| host.cut(broker));
        tokio::time::sleep(Duration::from_secs(20)).await;
        host.mend();
        let back = sim.elapsed();
        // The next thing that it hears is a new assignment, and never that it has none.
        let next = tokio::time::timeout(Duration::from_secs(120), told.recv()).await;
        assert_eq!(next.unwrap().unwrap().as_deref(), Some(&b"one of 1"[..]));
        assert!(sim.elapsed() - back < Duration::from_secs(60));
    });
}
