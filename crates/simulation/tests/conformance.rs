//! The simulated Kafka has to behave like a real one. Both pass the same checks.

use std::sync::Arc;
use std::time::Duration;

use kafka_client::Client;
use kafka_client::client::{LATEST, Lane};
use kafka_client::compression::KafkaCompression;
use kafka_client::producer::Producer;
use kafka_client::records::BatchBuilder;
use simulation::conformance::{Env, all};
use simulation::network::Wire;
use simulation::{Cluster, Host, Sim};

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
            all(env).await;
            assert_eq!(sim.failures(), Vec::<String>::new());
        });
    }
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

    async fn check(brokers: String) {
        let env = Env {
            network: Arc::new(Tcp),
            brokers,
            run: "real".into(),
        };
        all(env).await;
    }

    #[tokio::test]
    async fn redpanda() {
        let broker = Redpanda::default().start().await.unwrap();
        check(broker.bootstrap_servers().await.unwrap()).await;
    }

    #[tokio::test]
    async fn apache_kafka() {
        // It has one broker, and the defaults are for three.
        let broker = Kafka::default()
            .with_tag("4.1.1")
            .with_env_var("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
            .with_env_var("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1");
        let broker = broker.start().await.unwrap();
        let port = broker.get_host_port_ipv4(KAFKA_PORT).await.unwrap();
        check(format!("127.0.0.1:{port}")).await;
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
        let on = tokio::runtime::Handle::current();
        let client = Client::connect_on(on, Arc::new(wire), &Cluster::address(), "test").await;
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
