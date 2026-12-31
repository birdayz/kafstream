#![cfg(feature = "containers")]

use std::sync::Arc;
use std::time::Duration;

use futures::future::try_join_all;
use kafka_client::network::{Network, Tcp};
use kafka_sim::conformance::{Env, rack_locals_serve_fetches};
use testcontainers_modules::kafka::apache::{KAFKA_PORT, Kafka};
use testcontainers_modules::testcontainers::core::NetworkAttachment;
use testcontainers_modules::testcontainers::{ImageExt, runners::AsyncRunner};

#[tokio::test]
async fn apache_fetches_from_nearby_replicas() {
    // Container names are independent of every other test. Docker maps the client ports.
    let rand: [u8; 16] = Tcp.random()[..16].try_into().unwrap();
    let network = format!("kafka-racks-{:032x}", u128::from_be_bytes(rand));
    let peers = [1, 2, 3].map(|id| format!("{network}-{id}"));
    let voters = peers
        .iter()
        .enumerate()
        .map(|(i, host)| format!("{}@{host}:9094", i + 1))
        .collect::<Vec<_>>()
        .join(",");
    // A quorum is needed for startup; drive all three startup futures at once.
    let brokers = try_join_all(peers.iter().enumerate().map(|(i, host)| {
        let id = (i + 1).to_string();
        Kafka::default()
            .with_jvm_image()
            .with_broker_hostname(host.clone())
            .with_tag("4.1.1")
            .with_container_name(host.clone())
            .with_network(NetworkAttachment::new(network.clone()).with_alias(host.clone()))
            .with_env_var("KAFKA_NODE_ID", id.clone())
            .with_env_var("KAFKA_BROKER_ID", id)
            .with_env_var("KAFKA_CONTROLLER_QUORUM_VOTERS", voters.clone())
            .with_env_var("KAFKA_BROKER_RACK", format!("rack-{i}"))
            .with_env_var(
                "KAFKA_REPLICA_SELECTOR_CLASS",
                "org.apache.kafka.common.replica.RackAwareReplicaSelector",
            )
            .with_env_var("KAFKA_HEAP_OPTS", "-Xms128m -Xmx512m")
            .with_startup_timeout(Duration::from_secs(120))
            .start()
    }))
    .await
    .unwrap();
    let addresses = try_join_all(brokers.iter().map(|broker| broker.get_endpoint(KAFKA_PORT)))
        .await
        .unwrap();
    let env = Env {
        network: Arc::new(Tcp),
        brokers: addresses
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(","),
        run: "racks".into(),
    };
    rack_locals_serve_fetches(&env).await;
}
