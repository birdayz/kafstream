//! Tests with a real Kafka client in this process, through the address that the broker advertises.

use std::{sync::Arc, time::Instant};

use kafka_client::{
    compression::KafkaCompression,
    fetcher::{FetchConfig, Fetcher},
    producer::Producer,
    records::BatchBuilder,
    Client, Login, Security, Tls,
};
use testcontainers::{runners::AsyncRunner, ImageExt, ReuseDirective};
use testcontainers_modules::redpanda::{Redpanda, RedpandaAsyncExt, Sasl, ScramMechanism};

/// Creates a topic, and writes and reads a record, all without retries of our own.
async fn produce_and_consume(brokers: &str, topic: &str) {
    let client = Client::connect(brokers, "test").await.unwrap();
    use_client(client, topic).await;
}

async fn use_client(client: Client, topic: &str) {
    client.create_topic(topic, 1, 1, &[]).await.unwrap();

    let topic: Arc<str> = topic.into();
    let mut producer = Producer::idempotent(client.clone(), KafkaCompression::None)
        .await
        .unwrap();
    let mut batch = BatchBuilder::default();
    batch.push(1_700_000_000_000, None, Some(b"hello"));
    producer.send([(&topic, 0, &mut batch)]).await.unwrap();
    producer.flush().await.unwrap();

    let fetcher = Fetcher::new(client, FetchConfig::default());
    let mut stream = fetcher.subscribe(&topic, 0, 0);
    let fetched = stream.recv().await.unwrap();
    let batches = fetched.batches().unwrap();
    let mut buffer = Vec::new();
    let record = batches[0].records(&mut buffer).unwrap().next();
    assert_eq!(record.unwrap().unwrap().value.unwrap(), b"hello");
}

#[tokio::test]
async fn requests_work_as_soon_as_the_container_is_started() {
    for _ in 0..5 {
        let begin = Instant::now();
        let redpanda = Redpanda::default().start().await.unwrap();
        println!("start() took {:?}", begin.elapsed());
        let brokers = redpanda.bootstrap_servers().await.unwrap();
        produce_and_consume(&brokers, "greetings").await;
    }
}

#[tokio::test]
async fn a_running_container_can_be_reused() {
    let start = || {
        Redpanda::default()
            .with_container_name("testcontainers-redpanda-reuse")
            .with_reuse(ReuseDirective::Always)
            .start()
    };
    let first = start().await.unwrap();
    let second = start().await.unwrap();
    let (first_id, second_id) = (first.id().to_owned(), second.id().to_owned());
    let brokers = second.bootstrap_servers().await.unwrap();
    let topic = "greetings";
    produce_and_consume(&brokers, topic).await;
    // Nothing else removes a container for reuse.
    second.rm().await.unwrap();
    assert_eq!(first_id, second_id);
}

#[tokio::test]
async fn clients_log_in_with_a_password() {
    for (mechanism, login) in [
        (
            ScramMechanism::Sha256,
            Login::scram_sha256 as fn(&str, &str) -> Login,
        ),
        (ScramMechanism::Sha512, Login::scram_sha512),
        (ScramMechanism::Sha256, Login::plain),
    ] {
        let sasl = Sasl::new("ad,min", "admin=secret").with_mechanism(mechanism);
        let redpanda = Redpanda::default()
            .with_sasl(sasl)
            .with_cluster_property("sasl_mechanisms", "[SCRAM, PLAIN]")
            .start()
            .await
            .unwrap();
        let brokers = redpanda.bootstrap_servers().await.unwrap();
        let connect = |login| {
            let security = Security {
                login: Some(login),
                ..Security::default()
            };
            Client::connect_with(&brokers, "test", security)
        };
        let client = connect(login("ad,min", "admin=secret")).await.unwrap();
        use_client(client, "greetings").await;
        let wrong = connect(login("ad,min", "wrong")).await.err().unwrap();
        assert!(wrong.to_string().contains("cannot log in"), "{wrong}");
        assert!(Client::connect(&brokers, "test").await.is_err());
    }
}

#[tokio::test]
async fn connections_are_encrypted() {
    let certificate = rcgen::generate_simple_self_signed(["127.0.0.1".into()]).unwrap();
    let pem = certificate.cert.pem();
    let redpanda = Redpanda::default()
        .with_tls(pem.clone(), certificate.signing_key.serialize_pem())
        .with_sasl(Sasl::new("admin", "admin-secret"))
        .start()
        .await
        .unwrap();
    let brokers = redpanda.bootstrap_servers().await.unwrap();
    let connect = |tls| {
        let security = Security {
            tls: Some(tls),
            login: Some(Login::scram_sha256("admin", "admin-secret")),
        };
        Client::connect_with(&brokers, "test", security)
    };
    let client = connect(Tls::with_ca(pem.as_bytes()).unwrap());
    use_client(client.await.unwrap(), "greetings").await;
    // Somebody else has signed it.
    let other = rcgen::generate_simple_self_signed(["127.0.0.1".into()]).unwrap();
    let error = connect(Tls::with_ca(other.cert.pem().as_bytes()).unwrap());
    let error = error.await.err().unwrap();
    assert!(!error.is_retriable());
    assert!(error.to_string().contains("certificate"), "{error}");
}
