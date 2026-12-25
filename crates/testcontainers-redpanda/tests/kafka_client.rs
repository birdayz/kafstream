//! Tests with a real Kafka client in this process, through the address that the broker advertises.

use std::{sync::Arc, time::Instant};

use kafka_client::{
    compression::KafkaCompression,
    fetcher::{FetchConfig, Fetcher},
    producer::Producer,
    records::BatchBuilder,
    Client,
};
use testcontainers::{runners::AsyncRunner, ImageExt, ReuseDirective};
use testcontainers_modules::redpanda::{Redpanda, RedpandaAsyncExt};

/// Creates a topic, and writes and reads a record, all without retries of our own.
async fn produce_and_consume(brokers: &str, topic: &str) {
    let client = Client::connect(brokers, "test").await.unwrap();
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
