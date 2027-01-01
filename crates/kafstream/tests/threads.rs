//! Use the real world for H-1. Even when the library started runtimes of its own it did not do that in simulation.

use std::sync::Arc;
use std::time::Duration;

use kafka_client::client::Client;
use kafka_client::compression::KafkaCompression;
use kafka_client::producer::Producer;
use kafka_client::records::BatchBuilder;
use kafstream::{App, Config, Topic, Topology};
use slatedb::object_store::memory::InMemory;
use tokio::runtime::Handle;

#[tokio::test]
#[ignore = "needs Kafka or Redpanda"]
async fn the_application_uses_the_callers_runtime() -> anyhow::Result<()> {
    let brokers = std::env::var("KAFKA_BROKERS")?;
    let client = Client::connect(&brokers, "test").await?;
    let name = format!("runtime-{}", std::time::UNIX_EPOCH.elapsed()?.as_nanos());
    let topic: Arc<str> = name.clone().into();
    client.create_topic(&topic, 1, 1, &[]).await?;
    let mut producer = Producer::idempotent(client.clone(), KafkaCompression::None).await?;
    let mut batch = BatchBuilder::default();
    batch.push(0, Some(b"k"), Some(&1u64.to_be_bytes()));
    producer.send([(&topic, 0, &mut batch)]).await?;
    producer.flush().await?;

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let t = Topology::new(name.clone());
    t.stream(Topic::<String, u64>::named(name))
        .for_each(move |_| {
            let _ = tx.send(Handle::current().id());
        });
    let app = App::new(t, Config::new(brokers, "unused")).object_store(Arc::new(InMemory::new()));
    let mut seen = None;
    let run = app.run_until(async { seen = rx.recv().await });
    let result = tokio::time::timeout(Duration::from_secs(30), run).await;
    client.delete_topic(&topic).await?;
    result??;
    assert_eq!(seen, Some(Handle::current().id()));
    Ok(())
}
