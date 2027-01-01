//! A committed reader downstream of repartition_by need not wait for the first checkpoint (L-1).

use std::sync::Arc;
use std::time::Duration;

use kafka_client::client::Client;
use kafka_client::compression::KafkaCompression;
use kafka_client::producer::Producer;
use kafka_client::records::BatchBuilder;
use kafstream::{App, Config, Guarantee, Topic, Topology};
use slatedb::object_store::memory::InMemory;

#[tokio::test]
#[ignore = "needs Kafka or Redpanda"]
async fn committed_readers_do_not_wait_for_the_checkpoint() -> anyhow::Result<()> {
    let brokers = std::env::var("KAFKA_BROKERS")?;
    let client = Client::connect(&brokers, "test").await?;
    let name = format!("through-{}", std::time::UNIX_EPOCH.elapsed()?.as_nanos());
    let input: Arc<str> = format!("{name}-in").into();
    client.create_topic(&input, 1, 1, &[]).await?;
    let mut producer = Producer::idempotent(client.clone(), KafkaCompression::None).await?;
    let mut batch = BatchBuilder::default();
    batch.push(0, Some(b"k"), Some(&1u64.to_be_bytes()));
    producer.send([(&input, 0, &mut batch)]).await?;
    producer.flush().await?;

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let t = Topology::new(name.clone());
    t.stream(Topic::<String, u64>::named(input.to_string()))
        .repartition_by("move", |v| v.to_string())
        .for_each(move |v| {
            let _ = tx.send(v);
        });
    let config = Config {
        checkpoint_interval: Duration::from_secs(30),
        guarantee: Guarantee::AtLeastOnce,
        ..Config::new(brokers, "unused")
    };
    let app = App::new(t, config).object_store(Arc::new(InMemory::new()));
    let parts = [(&*input, 0)];
    let mut before = None;
    let run = app.run_until(async {
        assert_eq!(rx.recv().await, Some(1));
        before = Some(client.committed_offsets(&name, &parts).await);
    });
    tokio::time::timeout(Duration::from_secs(45), run).await??;
    let after = client.committed_offsets(&name, &parts).await?;
    client.delete_topic(&input).await?;
    client
        .delete_topic(&format!("{name}-move-repartition"))
        .await?;
    let key = (input.to_string(), 0);
    let before = before.unwrap()?;
    assert_eq!(before[&key].offset, 0);
    assert!(before[&key].metadata.starts_with("t3:"));
    assert_eq!(after[&key].offset, 1);
    assert!(after[&key].metadata.starts_with("t2:"));
    Ok(())
}
