//! Both producer APIs should leave time for the previous transaction's markers.

use super::*;
use kafka_client::compression::KafkaCompression;
use kafka_client::producer::BatchProducer;
use kafka_client::records::BatchBuilder;

// A slow answer on the second transaction tells the producer that the broker
// waited for the first one's markers. The third transaction should come later.
const SLOW: Fault = Fault {
    at: 0,
    what: What::Request(Rule {
        client: None,
        api: Some(ApiKey::Produce as i16),
        which: Which::Nth(2),
        happens: Happens::Slow(25),
    }),
};

fn assert_paced(world: &World, ended: Instant) {
    let requests = world.asked(ApiKey::Produce);
    assert_eq!(requests.len(), 3);
    assert!(requests.iter().all(|r| r.version >= 12));
    let delay = requests[2].at - ended;
    assert!(
        delay >= Duration::from_micros(500),
        "only {delay:?} after commit"
    );
    assert_eq!(world.count(ApiKey::AddPartitionsToTxn), 0);
}

#[test]
fn a_record_producer_learns_to_wait_after_a_kafka_4_commit() {
    run(&[SLOW], async |world| {
        world.cluster.set_transaction_v2(true);
        let producer = world.producer(ProducerConfig {
            transactional_id: Some("id".into()),
            linger: Duration::ZERO,
            ..Default::default()
        });
        producer.init_transactions().await.unwrap();
        let mut ended = Instant::now();
        for value in ["one", "two", "three"] {
            producer.begin().await.unwrap();
            producer.send(to(0, value)).await.unwrap().await.unwrap();
            if value == "three" {
                assert_paced(world, ended);
            }
            producer.commit().await.unwrap();
            ended = Instant::now();
        }
        sleep(ms(100)).await; // The commit decision is made before the markers arrive.
        assert_eq!(world.values("t", 0), ["one", "two", "three"]);
    });
}

#[test]
fn a_batch_producer_learns_to_wait_after_a_kafka_4_commit() {
    run(&[SLOW], async |world| {
        world.cluster.set_transaction_v2(true);
        let mut producer =
            BatchProducer::transactional(world.client(), "id", secs(60), KafkaCompression::None)
                .await
                .unwrap();
        let topic = Arc::<str>::from("t");
        let mut ended = Instant::now();
        for value in ["one", "two", "three"] {
            let mut batch = BatchBuilder::default();
            batch.push(0, None, Some(value.as_bytes()));
            producer.send([(&topic, 0, &mut batch)]).await.unwrap();
            producer.flush().await.unwrap();
            if value == "three" {
                assert_paced(world, ended);
            }
            producer.commit("group", &[]).await.unwrap();
            ended = Instant::now();
        }
        sleep(ms(100)).await; // The commit decision is made before the markers arrive.
        assert_eq!(world.values("t", 0), ["one", "two", "three"]);
    });
}
