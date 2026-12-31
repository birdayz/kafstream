//! Kafka can accept a nonzero sequence before it knows the producer for the partition.

use super::*;
use kafka_client::compression::KafkaCompression;
use kafka_client::producer::BatchProducer;
use kafka_client::records::BatchBuilder;

#[test]
fn a_record_producer_acks_its_first_batch_before_pipelining() {
    for mode in [Mode::Idempotent, Mode::V1] {
        let slow = [nth(1, ApiKey::Produce, Happens::Slow(50))];
        run(&slow, async |world| {
            let config = ProducerConfig {
                batch_size: 1,
                ..mode.config()
            };
            let producer = mode.start(world, config).await;
            let first = producer.send(to(0, &"x".repeat(1000))).await.unwrap();
            let second = producer.send(to(0, &"y".repeat(1000))).await.unwrap();
            sleep(ms(20)).await;
            assert!(!first.is_done());
            assert_eq!(world.count(ApiKey::Produce), 1, "{mode:?}");
            assert_eq!(first.await.unwrap().offset, Some(0));
            assert_eq!(second.await.unwrap().offset, Some(1));
        });
    }
}

/// The broker has the first batch. Its retry fails before reaching the log, during commit.
#[test]
fn a_refused_retry_cannot_acknowledge_different_records() {
    let faults = [
        nth(
            1,
            ApiKey::Produce,
            Happens::Fail(E::NotEnoughReplicasAfterAppend.code(), None),
        ),
        nth(
            2,
            ApiKey::Produce,
            Happens::Refuse(E::RecordListTooLarge.code()),
        ),
    ];
    run(&faults, async |world| {
        let producer = Mode::V1.start(world, Mode::V1.config()).await;
        let first = producer.send(to(0, "first")).await.unwrap();
        assert!(producer.commit().await.is_err());
        assert_eq!(first.await.unwrap_err().code(), Some(E::RecordListTooLarge));
        producer.abort().await.unwrap();
        producer.begin().await.unwrap();
        let second = producer.send(to(0, "second")).await.unwrap();
        producer.commit().await.unwrap();
        let offset = second.await.unwrap().offset;
        sleep(ms(100)).await;
        assert_eq!(world.values("t", 0), ["second"]);
        assert_eq!(offset, Some(2), "after the aborted batch and its marker");
    });
}

/// The retry must not turn a possibly written batch into two different batches.
#[test]
fn a_transactional_batch_that_may_be_written_cannot_be_split() {
    let faults = [
        nth(
            1,
            ApiKey::Produce,
            Happens::Fail(E::RequestTimedOut.code(), None),
        ),
        nth(
            2,
            ApiKey::Produce,
            Happens::Refuse(E::MessageTooLarge.code()),
        ),
    ];
    run(&faults, async |world| {
        let producer = Mode::V1.start(world, Mode::V1.config()).await;
        let first = producer.send(to(0, "first")).await.unwrap();
        let second = producer.send(to(0, "second")).await.unwrap();
        assert!(producer.commit().await.is_err());
        for sent in [first, second] {
            assert_eq!(sent.await.unwrap_err().code(), Some(E::MessageTooLarge));
        }
        producer.abort().await.unwrap();
        assert_eq!(world.count(ApiKey::Produce), 2);
        assert!(world.values("t", 0).is_empty());
    });
}

/// The broker has confirmed EndTxn before it fences the old producer at InitProducerId.
#[test]
fn a_failed_renewal_cannot_undo_the_decision() {
    for commit in [true, false] {
        let faults = [
            nth(1, ApiKey::Produce, Happens::BreakAnswer(50)),
            nth(
                2,
                ApiKey::InitProducerId,
                Happens::Refuse(E::ProducerFenced.code()),
            ),
        ];
        run(&faults, async |world| {
            world.cluster.set_transaction_v2(false);
            let mut p = BatchProducer::transactional(
                world.client(),
                "id",
                secs(60),
                KafkaCompression::None,
            )
            .await
            .unwrap();
            let topic = Arc::<str>::from("t");
            let mut batch = BatchBuilder::default();
            batch.push(0, None, Some(b"first"));
            p.send([(&topic, 0, &mut batch)]).await.unwrap();
            if commit {
                p.commit("group", &[]).await.unwrap();
            } else {
                p.abort().await.unwrap();
            }
            batch.push(0, None, Some(b"second"));
            let error = p.send([(&topic, 0, &mut batch)]).await.unwrap_err();
            assert_eq!(error.code(), Some(E::ProducerFenced));
            assert_eq!(
                p.clear_offsets("group").await.unwrap_err().code(),
                Some(E::ProducerFenced)
            );
            assert_eq!(world.count(ApiKey::EndTxn), 1);
            assert_eq!(world.count(ApiKey::InitProducerId), 2);
            sleep(ms(100)).await;
            let expected = if commit { vec!["first"] } else { vec![] };
            assert_eq!(world.values("t", 0), expected);
        });
    }
}

/// K-16: only the retry loses its answer, not the first Produce or any coordinator request.
#[test]
fn a_lost_retry_needs_a_new_epoch_only_for_legacy_transactions() {
    for mode in [Mode::Idempotent, Mode::V1, Mode::V2] {
        for lost in [false, true] {
            let refuse = Happens::Refuse(E::NotLeaderOrFollower.code());
            let mut faults = vec![nth(1, ApiKey::Produce, refuse)];
            if lost {
                faults.push(nth(2, ApiKey::Produce, Happens::Late(500)));
            }
            run(&faults, async |world| {
                world.cluster.set_transaction_v2(mode == Mode::V2);
                let client = world.client();
                let codec = KafkaCompression::None;
                let mut producer = if mode.is_transactional() {
                    BatchProducer::transactional(client, "id", secs(60), codec).await
                } else {
                    BatchProducer::idempotent(client, codec).await
                }
                .unwrap();
                let topic = Arc::<str>::from("t");
                let mut expected = producer.identity();
                for value in ["first", "second"] {
                    let mut batch = BatchBuilder::default();
                    batch.push(0, None, Some(value.as_bytes()));
                    producer.send([(&topic, 0, &mut batch)]).await.unwrap();
                    if mode.is_transactional() {
                        producer.commit("group", &[]).await.unwrap();
                    } else {
                        producer.flush().await.unwrap();
                    }
                    if mode == Mode::V2 || (mode == Mode::V1 && value == "first" && lost) {
                        expected.1 += 1;
                    }
                    assert_eq!(producer.identity(), expected, "{mode:?} lost={lost}");
                    sleep(ms(600)).await;
                }
                assert_eq!(world.count(ApiKey::Produce), 3 + usize::from(lost));
                // Init can be retried while the broker is writing markers.
                let renewed = world.count(ApiKey::InitProducerId) > 1;
                assert_eq!(renewed, mode == Mode::V1 && lost);
                assert_eq!(world.values("t", 0), ["first", "second"]);
            });
        }
    }
}

#[test]
fn a_batch_producer_acks_its_first_batch_before_pipelining() {
    for mode in [Mode::Idempotent, Mode::V1] {
        let slow = [nth(1, ApiKey::Produce, Happens::Slow(50))];
        run(&slow, async |world| {
            let client = world.client();
            let codec = KafkaCompression::None;
            let producer = match mode {
                Mode::V1 => BatchProducer::transactional(client, "id", secs(60), codec).await,
                _ => BatchProducer::idempotent(client, codec).await,
            };
            let mut producer = producer.unwrap();
            let topic = Arc::<str>::from("t");
            let mut batch = BatchBuilder::default();
            batch.push(0, None, Some(b"first"));
            producer.send([(&topic, 0, &mut batch)]).await.unwrap();
            batch.push(0, None, Some(b"second"));
            let send = producer.send([(&topic, 0, &mut batch)]);
            let mut send = std::pin::pin!(send);
            assert!(timeout(ms(20), &mut send).await.is_err(), "{mode:?}");
            assert_eq!(world.count(ApiKey::Produce), 1, "{mode:?}");
            send.await.unwrap();
        });
    }
}
