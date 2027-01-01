//! InitProducerId on the batch producer's three request paths (K-25).
use std::time::Duration;

use kafka_client::producer::BatchProducer;
use kafka_protocol::messages::{
    AddOffsetsToTxnRequest, AddOffsetsToTxnResponse, EndTxnRequest, EndTxnResponse,
    InitProducerIdRequest, InitProducerIdResponse, ProducerId,
};

use super::admin::mock::{Action, Mock};

#[tokio::test(start_paused = true)]
async fn batch_init_rejects_unstable_only() {
    let mock = Mock::new();
    mock.versions::<InitProducerIdRequest>(6, 6);
    let result = BatchProducer::idempotent(mock.client(), Default::default()).await;
    assert!(matches!(
        result,
        Err(kafka_client::Error::UnsupportedVersion(_))
    ));
    assert!(mock.seen::<InitProducerIdRequest>().is_empty());
    mock.done();
}

#[tokio::test(start_paused = true)]
async fn batch_init_uses_the_newest_stable_version() {
    for (advertised, expected) in [(4, 4), (5, 5), (6, 5)] {
        let mock = Mock::new();
        mock.versions::<InitProducerIdRequest>(0, advertised);
        for (id, current, epoch, next) in [
            (None, -1, -1, 0),
            (Some("tx"), -1, -1, 0),
            (Some("tx"), 17, 0, 1),
        ] {
            mock.act::<InitProducerIdRequest>(move |_, version, request| {
                assert_eq!(version, expected);
                assert_eq!(request.transactional_id.as_ref().map(|t| t.0.as_str()), id);
                assert_eq!(
                    (request.producer_id.0, request.producer_epoch),
                    (current, epoch)
                );
                Action::Reply(
                    InitProducerIdResponse::default()
                        .with_producer_id(ProducerId(17))
                        .with_producer_epoch(next),
                )
            });
        }
        let client = mock.client();
        let producer = BatchProducer::idempotent(client.clone(), Default::default())
            .await
            .unwrap();
        assert_eq!(producer.identity(), (17, 0));
        let mut tx =
            BatchProducer::transactional(client, "tx", Duration::from_secs(60), Default::default())
                .await
                .unwrap();
        // A lost V1 reply requires an epoch bump after EndTxn to fence late copies.
        mock.disconnect::<AddOffsetsToTxnRequest>();
        mock.on::<AddOffsetsToTxnRequest>(|_, _| AddOffsetsToTxnResponse::default());
        mock.on::<EndTxnRequest>(|_, _| EndTxnResponse::default());
        tx.clear_offsets("group").await.unwrap();
        assert_eq!(tx.identity(), (17, 1));
        mock.done();
    }
}
