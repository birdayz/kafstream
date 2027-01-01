//! EndTxn must match the transaction protocol even after a coordinator change (K-25).
use std::time::Duration;

use kafka_client::Error;
use kafka_client::producer::{BatchProducer, OffsetCommit};
use kafka_protocol::messages::{
    AddOffsetsToTxnRequest, AddOffsetsToTxnResponse, EndTxnRequest, EndTxnResponse,
    InitProducerIdRequest, InitProducerIdResponse, ProducerId, TxnOffsetCommitRequest,
};

use super::admin::mock::{Action, Mock};
use super::txn_offsets::response;

#[tokio::test(start_paused = true)]
async fn end_txn_preserves_mode_on_each_connection() {
    for (v2, min, max, reconnect, expected) in [
        (false, 0, 3, false, Some(3)),
        (false, 0, 4, false, Some(4)),
        (false, 0, 5, false, Some(4)),
        (false, 5, 5, false, None),
        (true, 0, 5, false, Some(5)),
        (true, 0, 4, false, None),
        (true, 0, 4, true, None),
    ] {
        for commit in [true, false] {
            let mock = Mock::new();
            mock.state().transaction_v2 = v2;
            mock.versions::<EndTxnRequest>(min, if reconnect { 5 } else { max });
            mock.on::<InitProducerIdRequest>(|_, _| {
                InitProducerIdResponse::default()
                    .with_producer_id(ProducerId(17))
                    .with_producer_epoch(2)
            });
            let mut tx = BatchProducer::transactional(
                mock.client(),
                "tx",
                Duration::from_secs(60),
                Default::default(),
            )
            .await
            .unwrap();
            if !v2 {
                mock.on::<AddOffsetsToTxnRequest>(|_, _| AddOffsetsToTxnResponse::default());
            }
            mock.on::<TxnOffsetCommitRequest>(|_, req| response(req, None));
            tx.stage_offsets(
                "group",
                &[OffsetCommit {
                    topic: "input",
                    partition: 0,
                    offset: 37,
                    metadata: "",
                }],
            )
            .await
            .unwrap();
            if reconnect {
                let changed = mock.clone();
                mock.act::<EndTxnRequest>(move |_, version, req| {
                    assert_eq!(version, 5);
                    assert_eq!(req.committed, commit);
                    changed.versions::<EndTxnRequest>(min, max);
                    Action::Disconnect
                });
            }
            if let Some(expected) = expected {
                mock.act::<EndTxnRequest>(move |_, version, req| {
                    assert_eq!(version, expected);
                    assert_eq!(req.committed, commit);
                    assert_eq!((req.producer_id.0, req.producer_epoch), (17, 2));
                    Action::Reply(
                        EndTxnResponse::default()
                            .with_producer_id(ProducerId(18))
                            .with_producer_epoch(0),
                    )
                });
            }
            let result = if commit {
                tx.commit("group", &[]).await
            } else {
                tx.abort().await
            };
            if expected.is_some() {
                result.unwrap();
            } else {
                assert!(
                    matches!(result, Err(Error::UnsupportedVersion(_))),
                    "{result:?}"
                );
            }
            assert_eq!(
                mock.seen::<EndTxnRequest>().len(),
                usize::from(reconnect || expected.is_some())
            );
            assert_eq!(
                tx.identity(),
                if expected == Some(5) {
                    (18, 0)
                } else {
                    (17, 2)
                }
            );
            mock.done();
        }
    }
}
