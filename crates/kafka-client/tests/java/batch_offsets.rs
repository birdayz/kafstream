//! A V2 offset commit has to enroll the group itself (K-25).
use std::time::Duration;

use kafka_client::Error;
use kafka_client::producer::{BatchProducer, OffsetCommit};
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::txn_offset_commit_response::{
    TxnOffsetCommitResponsePartition, TxnOffsetCommitResponseTopic,
};
use kafka_protocol::messages::{
    AddOffsetsToTxnRequest, AddOffsetsToTxnResponse, EndTxnRequest, InitProducerIdRequest,
    InitProducerIdResponse, ProducerId, TxnOffsetCommitRequest, TxnOffsetCommitResponse,
};

use super::admin::mock::{Action, Mock};

#[tokio::test(start_paused = true)]
async fn batch_offsets_require_group_enrollment() {
    for (v2, max, reconnect) in [
        (false, 3, false),
        (false, 4, false),
        (false, 6, false),
        (true, 5, false),
        (true, 4, false),
        (true, 4, true),
    ] {
        let mock = Mock::new();
        mock.state().transaction_v2 = v2;
        mock.versions::<TxnOffsetCommitRequest>(0, if reconnect { 5 } else { max });
        mock.on::<InitProducerIdRequest>(|_, _| {
            InitProducerIdResponse::default()
                .with_producer_id(ProducerId(17))
                .with_producer_epoch(0)
        });
        let mut producer = BatchProducer::transactional(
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
        if reconnect {
            let changed = mock.clone();
            mock.act::<TxnOffsetCommitRequest>(move |_, version, _| {
                assert_eq!(version, 5);
                changed.versions::<TxnOffsetCommitRequest>(0, max);
                Action::Disconnect
            });
        }
        let offsets = [OffsetCommit {
            topic: "input",
            partition: 0,
            offset: 37,
            metadata: "payload",
        }];
        if v2 && max < 5 {
            let result = producer.commit("group", &offsets).await;
            assert!(
                matches!(result, Err(Error::UnsupportedVersion(_))),
                "{result:?}"
            );
            assert_eq!(
                mock.seen::<TxnOffsetCommitRequest>().len(),
                usize::from(reconnect)
            );
            assert!(mock.seen::<EndTxnRequest>().is_empty());
        } else {
            let abortable = !v2 && max == 6;
            mock.act::<TxnOffsetCommitRequest>(move |_, version, request| {
                assert_eq!(version, if v2 { 5 } else { max.min(4) });
                assert_eq!(request.topics[0].name.as_str(), "input");
                assert_eq!(request.topics[0].partitions[0].committed_offset, 37);
                let code = if abortable {
                    ResponseError::TransactionAbortable.code()
                } else {
                    0
                };
                let topic = TxnOffsetCommitResponseTopic::default()
                    .with_name(request.topics[0].name.clone())
                    .with_partitions(vec![
                        TxnOffsetCommitResponsePartition::default()
                            .with_partition_index(0)
                            .with_error_code(code),
                    ]);
                Action::Reply(TxnOffsetCommitResponse::default().with_topics(vec![topic]))
            });
            if abortable {
                let error = producer.commit("group", &offsets).await.unwrap_err();
                assert_eq!(error.code(), Some(ResponseError::TransactionAbortable));
                assert!(mock.seen::<EndTxnRequest>().is_empty());
            } else {
                producer.stage_offsets("group", &offsets).await.unwrap();
            }
        }
        mock.done();
    }
}
