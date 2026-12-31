use std::time::Duration;

use kafka_client::client::{Coordinator, Lane};
use kafka_protocol::error::ResponseError as E;
use kafka_protocol::messages::{
    AddOffsetsToTxnRequest, EndTxnRequest, GroupId, InitProducerIdRequest, OffsetFetchRequest,
    TopicName, TransactionalId, TxnOffsetCommitRequest,
    offset_fetch_request::OffsetFetchRequestTopic,
    txn_offset_commit_request::{TxnOffsetCommitRequestPartition, TxnOffsetCommitRequestTopic},
};
use kafka_protocol::protocol::StrBytes;

use super::Env;

pub async fn completed_legacy_transaction_rejects_a_fresh_offset_commit(env: &Env) {
    let c = env.client().await;
    let text = |prefix| StrBytes::from_string(env.unique(prefix));
    let topic = TopicName(text("offset-marker"));
    let transaction = TransactionalId(text("offset-marker-txn"));
    let group = GroupId(text("offset-marker-group"));
    c.create_topic(&topic.0, 1, 1, &[]).await.unwrap();
    let coordinator = c
        .coordinator(Coordinator::Transaction, &transaction)
        .await
        .unwrap();
    let txn = c.conn(coordinator, Lane::Control).await.unwrap();
    let coordinator = c.coordinator(Coordinator::Group, &group).await.unwrap();
    let offsets = c.conn(coordinator, Lane::Group).await.unwrap();
    let init = InitProducerIdRequest::default()
        .with_transactional_id(Some(transaction.clone()))
        .with_transaction_timeout_ms(60_000);
    let id = txn.send(&init, 4).unwrap().recv().await.unwrap();
    assert_eq!(id.error_code, 0);
    let add = AddOffsetsToTxnRequest::default()
        .with_transactional_id(transaction.clone())
        .with_producer_id(id.producer_id)
        .with_producer_epoch(id.producer_epoch)
        .with_group_id(group.clone());
    assert_eq!(
        txn.send(&add, 3).unwrap().recv().await.unwrap().error_code,
        0
    );
    let stage = async |offset, version, metadata| {
        let req = TxnOffsetCommitRequest::default()
            .with_transactional_id(transaction.clone())
            .with_group_id(group.clone())
            .with_producer_id(id.producer_id)
            .with_producer_epoch(id.producer_epoch)
            .with_generation_id_or_member_epoch(-1)
            .with_topics(vec![
                TxnOffsetCommitRequestTopic::default()
                    .with_name(topic.clone())
                    .with_partitions(vec![
                        TxnOffsetCommitRequestPartition::default()
                            .with_committed_offset(offset)
                            .with_committed_metadata(metadata),
                    ]),
            ]);
        offsets
            .start(&req, version, Duration::from_secs(5))
            .unwrap()
            .recv()
            .await
            .unwrap()
            .topics[0]
            .partitions[0]
            .error_code
    };
    let read = async || {
        let req = OffsetFetchRequest::default()
            .with_group_id(group.clone())
            .with_require_stable(true)
            .with_topics(Some(vec![
                OffsetFetchRequestTopic::default()
                    .with_name(topic.clone())
                    .with_partition_indexes(vec![0]),
            ]));
        let reply = offsets.send(&req, 7).unwrap().recv().await.unwrap();
        assert_eq!(reply.error_code, 0);
        let p = &reply.topics[0].partitions[0];
        (p.error_code, p.committed_offset)
    };
    // A verified request can still fail metadata validation without staging an offset.
    let oversized = StrBytes::from_string("😀".repeat(2048) + "x");
    assert_eq!(
        stage(3, 3, Some(oversized)).await,
        E::OffsetMetadataTooLarge.code()
    );
    assert_eq!(read().await, (0, -1));
    // The request verified and staged before the marker is legitimate, but not yet stable.
    assert_eq!(stage(4, 3, None).await, 0);
    assert_eq!(read().await.0, E::UnstableOffsetCommit.code());
    let end = EndTxnRequest::default()
        .with_transactional_id(transaction.clone())
        .with_producer_id(id.producer_id)
        .with_producer_epoch(id.producer_epoch)
        .with_committed(true);
    assert_eq!(
        txn.start(&end, 4, Duration::from_secs(5))
            .unwrap()
            .recv()
            .await
            .unwrap()
            .error_code,
        0
    );
    let until = tokio::time::Instant::now() + Duration::from_secs(10);
    while read().await != (0, 4) {
        assert!(
            tokio::time::Instant::now() < until,
            "offset marker never became visible"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    for (version, expected) in [(3, E::InvalidTxnState), (4, E::TransactionAbortable)] {
        loop {
            let error = stage(19, version, None).await;
            if error == E::ConcurrentTransactions.code() {
                assert!(
                    tokio::time::Instant::now() < until,
                    "the coordinator never finished the end"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
                continue;
            }
            assert_eq!(error, expected.code());
            break;
        }
        assert_eq!(read().await, (0, 4), "no post-marker pending offset");
    }
}
