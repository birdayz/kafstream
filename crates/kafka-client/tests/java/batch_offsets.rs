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
    InitProducerIdResponse, MetadataRequest, ProducerId, TxnOffsetCommitRequest,
    TxnOffsetCommitResponse,
};

use super::admin::mock::{Action, Mock, topic_id};
use super::txn_offsets::response;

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

#[tokio::test(start_paused = true)]
async fn batch_offset_topic_ids() {
    for (max, missing, expected) in [(6, false, 6), (5, false, 5), (6, true, 5)] {
        let mock = Mock::new();
        mock.state().transaction_v2 = true;
        mock.state().topics.insert("input".into(), vec![0, 0]);
        mock.versions::<TxnOffsetCommitRequest>(0, max);
        mock.on::<InitProducerIdRequest>(|_, _| {
            InitProducerIdResponse::default()
                .with_producer_id(ProducerId(17))
                .with_producer_epoch(0)
        });
        let client = mock.client();
        let mut producer = BatchProducer::transactional(
            client.clone(),
            "tx",
            Duration::from_secs(60),
            Default::default(),
        )
        .await
        .unwrap();
        let mut offsets = vec![OffsetCommit {
            topic: "input",
            partition: 0,
            offset: 37,
            metadata: "payload",
        }];
        offsets.push(OffsetCommit {
            topic: if missing { "missing" } else { "input" },
            partition: 1,
            offset: 38,
            metadata: "",
        });
        let (tx, mut first) = tokio::sync::oneshot::channel();
        let mut tx = Some(tx);
        if expected == 6 {
            mock.act::<TxnOffsetCommitRequest>(move |_, version, request| {
                assert_eq!(version, 6);
                assert_eq!(request.topics[0].topic_id, topic_id("input"));
                tx.take().unwrap().send(()).unwrap();
                Action::Reply(response(request, Some(ResponseError::UnknownTopicId)))
            });
            for wrong_id in [true, false] {
                mock.act::<TxnOffsetCommitRequest>(move |_, version, request| {
                    assert_eq!(version, 6);
                    let mut reply = response(request, None);
                    if wrong_id {
                        reply.topics[0].topic_id = uuid::Uuid::from_u128(42);
                    } else {
                        reply.topics[0].partitions.pop();
                    }
                    Action::Reply(reply)
                });
            }
        }
        mock.act::<TxnOffsetCommitRequest>(move |_, version, request| {
            assert_eq!(version, expected);
            assert_eq!(request.topics.len(), if missing { 2 } else { 1 });
            for (topic, name) in request.topics.iter().zip(["input", "missing"]) {
                if version == 6 {
                    assert_eq!(topic.topic_id, topic_id(name));
                    assert!(topic.name.0.is_empty());
                } else {
                    assert_eq!(topic.name.as_str(), name);
                    assert!(topic.topic_id.is_nil());
                }
            }
            Action::Reply(response(request, None))
        });
        let sent = producer.stage_offsets("group", &offsets);
        tokio::pin!(sent);
        if expected == 6 {
            tokio::select! { biased; r = &mut first => r.unwrap(), r = &mut sent => panic!("early {r:?}") }
            let state = mock.clone();
            mock.on::<MetadataRequest>(move |_, request| {
                let mut reply = state.state().metadata(&request);
                reply.topics[0].topic_id = uuid::Uuid::from_u128(42);
                reply
            });
            let changed = client.update_metadata(&["input"]).await.unwrap();
            assert_eq!(changed.topic_id("input"), Some(uuid::Uuid::from_u128(42)));
        }
        sent.await.unwrap();
        mock.done();
    }
}
