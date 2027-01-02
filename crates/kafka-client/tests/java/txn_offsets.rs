//! Transactional offset commits on the wire, including retries after metadata changes.
use std::time::Duration;

use kafka_client::send::{GroupMetadata, Producer, ProducerConfig, TransactionOffset};
use kafka_client::{Client, Error};
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::txn_offset_commit_response::{
    TxnOffsetCommitResponsePartition, TxnOffsetCommitResponseTopic,
};
use kafka_protocol::messages::{
    AddOffsetsToTxnRequest, AddOffsetsToTxnResponse, InitProducerIdRequest, InitProducerIdResponse,
    MetadataRequest, ProducerId, TxnOffsetCommitRequest, TxnOffsetCommitResponse,
};
use uuid::Uuid;

use super::admin::mock::{Action, Mock, topic_id};

fn coordinator(v2: bool, max: i16) -> Mock {
    let mock = Mock::new();
    mock.state().transaction_v2 = v2;
    mock.state().topics.insert("input".into(), vec![0, 0]);
    mock.versions::<TxnOffsetCommitRequest>(0, max);
    mock.on::<InitProducerIdRequest>(|_, _| {
        InitProducerIdResponse::default()
            .with_producer_id(ProducerId(17))
            .with_producer_epoch(0)
    });
    mock
}

async fn setup(v2: bool, max: i16) -> (Mock, Client, Producer) {
    setup_range(v2, 0, max).await
}

async fn setup_range(v2: bool, min: i16, max: i16) -> (Mock, Client, Producer) {
    let mock = coordinator(v2, max);
    mock.versions::<TxnOffsetCommitRequest>(min, max);
    let client = mock.client();
    let config = ProducerConfig {
        max_block: Duration::from_secs(3),
        ..ProducerConfig::transactional("tx")
    };
    let producer = Producer::new(client.clone(), config).unwrap();
    producer.init_transactions().await.unwrap();
    producer.begin().await.unwrap();
    (mock, client, producer)
}

fn offset() -> TransactionOffset {
    TransactionOffset {
        offset: 37,
        leader_epoch: Some(3),
        metadata: "payload".into(),
    }
}

pub(super) fn response(
    request: TxnOffsetCommitRequest,
    error: Option<ResponseError>,
) -> TxnOffsetCommitResponse {
    let topics = request.topics.into_iter().map(|topic| {
        let parts = topic.partitions.into_iter().map(|p| {
            TxnOffsetCommitResponsePartition::default()
                .with_partition_index(p.partition_index)
                .with_error_code(error.map_or(0, |e| e.code()))
        });
        TxnOffsetCommitResponseTopic::default()
            .with_name(topic.name)
            .with_topic_id(topic.topic_id)
            .with_partitions(parts.collect())
    });
    TxnOffsetCommitResponse::default().with_topics(topics.collect())
}

/// Java: TxnOffsetCommitRequestTest.testForTopicNamesCapsAtTransactionV1WhenTransactionV2IsDisabled
/// Java: TxnOffsetCommitRequestTest.testForTopicNamesCapsAtV5WhenTransactionV2IsEnabled
/// Java: TxnOffsetCommitRequestTest.testForTopicIdsOrNamesCapsAtTransactionV1WhenTransactionV2IsDisabled
/// Java: TxnOffsetCommitRequestTest.testForTopicIdsOrNamesUsesLatestVersionWhenTransactionV2IsEnabled
#[tokio::test(start_paused = true)]
async fn offset_commit_version_ceilings() {
    // Java exposes latestAllowedVersion. Observe the same boundary at negotiation,
    // including coordinators that offer nothing at or below it.
    for (v2, topic, ceiling) in [
        (false, "missing", 4),
        (true, "missing", 5),
        (false, "input", 4),
        (true, "input", 6),
    ] {
        for min in [0, ceiling, ceiling + 1] {
            let (mock, client, producer) = setup_range(v2, min, 7).await;
            if !v2 {
                mock.on::<AddOffsetsToTxnRequest>(|_, _| AddOffsetsToTxnResponse::default());
            }
            if min <= ceiling {
                mock.act::<TxnOffsetCommitRequest>(move |_, version, request| {
                    assert_eq!(version, ceiling);
                    let [entry] = request.topics.as_slice() else {
                        panic!("expected one offset topic");
                    };
                    if ceiling == 6 {
                        assert_eq!(entry.topic_id, topic_id(topic));
                        assert!(entry.name.0.is_empty());
                    } else {
                        assert_eq!(entry.name.0.as_str(), topic);
                        assert!(entry.topic_id.is_nil());
                    }
                    Action::Reply(response(request, None))
                });
            }
            let result = producer
                .send_offsets([((topic, 0), offset())], &GroupMetadata::new("group"))
                .await;
            let expected_id = (topic == "input").then(|| topic_id(topic));
            assert_eq!(client.metadata().topic_id(topic), expected_id);
            if min <= ceiling {
                result.unwrap();
            } else {
                assert!(
                    matches!(result, Err(Error::UnsupportedVersion(_))),
                    "{result:?}"
                );
                assert!(mock.seen::<TxnOffsetCommitRequest>().is_empty());
            }
            mock.done();
        }
    }
}

/// Java: TxnOffsetCommitRequestTest.testVersionSupportForGroupMetadata
#[tokio::test(start_paused = true)]
async fn group_metadata_needs_version_three() {
    for max in 0..=5 {
        for (generation, member, instance) in [
            (-1, "", None),
            (5, "member", Some("instance")),
            (-1, "member", None),
            (-1, "", Some("instance")),
            (0, "", None),
            (-2, "", None),
        ] {
            let v2 = max == 5;
            let (mock, _, producer) = setup(v2, max).await;
            let group = GroupMetadata {
                generation_id: generation,
                member_id: member.into(),
                group_instance_id: instance.map(String::from),
                ..GroupMetadata::new("group")
            };
            if !v2 {
                mock.on::<AddOffsetsToTxnRequest>(|_, _| AddOffsetsToTxnResponse::default());
            }
            let supported = max >= 3 || group == GroupMetadata::new("group");
            if supported {
                mock.act::<TxnOffsetCommitRequest>(move |_, version, request| {
                    assert_eq!(version, max);
                    assert_eq!(request.generation_id_or_member_epoch, generation);
                    assert_eq!(request.member_id.as_str(), member);
                    assert_eq!(request.group_instance_id.as_deref(), instance);
                    Action::Reply(response(request, None))
                });
            }
            let result = producer
                .send_offsets([(("input", 0), offset())], &group)
                .await;
            if supported {
                result.unwrap();
            } else {
                assert!(
                    matches!(result, Err(Error::UnsupportedVersion(_))),
                    "v{max} {group:?}: {result:?}"
                );
                assert!(mock.seen::<TxnOffsetCommitRequest>().is_empty());
            }
            mock.done();
        }
    }
}

/// Java: EndTxnRequestTest.testEndTxnRequestWithParameterizedTransactionsV2
#[tokio::test(start_paused = true)]
async fn end_txn_uses_the_transaction_protocol() {
    use kafka_protocol::messages::{EndTxnRequest, EndTxnResponse};

    for v2 in [false, true] {
        let mock = Mock::new();
        mock.state().transaction_v2 = v2;
        mock.state().topics.insert("input".into(), vec![0]);
        mock.versions::<EndTxnRequest>(0, 5);
        mock.on::<InitProducerIdRequest>(|_, _| {
            InitProducerIdResponse::default()
                .with_producer_id(ProducerId(1))
                .with_producer_epoch(0)
        });
        let producer =
            Producer::new(mock.client(), ProducerConfig::transactional("txn_id")).unwrap();
        producer.init_transactions().await.unwrap();
        producer.begin().await.unwrap();
        if !v2 {
            mock.on::<AddOffsetsToTxnRequest>(|_, _| AddOffsetsToTxnResponse::default());
        }
        mock.on::<TxnOffsetCommitRequest>(|_, req| response(req, None));
        producer
            .send_offsets([(("input", 0), offset())], &GroupMetadata::new("group"))
            .await
            .unwrap();
        mock.act::<EndTxnRequest>(move |_, version, request| {
            assert_eq!(version, if v2 { 5 } else { 4 });
            assert!(request.committed);
            assert_eq!(request.transactional_id.0.as_str(), "txn_id");
            assert_eq!((request.producer_id.0, request.producer_epoch), (1, 0));
            Action::Reply(
                EndTxnResponse::default()
                    .with_producer_id(ProducerId(1))
                    .with_producer_epoch(1),
            )
        });
        producer.commit().await.unwrap();
        mock.done();
    }
}

/// Java: KafkaProducerTest.testSendOffsetsToTransactionNegotiatesV6WhenMetadataKnowsTopicId
/// Java: KafkaProducerTest.testSendOffsetsToTransactionTriggersMetadataRefreshThenNegotiatesV6
/// Java: TransactionManagerTest.testTxnOffsetCommitNegotiatesV6WhenAllTopicIdsAreAvailable
/// Java: TransactionManagerTest.testTxnOffsetCommitDowngradesToV5WhenAnyTopicIdIsMissing
#[tokio::test(start_paused = true)]
async fn transaction_offsets_use_one_format() {
    for (v2, warm, missing, max, expected) in [
        (true, false, false, 6, 6),
        (true, true, false, 6, 6),
        (true, false, true, 6, 5),
        (true, false, false, 5, 5),
        (false, true, false, 6, 4),
    ] {
        let (mock, client, producer) = setup(v2, max).await;
        if warm {
            client.update_metadata(&["input"]).await.unwrap();
        }
        if !v2 {
            mock.on::<AddOffsetsToTxnRequest>(|_, _| AddOffsetsToTxnResponse::default());
        }
        mock.act::<TxnOffsetCommitRequest>(move |_, version, request| {
            assert_eq!(version, expected);
            assert_eq!(request.topics.len(), if missing { 2 } else { 1 });
            for (topic, name) in request.topics.iter().zip(["input", "missing"]) {
                if version == 6 {
                    assert_eq!(topic.topic_id, topic_id(name));
                    assert!(topic.name.0.is_empty());
                } else {
                    assert_eq!(topic.name.0.as_str(), name);
                    assert!(topic.topic_id.is_nil());
                }
                assert_eq!(topic.partitions[0].committed_offset, 37);
            }
            assert_eq!(request.topics[0].partitions.len(), 2);
            Action::Reply(response(request, None))
        });
        let mut offsets = vec![(("input", 0), offset()), (("input", 1), offset())];
        if missing {
            offsets.push((("missing", 0), offset()));
        }
        producer
            .send_offsets(offsets, &GroupMetadata::new("group"))
            .await
            .unwrap();
        assert_eq!(mock.lookups(), 1);
        mock.done();
    }
}

#[tokio::test(start_paused = true)]
async fn multi_topic_offsets_require_distinct_ids() {
    use kafka_client::producer::{BatchProducer, OffsetCommit};

    for (batch, collision) in [(false, false), (false, true), (true, false), (true, true)] {
        let mock = coordinator(true, 6);
        mock.state().topics.insert("other".into(), vec![0]);
        let client = mock.client();
        if collision {
            let state = mock.clone();
            mock.on::<MetadataRequest>(move |_, request| {
                let mut reply = state.state().metadata(&request);
                for topic in &mut reply.topics {
                    topic.topic_id = topic_id("input");
                }
                reply
            });
        }
        let names = ["input", "other"];
        let metadata = client.update_metadata(&names).await.unwrap();
        assert_eq!(metadata.topic_id("input"), Some(topic_id("input")));
        assert_eq!(
            metadata.topic_id("other"),
            Some(topic_id(if collision { "input" } else { "other" }))
        );
        mock.act::<TxnOffsetCommitRequest>(move |_, version, request| {
            assert_eq!(version, if collision { 5 } else { 6 });
            assert_eq!(request.topics.len(), 2);
            for (topic, name) in request.topics.iter().zip(names) {
                if collision {
                    assert_eq!(topic.name.as_str(), name);
                    assert!(topic.topic_id.is_nil());
                } else {
                    assert_eq!(topic.topic_id, topic_id(name));
                    assert!(topic.name.0.is_empty());
                }
                assert_eq!(topic.partitions.len(), 1);
                assert_eq!(topic.partitions[0].partition_index, 0);
                assert_eq!(
                    topic.partitions[0].committed_offset,
                    if name == "input" { 37 } else { 42 }
                );
            }
            let mut reply = response(request, None);
            reply.topics.reverse();
            Action::Reply(reply)
        });
        if batch {
            let mut producer = BatchProducer::transactional(
                client,
                "tx",
                Duration::from_secs(60),
                Default::default(),
            )
            .await
            .unwrap();
            let offsets = names.map(|topic| OffsetCommit {
                topic,
                partition: 0,
                offset: if topic == "input" { 37 } else { 42 },
                metadata: "",
            });
            producer.stage_offsets("group", &offsets).await.unwrap();
        } else {
            let producer = Producer::new(client, ProducerConfig::transactional("tx")).unwrap();
            producer.init_transactions().await.unwrap();
            producer.begin().await.unwrap();
            let offsets = [
                (("input", 0), offset()),
                (
                    ("other", 0),
                    TransactionOffset {
                        offset: 42,
                        ..offset()
                    },
                ),
            ];
            producer
                .send_offsets(offsets, &GroupMetadata::new("group"))
                .await
                .unwrap();
        }
        mock.done();
    }
}

/// Java: TransactionManagerTest.testTxnOffsetCommitRetriesOnUnknownTopicIdAtV6
#[tokio::test(start_paused = true)]
async fn retry_uses_the_original_ids() {
    let (mock, client, producer) = setup(true, 6).await;
    client.update_metadata(&["input"]).await.unwrap();
    let (tx, mut first) = tokio::sync::oneshot::channel();
    let mut tx = Some(tx);
    mock.act::<TxnOffsetCommitRequest>(move |_, version, request| {
        assert_eq!(version, 6);
        assert_eq!(request.topics[0].topic_id, topic_id("input"));
        tx.take().unwrap().send(()).unwrap();
        Action::Reply(response(request, Some(ResponseError::UnknownTopicId)))
    });
    for wrong in [true, false] {
        mock.act::<TxnOffsetCommitRequest>(move |_, version, request| {
            assert_eq!(version, 6);
            assert_eq!(request.topics[0].topic_id, topic_id("input"));
            let mut answer = response(request, None);
            if wrong {
                answer.topics[0].topic_id = Uuid::from_u128(42);
            }
            Action::Reply(answer)
        });
    }
    let group = GroupMetadata::new("group");
    let sent = producer.send_offsets([(("input", 0), offset())], &group);
    tokio::pin!(sent);
    tokio::select! { biased; r = &mut first => r.unwrap(), r = &mut sent => panic!("early {r:?}") }
    let state = mock.clone();
    mock.on::<MetadataRequest>(move |_, request| {
        let mut reply = state.state().metadata(&request);
        reply.topics[0].topic_id = Uuid::from_u128(42);
        reply
    });
    let changed = client.update_metadata(&["input"]).await.unwrap();
    assert_eq!(changed.topic_id("input"), Some(Uuid::from_u128(42)));
    sent.await.unwrap();
    assert_eq!(mock.seen::<TxnOffsetCommitRequest>().len(), 3);
    mock.done();
}

#[tokio::test(start_paused = true)]
async fn close_interrupts_offset_lookup() {
    let (mock, _client, producer) = setup(true, 6).await;
    let (tx, asked) = tokio::sync::oneshot::channel();
    let mut tx = Some(tx);
    mock.act::<MetadataRequest>(move |_, _, _| {
        tx.take().unwrap().send(()).unwrap();
        Action::Silent
    });
    // Close must wake the parked caller, not just make its next poll fail.
    let waiting = producer.clone();
    let start = tokio::time::Instant::now();
    let call = tokio::spawn(async move {
        waiting
            .send_offsets([(("input", 0), offset())], &GroupMetadata::new("group"))
            .await
    });
    asked.await.unwrap();
    producer.close(Duration::ZERO).await;
    let result = call.await.unwrap();
    assert!(
        matches!(result, Err(Error::State(ref message)) if message.contains("closed")),
        "{result:?}"
    );
    assert!(start.elapsed() < Duration::from_secs(3));
    assert!(mock.seen::<TxnOffsetCommitRequest>().is_empty());
    mock.done();
}

#[tokio::test(start_paused = true)]
async fn metadata_lookup_expires() {
    let (mock, _, producer) = setup(true, 6).await;
    mock.silent::<MetadataRequest>();
    let start = tokio::time::Instant::now();
    let result = producer
        .send_offsets([(("input", 0), offset())], &GroupMetadata::new("group"))
        .await;
    assert!(
        matches!(result, Err(Error::Expired(ref message)) if message.contains("offset topic metadata")),
        "{result:?}"
    );
    assert_eq!(start.elapsed(), Duration::from_secs(3));
    assert!(mock.seen::<TxnOffsetCommitRequest>().is_empty());
    mock.done();
}

#[tokio::test(start_paused = true)]
async fn metadata_and_commit_share_one_deadline() {
    let (mock, _, producer) = setup(true, 6).await;
    mock.disconnect::<MetadataRequest>();
    mock.silent::<TxnOffsetCommitRequest>();
    let start = tokio::time::Instant::now();
    let result = producer
        .send_offsets([(("input", 0), offset())], &GroupMetadata::new("group"))
        .await;
    assert!(matches!(result, Err(Error::Expired(_))), "{result:?}");
    assert_eq!(start.elapsed(), Duration::from_secs(3));
    assert_eq!(mock.seen::<TxnOffsetCommitRequest>().len(), 1);
    mock.done();
}

#[tokio::test(start_paused = true)]
async fn metadata_cannot_cross_transactions() {
    let (mock, _, producer) = setup(true, 6).await;
    let group = GroupMetadata::new("group");
    let call = producer.send_offsets([(("input", 0), offset())], &group);
    tokio::pin!(call);
    assert!(futures::poll!(&mut call).is_pending());
    producer.abort().await.unwrap();
    producer.begin().await.unwrap();
    assert!(matches!(call.await, Err(Error::State(_))));
    assert!(mock.seen::<TxnOffsetCommitRequest>().is_empty());
    mock.done();
}
