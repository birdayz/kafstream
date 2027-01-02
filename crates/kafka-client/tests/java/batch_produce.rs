//! Batch Produce request and reply identities (K-25).
use std::sync::Arc;
use std::time::Duration;

use kafka_client::Error;
use kafka_client::producer::BatchProducer;
use kafka_client::records::BatchBuilder;
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::produce_response::{PartitionProduceResponse, TopicProduceResponse};
use kafka_protocol::messages::{
    AddPartitionsToTxnRequest, AddPartitionsToTxnResponse, InitProducerIdRequest,
    InitProducerIdResponse, MetadataRequest, ProduceRequest, ProduceResponse, ProducerId,
};

use super::admin::mock::{Action, Mock, topic_id};

async fn broker(v2: bool, max: i16, ids: [&'static str; 2]) -> (Mock, kafka_client::Client) {
    let mock = Mock::new();
    mock.state().transaction_v2 = v2;
    mock.versions::<ProduceRequest>(3, max);
    for name in ["a", "b"] {
        mock.state().topics.insert(name.into(), vec![0]);
    }
    let client = mock.client();
    let state = mock.clone();
    mock.on::<MetadataRequest>(move |_, req| {
        let mut reply = state.state().metadata(&req);
        for (t, id) in reply.topics.iter_mut().zip(ids) {
            t.topic_id = if id.is_empty() {
                Default::default()
            } else {
                topic_id(id)
            };
        }
        reply
    });
    client.update_metadata(&["a", "b"]).await.unwrap();
    mock.on::<InitProducerIdRequest>(|_, _| {
        InitProducerIdResponse::default()
            .with_producer_id(ProducerId(17))
            .with_producer_epoch(2)
    });
    (mock, client)
}

async fn setup(tx: Option<bool>, max: i16, ids: [&'static str; 2]) -> (Mock, BatchProducer) {
    let (mock, client) = broker(tx == Some(true), max, ids).await;
    let producer = if tx.is_some() {
        if tx == Some(false) {
            mock.on::<AddPartitionsToTxnRequest>(|_, _| AddPartitionsToTxnResponse::default());
        }
        BatchProducer::transactional(client, "tx", Duration::from_secs(60), Default::default())
            .await
            .unwrap()
    } else {
        BatchProducer::idempotent(client, Default::default())
            .await
            .unwrap()
    };
    (mock, producer)
}

async fn send(p: &mut BatchProducer) -> kafka_client::Result<()> {
    let [mut a, mut b] = ["a", "b"].map(|s| {
        let mut batch = BatchBuilder::default();
        batch.push(0, None, Some(s.as_bytes()));
        batch
    });
    p.send([(&Arc::from("a"), 0, &mut a), (&Arc::from("b"), 0, &mut b)])
        .await?;
    p.flush().await
}

fn success(req: ProduceRequest) -> ProduceResponse {
    ProduceResponse::default().with_responses(
        req.topic_data
            .into_iter()
            .rev()
            .map(|t| {
                TopicProduceResponse::default()
                    .with_name(t.name)
                    .with_topic_id(t.topic_id)
                    .with_partition_responses(vec![
                        PartitionProduceResponse::default().with_index(0),
                    ])
            })
            .collect(),
    )
}

/// Java: ProduceRequestTest.testV6AndBelowCannotUseZStdCompression
#[tokio::test(start_paused = true)]
async fn zstd_requires_produce_v7() {
    use kafka_client::compression::KafkaCompression::{Gzip, Zstd};
    use kafka_client::send::{Acks, Producer, ProducerConfig, Record};

    for batch in [false, true] {
        for (codec, max, retry, acks) in [
            (Zstd, 3, false, Acks::Leader),
            (Zstd, 4, false, Acks::Leader),
            (Zstd, 5, false, Acks::Leader),
            (Zstd, 6, false, Acks::Leader),
            (Zstd, 6, false, Acks::None),
            (Zstd, 7, false, Acks::Leader),
            (Zstd, 7, true, Acks::Leader),
            (Gzip, 3, false, Acks::Leader),
        ] {
            if batch && acks == Acks::None {
                continue;
            }
            let mock = Mock::new();
            mock.state().topics.insert("t".into(), vec![0]);
            mock.versions::<ProduceRequest>(3, max);
            let supported = codec != Zstd || max >= 7;
            if supported {
                let changed = mock.clone();
                mock.act::<ProduceRequest>(move |_, version, req| {
                    assert_eq!(version, max);
                    let records = req.topic_data[0].partition_data[0]
                        .records
                        .as_ref()
                        .unwrap();
                    assert_eq!(records[22] & 7, codec.to_protocol() as u8);
                    if retry {
                        changed.versions::<ProduceRequest>(3, 6);
                        Action::Disconnect
                    } else {
                        Action::Reply(success(req))
                    }
                });
            }
            let result = if batch {
                mock.on::<InitProducerIdRequest>(|_, _| {
                    InitProducerIdResponse::default()
                        .with_producer_id(ProducerId(17))
                        .with_producer_epoch(2)
                });
                let mut p = BatchProducer::idempotent(mock.client(), codec)
                    .await
                    .unwrap();
                let mut b = BatchBuilder::default();
                b.push(10, None, Some(b"a"));
                p.send([(&Arc::from("t"), 0, &mut b)]).await.unwrap();
                p.flush().await
            } else {
                let p = Producer::new(
                    mock.client(),
                    ProducerConfig {
                        acks,
                        enable_idempotence: Some(false),
                        compression: codec,
                        linger: Duration::ZERO,
                        ..Default::default()
                    },
                )
                .unwrap();
                p.send(Record::new("t").partition(0).timestamp(10).value("a"))
                    .await
                    .unwrap()
                    .await
                    .map(|_| ())
            };
            if supported && !retry {
                result.unwrap();
            } else {
                assert!(
                    matches!(result, Err(Error::UnsupportedVersion(_))),
                    "batch={batch} max={max} retry={retry}: {result:?}"
                );
            }
            assert_eq!(mock.seen::<ProduceRequest>().len(), usize::from(supported));
            mock.done();
        }
    }
}

#[tokio::test(start_paused = true)]
async fn record_produce_needs_distinct_ids() {
    use kafka_client::send::{Producer, ProducerConfig, Record};

    for (ids, expected) in [(["a", "b"], 13), (["a", ""], 12), (["a", "a"], 12)] {
        let (mock, client) = broker(true, 13, ids).await;
        let p = Producer::new(client, ProducerConfig::transactional("tx")).unwrap();
        p.init_transactions().await.unwrap();
        p.begin().await.unwrap();
        mock.act::<ProduceRequest>(move |_, version, req| {
            assert_eq!(version, expected);
            assert_eq!(req.topic_data.len(), 2);
            for (topic, name) in req.topic_data.iter().zip(["a", "b"]) {
                if version == 13 {
                    assert_eq!(topic.topic_id, topic_id(name));
                } else {
                    assert_eq!(topic.name.as_str(), name);
                }
            }
            let mut reply = success(req);
            // Replies are reversed. Give each topic a different offset.
            reply.responses[0].partition_responses[0].base_offset = 42;
            reply.responses[1].partition_responses[0].base_offset = 17;
            Action::Reply(reply)
        });
        let a = p
            .send(Record::new("a").partition(0).value("a"))
            .await
            .unwrap();
        let b = p
            .send(Record::new("b").partition(0).value("b"))
            .await
            .unwrap();
        p.flush().await;
        assert_eq!(a.await.unwrap().offset, Some(17));
        assert_eq!(b.await.unwrap().offset, Some(42));
        mock.done();
    }
}

#[tokio::test(start_paused = true)]
async fn record_v2_requires_implicit_enrollment() {
    use kafka_client::send::{Producer, ProducerConfig, Record};

    for (max, retry) in [(12, false), (13, false), (11, false), (12, true)] {
        let mock = Mock::new();
        mock.state().transaction_v2 = true;
        mock.state().topics.insert("t".into(), vec![0]);
        mock.versions::<ProduceRequest>(3, max);
        mock.on::<InitProducerIdRequest>(|_, _| {
            InitProducerIdResponse::default()
                .with_producer_id(ProducerId(17))
                .with_producer_epoch(2)
        });
        let p = Producer::new(mock.client(), ProducerConfig::transactional("tx")).unwrap();
        p.init_transactions().await.unwrap();
        p.begin().await.unwrap();
        if max >= 12 {
            let changed = mock.clone();
            mock.act::<ProduceRequest>(move |_, version, req| {
                assert_eq!(version, max);
                assert_eq!(req.transactional_id.as_ref().unwrap().0.as_str(), "tx");
                if retry {
                    changed.versions::<ProduceRequest>(3, 11);
                    Action::Disconnect
                } else {
                    Action::Reply(success(req))
                }
            });
        }
        let result = p
            .send(Record::new("t").partition(0).timestamp(10).value("a"))
            .await
            .unwrap()
            .await;
        if max < 12 || retry {
            assert!(
                matches!(result, Err(Error::UnsupportedVersion(_))),
                "{result:?}"
            );
        } else {
            result.unwrap();
        }
        assert!(mock.seen::<AddPartitionsToTxnRequest>().is_empty());
        assert_eq!(mock.seen::<ProduceRequest>().len(), usize::from(max >= 12));
        mock.done();
    }
}

#[tokio::test(start_paused = true)]
async fn batch_produce_versions() {
    for (tx, max, ids, expected) in [
        (None, 13, ["a", "b"], Some(13)),
        (None, 11, ["a", "b"], Some(11)),
        (Some(false), 13, ["a", "b"], Some(11)),
        (Some(true), 13, ["a", "b"], Some(13)),
        (Some(true), 13, ["a", ""], Some(12)),
        (Some(true), 13, ["a", "a"], Some(12)),
        (Some(true), 12, ["a", "b"], Some(12)),
        (Some(true), 11, ["a", "b"], None),
    ] {
        let (mock, mut p) = setup(tx, max, ids).await;
        if let Some(expected) = expected {
            mock.act::<ProduceRequest>(move |_, version, req| {
                assert_eq!(version, expected);
                assert_eq!(req.topic_data.len(), 2);
                for (topic, name) in req.topic_data.iter().zip(["a", "b"]) {
                    if version == 13 {
                        assert_eq!(topic.topic_id, topic_id(name));
                        assert!(topic.name.0.is_empty());
                    } else {
                        assert_eq!(topic.name.as_str(), name);
                        assert!(topic.topic_id.is_nil());
                    }
                }
                Action::Reply(success(req))
            });
            send(&mut p).await.unwrap();
        } else {
            assert!(matches!(
                send(&mut p).await,
                Err(Error::UnsupportedVersion(_))
            ));
            assert!(mock.seen::<ProduceRequest>().is_empty());
        }
        mock.done();
    }
}

#[tokio::test(start_paused = true)]
async fn batch_produce_matches_ids_on_retry() {
    for wrong in [false, true] {
        let (mock, mut p) = setup(Some(true), 13, ["a", "b"]).await;
        let again = mock.clone();
        mock.act::<ProduceRequest>(move |_, version, req| {
            assert_eq!(version, 13);
            let records = req.topic_data[1].partition_data[0].records.clone();
            let mut r = success(req);
            assert_eq!(r.responses[0].topic_id, topic_id("b"));
            r.responses[0].partition_responses[0].error_code = ResponseError::UnknownTopicId.code();
            again.act::<ProduceRequest>(move |_, version, req| {
                assert_eq!(version, 13);
                assert_eq!(req.topic_data.len(), 1);
                assert_eq!(req.topic_data[0].topic_id, topic_id("b"));
                assert_eq!(req.topic_data[0].partition_data[0].records, records);
                let mut r = success(req);
                if wrong {
                    r.responses[0].topic_id = topic_id("a");
                }
                Action::Reply(r)
            });
            Action::Reply(r)
        });
        let result = send(&mut p).await;
        if wrong {
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("no answer for a batch")
            );
        } else {
            result.unwrap();
        }
        mock.done();
    }
}
