//! Group offsets written by one client and fetched by the others.

use std::collections::BTreeMap;

use kafka_client::consumer::{Consumer, ConsumerConfig, OffsetAndMetadata};
use serde_json::json;

use crate::harness::{ALL, Broker, Who, run};

async fn offsets(broker: Broker) {
    let topic = "offset-interop";
    broker.create_topic(topic, 3, &[]).await;
    let wanted = [
        (topic.to_owned(), 0),
        (topic.to_owned(), 1),
        (topic.to_owned(), 2),
    ];
    let target = format!("{topic}:0,{topic}:1,{topic}:2");
    for writer in ALL {
        let group = format!("offset-interop-{writer:?}");
        let mut config = ConsumerConfig::group(&group);
        config.enable_auto_commit = Some(false);
        let mut ours = Consumer::new(broker.client("offset-interop").await, config).unwrap();
        let settings = [
            format!("group.id={group}"),
            "enable.auto.commit=false".to_owned(),
        ];
        let offsets = BTreeMap::from([
            (
                wanted[0].clone(),
                OffsetAndMetadata {
                    offset: 7,
                    leader_epoch: Some(0),
                    // The Python binding reads nonempty metadata as a C string,
                    // though the Kafka field is length-delimited.
                    metadata: String::new(),
                },
            ),
            (wanted[1].clone(), OffsetAndMetadata::from(19)),
        ]);
        if writer == Who::Ours {
            ours.commit_offsets(offsets.clone()).await.unwrap();
        } else {
            let input: Vec<_> = offsets.iter().map(|((topic, p), o)| json!({
                "t": topic, "p": p, "o": o.offset, "epoch": o.leader_epoch, "metadata": o.metadata,
            })).collect();
            run(writer, "commit", &broker, &settings, &input).await;
        }
        let expected: BTreeMap<_, _> = wanted
            .iter()
            .map(|tp| (tp.clone(), offsets.get(tp).cloned()))
            .collect();
        for reader in ALL {
            let found = if reader == Who::Ours {
                ours.committed(&wanted).await.unwrap()
            } else {
                let mut args = vec![target.clone()];
                args.extend(settings.clone());
                let out = run(reader, "committed", &broker, &args, &[]).await;
                assert_eq!(out.len(), wanted.len());
                out.into_iter()
                    .map(|line| {
                        let tp = (
                            line["t"].as_str().unwrap().to_owned(),
                            line["p"].as_i64().unwrap() as i32,
                        );
                        let offset = line["o"].as_i64().map(|offset| OffsetAndMetadata {
                            offset,
                            leader_epoch: line["epoch"].as_i64().map(|epoch| epoch as i32),
                            metadata: line["metadata"].as_str().unwrap().to_owned(),
                        });
                        (tp, offset)
                    })
                    .collect()
            };
            assert_eq!(found, expected, "{writer:?} -> {reader:?}");
        }
        ours.close().await;
    }
}

/// Check the Rust client against the result observed separately with Java Admin 4.4.0.
#[tokio::test]
async fn pending_upload_without_tiered_storage() {
    use kafka_client::admin::{Admin, OffsetSpec};
    use kafka_client::send::{Producer, ProducerConfig, Record};

    let broker = Broker::apache().await;
    let topic = "local-only";
    broker.create_topic(topic, 1, &[]).await;
    let client = broker.client("pending-upload").await;
    let producer = Producer::new(client.clone(), ProducerConfig::default()).unwrap();
    let sent = producer
        .send(Record::new(topic).value("one"))
        .await
        .unwrap();
    sent.await.unwrap();
    let partition = (topic.to_owned(), 0);
    let admin = Admin::new(client.clone());
    for (spec, expected) in [
        (OffsetSpec::Latest, 1),
        (OffsetSpec::EarliestPendingUpload, -1),
    ] {
        let result = admin
            .list_offsets([(partition.clone(), spec)])
            .await
            .unwrap();
        let listed = result[&partition].as_ref().unwrap();
        assert_eq!(listed.offset, expected);
        if expected == -1 {
            assert_eq!((listed.timestamp, listed.leader_epoch), (-1, None));
        }
    }
    let mut consumer = Consumer::new(client, ConsumerConfig::default()).unwrap();
    let ends = consumer
        .end_offsets(std::slice::from_ref(&partition))
        .await
        .unwrap();
    assert_eq!(ends[&partition], 1);
}

/// Same cold and warm topic lookups as the Kafka 4.4.0 Java producer control.
#[tokio::test]
async fn transactional_offsets_on_apache_kafka() {
    use kafka_client::send::{GroupMetadata, Producer, ProducerConfig, TransactionOffset};

    use kafka_client::{Client, network::Tcp};
    use kafka_protocol::messages::RequestKind;
    use kafka_sim::faults::{Faults, Faulty};
    use std::sync::{Arc, Mutex};

    let broker = Broker::apache().await;
    let topic = "input";
    broker.create_topic(topic, 1, &[]).await;
    for (offset, group) in [
        (1, "cold"),
        (2, "warm"),
        (3, "batch-cold"),
        (4, "batch-warm"),
    ] {
        let commits = Arc::new(Mutex::new(Vec::new()));
        let seen = commits.clone();
        let faults = Faults::new(
            0,
            &[],
            |_| {},
            move |_, request| {
                if let RequestKind::TxnOffsetCommit(commit) = request {
                    seen.lock().unwrap().push(commit.topics.clone());
                }
            },
        );
        let network = Arc::new(Faulty {
            inner: Arc::new(Tcp),
            faults: Arc::new(faults),
            client: 0,
            buffer: 1 << 20,
            clock: 0,
        });
        let client = Client::connect_on(network, &broker.address, group, Default::default())
            .await
            .unwrap();
        let metadata = format!("payload-{group}");
        let batch = group.starts_with("batch-");
        if batch {
            use kafka_client::producer::{BatchProducer, OffsetCommit};
            let mut producer = BatchProducer::transactional(
                client.clone(),
                group,
                std::time::Duration::from_secs(60),
                Default::default(),
            )
            .await
            .unwrap();
            if group == "batch-warm" {
                client.refresh_metadata(&[topic]).await.unwrap();
            } else {
                assert!(client.metadata().topic_id(topic).is_none());
            }
            let offsets = [OffsetCommit {
                topic,
                partition: 0,
                offset,
                metadata: &metadata,
            }];
            producer.commit(group, &offsets).await.unwrap();
        } else {
            let producer =
                Producer::new(client.clone(), ProducerConfig::transactional(group)).unwrap();
            producer.init_transactions().await.unwrap();
            if group == "warm" {
                assert_eq!(producer.partitions(topic).await.unwrap(), 1);
            } else {
                assert!(client.metadata().topic_id(topic).is_none());
            }
            producer.begin().await.unwrap();
            let value = TransactionOffset {
                offset,
                leader_epoch: Some(0),
                metadata: metadata.clone(),
            };
            producer
                .send_offsets([((topic, 0), value)], &GroupMetadata::new(group))
                .await
                .unwrap();
            producer.commit().await.unwrap();
        }
        // Only v6 encodes the topic ID instead of the name on the wire.
        let id = client.metadata().topic_id(topic).unwrap();
        assert!(!id.is_nil());
        let requests = std::mem::take(&mut *commits.lock().unwrap());
        assert!(!requests.is_empty());
        for topics in requests {
            assert_eq!(topics.len(), 1);
            assert_eq!(topics[0].topic_id, id);
            assert!(topics[0].name.0.is_empty());
        }
        let mut reader =
            Consumer::new(broker.client("check").await, ConsumerConfig::group(group)).unwrap();
        let key = (topic.to_owned(), 0);
        let offsets = reader.committed(std::slice::from_ref(&key)).await.unwrap();
        assert_eq!(
            offsets[&key],
            Some(OffsetAndMetadata {
                offset,
                leader_epoch: (!batch).then_some(0),
                metadata
            })
        );
    }
}

#[tokio::test]
async fn offsets_on_apache_kafka() {
    offsets(Broker::apache().await).await;
}

#[tokio::test]
async fn offsets_on_redpanda() {
    offsets(Broker::redpanda().await).await;
}
