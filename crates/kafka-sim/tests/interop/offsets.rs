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

#[tokio::test]
async fn offsets_on_apache_kafka() {
    offsets(Broker::apache().await).await;
}

#[tokio::test]
async fn offsets_on_redpanda() {
    offsets(Broker::redpanda().await).await;
}
