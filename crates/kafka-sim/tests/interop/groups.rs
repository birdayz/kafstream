//! Classic range assignment with one member of each of two clients.

use std::time::Duration;

use kafka_client::assignor::Strategy;
use kafka_client::consumer::{Consumer, ConsumerConfig, Event, OffsetReset};
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::process::ChildStdout;

use crate::harness::{Broker, Who, start};
use crate::records::{Rec, Step, produce};

type LinesOut = Lines<BufReader<ChildStdout>>;

async fn event(lines: &mut LinesOut) -> Value {
    let line = lines
        .next_line()
        .await
        .unwrap()
        .expect("member stopped before the test ended");
    serde_json::from_str(&line).unwrap_or_else(|_| panic!("member event: {line}"))
}

async fn their_assignment(lines: &mut LinesOut, topic: &str, count: usize) -> Vec<i32> {
    loop {
        let line = event(lines).await;
        if line["e"] == "assigned" {
            let partitions = line["partitions"].as_array().unwrap();
            if partitions.len() == count {
                return partitions
                    .iter()
                    .map(|tp| {
                        assert_eq!(tp[0], topic);
                        tp[1].as_i64().unwrap() as i32
                    })
                    .collect();
            }
        }
    }
}

async fn our_assignment(ours: &mut Consumer, topic: &str, count: usize) -> Vec<i32> {
    loop {
        if let Event::Assigned(partitions) = ours.event().await.unwrap()
            && partitions.len() == count
        {
            return partitions
                .into_iter()
                .map(|(t, p)| {
                    assert_eq!(t, topic);
                    p
                })
                .collect();
        }
    }
}

async fn pair(broker: &Broker, who: Who, ours_first: bool) {
    let group = format!("mixed-range-{who:?}-{ours_first}");
    let topic = group.to_lowercase();
    broker.create_topic(&topic, 2, &[]).await;
    let mut config = ConsumerConfig::group(&group);
    config.auto_offset_reset = OffsetReset::Earliest;
    config.enable_auto_commit = Some(false);
    config.partition_assignment_strategy = vec![Strategy::Range];
    let mut ours = Consumer::new(broker.client("mixed-group").await, config).unwrap();
    if ours_first {
        ours.subscribe([&topic]).unwrap();
        assert_eq!(our_assignment(&mut ours, &topic, 2).await, [0, 1]);
    }
    let assignor = match who {
        Who::Java => "org.apache.kafka.clients.consumer.RangeAssignor",
        Who::Librdkafka => "range",
        Who::Ours => unreachable!(),
    };
    let args = [
        topic.clone(),
        format!("group.id={group}"),
        format!("partition.assignment.strategy={assignor}"),
        "auto.offset.reset=earliest".to_owned(),
        "enable.auto.commit=false".to_owned(),
        "group.protocol=classic".to_owned(),
    ];
    let mut theirs = start(who, "member", broker, &args).await;
    let mut lines = BufReader::new(theirs.child.stdout.take().unwrap()).lines();
    if !ours_first {
        let mut initial = their_assignment(&mut lines, &topic, 2).await;
        initial.sort_unstable();
        assert_eq!(initial, [0, 1]);
        ours.subscribe([&topic]).unwrap();
    }
    let (our, their) = tokio::join!(
        our_assignment(&mut ours, &topic, 1),
        their_assignment(&mut lines, &topic, 1)
    );
    assert_ne!(our, their, "partitions must have distinct owners");
    let input: Vec<_> = (0..2)
        .map(|p| {
            Step::Send(Rec {
                topic: topic.clone(),
                partition: Some(p),
                value: Some(vec![p as u8]),
                ..Rec::default()
            })
        })
        .collect();
    assert_eq!(
        produce(Who::Ours, broker, &[], &input).await,
        [(0, 0), (1, 0)]
    );
    let our_read = async {
        let records = ours.poll().await.unwrap();
        let mut records = records.iter();
        let record = records.next().unwrap().unwrap();
        assert_eq!(
            (record.topic, record.partition, record.offset),
            (topic.as_str(), our[0], 0)
        );
        assert!(records.next().is_none());
        ours.commit().await.unwrap();
    };
    let their_read = async {
        let mut read = false;
        loop {
            let line = event(&mut lines).await;
            match line["e"].as_str().unwrap() {
                "record" => {
                    assert!(!read);
                    assert_eq!(line["t"], topic);
                    assert_eq!(line["p"], their[0]);
                    assert_eq!(line["o"], 0);
                    read = true;
                }
                "committed" => {
                    assert!(read);
                    assert_eq!(line["t"], topic);
                    assert_eq!(line["p"], their[0]);
                    assert_eq!(line["o"], 1);
                    break;
                }
                other => panic!("{who:?} {other}: {line}"),
            }
        }
    };
    tokio::join!(our_read, their_read);
    let offsets = ours
        .committed(&[(topic.clone(), 0), (topic.clone(), 1)])
        .await
        .unwrap();
    assert_eq!(offsets.len(), 2);
    assert!(
        offsets
            .values()
            .all(|o| o.as_ref().is_some_and(|o| o.offset == 1)),
        "{offsets:?}"
    );
    let mut stdin = theirs.child.stdin.take().unwrap();
    stdin.write_all(b"stop\n").await.unwrap();
    drop(stdin);
    assert_eq!(event(&mut lines).await["e"], "revoked");
    assert_eq!(event(&mut lines).await["e"], "closed");
    assert!(theirs.child.wait().await.unwrap().success());
    ours.close().await;
}

async fn mixed(broker: Broker) {
    for who in [Who::Java, Who::Librdkafka] {
        for ours_first in [true, false] {
            tokio::time::timeout(Duration::from_secs(60), pair(&broker, who, ours_first))
                .await
                .unwrap_or_else(|_| panic!("{who:?}, ours first: {ours_first} timed out"));
        }
    }
}

#[tokio::test]
async fn classic_range_on_apache_kafka() {
    mixed(Broker::apache().await).await;
}

#[tokio::test]
async fn classic_range_on_redpanda() {
    mixed(Broker::redpanda().await).await;
}
