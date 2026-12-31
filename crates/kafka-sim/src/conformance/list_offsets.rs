use std::sync::Arc;

use kafka_client::client::Lane;
use kafka_client::compression::KafkaCompression;
use kafka_client::producer::Producer;
use kafka_client::records::BatchBuilder;
use kafka_protocol::error::ResponseError as E;
use kafka_protocol::messages::{
    ApiKey, DeleteRecordsRequest, ListOffsetsRequest,
    delete_records_request::{DeleteRecordsPartition, DeleteRecordsTopic},
    list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic},
};
use kafka_protocol::protocol::StrBytes;

use super::{Env, named_topic};

pub async fn list_offsets_search_timestamps(env: &Env, apache: bool) {
    const T: i64 = 1_700_000_000_000;

    let topic: Arc<str> = env.unique("times").into();
    let c = env.client().await;
    c.create_topic(&topic, 1, 1, &[]).await.unwrap();
    let mut p = Producer::idempotent(c.clone(), KafkaCompression::None)
        .await
        .unwrap();
    let mut b = BatchBuilder::default();
    for t in [T + 10, T + 30, T + 20, T + 50, T + 40] {
        b.push(t, None, Some(b"at timestamp"));
    }
    p.send([(&topic, 0, &mut b)]).await.unwrap();
    p.flush().await.unwrap();
    let boot = c.any_conn().await.unwrap();
    let meta = named_topic(&boot, &topic, 9).await;
    let epoch = meta.partitions[0].leader_epoch;
    let conn = c
        .conn(meta.partitions[0].leader_id.0, Lane::Control)
        .await
        .unwrap();
    let name = kafka_protocol::messages::TopicName(StrBytes::from_string(topic.to_string()));
    let query = async |timestamp, version| {
        let req = ListOffsetsRequest::default()
            .with_replica_id((-1).into())
            .with_topics(vec![
                ListOffsetsTopic::default()
                    .with_name(name.clone())
                    .with_partitions(vec![
                        ListOffsetsPartition::default()
                            .with_current_leader_epoch(if version >= 4 { epoch } else { -1 })
                            .with_timestamp(timestamp),
                    ]),
            ]);
        let res = conn
            .send(&req, version)
            .unwrap()
            .recv()
            .await
            .unwrap()
            .topics
            .remove(0)
            .partitions
            .remove(0);
        (res.error_code, res.offset, res.timestamp, res.leader_epoch)
    };
    assert_eq!(query(T + 25, 5).await, (0, 1, T + 30, epoch));
    assert_eq!(query(T + 51, 5).await, (0, -1, -1, -1));
    let (_, max) = conn.broker_versions(ApiKey::ListOffsets as i16).unwrap();
    if max >= 7 {
        assert_eq!(query(-3, 7).await, (0, 3, T + 50, epoch));
    } else {
        assert!(!apache, "ListOffsets v7 is required");
    }
    if apache {
        assert_eq!(query(T + 25, 1).await, (0, 1, T + 30, -1));
        assert_eq!(
            query(-9, 10).await,
            (E::UnsupportedVersion.code(), -1, -1, -1)
        );
        assert_eq!(
            query(-3, 6).await,
            (E::UnsupportedVersion.code(), -1, -1, -1)
        );
        assert_eq!(query(-4, 8).await, (0, 0, -1, epoch));
        // There is no remote tier on this topic.
        assert_eq!(query(-5, 9).await, (0, -1, -1, -1));
    }
    let trim = DeleteRecordsRequest::default()
        .with_timeout_ms(5000)
        .with_topics(vec![
            DeleteRecordsTopic::default()
                .with_name(name.clone())
                .with_partitions(vec![DeleteRecordsPartition::default().with_offset(2)]),
        ]);
    let trimmed = conn.send(&trim, 2).unwrap().recv().await.unwrap();
    assert_eq!(trimmed.topics[0].partitions[0].low_watermark, 2);
    assert_eq!(query(T + 10, 5).await, (0, 2, T + 20, epoch));
    if apache {
        assert_eq!(query(-4, 8).await, (0, 2, -1, epoch));
    }
}

#[tokio::test(start_paused = true)]
async fn legacy_list_offsets_interprets_unknown_negative_times() {
    use crate::{Cluster, Era, Host, Sim, network::Wire};

    let sim = Sim::new(1);
    sim.calm();
    let cluster = Cluster::start_in(sim.clone(), Era::Kafka2_8);
    cluster.create_topic("legacy", 1);
    cluster.append("legacy", 0, 100, None, Some(b"first"));
    cluster.append("legacy", 0, 200, None, Some(b"last"));
    let env = Env {
        network: Arc::new(Wire {
            cluster,
            sim,
            host: Arc::new(Host::new("legacy".into())),
        }),
        brokers: Cluster::address(),
        run: "legacy".into(),
    };
    let c = env.client().await;
    let conn = c.conn(0, Lane::Control).await.unwrap();
    for timestamp in [-9, -5, -4, -3] {
        let req = ListOffsetsRequest::default()
            .with_replica_id((-1).into())
            .with_topics(vec![
                ListOffsetsTopic::default()
                    .with_name(StrBytes::from_static_str("legacy").into())
                    .with_partitions(vec![
                        ListOffsetsPartition::default().with_timestamp(timestamp),
                    ]),
            ]);
        let got = conn.send(&req, 6).unwrap().recv().await.unwrap();
        let p = &got.topics[0].partitions[0];
        assert_eq!((p.error_code, p.offset, p.timestamp), (0, 0, 100));
    }
}
