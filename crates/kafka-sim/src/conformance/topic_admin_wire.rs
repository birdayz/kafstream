use std::time::Duration;

use kafka_protocol::error::ResponseError as E;
use kafka_protocol::messages::{
    CreateTopicsRequest, MetadataRequest, TopicName,
    create_topics_request::{CreatableReplicaAssignment, CreatableTopic},
    metadata_request::MetadataRequestTopic,
};

use super::{Env, named_topic};
use kafka_protocol::protocol::StrBytes;

fn text(value: &str) -> StrBytes {
    StrBytes::from_string(value.into())
}

pub async fn topic_admin_wire_versions(env: &Env, apache: bool) {
    let c = env.client().await;
    let conn = c.any_conn().await.unwrap();
    let topic = env.unique("topic-wire");
    let topic = TopicName(text(&topic));
    let base = CreatableTopic::default()
        .with_name(topic.clone())
        .with_num_partitions(1)
        .with_replication_factor(1);
    let timeout = Duration::from_secs(10);
    let create = async |t: CreatableTopic, v, validate| {
        let req = CreateTopicsRequest::default()
            .with_topics(vec![t])
            .with_timeout_ms(5_000)
            .with_validate_only(validate);
        conn.start(&req, v, timeout)
            .unwrap()
            .recv()
            .await
            .unwrap()
            .topics
            .remove(0)
    };
    let req = MetadataRequest::default()
        .with_allow_auto_topic_creation(false)
        .with_topics(Some(vec![
            MetadataRequestTopic::default().with_name(Some(topic.clone())),
        ]));
    assert_eq!(create(base.clone(), 2, true).await.error_code, 0);
    assert_eq!(
        conn.start(&req, 4, timeout)
            .unwrap()
            .recv()
            .await
            .unwrap()
            .topics[0]
            .error_code,
        E::UnknownTopicOrPartition.code(),
    );
    let bad = base
        .clone()
        .with_num_partitions(0)
        .with_replication_factor(0);
    assert_eq!(
        create(bad, 7, true).await.error_code,
        if apache {
            E::InvalidReplicationFactor.code()
        } else {
            E::InvalidPartitions.code()
        }
    );
    if !apache {
        return;
    }
    let bad = base
        .clone()
        .with_num_partitions(-1)
        .with_replication_factor(-1)
        .with_assignments(vec![
            CreatableReplicaAssignment::default().with_partition_index(1),
        ]);
    assert_eq!(
        create(bad, 7, false).await.error_code,
        E::InvalidReplicaAssignment.code()
    );
    assert!(create(base, 2, false).await.topic_id.is_nil());
    let current = named_topic(&conn, &topic.0, 0).await;
    assert_eq!(current.error_code, 0);
    assert_eq!(current.partitions[0].leader_epoch, -1);
    assert!(current.topic_id.is_nil());
}

pub async fn metadata_auto_creation_is_opt_in(env: &Env) {
    let c = env.client().await;
    let conn = c.any_conn().await.unwrap();
    let topic = env.unique("auto-wire");
    let req = MetadataRequest::default().with_topics(Some(vec![
        MetadataRequestTopic::default().with_name(Some(TopicName(text(&topic)))),
    ]));
    let query = async |version, allow| {
        let req = req.clone().with_allow_auto_topic_creation(allow);
        conn.start(&req, version, Duration::from_secs(5))
            .unwrap()
            .recv()
            .await
            .unwrap()
            .topics[0]
            .error_code
    };
    assert_eq!(query(4, false).await, E::UnknownTopicOrPartition.code());
    assert_eq!(query(3, true).await, E::UnknownTopicOrPartition.code());
    let until = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if query(4, false).await == 0 {
            break;
        }
        assert!(tokio::time::Instant::now() < until);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(start_paused = true)]
async fn simulated_metadata_auto_creation() {
    use std::sync::Arc;

    use crate::{Cluster, Host, Sim, network::Wire};

    let sim = Sim::new(1);
    sim.calm();
    let cluster = Cluster::start(sim.clone());
    cluster.set_auto_topic_creation(true);
    let env = Env {
        network: Arc::new(Wire {
            cluster,
            sim,
            host: Arc::new(Host::new("auto-topic".into())),
        }),
        brokers: Cluster::address(),
        run: "sim".into(),
    };
    metadata_auto_creation_is_opt_in(&env).await;
}
