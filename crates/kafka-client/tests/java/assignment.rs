//! Broker assignments when a consumer shares a warm client (K-24).
use super::admin::mock::{Mock, topic_id};
use kafka_client::consumer::{Consumer, ConsumerConfig, Event, GroupProtocol};
use kafka_protocol::messages::consumer_group_heartbeat_response::{Assignment, TopicPartitions};
use kafka_protocol::messages::{
    ConsumerGroupHeartbeatRequest, ConsumerGroupHeartbeatResponse, MetadataRequest,
};

#[tokio::test(start_paused = true)]
async fn a_warm_subscription_precedes_the_driver() {
    let mock = Mock::new();
    mock.state().topics.insert("input".into(), vec![0]);
    let client = mock.client();
    client.update_metadata(&["input"]).await.unwrap();
    let lookups = mock.seen::<MetadataRequest>().len();
    mock.on::<ConsumerGroupHeartbeatRequest>(|_, request| {
        let topic = TopicPartitions::default()
            .with_topic_id(topic_id("input"))
            .with_partitions(vec![0]);
        ConsumerGroupHeartbeatResponse::default()
            .with_member_id(Some(request.member_id))
            .with_member_epoch(1)
            .with_heartbeat_interval_ms(5000)
            .with_assignment(Some(
                Assignment::default().with_topic_partitions(vec![topic]),
            ))
    });
    let config = ConsumerConfig {
        group_protocol: GroupProtocol::Consumer,
        ..ConsumerConfig::group("group")
    };
    let mut consumer = Consumer::new(client, config).unwrap();
    // No yield between construction and subscribe on the paused current-thread runtime.
    consumer.subscribe(["input"]).unwrap();
    let Event::Assigned(parts) = consumer.event().await.unwrap() else {
        panic!("expected assignment")
    };
    assert_eq!(parts, vec![("input".to_string(), 0)]);
    assert_eq!(mock.seen::<MetadataRequest>().len(), lookups);
    mock.done();
}
