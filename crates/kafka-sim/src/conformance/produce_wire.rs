use std::io;
use std::time::Duration;

use bytes::{BufMut, BytesMut};
use kafka_client::client::Lane;
use kafka_client::compression::KafkaCompression;
use kafka_client::records::{BatchBuilder, Stamp};
use kafka_protocol::error::ResponseError as E;
use kafka_protocol::messages::{
    ApiKey, FetchRequest, InitProducerIdRequest, ProduceRequest, RequestHeader, TopicName,
    fetch_request::{FetchPartition, FetchTopic},
    produce_request::{PartitionProduceData, TopicProduceData},
};
use kafka_protocol::protocol::{Encodable, StrBytes};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::{Env, api_versions, named_topic};

pub async fn produce_wire_outcomes(env: &Env, apache: bool) {
    const VERSION: i16 = 9;
    let c = env.client().await;
    let topic = env.unique("acks-wire");
    c.create_topic(&topic, 1, 1, &[]).await.unwrap();
    let boot = c.any_conn().await.unwrap();
    let meta = named_topic(&boot, &topic, 9).await;
    let leader = meta.partitions[0].leader_id.0;
    let conn = c.conn(leader, Lane::Control).await.unwrap();
    let stamped = |acks, index, corrupt, stamp| {
        let mut b = BatchBuilder::default();
        b.push(1_700_000_000_000, None, Some(b"record"));
        let data = b.finish(KafkaCompression::None, stamp).unwrap();
        let data = if corrupt {
            let mut data = BytesMut::from(data.as_ref());
            data[17] ^= 1;
            data.freeze()
        } else {
            data
        };
        ProduceRequest::default()
            .with_acks(acks)
            .with_timeout_ms(5_000)
            .with_topic_data(vec![
                TopicProduceData::default()
                    .with_name(TopicName(StrBytes::from_string(topic.clone())))
                    .with_partition_data(vec![
                        PartitionProduceData::default()
                            .with_index(index)
                            .with_records(Some(data)),
                    ]),
            ])
    };
    let req = |acks, index, corrupt| stamped(acks, index, corrupt, Stamp::NONE);
    let answer = async |req: ProduceRequest| {
        conn.start(&req, VERSION, Duration::from_secs(5))
            .unwrap()
            .recv()
            .await
            .unwrap()
            .responses[0]
            .partition_responses[0]
            .clone()
    };
    let until = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let status = answer(req(1, 0, false)).await;
        if status.error_code == 0 {
            assert_eq!(status.base_offset, 0);
            break;
        }
        assert_eq!(status.error_code, E::NotLeaderOrFollower.code());
        assert!(tokio::time::Instant::now() < until);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let address = if env.brokers.contains(',') {
        format!("kafka-{leader}:9092")
    } else {
        env.brokers.clone()
    };
    let (mut r, mut w) = env
        .network
        .connect(&address, &Default::default())
        .await
        .unwrap();
    let encode = |index| {
        let mut frame = BytesMut::new();
        frame.put_i32(0);
        RequestHeader::default()
            .with_request_api_key(ApiKey::Produce as i16)
            .with_request_api_version(VERSION)
            .with_correlation_id(70)
            .with_client_id(Some(StrBytes::from_static_str("produce-wire")))
            .encode(&mut frame, ApiKey::Produce.request_header_version(VERSION))
            .unwrap();
        req(0, index, false).encode(&mut frame, VERSION).unwrap();
        let len = (frame.len() - 4) as i32;
        frame[..4].copy_from_slice(&len.to_be_bytes());
        frame
    };
    w.write_all(&encode(0)).await.unwrap();
    // ApiVersions checks its own correlation ID: there must be no intervening Produce frame.
    assert_eq!(api_versions(&mut r, &mut w, 0).await.error_code, 0);
    assert_eq!(
        answer(req(2, 0, false)).await.error_code,
        E::InvalidRequiredAcks.code()
    );
    assert_eq!(
        answer(req(1, 0, true)).await.error_code,
        E::CorruptMessage.code()
    );
    assert_eq!(answer(req(1, 0, false)).await.base_offset, 2);
    let fetch = FetchRequest::default()
        .with_replica_id((-1).into())
        .with_max_bytes(16_384)
        .with_topics(vec![
            FetchTopic::default()
                .with_topic(TopicName(StrBytes::from_string(topic.clone())))
                .with_partitions(vec![
                    FetchPartition::default()
                        .with_fetch_offset(100)
                        .with_partition_max_bytes(16_384),
                ]),
        ]);
    let response = conn
        .start(&fetch, 5, Duration::from_secs(5))
        .unwrap()
        .recv()
        .await
        .unwrap();
    let p = &response.responses[0].partitions[0];
    assert_eq!(p.error_code, E::OffsetOutOfRange.code());
    assert_eq!(
        (p.high_watermark, p.last_stable_offset, p.log_start_offset),
        if apache { (-1, -1, -1) } else { (3, 3, 0) }
    );
    if apache {
        let identity = conn
            .start(
                &InitProducerIdRequest::default().with_transactional_id(None),
                3,
                Duration::from_secs(5),
            )
            .unwrap()
            .recv()
            .await
            .unwrap();
        assert_eq!(identity.error_code, 0);
        let stamp = |epoch, sequence| Stamp {
            producer_id: identity.producer_id.0,
            producer_epoch: epoch,
            base_sequence: sequence,
            transactional: false,
        };
        assert_eq!(
            answer(stamped(1, 0, false, stamp(0, 7))).await.base_offset,
            3
        );
        assert_eq!(
            answer(stamped(1, 0, false, stamp(1, 8))).await.error_code,
            E::OutOfOrderSequenceNumber.code()
        );
        assert_eq!(
            answer(stamped(1, 0, false, stamp(0, 8))).await.base_offset,
            4
        );

        let fresh = conn
            .start(
                &InitProducerIdRequest::default().with_transactional_id(None),
                3,
                Duration::from_secs(5),
            )
            .unwrap()
            .recv()
            .await
            .unwrap();
        assert_eq!(fresh.error_code, 0);
        for (epoch, sequence, error, offset) in [
            (-1, 0, 0, 5),
            (-1, 5, 0, 6),
            (0, 8, 0, 7),
            (0, 8, 0, 7),
            (0, 10, E::OutOfOrderSequenceNumber.code(), -1),
            (0, 9, 0, 8),
        ] {
            let stamp = Stamp {
                producer_id: fresh.producer_id.0,
                producer_epoch: epoch,
                base_sequence: sequence,
                transactional: false,
            };
            let r = answer(stamped(1, 0, false, stamp)).await;
            assert_eq!((r.error_code, r.base_offset), (error, offset));
        }
    }
    // Both brokers close on a failed unanswered produce.
    w.write_all(&encode(999)).await.unwrap();
    w.flush().await.unwrap();
    let got = tokio::time::timeout(Duration::from_secs(5), r.read_i32()).await;
    assert!(
        matches!(&got, Ok(Err(e)) if matches!(e.kind(), io::ErrorKind::UnexpectedEof | io::ErrorKind::ConnectionReset)),
        "failed Produce with acks=0 should close without replying: {got:?}"
    );
}
