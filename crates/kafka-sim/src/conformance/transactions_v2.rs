use std::time::Duration;

use kafka_client::client::{Coordinator, Lane};
use kafka_client::compression::KafkaCompression;
use kafka_client::conn::Conn;
use kafka_client::records::{BatchBuilder, Stamp, batches, committed};
use kafka_protocol::error::ResponseError as E;
use kafka_protocol::messages::{
    AddPartitionsToTxnRequest, ApiVersionsRequest, EndTxnRequest, EndTxnResponse, FetchRequest,
    InitProducerIdRequest, OffsetFetchRequest, ProduceRequest, TxnOffsetCommitRequest,
    add_partitions_to_txn_request::AddPartitionsToTxnTopic,
    offset_fetch_request::OffsetFetchRequestTopic,
    produce_request::{PartitionProduceData, TopicProduceData},
    txn_offset_commit_request::{TxnOffsetCommitRequestPartition, TxnOffsetCommitRequestTopic},
};
use kafka_protocol::protocol::StrBytes;

use super::{Env, fetch_part, fetch_reply, named_topic};

type Identity = (i64, i16);

async fn produce(
    conn: &Conn,
    txn: &str,
    topic: &str,
    partition: i32,
    id: Identity,
    value: &str,
) -> i16 {
    append(conn, 12, make_produce(txn, topic, partition, id, 0, value)).await
}

fn make_produce(
    txn: &str,
    topic: &str,
    partition: i32,
    id: Identity,
    sequence: i32,
    value: &str,
) -> ProduceRequest {
    let mut batch = BatchBuilder::default();
    batch.push(1_700_000_000_000, None, Some(value.as_bytes()));
    let bytes = batch
        .finish(
            KafkaCompression::None,
            Stamp {
                producer_id: id.0,
                producer_epoch: id.1,
                base_sequence: sequence,
                transactional: true,
            },
        )
        .unwrap();
    ProduceRequest::default()
        .with_transactional_id(Some(text(txn).into()))
        .with_acks(-1)
        .with_timeout_ms(10_000)
        .with_topic_data(vec![
            TopicProduceData::default()
                .with_name(text(topic).into())
                .with_partition_data(vec![
                    PartitionProduceData::default()
                        .with_index(partition)
                        .with_records(Some(bytes)),
                ]),
        ])
}

async fn append(conn: &Conn, version: i16, request: ProduceRequest) -> i16 {
    conn.send(&request, version)
        .unwrap()
        .recv()
        .await
        .unwrap()
        .responses[0]
        .partition_responses[0]
        .error_code
}

async fn stage(conn: &Conn, txn: &str, group: &str, topic: &str, id: Identity, offset: i64) -> i16 {
    let request = TxnOffsetCommitRequest::default()
        .with_transactional_id(text(txn).into())
        .with_group_id(text(group).into())
        .with_producer_id(id.0.into())
        .with_producer_epoch(id.1)
        .with_topics(vec![
            TxnOffsetCommitRequestTopic::default()
                .with_name(text(topic).into())
                .with_partitions(vec![
                    TxnOffsetCommitRequestPartition::default().with_committed_offset(offset),
                ]),
        ]);
    conn.send(&request, 5).unwrap().recv().await.unwrap().topics[0].partitions[0].error_code
}

async fn end(conn: &Conn, txn: &str, id: Identity, commit: bool) -> EndTxnResponse {
    let req = EndTxnRequest::default()
        .with_transactional_id(text(txn).into())
        .with_producer_id(id.0.into())
        .with_producer_epoch(id.1)
        .with_committed(commit);
    conn.send(&req, 5).unwrap().recv().await.unwrap()
}

async fn advance(conn: &Conn, txn: &str, id: Identity, commit: bool) -> Identity {
    let reply = end(conn, txn, id, commit).await;
    assert_eq!(reply.error_code, 0, "{reply:?}");
    let next = (reply.producer_id.0, reply.producer_epoch);
    assert_eq!(next, (id.0, id.1 + 1));
    assert_retry(conn, txn, id, commit, next).await;
    next
}

async fn end_after_markers(conn: &Conn, txn: &str, id: Identity, commit: bool, next: Identity) {
    let again = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let reply = end(conn, txn, id, commit).await;
            if reply.error_code != E::ConcurrentTransactions.code() {
                return reply;
            }
            assert_eq!((reply.producer_id.0, reply.producer_epoch), (-1, -1));
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(again.error_code, 0, "{again:?}");
    assert_eq!((again.producer_id.0, again.producer_epoch), next);
}

async fn assert_retry(conn: &Conn, txn: &str, id: Identity, commit: bool, next: Identity) {
    end_after_markers(conn, txn, id, commit, next).await;
    assert_eq!(
        end(conn, txn, id, !commit).await.error_code,
        E::InvalidTxnState.code()
    );
}

fn text(s: &str) -> StrBytes {
    StrBytes::from_string(s.into())
}

/// The same requests run against opt-in simulation and Apache Kafka 4.1.1. Redpanda does not
/// finalize transaction.version 2 in the standalone fixture.
pub async fn transactions_v2_fence_the_previous_epoch(env: &Env) {
    let c = env.client().await;
    let txn = env.unique("transactions-v2");
    let group = env.unique("transactions-v2-group");
    let topic = env.unique("transactions-v2-records");
    c.create_topic(&topic, 2, 1, &[]).await.unwrap();
    let boot = c.any_conn().await.unwrap();
    let req = ApiVersionsRequest::default()
        .with_client_software_name(text("conformance"))
        .with_client_software_version(text("1"));
    let features = boot.send(&req, 4).unwrap().recv().await.unwrap();
    assert!(features.finalized_features_epoch >= 0);
    assert!(
        features
            .finalized_features
            .iter()
            .any(|f| f.name.as_str() == "transaction.version" && f.max_version_level >= 2)
    );
    let metadata = named_topic(&boot, &topic, 9).await;
    let leader = c
        .conn(metadata.partitions[0].leader_id.0, Lane::Control)
        .await
        .unwrap();
    let untouched = c
        .conn(metadata.partitions[1].leader_id.0, Lane::Control)
        .await
        .unwrap();
    let coor = c.coordinator(Coordinator::Transaction, &txn).await.unwrap();
    let coordinator = c.conn(coor, Lane::Control).await.unwrap();
    let gc = c.coordinator(Coordinator::Group, &group).await.unwrap();
    let group_conn = c.conn(gc, Lane::Group).await.unwrap();
    c.latest_committed_offsets(&group, &[(&topic, 0)])
        .await
        .unwrap();
    let init = InitProducerIdRequest::default()
        .with_transactional_id(Some(text(&txn).into()))
        .with_producer_id((-1).into())
        .with_producer_epoch(-1)
        .with_transaction_timeout_ms(60_000);
    let init = c
        .coordinator_request(
            (Coordinator::Transaction, &txn),
            "InitProducerId",
            &init,
            5,
            |r| r.error_code,
        )
        .await
        .unwrap();
    assert_eq!(init.error_code, 0);
    let initial = (init.producer_id.0, init.producer_epoch);
    assert_eq!(
        end(&coordinator, &txn, initial, true).await.error_code,
        E::InvalidTxnState.code()
    );
    let first = advance(&coordinator, &txn, initial, false).await;

    // Produce v12 enlists this partition without AddPartitionsToTxn.
    assert_eq!(produce(&leader, &txn, &topic, 0, first, "visible").await, 0);
    let second = advance(&coordinator, &txn, first, true).await;
    assert_eq!(
        end(&coordinator, &txn, first, false).await.error_code,
        E::InvalidTxnState.code()
    );

    // An offsets-only transaction also needs no AddOffsetsToTxn.
    assert_eq!(stage(&group_conn, &txn, &group, &topic, second, 4).await, 0);
    let req = OffsetFetchRequest::default()
        .with_group_id(text(&group).into())
        .with_require_stable(true)
        .with_topics(Some(vec![
            OffsetFetchRequestTopic::default()
                .with_name(text(&topic).into())
                .with_partition_indexes(vec![0]),
        ]));
    let pending = group_conn.send(&req, 7).unwrap().recv().await.unwrap();
    assert_eq!(
        pending.topics[0].partitions[0].error_code,
        E::UnstableOffsetCommit.code()
    );
    let third = advance(&coordinator, &txn, second, true).await;
    let offsets = c.committed_offsets(&group, &[(&topic, 0)]).await.unwrap();
    assert_eq!(offsets[&(topic.clone(), 0)].offset, 4);

    assert_eq!(produce(&leader, &txn, &topic, 0, third, "aborted").await, 0);
    assert_eq!(stage(&group_conn, &txn, &group, &topic, third, 6).await, 0);
    // This partition cannot fence from a local batch. The coordinator must refuse the old epoch.
    assert_eq!(
        produce(&untouched, &txn, &topic, 1, second, "stale").await,
        E::InvalidProducerEpoch.code()
    );
    assert_eq!(
        stage(&group_conn, &txn, &group, &topic, second, 100).await,
        E::InvalidProducerEpoch.code()
    );
    assert_eq!(
        end(&coordinator, &txn, second, true).await.error_code,
        E::ProducerFenced.code()
    );
    let fourth = advance(&coordinator, &txn, third, false).await;
    let offsets = c.committed_offsets(&group, &[(&topic, 0)]).await.unwrap();
    assert_eq!(offsets[&(topic.clone(), 0)].offset, 4);

    let req = FetchRequest::default()
        .with_session_epoch(-1)
        .with_isolation_level(1)
        .with_max_bytes(1 << 20)
        .with_topics(vec![fetch_part(&topic, 0, 1 << 20)]);
    let res = fetch_reply(&leader, &req, 12).await;
    let part = &res.responses[0].partitions[0];
    assert_eq!(part.error_code, 0);
    assert_eq!(
        part.high_watermark, 4,
        "each data transaction has one marker"
    );
    let aborted: Vec<_> = part
        .aborted_transactions
        .iter()
        .flatten()
        .map(|t| (t.producer_id.0, t.first_offset))
        .collect();
    let mut visible = Vec::new();
    let mut buf = Vec::new();
    for batch in committed(batches(part.records.clone().unwrap()).unwrap(), &aborted).unwrap() {
        for record in batch.records(&mut buf).unwrap() {
            visible.push(record.unwrap().value.unwrap().to_vec());
        }
    }
    assert_eq!(visible, [b"visible".to_vec()]);

    // Seed 7354: abort at the epoch just returned by a commit, before sending another batch.
    // If the markers are still pending, only CONCURRENT_TRANSACTIONS can precede success.
    assert_eq!(produce(&leader, &txn, &topic, 0, fourth, "last").await, 0);
    assert_eq!(
        produce(&untouched, &txn, &topic, 1, fourth, "other").await,
        0
    );
    let committed = end(&coordinator, &txn, fourth, true).await;
    assert_eq!(committed.error_code, 0);
    let fifth = (committed.producer_id.0, committed.producer_epoch);
    assert_eq!(fifth, (fourth.0, fourth.1 + 1));
    end_after_markers(&coordinator, &txn, fifth, false, (fifth.0, fifth.1 + 1)).await;

    init_recovers_the_epoch_after_an_abort(env).await;
    produce_uses_the_first_verification_mode(env).await;
    a_late_legacy_batch_blocks_the_next_sequence(env).await;
}

/// A legacy Produce that arrives again after the marker is too old for duplicate detection.
/// Even though Kafka rejects it, it leaves a verification entry for that sequence.
async fn a_late_legacy_batch_blocks_the_next_sequence(env: &Env) {
    let c = env.client().await;
    let topic = env.unique("late-legacy-batch");
    let txn = env.unique("late-legacy-txn");
    c.create_topic(&topic, 1, 1, &[]).await.unwrap();
    let boot = c.any_conn().await.unwrap();
    let metadata = named_topic(&boot, &topic, 9).await;
    let leader = c
        .conn(metadata.partitions[0].leader_id.0, Lane::Control)
        .await
        .unwrap();
    let coordinator = (Coordinator::Transaction, txn.as_str());
    let init = InitProducerIdRequest::default()
        .with_transactional_id(Some(text(&txn).into()))
        .with_transaction_timeout_ms(60_000);
    let r = c
        .coordinator_request(coordinator, "InitProducerId", &init, 4, |r| r.error_code)
        .await
        .unwrap();
    let id = (r.producer_id.0, r.producer_epoch);
    let add = AddPartitionsToTxnRequest::default()
        .with_v3_and_below_transactional_id(text(&txn).into())
        .with_v3_and_below_producer_id(r.producer_id)
        .with_v3_and_below_producer_epoch(id.1)
        .with_v3_and_below_topics(vec![
            AddPartitionsToTxnTopic::default()
                .with_name(text(&topic).into())
                .with_partitions(vec![0]),
        ]);
    let end = EndTxnRequest::default()
        .with_transactional_id(text(&txn).into())
        .with_producer_id(r.producer_id)
        .with_producer_epoch(id.1);
    let batch = |seq| make_produce(&txn, &topic, 0, id, seq, "record");
    for first in [true, false] {
        c.coordinator_request(coordinator, "AddPartitionsToTxn", &add, 3, |r| {
            r.results_by_topic_v3_and_below[0].results_by_partition[0].partition_error_code
        })
        .await
        .unwrap();
        if first {
            // The broker remembers only the last five batches.
            for seq in 0..6 {
                assert_eq!(append(&leader, 11, batch(seq)).await, 0);
            }
        } else {
            for seq in [0, 6] {
                assert_eq!(
                    append(&leader, 11, batch(seq)).await,
                    E::OutOfOrderSequenceNumber.code(),
                    "sequence {seq}"
                );
            }
        }
        let req = end.clone().with_committed(first);
        c.coordinator_request(coordinator, "EndTxn", &req, 3, |r| r.error_code)
            .await
            .unwrap();
        // A legacy decision does not bump the epoch. V5 still treats epoch -1 as a retry of zero.
        let broker = c.coordinator(Coordinator::Transaction, &txn).await.unwrap();
        let conn = c.conn(broker, Lane::Control).await.unwrap();
        assert_retry(&conn, &txn, (id.0, id.1 - 1), first, id).await;
    }
}

/// Apache Kafka remembers the epoch preceding a V2 abort, including one initiated by Init.
async fn init_recovers_the_epoch_after_an_abort(env: &Env) {
    let c = env.client().await;
    let topic = env.unique("init-after-abort-records");
    c.create_topic(&topic, 1, 1, &[]).await.unwrap();
    let boot = c.any_conn().await.unwrap();
    let metadata = named_topic(&boot, &topic, 9).await;
    let leader = c
        .conn(metadata.partitions[0].leader_id.0, Lane::Control)
        .await
        .unwrap();

    for explicit_abort in [false, true] {
        let txn = env.unique("init-after-abort");
        let req = InitProducerIdRequest::default()
            .with_transactional_id(Some(text(&txn).into()))
            .with_transaction_timeout_ms(60_000);
        let initial = c
            .coordinator_request(
                (Coordinator::Transaction, &txn),
                "InitProducerId",
                &req,
                5,
                |r| r.error_code,
            )
            .await
            .unwrap();
        assert_eq!(initial.error_code, 0);
        let identity = (initial.producer_id.0, initial.producer_epoch);
        let expected = (identity.0, identity.1 + 1);
        let broker = c.coordinator(Coordinator::Transaction, &txn).await.unwrap();
        let conn = c.conn(broker, Lane::Control).await.unwrap();
        let retry = req
            .clone()
            .with_producer_id(identity.0.into())
            .with_producer_epoch(identity.1);
        if explicit_abort {
            assert_eq!(advance(&conn, &txn, identity, false).await, expected);
        } else {
            assert_eq!(
                produce(&leader, &txn, &topic, 0, identity, "fenced").await,
                0
            );
            let pending = conn.send(&retry, 5).unwrap().recv().await.unwrap();
            assert_eq!(pending.error_code, E::ConcurrentTransactions.code());
            assert_retry(&conn, &txn, identity, false, expected).await;
        }
        let recovered = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let r = conn.send(&retry, 5).unwrap().recv().await.unwrap();
                if r.error_code != E::ConcurrentTransactions.code() {
                    return r;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap();
        for r in [
            recovered,
            conn.send(&retry, 5).unwrap().recv().await.unwrap(),
        ] {
            assert_eq!(r.error_code, 0, "explicit abort {explicit_abort}: {r:?}");
            assert_eq!((r.producer_id.0, r.producer_epoch), expected);
        }
        assert_eq!(
            end(&conn, &txn, identity, false).await.error_code,
            E::ProducerFenced.code()
        );
        let next = conn.send(&req, 5).unwrap().recv().await.unwrap();
        assert_eq!(next.error_code, 0);
        assert_eq!(
            (next.producer_id.0, next.producer_epoch),
            (identity.0, identity.1 + 2)
        );
    }
}

/// The first validation attempt fixes the mode until a data batch or a marker clears the guard.
async fn produce_uses_the_first_verification_mode(env: &Env) {
    let c = env.client().await;
    let topic = env.unique("produce-verification-records");
    c.create_topic(&topic, 1, 1, &[]).await.unwrap();
    let boot = c.any_conn().await.unwrap();
    let metadata = named_topic(&boot, &topic, 9).await;
    let leader = c
        .conn(metadata.partitions[0].leader_id.0, Lane::Control)
        .await
        .unwrap();

    for (prior, expected) in [
        (None, E::OutOfOrderSequenceNumber.code()),
        (Some((11, -1, 0, E::InvalidProducerEpoch)), 0),
        (
            Some((11, 0, 0, E::TransactionAbortable)),
            E::OutOfOrderSequenceNumber.code(),
        ),
        (Some((11, 0, 1, E::TransactionAbortable)), 0),
        (
            Some((12, 0, 1, E::OutOfOrderSequenceNumber)),
            E::OutOfOrderSequenceNumber.code(),
        ),
    ] {
        let txn = env.unique("produce-verification");
        let req = InitProducerIdRequest::default()
            .with_transactional_id(Some(text(&txn).into()))
            .with_transaction_timeout_ms(60_000);
        let init = c
            .coordinator_request(
                (Coordinator::Transaction, &txn),
                "InitProducerId",
                &req,
                5,
                |r| r.error_code,
            )
            .await
            .unwrap();
        assert_eq!(init.error_code, 0);
        let pid = (init.producer_id.0, init.producer_epoch);
        if let Some((v, epoch, seq, error)) = prior {
            let first = make_produce(&txn, &topic, 0, (pid.0, pid.1 + epoch), seq, "first");
            assert_eq!(append(&leader, v, first).await, error.code());
        }
        let second = make_produce(&txn, &topic, 0, pid, 1, "second");
        assert_eq!(
            append(&leader, 12, second).await,
            expected,
            "prior: {prior:?}"
        );
        if expected == 0 {
            let next = make_produce(&txn, &topic, 0, pid, 2, "third");
            assert_eq!(append(&leader, 12, next).await, 0);
        }
        let broker = c.coordinator(Coordinator::Transaction, &txn).await.unwrap();
        let coordinator = c.conn(broker, Lane::Control).await.unwrap();
        advance(&coordinator, &txn, pid, false).await;
    }
}

#[tokio::test(start_paused = true)]
async fn simulated_transactions_v2() {
    use std::sync::Arc;

    use crate::{Cluster, Host, Sim, network::Wire};

    let sim = Sim::new(1);
    sim.calm();
    let cluster = Cluster::start(sim.clone());
    cluster.set_transaction_v2(true);
    let env = Env {
        network: Arc::new(Wire {
            cluster,
            host: Arc::new(Host::new("test".into())),
            sim: sim.clone(),
        }),
        brokers: Cluster::address(),
        run: "txn-v2".into(),
    };
    transactions_v2_fence_the_previous_epoch(&env).await;
    assert_eq!(sim.failures(), Vec::<String>::new());
}
