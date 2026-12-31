//! `KafkaProducerTest`, and what other tests of the Java producer need a whole one for.

use kafka_client::admin::{Admin, NewPartitions};
use kafka_client::send::{GroupMetadata, TransactionOffset};

use super::*;

fn transactional() -> ProducerConfig {
    ProducerConfig {
        max_block: secs(10),
        ..ProducerConfig::transactional("some.id")
    }
}

fn idempotent(yes: bool) -> ProducerConfig {
    ProducerConfig {
        enable_idempotence: Some(yes),
        ..Default::default()
    }
}

fn offsets(offset: i64) -> [((&'static str, i32), TransactionOffset); 1] {
    let offset = TransactionOffset {
        offset,
        leader_epoch: None,
        metadata: String::new(),
    };
    [(("t", 0), offset)]
}

// The end.

/// Java: KafkaProducerTest.closeShouldBeIdempotent
#[test]
fn a_producer_can_be_closed_twice() {
    run(&[], async |world| {
        // Nobody can be reached.
        (0..3).for_each(|broker| world.host.cut(broker));
        let producer = world.producer(ProducerConfig::default());
        let start = Instant::now();
        producer.close(Duration::MAX).await;
        producer.close(Duration::MAX).await;
        assert_eq!(start.elapsed(), Duration::ZERO);
    });
}

/// Java: KafkaProducerTest.shouldCloseProperlyAndThrowIfInterrupted
#[test]
fn close_waits_for_records_and_can_be_given_up() {
    let slow = [all(ApiKey::Produce, Happens::Slow(5000))];
    run(&slow, async |world| {
        let config = ProducerConfig {
            batch_size: 1,
            ..Default::default()
        };
        let producer = world.producer(config);
        let sent = producer
            .send(Record::new("t").value("value"))
            .await
            .unwrap();
        let close = timeout(ms(100), producer.close(Duration::MAX)).await;
        assert!(close.is_err(), "the record is not written yet");
        // It is closed nevertheless, and the record is written.
        assert!(is_state(producer.send(Record::new("t")).await));
        assert!(!sent.is_done());
        producer.close(Duration::MAX).await;
        assert!(sent.is_done());
        assert_eq!(sent.await.unwrap().offset, Some(0));
    });
}

/// Java: KafkaProducerTest.testCloseIsForcedOnPendingFindCoordinator
/// Java: KafkaProducerTest.testCloseIsForcedOnPendingInitProducerId
/// Java: KafkaProducerTest.testCloseIsForcedOnPendingAddOffsetRequest
#[test]
fn close_ends_a_call_that_waits_for_a_coordinator() {
    use ApiKey::*;
    for api in [FindCoordinator, InitProducerId, AddOffsetsToTxn] {
        run(&[all(api, Happens::Silent)], async |world| {
            let producer = world.producer(ProducerConfig::transactional("id"));
            if api == AddOffsetsToTxn {
                producer.init_transactions().await.unwrap();
                producer.begin().await.unwrap();
            }
            let other = producer.clone();
            let call = tokio::spawn(async move {
                match api {
                    AddOffsetsToTxn => {
                        let group = GroupMetadata::new("g");
                        other.send_offsets(offsets(1), &group).await
                    }
                    _ => other.init_transactions().await,
                }
            });
            while world.count(api) == 0 {
                sleep(ms(1)).await;
            }
            let start = Instant::now();
            producer.close(ms(1000)).await;
            // Without a transaction, there is nothing to wait for.
            let waits = api == AddOffsetsToTxn;
            assert_eq!(start.elapsed(), ms(if waits { 1000 } else { 0 }));
            assert!(is_state(call.await.unwrap()));
        });
    }
}

/// Java: KafkaProducerTest.testCloseWhenWaitingForMetadataUpdate
#[test]
fn close_ends_a_send_that_waits_for_a_topic() {
    run(&[], async |world| {
        let producer = world.producer(ProducerConfig {
            max_block: Duration::MAX,
            ..Default::default()
        });
        let other = producer.clone();
        let send = tokio::spawn(async move { other.send(Record::new("missing")).await.map(drop) });
        sleep(secs(1000)).await;
        assert!(!send.is_finished());
        producer.close(Duration::ZERO).await;
        assert!(is_state(send.await.unwrap()));
    });
}

/// Java: KafkaProducerTest.testTransactionalMethodThrowsWhenSenderClosed
#[test]
fn after_close_there_are_no_transactions() {
    run(&[], async |world| {
        let producer = world.producer(transactional());
        producer.close(Duration::MAX).await;
        assert!(is_state(producer.init_transactions().await));
        assert!(is_state(producer.begin().await));
        assert!(is_state(producer.commit().await));
        assert!(is_state(producer.abort().await));
    });
}

#[test]
fn empty_offsets_still_need_an_open_transactional_producer() {
    run(&[], async |world| {
        let group = GroupMetadata::new("group");
        let empty = || std::iter::empty::<((&str, i32), TransactionOffset)>();
        let plain = world.producer(ProducerConfig::default());
        assert!(is_state(plain.send_offsets(empty(), &group).await));

        let producer = world.producer(transactional());
        producer.send_offsets(empty(), &group).await.unwrap();
        assert_eq!(world.count(ApiKey::FindCoordinator), 0);
        producer.close(Duration::ZERO).await;
        assert!(is_state(producer.send_offsets(empty(), &group).await));
    });
}

// The beginning of transactions.

/// Java: KafkaProducerTest.testInitTransactionTimeout
#[test]
fn init_transactions_can_be_called_again_after_a_lost_request() {
    let lost = [nth(1, ApiKey::InitProducerId, Happens::Silent)];
    run(&lost, async |world| {
        let client = world.client_with(|config| config.request_timeout = ms(800));
        let producer = Producer::new(
            client,
            ProducerConfig {
                max_block: ms(500),
                ..transactional()
            },
        )
        .unwrap();
        assert!(is_expired(producer.init_transactions().await));
        producer.init_transactions().await.unwrap();
        producer.begin().await.unwrap();
    });
}

/// Java: KafkaProducerTest.testInitTransactionsResponseAfterTimeout
#[test]
fn an_answer_after_the_timeout_counts() {
    let slow = [nth(1, ApiKey::InitProducerId, Happens::Slow(700))];
    run(&slow, async |world| {
        let producer = world.producer(ProducerConfig {
            max_block: ms(500),
            ..transactional()
        });
        let start = Instant::now();
        assert!(is_expired(producer.init_transactions().await));
        assert_eq!(start.elapsed(), ms(500));
        sleep(ms(1000)).await;
        let start = Instant::now();
        producer.init_transactions().await.unwrap();
        assert_eq!(start.elapsed(), Duration::ZERO);
        assert_eq!(world.count(ApiKey::InitProducerId), 1);
    });
}

/// Java: KafkaProducerTest.testOnlyCanExecuteCloseAfterInitTransactionsTimeout
#[test]
fn nothing_works_before_init_transactions_is_done() {
    let silent = [all(ApiKey::FindCoordinator, Happens::Silent)];
    run(&silent, async |world| {
        let producer = world.producer(ProducerConfig {
            max_block: ms(5),
            ..transactional()
        });
        assert!(is_expired(producer.init_transactions().await));
        assert!(is_state(producer.begin().await));
        producer.close(Duration::ZERO).await;
    });
}

/// Java: KafkaProducerTest.testInitTransactionWhileThrottled
#[test]
fn a_busy_broker_only_makes_it_slower() {
    let busy = [between(
        0,
        1000,
        ApiKey::ApiVersions,
        Happens::Throttle(5000),
    )];
    run(&busy, async |world| {
        let producer = world.producer(ProducerConfig {
            max_block: secs(20),
            ..transactional()
        });
        let start = Instant::now();
        producer.init_transactions().await.unwrap();
        assert!(start.elapsed() >= secs(5), "{:?}", start.elapsed());
    });
}

/// Java: SenderTest.senderThreadShouldNotGetStuckWhenThrottledAndAddingPartitionsToTxn
#[test]
fn a_busy_coordinator_gets_the_partitions_later() {
    let busy = [nth(1, ApiKey::InitProducerId, Happens::Throttle(1000))];
    run(&busy, async |world| {
        let producer = world.producer(transactional());
        producer.init_transactions().await.unwrap();
        let start = Instant::now();
        producer.begin().await.unwrap();
        let sent = producer.send(to(0, "value")).await.unwrap();
        sent.await.unwrap();
        let took = start.elapsed();
        assert!((ms(990)..ms(1200)).contains(&took), "{took:?}");
    });
}

/// Java: SenderTest.testInitProducerIdWithMaxInFlightOne, SenderTest.testIdempotentInitProducerIdWithMaxInFlightOne
#[test]
fn the_first_request_for_metadata_can_take_long() {
    let slow = [nth(1, ApiKey::Metadata, Happens::Slow(3000))];
    run(&slow, async |world| {
        let producer = world.producer(transactional());
        producer.init_transactions().await.unwrap();
        producer.begin().await.unwrap();
    });
    run(&slow, async |world| {
        let producer = world.producer(ProducerConfig::default());
        let sent = producer.send(to(0, "value")).await.unwrap();
        assert_eq!(sent.await.unwrap().offset, Some(0));
        assert_eq!(world.count(ApiKey::InitProducerId), 1);
    });
}

/// Java: KafkaProducerTest.testClusterAuthorizationFailure
#[test]
fn after_an_error_of_permissions_it_can_be_tried_again() {
    let denied = Happens::Refuse(E::ClusterAuthorizationFailed.code());
    run(&[nth(1, ApiKey::InitProducerId, denied)], async |world| {
        let producer = world.producer(ProducerConfig {
            max_block: ms(500),
            ..transactional()
        });
        let result = producer.init_transactions().await;
        assert_eq!(code(result), Some(E::ClusterAuthorizationFailed));
        producer.init_transactions().await.unwrap();
        producer.close(Duration::MAX).await;
    });
}

// Transactions.

/// Java: KafkaProducerTest.testAbortTransaction
#[test]
fn an_empty_transaction_can_be_aborted() {
    run(&[], async |world| {
        let producer = world.producer(transactional());
        producer.init_transactions().await.unwrap();
        for _ in 0..2 {
            producer.begin().await.unwrap();
            producer.abort().await.unwrap();
        }
    });
}

/// Java: KafkaProducerTest.testPartitionAddedToTransaction
#[test]
fn the_coordinator_hears_of_a_partition() {
    run(&[], async |world| {
        let producer = world.producer(transactional());
        producer.init_transactions().await.unwrap();
        producer.begin().await.unwrap();
        let sent = producer.send(to(1, "value")).await.unwrap();
        assert!(!sent.is_done());
        sent.await.unwrap();
        let asked = world.asked(ApiKey::AddPartitionsToTxn);
        let [asked] = &asked[..] else {
            panic!("once: {asked:?}");
        };
        let RequestKind::AddPartitionsToTxn(r) = &asked.body else {
            unreachable!()
        };
        let topics = &r.v3_and_below_topics;
        assert_eq!(
            (&*topics[0].name.0, &topics[0].partitions[..]),
            ("t", &[1][..])
        );
        assert_eq!(world.values("t", 1), Vec::<String>::new());
        producer.commit().await.unwrap();
        sleep(ms(100)).await;
        assert_eq!(world.values("t", 1), ["value"]);
    });
}

/// Java: KafkaProducerTest.testTransactionV2Produce
/// Java: KafkaProducerTest.testTransactionV2ProduceWithConcurrentTransactionError
#[test]
fn with_kafka_4_a_batch_adds_its_partition_itself() {
    let again = Happens::Refuse(E::ConcurrentTransactions.code());
    for faults in [vec![], vec![nth(1, ApiKey::Produce, again)]] {
        run(&faults, async |world| {
            world.cluster.set_transaction_v2(true);
            let producer = world.producer(transactional());
            producer.init_transactions().await.unwrap();
            producer.begin().await.unwrap();
            let sent = producer.send(to(0, "value")).await.unwrap();
            sent.await.unwrap();
            producer.commit().await.unwrap();
            sleep(ms(100)).await;
            assert_eq!(world.values("t", 0), ["value"]);
            assert_eq!(world.count(ApiKey::AddPartitionsToTxn), 0);
            let asked = world.asked(ApiKey::Produce);
            assert_eq!(asked.len(), faults.len() + 1);
            assert!(asked.iter().all(|a| a.version >= 12));
        });
    }
}

/// Java: KafkaProducerTest.testSendTxnOffsetsWithGroupId
/// Java: KafkaProducerTest.testSendTxnOffsetsWithGroupIdTransactionV2
#[test]
fn offsets_count_with_the_transaction() {
    for v2 in [false, true] {
        let busy = [nth(1, ApiKey::InitProducerId, Happens::Throttle(5000))];
        run(&busy, async |world| {
            world.cluster.set_transaction_v2(v2);
            let producer = world.producer(transactional());
            producer.init_transactions().await.unwrap();
            let group = GroupMetadata::new("group");
            producer.begin().await.unwrap();
            producer.send_offsets(offsets(3), &group).await.unwrap();
            producer.abort().await.unwrap();
            sleep(ms(100)).await;
            assert_eq!(world.cluster.progress("group", "t", 0).0, None);

            producer.begin().await.unwrap();
            producer.send_offsets(offsets(5), &group).await.unwrap();
            // Without any, nobody has to be asked.
            let none: [((&str, i32), _); 0] = [];
            producer.send_offsets(none, &group).await.unwrap();
            assert_eq!(world.count(ApiKey::TxnOffsetCommit), 2);
            assert_eq!(world.cluster.progress("group", "t", 0).0, None);
            producer.commit().await.unwrap();
            sleep(ms(100)).await;
            let committed = world.cluster.progress("group", "t", 0).0;
            assert_eq!(committed, Some((5, String::new())));
            // With version 2, the offsets add the group themselves.
            let added = if v2 { 0 } else { 2 };
            assert_eq!(world.count(ApiKey::AddOffsetsToTxn), added);
        });
    }
}

fn member() -> GroupMetadata {
    GroupMetadata {
        group_id: "group".into(),
        generation_id: 5,
        member_id: "member".into(),
        group_instance_id: Some("instance".into()),
    }
}

/// Java: KafkaProducerTest.testSendTxnOffsetsWithGroupMetadata
#[test]
fn the_group_can_check_the_member() {
    // There is no such group, but that does not matter here.
    let works = [all(ApiKey::TxnOffsetCommit, Happens::Refuse(0))];
    run(&works, async |world| {
        let producer = world.producer(transactional());
        producer.init_transactions().await.unwrap();
        producer.begin().await.unwrap();
        producer.send_offsets(offsets(5), &member()).await.unwrap();
        producer.commit().await.unwrap();
        let asked = world.asked(ApiKey::TxnOffsetCommit);
        let RequestKind::TxnOffsetCommit(r) = &asked[0].body else {
            unreachable!()
        };
        assert_eq!((&*r.group_id.0, &*r.member_id), ("group", "member"));
        assert_eq!(r.generation_id_or_member_epoch, 5);
        assert_eq!(r.group_instance_id.as_deref(), Some("instance"));
    });
}

/// Java: TransactionManagerTest.testSendOffsetWithGroupMetadataFailAsAutoDowngradeTxnCommitNotEnabled
#[test]
fn an_old_broker_cannot_check_the_member() {
    run_in(1, true, Era::Kafka2_1, &[], async |world| {
        let producer = world.producer(transactional());
        producer.init_transactions().await.unwrap();
        producer.begin().await.unwrap();
        let result = producer.send_offsets(offsets(5), &member()).await;
        assert!(
            matches!(result, Err(Error::UnsupportedVersion(_))),
            "{result:?}"
        );
        // Nothing helps but another producer.
        let is_it = |r: Result<()>| match r {
            Err(Error::Earlier(e)) => matches!(*e, Error::UnsupportedVersion(_)),
            _ => false,
        };
        assert!(is_it(producer.commit().await));
        assert!(is_it(producer.abort().await));
        assert_eq!(world.count(ApiKey::TxnOffsetCommit), 0);
    });
}

/// Java: KafkaProducerTest.testInvalidGenerationIdAndMemberIdCombinedInSendOffsets
#[test]
fn a_generation_needs_a_member() {
    run(&[], async |world| {
        let producer = world.producer(transactional());
        producer.init_transactions().await.unwrap();
        producer.begin().await.unwrap();
        let group = GroupMetadata {
            generation_id: 2,
            ..GroupMetadata::new("group")
        };
        assert!(is_state(producer.send_offsets(offsets(5), &group).await));
        assert_eq!(world.count(ApiKey::TxnOffsetCommit), 0);
    });
}

// A transaction must not be committed without one of its records.

/// The record was not sent, and only an abort helps.
async fn cannot_commit(producer: &Producer) {
    assert!(producer.commit().await.is_err());
    producer.abort().await.unwrap();
    producer.begin().await.unwrap();
    producer.commit().await.unwrap();
}

/// Java: KafkaProducerTest.testCommitTransactionWithMetadataTimeoutForMissingTopic
/// Java: KafkaProducerTest.testCommitTransactionWithMetadataTimeoutForPartitionOutOfRange
#[test]
fn no_commit_after_a_record_for_an_unknown_partition() {
    for record in [Record::new("missing"), to(2, "value")] {
        run(&[], async |world| {
            let producer = world.producer(transactional());
            producer.init_transactions().await.unwrap();
            producer.begin().await.unwrap();
            assert!(is_expired(producer.send(record).await));
            cannot_commit(&producer).await;
        });
    }
}

/// Java: KafkaProducerTest.testCommitTransactionWithRecordTooLargeException
#[test]
fn no_commit_after_a_record_that_is_too_large() {
    run(&[], async |world| {
        let producer = world.producer(ProducerConfig {
            max_request_size: 1000,
            ..transactional()
        });
        producer.init_transactions().await.unwrap();
        producer.begin().await.unwrap();
        let result = producer.send(to(0, &"*".repeat(1000))).await;
        assert!(matches!(result.map(drop), Err(Error::TooLarge(_))));
        cannot_commit(&producer).await;
    });
}

fn no_topic() -> [Fault; 1] {
    let code = E::InvalidTopicException.code();
    [all(ApiKey::Metadata, Happens::Fail(code, None))]
}

/// Java: KafkaProducerTest.testCommitTransactionWithSendToInvalidTopic
#[test]
fn no_commit_after_a_record_for_a_topic_that_cannot_exist() {
    run(&no_topic(), async |world| {
        let producer = world.producer(transactional());
        producer.init_transactions().await.unwrap();
        producer.begin().await.unwrap();
        let result = producer.send(Record::new("topic abc")).await;
        assert_eq!(code(result), Some(E::InvalidTopicException));
        cannot_commit(&producer).await;
    });
}

// Metadata.

/// Java: KafkaProducerTest.testSendToInvalidTopic
#[test]
fn a_topic_that_cannot_exist_is_an_error_at_once() {
    run(&no_topic(), async |world| {
        let producer = world.producer(ProducerConfig::default());
        let start = Instant::now();
        let result = producer.send(Record::new("topic abc")).await;
        assert_eq!(code(result), Some(E::InvalidTopicException));
        assert!(start.elapsed() < secs(1));
    });
}

/// Java: ProducerRecordTest.testInvalidRecords
#[test]
fn records_that_cannot_be_right() {
    run(&[], async |world| {
        let producer = world.producer(ProducerConfig::default());
        for _ in 0..2 {
            assert!(is_state(producer.send(to(0, "").timestamp(-1)).await));
            assert!(is_state(producer.send(to(-1, "")).await));
            // The same when the topic is known.
            producer.send(to(0, "")).await.unwrap().await.unwrap();
        }
    });
}

/// Java: KafkaProducerTest.testMetadataFetch
#[test]
fn a_topic_is_asked_for_until_it_is_there_and_not_after_that() {
    for idempotence in [false, true] {
        run(&[], async |world| {
            let producer = world.producer(idempotent(idempotence));
            let cluster = world.cluster.clone();
            tokio::spawn(async move {
                sleep(secs(1)).await;
                cluster.create_topic("new", 1);
            });
            let start = Instant::now();
            let first = producer.send(Record::new("new")).await.unwrap();
            assert!((secs(1)..secs(3)).contains(&start.elapsed()));
            let asked = world.count(ApiKey::Metadata);
            assert!(asked > 2, "{asked}");
            first.await.unwrap();
            producer
                .send(Record::new("new"))
                .await
                .unwrap()
                .await
                .unwrap();
            assert_eq!(producer.partitions("new").await.unwrap(), 1);
            assert_eq!(world.count(ApiKey::Metadata), asked);
        });
    }
}

/// Java: KafkaProducerTest.testMetadataTimeoutWithMissingTopic
/// Java: KafkaProducerTest.testMetadataTimeoutWithPartitionOutOfRange
#[test]
fn an_unknown_partition_is_asked_for_until_the_time_is_over() {
    for idempotence in [false, true] {
        for record in [Record::new("missing").partition(2), to(2, "value")] {
            run(&[], async |world| {
                let producer = world.producer(idempotent(idempotence));
                let start = Instant::now();
                assert!(is_expired(producer.send(record).await));
                assert_eq!(start.elapsed(), secs(60));
                let asked = world.count(ApiKey::Metadata);
                assert!((4..1000).contains(&asked), "{asked}");
            });
        }
    }
}

/// Java: KafkaProducerTest.testMetadataWithPartitionOutOfRange
#[test]
fn a_partition_can_be_there_later() {
    for idempotence in [false, true] {
        run(&[], async |world| {
            let producer = world.producer(idempotent(idempotence));
            producer.send(to(0, "")).await.unwrap().await.unwrap();
            assert_eq!(producer.partitions("t").await.unwrap(), 2);
            let admin = Admin::new(world.client());
            tokio::spawn(async move {
                sleep(secs(1)).await;
                let more = [("t", NewPartitions::increase_to(3))];
                admin.create_partitions(more).await.unwrap();
            });
            let sent = producer.send(to(2, "value")).await.unwrap();
            assert_eq!(sent.await.unwrap().partition, 2);
            assert_eq!(producer.partitions("t").await.unwrap(), 3);
        });
    }
}

/// Java: KafkaProducerTest.testTopicNotExistingInMetadata, KafkaProducerTest.testTopicRefreshInMetadata
#[test]
fn the_error_says_what_the_brokers_say_about_the_topic() {
    for max_block in [secs(30), secs(600)] {
        run(&[], async |world| {
            let producer = world.producer(ProducerConfig {
                max_block,
                ..idempotent(false)
            });
            let start = Instant::now();
            let Err(Error::Expired(e)) = producer.partitions("topic").await else {
                panic!("it does not exist");
            };
            assert!(e.contains("UnknownTopicOrPartition"), "{e}");
            assert_eq!(start.elapsed(), max_block);
        });
    }
}

/// Java: SenderTest.testMetadataTopicExpiry, KafkaProducerTest.testTopicExpiryInMetadata
/// Java: KafkaProducerTest.testMetadataExpiry
#[test]
fn a_topic_that_nobody_uses_is_forgotten() {
    for idempotence in [false, true] {
        run(&[], async |world| {
            let client = world.client_with(|c| c.metadata_max_idle = secs(60));
            let config = ProducerConfig {
                max_block: secs(30),
                ..idempotent(idempotence)
            };
            let producer = Producer::new(client.clone(), config).unwrap();
            let is_known = || client.metadata().topics.contains_key("t");
            for i in 0..10 {
                let sent = producer.send(to(0, "value")).await.unwrap();
                assert_eq!(sent.await.unwrap().offset, Some(i));
                assert!(is_known());
                sleep(secs(30)).await;
            }
            // For a while it is still there, but at some time it is not.
            sleep(secs(600)).await;
            client.update_metadata(&[]).await.unwrap();
            assert!(!is_known());
            // There may be more partitions now, so it has to be asked for again.
            let asked = world.count(ApiKey::Metadata);
            let admin = Admin::new(client.clone());
            let more = [("t", NewPartitions::increase_to(3))];
            admin.create_partitions(more).await.unwrap();
            assert_eq!(producer.partitions("t").await.unwrap(), 3);
            assert_eq!(world.count(ApiKey::Metadata), asked + 1);
            assert!(is_known());

            sleep(secs(1200)).await;
            (0..3).for_each(|broker| world.host.cut(broker));
            assert!(is_expired(producer.partitions("t").await));
            assert!(is_expired(producer.send(to(0, "value")).await));
        });
    }
}

// Memory and flush.

/// Java: KafkaProducerTest.testFlushCompleteSendOfInflightBatches
#[test]
fn after_flush_all_records_have_a_result() {
    run(&[], async |world| {
        let producer = world.producer(idempotent(false));
        let mut all = Vec::new();
        for i in 0..50 {
            let value = format!("value{i}");
            all.push(producer.send(Record::new("t").value(&value)).await.unwrap());
        }
        assert!(all.iter().all(|sent| !sent.is_done()));
        producer.flush().await;
        assert!(all.iter().all(Sent::is_done));
    });
}

/// Java: RecordAccumulatorTest.testAwaitFlushComplete
#[test]
fn a_flush_that_was_given_up_does_not_count_any_more() {
    let silent = [nth(1, ApiKey::Produce, Happens::Slow(10_000))];
    run(&silent, async |world| {
        let producer = world.producer(ProducerConfig {
            linger: secs(3600),
            ..Default::default()
        });
        let first = producer.send(to(0, "1")).await.unwrap();
        assert!(timeout(secs(1), producer.flush()).await.is_err());
        assert_eq!(world.count(ApiKey::Produce), 1);
        first.await.unwrap();
        // Records wait for others again.
        let _second = producer.send(to(0, "2")).await.unwrap();
        sleep(secs(60)).await;
        assert_eq!(world.count(ApiKey::Produce), 1);
        producer.flush().await;
        assert_eq!(world.values("t", 0), ["1", "2"]);
    });
}

/// Java: BufferPoolTest.testBlockTimeout, BufferPoolTest.testBufferExhaustedExceptionIsThrown
#[test]
fn a_record_waits_for_memory_only_so_long() {
    run(&[all(ApiKey::Produce, Happens::Silent)], async |world| {
        let producer = world.producer(ProducerConfig {
            buffer_memory: 20_000,
            max_block: ms(2000),
            ..Default::default()
        });
        let _first = producer.send(to(0, &"*".repeat(15_000))).await.unwrap();
        let start = Instant::now();
        let result = producer.send(to(1, "value")).await;
        assert!(matches!(&result, Err(Error::Expired(e)) if e.contains("buffer.memory")));
        assert_eq!(start.elapsed(), ms(2000));
    });
}
