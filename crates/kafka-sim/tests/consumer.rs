//! A [`Consumer`] in a simulated cluster: `KafkaConsumerTest` and `AsyncKafkaConsumerTest` of the Java client, as far as they
//! are about what an application and a broker see. They come from Apache Kafka 4.1.1 and stay under its license, see
//! `crates/kafka-client/tests/java/LICENSE-kafka`.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use kafka_client::assignor::Strategy;
use kafka_client::compression::KafkaCompression;
use kafka_client::consumer::{
    CloseOptions, ConsumerError, Event, GroupProtocol, IsolationLevel, LeaveGroup, OffsetReset,
    Records,
};
use kafka_client::producer::BatchProducer;
use kafka_client::records::BatchBuilder;
use kafka_client::{
    Client, ClientConfig, Consumer, ConsumerConfig, Error, OffsetAndMetadata, TopicPartition,
};
use kafka_sim::host::Health;
use kafka_sim::kafka::Era;
use kafka_sim::network::Wire;
use kafka_sim::{Cluster, Host, Sim};
use tokio::sync::{Mutex, watch};
use tokio::time::{Instant, timeout};

struct World {
    sim: Arc<Sim>,
    cluster: Arc<Cluster>,
}

impl World {
    fn client(&self, name: &str) -> Client {
        self.client_on(name, Arc::new(Host::new(name.into())))
    }

    fn client_on(&self, name: &str, host: Arc<Host>) -> Client {
        let wire = Wire {
            sim: self.sim.clone(),
            host,
            cluster: self.cluster.clone(),
        };
        Client::new(ClientConfig {
            network: Arc::new(wire),
            client_id: name.into(),
            metadata_max_age: Duration::from_secs(5),
            default_api_timeout: Duration::from_secs(7),
            ..ClientConfig::new(&Cluster::address())
        })
        .unwrap()
    }

    async fn consumer(&self, config: ConsumerConfig) -> Consumer {
        Consumer::new(self.client("client"), config).unwrap()
    }

    fn roll(&self, below: u64) -> u64 {
        self.sim.dice().u64(..below)
    }

    async fn write_batch(&self, partition: i32, values: std::ops::Range<u32>) {
        let mut writer = BatchProducer::idempotent(self.client("writer"), KafkaCompression::Lz4)
            .await
            .unwrap();
        let mut batch = BatchBuilder::default();
        for i in values {
            batch.push(self.sim.now_ms(), None, Some(i.to_string().as_bytes()));
        }
        writer
            .send([(&"t".into(), partition, &mut batch)])
            .await
            .unwrap();
        writer.flush().await.unwrap();
    }

    fn write(&self, topic: &str, partition: i32, values: std::ops::Range<u32>) {
        for n in values {
            let value = n.to_string();
            self.cluster.append(
                topic,
                partition,
                self.sim.now_ms(),
                None,
                Some(value.as_bytes()),
            );
        }
    }
}

/// Runs in simulated time, in a cluster without faults that has `t` and `u` with two partitions each.
fn run(test: impl AsyncFn(World)) {
    (0..10).for_each(|seed| run_with(seed, &test));
}

fn run_with(seed: u64, test: impl AsyncFn(World)) {
    run_in(seed, Era::default(), test);
}

fn run_in(seed: u64, era: Era, test: impl AsyncFn(World)) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .rng_seed(tokio::runtime::RngSeed::from_bytes(&seed.to_be_bytes()))
        .build()
        .unwrap();
    let once = async {
        let sim = Sim::new(seed);
        sim.calm();
        let cluster = Cluster::start_in(sim.clone(), era);
        cluster.create_topic("t", 2);
        cluster.create_topic("u", 2);
        World { sim, cluster }
    };
    runtime.block_on(async {
        let world = once.await;
        let sim = world.sim.clone();
        timeout(Duration::from_secs(3600), test(world))
            .await
            .unwrap_or_else(|_| panic!("seed {seed}: somebody waits for ever"));
        assert!(sim.failures().is_empty(), "{:?}", sim.failures());
    });
    runtime.shutdown_background();
}

fn group(id: &str) -> ConsumerConfig {
    ConsumerConfig {
        auto_offset_reset: OffsetReset::Earliest,
        enable_auto_commit: Some(false),
        ..ConsumerConfig::group(id)
    }
}

fn alone() -> ConsumerConfig {
    ConsumerConfig {
        group_id: None,
        ..group("")
    }
}

fn tp(topic: &str, partition: i32) -> TopicPartition {
    (topic.into(), partition)
}

fn both(topic: &str) -> Vec<TopicPartition> {
    vec![tp(topic, 0), tp(topic, 1)]
}

/// Topic, partition, offset and value.
type Seen = (String, i32, i64, u32);

fn seen(records: &Records) -> Vec<Seen> {
    let all = records.iter().map(|r| {
        let r = r.unwrap();
        let value = std::str::from_utf8(r.value.unwrap()).unwrap();
        (
            r.topic.to_string(),
            r.partition,
            r.offset,
            value.parse().unwrap(),
        )
    });
    all.collect()
}

/// Reads until there are so many, sorted.
async fn read(consumer: &mut Consumer, count: usize) -> Vec<Seen> {
    let mut all = Vec::new();
    while all.len() < count {
        all.extend(seen(&consumer.poll().await.unwrap()));
    }
    all.sort();
    all
}

/// Nothing comes for a while.
async fn nothing(consumer: &mut Consumer) {
    let records = timeout(Duration::from_secs(10), consumer.poll()).await;
    assert!(records.is_err(), "{records:?}");
}

fn state_error<T: std::fmt::Debug>(result: Result<T, Error>) {
    let is_state = matches!(result, Err(Error::Consumer(ConsumerError::State(_))));
    assert!(is_state, "{result:?}");
}

/// Java: KafkaConsumerTest.testPollReturnsRecords, KafkaConsumerTest.testNoCommittedOffsets
/// Java: KafkaConsumerTest.testResetToCommittedOffset, KafkaConsumerTest.testPollSendsRequestToJoin
/// Java: KafkaConsumerTest.testSubscription
#[test]
fn a_group_goes_on_where_it_has_stopped() {
    run(async |world| {
        world.write("t", 0, 0..3);
        world.write("t", 1, 10..12);
        let mut first = world.consumer(group("g")).await;
        first.subscribe(["t"]).unwrap();
        assert_eq!(first.subscription(), BTreeSet::from(["t".to_string()]));
        assert!(first.assignment().is_empty());
        let expected: Vec<Seen> = [(0, 0, 0), (0, 1, 1), (0, 2, 2), (1, 0, 10), (1, 1, 11)]
            .map(|(p, o, v)| ("t".into(), p, o, v))
            .into();
        assert_eq!(read(&mut first, 5).await, expected);
        assert_eq!(first.assignment(), both("t").into_iter().collect());
        assert_eq!(
            first.committed(&both("t")).await.unwrap()[&tp("t", 0)],
            None
        );
        first.commit().await.unwrap();
        let committed = first.committed(&both("t")).await.unwrap();
        assert_eq!(committed[&tp("t", 0)].as_ref().unwrap().offset, 3);
        first.close().await;

        world.write("t", 0, 3..4);
        let mut second = world.consumer(group("g")).await;
        second.subscribe(["t"]).unwrap();
        assert_eq!(read(&mut second, 1).await, [("t".into(), 0, 3, 3)]);
        assert_eq!(second.position("t", 1).await.unwrap(), 2);
        nothing(&mut second).await;
    });
}

/// Java: FetchRequestManagerTest.testUnauthorizedTopic, FetcherTest.testUnauthorizedTopic
#[test]
fn a_denied_fetch_names_the_topic_and_keeps_the_position() {
    use kafka_protocol::error::ResponseError;
    use kafka_protocol::messages::ApiKey;
    use kafka_sim::faults::{Fault, Faults, Faulty, Happens, Rule, What, Which};

    run(async |world| {
        world.write("u", 1, 0..1);
        let denied = ResponseError::TopicAuthorizationFailed;
        let fault = Fault {
            at: 0,
            what: What::Request(Rule {
                client: None,
                api: Some(ApiKey::Fetch as i16),
                which: Which::Nth(1),
                happens: Happens::Fail(denied.code(), None),
            }),
        };
        let wire = Wire {
            sim: world.sim.clone(),
            host: Arc::new(Host::new("reader".into())),
            cluster: world.cluster.clone(),
        };
        let network = Faulty {
            inner: Arc::new(wire),
            faults: Arc::new(Faults::new(0, &[fault], |_| {}, |_, _| {})),
            client: 0,
            buffer: 4096,
            clock: 0,
        };
        let client = Client::new(ClientConfig {
            network: Arc::new(network),
            ..ClientConfig::new(&Cluster::address())
        })
        .unwrap();
        let mut consumer = Consumer::new(client, alone()).unwrap();
        consumer.assign([("u", 1)]).unwrap();
        consumer.seek("u", 1, 0).unwrap();
        let error = consumer.poll().await.unwrap_err();
        let expected = ConsumerError::TopicAuthorization(vec!["u".into()]);
        assert!(
            matches!(&error, Error::Consumer(e) if *e == expected),
            "{error:?}"
        );
        assert_eq!(error.code(), Some(denied));
        assert_eq!(consumer.position("u", 1).await.unwrap(), 0);
        assert_eq!(read(&mut consumer, 1).await, [("u".into(), 1, 0, 0)]);
    });
}

/// Java: KafkaConsumerTest.testMissingOffsetNoResetPolicy
#[test]
fn without_a_policy_a_missing_offset_is_an_error() {
    run(async |world| {
        world.write("t", 0, 0..3);
        let config = ConsumerConfig {
            auto_offset_reset: OffsetReset::None,
            ..group("g")
        };
        let mut consumer = world.consumer(config).await;
        consumer.assign([("t", 0)]).unwrap();
        for _ in 0..2 {
            let error = consumer.poll().await.unwrap_err();
            let missing = ConsumerError::NoOffset(vec![tp("t", 0)]);
            assert!(matches!(error, Error::Consumer(e) if e == missing));
        }
        let missing = consumer.position("t", 0).await;
        assert!(matches!(
            missing,
            Err(Error::Consumer(ConsumerError::NoOffset(_)))
        ));
        consumer.seek("t", 0, 1).unwrap();
        assert_eq!(read(&mut consumer, 2).await.len(), 2);
        // The same for one that is not there.
        consumer.seek("t", 0, 50).unwrap();
        for _ in 0..2 {
            let error = consumer.poll().await.unwrap_err();
            let is_out = |e: &Error| {
                matches!(
                    e,
                    Error::Consumer(ConsumerError::OffsetOutOfRange { offset: 50, .. })
                )
            };
            assert!(is_out(&error), "{error:?}");
        }
        consumer.seek_to_beginning(&[]).unwrap();
        assert_eq!(read(&mut consumer, 3).await.len(), 3);
    });
}

/// Java: KafkaConsumerTest.testResetUsingAutoResetPolicy, KafkaConsumerTest.testOffsetIsValidAfterSeek
/// Java: KafkaConsumerTest.testSeekNegative, AsyncKafkaConsumerTest.testSeekToBeginning, AsyncKafkaConsumerTest.testSeekToEnd
/// Java: KafkaConsumerTest.verifyNoCoordinatorLookupForManualAssignmentWithSeek
#[test]
fn positions() {
    run(async |world| {
        world.write("t", 0, 0..5);
        // Latest is the default, and there is no group.
        let mut consumer = world.consumer(ConsumerConfig::default()).await;
        consumer.assign([("t", 0)]).unwrap();
        assert_eq!(consumer.position("t", 0).await.unwrap(), 5);
        consumer.seek("t", 0, 2).unwrap();
        assert_eq!(consumer.position("t", 0).await.unwrap(), 2);
        assert_eq!(read(&mut consumer, 3).await[0], ("t".into(), 0, 2, 2));
        assert_eq!(consumer.position("t", 0).await.unwrap(), 5);
        consumer.seek_to_beginning(&[tp("t", 0)]).unwrap();
        assert_eq!(consumer.position("t", 0).await.unwrap(), 0);
        assert_eq!(read(&mut consumer, 5).await.len(), 5);
        consumer.seek("t", 0, 1).unwrap();
        consumer.seek_to_end(&[]).unwrap();
        nothing(&mut consumer).await;
        // Out of range, and there is a policy.
        consumer.seek("t", 0, 100).unwrap();
        nothing(&mut consumer).await;
        assert_eq!(consumer.position("t", 0).await.unwrap(), 5);
        state_error(consumer.seek("t", 0, -1));
        state_error(consumer.seek("t", 1, 0));
        state_error(consumer.position("t", 1).await);
        state_error(consumer.seek_to_end(&[tp("t", 1)]));
    });
}

/// Java: KafkaConsumerTest.testResetUsingDurationBasedAutoResetPolicy
#[test]
fn a_position_from_some_time_ago() {
    run(async |world| {
        world.write("t", 0, 0..3);
        tokio::time::sleep(Duration::from_secs(600)).await;
        world.write("t", 0, 3..5);
        tokio::time::sleep(Duration::from_secs(60)).await;
        let config = ConsumerConfig {
            auto_offset_reset: OffsetReset::ByDuration(Duration::from_secs(300)),
            ..alone()
        };
        let mut consumer = world.consumer(config).await;
        consumer.assign([("t", 0)]).unwrap();
        assert_eq!(consumer.position("t", 0).await.unwrap(), 3);
        assert_eq!(read(&mut consumer, 2).await.len(), 2);
    });
}

/// Java: KafkaConsumerTest.testPause, KafkaConsumerTest.testOffsetOfPausedPartitions
#[test]
fn paused_partitions_stay_where_they_are() {
    run(async |world| {
        world.write("t", 0, 0..3);
        world.write("t", 1, 10..13);
        let mut consumer = world.consumer(alone()).await;
        consumer.assign([("t", 0), ("t", 1)]).unwrap();
        consumer.pause(&[tp("t", 0)]).unwrap();
        assert_eq!(consumer.paused(), BTreeSet::from([tp("t", 0)]));
        assert!(read(&mut consumer, 3).await.iter().all(|r| r.1 == 1));
        nothing(&mut consumer).await;
        assert_eq!(consumer.position("t", 0).await.unwrap(), 0);
        consumer.resume(&[tp("t", 0)]).unwrap();
        assert!(consumer.paused().is_empty());
        assert!(read(&mut consumer, 3).await.iter().all(|r| r.1 == 0));
        // What was fetched before the pause comes after it.
        world.write("t", 0, 3..6);
        tokio::time::sleep(Duration::from_secs(5)).await;
        consumer.pause(&[tp("t", 0)]).unwrap();
        nothing(&mut consumer).await;
        consumer.resume(&[tp("t", 0)]).unwrap();
        assert_eq!(read(&mut consumer, 3).await[0].2, 3);
        state_error(consumer.pause(&[tp("u", 0)]));
        consumer.unsubscribe();
        assert!(consumer.paused().is_empty());
    });
}

/// Java: KafkaConsumerTest.testPollWithNoSubscription, KafkaConsumerTest.testPollWithEmptySubscription
/// Java: KafkaConsumerTest.testPollWithEmptyUserAssignment, KafkaConsumerTest.testSubscriptionOnEmptyTopic
/// Java: KafkaConsumerTest.testAssignOnEmptyTopicPartition, KafkaConsumerTest.testAssignOnEmptyTopicInPartition
/// Java: KafkaConsumerTest.testSubscriptionOnEmptyPattern, KafkaConsumerTest.testSubscriptionWithEmptyPartitionAssignment
/// Java: AsyncKafkaConsumerTest.testSubscribeToEmptyListActsAsUnsubscribe, AsyncKafkaConsumerTest.testSubscriptionOnEmptyTopic
/// Java: AsyncKafkaConsumerTest.testAssignOnEmptyTopicPartition, AsyncKafkaConsumerTest.testAssignOnEmptyTopicInPartition
#[test]
fn calls_that_do_not_fit() {
    run(async |world| {
        let mut consumer = world.consumer(group("g")).await;
        state_error(consumer.poll().await);
        consumer.subscribe(["t"]).unwrap();
        state_error(consumer.assign([("t", 0)]));
        state_error(consumer.subscribe_pattern("t.*"));
        consumer.subscribe([""; 0]).unwrap();
        state_error(consumer.poll().await);
        consumer.assign([("t", 0)]).unwrap();
        state_error(consumer.subscribe(["t"]));
        consumer.assign([("", 0); 0]).unwrap();
        assert!(consumer.assignment().is_empty());
        state_error(consumer.poll().await);
        state_error(consumer.subscribe([" "]));
        state_error(consumer.assign([("", 0)]));
        state_error(consumer.subscribe_pattern(""));
        state_error(consumer.subscribe_pattern("("));
        let times = BTreeMap::from([(tp("t", 0), -1)]);
        state_error(consumer.offsets_for_times(&times).await);
    });
}

/// Java: KafkaConsumerTest.testOperationsBySubscribingConsumerWithDefaultGroupId
/// Java: KafkaConsumerTest.testOperationsByAssigningConsumerWithDefaultGroupId
/// Java: KafkaConsumerTest.testEnforceRebalanceWithManualAssignment, AsyncKafkaConsumerTest.testGroupIdNull
#[test]
fn without_a_group() {
    run(async |world| {
        world.write("t", 0, 0..3);
        let mut consumer = world.consumer(alone()).await;
        let config = |r: Result<(), Error>| assert!(matches!(r, Err(Error::Config(_))), "{r:?}");
        config(consumer.subscribe(["t"]));
        config(consumer.subscribe_pattern("t"));
        config(consumer.commit().await);
        config(consumer.committed(&[tp("t", 0)]).await.map(drop));
        config(consumer.group_metadata().map(drop));
        config(consumer.enforce_rebalance(None));
        consumer.assign([("t", 0)]).unwrap();
        assert_eq!(read(&mut consumer, 3).await.len(), 3);
        config(consumer.commit_async().map(drop));
        assert_eq!(consumer.unsubscribe(), None);
    });
}

/// Java: OffsetFetcherTest.testBeginningOffsets, OffsetFetcherTest.testEndOffsets
/// Java: AsyncKafkaConsumerTest.testBeginningOffsets, AsyncKafkaConsumerTest.testOffsetsForTimes, KafkaConsumerTest.testCurrentLag
/// Java: KafkaConsumerTest.testListOffsetShouldUpdateSubscriptions, OffsetFetcherTest.testBeginningOffsetsEmpty
/// Java: OffsetFetcherTest.testEndOffsetsEmpty
#[test]
fn where_partitions_begin_and_end() {
    run(async |world| {
        world.write("t", 0, 0..3);
        tokio::time::sleep(Duration::from_secs(100)).await;
        let now = world.sim.now_ms();
        world.write("t", 0, 3..5);
        let mut consumer = world.consumer(alone()).await;
        let begin = consumer.beginning_offsets(&both("t")).await.unwrap();
        assert_eq!(begin, BTreeMap::from([(tp("t", 0), 0), (tp("t", 1), 0)]));
        let end = consumer.end_offsets(&both("t")).await.unwrap();
        assert_eq!(end, BTreeMap::from([(tp("t", 0), 5), (tp("t", 1), 0)]));
        assert!(consumer.end_offsets(&[]).await.unwrap().is_empty());
        let times = BTreeMap::from([(tp("t", 0), now), (tp("t", 1), now)]);
        let found = consumer.offsets_for_times(&times).await.unwrap();
        assert_eq!(found[&tp("t", 0)].as_ref().unwrap().offset, 3);
        assert_eq!(found[&tp("t", 1)], None);

        consumer.assign([("t", 0)]).unwrap();
        consumer.seek("t", 0, 1).unwrap();
        assert_eq!(consumer.current_lag("t", 0).unwrap(), None);
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(consumer.current_lag("t", 0).unwrap(), Some(4));
        assert_eq!(read(&mut consumer, 4).await.len(), 4);
        assert_eq!(consumer.current_lag("t", 0).unwrap(), Some(0));
        state_error(consumer.current_lag("t", 1));
    });
}

/// Java: KafkaConsumerTest.testPartitionsForNonExistingTopic
#[test]
fn topics_of_the_cluster() {
    run(async |world| {
        let mut consumer = world.consumer(alone()).await;
        let topic = consumer.partitions_for("t").await.unwrap().unwrap();
        assert_eq!(topic.partitions.len(), 2);
        assert_eq!(consumer.partitions_for("nothing").await.unwrap(), None);
        let all = consumer.list_topics().await.unwrap();
        assert_eq!(all.keys().map(|t| &**t).collect::<Vec<_>>(), ["t", "u"]);
    });
}

/// Whoever stops waiting loses nothing.
#[test]
fn poll_can_be_given_up_at_any_time() {
    run(async |world| {
        world.write("t", 0, 0..200);
        world.write("t", 1, 0..200);
        let mut consumer = world.consumer(group("g")).await;
        consumer.subscribe(["t"]).unwrap();
        let mut all = Vec::new();
        let mut given_up = 0;
        while all.len() < 400 {
            match timeout(Duration::from_micros(700), consumer.poll()).await {
                Ok(records) => all.extend(seen(&records.unwrap())),
                Err(_) => given_up += 1,
            }
        }
        assert!(given_up > 10);
        all.sort();
        all.dedup();
        assert_eq!(all.len(), 400);
    });
}

/// Java: FetcherTest.testFetchMaxPollRecords, FetchRequestManagerTest.testFetchMaxPollRecords
/// Java: FetcherTest.testPartialFetchWithPausedPartitions, FetchRequestManagerTest.testPartialFetchWithPausedPartitions
#[test]
fn poll_limit_inside_a_compressed_batch() {
    run(async |world| {
        world.write_batch(0, 0..4).await;
        let mut consumer = world
            .consumer(ConsumerConfig {
                max_poll_records: 2,
                ..group("g")
            })
            .await;
        consumer.assign([("t", 0)]).unwrap();
        consumer.seek("t", 0, 1).unwrap();
        let check = async |c: &mut Consumer, partition: i32, offsets: std::ops::Range<i64>| {
            let records = c.poll().await.unwrap();
            assert_eq!(records.len(), (offsets.end - offsets.start) as usize);
            let expected: Vec<Seen> = offsets
                .clone()
                .map(|n| ("t".into(), partition, n, n as u32))
                .collect();
            assert_eq!(seen(&records), expected);
            assert_eq!(records.partitions()[0].next.offset, offsets.end);
            assert_eq!(c.position("t", partition).await.unwrap(), offsets.end);
        };
        check(&mut consumer, 0, 1..3).await;
        consumer.commit().await.unwrap();
        let committed = consumer.committed(&[tp("t", 0)]).await.unwrap();
        assert_eq!(committed[&tp("t", 0)].as_ref().unwrap().offset, 3);
        consumer.pause(&[tp("t", 0)]).unwrap();
        nothing(&mut consumer).await;
        assert_eq!(consumer.position("t", 0).await.unwrap(), 3);
        consumer.resume(&[tp("t", 0)]).unwrap();
        check(&mut consumer, 0, 3..4).await;
        world.write_batch(0, 4..6).await;
        check(&mut consumer, 0, 4..6).await;

        // Drop the tail of the first batch when switching partitions.
        consumer.seek("t", 0, 1).unwrap();
        check(&mut consumer, 0, 1..3).await;
        world.write_batch(1, 0..6).await;
        consumer.assign([("t", 1)]).unwrap();
        consumer.seek("t", 1, 4).unwrap();
        check(&mut consumer, 1, 4..6).await;
    });
}

/// Java: FetcherTest.testFetchMaxPollRecordsUnaligned
#[test]
fn poll_limit_is_shared_by_the_partitions() {
    run(async |world| {
        world.write_batch(0, 0..4).await;
        world.write_batch(1, 0..9).await;
        let mut consumer = world
            .consumer(ConsumerConfig {
                max_poll_records: 2,
                ..alone()
            })
            .await;
        consumer.assign([("t", 0), ("t", 1)]).unwrap();
        consumer.seek("t", 0, 1).unwrap();
        consumer.seek("t", 1, 6).unwrap();
        // Force both partial batches into the reader without relying on which broker answers first.
        let mut next = [1, 6];
        for turn in 0..3 {
            let records = consumer.poll().await.unwrap();
            let got = seen(&records);
            assert_eq!((records.len(), got.len()), (2, 2));
            for (_, partition, offset, value) in &got {
                let expected = &mut next[*partition as usize];
                assert_eq!((*offset, i64::from(*value)), (*expected, *expected));
                *expected += 1;
            }
            match turn {
                0 => consumer.pause(&[tp("t", got[0].1)]).unwrap(),
                1 => consumer.resume(&both("t")).unwrap(),
                _ => assert_ne!(got[0].1, got[1].1),
            }
        }
        assert_eq!(next, [4, 9]);
    });
}

/// `max.poll.records`, with batches of one record.
#[test]
fn not_too_much_at_once() {
    run(async |world| {
        world.write("t", 0, 0..25);
        let config = ConsumerConfig {
            max_poll_records: 10,
            ..alone()
        };
        let mut consumer = world.consumer(config).await;
        consumer.assign([("t", 0)]).unwrap();
        let mut position = 0;
        while position < 25 {
            let records = consumer.poll().await.unwrap();
            assert!((1..=10).contains(&records.len()));
            position += records.len() as i64;
            assert_eq!(records.partitions()[0].next.offset, position);
            assert_eq!(consumer.position("t", 0).await.unwrap(), position);
        }
        // All of them are there now, but the broker does not always give as much as it could.
        consumer.seek("t", 0, 0).unwrap();
        let first = seen(&consumer.poll().await.unwrap());
        assert_eq!(first[0].2, 0);
        assert!((1..=10).contains(&first.len()));
        // What was not taken does not come after a seek.
        consumer.seek("t", 0, 3).unwrap();
        assert_eq!(seen(&consumer.poll().await.unwrap())[0].2, 3);
    });
}

/// All events until everybody has something to read or nothing happens any more.
async fn events(consumer: &mut Consumer, time: Duration) -> Vec<Event> {
    let mut all = Vec::new();
    let end = Instant::now() + time;
    while let Ok(event) = tokio::time::timeout_at(end, consumer.event()).await {
        all.push(event.unwrap());
    }
    all
}

/// Java: KafkaConsumerTest.testUnsubscribeShouldTriggerPartitionsRevokedWithValidGeneration
/// Java: KafkaConsumerTest.testGracefulClose, AsyncKafkaConsumerTest.testCloseLeavesGroup
#[test]
fn two_members_share_the_partitions() {
    for strategy in Strategy::ALL {
        run(async |world| {
            let config = |name: &str| ConsumerConfig {
                partition_assignment_strategy: vec![strategy],
                client_rack: Some(name.into()),
                ..group("g")
            };
            let some = Duration::from_secs(10);
            let mut first = world.consumer(config("a")).await;
            first.subscribe(["t"]).unwrap();
            assert_eq!(events(&mut first, some).await, [Event::Assigned(both("t"))]);
            assert_eq!(first.group_metadata().unwrap().generation, 1);

            let mut second = world.consumer(config("b")).await;
            second.subscribe(["t"]).unwrap();
            let (a, b) = tokio::join!(events(&mut first, some), events(&mut second, some));
            let (kept, moved) = (first.assignment(), second.assignment());
            assert_eq!((kept.len(), moved.len()), (1, 1));
            assert!(kept.is_disjoint(&moved));
            let list = |all: &BTreeSet<TopicPartition>| all.iter().cloned().collect::<Vec<_>>();
            if strategy == Strategy::CooperativeSticky {
                // The one that stays is not interrupted.
                let revoked = Event::Revoked(list(&moved));
                assert_eq!(
                    a,
                    [revoked, Event::Assigned(vec![]), Event::Assigned(vec![])]
                );
                assert_eq!(b, [Event::Assigned(vec![]), Event::Assigned(list(&moved))]);
            } else {
                assert_eq!(a, [Event::Revoked(both("t")), Event::Assigned(list(&kept))]);
                assert_eq!(b, [Event::Assigned(list(&moved))]);
            }

            // One leaves, and the other one does not wait for its session timeout.
            let start = Instant::now();
            assert_eq!(first.unsubscribe(), Some(Event::Revoked(list(&kept))));
            while second.assignment().len() < 2 {
                second.event().await.unwrap();
            }
            assert!(start.elapsed() < Duration::from_secs(10));
            second.close().await;
        });
    }
}

/// Java: KafkaConsumerTest.testSubscriptionChangesWithAutoCommitEnabled
/// Java: KafkaConsumerTest.testSubscriptionChangesWithAutoCommitDisabled, KafkaConsumerTest.testAutoCommitSentBeforePositionUpdate
#[test]
fn another_subscription() {
    for auto_commit in [true, false] {
        run(async |world| {
            world.write("t", 0, 0..3);
            world.write("u", 0, 5..6);
            let config = ConsumerConfig {
                enable_auto_commit: Some(auto_commit),
                ..group("g")
            };
            let mut consumer = world.consumer(config).await;
            consumer.subscribe(["t"]).unwrap();
            assert_eq!(read(&mut consumer, 3).await.len(), 3);
            consumer.subscribe(["u"]).unwrap();
            // Nothing has changed yet.
            assert_eq!(consumer.assignment(), both("t").into_iter().collect());
            assert_eq!(read(&mut consumer, 1).await, [("u".into(), 0, 0, 5)]);
            assert_eq!(consumer.assignment(), both("u").into_iter().collect());
            let committed = consumer.committed(&[tp("t", 0)]).await.unwrap();
            let offset = committed[&tp("t", 0)].as_ref().map(|o| o.offset);
            assert_eq!(offset, auto_commit.then_some(3));
        });
    }
}

/// Java: KafkaConsumerTest.testManualAssignmentChangeWithAutoCommitEnabled
/// Java: KafkaConsumerTest.testManualAssignmentChangeWithAutoCommitDisabled, KafkaConsumerTest.testCommitsFetchedDuringAssign
#[test]
fn another_assignment_by_hand() {
    for auto_commit in [true, false] {
        run(async |world| {
            world.write("t", 0, 0..3);
            world.write("t", 1, 5..6);
            let config = ConsumerConfig {
                enable_auto_commit: Some(auto_commit),
                ..group("g")
            };
            let mut consumer = world.consumer(config).await;
            consumer.assign([("t", 0)]).unwrap();
            assert_eq!(read(&mut consumer, 3).await.len(), 3);
            tokio::time::sleep(Duration::from_secs(5)).await;
            consumer.assign([("t", 1)]).unwrap();
            assert_eq!(read(&mut consumer, 1).await.len(), 1);
            let committed = consumer.committed(&[tp("t", 0)]).await.unwrap();
            let offset = committed[&tp("t", 0)].as_ref().map(|o| o.offset);
            assert_eq!(offset, auto_commit.then_some(3));
            // A partition that stays keeps its position.
            consumer.assign([("t", 0), ("t", 1)]).unwrap();
            assert_eq!(consumer.position("t", 1).await.unwrap(), 1);
            let expected = if auto_commit { 3 } else { 0 };
            assert_eq!(consumer.position("t", 0).await.unwrap(), expected);
        });
    }
}

/// Java: KafkaConsumerTest.testRegexSubscription, KafkaConsumerTest.testChangingRegexSubscription
#[test]
fn topics_that_match() {
    run(async |world| {
        world.write("t", 0, 0..1);
        let mut consumer = world.consumer(group("g")).await;
        consumer.subscribe_pattern("t.*").unwrap();
        read(&mut consumer, 1).await;
        assert_eq!(consumer.subscription(), BTreeSet::from(["t".to_string()]));
        consumer.commit().await.unwrap();
        // One that comes later.
        world.cluster.create_topic("tea", 1);
        world.write("tea", 0, 7..8);
        assert_eq!(read(&mut consumer, 1).await, [("tea".into(), 0, 0, 7)]);
        consumer.commit().await.unwrap();
        // The whole name has to match.
        consumer.subscribe_pattern("u|e").unwrap();
        world.write("u", 1, 9..10);
        assert_eq!(read(&mut consumer, 1).await, [("u".into(), 1, 0, 9)]);
        assert_eq!(consumer.assignment(), both("u").into_iter().collect());
    });
}

/// A topic that nobody has created yet, and one that gets more partitions.
#[test]
fn topics_that_come_later() {
    run(async |world| {
        let mut consumer = world.consumer(group("g")).await;
        consumer.subscribe(["later"]).unwrap();
        nothing(&mut consumer).await;
        world.cluster.create_topic("later", 1);
        world.write("later", 0, 0..1);
        read(&mut consumer, 1).await;
    });
}

/// Java: KafkaConsumerTest.testRebalanceException, KafkaConsumerTest.testReturnRecordsDuringRebalance
#[test]
fn a_cooperative_member_reads_on_during_a_rebalance() {
    run(async |world| {
        world.write("t", 0, 0..1);
        world.write("t", 1, 0..1);
        let config = ConsumerConfig {
            partition_assignment_strategy: vec![Strategy::CooperativeSticky],
            ..group("g")
        };
        let mut first = world.consumer(config.clone()).await;
        first.subscribe(["t"]).unwrap();
        assert_eq!(read(&mut first, 2).await.len(), 2);
        // This one joins and then does not come back for a while, so the group waits for it.
        let mut second = world.consumer(config).await;
        second.subscribe(["t"]).unwrap();
        let _ = timeout(Duration::from_millis(1), second.poll()).await;
        let mut count = 0;
        let end = Instant::now() + Duration::from_secs(20);
        while Instant::now() < end {
            world.write("t", 0, 0..1);
            world.write("t", 1, 0..1);
            if let Ok(records) = timeout(Duration::from_secs(1), first.poll()).await {
                count += records.unwrap().len();
            }
        }
        assert!(count >= 20, "{count}");
    });
}

/// `max.poll.interval.ms`: the partitions of an application that is stuck go to another one, and it cannot commit any more.
#[test]
fn an_application_that_is_stuck() {
    run(async |world| {
        world.write("t", 0, 0..3);
        let config = ConsumerConfig {
            max_poll_interval: Duration::from_secs(20),
            ..group("g")
        };
        let mut stuck = world.consumer(config.clone()).await;
        stuck.subscribe(["t"]).unwrap();
        assert_eq!(read(&mut stuck, 3).await.len(), 3);
        tokio::time::sleep(Duration::from_secs(21)).await;
        let mut other = world.consumer(config).await;
        other.subscribe(["t"]).unwrap();
        let start = Instant::now();
        assert_eq!(read(&mut other, 3).await.len(), 3);
        assert!(start.elapsed() < Duration::from_secs(10));
        let failed = stuck.commit().await;
        let is_late = matches!(failed, Err(Error::Consumer(ConsumerError::CommitFailed(_))));
        assert!(is_late, "{failed:?}");
        other.close().await;
        let first = stuck.event().await.unwrap();
        assert_eq!(first, Event::Lost(both("t")));
        // It joins again and gets what nobody has committed.
        assert_eq!(read(&mut stuck, 3).await.len(), 3);
        stuck.commit().await.unwrap();
    });
}

/// Java: KafkaConsumerTest.verifyHeartbeatSent, KafkaConsumerTest.verifyHeartbeatSentWhenFetchedDataReady
#[test]
fn waiting_and_working_keep_the_membership() {
    run(async |world| {
        let mut consumer = world.consumer(group("g")).await;
        consumer.subscribe(["t"]).unwrap();
        // Longer than the session timeout and max.poll.interval.ms.
        let waited = timeout(Duration::from_secs(1200), consumer.poll()).await;
        assert!(waited.is_err());
        // Longer than the session timeout.
        tokio::time::sleep(Duration::from_secs(200)).await;
        world.write("t", 0, 0..1);
        read(&mut consumer, 1).await;
        consumer.commit().await.unwrap();
        assert_eq!(consumer.group_metadata().unwrap().generation, 1);
    });
}

/// Java: KafkaConsumerTest.testEnforceRebalanceTriggersRebalanceOnNextPoll, KafkaConsumerTest.testEnforceRebalanceReason
#[test]
fn a_rebalance_by_hand() {
    run(async |world| {
        let mut consumer = world.consumer(group("g")).await;
        consumer.subscribe(["t"]).unwrap();
        nothing(&mut consumer).await;
        consumer.enforce_rebalance(Some("I want it")).unwrap();
        assert_eq!(consumer.group_metadata().unwrap().generation, 1);
        nothing(&mut consumer).await;
        assert_eq!(consumer.group_metadata().unwrap().generation, 2);
    });
}

/// Java: KafkaConsumerTest.testGetGroupMetadata, AsyncKafkaConsumerTest.testGroupMetadataIsResetAfterUnsubscribe
#[test]
fn who_we_are_in_the_group() {
    run(async |world| {
        let config = ConsumerConfig {
            group_instance_id: Some("one".into()),
            ..group("g")
        };
        let mut consumer = world.consumer(config).await;
        let before = consumer.group_metadata().unwrap();
        assert_eq!((before.group_id.as_str(), before.generation), ("g", -1));
        assert_eq!(before.member_id, "");
        assert_eq!(before.group_instance_id.as_deref(), Some("one"));
        consumer.subscribe(["t"]).unwrap();
        consumer.event().await.unwrap();
        let after = consumer.group_metadata().unwrap();
        assert_eq!(after.generation, 1);
        assert!(!after.member_id.is_empty());
    });
}

/// A static member that comes back in time gets what it had, and nobody else notices (KIP-345).
#[test]
fn a_static_member_comes_back() {
    run(async |world| {
        let config = |id: &str| ConsumerConfig {
            group_instance_id: Some(id.into()),
            ..group("g")
        };
        let some = Duration::from_secs(10);
        let mut first = world.consumer(config("one")).await;
        let mut second = world.consumer(config("two")).await;
        first.subscribe(["t"]).unwrap();
        second.subscribe(["t"]).unwrap();
        tokio::join!(events(&mut first, some), events(&mut second, some));
        let had = first.assignment();
        assert_eq!(had.len(), 1);
        let generation = second.group_metadata().unwrap().generation;
        first.close().await;
        let mut first = world.consumer(config("one")).await;
        first.subscribe(["t"]).unwrap();
        let (_, others) = tokio::join!(events(&mut first, some), events(&mut second, some));
        assert_eq!(first.assignment(), had);
        assert!(others.is_empty(), "{others:?}");
        assert_eq!(second.group_metadata().unwrap().generation, generation);
        // This one says that it does not come back (KIP-1092).
        let options = CloseOptions {
            leave_group: LeaveGroup::Always,
            ..CloseOptions::default()
        };
        first.close_with(options).await;
        events(&mut second, some).await;
        assert_eq!(second.assignment().len(), 2);
    });
}

fn stops_in_a_handoff(id: &str) -> ConsumerConfig {
    ConsumerConfig {
        group_instance_id: Some(id.into()),
        partition_assignment_strategy: vec![Strategy::CooperativeSticky],
        ..group("g")
    }
}

/// Reads until partitions are taken away, and stops before it joins again. The others go on in the meantime.
async fn stop_after_revocation(mut leaving: Consumer, others: &mut [&mut Consumer]) {
    let until_revoked =
        async { while !matches!(leaving.event().await.unwrap(), Event::Revoked(_)) {} };
    let meanwhile = futures::future::join_all(
        others
            .iter_mut()
            .map(|other| events(other, Duration::from_secs(60))),
    );
    tokio::select! {
        () = until_revoked => {}
        _ = meanwhile => panic!("nothing is taken away"),
    }
}

/// K-27: a static member restarts between the two rebalances of a cooperative handoff. Java leaves the partition that it
/// has given up without an owner.
#[test]
fn a_leader_that_comes_back_in_a_handoff_strands_nothing() {
    run(async |world| {
        let some = Duration::from_secs(10);
        let mut leader = world.consumer(stops_in_a_handoff("one")).await;
        leader.subscribe(["t"]).unwrap();
        events(&mut leader, some).await;
        assert_eq!(leader.assignment().len(), 2);
        let mut other = world.consumer(stops_in_a_handoff("two")).await;
        other.subscribe(["t"]).unwrap();
        stop_after_revocation(leader, &mut [&mut other]).await;
        events(&mut other, some).await;
        assert!(other.assignment().is_empty());

        let mut leader = world.consumer(stops_in_a_handoff("one")).await;
        leader.subscribe(["t"]).unwrap();
        tokio::join!(events(&mut leader, some), events(&mut other, some));
        let owned = &leader.assignment() | &other.assignment();
        assert_eq!(owned.len(), 2, "{owned:?}");
        assert_eq!(other.assignment().len(), 1);
    });
}

#[test]
fn a_follower_that_comes_back_in_a_handoff_strands_nothing() {
    run(async |world| {
        let some = Duration::from_secs(10);
        // The leader reads another topic, so that only the follower has something to give up.
        let mut leader = world.consumer(stops_in_a_handoff("one")).await;
        leader.subscribe(["u"]).unwrap();
        events(&mut leader, some).await;
        let mut follower = world.consumer(stops_in_a_handoff("two")).await;
        follower.subscribe(["t"]).unwrap();
        tokio::join!(events(&mut leader, some), events(&mut follower, some));
        assert_eq!(follower.assignment().len(), 2);
        let mut newcomer = world.consumer(stops_in_a_handoff("three")).await;
        newcomer.subscribe(["t"]).unwrap();
        stop_after_revocation(follower, &mut [&mut leader, &mut newcomer]).await;
        tokio::join!(events(&mut leader, some), events(&mut newcomer, some));
        assert!(newcomer.assignment().is_empty());

        let mut follower = world.consumer(stops_in_a_handoff("two")).await;
        follower.subscribe(["t"]).unwrap();
        tokio::join!(
            events(&mut leader, some),
            events(&mut follower, some),
            events(&mut newcomer, some)
        );
        let owned = &follower.assignment() | &newcomer.assignment();
        assert_eq!(owned.len(), 2, "{owned:?}");
        assert_eq!(leader.assignment().len(), 2);
    });
}

/// What the member that comes back is told when it describes its group: after an error that passes it asks again, and
/// without permission it stays as Java is.
#[test]
fn a_member_that_comes_back_is_refused_the_description_of_its_group() {
    use kafka_protocol::error::ResponseError;
    use kafka_protocol::messages::ApiKey;
    use kafka_sim::faults::{Fault, Faults, Faulty, Happens, Rule, What, Which};

    for (error, finds) in [
        (ResponseError::NotCoordinator, true),
        (ResponseError::CoordinatorLoadInProgress, true),
        (ResponseError::GroupAuthorizationFailed, false),
    ] {
        run(async |world| {
            let some = Duration::from_secs(10);
            let mut leader = world.consumer(stops_in_a_handoff("one")).await;
            leader.subscribe(["t"]).unwrap();
            events(&mut leader, some).await;
            let mut other = world.consumer(stops_in_a_handoff("two")).await;
            other.subscribe(["t"]).unwrap();
            stop_after_revocation(leader, &mut [&mut other]).await;
            events(&mut other, some).await;

            let fault = Fault {
                at: 0,
                what: What::Request(Rule {
                    client: None,
                    api: Some(ApiKey::DescribeGroups as i16),
                    which: Which::Nth(1),
                    happens: Happens::Refuse(error.code()),
                }),
            };
            let wire = Wire {
                sim: world.sim.clone(),
                host: Arc::new(Host::new("leader".into())),
                cluster: world.cluster.clone(),
            };
            let faults = Arc::new(Faults::new(0, &[fault], |_| {}, |_, _| {}));
            let network = Faulty {
                inner: Arc::new(wire),
                faults: faults.clone(),
                client: 0,
                buffer: 4096,
                clock: 0,
            };
            let client = Client::new(ClientConfig {
                network: Arc::new(network),
                ..ClientConfig::new(&Cluster::address())
            })
            .unwrap();
            let mut leader = Consumer::new(client, stops_in_a_handoff("one")).unwrap();
            leader.subscribe(["t"]).unwrap();
            // `events` fails on an error, so the application hears nothing of this.
            tokio::join!(events(&mut leader, some), events(&mut other, some));
            assert_eq!(
                faults.happened.load(std::sync::atomic::Ordering::Relaxed),
                1
            );
            assert_eq!(leader.assignment().len(), 1);
            assert_eq!(other.assignment().len(), usize::from(finds), "{error:?}");
        });
    }
}

/// Java: KafkaConsumerTest.testCloseShouldBeIdempotent, AsyncKafkaConsumerTest.testCloseAwaitPendingAsyncCommitComplete
#[test]
fn what_counts_as_processed_at_the_end() {
    run(async |world| {
        world.write("t", 0, 0..3);
        let config = ConsumerConfig {
            enable_auto_commit: Some(true),
            ..group("g")
        };
        let offset = async |consumer: &mut Consumer| {
            let committed = consumer.committed(&[tp("t", 0)]).await.unwrap();
            committed[&tp("t", 0)].as_ref().map(|o| o.offset)
        };
        let mut watcher = world.consumer(group("g")).await;
        // Dropped in the middle of its work.
        let mut consumer = world.consumer(config.clone()).await;
        consumer.subscribe(["t"]).unwrap();
        read(&mut consumer, 3).await;
        drop(consumer);
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(offset(&mut watcher).await, None);
        // Closed. The other one has left, so nobody waits for its session timeout.
        let start = Instant::now();
        let mut consumer = world.consumer(config).await;
        consumer.subscribe(["t"]).unwrap();
        read(&mut consumer, 3).await;
        assert!(start.elapsed() < Duration::from_secs(5));
        consumer.close().await;
        assert_eq!(offset(&mut watcher).await, Some(3));
    });
}

/// Commits in the background, and with everything that they can carry.
#[test]
fn commits_of_the_application() {
    run(async |world| {
        world.write("t", 0, 0..3);
        let mut consumer = world.consumer(group("g")).await;
        consumer.assign([("t", 0)]).unwrap();
        read(&mut consumer, 3).await;
        consumer.commit_async().unwrap().await.unwrap();
        let offset = OffsetAndMetadata {
            offset: 1,
            leader_epoch: Some(0),
            metadata: "hello".into(),
        };
        let offsets = BTreeMap::from([(tp("t", 0), offset.clone())]);
        // Nobody waits for this one, and it happens anyway.
        drop(consumer.commit_offsets_async(offsets).unwrap());
        consumer.commit_offsets(BTreeMap::new()).await.unwrap();
        let committed = consumer.committed(&[tp("t", 0)]).await.unwrap();
        let committed = committed[&tp("t", 0)].as_ref().unwrap();
        assert_eq!(
            (committed.offset, &committed.metadata),
            (1, &offset.metadata)
        );
    });
}

#[test]
fn the_level_of_isolation() {
    // Without transactions, both see the same.
    run(async |world| {
        world.write("t", 0, 0..3);
        for isolation_level in [
            IsolationLevel::ReadCommitted,
            IsolationLevel::ReadUncommitted,
        ] {
            let config = ConsumerConfig {
                isolation_level,
                ..alone()
            };
            let mut consumer = world.consumer(config).await;
            consumer.assign([("t", 0)]).unwrap();
            assert_eq!(read(&mut consumer, 3).await.len(), 3);
            assert_eq!(consumer.current_lag("t", 0).unwrap(), Some(0));
        }
    });
}

#[test]
fn the_broker_assigns_both_partitions() {
    run(async |world| {
        world.write("t", 0, 0..1);
        world.write("t", 1, 1..2);
        let mut consumer = world
            .consumer(ConsumerConfig {
                group_protocol: GroupProtocol::Consumer,
                ..group("g")
            })
            .await;
        consumer.subscribe(["t"]).unwrap();
        let records = timeout(Duration::from_secs(60), read(&mut consumer, 2))
            .await
            .unwrap();
        assert_eq!(records, [("t".into(), 0, 0, 0), ("t".into(), 1, 0, 1)]);
        assert_eq!(consumer.assignment(), both("t").into_iter().collect());
        consumer.commit().await.unwrap();
        let committed = consumer.committed(&both("t")).await.unwrap();
        for part in both("t") {
            assert_eq!(committed[&part].as_ref().unwrap().offset, 1);
        }
        consumer.close().await;
    });
}

#[test]
fn an_old_broker_and_the_new_protocol() {
    run_in(0, Era::Kafka3_9, async |world| {
        let config = ConsumerConfig {
            group_protocol: GroupProtocol::Consumer,
            ..group("g")
        };
        let mut consumer = world.consumer(config).await;
        consumer.subscribe(["t"]).unwrap();
        let result = timeout(Duration::from_secs(60), consumer.poll())
            .await
            .unwrap();
        assert!(
            matches!(result, Err(Error::UnsupportedVersion(_))),
            "{result:?}"
        );
    });
}

/// Java: KafkaConsumerTest.testCommittedThrowsTimeoutExceptionForNoResponse, KafkaConsumerTest.testBeginningOffsetsTimeout
/// Java: KafkaConsumerTest.testEndOffsetsTimeout, KafkaConsumerTest.testOffsetsForTimesTimeout
/// Java: AsyncKafkaConsumerTest.testBeginningOffsetsTimeoutException, AsyncKafkaConsumerTest.testEndOffsetsTimeoutException
/// Java: AsyncKafkaConsumerTest.testOffsetsForTimesTimeoutException, KafkaConsumerTest.testCloseNoWait
/// Java: KafkaConsumerTest.testCloseTimeout, KafkaConsumerTest.testLeaveGroupTimeout
#[test]
fn when_nobody_answers() {
    run(async |world| {
        let host = Arc::new(Host::new("client".into()));
        let client = world.client_on("client", host.clone());
        let config = ConsumerConfig {
            enable_auto_commit: Some(true),
            ..group("g")
        };
        world.write("t", 0, 0..1);
        for timeout in [0, 5, 1000] {
            let mut consumer = Consumer::new(client.clone(), config.clone()).unwrap();
            consumer.subscribe(["t"]).unwrap();
            read(&mut consumer, 1).await;
            host.set(Health::Hanging);
            let start = Instant::now();
            let t = [tp("t", 0)];
            let times = BTreeMap::from([(tp("t", 0), 1)]);
            assert!(consumer.committed(&t).await.unwrap_err().is_timeout());
            assert!(consumer.commit().await.unwrap_err().is_timeout());
            assert!(
                consumer
                    .beginning_offsets(&t)
                    .await
                    .unwrap_err()
                    .is_timeout()
            );
            assert!(consumer.end_offsets(&t).await.unwrap_err().is_timeout());
            assert!(
                consumer
                    .offsets_for_times(&times)
                    .await
                    .unwrap_err()
                    .is_timeout()
            );
            assert_eq!(start.elapsed().as_secs(), 35);
            let start = Instant::now();
            let options = CloseOptions {
                timeout: Duration::from_secs(timeout),
                ..CloseOptions::default()
            };
            consumer.close_with(options).await;
            // Never longer than request.timeout.ms.
            assert_eq!(start.elapsed().as_secs(), timeout.min(30));
            host.set(Health::Up);
            tokio::time::sleep(Duration::from_secs(60)).await;
        }
    });
}

/// What the members of a group have seen.
#[derive(Default)]
struct Notes {
    /// How often each record was returned, by partition and number.
    seen: BTreeMap<(i32, u32), usize>,
    /// Who had a partition in which generation.
    owners: BTreeMap<(i32, TopicPartition), usize>,
    problems: Vec<String>,
}

/// A member that comes, works and goes again in one of many ways, until everything is calm.
async fn member(
    world: Arc<World>,
    number: usize,
    config: ConsumerConfig,
    notes: Arc<Mutex<Notes>>,
    mut calm: watch::Receiver<bool>,
) {
    loop {
        let host = Arc::new(Host::new(format!("member {number}")));
        let client = world.client_on("member", host.clone());
        let mut consumer = Consumer::new(client, config.clone()).unwrap();
        consumer.subscribe(["t"]).unwrap();
        let lives = Duration::from_secs(5 + world.roll(115));
        let end = Instant::now() + lives;
        let mut dies = false;
        loop {
            let is_calm = *calm.borrow();
            if !is_calm && Instant::now() > end {
                break;
            }
            // Now and then it stops waiting, or is slow.
            let patience = Duration::from_millis(1 + world.roll(4999));
            let event = tokio::select! {
                biased;
                event = consumer.event() => event,
                () = tokio::time::sleep(patience) => continue,
                Ok(()) = calm.changed() => continue,
            };
            match event {
                Ok(Event::Records(records)) => {
                    if !is_calm && world.roll(100) == 0 {
                        tokio::time::sleep(config.max_poll_interval * 2).await;
                    }
                    // It ends while it works on them, so somebody else has to.
                    let work = Duration::from_millis(world.roll(3000));
                    if !is_calm {
                        tokio::time::sleep(work).await;
                    }
                    if !is_calm && world.roll(30) == 0 {
                        dies = true;
                        break;
                    }
                    for (_, partition, _, value) in seen(&records) {
                        let mut notes = notes.lock().await;
                        *notes.seen.entry((partition, value)).or_default() += 1;
                    }
                    if !config.auto_commit() && world.roll(2) == 0 {
                        let _ = consumer.commit().await;
                    }
                }
                Ok(Event::Revoked(_)) => {
                    if !config.auto_commit() && world.roll(2) == 0 {
                        let _ = consumer.commit().await;
                    }
                }
                Ok(Event::Assigned(_)) if config.group_protocol == GroupProtocol::Classic => {
                    let generation = consumer.group_metadata().unwrap().generation;
                    let mut notes = notes.lock().await;
                    for tp in consumer.assignment() {
                        let owner = *notes
                            .owners
                            .entry((generation, tp.clone()))
                            .or_insert(number);
                        if owner != number {
                            let text = format!("{owner} and {number} have {tp:?} in {generation}");
                            notes.problems.push(text);
                        }
                    }
                }
                Ok(_) => {}
                Err(error) => {
                    let text = format!("member {number} hears {error:?}");
                    notes.lock().await.problems.push(text);
                }
            }
        }
        let way = match dies {
            true => 2 + world.roll(2),
            false => world.roll(5),
        };
        world
            .sim
            .log(format_args!("member {number} ends in way {way}"));
        match way {
            0 | 1 => consumer.close().await,
            2 => drop(consumer),
            3 => {
                host.set(Health::Killed);
                drop(consumer);
            }
            _ => {
                host.set(Health::Hanging);
                tokio::time::sleep(Duration::from_secs(1 + world.roll(99))).await;
                host.set(Health::Up);
                consumer.close().await;
            }
        }
        tokio::time::sleep(Duration::from_secs(world.roll(10))).await;
    }
}

/// Members come and go, brokers as well, and connections break. In the end, everything was read, and nobody had what belonged to
/// somebody else.
fn churn(seed: u64) -> Result<(u64, u64), String> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .rng_seed(tokio::runtime::RngSeed::from_bytes(&seed.to_be_bytes()))
        .build()
        .unwrap();
    let result = runtime.block_on(async {
        let sim = Sim::new(seed);
        let cluster = Cluster::start(sim.clone());
        cluster.create_topic("t", 4);
        let world = Arc::new(World {
            sim: sim.clone(),
            cluster: cluster.clone(),
        });
        // Each of them locks the dice, so they cannot be in one expression.
        let strategy = Strategy::ALL[world.roll(4) as usize];
        let (auto_commit, max_poll_records) = {
            let mut dice = sim.dice();
            (dice.bool(), dice.usize(1..20))
        };
        let mut config = ConsumerConfig {
            max_poll_interval: Duration::from_secs(15),
            enable_auto_commit: Some(auto_commit),
            max_poll_records,
            ..group("g")
        };
        if seed.is_multiple_of(2) {
            config.partition_assignment_strategy = vec![strategy];
            config.session_timeout = Duration::from_secs(10);
            config.heartbeat_interval = Duration::from_secs(2);
        } else {
            config.group_protocol = GroupProtocol::Consumer;
        }
        sim.log(format_args!("{config:?}"));
        let notes = Arc::<Mutex<Notes>>::default();
        let (calm, is_calm) = watch::channel(false);
        for number in 0..3 {
            tokio::spawn(member(
                world.clone(),
                number,
                config.clone(),
                notes.clone(),
                is_calm.clone(),
            ));
        }
        let mut next = 0;
        for _ in 0..200 {
            tokio::time::sleep(Duration::from_secs(1)).await;
            for partition in 0..4 {
                world.write("t", partition, next..next + 3);
            }
            next += 3;
            let what = sim.dice().u32(..40);
            match what {
                0 => cluster.move_leaders(),
                1 => cluster.stop_broker(sim.dice().i32(..3)),
                2..6 => cluster.start_brokers(),
                _ => {}
            }
        }
        cluster.start_brokers();
        sim.calm();
        calm.send_replace(true);
        let everything = 4 * next as usize;
        let read_all = async {
            while notes.lock().await.seen.len() < everything {
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        };
        let in_time = timeout(Duration::from_secs(600), read_all).await;
        let notes = notes.lock().await;
        if in_time.is_err() {
            let all = (0..4).flat_map(|p| (0..next).map(move |n| (p, n)));
            let missing: Vec<_> = all.filter(|r| !notes.seen.contains_key(r)).collect();
            let first = &missing[..missing.len().min(10)];
            return Err(format!("{} records are missing: {first:?}", missing.len()));
        }
        if let Some(problem) = notes.problems.first() {
            return Err(problem.clone());
        }
        match &sim.failures()[..] {
            [] => Ok(sim.trace()),
            [first, ..] => Err(first.clone()),
        }
    });
    runtime.shutdown_background();
    result
}

#[test]
fn members_come_and_go() {
    if let Ok(seed) = std::env::var("SEED") {
        churn(seed.parse().unwrap()).unwrap();
        return;
    }
    let count = std::env::var("SEEDS").map_or(20, |n| n.parse().unwrap());
    let next = std::sync::atomic::AtomicU64::new(0);
    let failed = std::sync::Mutex::new(Vec::new());
    std::thread::scope(|scope| {
        for _ in 0..std::thread::available_parallelism().map_or(4, usize::from) {
            scope.spawn(|| {
                loop {
                    let seed = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    if seed >= count {
                        return;
                    }
                    if let Err(problem) = churn(seed) {
                        failed.lock().unwrap().push((seed, problem));
                    }
                }
            });
        }
    });
    let mut failed = failed.into_inner().unwrap();
    failed.sort();
    let first = &failed[..failed.len().min(5)];
    assert!(
        failed.is_empty(),
        "{} of {count}: SEED={first:#?}",
        failed.len()
    );
}

#[test]
fn the_same_seed_does_the_same() {
    for seed in 0..3 {
        let first = churn(seed).unwrap_or_else(|problem| panic!("seed {seed}: {problem}"));
        let second = churn(seed).unwrap_or_else(|problem| panic!("seed {seed}: {problem}"));
        assert_eq!(first, second, "seed {seed}");
    }
}

/// Batches of all sizes, more partitions than fit, and some of them paused now and then: each record comes once and in order.
#[test]
fn batches_do_not_overtake_each_other() {
    run(async |world| {
        let mut producer = BatchProducer::idempotent(world.client("writer"), KafkaCompression::Lz4)
            .await
            .unwrap();
        let topic = "t".into();
        let mut count = [0u32; 2];
        for _ in 0..200 {
            let partition = world.roll(2) as usize;
            let mut batch = BatchBuilder::default();
            for _ in 0..1 + world.roll(9) {
                let value = count[partition].to_string();
                batch.push(world.sim.now_ms(), None, Some(value.as_bytes()));
                count[partition] += 1;
            }
            producer
                .send([(&topic, partition as i32, &mut batch)])
                .await
                .unwrap();
        }
        producer.flush().await.unwrap();
        let config = ConsumerConfig {
            max_poll_records: 10,
            ..alone()
        };
        let mut consumer = world.consumer(config).await;
        consumer.assign([("t", 0), ("t", 1)]).unwrap();
        let mut next = [0u32; 2];
        let mut paused = [false; 2];
        while next != count {
            let partition = world.roll(2) as usize;
            if world.roll(3) == 0 {
                consumer.pause(&[tp("t", partition as i32)]).unwrap();
                paused[partition] = true;
            }
            // Everything may be paused, and it can stop waiting.
            let patience = Duration::from_millis(world.roll(50));
            if let Ok(records) = timeout(patience, consumer.poll()).await {
                let records = records.unwrap();
                assert!(records.len() <= 10);
                for (_, partition, offset, value) in seen(&records) {
                    let partition = partition as usize;
                    assert!(!paused[partition], "partition {partition} is paused");
                    let next = &mut next[partition];
                    assert_eq!((offset, value), (i64::from(*next), *next));
                    *next += 1;
                }
            }
            for (partition, next) in next.iter().enumerate() {
                let position = consumer.position("t", partition as i32).await.unwrap();
                assert_eq!(position, i64::from(*next));
            }
            if world.roll(2) == 0 {
                consumer.resume(&both("t")).unwrap();
                paused.fill(false);
            }
            // From here on again.
            if world.roll(20) == 0 {
                let partition = world.roll(2) as usize;
                next[partition] = world.roll(u64::from(count[partition])) as u32;
                consumer
                    .seek("t", partition as i32, i64::from(next[partition]))
                    .unwrap();
            }
        }
    });
}
