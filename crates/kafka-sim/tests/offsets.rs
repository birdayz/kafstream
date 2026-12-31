//! Offsets by time, and the first and last ones, in a cluster that does not hold still.

use std::sync::Arc;
use std::time::Duration;

use kafka_client::fetcher::{FetchConfig, Fetcher, IsolationLevel, Position};
use kafka_client::offsets::OffsetSpec::{self, Earliest, Latest, Timestamp};
use kafka_client::{Client, ClientConfig, Error, Result};
use kafka_sim::kafka::BROKERS;
use kafka_sim::network::Wire;
use kafka_sim::{Cluster, Host, Sim};
use tokio::time::Instant;

fn world() -> (Arc<Sim>, Arc<Cluster>, Arc<Host>, Client) {
    let sim = Sim::new(1);
    sim.calm();
    let cluster = Cluster::start(sim.clone());
    let host = Arc::new(Host::new("host".into()));
    let wire = Wire {
        sim: sim.clone(),
        host: host.clone(),
        cluster: cluster.clone(),
    };
    let config = ClientConfig {
        network: Arc::new(wire),
        ..ClientConfig::new(&Cluster::address())
    };
    (sim, cluster, host, Client::new(config).unwrap())
}

async fn find(
    client: &Client,
    wanted: &[(&str, i32, OffsetSpec)],
    timeout: Option<Duration>,
) -> Result<Vec<(String, i32, i64)>> {
    let level = IsolationLevel::ReadUncommitted;
    let found = client.offsets(wanted, level, timeout).await?;
    let row = |((t, p), f): ((Arc<str>, i32), kafka_client::offsets::FoundOffset)| {
        (t.to_string(), p, f.offset)
    };
    Ok(found.into_iter().map(row).collect())
}

/// Java: OffsetFetcherTest.testBeginningOffsetsDuplicateTopicPartition, OffsetFetcherTest.testEndOffsetsDuplicateTopicPartition, OffsetsRequestManagerTest.testListOffsetsRequestEmpty
#[tokio::test(start_paused = true)]
async fn each_partition_is_found_once() {
    let (_, cluster, _, client) = world();
    cluster.create_topic("t", 3);
    for time in [10, 20, 30] {
        cluster.append("t", 1, time, None, Some(b"x"));
    }
    let wanted = [("t", 1, Latest), ("t", 1, Latest), ("t", 0, Earliest)];
    let found = find(&client, &wanted, None).await.unwrap();
    assert_eq!(found, [("t".into(), 0, 0), ("t".into(), 1, 3)]);
    let wanted = [("t", 1, Timestamp(15)), ("t", 2, Timestamp(15))];
    let found = find(&client, &wanted, None).await.unwrap();
    assert_eq!(found, [("t".into(), 1, 1)]);
    assert_eq!(find(&client, &[], None).await.unwrap(), []);
}

/// Java: OffsetFetcherTest.testListOffsetsWithZeroTimeout
#[tokio::test(start_paused = true)]
async fn without_any_time_nothing_is_asked() {
    let (sim, _, host, client) = world();
    (0..BROKERS).for_each(|b| host.cut(b));
    let trace = sim.trace();
    let before = Instant::now();
    let found = find(&client, &[("t", 0, Latest)], Some(Duration::ZERO)).await;
    assert_eq!(found.unwrap(), []);
    assert_eq!(before.elapsed(), Duration::ZERO);
    assert_eq!(sim.trace(), trace);
}

/// Java: OffsetFetcherTest.testGetOffsetsForTimesWhenSomeTopicPartitionLeadersNotKnownInitially, OffsetsRequestManagerTest.testListOffsetsWaitingForMetadataUpdate_RetrySucceeds
#[tokio::test(start_paused = true)]
async fn a_topic_can_come_later() {
    let (_, cluster, _, client) = world();
    cluster.create_topic("t", 1);
    cluster.append("t", 0, 0, None, Some(b"x"));
    let wanted = [("t", 0, Latest), ("later", 0, Latest)];
    let create = async {
        tokio::time::sleep(Duration::from_secs(3)).await;
        cluster.create_topic("later", 1);
    };
    let (found, ()) = tokio::join!(find(&client, &wanted, None), create);
    let want = [("later".into(), 0, 0), ("t".into(), 0, 1)];
    assert_eq!(found.unwrap(), want);
}

/// Java: OffsetFetcherTest.testGetOffsetsForTimesTimeout, OffsetsRequestManagerTest.testListOffsetsWaitingForMetadataUpdate_Timeout
#[tokio::test(start_paused = true)]
async fn at_some_point_it_gives_up() {
    let (_, _, _, client) = world();
    let before = Instant::now();
    let wanted = [("nobody", 0, Latest)];
    let found = find(&client, &wanted, Some(Duration::from_millis(500))).await;
    let Err(Error::GaveUp(why)) = found else {
        panic!("{found:?}")
    };
    assert!(why.to_string().contains("UnknownTopicOrPartition"), "{why}");
    assert_eq!(before.elapsed(), Duration::from_millis(500));
}

/// Java: OffsetFetcherTest.testGetOffsetByTimeWithPartitionsRetryCouldTriggerMetadataUpdate, OffsetFetcherTest.testGetOffsetsForTimesWhenSomeTopicPartitionLeadersDisconnectException
#[tokio::test(start_paused = true)]
async fn a_leader_that_moves_is_found() {
    let (sim, cluster, _, client) = world();
    cluster.create_topic("t", 6);
    for p in 0..6 {
        for _ in 0..=p {
            cluster.append("t", p, 0, None, Some(b"x"));
        }
    }
    let wanted: Vec<_> = (0..6).map(|p| ("t", p, Latest)).collect();
    let want: Vec<_> = (0..6)
        .map(|p| ("t".to_string(), p, i64::from(p) + 1))
        .collect();
    for _ in 0..50 {
        let what = sim.dice().i32(0..5);
        match what {
            0..3 => {
                cluster.start_brokers();
                cluster.stop_broker(what);
            }
            _ => cluster.move_leaders(),
        }
        let found = find(&client, &wanted, None).await.unwrap();
        assert_eq!(found, want);
    }
}

/// Java: OffsetFetcherTest.testOffsetValidationAwaitsNodeApiVersion, OffsetsRequestManagerTest.testValidatePositionsAbortIfNoApiVersionsToCheckAgainstThenRecovers
#[tokio::test(start_paused = true)]
async fn a_position_is_checked_when_the_leader_can_be_reached() {
    for lost in [false, true] {
        let (_, cluster, host, client) = world();
        cluster.create_topic("t", 1);
        cluster.set_diverging_fetch(false);
        for _ in 0..3 {
            cluster.append("t", 0, 0, None, Some(b"old"));
        }
        let metadata = client.update_metadata(&["t"]).await.unwrap();
        let epoch = metadata.partition("t", 0).unwrap().epoch;
        assert!(epoch.is_some());
        if lost {
            assert!(cluster.elect_unclean("t", 0, 1, 1));
            // Offset 2 exists again. The fetch itself would therefore succeed without the epoch check.
            for _ in 0..2 {
                cluster.append("t", 0, 0, None, Some(b"replacement"));
            }
            client.update_metadata(&["t"]).await.unwrap();
        }
        (0..BROKERS).for_each(|b| host.cut(b));
        let fetcher = Fetcher::new(client, FetchConfig::default());
        let mut stream = fetcher.subscribe("t", 0, Position { offset: 2, epoch });
        let wait = Duration::from_secs(5);
        assert!(tokio::time::timeout(wait, stream.recv()).await.is_err());
        host.mend();
        let answer = tokio::time::timeout(wait, stream.recv()).await.unwrap();
        if lost {
            let Err(Error::LogTruncated { offset, diverged }) = answer else {
                panic!("expected a truncated position");
            };
            assert_eq!(offset, 2);
            assert_eq!(diverged, Some(Position { offset: 1, epoch }));
        } else {
            assert_eq!(answer.unwrap().next.offset, 3);
        }
    }
}
