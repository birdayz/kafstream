//! The producer in a cluster that does not hold still (K-8 in `docs/spec`).

use std::sync::Arc;
use std::time::Duration;

use kafka_client::client::Client;
use kafka_client::compression::KafkaCompression;
use kafka_client::producer::{OffsetCommit, Producer, ProducerBug};
use kafka_client::records::BatchBuilder;
use kafka_client::{Result, Security};
use kafka_sim::kafka::{BROKERS, Raw};
use kafka_sim::network::Wire;
use kafka_sim::{Cluster, Host, Sim};

const PARTITIONS: i32 = 3;

/// Writes numbers in many small batches, while everything moves. Says what is wrong with the topic afterwards.
fn run(seed: u64, bug: Option<ProducerBug>) -> Result<(), String> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .rng_seed(tokio::runtime::RngSeed::from_bytes(&seed.to_be_bytes()))
        .build()
        .unwrap();
    let result = runtime.block_on(async {
        let sim = Sim::new(seed);
        let cluster = Cluster::start(sim.clone());
        // Vary the protocol independently of the broker moves in even seeds.
        cluster.set_transaction_v2(seed & 2 != 0);
        cluster.create_topic("t", PARTITIONS);
        let wire = Wire {
            sim: sim.clone(),
            host: Arc::new(Host::new("host".into())),
            cluster: cluster.clone(),
        };
        let brokers = Cluster::address();
        let client =
            Client::connect_on(Arc::new(wire), &brokers, "test", Security::default()).await;
        let (moving, dice) = (cluster.clone(), sim.clone());
        let moves = tokio::spawn(async move {
            // Otherwise a copy of an old request mostly finds that its broker is not the right one any more.
            if !seed.is_multiple_of(2) {
                return;
            }
            loop {
                let (what, broker, pause) = {
                    let mut dice = dice.dice();
                    (dice.u8(..3), dice.i32(0..BROKERS), dice.u64(..100))
                };
                match what {
                    0 => moving.stop_broker(broker),
                    1 => moving.start_brokers(),
                    _ => moving.move_leaders(),
                }
                tokio::time::sleep(Duration::from_millis(pause)).await;
            }
        });
        let write = write(client.map_err(|e| e.to_string())?, &sim, bug);
        let sent = write.await.map_err(|e| format!("gave up: {e}"))?;
        moves.abort();
        cluster.start_brokers();
        // Also those that come late.
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert_eq!(sim.failures(), Vec::<String>::new());
        let last = sent.iter().filter_map(|s| s.last()).max();
        let offset = cluster.progress("group", "t", 0).0.map(|o| o.0 as u64);
        if offset != last.map(|l| l + 1) {
            return Err(format!("the group is at {offset:?}, not after {last:?}"));
        }
        for (p, sent) in sent.iter().enumerate() {
            let number = |v: Option<Vec<u8>>| u64::from_be_bytes(v.unwrap().try_into().unwrap());
            let (mut all, mut aborts) = (Vec::new(), 0);
            for raw in cluster.raw("t", p as i32).unwrap() {
                match raw {
                    Raw::Record(_, r) => all.push(number(r.value)),
                    Raw::Marker(commits) => aborts += usize::from(!commits),
                }
            }
            let committed = cluster.read("t", p as i32).unwrap();
            let committed: Vec<_> = committed.into_iter().map(|r| number(r.value)).collect();
            if all != *sent || committed != *sent || aborts > 0 {
                return Err(format!(
                    "partition {p}: sent {}, there are {}, committed {}, aborts {aborts}",
                    sent.len(),
                    all.len(),
                    committed.len()
                ));
            }
        }
        Ok(())
    });
    runtime.shutdown_background();
    result
}

/// Returns what was sent to each partition.
async fn write(client: Client, sim: &Sim, bug: Option<ProducerBug>) -> Result<Vec<Vec<u64>>> {
    let topic: Arc<str> = "t".into();
    let timeout = Duration::from_secs(300);
    let p = Producer::transactional(client, "id", timeout, KafkaCompression::None).await?;
    let mut p = p.with_bug(bug);
    let mut sent = vec![Vec::new(); PARTITIONS as usize];
    let mut next = 0;
    for _ in 0..500 {
        let mut batches = Vec::new();
        for (partition, sent) in sent.iter_mut().enumerate() {
            let mut b = BatchBuilder::default();
            for _ in 0..sim.dice().usize(..3) {
                b.push(0, None, Some(&u64::to_be_bytes(next)));
                sent.push(next);
                next += 1;
            }
            batches.push((partition as i32, b));
        }
        p.send(batches.iter_mut().map(|(p, b)| (&topic, *p, b)))
            .await?;
        let what = sim.dice().u8(..40);
        match what {
            0..4 => commit(&mut p, next).await?,
            4..8 => p.flush().await?,
            8..18 => tokio::time::sleep(Duration::from_millis(1)).await,
            _ => drop(p.in_flight()?),
        }
    }
    commit(&mut p, next).await?;
    Ok(sent)
}

async fn commit(p: &mut Producer, next: u64) -> Result<()> {
    let offset = OffsetCommit {
        topic: "t",
        partition: 0,
        offset: next as i64,
        metadata: "",
    };
    p.commit("group", &[offset]).await
}

#[test]
fn every_batch_is_there_once_and_in_order() {
    let mut locked_out = 0;
    for seed in 0..300 {
        match run(seed, None) {
            Ok(()) => {}
            // A copy of an old request has begun a transaction right after the last one, and the broker takes us for somebody
            // from before that. Or a copy of the request for the new epoch arrives in the next transaction, and the broker takes
            // it for a new owner (K-16).
            Err(e)
                if e == "gave up: InitProducerId: ProducerFenced"
                    || e.starts_with("gave up: ") && e.ends_with(": InvalidProducerEpoch") =>
            {
                locked_out += 1
            }
            Err(e) => panic!("seed {seed}: {e}"),
        }
    }
    assert!(locked_out < 5, "{locked_out} of 300");
}

fn is_found(bug: ProducerBug, why: &str) {
    let mut found = (0..10_000).filter_map(|seed| run(seed, Some(bug)).err());
    let e = found.next().expect("nobody notices");
    assert!(e.contains(why), "{e}");
}

#[test]
fn a_lost_answer_that_counts_as_written_is_found() {
    is_found(ProducerBug::LostIsWritten, "");
}

/// `Resend.lean::six_are_too_many`
#[test]
fn more_batches_than_a_broker_recognizes_are_found() {
    is_found(
        ProducerBug::TooMany,
        "gave up: Produce: OutOfOrderSequenceNumber",
    );
}

/// An old copy of the end of a transaction ends the next one.
#[test]
fn going_on_with_the_same_epoch_is_found() {
    is_found(ProducerBug::SameEpoch, "");
}
