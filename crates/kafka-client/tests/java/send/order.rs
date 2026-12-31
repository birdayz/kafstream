//! A producer in a cluster that does not hold still.

use super::*;

/// Brokers stop and start, and leaders move, until the result is dropped.
fn move_brokers(world: &World) -> tokio::task::JoinHandle<()> {
    let (cluster, sim) = (world.cluster.clone(), world.sim.clone());
    tokio::spawn(async move {
        loop {
            let (what, broker, pause) = {
                let mut dice = sim.dice();
                (dice.u8(..3), dice.i32(0..3), dice.u64(..100))
            };
            match what {
                0 => cluster.stop_broker(broker),
                1 => cluster.start_brokers(),
                _ => cluster.move_leaders(),
            }
            sleep(ms(pause)).await;
        }
    })
}

/// What became of a run.
struct End {
    /// Everything that was sent to partition 0, and to partition 1, and what has a result that says that it is written. With
    /// transactions, only of those that were committed.
    sent: [Vec<u64>; 2],
    /// What is there.
    written: [Vec<u64>; 2],
    trace: (u64, u64),
}

/// Sends numbers from one task, a bit irregularly.
fn write(mode: Mode, seed: u64, count: u64) -> Result<End> {
    run_in(seed, false, Era::default(), &[], async |world| {
        world.cluster.set_transaction_v2(mode == Mode::V2);
        let config = ProducerConfig {
            // Only then everything stays in order without idempotence.
            max_in_flight_requests_per_connection: match mode {
                Mode::NoAnswer | Mode::Leader | Mode::Plain => 1,
                _ => 5,
            },
            batch_size: 200,
            linger: ms(2),
            delivery_timeout: Some(secs(1200)),
            max_block: secs(600),
            ..mode.config()
        };
        let producer = world.producer(config);
        if mode.is_transactional() {
            producer.init_transactions().await?;
        }
        let moves = move_brokers(world);
        let mut end = End {
            sent: Default::default(),
            written: Default::default(),
            trace: (0, 0),
        };
        let mut n = 0;
        while n < count {
            if mode.is_transactional() {
                producer.begin().await?;
            }
            let mut all = Vec::new();
            let count = world.sim.dice().u64(1..100);
            for _ in 0..count {
                let partition = world.sim.dice().i32(0..2);
                let sent = producer.send(to(partition, &n.to_string())).await?;
                end.sent[partition as usize].push(n);
                all.push(sent);
                n += 1;
                if world.sim.dice().u8(..10) == 0 {
                    sleep(ms(1)).await;
                }
            }
            if mode.is_transactional() {
                producer.commit().await?;
            }
            for sent in all {
                sent.await?;
            }
        }
        moves.abort();
        world.cluster.start_brokers();
        drop(producer);
        // Also copies of old requests that come late.
        sleep(secs(10)).await;
        world.nothing_is_left().await;
        for p in 0..2 {
            let all = world.values("t", p);
            end.written[p as usize] = all.iter().map(|v| v.parse().unwrap()).collect();
        }
        end.trace = world.sim.trace();
        Ok(end)
    })
}

#[test]
fn records_of_one_task_stay_in_order() {
    let mut twice = 0;
    let mut lost = 0;
    for mode in MODES {
        let mut locked_out = 0;
        for seed in 0..60 {
            let end = match write(mode, seed, 1000) {
                Ok(end) => end,
                // A copy of an old request can look like another producer (K-16).
                Err(e) if mode == Mode::V1 && e.is_fenced() => {
                    locked_out += 1;
                    continue;
                }
                Err(e) => panic!("{mode:?}, seed {seed}: {e}"),
            };
            for (sent, written) in end.sent.iter().zip(&end.written) {
                let mut first = Vec::new();
                for n in written {
                    if !first.contains(n) {
                        first.push(*n);
                    }
                }
                twice += written.len() - first.len();
                lost += sent.len() - first.len();
                match mode {
                    // What is lost is lost, and a late copy can come after the next batch.
                    Mode::NoAnswer => assert!(first.iter().all(|n| sent.contains(n))),
                    // A batch can be there twice, but everything is there, and in order.
                    Mode::Leader | Mode::Plain => {
                        assert_eq!(first, *sent, "{mode:?}, seed {seed}");
                    }
                    _ => assert_eq!(written, sent, "{mode:?}, seed {seed}"),
                }
            }
        }
        assert!(locked_out < 3, "{mode:?}: {locked_out} of 60");
    }
    // Otherwise nothing has happened.
    assert!(twice > 0 && lost > 0, "{twice} twice, {lost} lost");
}

#[test]
fn the_same_seed_gives_the_same_bytes() {
    for mode in MODES {
        let trace = |seed| write(mode, seed, 300).map(|end| end.trace).unwrap();
        assert_eq!(trace(5), trace(5), "{mode:?}");
        assert_ne!(trace(5), trace(6), "{mode:?}");
    }
}
