//! How a producer ends, and callers that stop waiting.

use super::*;

/// Sends so many records with a number each, to both partitions, and does not wait for them.
async fn send(producer: &Producer, count: usize) -> Vec<Sent> {
    let mut all = Vec::new();
    for i in 0..count {
        let value = format!("{i:04}");
        all.push(producer.send(to(i as i32 % 2, &value)).await.unwrap());
    }
    all
}

fn numbers(count: usize) -> Vec<String> {
    (0..count).map(|i| format!("{i:04}")).collect()
}

#[test]
fn a_dropped_producer_sends_everything_and_ends() {
    for mode in MODES.into_iter().filter(|m| !m.is_transactional()) {
        run(&[], async |world| {
            let config = ProducerConfig {
                linger: secs(3600),
                delivery_timeout: Some(secs(7200)),
                ..mode.config()
            };
            let producer = mode.start(world, config).await;
            let closed = producer.closed();
            tokio::pin!(closed);
            let clone = producer.clone();
            let mut all = send(&producer, 100).await;
            let last = all.pop().unwrap();
            drop((all, producer));
            sleep(secs(10)).await;
            assert!(!last.is_done(), "{mode:?}: there is still a clone");
            assert!(futures::poll!(&mut closed).is_pending());
            drop(clone);
            // Somebody still waits for this one.
            closed.await;
            assert!(last.is_done());
            last.await.unwrap();
            world.nothing_is_left().await;
            assert_eq!(world.all_values("t"), numbers(100), "{mode:?}");
        });
    }
}

#[test]
fn a_dropped_producer_leaves_no_connections_to_its_client() {
    for mode in MODES {
        run(&[], async |world| {
            world.cluster.set_transaction_v2(mode == Mode::V2);
            let client = world.client();
            client.update_metadata(&["t"]).await.unwrap();
            let before = world.faults.open();
            for _ in 0..3 {
                let producer = Producer::new(client.clone(), mode.config()).unwrap();
                if mode.is_transactional() {
                    producer.init_transactions().await.unwrap();
                    producer.begin().await.unwrap();
                }
                for p in 0..2 {
                    producer.send(to(p, "")).await.unwrap().await.unwrap();
                }
                assert!(world.faults.open() > before, "{mode:?}");
            }
            sleep(secs(1)).await;
            assert_eq!(world.faults.open(), before, "{mode:?}");
        });
    }
}

#[test]
fn closing_an_empty_transaction_does_not_wait_for_idle_expiry() {
    for mode in [Mode::V1, Mode::V2] {
        run(&[], async |world| {
            let producer = mode.start(world, mode.config()).await;
            let start = Instant::now();
            producer.close(secs(60)).await;
            assert_eq!(start.elapsed(), Duration::ZERO);
            assert_eq!(world.count(ApiKey::EndTxn), 0);
        });
    }
}

#[test]
fn dropping_a_producer_aborts_its_transaction() {
    for mode in [Mode::V1, Mode::V2] {
        run(&[], async |world| {
            let producer = mode.start(world, mode.config()).await;
            let mut all = send(&producer, 10).await;
            all.remove(0).await.unwrap();
            // These are not sent any more.
            let late = send(&producer, 10).await;
            drop(producer);
            world.nothing_is_left().await;
            assert!(world.cluster.is_settled(), "{mode:?}");
            assert_eq!(world.all_values("t"), Vec::<String>::new());
            assert!(late.iter().all(Sent::is_done));
        });
    }
}

#[test]
fn a_commit_is_finished_even_if_nobody_has_the_producer_any_more() {
    for mode in [Mode::V1, Mode::V2] {
        run(&[], async |world| {
            let producer = mode.start(world, mode.config()).await;
            drop(send(&producer, 10).await);
            assert!(give_up_after(2, producer.commit()).await.is_none());
            drop(producer);
            world.nothing_is_left().await;
            assert_eq!(world.all_values("t"), numbers(10), "{mode:?}");
        });
    }
}

#[test]
fn close_gives_up_after_its_timeout() {
    // Without answers, nothing has to be waited for.
    for mode in MODES.into_iter().filter(|m| *m != Mode::NoAnswer) {
        for wait in [ms(0), ms(1000)] {
            run(&[all(ApiKey::Produce, Happens::Silent)], async |world| {
                let producer = mode.start(world, mode.config()).await;
                let all = send(&producer, 10).await;
                sleep(ms(100)).await;
                let start = Instant::now();
                producer.close(wait).await;
                assert_eq!(start.elapsed(), wait, "{mode:?}");
                for sent in all {
                    assert!(sent.is_done());
                    assert!(is_state(sent.await), "{mode:?}");
                }
                producer.flush().await;
                assert!(is_state(producer.send(to(0, "")).await));
                drop(producer);
                world.nothing_is_left().await;
            });
        }
    }
}

#[test]
fn close_waits_until_everything_is_written() {
    for mode in MODES {
        run(&[], async |world| {
            let config = ProducerConfig {
                linger: secs(5),
                ..mode.config()
            };
            let producer = mode.start(world, config).await;
            let all = send(&producer, 10).await;
            let commit = producer.clone();
            if mode.is_transactional() {
                commit.commit().await.unwrap();
            }
            producer.close(secs(60)).await;
            assert!(all.iter().all(Sent::is_done), "{mode:?}");
            drop((producer, commit));
            world.nothing_is_left().await;
            assert_eq!(world.all_values("t"), numbers(10), "{mode:?}");
        });
    }
}

/// Either the caller gets the record, or it is not sent. The producer goes on in any case.
#[test]
fn a_send_can_be_given_up_at_any_time() {
    for mode in MODES {
        // The first record waits for the topic, or the last one for memory.
        for waits_for_memory in [false, true] {
            let mut polls = 0;
            loop {
                polls += 1;
                assert!(polls < 100, "{mode:?}: it never ends");
                let slow = [all(ApiKey::Produce, Happens::Slow(50))];
                let done = run_in(1, true, Era::default(), &slow, async |world| {
                    let config = ProducerConfig {
                        buffer_memory: 40_000,
                        ..mode.config()
                    };
                    let producer = mode.start(world, config).await;
                    let large = "*".repeat(15_000);
                    if waits_for_memory {
                        for p in [0, 1] {
                            drop(producer.send(to(p, &large)).await.unwrap());
                        }
                    }
                    let value = format!("it{large}");
                    let sent = give_up_after(polls, producer.send(to(0, &value))).await;
                    let is_sent = sent.is_some();
                    drop(sent.transpose().unwrap());
                    // All of the memory is there again.
                    for i in 0..6 {
                        let send = producer.send(to(i % 2, &large));
                        drop(timeout(secs(10), send).await.unwrap().unwrap());
                    }
                    mode.end(&producer).await;
                    sleep(ms(100)).await;
                    let all = world.all_values("t");
                    let count = all.iter().filter(|v| **v == value).count();
                    assert_eq!(count, usize::from(is_sent), "{mode:?}, {polls} polls");
                    let others = if waits_for_memory { 8 } else { 6 };
                    assert_eq!(all.len() - count, others);
                    drop(producer);
                    world.nothing_is_left().await;
                    is_sent
                });
                if done {
                    break;
                }
            }
            assert!(polls > 1, "{mode:?}: it had to wait");
        }
    }
}

/// The calls for transactions can be given up and called again, and the result is the same.
#[test]
fn calls_can_be_given_up_and_called_again() {
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Call {
        Init,
        Commit,
        Abort,
    }
    for mode in [Mode::V1, Mode::V2] {
        for call in [Call::Init, Call::Commit, Call::Abort] {
            let mut polls = 0;
            loop {
                polls += 1;
                assert!(polls < 100, "{mode:?}: it never ends");
                let done = run_in(1, true, Era::default(), &[], async |world| {
                    world.cluster.set_transaction_v2(mode == Mode::V2);
                    let producer = world.producer(mode.config());
                    let ask = async || match call {
                        Call::Init => producer.init_transactions().await,
                        Call::Commit => producer.commit().await,
                        Call::Abort => producer.abort().await,
                    };
                    if call != Call::Init {
                        producer.init_transactions().await.unwrap();
                        producer.begin().await.unwrap();
                        // A partition must already be enlisted, otherwise an empty abort
                        // can complete without ever talking to the broker.
                        let all = send(&producer, 10).await;
                        for sent in all {
                            sent.await.unwrap();
                        }
                    }
                    let first = give_up_after(polls, ask()).await;
                    let done = first.is_some();
                    match first {
                        Some(result) => result.unwrap(),
                        None => {
                            // Whoever has not seen the end cannot begin the next one.
                            if polls > 1 {
                                assert!(is_state(producer.begin().await), "{call:?}, {polls}");
                            }
                            ask().await.unwrap();
                        }
                    }
                    producer.begin().await.unwrap();
                    producer.send(to(0, "last")).await.unwrap().await.unwrap();
                    producer.commit().await.unwrap();
                    sleep(ms(100)).await;
                    let mut expected = match call {
                        Call::Commit => numbers(10),
                        _ => Vec::new(),
                    };
                    expected.push("last".into());
                    assert_eq!(
                        world.all_values("t"),
                        expected,
                        "{mode:?}, {call:?}, {polls}"
                    );
                    done
                });
                if done {
                    break;
                }
            }
            assert!(polls > 2, "{mode:?}, {call:?}: it had to wait");
        }
    }
}

#[test]
fn a_topic_can_be_made_again_with_fewer_partitions() {
    // Without answers, nobody says that something is wrong.
    for mode in MODES.into_iter().filter(|m| *m != Mode::NoAnswer) {
        let mut faults = Vec::new();
        if mode == Mode::V1 {
            // Some brokers accept a nonzero first sequence after the topic is replaced.
            // Exercise the refusal path too: only topic IDs can diagnose recreation directly.
            faults.push(nth(
                4,
                ApiKey::Produce,
                Happens::Refuse(E::OutOfOrderSequenceNumber.code()),
            ));
        }
        run(&faults, async |world| {
            world.cluster.create_topic("again", 3);
            let config = ProducerConfig {
                max_block: secs(5),
                delivery_timeout: Some(secs(40)),
                ..mode.config()
            };
            let producer = mode.start(world, config).await;
            for p in 0..3 {
                let record = Record::new("again").partition(p).value("old");
                producer.send(record).await.unwrap().await.unwrap();
            }
            mode.end(&producer).await;
            world.cluster.create_topic("again", 1);
            // The first one finds out.
            let record = Record::new("again").partition(0).value("0");
            let result = producer.send(record).await.unwrap().await;
            let sent = if mode == Mode::V1 {
                // Produce V1 names this partition, so its replacement may first refuse the
                // old sequence number. As in Java that may not be retried in this transaction.
                assert_eq!(code(result), Some(E::OutOfOrderSequenceNumber));
                assert!(producer.commit().await.is_err());
                producer.abort().await.unwrap();
                producer.begin().await.unwrap();
                producer.send(record).await.unwrap().await.unwrap()
            } else {
                result.unwrap_or_else(|e| panic!("{mode:?}: {e}"))
            };
            // V1 enlists the partition before sending, so the abort marker occupies offset 0.
            assert_eq!(sent.offset, Some(i64::from(mode == Mode::V1)), "{mode:?}");
            let mut all = vec!["0".to_string()];
            for i in 1..20 {
                let value = i.to_string();
                let record = Record::new("again").value(&value);
                let sent = match i % 2 {
                    0 => producer.send(record.key(&value)).await,
                    _ => producer.send(record).await,
                };
                assert_eq!(sent.unwrap().await.unwrap().partition, 0);
                all.push(value);
            }
            mode.end(&producer).await;
            sleep(ms(100)).await;
            assert_eq!(world.values("again", 0), all, "{mode:?}");
            assert_eq!(producer.partitions("again").await.unwrap(), 1);
            // That one does not exist any more.
            let start = Instant::now();
            let gone = producer.send(Record::new("again").partition(2)).await;
            assert!(is_expired(gone));
            assert_eq!(start.elapsed(), secs(5));
        });
    }
}
