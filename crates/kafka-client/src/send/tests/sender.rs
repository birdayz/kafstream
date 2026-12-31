//! `SenderTest`: what does not need numbers or transactions.

use kafka_protocol::messages::BrokerId;
use kafka_protocol::messages::produce_response::{BatchIndexAndErrorMessage, LeaderIdAndEpoch};
use kafka_protocol::protocol::StrBytes;

use super::*;
use crate::send::Acks;

const DELIVERY_TIMEOUT: Duration = Duration::from_millis(1500);

pub(super) fn config() -> ProducerConfig {
    ProducerConfig {
        linger: Duration::ZERO,
        buffer_memory: 1 << 20,
        request_timeout: DELIVERY_TIMEOUT,
        delivery_timeout: Some(DELIVERY_TIMEOUT),
        retry_backoff: Duration::ZERO,
        retry_backoff_max: Duration::ZERO,
        enable_idempotence: Some(false),
        ..Default::default()
    }
}

/// Without a second request to the same broker, everything stays in order.
fn in_order() -> ProducerConfig {
    ProducerConfig {
        max_in_flight_requests_per_connection: 1,
        ..config()
    }
}

fn with_backoff() -> ProducerConfig {
    ProducerConfig {
        retry_backoff: ms(10),
        retry_backoff_max: ms(100),
        ..config()
    }
}

fn all_memory_is_free(w: &World) -> bool {
    w.queues.memory.free() == w.queues.memory.total()
}

/// Java: SenderTest.testSimple
#[test]
fn a_record_gets_its_offset() {
    let mut w = World::new(config());
    let mut sent = w.append(&tp(0));
    w.run_once();
    assert_eq!((w.in_flight.len(), w.part(&tp(0)).in_flight()), (1, 1));
    w.respond(&[(tp(0), written(0))]);
    assert_eq!(w.part(&tp(0)).in_flight(), 0);
    assert_eq!(offset(&mut sent), Some(0));
    assert!(!w.sender.has_incomplete());
    assert!(all_memory_is_free(&w));
}

#[test]
fn without_acks_nobody_knows_the_offset() {
    let mut w = World::new(ProducerConfig {
        acks: Acks::None,
        ..config()
    });
    let mut sent = w.append(&tp(0));
    w.run_once();
    assert_eq!(w.in_flight[0].acks, 0);
    w.reply(Reply::Written);
    let metadata = result(&mut sent).unwrap().unwrap();
    assert_eq!((metadata.offset, metadata.timestamp), (None, 0));
}

/// Java: SenderTest.testRetries
#[test]
fn a_lost_batch_is_sent_again_as_often_as_allowed() {
    let mut w = World::new(ProducerConfig {
        retries: 1,
        ..config()
    });
    let mut sent = w.append(&tp(0));
    w.run_once();
    assert_eq!(w.in_flight.len(), 1);
    w.disconnect(BROKER);
    assert_eq!((w.in_flight.len(), w.waiting(&tp(0))), (0, 1));
    assert!(!sent.is_done());
    w.run_once();
    assert_eq!((w.in_flight.len(), w.waiting(&tp(0))), (1, 0));
    w.respond(&[(tp(0), written(0))]);
    assert_eq!(offset(&mut sent), Some(0));
    assert_eq!(w.part(&tp(0)).in_flight(), 0);

    let mut sent = w.append(&tp(0));
    w.run_once();
    w.disconnect(BROKER);
    w.run_once();
    assert_eq!(w.in_flight.len(), 1);
    w.disconnect(BROKER);
    assert!(matches!(error(&mut sent), Error::Closed));
    w.run_once();
    assert_eq!((w.in_flight.len(), w.waiting(&tp(0))), (0, 0));
}

/// Java: SenderTest.testSendInOrder
#[test]
fn the_next_batch_waits_for_the_last_one_even_if_the_leader_changes() {
    let mut w = World::new(ProducerConfig {
        retries: 1,
        ..in_order()
    });
    w.set_leader(&tp(1), Some(1), None);
    let _first = w.append(&tp(1));
    w.run_once();
    assert_eq!((w.in_flight.len(), w.in_flight[0].broker), (1, 1));

    w.sleep(ms(900));
    let _second = w.append(&tp(1));
    w.set_leader(&tp(1), Some(0), None);
    w.run_once();
    assert_eq!((w.in_flight.len(), w.part(&tp(1)).in_flight()), (1, 1));

    w.respond(&[(tp(1), written(0))]);
    w.run_once();
    assert_eq!((w.in_flight.len(), w.in_flight[0].broker), (1, 0));
}

/// Java: SenderTest.testNodeLatencyStats
#[test]
fn it_is_known_how_long_a_broker_has_not_taken_anything() {
    let mut w = World::new(ProducerConfig {
        partitioner_availability_timeout: ms(42),
        retries: 1,
        ..config()
    });
    let start = w.now;
    let _first = w.append(&tp(0));
    w.run_once();
    assert_eq!(w.in_flight.len(), 1);
    assert_eq!(w.sender.latency(BROKER), (Some(start), Some(start)));

    // There is nothing to send.
    w.away(BROKER, ms(100));
    w.sleep(ms(10));
    w.run_once();
    assert_eq!(w.sender.latency(BROKER), (Some(start), Some(start)));

    let _second = w.append(&tp(0));
    for _ in 0..2 {
        w.run_once();
        assert_eq!(w.in_flight.len(), 1);
        assert_eq!(w.sender.latency(BROKER), (Some(w.now), Some(start)));
        w.sleep(ms(10));
    }

    w.sleep(ms(100));
    w.run_once();
    assert_eq!(w.in_flight.len(), 2);
    assert_eq!(w.sender.latency(BROKER), (Some(w.now), Some(w.now)));
}

/// Java: SenderTest.testCanRetryWithoutIdempotence
#[test]
fn without_idempotence_a_batch_has_no_producer_id() {
    let mut w = World::new(config());
    let mut sent = w.append(&tp(0));
    w.run_once();
    assert!(!sent.is_done());
    let batch = w.in_flight[0].batch(&tp(0)).unwrap();
    assert_eq!((batch.by, batch.sequence), (Identity::NONE, -1));
    w.respond(&[(tp(0), refused(E::TopicAuthorizationFailed))]);
    assert_eq!(error(&mut sent).code(), Some(E::TopicAuthorizationFailed));
}

/// Java: SenderTest.testDefaultErrorMessage, SenderTest.testCustomErrorMessage
#[test]
fn an_error_has_the_words_of_the_broker() {
    for text in [None, Some("testCustomErrorMessage")] {
        let mut w = World::new(config());
        let mut sent = w.append(&tp(0));
        w.run_once();
        let message = text.map(StrBytes::from_static_str);
        let answer = refused(E::InvalidRequest).with_error_message(message);
        w.respond(&[(tp(0), answer)]);
        let Error::Broker { error, message, .. } = error(&mut sent) else {
            panic!("it is from the broker");
        };
        assert_eq!((error, message.as_deref()), (E::InvalidRequest, text));
    }
}

fn bad_record(index: i32, message: Option<&'static str>) -> BatchIndexAndErrorMessage {
    BatchIndexAndErrorMessage::default()
        .with_batch_index(index)
        .with_batch_index_error_message(message.map(StrBytes::from_static_str))
}

/// Java: SenderTest.testRecordErrorPropagatedToApplication
#[test]
fn only_bad_records_are_called_bad() {
    let mut w = World::new(config());
    let mut all: Vec<_> = (0..5).map(|_| w.append(&tp(0))).collect();
    w.run_once();
    assert_eq!((w.in_flight.len(), w.part(&tp(0)).in_flight()), (1, 1));
    let bad = vec![
        bad_record(0, Some("0")),
        bad_record(2, Some("2")),
        bad_record(3, None),
    ];
    w.respond(&[(tp(0), refused(E::InvalidRecord).with_record_errors(bad))]);
    for (i, sent) in all.iter_mut().enumerate() {
        match (i, error(sent)) {
            (0 | 2 | 3, Error::Broker { error, message, .. }) => {
                assert_eq!(error, E::InvalidRecord);
                let text = [Some("0"), None, Some("2"), None][i];
                assert_eq!(message.as_deref(), text);
            }
            (1 | 4, Error::OtherRecords) => {}
            (i, e) => panic!("{i}: {e:?}"),
        }
    }
}

// Time.

/// Java: SenderTest.testNoDoubleDeallocation
#[test]
fn the_memory_of_a_batch_is_free_only_once() {
    let mut w = World::new(config());
    let sent = w.append(&tp(0));
    w.run_once();
    assert_eq!((w.in_flight.len(), w.part(&tp(0)).in_flight()), (1, 1));
    w.sleep(ms(5000));
    assert!(!all_memory_is_free(&w));
    w.run_once();
    assert!(sent.is_done());
    assert!(all_memory_is_free(&w));
    w.run_once();
    assert!(all_memory_is_free(&w));
    assert_eq!(w.part(&tp(0)).in_flight(), 0);
    w.respond(&[(tp(0), written(0))]);
    assert!(all_memory_is_free(&w));
}

/// Java: SenderTest.testInflightBatchesExpireOnDeliveryTimeout, SenderTest.testExpiredBatchesInMultiplePartitions
#[test]
fn batches_expire_while_they_are_on_their_way() {
    let mut w = World::new(in_order());
    let mut all = [w.append(&tp(0)), w.append(&tp(1))];
    w.run_once();
    assert_eq!(w.in_flight.len(), 1);
    assert_eq!(w.in_flight[0].batches.len(), 2);
    w.sleep(DELIVERY_TIMEOUT - ms(1));
    w.run_once();
    assert!(!all[0].is_done() && !all[1].is_done());
    w.sleep(ms(1));
    w.run_once();
    // This is too late.
    w.respond(&[(tp(0), written(0)), (tp(1), written(0))]);
    for (i, sent) in all.iter_mut().enumerate() {
        assert!(matches!(error(sent), Error::Expired(_)));
        assert_eq!(w.part(&tp(i as i32)).in_flight(), 0);
    }
}

/// Java: SenderTest.testWhenFirstBatchExpireNoSendSecondBatchIfGuaranteeOrder
#[test]
fn the_next_batch_waits_for_the_answer_even_if_the_last_one_has_expired() {
    let mut w = World::new(in_order());
    let mut first = w.append(&tp(0));
    w.run_once();
    w.sleep(DELIVERY_TIMEOUT / 2);
    let _second = w.append(&tp(0));
    w.run_once();
    assert_eq!((w.in_flight.len(), w.part(&tp(0)).in_flight()), (1, 1));

    w.sleep(DELIVERY_TIMEOUT / 2);
    w.run_once();
    assert!(matches!(error(&mut first), Error::Expired(_)));
    assert_eq!((w.in_flight.len(), w.waiting(&tp(0))), (1, 1));
    w.respond(&[(tp(0), written(0))]);
    assert_eq!((w.in_flight.len(), w.part(&tp(0)).in_flight()), (0, 0));
    w.run_once();
    assert_eq!((w.in_flight.len(), w.part(&tp(0)).in_flight()), (1, 1));
}

/// Java: SenderTest.testExpiredBatchDoesNotRetry
#[test]
fn a_batch_that_is_too_old_is_not_sent_again() {
    // The answer comes before or after we have noticed that.
    for is_noticed in [false, true] {
        let mut w = World::new(config());
        let sent = w.append(&tp(0));
        w.run_once();
        assert_eq!(w.in_flight.len(), 1);
        w.sleep(DELIVERY_TIMEOUT);
        if is_noticed {
            w.run_once();
        }
        w.respond(&[(tp(0), refused(E::NotLeaderOrFollower))]);
        assert!(sent.is_done());
        for _ in 0..2 {
            w.run_once();
            assert_eq!((w.in_flight.len(), w.waiting(&tp(0))), (0, 0));
            assert_eq!(w.part(&tp(0)).in_flight(), 0);
        }
    }
}

/// Java: SenderTest.testExpiredBatchDoesNotSplitOnMessageTooLargeError
#[test]
fn the_parts_of_a_batch_that_is_too_old_are_not_sent() {
    for is_noticed in [false, true] {
        let mut w = World::new(config());
        let mut all = [w.append(&tp(0)), w.append(&tp(0))];
        w.run_once();
        assert_eq!(w.in_flight.len(), 1);
        w.sleep(DELIVERY_TIMEOUT);
        if is_noticed {
            w.run_once();
        }
        w.respond(&[(tp(0), refused(E::MessageTooLarge))]);
        for _ in 0..2 {
            w.run_once();
            assert_eq!((w.in_flight.len(), w.waiting(&tp(0))), (0, 0));
            assert_eq!(w.part(&tp(0)).in_flight(), 0);
        }
        for sent in &mut all {
            assert!(matches!(error(sent), Error::Expired(_)));
        }
    }
}

/// Java: SenderTest.testResetNextBatchExpiry
#[test]
fn the_sender_wakes_up_when_a_batch_expires() {
    let mut w = World::new(config());
    let start = w.now;
    let sent = w.append(&tp(0));
    w.run_once();
    w.run_once();
    assert_eq!(w.step.next, Some(start + DELIVERY_TIMEOUT));
    w.sleep(DELIVERY_TIMEOUT + ms(1));
    w.run_once();
    assert!(sent.is_done());
    // Nothing is left that could expire.
    w.run_once();
    assert_eq!(w.step.next, None);
}

// Leaders.

/// Java: SenderTest.testProducerBatchRetriesWhenPartitionLeaderChanges
#[test]
fn a_new_leader_gets_a_batch_at_once() {
    let mut w = World::new(with_backoff());
    w.set_leader(&tp(0), Some(BROKER), Some(100));
    let mut sent = w.append(&tp(0));
    w.run_once();
    assert_eq!((w.in_flight.len(), w.part(&tp(0)).in_flight()), (1, 1));
    w.respond(&[(tp(0), refused(E::NotLeaderOrFollower))]);
    assert!(!sent.is_done());

    w.set_leader(&tp(0), Some(BROKER), Some(101));
    w.run_once();
    assert_eq!((w.in_flight.len(), w.part(&tp(0)).in_flight()), (1, 1));
    w.respond(&[(tp(0), refused(E::NotLeaderOrFollower))]);
    assert!(!sent.is_done());

    // But not twice.
    w.run_once();
    assert_eq!((w.in_flight.len(), w.part(&tp(0)).in_flight()), (0, 0));
    w.sleep(ms(200));
    w.run_once();
    assert_eq!((w.in_flight.len(), w.part(&tp(0)).in_flight()), (1, 1));
    w.respond(&[(tp(0), written(999))]);
    assert_eq!(offset(&mut sent), Some(999));
}

/// Java: SenderTest.testWhenProduceResponseReturnsWithALeaderShipChangeErrorButNoNewLeaderInformation
/// Java: SenderTest.testWhenProduceResponseReturnsWithALeaderShipChangeErrorAndNewLeaderInformation
#[test]
fn a_broker_may_say_who_the_new_leader_is() {
    for is_told in [false, true] {
        let mut w = World::new(with_backoff());
        w.set_topic(TOPIC, 3);
        for (i, epoch) in [(0, 100), (1, 200), (2, 300)] {
            w.set_leader(&tp(i), Some(BROKER), Some(epoch));
        }
        let mut all = [0, 1, 2].map(|i| w.append(&tp(i)));
        w.run_once();
        assert_eq!((w.in_flight.len(), w.in_flight[0].batches.len()), (1, 3));

        let moved = |leader: i32, epoch: i32| {
            let leader = LeaderIdAndEpoch::default()
                .with_leader_id(BrokerId(leader))
                .with_leader_epoch(epoch);
            let r = refused(E::NotLeaderOrFollower);
            if is_told {
                r.with_current_leader(leader)
            } else {
                r
            }
        };
        w.respond(&[
            (tp(0), moved(9990, 101)),
            (tp(1), moved(9991, 201)),
            (tp(2), written(100)),
        ]);
        assert!(!all[0].is_done() && !all[1].is_done());
        assert_eq!(offset(&mut all[2]), Some(100));

        let new = std::mem::take(&mut w.sender.new_leaders);
        let new: Vec<_> = new
            .iter()
            .map(|n| ((n.topic.clone(), n.partition), n.leader, n.epoch))
            .collect();
        if is_told {
            assert_eq!(new, [(tp(0), 9990, 101), (tp(1), 9991, 201)]);
        } else {
            assert_eq!(new, []);
        }
        for (tp, leader, epoch) in new {
            w.set_leader(&tp, Some(leader), Some(epoch));
        }
        w.run_once();
        assert!(w.stale.contains(TOPIC), "it asks for metadata in any case");
        // Without a new leader, both have to wait a bit.
        let mut to: Vec<_> = w.in_flight.iter().map(|r| r.broker).collect();
        to.sort();
        assert_eq!(to, if is_told { vec![9990, 9991] } else { vec![] });
    }
}
