//! `TransactionManagerTest`

mod coordinator;
mod end;
mod epochs;
mod offsets;
mod partitions;

use super::*;
use crate::send::transactions::Offsets;

const ID: &str = "foobar";
const PRODUCER: Identity = Identity {
    id: 13131,
    epoch: 1,
};
/// After one transaction with version 2, or after an error with version 1.
const NEXT_EPOCH: Identity = Identity {
    epoch: 2,
    ..PRODUCER
};
const GROUP: &str = "myConsumerGroup";

fn config(transactional: bool) -> ProducerConfig {
    ProducerConfig {
        transactional_id: transactional.then(|| ID.into()),
        linger: Duration::ZERO,
        buffer_memory: 1 << 20,
        request_timeout: ms(1000),
        delivery_timeout: Some(ms(3000)),
        retry_backoff: Duration::ZERO,
        retry_backoff_max: Duration::ZERO,
        max_in_flight_requests_per_connection: 1,
        ..Default::default()
    }
}

/// A producer with a transactional ID that has got its producer ID.
fn initialized(v2: bool) -> World {
    let mut w = World::new(config(true));
    w.txn().set_v2(v2);
    initialize(w)
}

/// The same with a coordinator that cannot give out new epochs.
fn initialized_by_old_broker() -> World {
    let mut w = World::new(config(true));
    w.can_bump = false;
    initialize(w)
}

fn initialize(mut w: World) -> World {
    let init = w.sender.initialize().unwrap();
    w.prepare_coordinator(Coordinator::Transaction, None);
    w.run_until(|w| w.txn().coordinator(Coordinator::Transaction).is_some());
    w.prepare_producer_id(None, PRODUCER.id, PRODUCER.epoch);
    w.finish(&init).unwrap();
    assert_eq!(w.txn().identity, PRODUCER);
    w
}

/// A producer without a transactional ID that has got this producer ID, and can have 5 requests on their way.
fn idempotent(v2: bool, by: Identity) -> World {
    let config = ProducerConfig {
        max_in_flight_requests_per_connection: 5,
        ..config(false)
    };
    idempotent_with(config, v2, by)
}

fn idempotent_with(config: ProducerConfig, v2: bool, by: Identity) -> World {
    let mut w = World::new(config);
    w.txn().set_v2(v2);
    w.prepare_producer_id(None, by.id, by.epoch);
    w.run_until(|w| w.txn().identity.is_valid());
    assert_eq!(w.txn().identity, by);
    w
}

/// A partition of another topic.
fn foo(partition: i32) -> TopicPartition {
    ("foo".into(), partition)
}

/// An error that says nothing about the producer.
fn broken() -> Error {
    Error::protocol("something went wrong")
}

fn offsets(partitions: &[TopicPartition]) -> Offsets {
    let offset = TransactionOffset {
        offset: 39,
        leader_epoch: None,
        metadata: String::new(),
    };
    let all = partitions.iter().map(|p| (p.clone(), offset.clone()));
    all.collect()
}

fn send_offsets(w: &mut World, partitions: &[TopicPartition]) -> Promise {
    let group = GroupMetadata::new(GROUP);
    w.txn().send_offsets(offsets(partitions), group).unwrap()
}

/// Adds a partition to the transaction before there are records for it.
fn add(w: &mut World, tp: &TopicPartition) {
    w.txn().add_partition(tp).unwrap();
    w.prepare_add_partitions(&[(tp.clone(), None)]);
    w.run_until(|w| w.txn().contains(tp));
}

/// Writes a record, and gets this offset for it.
fn write(w: &mut World, tp: &TopicPartition, at: i64) {
    let mut sent = w.append(tp);
    w.prepare_produce(tp, written(at));
    w.run_until(|_| sent.is_done());
    assert_eq!(offset(&mut sent), Some(at));
}

/// The broker does not take a record.
fn refuse(w: &mut World, tp: &TopicPartition, e: E) {
    let mut sent = w.append(tp);
    w.prepare_produce(tp, refused(e).with_log_start_offset(0));
    w.run_until(|_| sent.is_done());
    assert_eq!(error(&mut sent).code(), Some(e));
}

fn is_state_error<T>(result: Result<T>) -> bool {
    matches!(result, Err(Error::State(_)))
}

fn is_end(r: &Request) -> bool {
    r.is_end()
}

fn is_init(r: &Request) -> bool {
    matches!(r, Request::InitProducerId { .. })
}

fn run_until_ready(w: &mut World) {
    w.run_until(|w| w.txn().state == State::Ready);
    assert!(!w.txn().is_ongoing() && !w.txn().has_partitions_to_add());
    assert!(!w.sender.has_incomplete());
}

/// The transaction cannot be committed because of this error, but it can be aborted.
fn assert_abortable(w: &mut World, code: E) -> Promise {
    let e = w.sender.commit().err().expect("no commit after an error");
    assert_eq!(e.code(), Some(code));
    assert_eq!(w.txn().state, State::AbortableError);
    let abort = w.sender.abort().unwrap();
    assert!(!w.txn().has_error());
    abort
}

/// The producer cannot be used any more, because of this error.
fn assert_fatal(w: &mut World, code: E) {
    for _ in 0..2 {
        assert_eq!(w.txn().state, State::FatalError);
        let e = w.sender.abort().err().expect("not even an abort helps");
        assert_eq!(e.code(), Some(code));
    }
    assert_eq!(w.txn().state, State::FatalError);
}

/// Nothing is possible any more, because there is a newer producer with the same transactional ID.
fn assert_fenced(w: &mut World) {
    let group = GroupMetadata::new("dummyId");
    let all = [
        w.sender.begin().err(),
        w.sender.commit().err(),
        w.sender.abort().err(),
        w.txn().send_offsets(Offsets::new(), group).err(),
    ];
    for e in all {
        let e = e.expect("the producer is fenced");
        assert!(e.is_fenced() && !matches!(e, Error::Earlier(_)));
        assert_eq!(e.code(), Some(E::ProducerFenced));
    }
}

/// Java: TransactionManagerTest.testBasicTransaction
#[test]
fn a_transaction_with_records_and_offsets() {
    let mut w = initialized(false);
    w.sender.begin().unwrap();
    let mut sent = w.append(&tp(0));
    assert!(!w.txn().contains(&tp(0)) && !w.txn().may_send_to(&tp(0)));
    w.prepare_add_partitions(&[(tp(0), None)]);
    w.run_until(|w| w.txn().contains(&tp(0)));
    assert!(w.txn().may_send_to(&tp(0)));
    assert!(!sent.is_done());
    w.run_until(|w| !w.in_flight.is_empty());
    let batch = &w.in_flight[0].batches[0];
    assert!(batch.by == PRODUCER && batch.records.is_transactional());
    assert_eq!(w.in_flight[0].transactional_id.as_deref(), Some(ID));
    w.respond(&[(tp(0), written(7))]);
    assert_eq!(offset(&mut sent), Some(7));

    let result = send_offsets(&mut w, &[tp(1)]);
    assert!(!w.txn().has_offsets_to_commit());
    w.prepare_add_offsets(None);
    w.run_until(|w| w.txn().has_offsets_to_commit());
    assert!(
        result.get().is_none(),
        "it is only done after the second request"
    );
    w.prepare_coordinator(Coordinator::Group, None);
    w.prepare_commit_offsets(&[(tp(1), None)]);
    assert!(w.txn().coordinator(Coordinator::Group).is_none());
    w.run_until(|w| w.txn().coordinator(Coordinator::Group).is_some());
    assert!(w.txn().has_offsets_to_commit());
    w.finish(&result).unwrap();
    assert!(!w.txn().has_offsets_to_commit());

    let commit = w.sender.commit().unwrap();
    w.prepare_end(true, None, None);
    w.finish(&commit).unwrap();
    assert!(!w.txn().is_ongoing() && !w.txn().is_ending());
    assert!(!w.txn().contains(&tp(0)));
    let ended =
        |r: &Request| matches!(r, Request::End { by, commit: true, v2: false } if *by == PRODUCER);
    assert!(ended(w.asked.last().unwrap()));
}

/// Java: TransactionManagerTest.testTransactionV2AddPartitionAndOffsets
#[test]
fn with_version_2_nothing_is_added_before() {
    let mut w = initialized(true);
    w.sender.begin().unwrap();
    let asked = w.asked.len();
    let sent = w.append(&tp(0));
    w.txn().add_partition(&tp(0)).unwrap();
    assert!(w.txn().contains(&tp(0)) && w.txn().may_send_to(&tp(0)));
    assert!(!sent.is_done());
    w.prepare_produce(&tp(0), written(0));
    w.run_until(|_| sent.is_done());

    let result = send_offsets(&mut w, &[tp(1)]);
    assert!(w.txn().has_offsets_to_commit());
    assert!(result.get().is_none());
    w.prepare_coordinator(Coordinator::Group, None);
    w.prepare_commit_offsets(&[(tp(1), None)]);
    assert!(w.txn().coordinator(Coordinator::Group).is_none());
    w.run_until(|w| w.txn().coordinator(Coordinator::Group).is_some());
    assert!(w.txn().has_offsets_to_commit());
    w.finish(&result).unwrap();
    assert!(!w.txn().has_offsets_to_commit());

    let commit = w.sender.commit().unwrap();
    w.prepare_end(true, None, Some(NEXT_EPOCH));
    w.finish(&commit).unwrap();
    assert!(!w.txn().is_ongoing() && !w.txn().is_ending());
    let asked = &w.asked[asked..];
    assert!(
        matches!(
            asked,
            [
                Request::FindCoordinator(Coordinator::Group, _),
                Request::CommitOffsets { v2: true, .. },
                Request::End { v2: true, .. }
            ]
        ),
        "{asked:?}"
    );
}

/// Java: TransactionManagerTest.testTransactionManagerEnablesV2
#[test]
fn version_2_begins_with_the_next_transaction() {
    let mut w = initialized(false);
    w.sender.begin().unwrap();
    assert!(!w.txn().v2);
    w.txn().set_v2(true);
    assert!(!w.txn().v2);
    add(&mut w, &tp(1));
    let commit = w.sender.commit().unwrap();
    assert!(w.txn().is_ongoing());
    assert!(w.txn().v2);
    w.prepare_end(true, None, None);
    w.prepare_producer_id(None, NEXT_EPOCH.id, NEXT_EPOCH.epoch);
    w.finish(&commit).unwrap();
    assert!(!w.txn().is_ongoing());
    let [.., end, init] = &w.asked[..] else {
        panic!("two requests");
    };
    assert!(matches!(end, Request::End { v2: false, .. }));
    assert!(matches!(init, Request::InitProducerId { current } if *current == PRODUCER));
    w.sender.begin().unwrap();
    assert!(w.txn().v2);
    assert_eq!(w.txn().identity, NEXT_EPOCH);
}

/// Java: TransactionManagerTest.testTransactionManagerDisablesV2
#[test]
fn an_old_broker_gets_version_1() {
    let w = &mut initialized(false);
    assert!(!w.txn().v2);
    // Also if it was a newer one before. The transaction ends as it has begun.
    let w = &mut initialized(true);
    w.sender.begin().unwrap();
    w.txn().add_partition(&tp(0)).unwrap();
    w.txn().set_v2(false);
    assert!(w.txn().v2);
    let commit = w.sender.commit().unwrap();
    w.prepare_end(true, None, Some(NEXT_EPOCH));
    w.finish(&commit).unwrap();
    assert!(matches!(
        w.asked.last(),
        Some(Request::End { v2: true, .. })
    ));
    w.sender.begin().unwrap();
    assert!(!w.txn().v2);
}
