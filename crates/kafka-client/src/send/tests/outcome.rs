//! `RecordSendTest`, `FutureRecordMetadataTest` and `RecordMetadataTest`

use super::super::outcome::{Done, Outcome};
use super::*;
use crate::send::outcome::NOWHERE;

const BASE: i64 = 45;
const INDEX: u32 = 5;

fn sent(outcome: &Arc<Outcome>, index: u32) -> Sent {
    Sent {
        outcome: outcome.clone(),
        index,
        timestamp: 2_340_234,
        slot: NOWHERE,
    }
}

fn written_at(base: Option<i64>) -> Done {
    Done::Written { base, time: None }
}

/// Has this result after some time.
fn after(d: Duration, done: Done) -> Arc<Outcome> {
    let outcome = Outcome::new(TOPIC.into(), 0);
    let later = outcome.clone();
    tokio::spawn(async move {
        tokio::time::sleep(d).await;
        later.finish(done);
    });
    outcome
}

/// Java: RecordSendTest.testTimeout
#[tokio::test(start_paused = true)]
async fn waiting_for_a_result_can_time_out() {
    let outcome = Outcome::new(TOPIC.into(), 0);
    let mut sent = sent(&outcome, INDEX);
    assert!(!sent.is_done());
    let wait = tokio::time::timeout(ms(5), &mut sent);
    assert!(wait.await.is_err());
    outcome.finish(written_at(Some(BASE)));
    assert!(sent.is_done());
    assert_eq!(sent.await.unwrap().offset, Some(BASE + i64::from(INDEX)));
}

/// Java: RecordSendTest.testError
#[tokio::test(start_paused = true)]
async fn whoever_waits_gets_the_error() {
    let e = Error::broker("Produce", E::CorruptMessage);
    let outcome = after(ms(50), Done::Failed(e, BTreeMap::new()));
    let e = sent(&outcome, INDEX).await.unwrap_err();
    assert_eq!(e.code(), Some(E::CorruptMessage));
}

/// Java: RecordSendTest.testBlocking
#[tokio::test(start_paused = true)]
async fn whoever_waits_gets_the_offset() {
    let outcome = after(ms(50), written_at(Some(BASE)));
    let at = sent(&outcome, INDEX).await.unwrap();
    assert_eq!(at.offset, Some(BASE + i64::from(INDEX)));
}

/// Java: FutureRecordMetadataTest.testFutureGetWithSeconds, FutureRecordMetadataTest.testFutureGetWithMilliSeconds
#[tokio::test(start_paused = true)]
async fn a_timeout_counts_for_a_split_batch_as_a_whole() {
    let part = Outcome::new(TOPIC.into(), 0);
    let whole = after(ms(600), Done::Split(vec![(0, part.clone())]));
    let start = Instant::now();
    let mut sent = sent(&whole, 0);
    let wait = tokio::time::timeout(Duration::from_secs(1), &mut sent);
    assert!(wait.await.is_err());
    assert_eq!(start.elapsed(), ms(1000));
    part.finish(written_at(Some(BASE)));
    assert_eq!(sent.await.unwrap().offset, Some(BASE));
}

/// Java: RecordMetadataTest.testConstructionWithBatchIndexOffset, RecordMetadataTest.testConstructionWithMissingBatchIndex
#[test]
fn a_record_knows_where_it_is() {
    for (base, offset) in [(Some(15), Some(18)), (None, None)] {
        let outcome = Outcome::new("foo".into(), 0);
        outcome.finish(written_at(base));
        let expected = RecordMetadata {
            topic: "foo".into(),
            partition: 0,
            offset,
            timestamp: 2_340_234,
        };
        let at = result(&mut sent(&outcome, 3)).unwrap().unwrap();
        assert_eq!(at, expected);
    }
}
