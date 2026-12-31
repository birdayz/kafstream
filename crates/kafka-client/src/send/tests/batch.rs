//! `ProducerBatchTest`

use super::*;
use crate::compression::KafkaCompression;
use crate::records::Headers;
use crate::send::batch::Batch;
use crate::send::compress::Compress;
use crate::send::outcome::{Done, Outcome};

fn batch(size: usize, ratio: Option<f32>) -> Batch {
    let outcome = Outcome::new("topic".into(), 1);
    Batch::new(outcome, Instant::now(), 1, size, ratio, None)
}

fn push(b: &mut Batch) -> Sent {
    let row = Row {
        timestamp: 7,
        key: None,
        value: Some(&[0; 10]),
        headers: HeadersRef::default(),
    };
    b.push(&row).expect("there is room")
}

/// Java: ProducerBatchTest.testBatchAbort, ProducerBatchTest.testBatchCannotAbortTwice
/// Java: ProducerBatchTest.testBatchCannotCompleteTwice
#[test]
fn only_the_first_result_counts() {
    let written = |base, time| Done::Written {
        base: Some(base),
        time: Some(time),
    };
    let failed = |e| Done::Failed(e, BTreeMap::new());
    let mut b = batch(512, None);
    let mut sent = push(&mut b);
    let outcome = b.outcome.clone();
    assert!(!sent.is_done());
    b.fail(Error::Aborted);
    assert!(sent.is_done());
    outcome.finish(written(500, 2_342_342_341));
    outcome.finish(failed(Error::Closed));
    assert!(matches!(error(&mut sent), Error::Aborted));

    let mut b = batch(512, None);
    let mut sent = push(&mut b);
    let outcome = b.outcome.clone();
    b.finish(written(500, 10));
    outcome.finish(written(1000, 20));
    outcome.finish(failed(Error::Closed));
    let metadata = result(&mut sent).unwrap().unwrap();
    assert_eq!((metadata.offset, metadata.timestamp), (Some(500), 10));
}

/// Java: ProducerBatchTest.testCompleteExceptionallyWithRecordErrors
#[test]
fn a_record_can_have_an_error_of_its_own() {
    let mut b = batch(512, None);
    let mut all: Vec<_> = (0..5).map(|_| push(&mut b)).collect();
    assert_eq!(b.count, 5);
    let own = |i: u32| (i, Error::Expired(i.to_string()));
    b.finish(Done::Failed(Error::Aborted, [own(0), own(3)].into()));
    for (i, sent) in all.iter_mut().enumerate() {
        match error(sent) {
            Error::Expired(text) => assert!([0, 3].contains(&i) && text == i.to_string()),
            Error::Aborted => assert!([1, 2, 4].contains(&i)),
            e => panic!("{e}"),
        }
    }
}

/// Java: ProducerBatchTest.testSplitPreservesHeaders, ProducerBatchTest.testSplitPreservesMagicAndCompressionType
#[test]
fn the_parts_of_a_batch_have_the_same_records_and_compression() {
    use KafkaCompression::*;
    for (codec, compression) in [None, Gzip, Snappy, Lz4, Zstd].into_iter().enumerate() {
        let ratio = (codec > 0).then_some(1.0);
        let compress = Compress::new(&ProducerConfig {
            compression,
            ..Default::default()
        });
        let mut compress = compress.unwrap();
        for (with_headers, size) in [(true, 200), (false, 512)] {
            let mut headers = Headers::new();
            if with_headers {
                headers.append("header-key", "header-value");
            }
            let row = Row {
                timestamp: 7,
                key: Some(b"hi"),
                value: Some(b"there"),
                headers: headers.as_ref(),
            };
            let mut b = batch(1024, ratio);
            let created = b.created;
            let mut all = Vec::new();
            all.extend(std::iter::from_fn(|| b.push(&row)));
            let before = b.size();
            let ratio_seen = b.pack(|raw| compress.run(raw)).unwrap().unwrap();
            // The header is not compressed, so it does not count.
            if codec == 0 {
                assert_eq!((ratio_seen, b.size()), (1.0, before));
            }
            let parts = b.split(size, ratio).unwrap();
            assert!(parts.len() >= 2);
            assert!(!all[0].is_done());

            let mut count = 0;
            for mut part in parts {
                assert_eq!(part.created, created);
                assert!(part.push(&row).is_none(), "nobody can add something");
                part.pack(|raw| compress.run(raw)).unwrap();
                assert_eq!(part.is_compressed(), codec > 0);
                let mut bytes = BytesMut::new();
                for piece in part.encode(&mut bytes) {
                    bytes.extend_from_slice(piece);
                }
                assert_eq!(bytes[16], 2, "the version");
                assert_eq!(bytes[22] & 7, codec as u8);
                let read = batches(bytes.freeze()).unwrap();
                assert_eq!((read.len(), read[0].base_offset), (1, 0));
                for r in read[0].records(&mut Vec::new()).unwrap() {
                    let r = r.unwrap();
                    assert_eq!((r.timestamp, r.key, r.value), (7, row.key, row.value));
                    assert_eq!(r.headers, row.headers);
                    assert_eq!(r.headers.iter().count(), usize::from(with_headers));
                }
                let base = Some(count);
                count += i64::from(part.count);
                part.finish(Done::Written {
                    base,
                    time: Option::None,
                });
            }
            // Each record hears from the part that it is in now.
            assert_eq!(count, all.len() as i64);
            for (i, sent) in all.iter_mut().enumerate() {
                assert_eq!(offset(sent), Some(i as i64));
            }
        }
    }
}

#[test]
fn a_batch_is_never_split_into_itself() {
    for value in [&[0; 100][..], &[]] {
        for count in 2..20 {
            let mut b = batch(16 << 10, None);
            let row = Row {
                timestamp: 7,
                key: None,
                value: Some(value),
                headers: HeadersRef::default(),
            };
            let _all: Vec<_> = (0..count).map(|_| b.push(&row).unwrap()).collect();
            b.pack(|raw| Compress::None.run(raw)).unwrap();
            let parts = b.split(16 << 10, None).unwrap();
            assert!(parts.len() >= 2);
            assert_eq!(parts.iter().map(|b| b.count).sum::<u32>(), count);
        }
    }
}

/// Java: ProducerBatchTest.testBatchExpiration, ProducerBatchTest.testBatchExpirationAfterReenqueue
#[test]
fn a_batch_is_not_too_old_before_it_was_made() {
    let timeout = ms(10_240);
    let mut b = batch(512, None);
    let now = b.created + ms(2);
    b.created = now;
    assert!(!b.is_older_than(timeout, now - ms(2)));
    assert!(!b.is_older_than(timeout, now + timeout - ms(1)));
    assert!(b.is_older_than(timeout, now + timeout));
    b.attempts = 1;
    assert!(!b.is_older_than(timeout, now - ms(2)));
}

/// Java: ProducerBatchTest.testWithLeaderChangesAcrossRetries
#[test]
fn a_leader_is_new_for_one_attempt() {
    let mut b = batch(512, None);
    let leader = |b: &Batch| (b.leader_epoch, b.leader_since, b.has_new_leader());
    assert_eq!(leader(&b), (None, 0, false));
    b.see_leader(None);
    assert_eq!(leader(&b), (None, 0, false));
    // The first attempt is not another one.
    b.see_leader(Some(100));
    assert_eq!(leader(&b), (Some(100), 0, false));
    b.attempts = 1;
    for _ in 0..2 {
        b.see_leader(Some(101));
        assert_eq!(leader(&b), (Some(101), 1, true));
    }
    b.attempts = 2;
    // The same one, an older one, and one that is not known.
    for epoch in [Some(101), Some(100), None] {
        b.see_leader(epoch);
        assert_eq!(leader(&b), (Some(101), 1, false));
    }
}
