//! What `MemoryRecordsBuilderTest` has about batches of a producer

use super::super::batch::{Batch, HEADER, Stamp};
use super::super::compress::Compress;
use super::super::outcome::Outcome;
use super::*;
use crate::compression::KafkaCompression;

const CODECS: [KafkaCompression; 5] = [
    KafkaCompression::None,
    KafkaCompression::Gzip,
    KafkaCompression::Snappy,
    KafkaCompression::Lz4,
    KafkaCompression::Zstd,
];

fn batch(size: usize, codec: KafkaCompression) -> Batch {
    let outcome = Outcome::new(TOPIC.into(), 1);
    let ratio = (codec != KafkaCompression::None).then_some(1.0);
    Batch::new(outcome, Instant::now(), 0, size, ratio, None)
}

fn row<'a>(timestamp: i64, key: Option<&'a [u8]>, value: &'a [u8]) -> Row<'a> {
    Row {
        timestamp,
        key,
        value: Some(value),
        headers: HeadersRef::default(),
    }
}

fn pack(batch: &mut Batch, codec: KafkaCompression) {
    let compress = Compress::new(&ProducerConfig {
        compression: codec,
        ..Default::default()
    });
    let mut compress = compress.unwrap();
    batch.pack(|raw| compress.run(raw)).unwrap();
}

/// The bytes for a broker.
fn bytes(batch: &Batch) -> bytes::Bytes {
    let mut out = BytesMut::new();
    let records = batch.encode(&mut out);
    records.iter().for_each(|r| out.extend_from_slice(r));
    out.freeze()
}

/// Java: MemoryRecordsBuilderTest.testEstimatedSizeInBytes
#[test]
fn a_batch_knows_its_size() {
    for codec in CODECS {
        let mut batch = batch(1024, codec);
        let mut before = 0;
        for i in 0..10 {
            let value = i.to_string();
            assert!(batch.push(&row(i, None, value.as_bytes())).is_some());
            assert!(batch.size() > before);
            before = batch.size();
        }
        pack(&mut batch, codec);
        assert_eq!(batch.size(), bytes(&batch).len());
        if codec == KafkaCompression::None {
            assert_eq!(batch.size(), before);
        }
    }
}

/// Java: MemoryRecordsBuilderTest.buildUsingCreateTime
#[test]
fn a_batch_has_the_times_of_its_records() {
    for codec in CODECS {
        let mut batch = batch(1024, codec);
        for (time, text) in [(0, "a1"), (2, "b2"), (1, "c3")] {
            let (key, value) = text.as_bytes().split_at(1);
            assert!(batch.push(&row(time, Some(key), value)).is_some());
        }
        pack(&mut batch, codec);
        let bytes = bytes(&batch);
        assert_eq!(bytes[22] & 8, 0, "it is not the time of the broker");
        let read = batches(bytes).unwrap();
        assert_eq!(read[0].max_timestamp, 2);
        let mut buf = Vec::new();
        let times = read[0].records(&mut buf).unwrap();
        let times: Vec<_> = times.map(|r| r.unwrap().timestamp).collect();
        assert_eq!(times, [0, 2, 1]);
    }
}

/// Java: MemoryRecordsBuilderTest.testWriteTransactionalRecordSet, MemoryRecordsBuilderTest.testAppendedChecksumConsistency
#[test]
fn a_batch_says_who_has_written_it() {
    for codec in CODECS {
        for transactional in [false, true] {
            let mut batch = batch(128, codec);
            assert!(batch.push(&row(1, Some(b"foo"), b"bar")).is_some());
            let by = Identity {
                id: 9809,
                epoch: 15,
            };
            batch.stamp = Some(Stamp {
                by,
                sequence: 2342,
                transactional,
            });
            pack(&mut batch, codec);
            // Reading checks the checksum.
            let read = batches(bytes(&batch)).unwrap();
            assert_eq!((read.len(), read[0].count), (1, 1));
            assert_eq!(read[0].is_transactional(), transactional);
            assert_eq!((read[0].producer_id, read[0].producer_epoch), (9809, 15));
            assert_eq!(bytes(&batch)[53..57], 2342i32.to_be_bytes());
            assert!(batch.size() > HEADER);
        }
    }
}
