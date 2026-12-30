// SPDX-License-Identifier: (MIT OR Apache-2.0) AND BSD-3-Clause
//! Ported from github.com/twmb/franz-go/pkg/kgo/partitioner_test.go

use std::collections::BTreeSet;

use kafka_client::partitioner::{
    LeastBackupPartitioner, Partitioner, PartitionerRecord, TopicBackupIter, TopicPartitioner,
    UniformBytesPartitioner, kafka_hasher, murmur2_kafka, sarama_hasher,
};

struct TestBackupIter {
    backups: Vec<i64>,
}

impl TopicBackupIter for TestBackupIter {
    fn next(&mut self) -> (usize, i64) {
        let last = self.backups.len() - 1;
        let b = self.backups.pop().unwrap();
        (last, b)
    }
    fn rem(&self) -> usize {
        self.backups.len()
    }
}

// Upstream: github.com/twmb/franz-go/pkg/kgo/partitioner_test.go::TestLeastBackupPicksLeast
#[test]
fn test_least_backup_picks_least() {
    let mut tp = LeastBackupPartitioner.for_topic("t", 1);
    let rec = PartitionerRecord::default();
    for i in 0..200 {
        tp.on_new_batch();
        let mut iter = TestBackupIter {
            backups: vec![3, 0, 7],
        };
        let pick = tp.partition_by_backup(&rec, 3, &mut iter);
        assert_eq!(pick, 1, "iteration {i}: picked {pick}, want 1");
    }

    let mut seen = BTreeSet::new();
    for _ in 0..300 {
        tp.on_new_batch();
        let mut iter = TestBackupIter {
            backups: vec![2, 2, 2],
        };
        seen.insert(tp.partition_by_backup(&rec, 3, &mut iter));
    }
    for p in 0..3 {
        assert!(seen.contains(&p), "never picked partition {p}");
    }
}

// Upstream: github.com/twmb/franz-go/pkg/kgo/partitioner_test.go::TestAuditUniformBytesAdaptiveShrinkStalePartition
#[test]
fn test_audit_uniform_bytes_adaptive_shrink_stale_partition() {
    let ubp = UniformBytesPartitioner::new(1 << 30, true, false, None);
    let mut p = ubp.for_topic_concrete("t", 1);
    p.on_part = 5;
    p.bytes = 0;

    let rec = PartitionerRecord::default();
    let mut iter = TestBackupIter {
        backups: vec![-1, 10, 20],
    };
    let pick = p.partition_by_backup(&rec, 3, &mut iter);
    assert!((0..3).contains(&pick), "out-of-range pick {pick}");

    p.on_part = -1;
    p.bytes = 0;
    let mut iter = TestBackupIter {
        backups: vec![1, 2, 3],
    };
    let pick = p.partition_by_backup(&rec, 3, &mut iter);
    assert!((0..3).contains(&pick), "out-of-range normal pick {pick}");
}

// Upstream: github.com/twmb/franz-go/pkg/kgo/partitioner_test.go::TestMurmur2KafkaVectors
#[test]
fn test_murmur2_kafka_vectors() {
    let cases = [
        ("21", -973932308i32),
        ("foobar", -790332482),
        ("a-little-bit-long-string", -985981536),
        ("a-little-bit-longer-string", -1486304829),
        (
            "lkjh234lh9fiuh90y23oiuhsafujhadof229phr9h19h89h8",
            -58897971,
        ),
        ("abc", 479470107),
    ];
    for (inp, want) in cases {
        let got = murmur2_kafka(inp.as_bytes()) as i32;
        assert_eq!(got, want, "murmur2({inp:?})");
    }
}

// Upstream: github.com/twmb/franz-go/pkg/kgo/partitioner_test.go::TestSaramaHasherPinnedPlacement
#[test]
fn test_sarama_hasher_pinned_placement() {
    let h = sarama_hasher(|_| 0x8000_0001);
    let want = if usize::BITS == 32 { 7 } else { 9 };
    assert_eq!(h(&[], 10), want);

    let h2 = sarama_hasher(|_| 12345);
    assert_eq!(h2(&[], 10), 5);
}

// Not from upstream.
#[test]
fn uniform_bytes_uses_the_custom_hasher() {
    let p = UniformBytesPartitioner::new(1 << 20, false, true, Some(kafka_hasher(|_| 5)));
    let rec = PartitionerRecord {
        key: Some(b"some-key".to_vec()),
        ..Default::default()
    };
    for n in [7, 11, 64] {
        let mut backups = TestBackupIter {
            backups: vec![0; n],
        };
        let mut tp = p.for_topic_concrete("t", 1);
        assert_eq!(tp.partition_by_backup(&rec, n, &mut backups), 5);
    }
}
