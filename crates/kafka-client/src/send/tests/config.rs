//! `ProducerConfigTest`, and what `KafkaProducerTest` has about settings

use super::super::config::Acks;
use super::*;

fn read(all: &[(&str, &str)]) -> Result<ProducerConfig> {
    let mut config = ProducerConfig::default();
    for (name, value) in all {
        assert!(config.set(name, value)?, "{name} is not known");
    }
    config.check()?;
    Ok(config)
}

fn error_of(all: &[(&str, &str)]) -> String {
    match read(all) {
        Err(Error::Config(e)) => e,
        other => panic!("{all:?}: {other:?}"),
    }
}

const ID: (&str, &str) = ("transactional.id", "transactionalId");
const ON: (&str, &str) = ("enable.idempotence", "true");
const OFF: (&str, &str) = ("enable.idempotence", "false");

/// The name of the client is a setting of the client here.
/// Java: KafkaProducerTest.testOverwriteAcksAndRetriesForIdempotentProducers
#[test]
fn transactions_have_safe_defaults() {
    let config = read(&[ID]).unwrap();
    assert!(config.is_idempotent());
    assert_eq!((config.acks, config.retries), (Acks::All, i32::MAX as u32));
    assert_eq!(config, ProducerConfig::transactional("transactionalId"));
}

/// Java: KafkaProducerTest.testAcksAndIdempotenceForIdempotentProducers
#[test]
fn idempotence_needs_acks_of_all() {
    let cases = [
        (&[("acks", "0"), OFF][..], false, Acks::None),
        (&[ID], true, Acks::All),
        (&[("acks", "all"), OFF], false, Acks::All),
        (&[("acks", "-1"), ON], true, Acks::All),
        (&[("acks", "0")], false, Acks::None),
        (&[("acks", "1")], false, Acks::Leader),
    ];
    for (all, idempotent, acks) in cases {
        let config = read(all).unwrap();
        assert_eq!((config.is_idempotent(), config.acks), (idempotent, acks));
    }
    error_of(&[("acks", "0"), OFF, ID]);
    assert!(error_of(&[("acks", "1"), ON]).contains("acks"));
    error_of(&[("acks", "0"), ID]);
}

/// Java: KafkaProducerTest.testRetriesAndIdempotenceForIdempotentProducers
#[test]
fn idempotence_needs_retries() {
    for all in [&[("retries", "0"), OFF][..], &[("retries", "0")]] {
        let config = read(all).unwrap();
        assert_eq!((config.is_idempotent(), config.retries), (false, 0));
    }
    error_of(&[("retries", "0"), OFF, ID]);
    assert!(error_of(&[("retries", "0"), ON]).contains("retries"));
    error_of(&[("retries", "0"), ID]);
}

/// Java: KafkaProducerTest.testInflightRequestsAndIdempotenceForIdempotentProducers
/// Java: ProducerConfigTest.testUpperboundCheckOfEnableIdempotence
#[test]
fn idempotence_allows_five_requests_at_a_time() {
    let requests = |n| ("max.in.flight.requests.per.connection", n);
    let config = read(&[requests("6"), OFF]).unwrap();
    assert!(!config.is_idempotent());
    assert_eq!(config.max_in_flight_requests_per_connection, 6);
    for all in [
        &[requests("6")][..],
        &[requests("6"), ON],
        &[requests("6"), ID],
    ] {
        let e = error_of(all);
        assert!(e.contains("at most 5") && e.contains(requests("").0));
    }
    error_of(&[requests("5"), OFF, ID]);
    assert!(read(&[requests("5")]).unwrap().is_idempotent());
}

/// Java: KafkaProducerTest.testDeliveryTimeoutAndLingerMsConfig
#[test]
fn all_attempts_need_time_for_at_least_one() {
    let all = |linger| {
        [
            ("delivery.timeout.ms", "1000"),
            ("linger.ms", linger),
            ("request.timeout.ms", "1"),
        ]
    };
    assert!(error_of(&all("1000")).contains("delivery.timeout.ms"));
    let config = read(&all("999")).unwrap();
    assert_eq!(config.delivery_timeout(), ms(1000));
}

/// `KafkaProducer.configureDeliveryTimeout`, which has no test for this in Java.
#[test]
fn the_time_for_all_attempts_has_a_limit() {
    let most = ms(i32::MAX as u64);
    let config = read(&[("linger.ms", "200000")]).unwrap();
    assert_eq!(config.delivery_timeout(), ms(230_000));
    let forever = i64::MAX.to_string();
    let config = read(&[("linger.ms", &forever)]).unwrap();
    assert_eq!(config.delivery_timeout(), most);
    let all = [
        ("linger.ms", &forever[..]),
        ("delivery.timeout.ms", "2147483647"),
    ];
    assert_eq!(read(&all).unwrap().delivery_timeout(), most);
    // And nothing overflows with it.
    let mut w = World::new(ProducerConfig {
        linger: Duration::MAX,
        ..Default::default()
    });
    w.prepare_producer_id(None, 1, 0);
    let sent = w.append(&tp(0));
    w.run_once();
    w.run_once();
    assert!(!sent.is_done() && w.in_flight.is_empty());
}

/// Java: ProducerConfigTest.testInvalidCompressionType
#[test]
fn an_unknown_compression_is_an_error() {
    assert!(error_of(&[("compression.type", "abc")]).contains("compression.type"));
}

/// `ProducerConfig.CONFIG` in Java.
#[test]
fn settings_have_the_defaults_and_limits_of_java() {
    let defaults = [
        ("acks", "all"),
        ("transaction.timeout.ms", "60000"),
        ("batch.size", "16384"),
        ("linger.ms", "5"),
        ("buffer.memory", "33554432"),
        ("max.block.ms", "60000"),
        ("max.request.size", "1048576"),
        ("request.timeout.ms", "30000"),
        ("retries", "2147483647"),
        ("retry.backoff.ms", "100"),
        ("retry.backoff.max.ms", "1000"),
        ("max.in.flight.requests.per.connection", "5"),
        ("compression.type", "none"),
        ("partitioner.ignore.keys", "false"),
        ("partitioner.adaptive.partitioning.enable", "true"),
        ("partitioner.availability.timeout.ms", "0"),
    ];
    let config = read(&defaults).unwrap();
    assert_eq!(config, ProducerConfig::default());
    assert!(config.is_idempotent());
    assert_eq!(config.delivery_timeout(), ms(120_000));

    let bad = [
        ("acks", &["2", "ALL", ""][..]),
        ("enable.idempotence", &["yes", ""]),
        ("transactional.id", &[""]),
        ("batch.size", &["-1", "2147483648", "16k"]),
        ("linger.ms", &["-1", "0.5"]),
        ("buffer.memory", &["-1"]),
        ("max.block.ms", &["-1", "9223372036854775808"]),
        ("max.request.size", &["-1", "2147483648"]),
        ("request.timeout.ms", &["-1", "2147483648"]),
        ("delivery.timeout.ms", &["-1", "2147483648"]),
        ("retries", &["-1", "2147483648"]),
        ("retry.backoff.ms", &["-1"]),
        ("retry.backoff.max.ms", &["-1"]),
        ("max.in.flight.requests.per.connection", &["0", "-1"]),
        ("compression.type", &["GZIP", "brotli"]),
        ("compression.gzip.level", &["-2", "0", "10"]),
        ("compression.lz4.level", &["0", "18"]),
        ("compression.zstd.level", &["-131073", "23"]),
        ("partitioner.availability.timeout.ms", &["-1"]),
    ];
    for (name, values) in bad {
        for value in values {
            assert!(error_of(&[(name, value)]).contains(name));
        }
    }
    let mut config = ProducerConfig::default();
    assert!(!config.set("fetch.min.bytes", "1").unwrap());
    // Only numbers and switches may have space around them.
    assert!(config.set("transactional.id", " a ").unwrap());
    assert_eq!(config.transactional_id.as_deref(), Some(" a "));
    assert!(config.set("batch.size", " 7 ").unwrap());
    assert_eq!(config.batch_size, 7);
}

/// The fields have a larger range than the settings of Java, and the protocol has no room for more.
#[test]
fn limits_also_count_for_the_fields() {
    let default = ProducerConfig::default;
    let (many, long) = (1 << 32, Duration::from_secs(1 << 32));
    let bad = [
        ProducerConfig {
            batch_size: many,
            ..default()
        },
        ProducerConfig {
            max_request_size: many,
            ..default()
        },
        ProducerConfig {
            request_timeout: long,
            ..default()
        },
        ProducerConfig {
            transaction_timeout: long,
            ..default()
        },
        ProducerConfig {
            delivery_timeout: Some(long),
            ..default()
        },
    ];
    for config in bad {
        assert!(matches!(config.check(), Err(Error::Config(_))));
    }
}

/// Each codec has a level of its own, and the order of the settings does not matter.
#[test]
fn the_level_is_that_of_the_codec_in_use() {
    let value: Vec<u8> = (0..60_000u32)
        .flat_map(|i| (i * i / 7).to_be_bytes())
        .collect();
    let size = |all: &[(&str, &str)]| {
        let mut w = World::new(ProducerConfig {
            linger: Duration::ZERO,
            enable_idempotence: Some(false),
            ..read(all).unwrap()
        });
        drop(w.append_with(&tp(0), b"", &value));
        w.run_once();
        w.in_flight[0].batches[0].size
    };
    let gzip = ("compression.type", "gzip");
    let fast = size(&[("compression.gzip.level", "1"), gzip]);
    let default = size(&[gzip]);
    assert!(size(&[("compression.gzip.level", "9"), gzip]) < fast);
    assert_eq!(size(&[gzip, ("compression.gzip.level", "-1")]), default);
    assert_eq!(size(&[gzip, ("compression.zstd.level", "22")]), default);
    let zstd = ("compression.type", "zstd");
    let best = size(&[zstd, ("compression.zstd.level", "19")]);
    assert!(best < size(&[zstd, ("compression.zstd.level", "-5")]));
    // It has no level.
    let snappy = ("compression.type", "snappy");
    let lz4_level = ("compression.lz4.level", "1");
    assert_eq!(size(&[snappy, lz4_level]), size(&[snappy]));
}
