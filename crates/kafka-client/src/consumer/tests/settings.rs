//! `ConsumerConfigTest`, `AutoOffsetResetStrategyTest` and what `KafkaConsumerTest` says about settings.

use super::*;
use crate::assignor::Strategy;
use crate::settings::Settings;

fn read(pairs: &[(&str, &str)]) -> Result<ConsumerConfig> {
    let mut settings: Settings = pairs.iter().copied().collect();
    let config = ConsumerConfig::from_settings(&mut settings)?;
    settings.finish()?;
    Ok(config)
}

/// Java: KafkaConsumerTest.testOsDefaultSocketBufferSizes, KafkaConsumerTest.testInvalidSocketSendBufferSize
/// Java: KafkaConsumerTest.testInvalidSocketReceiveBufferSize
#[test]
fn either_group_protocol_can_use_the_system_socket_buffers() {
    for protocol in ["classic", "consumer"] {
        let parse = |send: &str, receive: &str| -> Result<_> {
            let mut settings: Settings = [
                ("group.protocol", protocol),
                ("bootstrap.servers", "localhost:9999"),
                ("send.buffer.bytes", send),
                ("receive.buffer.bytes", receive),
            ]
            .into_iter()
            .collect();
            let _ = ConsumerConfig::from_settings(&mut settings)?;
            let client = crate::ClientConfig::from_settings(&mut settings)?;
            settings.finish()?;
            Ok((client.send_buffer, client.receive_buffer))
        };
        assert_eq!(parse("-1", "-1").unwrap(), (None, None));
        assert!(matches!(parse("-2", "-1"), Err(Error::Config(_))));
        assert!(matches!(parse("-1", "-2"), Err(Error::Config(_))));
    }
}

/// Java: ConsumerConfigTest.testDefaultConsumerGroupConfig, ConsumerConfigTest.testDefaultPartitionAssignor
/// Java: KafkaConsumerTest.testOperationsBySubscribingConsumerWithDefaultGroupId
#[test]
fn the_defaults_are_those_of_java() {
    let config = read(&[]).unwrap();
    assert_eq!(config, ConsumerConfig::default());
    assert_eq!(config.group_id, None);
    assert_eq!(config.group_protocol, GroupProtocol::Classic);
    assert_eq!(config.group_remote_assignor, None);
    let strategies = [Strategy::Range, Strategy::CooperativeSticky];
    assert_eq!(config.partition_assignment_strategy, strategies);
    let millis = |d: Duration| d.as_millis();
    assert_eq!(millis(config.session_timeout), 45_000);
    assert_eq!(millis(config.heartbeat_interval), 3_000);
    assert_eq!(millis(config.max_poll_interval), 300_000);
    assert_eq!(millis(config.auto_commit_interval), 5_000);
    assert_eq!(millis(config.fetch_max_wait), 500);
    assert_eq!(config.max_poll_records, 500);
    assert_eq!(config.fetch_max_bytes, 52_428_800);
    assert_eq!(config.max_partition_fetch_bytes, 1_048_576);
    assert_eq!(config.auto_offset_reset, OffsetReset::Latest);
    assert_eq!(config.isolation_level, IsolationLevel::ReadUncommitted);
}

#[test]
fn poll_limit_is_a_positive_java_int() {
    for limit in [0, i32::MAX as usize + 1] {
        let config = ConsumerConfig {
            max_poll_records: limit,
            ..Default::default()
        };
        assert!(config.check().is_err());
        assert!(read(&[("max.poll.records", &limit.to_string())]).is_err());
    }
}

/// Java: ConsumerConfigTest.testOverrideEnableAutoCommit
#[test]
fn auto_commit_needs_a_group() {
    assert!(!read(&[]).unwrap().auto_commit());
    assert!(read(&[("group.id", "g")]).unwrap().auto_commit());
    let off = [("group.id", "g"), ("enable.auto.commit", "false")];
    assert!(!read(&off).unwrap().auto_commit());
    assert!(read(&[("enable.auto.commit", "true")]).is_err());
    assert!(
        !read(&[("enable.auto.commit", "false")])
            .unwrap()
            .auto_commit()
    );
}

/// Java: ConsumerConfigTest.testInvalidGroupInstanceId, KafkaConsumerTest.testEmptyGroupId
/// Java: KafkaConsumerTest.testGroupIdWithWhitespace
/// Java: JoinGroupRequestTest.shouldAcceptValidGroupInstanceIds, JoinGroupRequestTest.shouldThrowOnInvalidGroupInstanceIds
#[test]
fn names_that_cannot_be() {
    assert!(read(&[("group.id", "")]).is_err());
    assert!(read(&[("group.id", " ")]).is_err());
    let long = "a".repeat(250);
    for id in [
        "", ".", "..", "a b", "a/b", "foo bar", "foo:bar", "foo=bar", &long,
    ] {
        assert!(
            read(&[("group.id", "g"), ("group.instance.id", id)]).is_err(),
            "{id}"
        );
    }
    for id in [
        "a.b_c-1",
        "valid",
        "INSTANCE",
        "gRoUp",
        "ar6",
        "VaL1d",
        "_0-9_.",
        "...",
        &long[..249],
    ] {
        let config = read(&[("group.id", "g"), ("group.instance.id", id)]).unwrap();
        assert_eq!(config.group_instance_id.as_deref(), Some(id));
    }
}

/// Java: ConsumerConfigTest.testProtocolConfigValidation
#[test]
fn the_protocol() {
    for (text, protocol) in [
        ("classic", GroupProtocol::Classic),
        ("CLASSIC", GroupProtocol::Classic),
        ("consumer", GroupProtocol::Consumer),
        ("Consumer", GroupProtocol::Consumer),
    ] {
        let config = read(&[("group.protocol", text)]).unwrap();
        assert_eq!(config.group_protocol, protocol);
    }
    for text in ["", "streams", "new"] {
        assert!(read(&[("group.protocol", text)]).is_err());
    }
}

/// Java: AsyncKafkaConsumerTest.testGroupRemoteAssignorInClassicProtocol
/// Java: ConsumerConfigTest.testRemoteAssignorConfig, ConsumerConfigTest.testRemoteAssignorWithClassicGroupProtocol
/// Java: ConsumerConfigTest.testUnsupportedConfigsWithConsumerGroupProtocol
#[test]
fn settings_of_the_other_protocol() {
    let remote = ("group.remote.assignor", "uniform");
    let new = ("group.protocol", "consumer");
    let config = read(&[new, remote]).unwrap();
    assert_eq!(config.group_remote_assignor.as_deref(), Some("uniform"));
    assert!(read(&[remote]).is_err());
    assert!(
        read(&[
            ("group.id", "consumerGroupA"),
            ("group.protocol", "classic"),
            remote
        ])
        .is_err()
    );
    // Even if they have the default value.
    for classic in [
        ("partition.assignment.strategy", "range"),
        ("heartbeat.interval.ms", "3000"),
        ("session.timeout.ms", "45000"),
    ] {
        let error = read(&[new, classic]).unwrap_err().to_string();
        let expected = format!("{} cannot be set when group.protocol=CONSUMER", classic.0);
        assert!(error.contains(&expected), "{error}");
    }
    let config = ConsumerConfig {
        group_protocol: GroupProtocol::Consumer,
        session_timeout: Duration::from_secs(1),
        ..ConsumerConfig::group("g")
    };
    assert!(config.check().is_err());
}

#[test]
fn assignors_have_the_names_of_java() {
    let names = "org.apache.kafka.clients.consumer.CooperativeStickyAssignor, range";
    let config = read(&[("partition.assignment.strategy", names)]).unwrap();
    let strategies = [Strategy::CooperativeSticky, Strategy::Range];
    assert_eq!(config.partition_assignment_strategy, strategies);
    assert!(read(&[("partition.assignment.strategy", "com.example.Mine")]).is_err());
}

#[test]
fn values_that_cannot_be() {
    for (name, value) in [
        ("max.poll.records", "0"),
        ("max.poll.interval.ms", "0"),
        ("fetch.min.bytes", "-1"),
        ("fetch.max.bytes", "3000000000"),
        ("check.crcs", "maybe"),
        ("isolation.level", "serializable"),
        ("no.such.setting", "1"),
    ] {
        assert!(read(&[(name, value)]).is_err(), "{name}");
    }
    let config = ConsumerConfig {
        heartbeat_interval: Duration::from_secs(45),
        ..ConsumerConfig::group("g")
    };
    assert!(config.check().is_err());
}

/// Java: AutoOffsetResetStrategyTest.testFromString, AutoOffsetResetStrategyTest.testValidator
#[test]
fn where_to_begin() {
    let parse = OffsetReset::parse;
    assert_eq!(parse("earliest").unwrap(), OffsetReset::Earliest);
    assert_eq!(parse("latest").unwrap(), OffsetReset::Latest);
    assert_eq!(parse("none").unwrap(), OffsetReset::None);
    for (text, seconds) in [
        ("PT1H", 3600.0),
        ("P1D", 86400.0),
        ("P1DT2H3M4.5S", 93784.5),
        ("pt0.001s", 0.001),
        ("PT0S", 0.0),
    ] {
        let parsed = parse(&format!("by_duration:{text}")).unwrap();
        let expected = OffsetReset::ByDuration(Duration::from_secs_f64(seconds));
        assert_eq!(parsed, expected);
    }
    for text in [
        "invalid",
        "",
        "LATEST",
        "by_duration",
        "by_duration:",
        "by_duration:invalid",
        "by_duration:-PT1H",
        "by_duration:PT-1H",
        "by_duration:P",
        "by_duration:P1DT",
        "by_duration:PT1S1H",
        "by_duration:PT1.5H",
        "by_duration:PT99999999999999999999H",
        "by_duration:PT18446744073709551615H",
    ] {
        assert!(parse(text).is_err(), "{text}");
    }
}
