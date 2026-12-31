//! The messages of the consumer protocol and `roundrobin`. The tests of the other assignors need private parts, and are
//! in `src/assignor/tests`.

use bytes::{BufMut, Bytes, BytesMut};
use kafka_client::assignor::{
    Assignment, Builtin, Cluster, Members, PartitionAssignor, Strategy, Subscription,
    TopicPartition,
};
use kafka_protocol::messages::{ConsumerProtocolAssignment, ConsumerProtocolSubscription};
use kafka_protocol::protocol::Decodable;

fn tp(topic: &str, partition: i32) -> TopicPartition {
    (topic.to_owned(), partition)
}

fn topics(names: &[&str]) -> Vec<String> {
    names.iter().map(|&n| n.to_owned()).collect()
}

fn full_subscription() -> Subscription {
    Subscription {
        topics: topics(&["foo", "bar"]),
        user_data: Some(Bytes::from_static(b"hello")),
        owned: vec![tp("foo", 0), tp("bar", 0)],
        generation: Some(1),
        rack: Some("rack-a".to_owned()),
        instance_id: None,
    }
}

fn sorted<T: Ord + Clone>(list: &[T]) -> Vec<T> {
    let mut list = list.to_vec();
    list.sort();
    list
}

/// The message with another version in front.
fn as_version(data: &Bytes, version: i16) -> Bytes {
    let mut out = BytesMut::new();
    out.put_i16(version);
    out.put_slice(&data[2..]);
    out.freeze()
}

/// Java: ConsumerProtocolTest.serializeDeserializeSubscriptionAllVersions,
/// Java: ConsumerProtocolTest.serializeDeserializeConsumerProtocolSubscriptionAllVersions
#[test]
fn subscriptions_of_all_versions() {
    let subscription = full_subscription();
    for version in 0..=3 {
        let data = subscription.encode_version(version).unwrap();
        let parsed = Subscription::decode(data.clone()).unwrap();
        let expected = Subscription {
            topics: sorted(&subscription.topics),
            owned: if version >= 1 {
                sorted(&subscription.owned)
            } else {
                Vec::new()
            },
            generation: (version >= 2).then_some(1),
            rack: (version >= 3).then(|| "rack-a".to_owned()),
            ..subscription.clone()
        };
        assert_eq!(parsed, expected);

        let mut body = data.slice(2..);
        let message = ConsumerProtocolSubscription::decode(&mut body, version).unwrap();
        let owned: Vec<(&str, &[i32])> = message
            .owned_partitions
            .iter()
            .map(|t| (t.topic.0.as_str(), t.partitions.as_slice()))
            .collect();
        if version >= 1 {
            assert_eq!(owned, [("bar", &[0][..]), ("foo", &[0][..])]);
        } else {
            assert!(owned.is_empty());
        }
        assert_eq!(message.generation_id, if version >= 2 { 1 } else { -1 });
        assert_eq!(message.rack_id.is_some(), version >= 3);
    }
}

/// Java: ConsumerProtocolTest.serializeDeserializeMetadata,
/// Java: ConsumerProtocolTest.serializeDeserializeMetadataAndGroupInstanceId,
/// Java: ConsumerProtocolTest.serializeDeserializeNullSubscriptionUserData
#[test]
fn subscriptions_with_and_without_user_data() {
    for user_data in [Some(Bytes::new()), None] {
        let subscription = Subscription {
            topics: topics(&["foo", "bar"]),
            user_data: user_data.clone(),
            ..Default::default()
        };
        let parsed = Subscription::decode(subscription.encode().unwrap()).unwrap();
        assert_eq!(parsed.topics, topics(&["bar", "foo"]));
        assert_eq!(parsed.user_data, user_data);
        assert_eq!(parsed.instance_id, None);
        assert_eq!(parsed.generation, None);
        assert_eq!(parsed.rack, None);
    }
}

/// Java: ConsumerProtocolTest.serializeSubscriptionShouldOrderTopics,
/// Java: ConsumerProtocolTest.serializeSubscriptionShouldOrderOwnedPartitions
#[test]
fn a_subscription_is_written_in_order() {
    let encode = |names: &[&str], owned: &[TopicPartition]| {
        Subscription {
            topics: topics(names),
            owned: owned.to_vec(),
            ..Default::default()
        }
        .encode()
        .unwrap()
    };
    let (tp1, tp2) = (tp("foo", 1), tp("bar", 2));
    let first = encode(&["foo", "bar"], &[tp1.clone(), tp2.clone()]);
    assert_eq!(first, encode(&["bar", "foo"], &[tp1.clone(), tp2.clone()]));
    assert_eq!(first, encode(&["foo", "bar"], &[tp2, tp1]));
}

/// Java: ConsumerProtocolTest.deserializeOldSubscriptionVersion,
/// Java: ConsumerProtocolTest.deserializeNewSubscriptionWithOldVersion
#[test]
fn old_readers_and_old_writers() {
    let plain = Subscription {
        topics: topics(&["foo", "bar"]),
        ..Default::default()
    };
    let expected = Subscription {
        topics: topics(&["bar", "foo"]),
        ..Default::default()
    };
    let parsed = Subscription::decode(plain.encode_version(0).unwrap()).unwrap();
    assert_eq!(parsed, expected);

    // A reader that only knows version 0 ignores what follows.
    for (generation, rack) in [(Some(1), Some("rack-a".to_owned())), (None, None)] {
        let newer = Subscription {
            owned: vec![tp("bar", 2)],
            generation,
            rack,
            ..plain.clone()
        };
        let data = as_version(&newer.encode().unwrap(), 0);
        assert_eq!(Subscription::decode(data).unwrap(), expected);
    }
}

/// Java: ConsumerProtocolTest.deserializeFutureSubscriptionVersion
#[test]
fn a_subscription_of_a_later_version() {
    let subscription = Subscription {
        topics: topics(&["topic"]),
        user_data: Some(Bytes::new()),
        owned: vec![tp("bar", 2)],
        generation: Some(1),
        rack: Some("rack-a".to_owned()),
        instance_id: None,
    };
    let mut data = BytesMut::from(&as_version(&subscription.encode().unwrap(), 100)[..]);
    // A field that we do not know.
    data.put_i16(3);
    data.put_slice(b"bar");
    assert_eq!(Subscription::decode(data.freeze()).unwrap(), subscription);
}

/// Java: ConsumerProtocolTest.serializeDeserializeAssignmentAllVersions,
/// Java: ConsumerProtocolTest.serializeDeserializeConsumerProtocolAssignmentAllVersions,
/// Java: ConsumerProtocolTest.serializeDeserializeAssignment, ConsumerProtocolTest.deserializeNullAssignmentUserData
#[test]
fn assignments_of_all_versions() {
    for user_data in [Some(Bytes::from_static(b"hello")), Some(Bytes::new()), None] {
        let assignment = Assignment {
            partitions: vec![tp("foo", 1), tp("bar", 2), tp("foo", 0)],
            user_data,
        };
        for version in 0..=3 {
            let data = assignment.encode_version(version).unwrap();
            let parsed = Assignment::decode(data.clone()).unwrap();
            // Grouped by topic, in the order in which the topics appear.
            assert_eq!(
                parsed.partitions,
                [tp("foo", 1), tp("foo", 0), tp("bar", 2)]
            );
            assert_eq!(parsed.user_data, assignment.user_data);

            let mut body = data.slice(2..);
            let message = ConsumerProtocolAssignment::decode(&mut body, version).unwrap();
            assert_eq!(message.assigned_partitions.len(), 2);
        }
    }
}

/// Java: ConsumerProtocolTest.deserializeFutureAssignmentVersion
#[test]
fn an_assignment_of_a_later_version() {
    let assignment = Assignment {
        partitions: vec![tp("foo", 1)],
        user_data: Some(Bytes::new()),
    };
    let mut data = BytesMut::from(&as_version(&assignment.encode().unwrap(), 100)[..]);
    data.put_i16(3);
    data.put_slice(b"bar");
    assert_eq!(Assignment::decode(data.freeze()).unwrap(), assignment);
}

#[test]
fn malformed_messages_are_errors() {
    let data = full_subscription().encode().unwrap();
    for length in 0..data.len() {
        assert!(
            Subscription::decode(data.slice(..length)).is_err(),
            "{length}"
        );
    }
    let assignment = Assignment {
        partitions: vec![tp("foo", 1)],
        user_data: None,
    };
    let data = assignment.encode().unwrap();
    for length in 0..data.len() {
        assert!(
            Assignment::decode(data.slice(..length)).is_err(),
            "{length}"
        );
    }

    // A version below 0.
    assert!(Subscription::decode(as_version(&data, -1)).is_err());
    assert!(Assignment::decode(as_version(&data, -1)).is_err());
    assert!(full_subscription().encode_version(-1).is_err());
    // Lengths that nothing can hold, and lists and names that must be there.
    for data in [
        &[0, 3, 0x7f, 0xff, 0xff, 0xff][..],
        &[0, 3, 0xff, 0xff, 0xff, 0xff],
        &[0, 3, 0, 0, 0, 1, 0x7f, 0xff],
        &[0, 3, 0, 0, 0, 1, 0xff, 0xff],
    ] {
        assert!(
            Subscription::decode(Bytes::copy_from_slice(data)).is_err(),
            "{data:?}"
        );
        assert!(
            Assignment::decode(Bytes::copy_from_slice(data)).is_err(),
            "{data:?}"
        );
    }
}

/// Newer versions than the newest one are written as that one, as in Java.
#[test]
fn a_later_version_cannot_be_written() {
    let subscription = full_subscription();
    assert_eq!(
        subscription.encode_version(9).unwrap(),
        subscription.encode().unwrap()
    );
}

fn cluster(partitions: &[(&str, usize)]) -> Cluster {
    partitions
        .iter()
        .map(|&(t, n)| (t.to_owned(), vec![Vec::new(); n]))
        .collect()
}

/// Members by ID, instance ID and topics.
fn members(list: &[(&str, Option<&str>, &[&str])]) -> Members {
    list.iter()
        .map(|&(id, instance, subscribed)| {
            let subscription = Subscription {
                topics: topics(subscribed),
                instance_id: instance.map(str::to_owned),
                ..Default::default()
            };
            (id.to_owned(), subscription)
        })
        .collect()
}

#[track_caller]
fn check(cluster: &Cluster, members: &Members, expected: &[(&str, &[(&str, i32)])]) {
    let assignment = Builtin::new(Strategy::RoundRobin).assign(cluster, members);
    let actual: Vec<(&str, Vec<(&str, i32)>)> = assignment
        .iter()
        .map(|(id, a)| {
            let partitions = a.partitions.iter().map(|(t, p)| (t.as_str(), *p)).collect();
            (id.as_str(), partitions)
        })
        .collect();
    let expected: Vec<(&str, Vec<(&str, i32)>)> = expected
        .iter()
        .map(|&(id, partitions)| (id, partitions.to_vec()))
        .collect();
    assert_eq!(actual, expected);
}

/// Java: RoundRobinAssignorTest.testOneConsumerNoTopic, RoundRobinAssignorTest.testOneConsumerNonexistentTopic,
/// Java: RoundRobinAssignorTest.testOneConsumerOneTopic, RoundRobinAssignorTest.testOnlyAssignsPartitionsFromSubscribedTopics,
/// Java: RoundRobinAssignorTest.testOneConsumerMultipleTopics
#[test]
fn round_robin_for_one() {
    let all: &[(&str, i32)] = &[("topic", 0), ("topic", 1), ("topic", 2)];
    check(
        &cluster(&[]),
        &members(&[("consumer", None, &[])]),
        &[("consumer", &[])],
    );
    let one = members(&[("consumer", None, &["topic"])]);
    check(&cluster(&[]), &one, &[("consumer", &[])]);
    check(&cluster(&[("topic", 3)]), &one, &[("consumer", all)]);
    check(
        &cluster(&[("topic", 3), ("other", 3)]),
        &one,
        &[("consumer", all)],
    );
    check(
        &cluster(&[("topic1", 1), ("topic2", 2)]),
        &members(&[("consumer", None, &["topic1", "topic2"])]),
        &[("consumer", &[("topic1", 0), ("topic2", 0), ("topic2", 1)])],
    );
}

/// Java: RoundRobinAssignorTest.testTwoConsumersOneTopicOnePartition,
/// Java: RoundRobinAssignorTest.testTwoConsumersOneTopicTwoPartitions, RoundRobinAssignorTest.testMultipleConsumersMixedTopics
#[test]
fn round_robin_for_several() {
    let two = members(&[
        ("consumer1", None, &["topic"]),
        ("consumer2", None, &["topic"]),
    ]);
    check(
        &cluster(&[("topic", 1)]),
        &two,
        &[("consumer1", &[("topic", 0)]), ("consumer2", &[])],
    );
    check(
        &cluster(&[("topic", 2)]),
        &two,
        &[
            ("consumer1", &[("topic", 0)]),
            ("consumer2", &[("topic", 1)]),
        ],
    );
    check(
        &cluster(&[("topic1", 3), ("topic2", 2)]),
        &members(&[
            ("consumer1", None, &["topic1"]),
            ("consumer2", None, &["topic1", "topic2"]),
            ("consumer3", None, &["topic1"]),
        ]),
        &[
            ("consumer1", &[("topic1", 0)]),
            ("consumer2", &[("topic1", 1), ("topic2", 0), ("topic2", 1)]),
            ("consumer3", &[("topic1", 2)]),
        ],
    );
}

/// Java: RoundRobinAssignorTest.testTwoDynamicConsumersTwoTopicsSixPartitions,
/// Java: RoundRobinAssignorTest.testTwoStaticConsumersTwoTopicsSixPartitions,
/// Java: RoundRobinAssignorTest.testOneStaticConsumerAndOneDynamicConsumerTwoTopicsSixPartitions
#[test]
fn round_robin_orders_static_members_first() {
    let cluster = cluster(&[("topic1", 3), ("topic2", 3)]);
    let both: &[&str] = &["topic1", "topic2"];
    let first: &[(&str, i32)] = &[("topic1", 0), ("topic1", 2), ("topic2", 1)];
    let second: &[(&str, i32)] = &[("topic1", 1), ("topic2", 0), ("topic2", 2)];
    check(
        &cluster,
        &members(&[("consumer1", None, both), ("consumer2", None, both)]),
        &[("consumer1", first), ("consumer2", second)],
    );
    for instance in [Some("instance2"), None] {
        check(
            &cluster,
            &members(&[
                ("consumer-b", Some("instance1"), both),
                ("consumer-a", instance, both),
            ]),
            &[("consumer-a", second), ("consumer-b", first)],
        );
    }
}

/// Java: RoundRobinAssignorTest.testStaticMemberRoundRobinAssignmentPersistent
#[test]
fn round_robin_keeps_static_members() {
    let cluster = cluster(&[("topic1", 3), ("topic2", 3)]);
    let both: &[&str] = &["topic1", "topic2"];
    for dynamic in ["consumer4", "consumer5"] {
        let members = members(&[
            ("consumer1", Some("instance1"), both),
            ("consumer2", Some("instance2"), both),
            ("consumer3", Some("instance3"), both),
            (dynamic, None, both),
        ]);
        check(
            &cluster,
            &members,
            &[
                ("consumer1", &[("topic1", 0), ("topic2", 1)]),
                ("consumer2", &[("topic1", 1), ("topic2", 2)]),
                ("consumer3", &[("topic1", 2)]),
                (dynamic, &[("topic2", 0)]),
            ],
        );
    }
}

/// Java: RoundRobinAssignorTest.testStaticMemberRoundRobinAssignmentPersistentAfterMemberIdChanges
#[test]
fn round_robin_keeps_static_members_under_new_ids() {
    let cluster = cluster(&[("topic1", 5), ("topic2", 5)]);
    let both: &[&str] = &["topic1", "topic2"];
    let first: &[(&str, i32)] = &[("topic1", 0), ("topic1", 3), ("topic2", 1), ("topic2", 4)];
    let second: &[(&str, i32)] = &[("topic1", 1), ("topic1", 4), ("topic2", 2)];
    let third: &[(&str, i32)] = &[("topic1", 2), ("topic2", 0), ("topic2", 3)];
    check(
        &cluster,
        &members(&[
            ("consumer1", Some("instance1"), both),
            ("consumer2", Some("instance2"), both),
            ("consumer3", Some("instance3"), both),
        ]),
        &[
            ("consumer1", first),
            ("consumer2", second),
            ("consumer3", third),
        ],
    );
    check(
        &cluster,
        &members(&[
            ("consumer1", Some("instance1"), both),
            ("consumer4", Some("instance3"), both),
            ("consumer5", Some("instance2"), both),
        ]),
        &[
            ("consumer1", first),
            ("consumer4", third),
            ("consumer5", second),
        ],
    );
}
