use super::*;

/// The fixture of `RangeAssignorTest`.
struct Range {
    assignor: Builtin,
    replicas: usize,
    broker_racks: usize,
    consumer_rack: bool,
}

impl Range {
    fn new(config: RackConfig) -> Self {
        Self::with_brokers(config, 3)
    }

    fn with_brokers(config: RackConfig, replicas: usize) -> Self {
        let mut assignor = Builtin::new(Strategy::Range);
        assignor.prefer_rack_aware = true;
        Self {
            assignor,
            replicas,
            broker_racks: if config == RackConfig::NoBrokers {
                0
            } else {
                replicas
            },
            consumer_rack: config != RackConfig::NoConsumers,
        }
    }

    fn cluster(&self, partitions: &[(&str, usize)]) -> Cluster {
        partitions
            .iter()
            .map(|&(t, n)| {
                (
                    t.to_owned(),
                    partition_racks(n, self.replicas, self.broker_racks, 0),
                )
            })
            .collect()
    }

    fn subscription(&self, subscribed: &[&str], index: usize) -> Subscription {
        let n = if self.broker_racks > 0 {
            self.broker_racks
        } else {
            ALL_RACKS.len()
        };
        Subscription {
            topics: topics(subscribed),
            rack: self.consumer_rack.then(|| ALL_RACKS[index % n].to_owned()),
            ..Default::default()
        }
    }

    /// Group by ID, instance ID and topics.
    fn members(&self, list: &[(&str, Option<&str>, &[&str])]) -> Group {
        list.iter()
            .enumerate()
            .map(|(i, &(id, instance, subscribed))| {
                let mut subscription = self.subscription(subscribed, i);
                subscription.instance_id = instance.map(str::to_owned);
                (id.to_owned(), subscription)
            })
            .collect()
    }

    /// Compares sets, as `assertAssignment` does.
    fn check(&mut self, cluster: &Cluster, members: &Group, expected: &[(&str, &str)]) {
        let actual = run(&mut self.assignor, cluster, members);
        assert_eq!(actual.len(), expected.len());
        for ((id, partitions), (expected_id, expected)) in actual.iter().zip(expected) {
            assert_eq!(id, expected_id);
            assert_eq!(set(partitions), set(&parse(expected)), "{id}: {actual:?}");
        }
    }
}

/// Java: RangeAssignorTest.testOneConsumerNoTopic, RangeAssignorTest.testOneConsumerNonexistentTopic,
/// Java: RangeAssignorTest.testOneConsumerOneTopic, RangeAssignorTest.testOnlyAssignsPartitionsFromSubscribedTopics,
/// Java: RangeAssignorTest.testOneConsumerMultipleTopics
#[test]
fn one_consumer() {
    for config in RACK_CONFIGS {
        let mut t = Range::new(config);
        let members = t.members(&[("consumer1", None, &[])]);
        t.check(&Cluster::new(), &members, &[("consumer1", "")]);

        let members = t.members(&[("consumer1", None, &["topic1"])]);
        t.check(&Cluster::new(), &members, &[("consumer1", "")]);

        let cluster = t.cluster(&[("topic1", 3)]);
        t.check(
            &cluster,
            &members,
            &[("consumer1", "topic1-0, topic1-1, topic1-2")],
        );

        let cluster = t.cluster(&[("topic1", 3), ("other", 3)]);
        t.check(
            &cluster,
            &members,
            &[("consumer1", "topic1-0, topic1-1, topic1-2")],
        );

        let cluster = t.cluster(&[("topic1", 1), ("topic2", 2)]);
        let members = t.members(&[("consumer1", None, &["topic1", "topic2"])]);
        t.check(
            &cluster,
            &members,
            &[("consumer1", "topic1-0, topic2-0, topic2-1")],
        );
    }
}

/// Java: RangeAssignorTest.testTwoConsumersOneTopicOnePartition, RangeAssignorTest.testTwoConsumersOneTopicTwoPartitions,
/// Java: RangeAssignorTest.testMultipleConsumersMixedTopics, RangeAssignorTest.testTwoConsumersTwoTopicsSixPartitions
#[test]
fn several_consumers() {
    for config in RACK_CONFIGS {
        let mut t = Range::new(config);
        let two = t.members(&[
            ("consumer1", None, &["topic1"]),
            ("consumer2", None, &["topic1"]),
        ]);
        let cluster = t.cluster(&[("topic1", 1)]);
        t.check(
            &cluster,
            &two,
            &[("consumer1", "topic1-0"), ("consumer2", "")],
        );
        let cluster = t.cluster(&[("topic1", 2)]);
        t.check(
            &cluster,
            &two,
            &[("consumer1", "topic1-0"), ("consumer2", "topic1-1")],
        );

        let cluster = t.cluster(&[("topic1", 3), ("topic2", 2)]);
        let members = t.members(&[
            ("consumer1", None, &["topic1"]),
            ("consumer2", None, &["topic1", "topic2"]),
            ("consumer3", None, &["topic1"]),
        ]);
        t.check(
            &cluster,
            &members,
            &[
                ("consumer1", "topic1-0"),
                ("consumer2", "topic1-1, topic2-0, topic2-1"),
                ("consumer3", "topic1-2"),
            ],
        );

        let cluster = t.cluster(&[("topic1", 3), ("topic2", 3)]);
        let members = t.members(&[
            ("consumer1", None, &["topic1", "topic2"]),
            ("consumer2", None, &["topic1", "topic2"]),
        ]);
        t.check(
            &cluster,
            &members,
            &[
                ("consumer1", "topic1-0, topic1-1, topic2-0, topic2-1"),
                ("consumer2", "topic1-2, topic2-2"),
            ],
        );
    }
}

/// Java: RangeAssignorTest.testTwoStaticConsumersTwoTopicsSixPartitions,
/// Java: RangeAssignorTest.testOneStaticConsumerAndOneDynamicConsumerTwoTopicsSixPartitions
#[test]
fn instance_ids_order_before_member_ids() {
    for config in RACK_CONFIGS {
        let mut t = Range::new(config);
        let cluster = t.cluster(&[("topic1", 3), ("topic2", 3)]);
        let both: &[&str] = &["topic1", "topic2"];
        for second in [Some("instance2"), None] {
            // The rack goes with the position, so `consumer-b` comes first here, as in Java.
            let members = t.members(&[
                ("consumer-b", Some("instance1"), both),
                ("consumer-a", second, both),
            ]);
            t.check(
                &cluster,
                &members,
                &[
                    ("consumer-a", "topic1-2, topic2-2"),
                    ("consumer-b", "topic1-0, topic1-1, topic2-0, topic2-1"),
                ],
            );
        }
    }
}

/// Java: RangeAssignorTest.testStaticMemberRangeAssignmentPersistent
#[test]
fn static_members_keep_their_ranges() {
    for config in RACK_CONFIGS {
        let mut t = Range::with_brokers(config, 5);
        let cluster = t.cluster(&[("topic1", 5), ("topic2", 4)]);
        let both: &[&str] = &["topic1", "topic2"];
        let mut members = t.members(&[
            ("consumer1", Some("instance1"), both),
            ("consumer2", Some("instance2"), both),
            ("consumer3", Some("instance3"), both),
            ("consumer4", None, both),
        ]);
        let expected = [
            ("consumer1", "topic1-0, topic1-1, topic2-0"),
            ("consumer2", "topic1-2, topic2-1"),
            ("consumer3", "topic1-3, topic2-2"),
            ("consumer4", "topic1-4, topic2-3"),
        ];
        t.check(&cluster, &members, &expected);

        // Another dynamic member instead of the old one.
        members.remove("consumer4");
        members.insert("consumer5".to_owned(), t.subscription(both, 4));
        let mut expected = expected;
        expected[3].0 = "consumer5";
        t.check(&cluster, &members, &expected);
    }
}

/// Java: RangeAssignorTest.testStaticMemberRangeAssignmentPersistentAfterMemberIdChanges,
/// Java: RangeAssignorTest.testRackAwareStaticMemberRangeAssignmentPersistentAfterMemberIdChanges
#[test]
fn static_members_keep_their_ranges_under_new_ids() {
    let both: &[&str] = &["topic1", "topic2"];
    let three: [(&str, Option<&str>, &[&str]); 3] = [
        ("consumer1", Some("instance1"), both),
        ("consumer2", Some("instance2"), both),
        ("consumer3", Some("instance3"), both),
    ];
    let rename = |members: &mut Group| {
        for (old, new) in [("consumer3", "consumer4"), ("consumer2", "consumer5")] {
            let subscription = members.remove(old).unwrap();
            members.insert(new.to_owned(), subscription);
        }
    };
    for config in RACK_CONFIGS {
        let mut t = Range::new(config);
        let cluster = t.cluster(&[("topic1", 5), ("topic2", 5)]);
        let mut members = t.members(&three);
        let first = "topic1-0, topic1-1, topic2-0, topic2-1";
        let second = "topic1-2, topic1-3, topic2-2, topic2-3";
        let third = "topic1-4, topic2-4";
        t.check(
            &cluster,
            &members,
            &[
                ("consumer1", first),
                ("consumer2", second),
                ("consumer3", third),
            ],
        );
        rename(&mut members);
        t.check(
            &cluster,
            &members,
            &[
                ("consumer1", first),
                ("consumer4", third),
                ("consumer5", second),
            ],
        );
    }

    let mut t = Range::new(RackConfig::Both);
    let cluster: Cluster = ["topic1", "topic2"]
        .map(|name| (name.to_owned(), partition_racks(5, 2, 3, 0)))
        .into();
    let mut members = t.members(&three);
    let first = "topic1-0, topic1-2, topic2-0, topic2-2";
    let second = "topic1-1, topic1-3, topic2-1, topic2-3";
    let third = "topic1-4, topic2-4";
    t.check(
        &cluster,
        &members,
        &[
            ("consumer1", first),
            ("consumer2", second),
            ("consumer3", third),
        ],
    );
    rename(&mut members);
    t.check(
        &cluster,
        &members,
        &[
            ("consumer1", first),
            ("consumer4", third),
            ("consumer5", second),
        ],
    );
}

/// The assignor of the rack tests, and what `verifyNonRackAwareAssignment` checks: racks that cannot make a difference
/// do not.
struct Racked {
    assignor: Builtin,
    topics: &'static [(&'static str, usize)],
    consumer_topics: &'static [&'static [&'static str]],
}

impl Racked {
    fn new(
        topics: &'static [(&'static str, usize)],
        consumer_topics: &'static [&'static [&'static str]],
    ) -> Self {
        Self {
            assignor: Builtin::new(Strategy::Range),
            topics,
            consumer_topics,
        }
    }

    fn check(
        &mut self,
        replicas: usize,
        brokers: &[Option<&str>],
        consumers: &[Option<&str>],
        expected: &[&str],
        mismatches: Option<usize>,
    ) {
        verify_rack_assignment(
            &mut self.assignor,
            self.topics,
            replicas,
            brokers,
            consumers,
            self.consumer_topics,
            &[],
            expected,
            mismatches,
        );
    }

    fn without_racks(&mut self, expected: &[&str]) {
        let r3 = racks(3);
        self.check(3, &[None; 3], &r3, expected, None);
        self.check(3, &r3, &[None; 3], expected, None);
        self.check(3, &r3, &r3, expected, Some(0));
        self.check(4, &racks(4), &r3, expected, Some(0));
        self.check(3, &r3, &[Some("d"), Some("e"), Some("f")], expected, None);
        self.check(3, &r3, &[None, Some("e"), Some("f")], expected, None);
        self.assignor.prefer_rack_aware = true;
        self.check(3, &r3, &r3, expected, Some(0));
        self.assignor.prefer_rack_aware = false;
    }
}

const ALL3: &[&str] = &["t1", "t2", "t3"];
const NOT_T2: &[&str] = &["t1", "t3"];

/// Java: RangeAssignorTest.testRackAwareAssignmentWithUniformSubscription
#[test]
fn ranges_with_racks() {
    let mut t = Racked::new(&[("t1", 6), ("t2", 7), ("t3", 2)], &[ALL3, ALL3, ALL3]);
    t.without_racks(&[
        "t1-0, t1-1, t2-0, t2-1, t2-2, t3-0",
        "t1-2, t1-3, t2-3, t2-4, t3-1",
        "t1-4, t1-5, t2-5, t2-6",
    ]);
    let r3 = racks(3);
    t.check(
        1,
        &r3,
        &r3,
        &[
            "t1-0, t1-3, t2-0, t2-3, t2-6",
            "t1-1, t1-4, t2-1, t2-4, t3-0",
            "t1-2, t1-5, t2-2, t2-5, t3-1",
        ],
        Some(0),
    );
    t.check(
        2,
        &r3,
        &r3,
        &[
            "t1-0, t1-2, t2-0, t2-2, t2-3, t3-1",
            "t1-1, t1-3, t2-1, t2-4, t3-0",
            "t1-4, t1-5, t2-5, t2-6",
        ],
        Some(1),
    );
    // One consumer is in a rack without brokers.
    t.check(
        3,
        &racks(2),
        &r3,
        &[
            "t1-0, t1-1, t2-0, t2-1, t2-2, t3-0",
            "t1-2, t1-3, t2-3, t2-4, t3-1",
            "t1-4, t1-5, t2-5, t2-6",
        ],
        Some(4),
    );
}

/// Java: RangeAssignorTest.testRackAwareAssignmentWithNonEqualSubscription
#[test]
fn ranges_with_racks_and_different_subscriptions() {
    let mut t = Racked::new(&[("t1", 6), ("t2", 7), ("t3", 2)], &[ALL3, ALL3, NOT_T2]);
    t.without_racks(&[
        "t1-0, t1-1, t2-0, t2-1, t2-2, t2-3, t3-0",
        "t1-2, t1-3, t2-4, t2-5, t2-6, t3-1",
        "t1-4, t1-5",
    ]);
    let r3 = racks(3);
    t.check(
        1,
        &r3,
        &r3,
        &[
            "t1-0, t1-3, t2-0, t2-2, t2-3, t2-6",
            "t1-1, t1-4, t2-1, t2-4, t2-5, t3-0",
            "t1-2, t1-5, t3-1",
        ],
        Some(2),
    );
    t.check(
        2,
        &r3,
        &r3,
        &[
            "t1-0, t1-2, t2-0, t2-2, t2-3, t2-5, t3-1",
            "t1-1, t1-3, t2-1, t2-4, t2-6, t3-0",
            "t1-4, t1-5",
        ],
        Some(0),
    );
    t.check(
        3,
        &racks(2),
        &r3,
        &[
            "t1-0, t1-1, t2-0, t2-1, t2-2, t2-3, t3-0",
            "t1-2, t1-3, t2-4, t2-5, t2-6, t3-1",
            "t1-4, t1-5",
        ],
        Some(2),
    );
}

/// Java: RangeAssignorTest.testRackAwareAssignmentWithUniformPartitions
#[test]
fn co_partitioning_comes_before_racks() {
    let mut t = Racked::new(&[("t1", 5), ("t2", 5), ("t3", 5)], &[ALL3, ALL3, ALL3]);
    let expected: &[&str] = &[
        "t1-0, t1-1, t2-0, t2-1, t3-0, t3-1",
        "t1-2, t1-3, t2-2, t2-3, t3-2, t3-3",
        "t1-4, t2-4, t3-4",
    ];
    t.without_racks(expected);
    let r3 = racks(3);
    t.check(1, &r3, &r3, expected, Some(10));
    t.check(2, &r3, &r3, expected, Some(5));
    t.check(3, &racks(2), &r3, expected, Some(3));
}

/// Java: RangeAssignorTest.testRackAwareAssignmentWithUniformPartitionsNonEqualSubscription
#[test]
fn co_partitioned_topics_with_the_same_consumers_stay_together() {
    let mut t = Racked::new(&[("t1", 5), ("t2", 5), ("t3", 5)], &[ALL3, ALL3, NOT_T2]);
    t.without_racks(&[
        "t1-0, t1-1, t2-0, t2-1, t2-2, t3-0, t3-1",
        "t1-2, t1-3, t2-3, t2-4, t3-2, t3-3",
        "t1-4, t3-4",
    ]);
    let r3 = racks(3);
    t.check(
        1,
        &r3,
        &r3,
        &[
            "t1-0, t1-1, t2-0, t2-1, t2-4, t3-0, t3-1",
            "t1-2, t1-3, t2-2, t2-3, t3-2, t3-3",
            "t1-4, t3-4",
        ],
        Some(9),
    );
    t.check(
        2,
        &r3,
        &r3,
        &[
            "t1-2, t2-0, t2-1, t2-3, t3-2",
            "t1-0, t1-3, t2-2, t2-4, t3-0, t3-3",
            "t1-1, t1-4, t3-1, t3-4",
        ],
        Some(0),
    );
    t.check(
        3,
        &racks(2),
        &r3,
        &[
            "t1-0, t1-1, t2-0, t2-1, t2-2, t3-0, t3-1",
            "t1-2, t1-3, t2-3, t2-4, t3-2, t3-3",
            "t1-4, t3-4",
        ],
        Some(2),
    );
}

/// Java: RangeAssignorTest.testRackAwareAssignmentWithCoPartitioning
#[test]
fn ranges_of_co_partitioned_topics() {
    let four: &[(&str, usize)] = &[("t1", 6), ("t2", 6), ("t3", 2), ("t4", 2)];
    let consumers = [Some("a"), Some("b"), Some("b"), Some("a")];
    let mut t = Racked::new(
        four,
        &[&["t1", "t2"], &["t1", "t2"], &["t3", "t4"], &["t3", "t4"]],
    );
    let expected: &[&str] = &[
        "t1-0, t1-1, t1-2, t2-0, t2-1, t2-2",
        "t1-3, t1-4, t1-5, t2-3, t2-4, t2-5",
        "t3-0, t4-0",
        "t3-1, t4-1",
    ];
    t.check(3, &racks(2), &consumers, expected, None);
    t.check(2, &racks(2), &consumers, expected, Some(0));
    t.check(
        1,
        &racks(2),
        &consumers,
        &[
            "t1-0, t1-2, t1-4, t2-0, t2-2, t2-4",
            "t1-1, t1-3, t1-5, t2-1, t2-3, t2-5",
            "t3-1, t4-1",
            "t3-0, t4-0",
        ],
        Some(0),
    );

    const ALL4: &[&str] = &["t1", "t2", "t3", "t4"];
    let mut t = Racked::new(four, &[ALL4, ALL4, ALL4, ALL4]);
    let expected: &[&str] = &[
        "t1-0, t1-1, t2-0, t2-1, t3-0, t4-0",
        "t1-2, t1-3, t2-2, t2-3, t3-1, t4-1",
        "t1-4, t2-4",
        "t1-5, t2-5",
    ];
    t.check(3, &racks(2), &consumers, expected, None);
    t.check(2, &racks(2), &consumers, expected, Some(0));
    t.check(
        1,
        &racks(2),
        &consumers,
        &[
            "t1-0, t1-2, t2-0, t2-2, t3-0, t4-0",
            "t1-1, t1-3, t2-1, t2-3, t3-1, t4-1",
            "t1-5, t2-5",
            "t1-4, t2-4",
        ],
        Some(0),
    );
    t.check(
        1,
        &racks(3),
        &consumers,
        &[
            "t1-0, t1-3, t2-0, t2-3, t3-0, t4-0",
            "t1-1, t1-4, t2-1, t2-4, t3-1, t4-1",
            "t1-2, t2-2",
            "t1-5, t2-5",
        ],
        Some(6),
    );
}

/// Java: RangeAssignorTest.testCoPartitionedAssignmentWithSameSubscription
#[test]
fn co_partitioned_topics_of_different_sizes() {
    const NINE: &[&str] = &["t1", "t2", "t3", "t4", "t5", "t6", "t7", "t8", "t9"];
    let mut t = Racked::new(
        &[
            ("t1", 6),
            ("t2", 6),
            ("t3", 2),
            ("t4", 2),
            ("t5", 4),
            ("t6", 4),
        ],
        &[NINE, NINE, NINE],
    );
    let r3 = racks(3);
    let expected: &[&str] = &[
        "t1-0, t1-1, t2-0, t2-1, t3-0, t4-0, t5-0, t5-1, t6-0, t6-1",
        "t1-2, t1-3, t2-2, t2-3, t3-1, t4-1, t5-2, t6-2",
        "t1-4, t1-5, t2-4, t2-5, t5-3, t6-3",
    ];
    t.check(3, &[None; 3], &r3, expected, None);
    t.assignor.prefer_rack_aware = true;
    t.check(3, &r3, &r3, expected, Some(0));
    t.check(
        2,
        &r3,
        &r3,
        &[
            "t1-0, t1-2, t2-0, t2-2, t3-0, t4-0, t5-1, t6-1",
            "t1-1, t1-3, t2-1, t2-3, t3-1, t4-1, t5-2, t6-2",
            "t1-4, t1-5, t2-4, t2-5, t5-0, t5-3, t6-0, t6-3",
        ],
        Some(0),
    );
}
