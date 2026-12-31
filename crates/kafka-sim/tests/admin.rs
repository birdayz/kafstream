//! The admin client against the simulated Kafka, also while the cluster moves, and against real brokers.

use std::sync::Arc;
use std::time::Duration;

use kafka_client::admin::{Admin, NewTopic, OffsetSpec};
use kafka_client::compression::KafkaCompression;
use kafka_client::producer::Producer;
use kafka_client::records::BatchBuilder;
use kafka_client::{Client, Security, TopicPartition};
use kafka_protocol::error::ResponseError;
use kafka_sim::conformance::Env;
use kafka_sim::network::Wire;
use kafka_sim::{Cluster, Host, Sim};

async fn client(env: &Env) -> Client {
    let network = env.network.clone();
    let client = Client::connect_on(network, &env.brokers, "admin", Security::default()).await;
    client.expect("can connect")
}

fn tp(topic: &str, partition: i32) -> TopicPartition {
    (topic.to_string(), partition)
}

async fn produce(client: &Client, id: &str, topic: &str, records: usize) -> Producer {
    let timeout = Duration::from_secs(60);
    let producer = Producer::transactional(client.clone(), id, timeout, KafkaCompression::Lz4);
    let mut producer = producer.await.unwrap();
    let topic: Arc<str> = topic.into();
    let mut batch = BatchBuilder::default();
    for i in 0..records {
        batch.push(1_700_000_000_000 + i as i64, Some(b"key"), Some(b"value"));
    }
    producer.send([(&topic, 0, &mut batch)]).await.unwrap();
    producer.flush().await.unwrap();
    producer
}

/// What the simulated Kafka has of the admin requests. Returns what each call has said.
async fn basics(env: &Env, topic: &str) -> Vec<String> {
    let client = client(env).await;
    let admin = Admin::new(client.clone());
    let mut said = Vec::new();
    let created = admin.create_topics([NewTopic::new(topic, 3, 1)]).await;
    let created = created.unwrap().remove(topic).unwrap().unwrap();
    let again = admin.create_topics([NewTopic::new(topic, 3, 1)]).await;
    let again = again.unwrap().remove(topic).unwrap().unwrap_err();
    // The first one may have been sent twice.
    assert_eq!(again.code(), Some(ResponseError::TopicAlreadyExists));

    // A real broker answers from what it has learned so far, and so does Java's admin client.
    let listed = loop {
        let listed = admin.list_topics().await.unwrap();
        if listed.contains_key(topic) {
            break listed;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(listed[topic].id, created.id);
    let described = admin.describe_topics([topic]).await.unwrap();
    let partitions = &described[topic].as_ref().unwrap().partitions;
    assert_eq!(partitions.len(), 3);
    let cluster = admin.describe_cluster().await.unwrap();
    said.push(format!("{} brokers", cluster.nodes.len()));

    let id = format!("producer-{topic}");
    let mut producer = produce(&client, &id, topic, 10).await;
    let group = format!("group-{topic}");
    producer.commit(&group, &[]).await.unwrap();

    let partitions = [
        (tp(topic, 0), OffsetSpec::Latest),
        (tp(topic, 1), OffsetSpec::Latest),
    ];
    let ends = admin.list_offsets(partitions).await.unwrap();
    // Ten records, and the markers that the broker writes: at its own time, and Redpanda one more.
    let end = ends[&tp(topic, 0)].as_ref().unwrap().offset;
    assert!((10..=12).contains(&end), "{end}");
    assert_eq!(ends[&tp(topic, 1)].as_ref().unwrap().offset, 0);

    let deleted = admin.delete_records([(tp(topic, 0), 4)]).await.unwrap();
    assert_eq!(*deleted[&tp(topic, 0)].as_ref().unwrap(), 4);
    let starts = admin
        .list_offsets([(tp(topic, 0), OffsetSpec::Earliest)])
        .await;
    assert_eq!(starts.unwrap()[&tp(topic, 0)].as_ref().unwrap().offset, 4);

    let offsets = admin
        .list_group_offsets([(group.as_str(), Some(vec![tp(topic, 0)]))])
        .await
        .unwrap();
    assert_eq!(offsets[&group].as_ref().unwrap()[&tp(topic, 0)], None);

    let fenced = admin.fence_producers([id.as_str()]).await.unwrap();
    let new = fenced[&id].as_ref().unwrap();
    said.push(format!("epoch {}", new.epoch));
    let topic_of: Arc<str> = topic.into();
    let mut batch = BatchBuilder::default();
    batch.push(1_700_000_000_000, None, Some(b"old"));
    let sent = producer.send([(&topic_of, 0, &mut batch)]).await;
    assert!(
        sent.is_err() || producer.flush().await.is_err(),
        "not fenced"
    );

    let gone = admin.delete_topics([topic, "never-there"]).await.unwrap();
    assert!(gone[topic].is_ok(), "{gone:?}");
    let unknown = gone["never-there"].as_ref().unwrap_err().code();
    assert_eq!(unknown, Some(ResponseError::UnknownTopicOrPartition));
    said
}

fn simulation(seed: u64) -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .rng_seed(tokio::runtime::RngSeed::from_bytes(&seed.to_le_bytes()))
        .build()
        .unwrap()
}

fn simulated(sim: &Arc<Sim>) -> Env {
    let wire = Wire {
        cluster: Cluster::start(sim.clone()),
        host: Arc::new(Host::new("admin".into())),
        sim: sim.clone(),
    };
    Env {
        network: Arc::new(wire),
        brokers: Cluster::address(),
        run: "sim".into(),
    }
}

#[test]
fn simulated_kafka() {
    for seed in 0..20 {
        simulation(seed).block_on(async {
            let sim = Sim::new(seed);
            sim.calm();
            basics(&simulated(&sim), "a").await;
            assert_eq!(sim.failures(), Vec::<String>::new());
        });
    }
}

/// Creates topics, asks for their offsets and deletes them, while leaders move, brokers restart and connections break.
/// Everything succeeds, and the same seed gives the same run.
fn under_faults(seed: u64) -> (Duration, Vec<String>) {
    simulation(seed).block_on(async {
        let sim = Sim::new(seed);
        let env = simulated(&sim);
        let admin = Admin::new(client(&env).await);
        let start = tokio::time::Instant::now();
        let mut said = Vec::new();
        for round in 0..20 {
            let topic = format!("t{round}");
            let created = admin.create_topics([NewTopic::new(&topic, 4, 1)]).await;
            match &created.unwrap()[&topic] {
                Ok(_) => said.push("created".to_string()),
                // The answer to the first attempt was lost.
                Err(e) => {
                    assert_eq!(e.code(), Some(ResponseError::TopicAlreadyExists), "{e}");
                    said.push("there".to_string());
                }
            }
            let partitions = (0..4).map(|p| (tp(&topic, p), OffsetSpec::Latest));
            let ends = admin.list_offsets(partitions).await.unwrap();
            for (partition, end) in &ends {
                let end = end
                    .as_ref()
                    .unwrap_or_else(|e| panic!("{partition:?}: {e}"));
                assert_eq!(end.offset, 0);
            }
            let groups = (0..3).map(|g| (format!("g{g}"), Some(vec![tp(&topic, 0)])));
            let offsets = admin.list_group_offsets(groups).await.unwrap();
            assert!(offsets.values().all(Result::is_ok), "{offsets:?}");
            let ids = ["x", "y", "z"].map(|id| format!("{id}{round}"));
            let fenced = admin.fence_producers(ids).await.unwrap();
            assert!(fenced.values().all(Result::is_ok), "{fenced:?}");
            let gone = admin.delete_topics([&topic]).await.unwrap();
            match &gone[&topic] {
                Ok(()) => said.push("deleted".to_string()),
                Err(e) => {
                    assert_eq!(
                        e.code(),
                        Some(ResponseError::UnknownTopicOrPartition),
                        "{e}"
                    );
                    said.push("gone".to_string());
                }
            }
        }
        assert_eq!(sim.failures(), Vec::<String>::new());
        (start.elapsed(), said)
    })
}

#[test]
fn calls_succeed_while_the_cluster_moves() {
    for seed in 0..20 {
        under_faults(seed);
    }
}

#[test]
fn the_same_seed_does_the_same() {
    assert_eq!(under_faults(5), under_faults(5));
}

/// All operations against real brokers in containers: run with `--features containers`.
#[cfg(feature = "containers")]
mod real {
    use std::collections::{BTreeMap, BTreeSet};

    use kafka_client::admin::*;
    use kafka_client::client::Lane;
    use kafka_client::fetcher::IsolationLevel;
    use kafka_client::network::Tcp;
    use kafka_client::{Error, OffsetAndMetadata, Result};
    use redpanda::redpanda::{Redpanda, RedpandaAsyncExt};
    use testcontainers_modules::kafka::apache::{KAFKA_PORT, Kafka};
    use testcontainers_modules::testcontainers::ImageExt;
    use testcontainers_modules::testcontainers::runners::AsyncRunner;

    use super::{Arc, BatchBuilder, Duration, Env, KafkaCompression, NewTopic, OffsetSpec};
    use super::{Producer, ResponseError};
    use super::{basics, client, produce, tp};

    /// What the broker under test does not have is noted, and everything else has to succeed.
    #[derive(Default)]
    struct Missing(Vec<&'static str>);

    impl Missing {
        fn got<T>(&mut self, what: &'static str, result: Result<T>) -> Option<T> {
            match result {
                Ok(value) => Some(value),
                Err(Error::UnsupportedVersion(_)) => {
                    self.0.push(what);
                    None
                }
                Err(e) => panic!("{what}: {e}"),
            }
        }

        fn all<K: std::fmt::Debug + Ord, V>(
            &mut self,
            what: &'static str,
            results: Result<Results<K, V>>,
        ) -> Option<BTreeMap<K, V>> {
            let results = results.unwrap_or_else(|e| panic!("{what}: {e}"));
            assert!(!results.is_empty(), "{what}: no result");
            let mut values = BTreeMap::new();
            for (key, result) in results {
                let named = format!("{what} of {key:?}");
                match result {
                    Ok(value) => {
                        values.insert(key, value);
                    }
                    Err(Error::UnsupportedVersion(_)) => {
                        self.0.push(what);
                        return None;
                    }
                    Err(e) => panic!("{named}: {e}"),
                }
            }
            Some(values)
        }
    }

    fn code<T: std::fmt::Debug>(result: &Result<T>) -> Option<ResponseError> {
        match result {
            Err(e) => e.code(),
            Ok(value) => panic!("should have failed: {value:?}"),
        }
    }

    /// Some changes are there a moment after they are made.
    async fn eventually<T>(mut ask: impl AsyncFnMut() -> Option<T>) -> T {
        for _ in 0..100 {
            if let Some(value) = ask().await {
                return value;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("never");
    }

    async fn topics(admin: &Admin, m: &mut Missing, a: &str) {
        let new = NewTopic::new(a, 3, 1).config("retention.ms", "100000000");
        let created = m.all("create_topics", admin.create_topics([new.clone()]).await);
        let created = created.unwrap().remove(a).unwrap();
        assert_eq!(created.metadata.unwrap().partitions, 3);
        let again = admin.create_topics([new]).await.unwrap();
        assert_eq!(code(&again[a]), Some(ResponseError::TopicAlreadyExists));
        let dry = format!("{a}-dry");
        let options = CreateTopicsOptions {
            validate_only: true,
            ..Default::default()
        };
        let new = NewTopic::broker_defaults(&dry);
        let checked = admin.create_topics_with([new], options).await;
        m.all("create_topics validate_only", checked);

        // The other brokers, and the next request, learn of it a moment later.
        let listed = eventually(async || {
            let listed = admin.list_topics().await.unwrap();
            listed.contains_key(a).then_some(listed)
        })
        .await;
        assert_eq!(listed[a].id, created.id);
        assert!(!listed.contains_key(&dry));
        let described = m.all("describe_topics", admin.describe_topics([a]).await);
        let description = described.unwrap().remove(a).unwrap();
        assert_eq!(description.partitions.len(), 3);
        assert!(description.partitions[0].leader.is_some());
        let gone = admin.describe_topics([dry.as_str()]).await.unwrap();
        let unknown = Some(ResponseError::UnknownTopicOrPartition);
        assert_eq!(code(&gone[&dry]), unknown);
        if !created.id.is_nil() {
            let by_id = admin.describe_topics_by_id([created.id]).await;
            if let Some(by_id) = m.all("describe_topics_by_id", by_id) {
                assert_eq!(by_id[&created.id].name, a);
            }
        }
        let more = [(a, NewPartitions::increase_to(4))];
        m.all("create_partitions", admin.create_partitions(more).await);
        eventually(async || {
            let described = admin.describe_topics([a]).await.unwrap();
            (described[a].as_ref().unwrap().partitions.len() == 4).then_some(())
        })
        .await;
    }

    async fn configs(admin: &Admin, m: &mut Missing, a: &str, broker: i32) {
        let topic = ConfigResource::topic(a);
        let resources = [topic.clone(), ConfigResource::broker(broker)];
        let options = DescribeConfigsOptions {
            include_synonyms: true,
            include_documentation: true,
        };
        let described = admin
            .describe_configs_with(resources.clone(), options)
            .await;
        let described = m.all("describe_configs", described).unwrap();
        let value = |entries: &[ConfigEntry], name: &str| {
            let entry = entries.iter().find(|e| e.name == name);
            entry.and_then(|e| e.value.clone())
        };
        let retention = value(&described[&topic], "retention.ms");
        assert_eq!(retention.as_deref(), Some("100000000"));
        assert!(!described[&resources[1]].is_empty());

        let changes = vec![AlterConfigOp::set("retention.ms", "200000000")];
        let altered = admin.incremental_alter_configs([(topic.clone(), changes)]);
        m.all("incremental_alter_configs", altered.await);
        let retention_is = async |wanted: &str| {
            eventually(async || {
                let now = admin.describe_configs([topic.clone()]).await.unwrap();
                let retention = value(now[&topic].as_ref().unwrap(), "retention.ms");
                (retention.as_deref() == Some(wanted)).then_some(())
            })
            .await
        };
        retention_is("200000000").await;
        let all = BTreeMap::from([("retention.ms".to_string(), "300000000".to_string())]);
        if m.all(
            "alter_configs",
            admin.alter_configs([(topic.clone(), all)]).await,
        )
        .is_some()
        {
            retention_is("300000000").await;
        }
        let kinds = [ConfigKind::Topic];
        if let Some(listed) = m.got(
            "list_config_resources",
            admin.list_config_resources(&kinds).await,
        ) {
            assert!(listed.contains(&topic), "{listed:?}");
        }
    }

    async fn records(env: &Env, admin: &Admin, m: &mut Missing, a: &str) {
        // Without a transaction, so that the partition has no markers, which have a time of their own.
        let client = client(env).await;
        let producer = Producer::idempotent(client, KafkaCompression::Lz4);
        let mut producer = producer.await.unwrap();
        let topic: Arc<str> = a.into();
        let mut batch = BatchBuilder::default();
        for i in 0..10 {
            batch.push(1_700_000_000_000 + i, Some(b"key"), Some(b"value"));
        }
        producer.send([(&topic, 0, &mut batch)]).await.unwrap();
        producer.flush().await.unwrap();
        for (spec, offset) in [
            (OffsetSpec::Earliest, 0),
            (OffsetSpec::Latest, 10),
            (OffsetSpec::MaxTimestamp, 9),
            (OffsetSpec::Timestamp(1_700_000_000_005), 5),
        ] {
            let listed = admin.list_offsets([(tp(a, 0), spec)]).await;
            if let Some(listed) = m.all("list_offsets", listed) {
                assert_eq!(listed[&tp(a, 0)].offset, offset, "{spec:?}");
            }
        }
        let options = ListOffsetsOptions {
            isolation_level: IsolationLevel::ReadCommitted,
        };
        let latest = [(tp(a, 0), OffsetSpec::Latest)];
        let committed = admin.list_offsets_with(latest, options).await;
        assert_eq!(
            m.all("list_offsets", committed).unwrap()[&tp(a, 0)].offset,
            10
        );
        for spec in [OffsetSpec::EarliestLocal, OffsetSpec::LatestTiered] {
            let listed = admin.list_offsets([(tp(a, 0), spec)]).await.unwrap();
            if listed[&tp(a, 0)].is_err() {
                m.0.push("list_offsets of tiered storage");
            }
        }
        let deleted = admin.delete_records([(tp(a, 0), 3)]).await;
        assert_eq!(m.all("delete_records", deleted).unwrap()[&tp(a, 0)], 3);
        let beyond = admin.delete_records([(tp(a, 0), 100)]).await.unwrap();
        assert_eq!(
            code(&beyond[&tp(a, 0)]),
            Some(ResponseError::OffsetOutOfRange)
        );
    }

    async fn transactions(env: &Env, admin: &Admin, m: &mut Missing, a: &str) {
        let client = client(env).await;
        let id = format!("{a}-hanging");
        // Records of a transaction that nobody ends.
        let _producer = produce(&client, &id, a, 2).await;
        let listed = m.all("list_transactions", admin.list_transactions().await);
        if let Some(listed) = listed {
            let ours = listed.values().flatten().find(|t| t.transactional_id == id);
            assert_eq!(ours.unwrap().state, TransactionState::Ongoing);
        }
        let options = ListTransactionsOptions {
            states: BTreeSet::from([TransactionState::CompleteCommit]),
            ..Default::default()
        };
        let finished = admin.list_transactions_with(options).await;
        if let Some(finished) = m.all("list_transactions filtered", finished) {
            assert!(
                finished
                    .values()
                    .flatten()
                    .all(|t| t.transactional_id != id)
            );
        }
        let described = admin.describe_transactions([id.as_str()]).await;
        if let Some(described) = m.all("describe_transactions", described) {
            assert_eq!(described[&id].partitions, BTreeSet::from([tp(a, 0)]));
        }
        let unknown = admin.describe_transactions(["never-there"]).await.unwrap();
        assert!(unknown["never-there"].is_err(), "{unknown:?}");

        let producers = m.all(
            "describe_producers",
            admin.describe_producers([tp(a, 0)]).await,
        );
        if let Some(producers) = producers {
            let open = producers[&tp(a, 0)]
                .iter()
                .find(|p| p.current_transaction_start_offset.is_some())
                .expect("an open transaction");
            let spec = AbortTransactionSpec {
                partition: tp(a, 0),
                producer_id: open.producer_id,
                producer_epoch: open.producer_epoch as i16,
                coordinator_epoch: open.coordinator_epoch.unwrap_or(0),
            };
            if m.got("abort_transaction", admin.abort_transaction(spec).await)
                .is_some()
            {
                eventually(async || {
                    let now = admin.describe_producers([tp(a, 0)]).await.unwrap();
                    let producers = now[&tp(a, 0)].as_ref().unwrap();
                    let open = producers
                        .iter()
                        .any(|p| p.current_transaction_start_offset.is_some());
                    (!open).then_some(())
                })
                .await;
            }
        }
        let fenced = m.all(
            "fence_producers",
            admin.fence_producers([id.as_str()]).await,
        );
        assert!(fenced.unwrap()[&id].producer_id >= 0);
        m.got(
            "force_terminate_transaction",
            admin.force_terminate_transaction(&id).await,
        );
    }

    async fn groups(env: &Env, admin: &Admin, m: &mut Missing, a: &str) {
        let group = format!("{a}-group");
        let committed = OffsetAndMetadata {
            offset: 5,
            leader_epoch: None,
            metadata: "here".to_string(),
        };
        let offsets = [(tp(a, 0), committed.clone()), (tp(a, 1), 7.into())];
        let altered = m.all(
            "alter_group_offsets",
            admin.alter_group_offsets(&group, offsets).await,
        );
        assert_eq!(altered.unwrap().len(), 2);
        let listed = m.all(
            "list_group_offsets",
            admin.list_group_offsets([(group.as_str(), None)]).await,
        );
        let listed = listed.unwrap().remove(&group).unwrap();
        assert_eq!(listed[&tp(a, 0)].as_ref().unwrap().offset, committed.offset);
        assert_eq!(listed[&tp(a, 0)].as_ref().unwrap().metadata, "here");
        let two = [
            (group.clone(), Some(vec![tp(a, 1), tp(a, 2)])),
            (format!("{a}-nothing"), None),
        ];
        let listed = m.all("list_group_offsets", admin.list_group_offsets(two).await);
        let listed = listed.unwrap();
        assert_eq!(listed[&group][&tp(a, 1)].as_ref().unwrap().offset, 7);
        assert_eq!(listed[&group][&tp(a, 2)], None);

        let groups = m.all("list_groups", admin.list_groups().await).unwrap();
        assert!(groups.values().flatten().any(|g| g.group_id == group));
        let options = ListGroupsOptions {
            states: BTreeSet::from([GroupState::Empty]),
            ..ListGroupsOptions::consumer_groups()
        };
        let empty = admin.list_groups_with(options).await;
        if let Some(empty) = m.all("list_groups filtered", empty) {
            assert!(empty.values().flatten().any(|g| g.group_id == group));
        }
        let described = admin.describe_consumer_groups([group.as_str()]).await;
        let described = m.all("describe_consumer_groups", described).unwrap();
        assert_eq!(described[&group].state, GroupState::Empty);
        assert!(described[&group].members.is_empty());
        assert!(described[&group].coordinator.port > 0);
        let described = admin.describe_classic_groups([group.as_str()]).await;
        let described = m.all("describe_classic_groups", described).unwrap();
        assert_eq!(described[&group].state, GroupState::Empty);

        members(env, admin, m, a).await;

        let deleted = admin.delete_group_offsets(&group, [tp(a, 0)]).await;
        m.all("delete_group_offsets", deleted);
        let left = admin.list_group_offsets([(group.as_str(), None)]).await;
        let left = m.all("list_group_offsets", left).unwrap();
        assert!(!left[&group].contains_key(&tp(a, 0)));
        m.all("delete_groups", admin.delete_groups([group.as_str()]).await);
        let again = admin.delete_groups([group.as_str()]).await.unwrap();
        assert_eq!(code(&again[&group]), Some(ResponseError::GroupIdNotFound));
    }

    /// A static member that joins and does not say goodbye.
    async fn members(env: &Env, admin: &Admin, m: &mut Missing, a: &str) {
        use kafka_protocol::messages::join_group_request::JoinGroupRequestProtocol;
        use kafka_protocol::messages::{GroupId, JoinGroupRequest};
        use kafka_protocol::protocol::StrBytes;

        let group = format!("{a}-members");
        let client = client(env).await;
        let key = kafka_client::client::Coordinator::Group;
        let broker = client.coordinator(key, &group).await.unwrap();
        let conn = client.conn(broker, Lane::Group).await.unwrap();
        let text = |s: &str| StrBytes::from_string(s.to_string());
        let join = |instance: &str| {
            JoinGroupRequest::default()
                .with_group_id(GroupId(text(&group)))
                .with_session_timeout_ms(60_000)
                .with_rebalance_timeout_ms(10_000)
                .with_group_instance_id(Some(text(instance)))
                .with_protocol_type(text("consumer"))
                .with_protocols(vec![
                    JoinGroupRequestProtocol::default().with_name(text("range")),
                ])
        };
        let joined = conn.send(&join("one"), 7).unwrap().recv().await.unwrap();
        assert_eq!(joined.error_code, 0);
        let described = admin.describe_classic_groups([group.as_str()]).await;
        let described = m.all("describe_classic_groups", described).unwrap();
        assert_eq!(
            described[&group].members[0].instance_id.as_deref(),
            Some("one")
        );
        let removed = admin.remove_members(&group, ["one", "nobody"]).await;
        let removed = removed.unwrap();
        assert!(removed["one"].is_ok(), "{removed:?}");
        assert_eq!(
            code(&removed["nobody"]),
            Some(ResponseError::UnknownMemberId)
        );
        let joined = conn.send(&join("two"), 7).unwrap().recv().await.unwrap();
        assert_eq!(joined.error_code, 0);
        let removed = admin.remove_all_members(&group, Some("test")).await;
        let removed = m.all("remove_all_members", removed).unwrap();
        assert!(removed.contains_key("two"), "{removed:?}");
    }

    async fn access(admin: &Admin, m: &mut Missing, a: &str) {
        let acl = Acl {
            resource_type: ResourceType::Topic,
            resource_name: a.to_string(),
            pattern_type: PatternType::Literal,
            principal: "User:ann".to_string(),
            host: "*".to_string(),
            operation: AclOperation::Read,
            permission: AclPermission::Allow,
        };
        m.all("create_acls", admin.create_acls([acl.clone()]).await);
        let filter = AclFilter {
            resource_name: Some(a.to_string()),
            ..Default::default()
        };
        eventually(async || {
            let acls = admin.describe_acls(filter.clone()).await.unwrap();
            (acls == [acl.clone()]).then_some(())
        })
        .await;
        let deleted = m.all("delete_acls", admin.delete_acls([filter.clone()]).await);
        let deleted = deleted.unwrap().remove(&filter).unwrap();
        assert_eq!(*deleted[0].as_ref().unwrap(), acl);

        let user = format!("{a}-user");
        let entity = BTreeMap::from([("user".to_string(), Some(user.clone()))]);
        let quota = QuotaAlteration {
            entity: entity.clone(),
            changes: vec![("producer_byte_rate".to_string(), Some(1024.0))],
        };
        m.all(
            "alter_client_quotas",
            admin.alter_client_quotas([quota]).await,
        );
        let filter = QuotaFilter {
            components: vec![("user".to_string(), QuotaMatch::Name(user.clone()))],
            strict: true,
        };
        let quotas = eventually(async || {
            let quotas = admin.describe_client_quotas(filter.clone()).await;
            match m.got("describe_client_quotas", quotas) {
                Some(quotas) => (!quotas.is_empty()).then_some(Some(quotas)),
                None => Some(None),
            }
        })
        .await;
        if let Some(quotas) = quotas {
            assert_eq!(quotas[&entity]["producer_byte_rate"], 1024.0);
        }

        let upsert = ScramAlteration::upsert(&user, ScramMechanism::Sha256, 4096, "secret");
        let altered = admin.alter_user_scram_credentials([upsert]).await;
        if m.all("alter_user_scram_credentials", altered).is_some() {
            eventually(async || {
                let users = Some(vec![user.clone()]);
                let described = admin.describe_user_scram_credentials(users).await;
                let described = described.unwrap();
                let credentials = described.get(&user)?.as_ref().ok()?;
                (credentials[0].iterations == 4096).then_some(())
            })
            .await;
            let delete = ScramAlteration::delete(&user, ScramMechanism::Sha256);
            let deleted = admin.alter_user_scram_credentials([delete]).await;
            m.all("alter_user_scram_credentials", deleted);
        }
        // Kafka does not give tokens to a connection without a login.
        let token = admin.create_delegation_token(Default::default()).await;
        let not_allowed = code(&token.map(|_| ())).or(Some(ResponseError::UnsupportedVersion));
        let tokens = admin.describe_delegation_tokens(None).await;
        let renewed = admin.renew_delegation_token(b"none", None).await;
        let expired = admin.expire_delegation_token(b"none", None).await;
        assert!(not_allowed.is_some() && tokens.is_err() && renewed.is_err() && expired.is_err());
    }

    async fn cluster(admin: &Admin, m: &mut Missing, a: &str, broker: i32) {
        let options = DescribeClusterOptions {
            include_authorized_operations: true,
            include_fenced_brokers: false,
        };
        let described = admin.describe_cluster_with(options).await;
        let described = m.got("describe_cluster", described).unwrap();
        assert!(!described.cluster_id.is_empty());
        assert_eq!(described.nodes.len(), 1);
        let features = m.got("describe_features", admin.describe_features().await);
        if features.is_some_and(|f| !f.supported.is_empty()) {
            let nothing = FeatureUpdate {
                max_version_level: 1,
                upgrade_type: UpgradeType::Upgrade,
            };
            let updates = [("no.such.feature", nothing)];
            let updated = admin.update_features_with(updates, true).await.unwrap();
            assert!(updated["no.such.feature"].is_err(), "{updated:?}");
        }
        let dirs = m.all("describe_log_dirs", admin.describe_log_dirs([broker]).await);
        if let Some(dirs) = dirs {
            let replica = Replica {
                topic: a.to_string(),
                partition: 0,
                broker,
            };
            let path = dirs[&broker]
                .iter()
                .find(|(_, dir)| dir.replicas.contains_key(&tp(a, 0)))
                .map(|(path, _)| path.clone())
                .expect("the directory of the topic");
            let replicas = admin.describe_replica_log_dirs([replica.clone()]).await;
            if let Some(replicas) = m.all("describe_replica_log_dirs", replicas) {
                assert_eq!(replicas[&replica].current.as_ref(), Some(&path));
            }
            let moved = admin.alter_replica_log_dirs([(replica, path)]).await;
            m.all("alter_replica_log_dirs", moved);
        }
        let quorum = admin.describe_metadata_quorum().await;
        if let Some(quorum) = m.got("describe_metadata_quorum", quorum) {
            assert_eq!(quorum.voters.len(), 1);
        }
        let partitions = Some(vec![tp(a, 0)]);
        let elected = admin
            .elect_leaders(ElectionType::Preferred, partitions)
            .await;
        if let Some(elected) = m.got("elect_leaders", elected) {
            let needless = Some(ResponseError::ElectionNotNeeded);
            assert_eq!(code(&elected[&tp(a, 0)]), needless);
        }
        let same = [(tp(a, 0), Some(vec![broker]))];
        let reassigned = admin.alter_partition_reassignments(same).await;
        m.all("alter_partition_reassignments", reassigned);
        let listed = admin
            .list_partition_reassignments(Some(vec![tp(a, 0)]))
            .await;
        m.got("list_partition_reassignments", listed);
        let cancel = [(tp(a, 1), None)];
        let cancelled = admin.alter_partition_reassignments(cancel).await.unwrap();
        assert!(cancelled[&tp(a, 1)].is_err(), "{cancelled:?}");
        // These only say that they were refused: there is no broker to remove, and the quorum is fixed.
        let admin = admin.with_timeout(Duration::from_secs(10));
        assert!(admin.unregister_broker(99).await.is_err());
        let voter = admin
            .remove_raft_voter(99, uuid::Uuid::from_u128(1), None)
            .await;
        assert!(voter.is_err());
        let endpoint = RaftVoterEndpoint {
            name: "CONTROLLER".to_string(),
            host: "localhost".to_string(),
            port: 1,
        };
        let endpoints = [endpoint];
        let voter = admin.add_raft_voter(99, uuid::Uuid::from_u128(1), &endpoints, None);
        assert!(voter.await.is_err());
    }

    async fn everything(brokers: String, run: &str) -> Vec<&'static str> {
        let env = Env {
            network: Arc::new(Tcp),
            brokers,
            run: run.into(),
        };
        basics(&env, &format!("{run}-basics")).await;
        let admin = Admin::new(client(&env).await);
        let cluster_now = admin.describe_cluster().await.unwrap();
        let broker = cluster_now.nodes[0].id;
        let mut m = Missing::default();
        let a = format!("{run}-a");
        topics(&admin, &mut m, &a).await;
        configs(&admin, &mut m, &a, broker).await;
        records(&env, &admin, &mut m, &a).await;
        transactions(&env, &admin, &mut m, &a).await;
        groups(&env, &admin, &mut m, &a).await;
        access(&admin, &mut m, &a).await;
        cluster(&admin, &mut m, &a, broker).await;
        let deleted = admin.delete_topics([a.as_str()]).await;
        m.all("delete_topics", deleted);
        m.0.sort_unstable();
        m.0.dedup();
        m.0
    }

    #[tokio::test]
    async fn apache_kafka() {
        // It has one broker, and the defaults are for three.
        let broker = Kafka::default()
            .with_jvm_image()
            .with_tag("4.1.1")
            .with_env_var("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
            .with_env_var("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1")
            .with_env_var(
                "KAFKA_AUTHORIZER_CLASS_NAME",
                "org.apache.kafka.metadata.authorizer.StandardAuthorizer",
            )
            .with_env_var("KAFKA_SUPER_USERS", "User:ANONYMOUS");
        let broker = broker.start().await.unwrap();
        let port = broker.get_host_port_ipv4(KAFKA_PORT).await.unwrap();
        let missing = everything(format!("127.0.0.1:{port}"), "kafka").await;
        // No tiered storage is set up, which is no matter of versions.
        assert_eq!(missing, [] as [&str; 0]);
    }

    #[tokio::test]
    async fn redpanda() {
        let broker = Redpanda::default().start().await.unwrap();
        let brokers = broker.bootstrap_servers().await.unwrap();
        let missing = everything(brokers, "redpanda").await;
        println!("Redpanda does not have: {missing:?}");
    }
}
