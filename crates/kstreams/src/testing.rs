//! Runs a topology in a test, without Kafka and without object storage.
//!
//! See the [crate documentation](crate) for an example.

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use bytes::BytesMut;
use kafka_client::compression::KafkaCompression;
use kafka_client::records::{Record as RawRecord, Stamp, batches};
use slatedb::db_cache::foyer::FoyerCache;
use slatedb::object_store::ObjectStore;
use slatedb::object_store::memory::InMemory;

use crate::output::Output;
use crate::sink::{ExactlyOnceSink, Pending, SinkTask, SinkWriter, decode};
use crate::state::{DbOptions, SinkStorage, TaskDb};
use crate::store::Cache;
use crate::topology::{StoreInfo, TaskProcessor, Work};
use crate::world::World;
use crate::{Headers, Key, Record, SinkRecord, Store, TaskId, Timestamp, Topic, Topology, Value};

/// A task that can change its owner, to test sinks.
pub struct TestTask {
    application: Arc<str>,
    sink: Arc<str>,
    id: TaskId,
    objects: Arc<dyn ObjectStore>,
}

impl TestTask {
    /// `sink` is the name in `to_sink`.
    pub fn new(application: &str, sink: &str, id: TaskId) -> Self {
        TestTask {
            application: application.into(),
            sink: sink.into(),
            id,
            objects: Arc::new(InMemory::new()),
        }
    }

    /// The task starts somewhere else. The storage of the owners before is locked.
    pub async fn owner(&self) -> crate::Result<SinkTask> {
        let options = DbOptions {
            background: tokio::runtime::Handle::current(),
            block_cache: Arc::new(FoyerCache::new()),
            block_cache_id: 0,
            world: World::real(),
        };
        let db = TaskDb::open("task", self.objects.clone(), options).await?;
        Ok(SinkTask {
            application: self.application.clone(),
            sink: self.sink.clone(),
            id: self.id.clone(),
            storage: SinkStorage::new(db, &self.sink),
        })
    }
}

/// Checks a sink using a fresh task and an independent reader of its append output.
/// The test writes two batches, cancels an attempt, discards an answer, and races two owners.
/// An empty `read` result must mean that no rows for this test have been written yet.
pub async fn check_sink<S, F>(
    sink: &S,
    task: &TestTask,
    first: &[S::Item],
    second: &[S::Item],
    read: impl Fn() -> F,
) -> crate::Result<()>
where
    S: ExactlyOnceSink,
    S::Item: PartialEq,
    F: Future<Output = crate::Result<Vec<S::Item>>>,
{
    use crate::Written::{Applied, Stale};
    use anyhow::ensure;

    let mut old = sink.open(task.owner().await?).await?;
    ensure!(
        old.position().await? == 0 && read().await?.is_empty(),
        "the sink test needs a fresh task"
    );
    ensure!(
        !first.is_empty() && !second.is_empty(),
        "the sink test needs two nonempty batches"
    );
    let mut new = sink.open(task.owner().await?).await?;
    ensure!(new.position().await? == 0, "nothing was written yet");
    {
        let write = new.write(0, 3, first);
        tokio::pin!(write);
        // If pending, this drops the attempt without needing to predict whether it commits.
        let _ = futures::poll!(write.as_mut());
    }
    if new.position().await? == 0 {
        // The old owner may get an error, because its storage is locked.
        let (a, b) = tokio::join!(biased; old.write(0, 3, first), new.write(0, 3, first));
        ensure!(
            !matches!((a, b?), (Ok(Applied), Applied)),
            "both owners wrote the batch"
        );
    }
    ensure!(
        new.position().await? == 3 && read().await? == first,
        "the first batch is not atomic or was repeated"
    );
    // The writer loses the answer and asks the destination where to start again.
    let _ = new.write(3, 10, second).await;
    match new.position().await? {
        3 => ensure!(
            new.write(3, 10, second).await? == Applied,
            "could not retry the lost answer"
        ),
        10 => {}
        from => anyhow::bail!("unexpected position {from} after the lost answer"),
    }
    ensure!(
        !matches!(old.write(3, 10, second).await, Ok(Applied)),
        "an old owner wrote the second batch again"
    );
    ensure!(
        !matches!(old.write(0, 3, first).await, Ok(Applied)),
        "an old owner moved the sink backwards"
    );
    ensure!(
        new.write(0, 3, first).await? == Stale,
        "an old batch was written again"
    );
    let all = read().await?;
    ensure!(
        new.position().await? == 10
            && all.len() == first.len() + second.len()
            && &all[..first.len()] == first
            && &all[first.len()..] == second,
        "the final position and rows disagree"
    );
    Ok(())
}

/// Processes records one after the other, right when they are sent.
///
/// All topics have a single partition. Connectors such as the Iceberg sink do not run. All methods panic
/// if something goes wrong, so that the test fails there.
pub struct TestDriver {
    /// In the order of the data flow.
    subs: Vec<Sub>,
    topics: HashMap<String, Vec<Raw>>,
    /// How many records of a topic the test has seen.
    received: HashMap<String, usize>,
    /// Goes on by a millisecond with each record, so that every run of a test is the same.
    now: Timestamp,
}

struct Sub {
    processor: Box<dyn TaskProcessor>,
    /// Topics, and how many of their records are processed.
    sources: Vec<(String, usize)>,
    stores: Vec<StoreInfo>,
    output: Output,
    delivered: HashMap<String, Vec<Pending>>,
}

#[derive(Clone)]
struct Raw {
    key: Option<Vec<u8>>,
    value: Option<Vec<u8>>,
    timestamp: i64,
    headers: Headers,
}

impl TestDriver {
    #[track_caller]
    pub fn new(topology: Topology) -> Self {
        let subs = topology.subs().unwrap_or_else(|e| panic!("{e:#}"));
        let subs = subs.into_iter().filter_map(|s| match s.work {
            Work::Process(new) => {
                let processor = new(0);
                let output = Output::new(s.sinks.iter().map(|t| (t.as_str().into(), 1)))
                    .with_outbox(processor.external_sinks().len());
                Some(Sub {
                    processor,
                    sources: s.sources.into_iter().map(|t| (t, 0)).collect(),
                    stores: s.stores,
                    output,
                    delivered: HashMap::new(),
                })
            }
            Work::Custom(_) => None,
        });
        TestDriver {
            subs: subs.collect(),
            topics: HashMap::new(),
            received: HashMap::new(),
            now: Timestamp::from_millis(1_800_000_000_000),
        }
    }

    /// Writes a value to a topic, and processes it.
    #[track_caller]
    pub fn send<K: Key, V: Value>(
        &mut self,
        topic: Topic<K, V>,
        key: impl Into<K>,
        value: impl Into<V>,
    ) {
        self.send_record(topic, Record::new(key, value));
    }

    /// Writes a record with headers or its own time, and processes it.
    #[track_caller]
    pub fn send_record<K: Key, V: Value>(&mut self, topic: Topic<K, V>, record: Record<K, V>) {
        self.now = self.now + Duration::from_millis(1);
        let time = match record.timestamp {
            Timestamp::UNSET => self.now,
            time => time,
        };
        let (mut key, mut value) = (BytesMut::new(), BytesMut::new());
        record.key().write(&mut key);
        record.value.write(&mut value);
        let has_key = K::schema() != <() as Key>::schema();
        let raw = Raw {
            key: has_key.then(|| key.to_vec()),
            value: Some(value.to_vec()),
            timestamp: time.as_millis(),
            headers: record.headers,
        };
        self.topics
            .entry(topic.name().into())
            .or_default()
            .push(raw);
        self.run(false);
    }

    /// New keys and values in a topic since the last call. Takes a checkpoint first, so tables have sent
    /// their changes.
    #[track_caller]
    pub fn received<K: Key, V: Value>(&mut self, topic: Topic<K, V>) -> Vec<(K, V)> {
        let records = self.received_records(topic).into_iter();
        records.map(Record::into_key_value).collect()
    }

    /// Like [`received`](Self::received), with timestamps and headers.
    #[track_caller]
    pub fn received_records<K: Key, V: Value>(&mut self, topic: Topic<K, V>) -> Vec<Record<K, V>> {
        self.run(true);
        let name = topic.name();
        let all = self.topics.get(name).map_or(&[][..], |t| t);
        let seen = self.received.insert(name.into(), all.len()).unwrap_or(0);
        let record = |r: &Raw| {
            let key = K::read(r.key.as_deref().unwrap_or_default());
            let value = V::read(r.value.as_deref().unwrap_or_default());
            match (key, value) {
                (Ok(key), Ok(value)) => Record::with(
                    key,
                    value,
                    Timestamp::from_millis(r.timestamp),
                    r.headers.clone(),
                ),
                (Err(e), _) | (_, Err(e)) => panic!("cannot read a record of {name}: {e:#}"),
            }
        };
        all[seen..].iter().map(record).collect()
    }

    /// Takes a checkpoint and returns the items sent to a named sink since the last call.
    /// Real sinks are never opened. For a table this returns at most one change per key per checkpoint.
    #[track_caller]
    pub fn received_sink<K: Key, V: Value>(&mut self, name: &str) -> Vec<SinkRecord<K, V>> {
        self.run(true);
        let mut found = false;
        let mut items = Vec::new();
        for sub in &mut self.subs {
            if let Some(binding) = sub
                .processor
                .external_sinks()
                .iter()
                .find(|b| b.name.as_ref() == name)
            {
                found = true;
                if let Some(batches) = sub.delivered.remove(name) {
                    items.extend(batches.iter().flat_map(|b| {
                        decode::<K, V>(std::slice::from_ref(b), binding.table)
                            .unwrap_or_else(|e| panic!("sink {name:?}: {e:#}"))
                    }));
                }
            }
        }
        assert!(found, "there is no sink {name:?}");
        items
    }

    /// The state of a key.
    #[track_caller]
    pub fn state<K: Key, V: Value + Clone>(
        &mut self,
        store: Store<K, V>,
        key: impl Into<K>,
    ) -> Option<V> {
        let store = store.name();
        let mut bytes = BytesMut::new();
        key.into().write(&mut bytes);
        for sub in &mut self.subs {
            let Some(i) = sub.stores.iter().position(|s| s.name == store) else {
                continue;
            };
            let info = &sub.stores[i];
            assert_eq!(info.key, K::schema(), "{store:?} has other keys");
            let any = sub.processor.stores().swap_remove(i) as &mut dyn std::any::Any;
            let Some(store) = any.downcast_mut::<Cache<V>>() else {
                panic!("the values of {store:?} are of type {}", info.value);
            };
            return store.find(&bytes).cloned();
        }
        panic!("there is no store {store:?}");
    }

    #[track_caller]
    fn run(&mut self, checkpoint: bool) {
        for sub in &mut self.subs {
            for (source, (topic, done)) in sub.sources.iter_mut().enumerate() {
                let records = self.topics.get(topic).map_or(&[][..], |t| t);
                for (offset, raw) in records.iter().enumerate().skip(*done) {
                    let record = RawRecord {
                        offset: offset as i64,
                        timestamp: raw.timestamp,
                        key: raw.key.as_deref(),
                        value: raw.value.as_deref(),
                        headers: raw.headers.as_ref(),
                    };
                    let p = &mut sub.processor;
                    let prefetched = p.prefetch(source, &record);
                    // Everything is in memory, so other keys do not exist.
                    p.stores().into_iter().for_each(|s| drop(s.take_wanted()));
                    let done =
                        prefetched.and_then(|()| p.process(source, &record, &mut sub.output));
                    done.unwrap_or_else(|e| panic!("{e:#}"));
                }
                *done = records.len();
            }
            if checkpoint {
                let done = sub.processor.before_checkpoint(&mut sub.output);
                done.unwrap_or_else(|e| panic!("{e:#}"));
                for (i, data) in sub.output.take_outbox() {
                    let sink = &sub.processor.external_sinks()[i];
                    sub.delivered
                        .entry(sink.name.to_string())
                        .or_default()
                        .push(Pending { epoch: 0, data });
                }
                for store in sub.processor.stores() {
                    store.collect_changes(0, 0, &mut Default::default());
                }
            }
            for (topic, _, mut batch) in sub.output.take_all().0 {
                let data = batch.finish(KafkaCompression::None, Stamp::NONE);
                let batch = data
                    .and_then(batches)
                    .expect("we wrote it ourselves")
                    .remove(0);
                let mut buf = Vec::new();
                for r in batch.records(&mut buf).expect("not compressed") {
                    let r = r.expect("we wrote it ourselves");
                    self.topics.entry(topic.to_string()).or_default().push(Raw {
                        key: r.key.map(<[u8]>::to_vec),
                        value: r.value.map(<[u8]>::to_vec),
                        timestamp: r.timestamp,
                        headers: r.headers.into(),
                    });
                }
            }
        }
    }
}
