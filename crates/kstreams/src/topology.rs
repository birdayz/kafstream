//! Describes what an application does, and splits it into sub-topologies.

use std::any::Any;
use std::cell::RefCell;
use std::panic::Location;
use std::sync::Arc;
use std::task::{Context, Poll};

use anyhow::bail;
use atomic_refcell::AtomicRefCell;
use futures::future::BoxFuture;
use kafka_client::records::Record as RawRecord;
use serde::{Deserialize, Serialize};

use crate::avro::Schemas;
use crate::every::Later;
use crate::gate::Gate;
use crate::graph::{
    self, Consumer, Flush, Graph, Outputs, Parts, Policy, Repair, Root, SourcePart, StoreKind,
    StorePart, Tee,
};
use crate::output::{Output, When};
use crate::schemas::{self, TopicSchema};
use crate::sink::Binding;
use crate::state::Loader;
use crate::store::{Cache, StateStore};
use crate::stream::{Flow, Stream};
use crate::table::Table;
use crate::tick::{Tick, Ticked};
use crate::{
    ExactlyOnceSink, Key, KeySchema, Result, SchemaId, SchemaRegistry, SinkRecord, Store, Topic,
    Value, ValueSchema,
};

/// What an application does. See the [crate documentation](crate) for an example.
///
/// Connectors use `to_sink`, not a separate kind of task.
/// ```compile_fail
/// let _ = kstreams::Topology::add;
/// ```
pub struct Topology {
    pub(crate) app_id: String,
    pub(crate) descriptors: Vec<u8>,
    build: RefCell<Build>,
}

/// What to do with a record that cannot be processed: it does not have the format of its topic, or a
/// function returned an error.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum OnError {
    /// The task goes back to its last checkpoint and tries again, until it works. So nothing gets lost, but
    /// the partition does not move on before the problem is solved. Other partitions do.
    #[default]
    Retry,
    /// Logs a warning and goes on with the next record.
    Skip,
    /// Sends the record to this topic, with the reason in the header `kstreams.error`, and goes on.
    DeadLetters(String),
}

impl OnError {
    pub fn dead_letters(topic: impl Into<String>) -> Self {
        OnError::DeadLetters(topic.into())
    }
}

#[derive(Default)]
struct Build {
    sources: Vec<SourceDef>,
    processors: Vec<Arc<dyn Any + Send + Sync>>,
    ticks: Vec<Option<(usize, Tick)>>,
    /// What writes the value of a key again, for the topics of tables: the sink, and the scope of the key.
    repairs: Vec<(usize, usize, Repair)>,
    /// Source and number of open calls of each `map_async`.
    calls: Vec<(usize, usize)>,
    stores: Vec<StoreDef>,
    sinks: Vec<SinkDef>,
    external: Vec<(usize, Binding, &'static Location<'static>)>,
    on_error: OnError,
    /// What has to be done when all operators are known.
    complete: Vec<Box<dyn FnOnce() + Send>>,
    problems: Vec<String>,
    /// Number of scopes other than 0, see `Flow`.
    scopes: usize,
    gates: usize,
}

/// The time of a record, if it can be read.
fn can_read<V: Value>(internal: bool) -> graph::ReadTime {
    Arc::new(move |origins, r| {
        let value = origins.read::<V>(r.value?, r, internal);
        value.ok().map(|_| r.timestamp)
    })
}

struct SourceDef {
    /// Names the sub-topology.
    name: String,
    topic: String,
    /// Another source that has to be in the same task, or this one.
    same_as: usize,
    roots: Vec<Root>,
    times: Vec<graph::ReadTime>,
    /// How many of the roots read it as a table. They come first.
    tables: usize,
    tail: usize,
    timestamp_by: Option<&'static Location<'static>>,
    /// For topics that are created by `key_by`.
    at: Option<&'static Location<'static>>,
    /// The type of the values, if they can only be read with the schemas of their writers.
    needs_schemas: Option<String>,
}

struct StoreDef {
    info: StoreInfo,
    sources: Vec<usize>,
    part: StorePart,
    at: &'static Location<'static>,
}

impl StoreDef {
    /// It has state for the keys from several topics.
    fn needs_same_keys(&self) -> bool {
        let keyed = matches!(
            self.part.kind,
            StoreKind::Keyed | StoreKind::Map { keyed: true }
        );
        keyed && self.sources.len() > 1
    }
}

struct SinkDef {
    topic: String,
    source: usize,
    gates: Vec<Arc<Gate>>,
    tail: usize,
    partitions: Option<i32>,
    /// It moves records to other tasks.
    moves: bool,
    /// Its keys are others than those of the task, so each task writes to all partitions.
    other_keys: bool,
    /// It is only written with the checkpoint for another reason.
    waits: bool,
    value: ValueSchema,
    json: Option<String>,
    avro: Option<&'static crate::avro::Type>,
    schema_id: Option<SchemaId>,
}

impl Topology {
    /// The application ID names the consumer group and the location of the state. Two applications with
    /// the same ID are two instances of one application, and share its work.
    pub fn new(app_id: impl Into<String>) -> Self {
        Topology {
            app_id: app_id.into(),
            descriptors: Vec::new(),
            build: RefCell::default(),
        }
    }

    /// Reads a topic. It has to exist when the application starts.
    #[track_caller]
    pub fn stream<K: Key, V: Value>(&self, topic: Topic<K, V>) -> Stream<'_, K, V> {
        let mut b = self.build.borrow_mut();
        let known = b.sources.iter().position(|s| s.topic == topic.name());
        let source = known.unwrap_or_else(|| b.source(topic.name(), topic.name().into(), None));
        drop(b);
        let mut stream = self.read(source);
        stream.direct = true;
        stream
    }

    /// Reads a topic as a table: the last value of each key counts, and a record without a value deletes the key.
    ///
    /// ```
    /// # use kstreams::{Json, Topic, Topology, testing::TestDriver};
    /// # use serde::{Deserialize, Serialize};
    /// # #[derive(Json, Serialize, Deserialize)]
    /// # struct Customer { name: String }
    /// # const CUSTOMERS: Topic<u64, Customer> = Topic::new("customers");
    /// # const ORDERS: Topic<u64, String> = Topic::new("orders");
    /// # const LABELS: Topic<u64, String> = Topic::new("labels");
    /// # let t = Topology::new("app");
    /// let customers = t.table("customers", CUSTOMERS);
    /// t.stream(ORDERS)
    ///     .join(&customers, |order, customer| format!("{order} for {}", customer.name))
    ///     .to(LABELS);
    /// # let mut app = TestDriver::new(t);
    /// # app.send(CUSTOMERS, 7u64, Customer { name: "ann".into() });
    /// # app.send(ORDERS, 7u64, "shoes");
    /// # assert_eq!(app.received(LABELS), [(7, "shoes for ann".into())]);
    /// ```
    ///
    /// The state has all of them, so the topic does not have to be compacted.
    #[track_caller]
    pub fn table<K: Key, V: Value>(
        &self,
        store: impl Into<Store<K, V>>,
        topic: Topic<K, V>,
    ) -> Table<'_, K, V> {
        let at = Location::caller();
        let mut b = self.build.borrow_mut();
        let known = b.sources.iter().position(|s| s.topic == topic.name());
        let source = known.unwrap_or_else(|| b.source(topic.name(), topic.name().into(), None));
        drop(b);
        let store = self.store(store.into(), &Flow::from(source), at);
        let (table, step) = Table::of_topic(self, source, store);
        let s = &mut self.build.borrow_mut().sources[source];
        s.tail = K::TAIL;
        if s.timestamp_by.is_none() {
            s.times.push(can_read::<V>(s.at.is_some()));
        }
        if V::OWN_FORMAT {
            s.needs_schemas = Some(V::schema().to_string());
        }
        // Before all streams, so that a record of the same topic finds its own value.
        s.roots
            .insert(s.tables, graph::table_root(s.topic.as_str().into(), step));
        s.tables += 1;
        table
    }

    pub(crate) fn processor(&self, step: impl Any + Send + Sync) -> usize {
        let mut b = self.build.borrow_mut();
        b.processors.push(Arc::new(step));
        b.processors.len() - 1
    }

    pub(crate) fn calls(&self, source: usize, max: usize) -> usize {
        let mut b = self.build.borrow_mut();
        b.calls.push((source, max));
        b.calls.len() - 1
    }

    pub(crate) fn store_name(&self, store: usize) -> String {
        self.build.borrow().stores[store].info.name.clone()
    }

    /// Whether all keys of a task share something in these stores.
    pub(crate) fn shares(&self, stores: &[usize]) -> bool {
        let b = self.build.borrow();
        let shared = [StoreKind::Single, StoreKind::Map { keyed: false }];
        (stores.iter()).any(|s| shared.contains(&b.stores[*s].part.kind))
    }

    pub(crate) fn tick_order(&self) -> usize {
        let mut b = self.build.borrow_mut();
        let i = b.ticks.len();
        b.ticks.push(None);
        i
    }

    pub(crate) fn tick(&self, i: usize, source: usize, tick: Tick) {
        self.build.borrow_mut().ticks[i] = Some((source, tick));
    }

    pub(crate) fn timestamp_by(
        &self,
        source: usize,
        at: &'static Location<'static>,
        read: graph::ReadTime,
    ) {
        let mut b = self.build.borrow_mut();
        b.sources[source].times.push(read);
        if let Some(other) = b.sources[source].timestamp_by.replace(at) {
            b.problems
                .push(format!("two uses of timestamp_by: {other} and {at}"));
        }
    }

    /// What to do with records that cannot be processed. The default is [`OnError::Retry`].
    pub fn on_error(&self, on_error: OnError) -> &Self {
        self.build.borrow_mut().on_error = on_error;
        self
    }

    /// An encoded `FileDescriptorSet` with the protobuf messages of the application. It is saved next to the state, so
    /// that the `kstreams` command can show it, and the [schema registry](crate::Config::schema_registry) gets its schemas
    /// from there.
    ///
    /// `prost_build` writes it in `build.rs`:
    ///
    /// ```ignore
    /// let out = std::path::PathBuf::from(std::env::var("OUT_DIR")?);
    /// prost_build::Config::new()
    ///     .enable_type_names()
    ///     .file_descriptor_set_path(out.join("descriptors.pb"))
    ///     .compile_protos(&["proto/shop.proto"], &["proto"])?;
    /// ```
    ///
    /// ```ignore
    /// const DESCRIPTORS: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/descriptors.pb"));
    /// let t = Topology::new("shop").descriptors(DESCRIPTORS);
    /// ```
    pub fn descriptors(mut self, file_descriptor_set: &[u8]) -> Self {
        // Protobuf messages can be merged by appending them.
        self.descriptors.extend_from_slice(file_descriptor_set);
        self
    }

    #[track_caller]
    pub(crate) fn read<K: Key, V: Value>(&self, source: usize) -> Stream<'_, K, V> {
        Stream::new(self, Flow::from(source), move |next: Consumer<V>| {
            let s = &mut self.build.borrow_mut().sources[source];
            s.tail = K::TAIL;
            if s.timestamp_by.is_none() {
                s.times.push(can_read::<V>(s.at.is_some()));
            }
            if V::OWN_FORMAT && s.at.is_none() {
                s.needs_schemas = Some(V::schema().to_string());
            }
            s.roots.push(graph::root(
                s.topic.as_str().into(),
                s.at.is_some(),
                s.timestamp_by.is_some(),
                next,
            ));
        })
    }

    /// The sink and the source of a topic between two sub-topologies.
    pub(crate) fn repartition<K: Key>(
        &self,
        name: &str,
        from: &Flow,
        at: &'static Location<'static>,
    ) -> (usize, usize) {
        let topic = format!("{}-{name}-repartition", self.app_id);
        let sink = self.sink::<K, Vec<u8>>(&topic, from);
        let mut b = self.build.borrow_mut();
        b.sinks[sink].moves = true;
        b.sinks[sink].other_keys = true;
        if let Some(SourceDef {
            at: Some(other), ..
        }) = b.sources.iter().find(|s| s.topic == topic)
        {
            let problem =
                format!("`key_by` is used twice with the name {name:?}: {other} and {at}");
            b.problems.push(problem);
        }
        (sink, b.source(name, topic, Some(at)))
    }

    pub(crate) fn sink<K: Key, V: Value>(&self, topic: &str, flow: &Flow) -> usize {
        let mut b = self.build.borrow_mut();
        let same = |s: &&SinkDef| s.topic == topic && s.tail != K::TAIL;
        if b.sinks.iter().any(|s| same(&s)) {
            b.problems
                .push(format!("topic {topic:?} is written with different keys"));
        }
        b.sinks.push(SinkDef {
            topic: topic.to_string(),
            source: flow.source(),
            gates: flow.gates.clone(),
            tail: K::TAIL,
            partitions: None,
            moves: false,
            other_keys: false,
            waits: false,
            value: V::schema(),
            json: V::json_schema(),
            avro: V::avro_type(),
            schema_id: None,
        });
        b.sinks.len() - 1
    }

    /// For a topic whose keys are not those of the stream.
    pub(crate) fn sink_other_keys(&self, sink: usize) {
        self.build.borrow_mut().sinks[sink].other_keys = true;
    }

    /// `repair` writes the value that a key has now. If several steps write to a topic, nobody knows whose it is.
    pub(crate) fn repair(&self, sink: usize, scope: usize, repair: Repair) {
        self.build.borrow_mut().repairs.push((sink, scope, repair));
    }

    pub(crate) fn sink_schema_id(&self, sink: usize, place: SchemaId) {
        self.build.borrow_mut().sinks[sink].schema_id = Some(place);
    }

    /// The types of all topics that are written, except for those that are only for the application itself.
    pub(crate) fn schemas(&self) -> Vec<TopicSchema> {
        let b = self.build.borrow();
        let written = b.sinks.iter().filter(|s| !s.moves);
        let schema = |s: &SinkDef| TopicSchema {
            topic: s.topic.clone(),
            value: s.value.clone(),
            json: s.json.clone(),
            avro: s.avro,
            place: s.schema_id,
        };
        written.map(schema).collect()
    }

    /// Topics whose values can only be read with the schemas of their writers, and the types of these.
    pub(crate) fn needs_schemas(&self) -> Vec<(String, String)> {
        let b = self.build.borrow();
        let of = |s: &SourceDef| Some((s.topic.clone(), s.needs_schemas.clone()?));
        b.sources.iter().filter_map(of).collect()
    }

    /// Registers the schemas of all topics that this application writes. That happens anyway when it starts, unless the
    /// registry is [`lookup_only`](SchemaRegistry::lookup_only). Then CI can do it with this, before the new version is
    /// deployed.
    pub fn register_schemas(
        &self,
        registry: &SchemaRegistry,
    ) -> impl Future<Output = Result<()>> + Send + use<> {
        let (topics, descriptors) = (self.schemas(), self.descriptors.clone());
        let registry = registry.clone().registering();
        async move {
            schemas::register(Some(&registry), &descriptors, topics)
                .await
                .map(drop)
        }
    }

    pub(crate) fn sink_waits(&self, sink: usize) {
        self.build.borrow_mut().sinks[sink].waits = true;
    }

    pub(crate) fn sink_partitions(&self, sink: usize, partitions: i32) {
        self.build.borrow_mut().sinks[sink].partitions = Some(partitions);
    }

    pub(crate) fn store<K: Key, V: Value>(
        &self,
        store: Store<K, V>,
        flow: &Flow,
        at: &'static Location<'static>,
    ) -> usize {
        let info = StoreInfo::new(store.name(), K::schema(), V::schema());
        self.add_store::<V>(info, StoreKind::Keyed, flow, at)
    }

    pub(crate) fn add_store<V: Value>(
        &self,
        info: StoreInfo,
        kind: StoreKind,
        flow: &Flow,
        at: &'static Location<'static>,
    ) -> usize {
        let mut b = self.build.borrow_mut();
        if let Some(other) = b.stores.iter().find(|s| s.info.name == info.name) {
            let problem = format!(
                "two stores have the name {:?}: {} and {at}",
                info.name, other.at
            );
            b.problems.push(problem);
        }
        b.stores.push(StoreDef {
            info,
            sources: flow.sources.clone(),
            part: StorePart {
                kind,
                scopes: flow.scopes.clone(),
                new: || Arc::new(AtomicRefCell::new(Cache::<V>::new())),
                flush: None,
            },
            at,
        });
        b.stores.len() - 1
    }

    /// Another stream looks up its keys in this store.
    pub(crate) fn read_by(&self, store: usize, flow: &Flow) {
        let s = &mut self.build.borrow_mut().stores[store];
        for source in &flow.sources {
            if !s.sources.contains(source) {
                s.sources.push(*source);
            }
        }
        for scope in &flow.scopes {
            if !s.part.scopes.contains(scope) {
                s.part.scopes.push(*scope);
            }
        }
    }

    pub(crate) fn problem(&self, problem: String) {
        self.build.borrow_mut().problems.push(problem);
    }

    pub(crate) fn new_scope(&self) -> usize {
        let mut b = self.build.borrow_mut();
        b.scopes += 1;
        b.scopes
    }

    pub(crate) fn new_gate(&self) -> usize {
        let mut b = self.build.borrow_mut();
        b.gates += 1;
        b.gates - 1
    }

    /// The sinks of a table. They can be added until the topology is complete.
    pub(crate) fn outputs<O: 'static>(&self) -> Arc<Outputs<O>> {
        let outputs = Arc::new(Outputs::new());
        let later = outputs.clone();
        let complete = &mut self.build.borrow_mut().complete;
        complete.push(Box::new(move || later.complete()));
        outputs
    }

    /// The same for those that are written later.
    pub(crate) fn later<O: 'static>(&self) -> Arc<Later<O>> {
        let outputs = Arc::new(Later::new());
        let later = outputs.clone();
        let complete = &mut self.build.borrow_mut().complete;
        complete.push(Box::new(move || later.complete()));
        outputs
    }

    /// What a store writes at each checkpoint.
    pub(crate) fn flush(&self, store: usize, flush: Flush) {
        self.build.borrow_mut().stores[store].part.flush = Some(flush);
    }

    pub(crate) fn external_sink<K: Key, V: Value>(
        &self,
        source: usize,
        name: &str,
        table: bool,
        sink: impl ExactlyOnceSink<Item = SinkRecord<K, V>>,
        at: &'static Location<'static>,
    ) -> usize {
        let mut b = self.build.borrow_mut();
        if let Err(e) = sink.validate_binding(&self.app_id, name, table) {
            b.problems.push(format!("sink {name:?}: {e:#}: {at}"));
        }
        drop(b);
        self.add_external(source, Binding::new(name, table, sink), at)
    }

    pub(crate) fn add_external(
        &self,
        source: usize,
        binding: Binding,
        at: &'static Location<'static>,
    ) -> usize {
        let mut b = self.build.borrow_mut();
        let name = &binding.name;
        if name.is_empty() || name.contains('\0') {
            b.problems.push(format!("invalid sink name {name:?}: {at}"));
        }
        if let Some((_, _, other)) = b.external.iter().find(|(_, b, _)| b.name == *name) {
            let problem = format!("two sinks have the name {name:?}: {other} and {at}");
            b.problems.push(problem);
        }
        b.external.push((source, binding, at));
        b.external.len() - 1
    }

    /// Everything in this topic goes to that sink, also records without a value.
    pub(crate) fn forward<K: Key>(&self, source: usize, external: usize) {
        let s = &mut self.build.borrow_mut().sources[source];
        s.tail = K::TAIL;
        s.times.push(Arc::new(|_, r| Some(r.timestamp)));
        s.roots.insert(s.tables, graph::forward(external));
        s.tables += 1;
    }

    /// Both sources have to be in the same task.
    pub(crate) fn same_task(&self, a: usize, b: usize) {
        let mut build = self.build.borrow_mut();
        let (a, b) = (build.first(a), build.first(b));
        build.sources[a.max(b)].same_as = a.min(b);
    }

    pub(crate) fn tee<V: Send + 'static>(&self, clone: fn(&V) -> V) -> Arc<Tee<V>> {
        let tee = self.tee_without_clone();
        tee.clone_with(clone);
        tee
    }

    pub(crate) fn tee_without_clone<V: Send + 'static>(&self) -> Arc<Tee<V>> {
        let tee = Arc::new(Tee::new());
        let later = tee.clone();
        let complete = &mut self.build.borrow_mut().complete;
        complete.push(Box::new(move || later.complete()));
        tee
    }

    /// Splits the topology into sub-topologies, in the order of the data flow.
    pub(crate) fn subs(&self) -> Result<Vec<SubTopology>> {
        self.build.take().finish()
    }
}

impl Build {
    fn source(
        &mut self,
        name: &str,
        topic: String,
        at: Option<&'static Location<'static>>,
    ) -> usize {
        self.sources.push(SourceDef {
            name: name.to_string(),
            topic,
            same_as: self.sources.len(),
            roots: Vec::new(),
            times: Vec::new(),
            tables: 0,
            tail: 0,
            timestamp_by: None,
            at,
            needs_schemas: None,
        });
        self.sources.len() - 1
    }

    /// The first source of the same task.
    fn first(&self, mut source: usize) -> usize {
        while self.sources[source].same_as != source {
            source = self.sources[source].same_as;
        }
        source
    }

    fn finish(mut self) -> Result<Vec<SubTopology>> {
        for complete in std::mem::take(&mut self.complete) {
            complete();
        }
        for s in &self.sources {
            if let Some(at) = s.timestamp_by
                && (s.roots.len() != 1 || self.sinks.iter().any(|out| out.topic == s.topic))
            {
                self.problems.push(format!(
                    "timestamp_by at {at}: read the outside topic {:?} once, before branching",
                    s.topic
                ));
            }
        }
        let mut subs = Vec::new();
        for first in 0..self.sources.len() {
            if self.first(first) == first {
                subs.push(self.sub(first));
            }
        }
        for (i, s) in subs.iter().enumerate() {
            if subs[..i].iter().any(|other| other.name == s.name) {
                let problem = format!("two parts of the topology have the name {:?}", s.name);
                self.problems.push(problem);
            }
        }
        if !self.problems.is_empty() {
            bail!("the topology is not valid: {}", self.problems.join("; "));
        }
        in_order(subs)
    }

    /// The sub-topology that starts with this source.
    fn sub(&mut self, first: usize) -> SubTopology {
        let member = |b: &Build, source: usize| b.first(source) == first;
        let sources: Vec<_> = (0..self.sources.len())
            .filter(|s| member(self, *s))
            .collect();
        let stores: Vec<_> = (0..self.stores.len())
            .filter(|s| member(self, self.stores[*s].sources[0]))
            .collect();
        let mut sinks: Vec<String> = Vec::new();
        let mut tails = Vec::new();
        let mut sink_index = |topic: &str, tail: usize| {
            sinks.iter().position(|t| t == topic).unwrap_or_else(|| {
                sinks.push(topic.to_string());
                tails.push(tail);
                sinks.len() - 1
            })
        };
        // Numbers of other sub-topologies are never used.
        const OTHER: usize = usize::MAX;
        let sink_at: Vec<_> = (self.sinks.iter())
            .map(|s| match member(self, s.source) {
                true => sink_index(&s.topic, s.tail),
                false => OTHER,
            })
            .collect();
        let mut gates: Vec<Arc<Gate>> = Vec::new();
        for s in self.sinks.iter().filter(|s| member(self, s.source)) {
            gates.extend(s.gates.iter().cloned());
        }
        let on_error = match &self.on_error {
            OnError::Retry => Policy::Fail,
            OnError::Skip => Policy::Skip,
            OnError::DeadLetters(topic) => Policy::DeadLetters(sink_index(topic, 0)),
        };
        let mut store_at = vec![OTHER; self.stores.len()];
        for (local, global) in stores.iter().enumerate() {
            store_at[*global] = local;
        }
        let mut external_at = vec![OTHER; self.external.len()];
        let mut external = Vec::new();
        for (global, (source, sink, _)) in self.external.iter().enumerate() {
            if member(self, *source) {
                external_at[global] = external.len();
                external.push(sink.clone());
            }
        }
        let mut call_at = vec![OTHER; self.calls.len()];
        let mut calls = Vec::new();
        for (global, (source, max)) in self.calls.iter().enumerate() {
            if member(self, *source) {
                call_at[global] = calls.len();
                calls.push(*max);
            }
        }
        let only_one = |sink: usize| {
            let topic = &self.sinks[sink].topic;
            self.sinks.iter().filter(|s| s.topic == *topic).count() == 1
        };
        let repairs = (self.repairs.iter())
            .filter(|(sink, ..)| member(self, self.sinks[*sink].source) && only_one(*sink))
            .map(|(sink, scope, repair)| (sink_at[*sink], *scope, repair.clone()))
            .collect();
        let parts = Parts {
            processors: self.processors.clone(),
            repairs,
            calls,
            call_at,
            ticks: self
                .ticks
                .iter()
                .flatten()
                .filter(|(s, _)| member(self, *s))
                .map(|(_, tick)| tick.clone())
                .collect(),
            sources: sources
                .iter()
                .map(|&s| SourcePart {
                    topic: self.sources[s].topic.clone(),
                    internal: self.sources[s].at.is_some(),
                    extracts_time: self.sources[s].timestamp_by.is_some(),
                    table: self.sources[s].tables > 0,
                    needs_schemas: self.sources[s].needs_schemas.is_some(),
                    roots: std::mem::take(&mut self.sources[s].roots),
                    times: std::mem::take(&mut self.sources[s].times),
                    stores: (stores.iter())
                        .filter(|i| self.stores[**i].sources.contains(&s))
                        .filter(|i| self.stores[**i].part.scopes.contains(&0))
                        .map(|i| store_at[*i])
                        .collect(),
                })
                .collect(),
            stores: stores
                .iter()
                .map(|&s| self.stores[s].part.clone())
                .collect(),
            store_at,
            sink_at,
            internal: self.sinks.iter().map(|s| s.moves).collect(),
            schemas: Default::default(),
            external,
            external_at,
            on_error,
            gates: self.gates,
            sent_behind: gates,
        };
        let parts = Arc::new(parts);
        // Whether nobody else writes to the partition of a task, if there are as many as of the sources.
        let dead_letters = match &self.on_error {
            OnError::DeadLetters(topic) => Some(topic),
            _ => None,
        };
        let is_own = |topic: &String| {
            let mut all = self.sinks.iter().filter(|s| s.topic == *topic);
            dead_letters != Some(topic) && all.all(|s| !s.other_keys && member(self, s.source))
        };
        let is_early = |topic: &String| {
            let mut all = self.sinks.iter().filter(|s| s.topic == *topic);
            all.all(|s| !s.waits)
        };
        let of = |topic: &String| {
            let mut all = self.sinks.iter().filter(|s| s.topic == *topic);
            all.find_map(|s| s.partitions)
        };
        SubTopology {
            own_sinks: sinks.iter().map(is_own).collect(),
            early_sinks: sinks.iter().map(is_early).collect(),
            sink_partitions: sinks.iter().map(of).collect(),
            // Not the first one in the code, so that moving code around does not change the name.
            name: (sources.iter().map(|s| self.sources[*s].name.clone()).min())
                .expect("at least the first one"),
            sources: parts.sources.iter().map(|s| s.topic.clone()).collect(),
            first: sources
                .iter()
                .map(|s| self.sources[*s].tables > 0)
                .collect(),
            same_keys: stores.iter().any(|s| self.stores[*s].needs_same_keys()),
            source_tails: sources.iter().map(|s| self.sources[*s].tail).collect(),
            sinks,
            tails,
            stores: stores
                .iter()
                .map(|&s| self.stores[s].info.clone())
                .collect(),
            processor: Arc::new(move |partition| Box::new(Graph::new(parts.clone(), partition))),
        }
    }
}

/// Sorts sub-topologies such that a topic is written by those that come before its readers. So there are no
/// cycles, which is what `proofs/KStreams/Network.lean` relies on.
fn in_order(mut subs: Vec<SubTopology>) -> Result<Vec<SubTopology>> {
    let mut out: Vec<SubTopology> = Vec::new();
    while !subs.is_empty() {
        let written = |t: &String| subs.iter().any(|s| s.sinks.contains(t));
        let ready = (subs.iter()).position(|s| !s.sources.iter().any(written));
        let Some(ready) = ready else {
            let flow =
                |s: &SubTopology| format!("{} -> {}", s.sources.join(", "), s.sinks.join(", "));
            let flows: Vec<_> = subs.iter().map(flow).collect();
            bail!("the topology has a cycle: {}", flows.join("; "));
        };
        out.push(subs.remove(ready));
    }
    Ok(out)
}

/// The work of one task. Each task has its own instance, so there is no need for locks.
pub trait TaskProcessor: Send {
    #[doc(hidden)]
    fn set_schemas(&mut self, _schemas: &Arc<Schemas>) {}

    /// Whether the schemas of the records have to be loaded before anything else is done with them.
    #[doc(hidden)]
    fn needs_schemas(&self, _source: usize) -> bool {
        false
    }

    #[doc(hidden)]
    fn external_sinks(&self) -> &[Binding] {
        &[]
    }

    fn stores(&self) -> Vec<&dyn StateStore> {
        Vec::new()
    }

    /// Where each of the stores gets what is not in memory.
    #[doc(hidden)]
    fn connect(&mut self, _loaders: Vec<Loader>) {}

    /// Called for each record of a chunk before `process`, to name the keys it will need with
    /// [`Cache::want`]. `source` is the index of the topic in the sub-topology.
    fn prefetch(&mut self, _source: usize, _record: &RawRecord<'_>) -> Result<()> {
        Ok(())
    }

    /// The same for many of them.
    #[doc(hidden)]
    fn prefetch_all(&mut self, source: usize, records: &[RawRecord<'_>]) -> Result<()> {
        records.iter().try_for_each(|r| self.prefetch(source, r))
    }

    /// What decides about the order of records from several sources (T-6).
    #[doc(hidden)]
    fn timestamp(&self, _source: usize, record: &RawRecord<'_>) -> i64 {
        record.timestamp
    }

    /// Called for the same records in the same order. Returns whether something is left to do that may wait. Then
    /// `settle` does it, before anything else happens.
    fn process(
        &mut self,
        source: usize,
        record: &RawRecord<'_>,
        output: &mut Output,
    ) -> Result<bool>;

    /// Whether all state is in memory, so that nobody has to wait for it.
    #[doc(hidden)]
    fn set_complete(&mut self, complete: bool) {
        for s in self.stores() {
            s.set_complete(complete);
        }
    }

    /// Whether functions may have to wait for state that `prefetch` has not named. Then those for other keys can go on
    /// meanwhile (F-6): instead of `process`, there is `note_time` and `start` for each record, and `poll_next` until all
    /// of them are done.
    #[doc(hidden)]
    fn may_wait(&self) -> bool {
        false
    }

    /// Moves the time of the task on to that of this record.
    #[doc(hidden)]
    fn note_time(&mut self, _source: usize, _record: &RawRecord<'_>, _output: &mut Output) {}

    /// Whether the record can start, if there are `most` at the same time.
    #[doc(hidden)]
    fn has_room(&self, _record: &RawRecord<'_>, _most: usize) -> bool {
        true
    }

    #[doc(hidden)]
    fn start(&mut self, _source: usize, _record: &RawRecord<'_>, _output: &Output) {
        unreachable!()
    }

    /// Waits until the first of those that have started is done. `None` if there are none.
    #[doc(hidden)]
    fn poll_next(
        &mut self,
        _cx: &mut Context<'_>,
        _output: &mut Output,
    ) -> Poll<Option<Result<()>>> {
        Poll::Ready(None)
    }

    /// Calls that have to be finished before the next checkpoint, if there can be any.
    #[doc(hidden)]
    fn calls(&mut self) -> Option<&mut crate::calls::Calls> {
        None
    }

    /// Goes on with a result.
    #[doc(hidden)]
    fn finish<'x>(
        &'x mut self,
        _answered: crate::calls::Answered,
        _output: &'x mut Output,
    ) -> BoxFuture<'x, Result<()>> {
        unreachable!()
    }

    #[doc(hidden)]
    fn has_ticks(&self) -> bool {
        false
    }

    /// For each of them, see `Tick::id`.
    #[doc(hidden)]
    fn tick_ids(&self) -> Vec<Option<u32>> {
        Vec::new()
    }

    #[doc(hidden)]
    fn advance_record(&mut self, _source: usize, _record: &RawRecord<'_>, _output: &mut Output) {}

    /// Whether everything that is sent from here on has at least this time, except for late records.
    #[doc(hidden)]
    fn sent_time(&self, now: i64) -> i64 {
        now
    }

    #[doc(hidden)]
    fn due(&self, _start: usize, _before: i64, _now: i64) -> Option<usize> {
        None
    }

    /// The sinks with values that can be written again, see `repair`.
    #[doc(hidden)]
    fn repairs(&self) -> Vec<usize> {
        Vec::new()
    }

    /// Writes the value again that a key of a table has now.
    #[doc(hidden)]
    fn repair<'x>(
        &'x mut self,
        _sink: usize,
        _key: &'x [u8],
        _output: &'x mut Output,
    ) -> BoxFuture<'x, Result<()>> {
        unreachable!()
    }

    /// From here on there are spans, and for every so many records that have no trace it starts one. Not for 0.
    #[doc(hidden)]
    fn trace(&mut self, _spans: Arc<crate::telemetry::Spans>, _one_in: u64) {}

    /// How many windows a tick closes at once.
    #[doc(hidden)]
    fn set_round(&mut self, _windows: usize, _bug: Option<crate::runtime::Bug>) {}

    #[doc(hidden)]
    fn tick<'x>(
        &'x mut self,
        _i: usize,
        _partitions: i32,
        _output: &'x mut Output,
    ) -> BoxFuture<'x, Result<Ticked>> {
        unreachable!()
    }

    /// Tables are also written between two checkpoints.
    #[doc(hidden)]
    fn track_tables(&mut self) {}

    /// Whether there is something for `send_tables(When::Early)`.
    #[doc(hidden)]
    fn has_unsent_tables(&self, _output: &Output) -> bool {
        false
    }

    /// Writes what has changed in tables. Before each checkpoint this is called for both kinds of outputs.
    #[doc(hidden)]
    fn send_tables(&mut self, _output: &mut Output, _when: When) {}
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoreInfo {
    pub name: String,
    pub key: KeySchema,
    pub value: ValueSchema,
    /// Its name comes from the code. So if it is new, it may be another one that got a new name.
    #[serde(skip)]
    pub may_be_renamed: bool,
}

impl StoreInfo {
    pub fn new(name: impl Into<String>, key: KeySchema, value: ValueSchema) -> Self {
        StoreInfo {
            name: name.into(),
            key,
            value,
            may_be_renamed: false,
        }
    }
}

/// Makes the processor for a partition.
pub type NewProcessor = Arc<dyn Fn(i32) -> Box<Graph> + Send + Sync>;

/// A part of the topology that needs no repartitioning.
#[derive(Clone)]
pub struct SubTopology {
    pub name: String,
    /// All need the same number of partitions.
    pub sources: Vec<String>,
    /// For each source, whether its records come before others with the same time: if it is read as a table.
    pub first: Vec<bool>,
    /// Whether they share state for each key, such as those of a join. Then a key has to be in the same partition of all.
    pub same_keys: bool,
    /// See `Key::TAIL`, for each source.
    pub source_tails: Vec<usize>,
    /// Topics to write to. They are created if they do not exist.
    pub sinks: Vec<String>,
    /// See `Key::TAIL`, for each of them.
    pub tails: Vec<usize>,
    /// How many partitions they get if they are created, if not as many as the sources.
    pub sink_partitions: Vec<Option<i32>>,
    /// Those to which no other part of the application writes, and that have the keys of the task. If they have as
    /// many partitions as the sources, each task has one of its own.
    pub own_sinks: Vec<bool>,
    /// Those of them that are written before the checkpoint.
    pub early_sinks: Vec<bool>,
    pub stores: Vec<StoreInfo>,
    pub processor: NewProcessor,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sub(name: &str, sources: &[&str], sinks: &[&str]) -> SubTopology {
        let names = |t: &[&str]| t.iter().map(|t| t.to_string()).collect();
        SubTopology {
            name: name.into(),
            sources: names(sources),
            first: vec![false; sources.len()],
            same_keys: false,
            source_tails: vec![0; sources.len()],
            tails: vec![0; sinks.len()],
            sink_partitions: vec![None; sinks.len()],
            own_sinks: vec![true; sinks.len()],
            early_sinks: vec![true; sinks.len()],
            sinks: names(sinks),
            stores: Vec::new(),
            processor: Arc::new(|_| unreachable!("only testing the topology")),
        }
    }

    #[test]
    fn sorted_by_data_flow_and_cycles_are_rejected() {
        let a = sub("a", &["in"], &["x", "y"]);
        let b = sub("b", &["x"], &["y"]);
        let c = sub("c", &["x", "y"], &["out"]);
        let sorted = in_order(vec![c, b, a.clone()]).unwrap();
        let names: Vec<_> = sorted.iter().map(|s| &s.name[..]).collect();
        assert_eq!(names, ["a", "b", "c"]);
        assert!(in_order(vec![a, sub("d", &["y"], &["in"])]).is_err());
        assert!(in_order(vec![sub("e", &["x"], &["x"])]).is_err());
    }

    const IN: Topic<String, u64> = Topic::new("in");
    const OTHER: Topic<String, u64> = Topic::new("other");
    const OUT: Topic<String, u64> = Topic::new("out");

    #[test]
    fn one_part_per_group_of_sources() {
        let t = Topology::new("app");
        let moved = t.stream(OTHER).key_by("moved", |v| v.to_string());
        t.stream(IN).merge(moved).count("counts").to(OUT);
        t.stream(IN).map(|v| v + 1).to(OUT);
        let subs = t.subs().unwrap();
        let parts: Vec<_> = (subs.iter())
            .map(|s| {
                (
                    &s.name[..],
                    s.sources.join(" "),
                    s.sinks.join(" "),
                    s.stores.len(),
                )
            })
            .collect();
        let moved = "app-moved-repartition";
        assert_eq!(
            parts,
            [
                ("other", "other".into(), moved.to_string(), 0),
                ("in", format!("{moved} in"), "out".into(), 1),
            ]
        );
    }

    #[test]
    fn merged_streams_share_their_state() {
        let t = Topology::new("app");
        t.stream(IN)
            .merge(t.stream(OTHER))
            .reduce("sums", |a, b| a + b)
            .to(OUT);
        let mut app = crate::testing::TestDriver::new(t);
        app.send(IN, "k", 1u64);
        app.send(OTHER, "k", 10u64);
        app.send(IN, "k", 100u64);
        assert_eq!(app.received(OUT), [("k".to_string(), 111)]);
    }

    #[test]
    fn problems_are_reported_with_their_place() {
        let t = Topology::new("app");
        t.stream(IN).count("same");
        t.stream(OTHER).count("same");
        let error = t.subs().err().unwrap().to_string();
        assert!(error.contains("\"same\""), "{error}");
        assert_eq!(error.matches("topology.rs:").count(), 2, "{error}");
        let t = Topology::new("app");
        t.stream(IN).key_by("same", |v| *v).for_each(|_| {});
        t.stream(OTHER).key_by("same", |v| *v).for_each(|_| {});
        let error = t.subs().err().unwrap().to_string();
        assert!(error.contains("`key_by` is used twice"), "{error}");
        assert_eq!(error.matches("topology.rs:").count(), 2, "{error}");
        let t = Topology::new("app");
        t.stream(IN).to(IN);
        let error = t.subs().err().unwrap().to_string();
        assert!(error.contains("cycle: in -> in"), "{error}");
    }
}
