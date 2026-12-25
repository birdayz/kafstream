//! Describes what an application does, as a list of sub-topologies.

use std::marker::PhantomData;
use std::sync::Arc;

use futures::future::BoxFuture;
use kafka_client::records::Record;
use prost::{Message, Name};

use crate::Result;
use crate::output::Output;
use crate::store::{Slot, StateStore, Store};
use crate::task::CustomTask;

/// The work of one task. Each task has its own instance, so there is no need for locks.
pub trait Processor: Send {
    fn stores(&mut self) -> Vec<&mut dyn StateStore> {
        Vec::new()
    }

    /// Called for each record of a chunk before `process`, to name the keys it will need with
    /// [`Store::want`].
    fn prefetch(&mut self, _record: &Record<'_>) -> Result<()> {
        Ok(())
    }

    /// Called for the same records in the same order.
    fn process(&mut self, record: &Record<'_>, output: &mut Output) -> Result<()>;

    /// Called before each checkpoint. Output from here belongs to that checkpoint.
    fn before_checkpoint(&mut self, _output: &mut Output) -> Result<()> {
        Ok(())
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct StoreInfo {
    pub name: String,
    /// Full name of the protobuf message.
    pub value_type: String,
}

pub type NewProcessor = Arc<dyn Fn() -> Box<dyn Processor> + Send + Sync>;
pub type NewCustom = Arc<dyn Fn(CustomTask) -> BoxFuture<'static, Result<()>> + Send + Sync>;

#[derive(Clone)]
pub enum Work {
    /// One task per partition of the sources.
    Process(NewProcessor),
    /// A single task that does everything itself, including its own progress tracking.
    Custom(NewCustom),
}

/// A part of the topology that needs no repartitioning.
#[derive(Clone)]
pub struct SubTopology {
    pub name: String,
    /// All need the same number of partitions.
    pub sources: Vec<String>,
    /// Topics to write to. They are created if they do not exist.
    pub sinks: Vec<String>,
    pub stores: Vec<StoreInfo>,
    pub work: Work,
}

pub struct Topology {
    pub(crate) app_id: String,
    pub(crate) subs: Vec<SubTopology>,
    pub(crate) descriptors: Vec<u8>,
}

impl Topology {
    /// The application ID names the consumer group and the location of the state.
    pub fn new(app_id: &str) -> Self {
        Topology {
            app_id: app_id.to_string(),
            subs: Vec::new(),
            descriptors: Vec::new(),
        }
    }

    /// An encoded `FileDescriptorSet` with the message types of the stores. It is saved next to the
    /// state, so that other tools can read it.
    pub fn descriptors(&mut self, file_descriptor_set: &[u8]) -> &mut Self {
        // Protobuf messages can be merged by appending them.
        self.descriptors.extend_from_slice(file_descriptor_set);
        self
    }

    pub fn add(&mut self, sub: SubTopology) -> &mut Self {
        self.subs.push(sub);
        self
    }

    pub fn stream<V: Message + Default>(&mut self, topic: &str) -> Stream<'_, V> {
        Stream {
            topology: self,
            topic: topic.to_string(),
            filter: None,
            _value: PhantomData,
        }
    }
}

type Filter<V> = Arc<dyn Fn(&V) -> bool + Send + Sync>;

pub struct Stream<'t, V> {
    topology: &'t mut Topology,
    topic: String,
    filter: Option<Filter<V>>,
    _value: PhantomData<fn(V)>,
}

/// When an aggregation sends the new value of a key to its topic.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Emit {
    /// After every input record.
    EveryChange,
    /// Once per checkpoint, for each key that changed.
    OnCheckpoint,
}

impl<'t, V: Message + Default + 'static> Stream<'t, V> {
    pub fn filter(mut self, f: impl Fn(&V) -> bool + Send + Sync + 'static) -> Self {
        self.filter = Some(match self.filter.take() {
            None => Arc::new(f),
            Some(first) => Arc::new(move |v| first(v) && f(v)),
        });
        self
    }

    /// Gives each record a new key and moves it to the partition of that key, through a topic of its
    /// own. The next step runs in a separate sub-topology.
    pub fn rekey(
        self,
        name: &str,
        key: impl Fn(&V, &mut Vec<u8>) + Send + Sync + 'static,
    ) -> Stream<'t, V> {
        let topic = format!("{}-{name}-repartition", self.topology.app_id);
        let key = Arc::new(key);
        let filter = self.filter;
        self.topology.add(SubTopology {
            name: name.to_string(),
            sources: vec![self.topic],
            sinks: vec![topic.clone()],
            stores: Vec::new(),
            work: Work::Process(Arc::new(move || {
                Box::new(Rekey {
                    filter: filter.clone(),
                    key: key.clone(),
                    buf: Vec::new(),
                })
            })),
        });
        Stream {
            topology: self.topology,
            topic,
            filter: None,
            _value: PhantomData,
        }
    }

    /// Keeps one value per key and updates it with each record.
    pub fn aggregate<A: Message + Default + Name + 'static>(
        self,
        name: &str,
        update: impl Fn(&mut A, &V) + Send + Sync + 'static,
    ) -> Table<'t, A> {
        let update = Arc::new(update);
        let filter = self.filter;
        let store = name.to_string();
        let make = move |emit: Option<Emit>| -> Box<dyn Processor> {
            Box::new(Aggregate {
                store: Store::<A>::new(&store),
                slots: Vec::new(),
                next: 0,
                filter: filter.clone(),
                update: update.clone(),
                emit,
                timestamp: 0,
            })
        };
        let make = Arc::new(make);
        let no_emit = make.clone();
        self.topology.add(SubTopology {
            name: name.to_string(),
            sources: vec![self.topic],
            sinks: Vec::new(),
            stores: vec![StoreInfo {
                name: name.to_string(),
                value_type: A::full_name(),
            }],
            work: Work::Process(Arc::new(move || no_emit(None))),
        });
        Table {
            topology: self.topology,
            make,
            _value: PhantomData,
        }
    }
}

pub struct Table<'t, A> {
    topology: &'t mut Topology,
    make: Arc<dyn Fn(Option<Emit>) -> Box<dyn Processor> + Send + Sync>,
    _value: PhantomData<fn(A)>,
}

impl<A> Table<'_, A> {
    /// Also writes the changes to a topic.
    pub fn to(self, topic: &str, emit: Emit) {
        let sub = self
            .topology
            .subs
            .last_mut()
            .expect("the aggregation added it");
        sub.sinks = vec![topic.to_string()];
        sub.work = Work::Process(Arc::new(move || (self.make)(Some(emit))));
    }
}

struct Rekey<V, K> {
    filter: Option<Filter<V>>,
    key: Arc<K>,
    buf: Vec<u8>,
}

impl<V: Message + Default, K: Fn(&V, &mut Vec<u8>) + Send + Sync> Processor for Rekey<V, K> {
    fn process(&mut self, record: &Record<'_>, output: &mut Output) -> Result<()> {
        let Some(bytes) = record.value else {
            return Ok(());
        };
        let value = V::decode(bytes)?;
        if self.filter.as_ref().is_none_or(|f| f(&value)) {
            self.buf.clear();
            (self.key)(&value, &mut self.buf);
            output.send(0, record.timestamp, &self.buf, Some(bytes));
        }
        Ok(())
    }
}

struct Aggregate<V, A, U> {
    store: Store<A>,
    /// One per record of the current chunk, so that each key is looked up only once.
    slots: Vec<Slot>,
    next: usize,
    filter: Option<Filter<V>>,
    update: Arc<U>,
    emit: Option<Emit>,
    timestamp: i64,
}

impl<V, A, U> Processor for Aggregate<V, A, U>
where
    V: Message + Default,
    A: Message + Default,
    U: Fn(&mut A, &V) + Send + Sync,
{
    fn stores(&mut self) -> Vec<&mut dyn StateStore> {
        vec![&mut self.store]
    }

    fn prefetch(&mut self, record: &Record<'_>) -> Result<()> {
        if self.next > 0 {
            self.slots.clear();
            self.next = 0;
        }
        self.slots
            .push(self.store.want(record.key.unwrap_or_default()));
        Ok(())
    }

    fn process(&mut self, record: &Record<'_>, output: &mut Output) -> Result<()> {
        let slot = self.slots[self.next];
        self.next += 1;
        let Some(bytes) = record.value else {
            return Ok(());
        };
        let value = V::decode(bytes)?;
        if self.filter.as_ref().is_some_and(|f| !f(&value)) {
            return Ok(());
        }
        self.timestamp = self.timestamp.max(record.timestamp);
        let state = self.store.get_mut(slot).get_or_insert_default();
        (self.update)(state, &value);
        if self.emit == Some(Emit::EveryChange) {
            output.send_message(
                0,
                record.timestamp,
                record.key.unwrap_or_default(),
                Some(&*state),
            );
        }
        Ok(())
    }

    fn before_checkpoint(&mut self, output: &mut Output) -> Result<()> {
        if self.emit == Some(Emit::OnCheckpoint) {
            for (key, value) in self.store.changed() {
                output.send_message(0, self.timestamp, key, value);
            }
        }
        Ok(())
    }
}
