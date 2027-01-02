//! Tables that are written less often than with each checkpoint (A-31 in `docs/spec`).
//!
//! The keys that changed since they were written last are in a store. So they are part of the checkpoint, and none is
//! forgotten in a crash.

use std::panic::Location;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use crate::graph::{Cx, Out, Repair};
use crate::stream::Flow;
use crate::tick::{Fired, Tick};
use crate::topology::{StoreInfo, Topology};
use crate::window::{NOTES, SHARED, millis};
use crate::{KeySchema, Result, SchemaId, Value};

pub(crate) type Start = Box<dyn FnOnce(&Topology, i64)>;

/// Records on their way to a topic. Nothing has to be done with it.
pub struct ToTopic<'t> {
    topology: &'t Topology,
    sink: usize,
}

impl<'t> ToTopic<'t> {
    pub(crate) fn new(topology: &'t Topology, sink: usize) -> Self {
        ToTopic { topology, sink }
    }

    /// Sends nothing before the checkpoint that confirms it.
    ///
    /// With [`AtLeastOnce`](crate::Guarantee::AtLeastOnce), this keeps the topic transactional:
    /// `read_committed` readers see each result once, at the checkpoint.
    ///
    /// With the default guarantee this is for readers that cannot deal with results taken back after a crash and cannot use
    /// `read_committed`. They get everything later, on average by half of the
    /// [`checkpoint_interval`](crate::Config::checkpoint_interval).
    ///
    /// This is not as safe as `read_committed`: if the application crashes in the short time between sending and
    /// confirming, somebody can still see results that do not count.
    ///
    /// ```
    /// # use kafstream::{Topic, Topology};
    /// # const PAYMENTS: Topic<String, u64> = Topic::new("payments");
    /// # const LARGE: Topic<String, u64> = Topic::new("large");
    /// # let t = Topology::new("app");
    /// t.stream(PAYMENTS).filter(|cents| *cents > 100_000).to(LARGE).confirmed();
    /// ```
    pub fn confirmed(self) -> Self {
        self.topology.sink_waits(self.sink);
        self
    }

    /// Where records of this topic have the ID of their schema, if this is another place than for
    /// [the others](crate::SchemaRegistry::schema_id).
    ///
    /// ```
    /// # use kafstream::{SchemaId, Topic, Topology};
    /// # const PAYMENTS: Topic<String, u64> = Topic::new("payments");
    /// # const LARGE: Topic<String, u64> = Topic::new("large");
    /// # let t = Topology::new("app");
    /// t.stream(PAYMENTS).to(LARGE).schema_id(SchemaId::Prefix);
    /// ```
    pub fn schema_id(self, place: SchemaId) -> Self {
        self.topology.sink_schema_id(self.sink, place);
        self
    }
}

/// A table on its way to a topic or sink. Nothing has to be done with it.
pub struct Sending<'t> {
    topology: &'t Topology,
    /// If it is a topic.
    sink: Option<usize>,
    /// `None` if this is not possible.
    later: Option<Start>,
    at: &'static Location<'static>,
}

impl<'t> Sending<'t> {
    pub(crate) fn new(
        topology: &'t Topology,
        sink: Option<usize>,
        later: Option<Start>,
        at: &'static Location<'static>,
    ) -> Self {
        Sending {
            topology,
            sink,
            later,
            at,
        }
    }

    /// Writes the newest value of each key at most this often, instead of once per checkpoint.
    ///
    /// The state is still saved with each checkpoint. This only saves records, for example if a dashboard needs new
    /// values every ten seconds. The time is that of the task, as for windows.
    ///
    /// ```
    /// # use kafstream::{Topic, Topology, testing::TestDriver};
    /// # use std::time::Duration;
    /// # const VISITS: Topic<String, String> = Topic::new("visits");
    /// # const COUNTS: Topic<String, u64> = Topic::new("counts");
    /// # let t = Topology::new("app");
    /// t.stream(VISITS)
    ///     .count("visits")
    ///     .to(COUNTS)
    ///     .every(Duration::from_secs(10));
    /// # let mut app = TestDriver::new(t);
    /// # app.send(VISITS, "ann", "/");
    /// # app.send(VISITS, "ann", "/cart");
    /// # assert_eq!(app.received(COUNTS), []);
    /// # app.advance(Duration::from_secs(60));
    /// # assert_eq!(app.received(COUNTS), [("ann".into(), 2)]);
    /// ```
    pub fn every(mut self, interval: Duration) -> Self {
        let at = self.at;
        let problem = |p: String| self.topology.problem(format!("every, for {at}: {p}"));
        match (millis(interval, "the interval"), self.later.take()) {
            (Err(e), _) => problem(format!("{e:#}")),
            (_, None) => problem(
                "a session gets another key with each record, so it is always written with the checkpoint"
                    .into(),
            ),
            (Ok(ms), Some(later)) => later(self.topology, ms),
        }
        self
    }

    /// Sends nothing to the topic before the checkpoint that confirms it, see [`ToTopic::confirmed`]. Sinks never get
    /// anything before that.
    ///
    /// ```
    /// # use kafstream::{Topic, Topology};
    /// # const VISITS: Topic<String, String> = Topic::new("visits");
    /// # const COUNTS: Topic<String, u64> = Topic::new("counts");
    /// # let t = Topology::new("app");
    /// t.stream(VISITS).count("visits").to(COUNTS).confirmed();
    /// ```
    pub fn confirmed(self) -> Self {
        if let Some(sink) = self.sink {
            self.topology.sink_waits(sink);
        }
        self
    }

    /// Where records of this topic have the ID of their schema, see [`ToTopic::schema_id`].
    pub fn schema_id(self, place: SchemaId) -> Self {
        match self.sink {
            Some(sink) => self.topology.sink_schema_id(sink, place),
            None => (self.topology).problem(format!(
                "schema_id, for {}: only topics have schemas in the registry",
                self.at
            )),
        }
        self
    }
}

/// The outputs of a table that are written later.
pub(crate) struct Later<O> {
    new: Mutex<Vec<LaterOut<O>>>,
    all: OnceLock<Vec<LaterOut<O>>>,
}

pub(crate) struct LaterOut<O> {
    /// The store with the keys that have changed.
    changed: usize,
    name: String,
    pub out: Arc<Out<O>>,
}

impl<O> Clone for LaterOut<O> {
    fn clone(&self) -> Self {
        LaterOut {
            changed: self.changed,
            name: self.name.clone(),
            out: self.out.clone(),
        }
    }
}

/// So that no key is empty, and all are between two others.
fn entry(key: &[u8]) -> Vec<u8> {
    [&[0], key].concat()
}

impl<O: 'static> Later<O> {
    pub fn new() -> Self {
        Later {
            new: Mutex::default(),
            all: OnceLock::new(),
        }
    }

    pub fn complete(&self) {
        let all = std::mem::take(&mut *self.new.lock().expect("no panics here"));
        let _ = self.all.set(all);
    }

    /// `name` is that of the output.
    pub fn add(
        &self,
        topology: &Topology,
        name: &str,
        flow: &Flow,
        out: Out<O>,
        at: &'static Location<'static>,
    ) -> LaterOut<O> {
        let info = StoreInfo::new(
            format!("{name}{NOTES}"),
            KeySchema::Struct(vec![KeySchema::Bytes]),
            <()>::schema(),
        );
        let out = LaterOut {
            changed: topology.add_store::<(), ()>(info, SHARED, flow, at),
            name: name.to_string(),
            out: Arc::new(out),
        };
        self.new.lock().expect("no panics here").push(out.clone());
        out
    }

    /// The value of the key has changed.
    pub fn note(&self, cx: &mut Cx<'_>, key: &[u8]) {
        for out in self.all.get().into_iter().flatten() {
            out.note(cx, key);
        }
    }

    /// Makes sure that `take` finds what there is in this range.
    pub async fn load(&self, cx: &mut Cx<'_>, to: &[u8]) {
        for out in self.all.get().into_iter().flatten() {
            cx.first_keys::<()>(out.changed, &[0], &entry(to), usize::MAX)
                .await;
        }
    }

    /// Those that do not have the value of the key yet. From here on, they count as if they had.
    pub async fn take(&self, cx: &mut Cx<'_>, key: &[u8]) -> Vec<Arc<Out<O>>> {
        let mut outs = Vec::new();
        for out in self.all.get().into_iter().flatten() {
            let changed = cx.read::<()>(out.changed, &entry(key)).await.is_some();
            if changed {
                cx.whole::<()>(out.changed).put(&entry(key), None);
                outs.push(out.out.clone());
            }
        }
        outs
    }
}

impl<O: 'static> LaterOut<O> {
    pub fn note(&self, cx: &mut Cx<'_>, key: &[u8]) {
        cx.whole::<()>(self.changed).put(&entry(key), Some(()));
    }

    /// Calls `send` for each key that has changed, whenever the time passes a multiple of `every`.
    pub fn tick(self, topology: &Topology, flow: &Flow, every: i64, send: Repair) {
        let tick = Tick {
            due: Arc::new(move |_, before, now| before / every < now / every),
            on_write: None,
            id: None,
            gate: None,
            name: format!("what has changed for {}", self.name),
            scope: flow.scopes[0],
            call: Arc::new(move |cx, _, _| {
                let (changed, send) = (self.changed, send.clone());
                Box::pin(async move { send_changed(cx, changed, &send).await })
            }),
        };
        topology.tick(topology.tick_order(), flow.source(), tick);
    }
}

async fn send_changed(cx: &mut Cx<'_>, changed: usize, send: &Repair) -> Result<Fired> {
    let n = cx.round;
    let keys = cx.first_keys::<()>(changed, &[0], &[1], n).await;
    for key in &keys {
        cx.whole::<()>(changed).put(key, None);
        send(cx, &key[1..]).await?;
    }
    Ok(Fired {
        sent: !keys.is_empty(),
        again: keys.len() == n,
        open: None,
    })
}
