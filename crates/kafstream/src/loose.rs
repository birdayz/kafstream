//! `to_at_least_once`: for systems that cannot do exactly-once (O-24 in `docs/spec`).

use std::panic::Location;
use std::sync::Arc;

use crate::graph::Outputs;
use crate::sink::Binding;
use crate::stream::{Flow, Stream};
use crate::table::{Table, to_external, to_topic};
use crate::topology::Topology;
use crate::window::{WindowTable, Windowed};
use crate::{AtLeastOnceSink, Key, SinkRecord, Value};

/// Something on its way to an [`AtLeastOnceSink`]. Nothing has to be done with it.
pub struct Delivering<'t> {
    /// Gets whether there is no topic in between.
    start: Option<Box<dyn FnOnce(bool) + 't>>,
}

impl Delivering<'_> {
    /// Leaves out the topic in front of the sink. Then there is less to wait for, but if the sink cannot keep up, the
    /// tasks before it have to wait as well.
    pub fn direct(mut self) {
        self.begin(true);
    }

    fn begin(&mut self, direct: bool) {
        if let Some(start) = self.start.take() {
            start(direct);
        }
    }
}

impl Drop for Delivering<'_> {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            self.begin(false);
        }
    }
}

impl<'t, K: Key, V: Value> Stream<'t, K, V> {
    /// Writes each record to a system that cannot do exactly-once, such as a service. It gets each of them at least once,
    /// see [`AtLeastOnceSink`].
    ///
    /// The records go through a topic `<application>-<name>-repartition` first, so that a slow service holds up nobody.
    /// [`Delivering::direct`] leaves it out.
    ///
    /// ```
    /// use kafstream::{AtLeastOnceSink, Delivery, Failed, Result, SinkRecord, Topic, Topology};
    ///
    /// struct Mails;
    ///
    /// impl AtLeastOnceSink for Mails {
    ///     type Item = SinkRecord<String, String>;
    ///
    ///     async fn write(&self, mails: &[Delivery<Self::Item>]) -> Result<Vec<Failed>> {
    ///         let mut failed = Vec::new();
    ///         for (index, mail) in mails.iter().enumerate() {
    ///             // The service knows the ID if it has sent this one before.
    ///             if let Err(error) = send(&mail.item.key, &mail.item.value, &mail.id).await {
    ///                 failed.push(Failed { index, error });
    ///             }
    ///         }
    ///         Ok(failed)
    ///     }
    /// }
    /// # async fn send(_: &str, _: &Option<String>, _: &str) -> Result<()> { Ok(()) }
    ///
    /// # const WELCOME: Topic<String, String> = Topic::new("welcome");
    /// # let t = Topology::new("app");
    /// t.stream(WELCOME).to_at_least_once("mails", Mails);
    /// # kafstream::testing::TestDriver::new(t);
    /// ```
    #[track_caller]
    pub fn to_at_least_once(
        self,
        name: &str,
        sink: impl AtLeastOnceSink<Item = SinkRecord<K, V>>,
    ) -> Delivering<'t> {
        let at = Location::caller();
        let (topology, flow) = self.parts();
        let binding = Binding::at_least_once(name, false, sink);
        let start = move |direct| {
            if direct {
                let external = topology.add_external(flow.source(), binding, at);
                self.attach(Arc::new(move |cx, item| {
                    cx.send_external(external, item);
                    Ok(())
                }));
            } else {
                let topic = through_topic::<K>(topology, &flow, binding, at);
                self.attach(Arc::new(move |cx, item| {
                    cx.send(topic, item);
                    Ok(())
                }));
            }
        };
        Delivering {
            start: Some(Box::new(start)),
        }
    }
}

impl<'t, K: Key, A: Value> Table<'t, K, A> {
    /// Writes the newest value of each key that changed to a system that cannot do exactly-once. See
    /// [`Stream::to_at_least_once`]. The value is `None` if the key was deleted.
    #[track_caller]
    pub fn to_at_least_once(
        &self,
        name: &str,
        sink: impl AtLeastOnceSink<Item = SinkRecord<K, A>>,
    ) -> Delivering<'t> {
        let binding = Binding::at_least_once(name, true, sink);
        let outputs = self.outputs.clone();
        table::<K, A>(
            self.topology,
            &self.flow,
            outputs,
            binding,
            Location::caller(),
        )
    }
}

impl<'t, K: Key, O: Value> WindowTable<'t, K, O> {
    /// Writes the newest value of each window that changed to a system that cannot do exactly-once. See
    /// [`Stream::to_at_least_once`].
    #[track_caller]
    pub fn to_at_least_once(
        &self,
        name: &str,
        sink: impl AtLeastOnceSink<Item = SinkRecord<Windowed<K>, O>>,
    ) -> Delivering<'t> {
        let binding = Binding::at_least_once(name, true, sink);
        let (topology, flow, outputs) = self.parts();
        table::<Windowed<K>, O>(topology, flow, outputs, binding, Location::caller())
    }
}

fn table<'t, K: Key, A: Value>(
    topology: &'t Topology,
    flow: &Flow,
    outputs: Arc<Outputs<A>>,
    binding: Binding,
    at: &'static Location<'static>,
) -> Delivering<'t> {
    let flow = flow.clone();
    let start = move |direct| {
        let out = match direct {
            true => to_external(topology.add_external(flow.source(), binding, at)),
            false => to_topic(through_topic::<K>(topology, &flow, binding, at)),
        };
        outputs.add(out);
    };
    Delivering {
        start: Some(Box::new(start)),
    }
}

/// Returns the topic.
fn through_topic<K: Key>(
    topology: &Topology,
    flow: &Flow,
    binding: Binding,
    at: &'static Location<'static>,
) -> usize {
    let (sink, source) = topology.repartition::<K>(&binding.name, flow, at);
    let external = topology.add_external(source, binding, at);
    topology.forward::<K>(source, external);
    sink
}
