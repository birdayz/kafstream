//! Steps with several outputs.

use std::panic::Location;
use std::sync::Arc;

use crate::graph::{Cx, Tee};
use crate::stream::{End, Rest};
use crate::{Key, Result, Stream};

/// An enum whose cases go to different streams. Use the derive, and [`Stream::split`](crate::Stream::split).
///
/// The derive makes a struct with one stream for each case. Each of them has one value, or none, which then is `()`.
///
/// ```
/// use kafstream::testing::TestDriver;
/// use kafstream::{Split, Topic, Topology};
///
/// #[derive(Split)]
/// enum Checked {
///     Valid(u64),
///     Broken(String),
/// }
///
/// const READINGS: Topic<String, i64> = Topic::new("readings");
/// const VALID: Topic<String, u64> = Topic::new("valid");
/// const BROKEN: Topic<String, String> = Topic::new("broken");
///
/// let t = Topology::new("app");
/// // A case that is missing here is an error of the compiler.
/// let CheckedStreams { valid, broken } = t
///     .stream(READINGS)
///     .map(|r| match u64::try_from(r) {
///         Ok(r) => Checked::Valid(r),
///         Err(_) => Checked::Broken(format!("{r} is negative")),
///     })
///     .split();
/// valid.to(VALID);
/// broken.to(BROKEN);
///
/// let mut app = TestDriver::new(t);
/// app.send(READINGS, "a", 5);
/// app.send(READINGS, "b", -5);
/// assert_eq!(app.received(VALID), [("a".into(), 5)]);
/// assert_eq!(app.received(BROKEN), [("b".into(), "-5 is negative".into())]);
/// ```
pub trait Split: Sized + Send + 'static {
    /// One stream for each case.
    type Streams<'t, K: Key>;

    #[doc(hidden)]
    fn split<K: Key>(from: Splitter<'_, K, Self>) -> Self::Streams<'_, K>;
}

/// A stream that is about to be split.
pub struct Splitter<'t, K, V> {
    stream: Stream<'t, K, V>,
    at: &'static Location<'static>,
}

/// Where the values of one case go.
pub struct Port<W>(Arc<Tee<W>>);

/// A record on its way to one of them.
pub struct Route<'r, 'c, 'a> {
    cx: &'r mut Cx<'c>,
    rest: Rest<'a>,
}

impl<'t, K: Key, V: Send + 'static> Splitter<'t, K, V> {
    pub(crate) fn new(stream: Stream<'t, K, V>, at: &'static Location<'static>) -> Self {
        Splitter { stream, at }
    }

    pub fn output<W: Send + 'static>(&self, name: &str) -> (Stream<'t, K, W>, Port<W>) {
        let (topology, flow) = self.stream.parts();
        let tee = topology.tee_without_clone();
        let end = End::new(topology, self.at, Some(format!("the output `{name}`")));
        let port = Port(tee.clone());
        let stream = Stream::with_end(topology, flow, Some(end), move |next| tee.add(next));
        (stream, port)
    }

    pub fn route(
        self,
        route: impl Fn(V, &mut Route<'_, '_, '_>) -> Result<()> + Send + Sync + 'static,
    ) {
        self.stream.attach(Arc::new(move |cx, item| {
            let (value, rest) = item.split();
            route(value, &mut Route { cx, rest })
        }));
    }
}

impl<W: Send + 'static> Port<W> {
    pub fn send(&self, value: W, route: &mut Route<'_, '_, '_>) -> Result<()> {
        self.0.push(route.cx, route.rest.with(value))
    }
}
