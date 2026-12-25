//! Names of topics and stores, together with the types that are in them.

use std::fmt;
use std::marker::PhantomData;

/// A topic, and the types of its keys and values.
///
/// Declare each topic once, and use it wherever the topic is read or written. The compiler then checks that
/// both sides agree.
///
/// ```
/// use kstreams::Topic;
///
/// const WORDS: Topic<(), String> = Topic::new("words");
/// const COUNTS: Topic<String, u64> = Topic::new("counts");
/// ```
///
/// This does not compile, because the values of the topic are numbers:
///
/// ```compile_fail,E0308
/// # use kstreams::{Topic, Topology};
/// # const LINES: Topic<String, String> = Topic::new("lines");
/// # const COUNTS: Topic<String, u64> = Topic::new("counts");
/// # let t = Topology::new("app");
/// t.stream(LINES).to(COUNTS);
/// ```
pub struct Topic<K, V> {
    name: &'static str,
    types: PhantomData<fn() -> (K, V)>,
}

impl<K, V> Topic<K, V> {
    pub const fn new(name: &'static str) -> Self {
        Topic {
            name,
            types: PhantomData,
        }
    }

    /// For a name that is only known at runtime. The name stays in memory until the process ends.
    pub fn named(name: impl Into<String>) -> Self {
        Topic::new(Box::leak(name.into().into_boxed_str()))
    }

    pub const fn name(&self) -> &'static str {
        self.name
    }
}

// Not derived, because that would need `K: Copy` and `V: Copy`.
impl<K, V> Clone for Topic<K, V> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<K, V> Copy for Topic<K, V> {}

impl<K, V> fmt::Debug for Topic<K, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Topic({:?})", self.name)
    }
}

/// The name of some state, and the types of its keys and values.
///
/// Operators that keep state take a plain name as well. A `Store` is better if more than one place has to
/// know the types, for example a test:
///
/// ```
/// use kstreams::testing::TestDriver;
/// use kstreams::{Store, Topic, Topology};
///
/// const BIDS: Topic<String, u64> = Topic::new("bids");
/// const HIGHEST: Store<String, u64> = Store::new("highest");
///
/// let t = Topology::new("auction");
/// t.stream(BIDS).aggregate(HIGHEST, |highest, bid| *highest = bid.max(*highest));
///
/// let mut app = TestDriver::new(t);
/// app.send(BIDS, "lamp", 30u64);
/// app.send(BIDS, "lamp", 20u64);
/// assert_eq!(app.state(HIGHEST, "lamp"), Some(30));
/// ```
pub struct Store<K, V> {
    name: &'static str,
    types: PhantomData<fn() -> (K, V)>,
}

impl<K, V> Store<K, V> {
    pub const fn new(name: &'static str) -> Self {
        Store {
            name,
            types: PhantomData,
        }
    }

    pub const fn name(&self) -> &'static str {
        self.name
    }
}

impl<K, V> From<&'static str> for Store<K, V> {
    fn from(name: &'static str) -> Self {
        Store::new(name)
    }
}

impl<K, V> Clone for Store<K, V> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<K, V> Copy for Store<K, V> {}

impl<K, V> fmt::Debug for Store<K, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Store({:?})", self.name)
    }
}
