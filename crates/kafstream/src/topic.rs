//! Names of topics and stores, together with the types that are in them.

use std::fmt;
use std::marker::PhantomData;

/// Source of a stream. Normally a [`Topic`]; [`Topic::owned`] selects owned decoding.
pub trait Input<K, V, C, R> {
    #[doc(hidden)]
    fn topic(self) -> Topic<K, V>;
}

impl<K, V, C> Input<K, V, C, C> for Topic<K, V> {
    fn topic(self) -> Topic<K, V> {
        self
    }
}

/// An input that always decodes into the owned value, even for a borrowing codec.
pub struct OwnedTopic<K, V>(Topic<K, V>);

impl<K, V, C> Input<K, V, C, ()> for OwnedTopic<K, V> {
    fn topic(self) -> Topic<K, V> {
        self.0
    }
}

/// A topic, and the types of its keys and values.
///
/// Declare each topic once, and use it wherever the topic is read or written. The compiler then checks that
/// both sides agree.
///
/// ```
/// use kafstream::Topic;
///
/// const WORDS: Topic<(), String> = Topic::new("words");
/// const COUNTS: Topic<String, u64> = Topic::new("counts");
/// ```
///
/// This does not compile, because the values of the topic are numbers:
///
/// ```compile_fail,E0277
/// # use kafstream::{Topic, Topology};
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

    /// Use the owned value in stream callbacks, e.g. for messages generated without views.
    pub const fn owned(self) -> OwnedTopic<K, V> {
        OwnedTopic(self)
    }

    /// The records get this key in the topic, instead of that of the stream. Only for [`Stream::to`](crate::Stream::to).
    ///
    /// The stream ends there, so the records do not have to go through a topic first, as with
    /// [`repartition`](crate::Stream::repartition). Records with the same new key are in order if they had the same key before, and
    /// otherwise mixed.
    ///
    /// Several tasks write to each partition. By default the records wait for the next checkpoint so that an open
    /// transaction does not hold up the readers of all others. With [`AtLeastOnce`](crate::Guarantee::AtLeastOnce)
    /// they can leave at once and repeat after a crash, unless the topic is [`confirmed`](crate::ToTopic::confirmed).
    ///
    /// ```
    /// # use kafstream::{Topic, Topology, testing::TestDriver};
    /// // The key is the page, the value is the user.
    /// const VISITS: Topic<String, String> = Topic::new("visits");
    /// const BY_USER: Topic<String, String> = Topic::new("visits-by-user");
    /// # let t = Topology::new("app");
    /// t.stream(VISITS).to(BY_USER.with_key(|user| user.clone()));
    /// # let mut app = TestDriver::new(t);
    /// # app.send(VISITS, "/cart", "ann");
    /// # assert_eq!(app.received(BY_USER), [("ann".into(), "ann".into())]);
    /// ```
    pub fn with_key<F>(self, key: F) -> Keyed<K, V, F>
    where
        F: Fn(&V) -> K + Send + Sync + 'static,
    {
        Keyed { topic: self, key }
    }
}

/// A topic, and which key each value gets in it, see [`Topic::with_key`].
pub struct Keyed<K, V, F> {
    pub(crate) topic: Topic<K, V>,
    pub(crate) key: F,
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
/// use kafstream::testing::TestDriver;
/// use kafstream::{Store, Topic, Topology};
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
