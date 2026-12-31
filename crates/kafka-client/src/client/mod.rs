//! Finds brokers, leaders and coordinators, and keeps connections to them.

mod call;
pub(crate) mod offset_fetch;
mod short;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::metadata_request::MetadataRequestTopic;
use kafka_protocol::messages::{
    FindCoordinatorRequest, MetadataRequest, MetadataResponse, TopicName,
};
use kafka_protocol::protocol::StrBytes;
use parking_lot::Mutex;
use rand::rngs::SmallRng;
use rand::{Rng, SeedableRng};
use tokio::sync::{Notify, oneshot, watch};
use tokio::time::Instant;

use crate::backoff::Backoff;
use crate::config::{ClientConfig, Recovery};
use crate::conn::Conn;
use crate::dial::Dial;
use crate::error::{check, check_with};
use crate::metadata::{Metadata, Node, Topic, Tracker};
use crate::network::Network;
use crate::security::{Secured, Security};
use crate::{Error, Result};

pub use call::{Call, To};
pub use short::{CommittedOffset, EARLIEST, LATEST, request, request_timeout, retry};

/// So many connections to a broker are for producers, at most (K-20).
const PRODUCER_LANES: usize = 32;

/// Brokers answer the requests of a connection in order, so a long poll holds up everything behind
/// it. Each kind of traffic gets its own connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Lane {
    Control,
    /// Of a producer, also for its transactions, see [`Client::producer_lane`].
    Produce(u8),
    Group,
    /// Of whoever has asked for it with [`Client::own_lane`], because its requests hold up others or must not be held up.
    Own(u32),
    Fetch(u8),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Coordinator {
    Group,
    Transaction,
}

/// The result of an attempt to connect, once it is known.
type Opening = watch::Receiver<Option<Result<Arc<Conn>>>>;

struct PendingDial {
    result: Opening,
    // Dropping the slot stops the dial even if a caller is still waiting for its result.
    _cancel: oneshot::Sender<()>,
}

/// A place for a connection.
struct Slot {
    dial: Dial,
    conn: Option<Arc<Conn>>,
    /// To replace `conn` if there is one, because its login ends soon.
    opening: Option<PendingDial>,
    /// A login refusal is also the answer to new requests during reconnect backoff.
    refused: Option<Opening>,
    /// The new connection is there, and waits for the last answers on the old one.
    draining: bool,
}

/// How well a broker can be used right now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Standing {
    /// There is a connection with so many requests on it.
    Ready(usize),
    /// There is a connection that must not be used for so long.
    Throttled(Duration),
    Connecting,
    /// There is no connection. With the time of the last attempt.
    Away(Option<Instant>),
    /// The same, and it is too early for another attempt.
    Waiting(Duration),
}

/// The broker that has the least to do (`leastLoadedNode` in Java). Those from `first` on go first, so that not everybody takes
/// the same one.
fn least_loaded(all: &[Standing], first: usize) -> Option<usize> {
    let rank = |i: &usize| {
        let (never, now) = ((0, None), (0, None));
        match all[*i] {
            Standing::Ready(requests) => (0, requests, now.1),
            // Rather wait for this one than connect to all of them.
            Standing::Connecting => (1, 0, never.1),
            Standing::Away(last) => (2, 0, last),
            Standing::Throttled(_) | Standing::Waiting(_) => (3, 0, None),
        }
    };
    let order = (0..all.len()).map(|i| (first + i) % all.len());
    order.min_by_key(rank).filter(|i| rank(i).0 < 3)
}

/// How far the requests for metadata are.
#[derive(Default)]
struct Progress {
    /// Everything that was asked for up to here has an answer.
    answered: u64,
    /// The last request that failed had everything up to here.
    failed: Option<(u64, Error)>,
}

struct Inner {
    config: ClientConfig,
    secured: Secured,
    tracker: Mutex<Tracker>,
    metadata: watch::Sender<Arc<Metadata>>,
    progress: watch::Sender<Progress>,
    /// Terminal failures also matter to readers waiting for a leader in the background.
    metadata_errors: watch::Sender<Option<Error>>,
    /// There may be something to ask for.
    wake: Notify,
    slots: Mutex<BTreeMap<(Arc<str>, Lane), Slot>>,
    coordinators: Mutex<BTreeMap<(Coordinator, String), Node>>,
    /// The features of the cluster, with their epoch.
    features: Mutex<(i64, BTreeMap<String, i16>)>,
    /// For what may be guessed. Everything else comes from the network.
    rng: Mutex<SmallRng>,
    /// Who still holds each pooled lane, and which to hand out next.
    producers: Mutex<ProducerLanes>,
    /// And lanes that belong to somebody.
    lanes: AtomicU32,
    /// Closed when nobody has the client any more.
    running: watch::Receiver<()>,
}

struct Handle {
    inner: Arc<Inner>,
    _running: watch::Sender<()>,
}

/// A cluster. Clones share everything, and dropping the last one ends all connections.
///
/// It is what producers, consumers and everything else are made from. It can also send any request by itself, see
/// [`call`](Self::call).
#[derive(Clone)]
pub struct Client(Arc<Handle>);

#[derive(Default)]
struct ProducerLanes {
    users: [usize; PRODUCER_LANES],
    next: usize,
}

/// The producer task (or batch producer) owns this as long as it can use the lane.
pub(crate) struct ProducerLane {
    client: Client,
    index: usize,
}

impl ProducerLane {
    pub(crate) fn lane(&self) -> Lane {
        Lane::Produce(self.index as u8)
    }
}

impl Drop for ProducerLane {
    fn drop(&mut self) {
        let mut producers = self.client.inner().producers.lock();
        let users = &mut producers.users[self.index];
        *users -= 1;
        if *users == 0 {
            // Hold the count lock until the slots are gone so a new owner cannot reuse them.
            self.client.close_lane(self.lane());
        }
    }
}

pub(crate) fn str_bytes(s: &str) -> StrBytes {
    StrBytes::from_string(s.to_string())
}

pub(crate) fn topic_name(s: &str) -> TopicName {
    TopicName(str_bytes(s))
}

/// Topics that somebody wants to know about.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Interest {
    topics: BTreeSet<Arc<str>>,
    all: bool,
    create: bool,
}

impl Interest {
    pub fn topics<S: AsRef<str>>(topics: impl IntoIterator<Item = S>) -> Self {
        Interest {
            topics: topics.into_iter().map(|t| t.as_ref().into()).collect(),
            ..Interest::default()
        }
    }

    /// All topics of the cluster, also those that come later.
    pub fn all() -> Self {
        Interest {
            all: true,
            ..Interest::default()
        }
    }

    /// Whether the broker may create topics that are not there, if it is configured to do that.
    pub fn auto_create(self, create: bool) -> Self {
        Interest { create, ..self }
    }
}

/// Keeps [`Client::metadata`] up to date for some topics, as long as it lives.
pub struct Follow {
    client: Client,
    interest: Interest,
}

impl Follow {
    pub fn set(&mut self, interest: Interest) {
        if interest == self.interest {
            return;
        }
        let inner = self.client.inner();
        let mut tracker = inner.tracker.lock();
        let now = Instant::now();
        tracker.follow(&interest.topics, interest.create, now);
        tracker.unfollow(&self.interest.topics, now);
        match (self.interest.all, interest.all) {
            (false, true) => tracker.follow_all(true),
            (true, false) => tracker.follow_all(false),
            _ => {}
        }
        self.interest = interest;
        inner.wake.notify_one();
    }
}

impl Drop for Follow {
    fn drop(&mut self) {
        self.set(Interest::default());
    }
}

impl Client {
    /// Fails if the settings are wrong. Connects when it is needed, and finds out only then whether the brokers are there. Has to
    /// be called inside of a tokio runtime, and everything runs there.
    pub fn new(config: ClientConfig) -> Result<Self> {
        let brokers = config.brokers()?;
        if tokio::runtime::Handle::try_current().is_err() {
            return Err(Error::Config("there is no tokio runtime".into()));
        }
        let nodes = brokers.iter().zip(1..);
        let nodes = nodes.map(|((host, port), n)| Node::new(-n, host, *port, None));
        let tracker = Tracker::new(&config, nodes.collect());
        let mut seed = [0; 32];
        seed[..24].copy_from_slice(&config.network.random());
        let (stop, running) = watch::channel(());
        let inner = Arc::new(Inner {
            metadata: watch::Sender::new(tracker.picture().clone()),
            tracker: Mutex::new(tracker),
            progress: watch::Sender::default(),
            metadata_errors: watch::Sender::default(),
            wake: Notify::new(),
            slots: Mutex::default(),
            coordinators: Mutex::default(),
            features: Mutex::new((-1, BTreeMap::new())),
            rng: Mutex::new(SmallRng::from_seed(seed)),
            producers: Mutex::default(),
            lanes: AtomicU32::new(0),
            running,
            secured: Secured::new(&config.security, config.network.clone())?,
            config,
        });
        tokio::spawn(inner.clone().keep_metadata());
        Ok(Client(Arc::new(Handle {
            inner,
            _running: stop,
        })))
    }

    /// `brokers` is a comma-separated list of `host:port`. Fails if none of them can be reached.
    pub async fn connect(brokers: &str, client_id: &str) -> Result<Self> {
        Self::connect_with(brokers, client_id, Security::default()).await
    }

    /// With TLS or a login.
    pub async fn connect_with(brokers: &str, client_id: &str, security: Security) -> Result<Self> {
        let network = ClientConfig::default().network;
        Self::connect_on(network, brokers, client_id, security).await
    }

    /// The same with connections that are made by `network`.
    pub async fn connect_on(
        network: Arc<dyn Network>,
        brokers: &str,
        client_id: &str,
        security: Security,
    ) -> Result<Self> {
        let client = Client::new(ClientConfig {
            client_id: client_id.to_string(),
            security,
            network,
            ..ClientConfig::new(brokers)
        })?;
        client.update_metadata(&[]).await?;
        Ok(client)
    }

    fn inner(&self) -> &Arc<Inner> {
        &self.0.inner
    }

    pub fn config(&self) -> &ClientConfig {
        &self.inner().config
    }

    /// The clock on the wall, in milliseconds since 1970.
    pub fn now_ms(&self) -> i64 {
        self.config().network.now_ms()
    }

    /// Cheap, but not for secrets: these come from [`Network::random`].
    pub fn random(&self) -> u64 {
        self.inner().rng.lock().r#gen()
    }

    /// How long to wait before the next attempt, after so many failures before the last one (`retry.backoff.ms`).
    pub fn retry_backoff(&self, failures: u32) -> Duration {
        let config = self.config();
        let backoff = Backoff::new(config.retry_backoff, config.retry_backoff_max);
        backoff.after(failures, self.inner().chance())
    }

    /// For a new producer. A broker of Apache Kafka works on one request of a connection at a time, and for a producer that is
    /// until all replicas have the batch. So producers that share a connection wait for each other.
    pub(crate) fn producer_lane(&self) -> ProducerLane {
        let mut producers = self.inner().producers.lock();
        let index = (0..PRODUCER_LANES)
            .map(|n| (producers.next + n) % PRODUCER_LANES)
            .find(|&n| producers.users[n] == 0)
            .unwrap_or(producers.next);
        producers.next = (index + 1) % PRODUCER_LANES;
        producers.users[index] += 1;
        ProducerLane {
            client: self.clone(),
            index,
        }
    }

    /// For connections that nobody else uses, until [`close_lane`](Self::close_lane). A member of a group needs that, because
    /// the answer to its request to join can take until all others have joined.
    pub fn own_lane(&self) -> Lane {
        Lane::Own(self.inner().lanes.fetch_add(1, Ordering::Relaxed))
    }

    /// Nobody needs these connections any more. They end when the requests on them have their answers.
    pub fn close_lane(&self, lane: Lane) {
        let mut slots = self.inner().slots.lock();
        slots.retain(|(_, l), _| *l != lane);
    }

    // Metadata.

    /// What we know about the cluster. Cheap, and never waits.
    pub fn metadata(&self) -> Arc<Metadata> {
        self.inner().metadata.borrow().clone()
    }

    /// Sees each change of [`metadata`](Self::metadata).
    pub fn watch_metadata(&self) -> watch::Receiver<Arc<Metadata>> {
        self.inner().metadata.subscribe()
    }

    pub(crate) fn watch_metadata_errors(&self) -> watch::Receiver<Option<Error>> {
        self.inner().metadata_errors.subscribe()
    }

    /// What we know about a topic. If that is nothing or not good, it is asked for in the background. Topics that nobody has asked about for
    /// `metadata.max.idle.ms` are forgotten.
    pub fn topic(&self, topic: &str) -> Option<Arc<Topic>> {
        let inner = self.inner();
        let mut tracker = inner.tracker.lock();
        let now = Instant::now();
        if !tracker.touch(topic, now) {
            if tracker.asked_for(topic).is_none() {
                tracker.ask_for([topic], now);
                inner.wake.notify_one();
            }
            return None;
        }
        let known = tracker.picture().topics.get(topic).cloned();
        let error = known.as_ref().and_then(|t| t.error);
        if error.is_some_and(|e| Error::broker("metadata", e).is_stale_metadata()) {
            tracker.ask_for_all(false);
            inner.wake.notify_one();
        }
        known
    }

    /// Keeps these topics up to date while the result lives.
    pub fn follow(&self, interest: Interest) -> Follow {
        let mut follow = Follow {
            client: self.clone(),
            interest: Interest::default(),
        };
        follow.set(interest);
        follow
    }

    /// Asks for metadata again, without waiting for it. Many calls become one request, and it is not sent more often than
    /// `retry.backoff.ms` allows. Topics that are not known yet are asked for at once.
    pub fn request_metadata(&self, topics: &[&str]) {
        let inner = self.inner();
        let mut tracker = inner.tracker.lock();
        let now = Instant::now();
        let mut known = topics.is_empty();
        let mut new = topics.to_vec();
        new.retain(|t| {
            let is_known = tracker.touch(t, now);
            known |= is_known;
            !is_known && tracker.asked_for(t).is_none()
        });
        if !new.is_empty() {
            tracker.ask_for(new, now);
        }
        if known {
            tracker.ask_for_all(false);
        }
        inner.wake.notify_one();
    }

    /// Asks for brokers and these topics now, and waits for the answer. What it says about each topic is in
    /// [`Topic::error`].
    pub async fn update_metadata(&self, topics: &[&str]) -> Result<Arc<Metadata>> {
        let inner = self.inner();
        let number = {
            let mut tracker = inner.tracker.lock();
            tracker.ask_for(topics.iter().copied(), Instant::now())
        };
        inner.answered(number).await?;
        Ok(self.metadata())
    }

    /// The same for all topics that there are.
    pub async fn update_all_metadata(&self) -> Result<Arc<Metadata>> {
        let _all = self.follow(Interest::all());
        let number = self.inner().tracker.lock().ask_for_all_now();
        self.inner().answered(number).await?;
        Ok(self.metadata())
    }

    /// Asks any broker for metadata, and keeps nothing of the answer.
    pub async fn fetch_metadata(&self, req: &MetadataRequest) -> Result<MetadataResponse> {
        let call = self.call(To::Any, |_| req.clone()).versions(1..=13);
        call.code(|resp| resp.error_code).send().await
    }

    /// New leaders that came with another answer (KIP-951): topic, partition, leader and epoch. Returns those that are news.
    pub fn update_leaders(
        &self,
        leaders: &[(&str, i32, i32, i32)],
        nodes: &[Node],
    ) -> Vec<(Arc<str>, i32)> {
        let inner = self.inner();
        let mut tracker = inner.tracker.lock();
        let changed = tracker.update_leaders(leaders, nodes);
        inner.show(&tracker);
        changed
    }

    /// An answer has named this epoch of a leader. If we have only heard of older ones, the leader is asked for again.
    pub fn epoch_seen(&self, topic: &str, partition: i32, epoch: i32) -> bool {
        let inner = self.inner();
        let mut tracker = inner.tracker.lock();
        let new = tracker.epoch_seen(topic, partition, epoch);
        if new {
            inner.show(&tracker);
            inner.wake.notify_one();
        }
        new
    }

    /// The level of a feature of the cluster, such as `transaction.version`. `None` as long as no broker has named it.
    pub fn feature(&self, name: &str) -> Option<i16> {
        self.inner().features.lock().1.get(name).copied()
    }

    // Connections.

    /// A connection to a broker. During reconnect backoff, a login refusal is returned at once.
    /// After other failures this waits for the next attempt.
    pub async fn conn(&self, broker: i32, lane: Lane) -> Result<Arc<Conn>> {
        let address = self.inner().address(broker)?;
        self.inner().open(&address, lane).await
    }

    /// The same if it can be used right now. If not, it connects in the background.
    pub fn ready_conn(&self, broker: i32, lane: Lane) -> Option<Arc<Conn>> {
        let address = self.inner().address(broker).ok()?;
        let conn = self.inner().ready(&address, lane, true).ok()?;
        conn.throttled_until().is_none().then_some(conn)
    }

    /// A connection to whoever is in charge. This is one attempt, see [`failed`](Self::failed) for the next one.
    pub async fn conn_to(&self, to: To<'_>, lane: Lane) -> Result<Arc<Conn>> {
        let inner = self.inner();
        let node = match to {
            To::Any if lane == Lane::Control => return inner.any().await,
            // The one with a connection that works.
            To::Any => {
                inner.any().await?;
                let all: Vec<_> = self.metadata().brokers.values().cloned().collect();
                let at = inner.pick(&all).unwrap_or(0);
                let node = all.into_iter().nth(at);
                node.ok_or(Error::Closed)?
            }
            To::Broker(id) => return self.conn(id, lane).await,
            To::Leader(topic, partition) => inner.leader(topic, partition).await?,
            To::Controller => inner.controller().await?,
            To::Coordinator(kind, key) => inner.coordinator(kind, key).await?,
        };
        inner.open(&node.address, lane).await
    }

    /// Something has gone wrong with a request to `to`. If that can mean that somebody else is in charge now, the next one asks
    /// for it again.
    pub fn failed(&self, to: To<'_>, error: &Error) {
        use ResponseError::{CoordinatorNotAvailable, NotController, NotCoordinator};
        let is = |code| error.code() == Some(code);
        let gone = error.is_disconnect();
        match to {
            To::Leader(topic, _) if error.is_stale_metadata() => self.forget_leaders(topic),
            To::Coordinator(kind, key)
                if gone || is(NotCoordinator) || is(CoordinatorNotAvailable) =>
            {
                self.forget_coordinator(kind, key);
            }
            To::Controller if gone || is(NotController) => {
                let inner = self.inner();
                inner.tracker.lock().controller_is_wrong();
                inner.wake.notify_one();
            }
            To::Broker(_) | To::Any if gone => self.request_metadata(&[]),
            _ => {}
        }
    }

    /// The next one who needs the leader of a partition of this topic asks for it again (K-10).
    pub fn forget_leaders(&self, topic: &str) {
        let inner = self.inner();
        inner.tracker.lock().is_wrong(topic);
        inner.wake.notify_one();
    }

    pub fn forget_coordinator(&self, kind: Coordinator, key: &str) {
        let mut all = self.inner().coordinators.lock();
        all.remove(&(kind, key.to_string()));
    }
}

impl Inner {
    fn chance(&self) -> f64 {
        self.rng.lock().r#gen()
    }

    /// Everybody sees what the tracker knows now. Called while it is locked, so that nothing gets out of order.
    fn show(&self, tracker: &Tracker) {
        let new = tracker.picture();
        self.metadata.send_if_modified(|old| {
            let changed = old.version != new.version;
            if changed {
                *old = new.clone();
            }
            changed
        });
    }

    // Metadata.

    /// Asks for metadata whenever that is necessary. Only this task does, so there is one request at a time, and it has everything
    /// that anybody wants.
    async fn keep_metadata(self: Arc<Self>) {
        let mut running = self.running.clone();
        let work = async {
            // When we have begun to ask without success.
            let mut since = None;
            loop {
                let now = Instant::now();
                let wait = self.tracker.lock().next_update(now);
                if !wait.is_zero() {
                    tokio::select! {
                        biased;
                        () = self.wake.notified() => {}
                        () = tokio::time::sleep(wait) => {}
                    }
                    continue;
                }
                let since_when = *since.get_or_insert(now);
                match self.load_metadata(since_when).await {
                    Ok(()) => since = None,
                    Err(e) => {
                        tracing::debug!("no metadata: {e}");
                        if e.code() == Some(ResponseError::RebootstrapRequired) {
                            self.begin_again();
                            since = None;
                        } else if !e.is_retriable() {
                            let _ = self.metadata_errors.send(Some(e.clone()));
                        }
                        let mut tracker = self.tracker.lock();
                        tracker.failed(Instant::now(), self.chance());
                        let failed = Some((tracker.number(), e));
                        self.progress.send_modify(|p| p.failed = failed);
                    }
                }
            }
        };
        tokio::select! {
            biased;
            // It only ends.
            _ = running.changed() => {}
            () = work => {}
        }
    }

    /// One attempt.
    async fn load_metadata(self: &Arc<Self>, since: Instant) -> Result<()> {
        let load = async {
            let conn = self.any().await?;
            let version = conn.version_in::<MetadataRequest>(1..=13)?;
            // Only now, so that it has everything that was asked for until here.
            let ask = self.tracker.lock().next_ask(Instant::now());
            let topics = ask.topics.as_ref().map(|topics| {
                let topic =
                    |t: &Arc<str>| MetadataRequestTopic::default().with_name(Some(topic_name(t)));
                topics.iter().map(topic).collect()
            });
            let req = MetadataRequest::default()
                .with_topics(topics)
                .with_allow_auto_topic_creation(ask.create);
            let resp = conn.start(&req, version, self.config.request_timeout)?;
            Ok::<_, Error>((ask, version, resp.recv().await?))
        };
        let (ask, version, resp) = match self.config.metadata_recovery_strategy {
            Recovery::None => load.await?,
            Recovery::Rebootstrap => {
                let end = since + self.config.metadata_recovery_rebootstrap_trigger;
                let late = Error::broker(
                    "no metadata for too long",
                    ResponseError::RebootstrapRequired,
                );
                tokio::time::timeout_at(end, load)
                    .await
                    .map_err(|_| late)??
            }
        };
        check("Metadata", resp.error_code)?;
        if resp.brokers.is_empty() {
            // A broker that has just started may not know anything yet.
            return Err(Error::broker("Metadata", ResponseError::LeaderNotAvailable));
        }
        {
            let mut tracker = self.tracker.lock();
            tracker.answered(&ask, &resp, version, Instant::now(), self.chance());
            self.show(&tracker);
        }
        self.forget_old_slots();
        self.progress
            .send_modify(|p| p.answered = p.answered.max(ask.number));
        Ok(())
    }

    /// Forgets all brokers except for those of `bootstrap.servers` (KIP-899, KIP-1102).
    fn begin_again(&self) {
        tracing::info!("begins again with the brokers of bootstrap.servers");
        let known = self.metadata.borrow().clone();
        for slot in self.slots.lock().iter() {
            if known.brokers.values().any(|n| n.address == slot.0.0)
                && let Some(conn) = &slot.1.conn
            {
                conn.close();
            }
        }
        self.forget_brokers();
    }

    fn forget_brokers(&self) {
        let mut tracker = self.tracker.lock();
        tracker.begin_again();
        self.show(&tracker);
    }

    /// Waits until everything that was asked for up to `number` has an answer, or an attempt has failed.
    async fn answered(&self, number: u64) -> Result<()> {
        self.wake.notify_one();
        let mut progress = self.progress.subscribe();
        let progress = progress
            .wait_for(|p| p.answered >= number || p.failed.as_ref().is_some_and(|f| f.0 >= number));
        let progress = progress.await.map_err(|_| Error::Closed)?;
        match &progress.failed {
            _ if progress.answered >= number => Ok(()),
            Some((_, e)) => Err(e.clone()),
            None => Ok(()),
        }
    }

    /// The leader of a partition. Asks for it if it is not known, once.
    async fn leader(&self, topic: &str, partition: i32) -> Result<Node> {
        let ask = {
            let mut tracker = self.tracker.lock();
            let now = Instant::now();
            let known = tracker.touch(topic, now);
            match tracker.leader(topic, partition) {
                Ok(node) if !tracker.is_stale(topic) => return Ok(node),
                // It is not the first one who asks, so not too often.
                _ if known => tracker.ask_for_all(false),
                _ => match tracker.asked_for(topic) {
                    Some(number) => number,
                    None => tracker.ask_for([topic], now),
                },
            }
        };
        self.answered(ask).await?;
        self.tracker.lock().leader(topic, partition)
    }

    async fn controller(&self) -> Result<Node> {
        let ask = {
            let mut tracker = self.tracker.lock();
            match tracker.controller() {
                Some(node) => return Ok(node),
                None => tracker.ask_for_all(false),
            }
        };
        self.answered(ask).await?;
        let unknown = || Error::broker("no controller is known", ResponseError::NotController);
        self.tracker.lock().controller().ok_or_else(unknown)
    }

    async fn coordinator(self: &Arc<Self>, kind: Coordinator, key: &str) -> Result<Node> {
        let cache_key = (kind, key.to_string());
        if let Some(node) = self.coordinators.lock().get(&cache_key) {
            return Ok(node.clone());
        }
        let conn = self.any().await?;
        let version = conn.version_in::<FindCoordinatorRequest>(1..=6)?;
        let req = FindCoordinatorRequest::default()
            .with_key_type((kind == Coordinator::Transaction) as i8);
        let req = match version {
            4.. => req.with_coordinator_keys(vec![str_bytes(key)]),
            _ => req.with_key(str_bytes(key)),
        };
        let resp = conn.start(&req, version, self.config.request_timeout)?;
        let resp = resp.recv().await?;
        let (code, message, id, host, port) = match resp.coordinators.first() {
            Some(c) => (c.error_code, &c.error_message, c.node_id, &c.host, c.port),
            None => (
                resp.error_code,
                &resp.error_message,
                resp.node_id,
                &resp.host,
                resp.port,
            ),
        };
        check_with("FindCoordinator", code, message.as_deref())?;
        let port = u16::try_from(port).map_err(Error::protocol)?;
        let node = Node::new(id.0, host, port, None);
        self.coordinators.lock().insert(cache_key, node.clone());
        Ok(node)
    }

    // Connections.

    fn address(&self, broker: i32) -> Result<Arc<str>> {
        if let Some(node) = self.metadata.borrow().brokers.get(&broker) {
            return Ok(node.address.clone());
        }
        // A coordinator can be news.
        let coordinators = self.coordinators.lock();
        let node = coordinators.values().find(|n| n.id == broker);
        // It may just have left the cluster.
        let unknown = || Error::broker("unknown broker", ResponseError::LeaderNotAvailable);
        node.map(|n| n.address.clone()).ok_or_else(unknown)
    }

    /// The slot, after a look at what has become of its connection.
    fn with_slot<T>(&self, address: &Arc<str>, lane: Lane, f: impl FnOnce(&mut Slot) -> T) -> T {
        let mut slots = self.slots.lock();
        let slot = slots
            .entry((address.clone(), lane))
            .or_insert_with(|| Slot {
                dial: Dial::new(&self.config, self.chance()),
                conn: None,
                opening: None,
                refused: None,
                draining: false,
            });
        self.refresh_slot(slot);
        f(slot)
    }

    fn refresh_slot(&self, slot: &mut Slot) {
        if let Some(at) = slot.conn.as_ref().and_then(|c| c.closed_at()) {
            slot.conn = None;
            slot.dial.disconnected(at, self.chance());
            // It may have left the cluster.
            self.tracker.lock().ask_for_all(false);
            self.wake.notify_one();
        } else if slot.conn.as_ref().is_some_and(|c| c.is_expired()) {
            // Its requests still get their answers.
            slot.conn = None;
        }
    }

    /// A dial can only change the slot that started it, not one created after the lane was closed.
    fn with_opening<T>(
        &self,
        address: &Arc<str>,
        lane: Lane,
        opening: &Opening,
        f: impl FnOnce(&mut Slot) -> T,
    ) -> Result<T> {
        let mut slots = self.slots.lock();
        let slot = slots
            .get_mut(&(address.clone(), lane))
            .ok_or(Error::Closed)?;
        if !slot
            .opening
            .as_ref()
            .is_some_and(|p| p.result.same_channel(opening))
        {
            return Err(Error::Closed);
        }
        self.refresh_slot(slot);
        Ok(f(slot))
    }

    /// A connection that is there, or the attempt that decides the request.
    fn ready(
        self: &Arc<Self>,
        address: &Arc<str>,
        lane: Lane,
        background: bool,
    ) -> Result<Arc<Conn>, Opening> {
        self.with_slot(address, lane, |slot| {
            let current = slot.conn.clone().filter(|_| !slot.draining);
            if let Some(conn) = &current
                && (slot.opening.is_some() || !conn.needs_successor())
            {
                return Ok(conn.clone());
            }
            let wait = slot.dial.delay(Instant::now());
            // A background dial may already be waiting. Only a new login can change the refusal.
            if !background
                && current.is_none()
                && !wait.is_zero()
                && let Some(refused) = &slot.refused
            {
                return Err(refused.clone());
            }
            if let Some(opening) = &slot.opening {
                return Err(opening.result.clone());
            }
            let (done, opening) = watch::channel(None);
            let (cancel, canceled) = oneshot::channel();
            slot.opening = Some(PendingDial {
                result: opening.clone(),
                _cancel: cancel,
            });
            // Not by the caller: nobody may poll it for a while, for example because it is one of several requests
            // and the others are not needed any more. Everybody else would wait for it (K-14).
            tokio::spawn(
                self.clone()
                    .connect(address.clone(), lane, wait, done, canceled),
            );
            current.ok_or(opening)
        })
    }

    async fn open(self: &Arc<Self>, address: &Arc<str>, lane: Lane) -> Result<Arc<Conn>> {
        let mut opening = match self.ready(address, lane, false) {
            Ok(conn) => return Ok(conn),
            Err(opening) => opening,
        };
        let done = opening.wait_for(Option::is_some).await;
        let done = done.map_err(|_| Error::Closed)?;
        done.clone().unwrap_or(Err(Error::Closed))
    }

    async fn connect(
        self: Arc<Self>,
        address: Arc<str>,
        lane: Lane,
        wait: Duration,
        done: watch::Sender<Option<Result<Arc<Conn>>>>,
        mut canceled: oneshot::Receiver<()>,
    ) {
        let opening = done.subscribe();
        let mut running = self.running.clone();
        let work = async {
            if !wait.is_zero() {
                tokio::time::sleep(wait).await;
            }
            let timeout = self.with_opening(&address, lane, &opening, |slot| {
                slot.refused = None;
                slot.dial.connecting(Instant::now())
            })?;
            let attempt =
                tokio::time::timeout(timeout, self.attempt(&address, lane, &opening)).await;
            attempt.unwrap_or(Err(Error::Timeout("a connection")))
        };
        let result = tokio::select! {
            biased;
            _ = running.changed() => return,
            _ = &mut canceled => return,
            result = work => result.map(Arc::new),
        };
        // The login of the old connection ends soon. Batches of a producer must not overtake those that are still on it.
        if result.is_ok() && matches!(lane, Lane::Produce(_)) {
            let Ok(old) = self.with_opening(&address, lane, &opening, |slot| {
                slot.draining = slot.conn.is_some();
                slot.conn.clone()
            }) else {
                return;
            };
            if let Some(old) = old {
                tokio::select! {
                    biased;
                    _ = running.changed() => return,
                    _ = &mut canceled => return,
                    () = old.drained() => {}
                }
            }
        }
        let _ = self.with_opening(&address, lane, &opening, |slot| {
            slot.opening = None;
            slot.draining = false;
            match &result {
                Ok(conn) => {
                    let versions = conn.versions();
                    let mut features = self.features.lock();
                    if versions.features_epoch > features.0 {
                        *features = (versions.features_epoch, versions.features.clone());
                    }
                    slot.dial.connected(self.chance());
                    slot.conn = Some(conn.clone());
                }
                Err(e) => {
                    tracing::debug!("cannot connect to {address}: {e}");
                    if matches!(e, Error::Login(_)) {
                        slot.refused = Some(opening.clone());
                    }
                    slot.dial.disconnected(Instant::now(), self.chance());
                    self.tracker.lock().ask_for_all(false);
                    self.wake.notify_one();
                }
            }
            done.send_replace(Some(result));
        });
    }

    async fn attempt(&self, address: &Arc<str>, lane: Lane, opening: &Opening) -> Result<Conn> {
        let (host, port) = address.rsplit_once(':').unwrap_or((address, ""));
        let host = host.trim_start_matches('[').trim_end_matches(']');
        let mut next = self.with_opening(address, lane, opening, |slot| slot.dial.address())?;
        if next.is_none() {
            let all = self.config.network.resolve(host).await?;
            next = self.with_opening(address, lane, opening, |slot| {
                slot.dial.resolved(all);
                slot.dial.address()
            })?;
        }
        let next = next.ok_or(std::io::Error::from(std::io::ErrorKind::NotFound))?;
        let to = crate::network::address(&next, port.parse().unwrap_or_default());
        Conn::open(&self.config, &self.secured, address, &to).await
    }

    /// Slots of brokers that are gone.
    fn forget_old_slots(&self) {
        let known = self.metadata.borrow().clone();
        let coordinators = self.coordinators.lock();
        let is_known = |address: &Arc<str>| {
            let mut all = known.brokers.values().chain(coordinators.values());
            all.any(|n| n.address == *address)
        };
        self.slots.lock().retain(|(address, _), slot| {
            let used = slot.opening.is_some() || slot.conn.as_ref().is_some_and(|c| !c.is_closed());
            used || is_known(address)
        });
    }

    fn standing(&self, address: &Arc<str>) -> Standing {
        let now = Instant::now();
        self.with_slot(address, Lane::Control, |slot| match &slot.conn {
            Some(conn) => match conn.throttled_until() {
                Some(at) => Standing::Throttled(at - now),
                None => Standing::Ready(conn.in_flight()),
            },
            None if slot.dial.is_connecting() => Standing::Connecting,
            None => match slot.dial.delay(now) {
                Duration::ZERO => Standing::Away(slot.dial.last()),
                wait => Standing::Waiting(wait),
            },
        })
    }

    fn pick(&self, nodes: &[Node]) -> Option<usize> {
        if nodes.is_empty() {
            return None;
        }
        let all: Vec<_> = nodes.iter().map(|n| self.standing(&n.address)).collect();
        least_loaded(&all, self.rng.lock().gen_range(0..nodes.len()))
    }

    /// A connection to the broker with the least to do, of those that can be reached.
    async fn any(self: &Arc<Self>) -> Result<Arc<Conn>> {
        let mut tried = BTreeSet::new();
        let mut last = None;
        let mut again = self.config.metadata_recovery_strategy == Recovery::Rebootstrap;
        loop {
            let known = self.metadata.borrow().clone();
            let nodes = known
                .brokers
                .values()
                .filter(|n| !tried.contains(&n.address));
            let nodes: Vec<Node> = nodes.cloned().collect();
            if let Some(at) = self.pick(&nodes) {
                let address = &nodes[at].address;
                match self.open(address, Lane::Control).await {
                    Ok(conn) => return Ok(conn),
                    // It would be the same with all of them.
                    Err(e) if !e.is_retriable() => return Err(e),
                    Err(e) => last = Some(e),
                }
                tried.insert(address.clone());
                continue;
            }
            let mut waits = Vec::new();
            let mut connected = false;
            for node in &nodes {
                match self.standing(&node.address) {
                    Standing::Throttled(wait) => {
                        connected = true;
                        waits.push(wait);
                    }
                    Standing::Waiting(wait) => waits.push(wait),
                    _ => waits.push(Duration::ZERO),
                }
            }
            if again && !connected && !known.is_bootstrap() {
                tracing::info!("no known broker can be reached");
                again = false;
                self.forget_brokers();
                continue;
            }
            match (last, waits.into_iter().min()) {
                (Some(e), _) => return Err(e),
                (None, Some(wait)) => tokio::time::sleep(wait).await,
                (None, None) => return Err(Error::Closed),
            }
            last = None;
        }
    }
}

#[cfg(test)]
mod tests {
    //! Ported from Apache Kafka, see `tests/java/LICENSE-kafka`.

    use super::Standing::*;
    use super::*;

    const MS: Duration = Duration::from_millis(1);

    /// Java: NetworkClientTest.testLeastLoadedNode, NetworkClientTest.testLeastLoadedNodeConsidersThrottledConnections
    /// Java: NetworkClientTest.testHasNodeAvailableOrConnectionReady
    #[test]
    fn the_broker_with_the_least_to_do() {
        let now = Some(Instant::now());
        for first in 0..4 {
            let pick = |all: &[Standing]| least_loaded(all, first % all.len());
            assert_eq!(pick(&[Connecting]), Some(0));
            assert_eq!(pick(&[Ready(3)]), Some(0));
            assert_eq!(pick(&[Waiting(MS), Throttled(MS)]), None);
            assert_eq!(
                pick(&[Ready(2), Ready(0), Ready(1), Throttled(MS)]),
                Some(1)
            );
            // Rather one that works, also if it has a lot to do.
            assert_eq!(pick(&[Away(None), Connecting, Ready(100)]), Some(2));
            // Rather wait for one than connect to all.
            assert_eq!(pick(&[Away(None), Connecting, Away(now)]), Some(1));
            assert_eq!(pick(&[Waiting(MS), Away(now), Throttled(MS)]), Some(1));
        }
        assert_eq!(least_loaded(&[], 0), None);
        // Not everybody takes the same one.
        let all = [Ready(1); 3];
        assert_eq!(
            [0, 1, 2].map(|first| least_loaded(&all, first)),
            [Some(0), Some(1), Some(2)]
        );
    }

    /// Java: NetworkClientTest.testLeastLoadedNodeProvideDisconnectedNodesPrioritizedByLastConnectionTimestamp
    #[test]
    fn brokers_that_cannot_be_reached_take_turns() {
        let mut now = Instant::now();
        let mut last = [None; 3];
        for round in 0..10 {
            let mut tried = BTreeSet::new();
            for i in 0..3 {
                let at = least_loaded(&last.map(Away), (round * 7 + i) % 3).unwrap();
                last[at] = Some(now);
                now += MS;
                tried.insert(at);
            }
            assert_eq!(tried.len(), 3, "each of them once");
        }
    }
}
