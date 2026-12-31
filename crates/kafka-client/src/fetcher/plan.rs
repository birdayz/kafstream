//! Decides what is asked, when and of whom, and what an answer means. It knows no network and no clock (K-21).
//!
//! **Requests to a broker.** Up to [`SLOTS`] are on their way at the same time, each on a connection of its own, because a
//! broker works on one request of a connection at a time. There are three kinds:
//!
//! - The *long* one waits for new records in all partitions that are read up to their end, for `fetch.max.wait.ms`. There is
//!   one, and it has the fetch session. So a reader of 10,000 idle partitions sends two small requests per second.
//! - A partition that is not in it, because it had no room when that request started, does not wait until it is over. It
//!   gets a *short* one, which waits an eighth as long, and another one gets an eighth of that. Whoever comes after them
//!   waits until that one is over, for 8 ms with the default settings. A request that starts takes along the partitions of
//!   those that are over earlier. So when nothing happens any more, the long one is the only one that is left. If records
//!   come while a partition is in two requests, they come twice, and the second time they are dropped, because the position
//!   has moved on.
//! - Records that are known to be there are fetched with requests that do *not wait*. Some places are always left for them.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use kafka_protocol::error::ResponseError as E;
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic, ForgottenTopic};
use kafka_protocol::messages::fetch_response::{NodeEndpoint, PartitionData};
use kafka_protocol::messages::offset_for_leader_epoch_request::{
    OffsetForLeaderPartition, OffsetForLeaderTopic,
};
use kafka_protocol::messages::{
    BrokerId, FetchRequest, FetchResponse, OffsetForLeaderEpochRequest,
    OffsetForLeaderEpochResponse, TopicName,
};
use tokio::sync::Notify;
use tokio::time::Instant;
use uuid::Uuid;

use super::session::{Asked, Refused, Session};
use super::{FetchConfig, Fetched, IsolationLevel, Key, Position};
use crate::client::{str_bytes, topic_name};
use crate::error::check;
use crate::{Error, Result, records};

/// Requests to a broker at the same time. One connection brings about 1 GB/s from Kafka, which writes 100 KB at a time.
pub(super) const SLOTS: usize = 6;

/// So many of them may wait for new records.
const WAITING: usize = 3;

/// The last version that has names of topics instead of IDs.
const NAMES: i16 = 12;
/// The last version that we know.
pub(super) const NEWEST: i16 = 17;

/// What the plan has to know about the cluster.
pub(super) trait Cluster: Send + Sync {
    fn partition(&self, topic: &str, partition: i32) -> Option<Known>;
    /// Whether this broker is there and has a replica that can be read.
    fn is_online(&self, broker: i32, topic: &str, partition: i32) -> bool;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(super) struct Leader {
    pub broker: Option<i32>,
    pub epoch: Option<i32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(super) struct Known {
    pub leader: Leader,
    /// Nil if it has none.
    pub topic_id: Uuid,
}

/// Who gets the records of a partition.
pub(super) enum Reader {
    Stream(Arc<Notify>),
    Queue,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    /// The position is good.
    Fetching,
    /// There is a new leader. Until it has said that its log has not lost what was read, nothing is fetched and nothing
    /// comes out (KIP-320). `out_of_range`: a broker has said that the position is out of range, and this is to find out why.
    Validating { out_of_range: bool },
    /// There was an error. When the reader has taken it, the same is tried again.
    Failed,
    /// There was an error, and only the reader knows how to go on.
    Stopped,
}

/// Where a partition waits for a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Place {
    Nowhere,
    /// Read up to its end.
    Quiet(i32),
    /// Nothing is known about it.
    New(i32),
    /// There are more records.
    Behind(i32, u64),
}

impl Place {
    fn broker(self) -> Option<i32> {
        match self {
            Place::Nowhere => None,
            Place::Quiet(b) | Place::New(b) | Place::Behind(b, _) => Some(b),
        }
    }
}

struct Part {
    /// Of the assignment, so that an old handle does not take away a new one.
    id: u64,
    reader: Reader,
    position: Position,
    known: Known,
    phase: Phase,
    /// A leader has been asked about the position, and has not answered yet.
    checking: bool,
    /// A follower that the leader wants us to read from, and until when (KIP-392).
    preferred: Option<(i32, Instant)>,
    retry_at: Option<Instant>,
    /// Where the records end that can be read, from the last answer.
    end: Option<i64>,
    paused: bool,
    chunks: VecDeque<Result<Fetched>>,
    /// Whether it is in [`Plan::ready`].
    is_ready: bool,
    /// Answers that had nothing.
    empty: u64,
    place: Place,
    /// Those that were served longest ago go first.
    turn: u64,
    /// The session of the broker of `place` has the current position.
    in_session: bool,
    /// It is in this short request, which is over then.
    short: Option<(usize, Instant)>,
    /// It is in this request that does not wait.
    busy: Option<usize>,
}

impl Part {
    /// After the position or the broker has changed: what is on its way does not count any more.
    fn moved(&mut self) {
        self.in_session = false;
        self.short = None;
        self.busy = None;
    }

    /// If what is known is enough for it, the position has to be checked before it is used.
    fn validate(&mut self) {
        let both = self.position.epoch.is_some() && self.known.leader.epoch.is_some();
        self.checking = false;
        self.phase = if both {
            Phase::Validating {
                out_of_range: false,
            }
        } else {
            Phase::Fetching
        };
    }

    fn asked(&self, config: &FetchConfig) -> Asked {
        Asked {
            topic_id: self.known.topic_id,
            offset: self.position.offset,
            leader_epoch: self.known.leader.epoch,
            max_bytes: config.max_partition_fetch_bytes,
        }
    }

    fn wanted(&self, config: &FetchConfig) -> Place {
        let has_room = self.chunks.len() < config.buffered;
        let is_free = self.busy.is_none() && self.retry_at.is_none();
        if self.phase != Phase::Fetching || self.paused || !has_room || !is_free {
            return Place::Nowhere;
        }
        let preferred = self.preferred.map(|(broker, _)| broker);
        match (preferred.or(self.known.leader.broker), self.end) {
            (None, _) => Place::Nowhere,
            (Some(broker), None) => Place::New(broker),
            (Some(broker), Some(end)) if self.position.offset < end => {
                Place::Behind(broker, self.turn)
            }
            (Some(broker), Some(_)) => Place::Quiet(broker),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Long,
    Short(Duration),
    /// For records that are there already.
    Now,
}

struct Flight {
    kind: Kind,
    keys: Vec<Key>,
    /// What was asked, except for a long one, where the session knows it.
    asked: BTreeMap<Key, Asked>,
    version: i16,
}

#[derive(Default)]
struct Broker {
    session: Session,
    slots: [Option<Flight>; SLOTS],
    /// How many partitions wait for new records.
    quiet: usize,
    /// Those of them that no request has that is on its way.
    fresh: BTreeSet<Key>,
    /// Partitions for which the session may have to change.
    touched: BTreeSet<Key>,
    new: BTreeSet<Key>,
    behind: BTreeSet<(u64, Key)>,
    retry_at: Option<Instant>,
    failures: u32,
}

impl Broker {
    fn has(&self, f: impl Fn(Kind) -> bool) -> usize {
        self.slots.iter().flatten().filter(|s| f(s.kind)).count()
    }

    /// Partitions in requests that get as much as there is.
    fn reading(&self) -> usize {
        let now = self.slots.iter().flatten().filter(|s| s.kind == Kind::Now);
        now.map(|s| s.keys.len()).sum()
    }
}

/// A position that a leader has to confirm.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Check {
    pub key: Key,
    pub position: Position,
    pub leader: Leader,
}

/// What to do next.
#[derive(Default)]
pub(super) struct Todo {
    /// Brokers that are to be asked, and the place of the request, see [`Plan::request`].
    pub fetches: Vec<(i32, usize)>,
    pub checks: BTreeMap<i32, Vec<Check>>,
    /// Topics whose metadata is out of date.
    pub refresh: BTreeSet<Arc<str>>,
    /// Then there may be more to do.
    pub wake_at: Option<Instant>,
}

/// A new leader that an answer has named (KIP-951).
#[derive(Default)]
pub(super) struct Hints {
    pub leaders: Vec<(Arc<str>, i32, i32, i32)>,
    pub nodes: Vec<NodeEndpoint>,
}

pub(super) struct Plan {
    pub config: FetchConfig,
    retry_backoff: Duration,
    /// So long is a follower read before the leader is asked again whether it is still the right one.
    metadata_max_age: Duration,
    cluster: Arc<dyn Cluster>,
    parts: BTreeMap<Key, Part>,
    brokers: BTreeMap<i32, Broker>,
    timers: BTreeSet<(Instant, Key)>,
    /// Partitions whose position has to be checked.
    unchecked: BTreeSet<Key>,
    refresh: BTreeSet<Arc<str>>,
    /// Partitions of the queue that have something for the reader.
    ready: VecDeque<Key>,
    pub queue: Arc<Notify>,
    /// Bytes that the queue holds and that the reader can take.
    queued: usize,
    /// Partitions whose reader wants to know each time that there is nothing.
    listeners: BTreeSet<Key>,
    counter: u64,
    /// How many partitions of each topic are read.
    topics: BTreeMap<Arc<str>, usize>,
}

impl Plan {
    pub fn new(
        config: FetchConfig,
        retry_backoff: Duration,
        metadata_max_age: Duration,
        cluster: Arc<dyn Cluster>,
    ) -> Self {
        Plan {
            config,
            retry_backoff,
            metadata_max_age,
            cluster,
            parts: BTreeMap::new(),
            brokers: BTreeMap::new(),
            timers: BTreeSet::new(),
            unchecked: BTreeSet::new(),
            refresh: BTreeSet::new(),
            ready: VecDeque::new(),
            queue: Arc::default(),
            queued: 0,
            listeners: BTreeSet::new(),
            counter: 0,
            topics: BTreeMap::new(),
        }
    }

    pub fn topics(&self) -> impl Iterator<Item = &Arc<str>> {
        self.topics.keys()
    }

    fn next(&mut self) -> u64 {
        self.counter += 1;
        self.counter
    }

    // What the reader does.

    /// Reads a partition from here on. What was there before of the same partition is gone. Returns the ID of the assignment.
    pub fn assign(&mut self, key: Key, position: Position, reader: Reader, paused: bool) -> u64 {
        let old = self.take_out(&key);
        let id = self.next();
        let known = self.cluster.partition(&key.0, key.1).unwrap_or_default();
        if known.leader.broker.is_none() {
            self.refresh.insert(key.0.clone());
        }
        let mut part = Part {
            id,
            reader,
            position,
            known,
            phase: Phase::Fetching,
            checking: false,
            preferred: old.and_then(|old| old.preferred),
            retry_at: None,
            end: None,
            paused,
            chunks: VecDeque::new(),
            is_ready: false,
            empty: 0,
            place: Place::Nowhere,
            turn: id,
            in_session: false,
            short: None,
            busy: None,
        };
        part.validate();
        *self.topics.entry(key.0.clone()).or_default() += 1;
        self.parts.insert(key.clone(), part);
        self.arrange(&key);
        id
    }

    /// `id` is that of the assignment, or none for the current one.
    pub fn remove(&mut self, key: &Key, id: Option<u64>) {
        let part = self.parts.get(key);
        if part.is_some_and(|p| id.is_none_or(|id| p.id == id)) {
            self.take_out(key);
        }
    }

    fn take_out(&mut self, key: &Key) -> Option<Part> {
        let mut part = self.parts.remove(key)?;
        if let Some(count) = self.topics.get_mut(&key.0) {
            *count -= 1;
            if *count == 0 {
                self.topics.remove(&key.0);
            }
        }
        self.unplace(key, &mut part);
        self.drop_chunks(&mut part);
        self.unchecked.remove(key);
        self.listeners.remove(key);
        if part.is_ready {
            self.ready.retain(|k| k != key);
        }
        // Whoever still waits for it has to see that it is gone.
        if let Reader::Stream(wake) = &part.reader {
            wake.notify_one();
        }
        Some(part)
    }

    pub fn is_paused(&self, key: &Key) -> bool {
        self.parts.get(key).is_some_and(|p| p.paused)
    }

    /// What is there already stays, but is not returned until it goes on.
    pub fn pause(&mut self, key: &Key, paused: bool) {
        let Some(part) = self.parts.get_mut(key).filter(|p| p.paused != paused) else {
            return;
        };
        part.paused = paused;
        if matches!(part.reader, Reader::Queue) {
            let bytes: usize = part.chunks.iter().flatten().map(Fetched::size).sum();
            match paused {
                true => self.queued -= bytes,
                false => self.queued += bytes,
            }
        }
        self.arrange(key);
        self.announce(key);
    }

    pub fn limit(&mut self, partition: i32, all: i32) {
        self.config.max_partition_fetch_bytes = partition;
        self.config.fetch_max_bytes = all;
        for (key, part) in &self.parts {
            if let Place::Quiet(broker) = part.place
                && let Some(broker) = self.brokers.get_mut(&broker)
            {
                broker.touched.insert(key.clone());
            }
        }
    }

    /// The next chunk of this assignment. The outer `None`: the assignment is over.
    pub fn take(&mut self, key: &Key, id: u64, now: Instant) -> Option<Option<Result<Fetched>>> {
        self.parts.get(key).filter(|p| p.id == id)?;
        Some(self.pop(key, now))
    }

    /// The next chunk of any partition of the queue. They take turns.
    pub fn take_any(&mut self, now: Instant) -> Option<(Key, Result<Fetched>)> {
        while let Some(key) = self.ready.pop_front() {
            if let Some(part) = self.parts.get_mut(&key) {
                part.is_ready = false;
                if let Some(chunk) = self.pop(&key, now) {
                    self.announce(&key);
                    if !self.ready.is_empty() {
                        // For another handle, if there is one.
                        self.queue.notify_one();
                    }
                    return Some((key, chunk));
                }
            }
        }
        None
    }

    fn pop(&mut self, key: &Key, now: Instant) -> Option<Result<Fetched>> {
        let part = self.parts.get_mut(key)?;
        if !Self::can_read(part) {
            return None;
        }
        let chunk = part.chunks.pop_front()?;
        match &chunk {
            Ok(chunk) if matches!(part.reader, Reader::Queue) => self.queued -= chunk.size(),
            Err(_) if part.phase == Phase::Failed => {
                part.validate();
                self.retry(key, now);
            }
            _ => {}
        }
        self.arrange(key);
        Some(chunk)
    }

    fn can_read(part: &Part) -> bool {
        !part.paused && !matches!(part.phase, Phase::Validating { .. }) && !part.chunks.is_empty()
    }

    /// Whether a broker was asked for the records at this offset, and there was nothing.
    pub fn is_at_end(&self, key: &Key, id: u64, offset: i64) -> bool {
        let part = self.parts.get(key).filter(|p| p.id == id);
        part.is_some_and(|p| {
            let nothing = p.end.is_some_and(|end| end <= offset);
            p.position.offset == offset && p.chunks.is_empty() && nothing
        })
    }

    /// How many answers had nothing for this partition. The reader is woken up when there are more.
    pub fn empty_answers(&mut self, key: &Key, id: u64) -> u64 {
        let part = self.parts.get(key).filter(|p| p.id == id);
        let Some(part) = part else { return 0 };
        let empty = part.empty;
        if !self.listeners.contains(key) {
            self.listeners.insert(key.clone());
        }
        empty
    }

    /// Tells the reader that it can go on.
    fn announce(&mut self, key: &Key) {
        let Some(part) = self.parts.get_mut(key).filter(|p| Self::can_read(p)) else {
            return;
        };
        match &part.reader {
            Reader::Stream(wake) => wake.notify_one(),
            Reader::Queue => {
                if !part.is_ready {
                    part.is_ready = true;
                    self.ready.push_back(key.clone());
                }
                self.queue.notify_one();
            }
        }
    }

    // Where a partition waits.

    fn unplace(&mut self, key: &Key, part: &mut Part) {
        let place = std::mem::replace(&mut part.place, Place::Nowhere);
        let Some(broker) = place.broker().and_then(|b| self.brokers.get_mut(&b)) else {
            return;
        };
        match place {
            Place::Nowhere => {}
            Place::Quiet(_) => {
                broker.quiet -= 1;
                broker.fresh.remove(key);
                broker.touched.insert(key.clone());
            }
            Place::New(_) => drop(broker.new.remove(key)),
            Place::Behind(_, turn) => drop(broker.behind.remove(&(turn, key.clone()))),
        }
    }

    /// Puts a partition where it belongs, after anything about it has changed.
    fn arrange(&mut self, key: &Key) {
        let Some(mut part) = self.parts.remove(key) else {
            return;
        };
        let is_unchecked = matches!(part.phase, Phase::Validating { .. });
        if is_unchecked && part.retry_at.is_none() && !part.checking {
            self.unchecked.insert(key.clone());
        } else {
            self.unchecked.remove(key);
        }
        let place = part.wanted(&self.config);
        self.unplace(key, &mut part);
        part.place = place;
        if let Some(id) = place.broker() {
            let broker = self.brokers.entry(id).or_default();
            match place {
                Place::Nowhere => {}
                Place::Quiet(_) => {
                    broker.quiet += 1;
                    if !part.in_session {
                        broker.touched.insert(key.clone());
                        if part.short.is_none() {
                            broker.fresh.insert(key.clone());
                        }
                    }
                }
                Place::New(_) => drop(broker.new.insert(key.clone())),
                Place::Behind(_, turn) => drop(broker.behind.insert((turn, key.clone()))),
            }
        }
        self.parts.insert(key.clone(), part);
    }

    fn retry(&mut self, key: &Key, now: Instant) {
        if let Some(part) = self.parts.get_mut(key) {
            let at = now + self.retry_backoff;
            part.retry_at = Some(at);
            part.checking = false;
            self.timers.insert((at, key.clone()));
        }
    }

    fn drop_chunks(&mut self, part: &mut Part) {
        let bytes: usize = part.chunks.drain(..).flatten().map(|c| c.size()).sum();
        if matches!(part.reader, Reader::Queue) && !part.paused {
            self.queued -= bytes;
        }
    }

    // Leaders.

    /// The metadata has changed.
    pub fn learn(&mut self, cluster: Arc<dyn Cluster>) {
        self.cluster = cluster;
        let keys: Vec<Key> = self.parts.keys().cloned().collect();
        for key in keys {
            let known = self.cluster.partition(&key.0, key.1);
            let Some(part) = self.parts.get_mut(&key) else {
                continue;
            };
            if part.known.leader.broker.is_none() && known.is_none_or(|k| k.leader.broker.is_none())
            {
                // Perhaps the next answer has one.
                self.refresh.insert(key.0.clone());
            }
            let Some(known) = known else {
                continue;
            };
            // As long as there is no new leader, the old one is asked.
            let known = match known.leader.broker {
                Some(_) => known,
                None => Known {
                    leader: part.known.leader,
                    ..known
                },
            };
            if known == part.known {
                continue;
            }
            if known.leader != part.known.leader {
                part.preferred = None;
                part.retry_at = None;
                part.known = known;
                if !matches!(part.phase, Phase::Failed | Phase::Stopped) {
                    part.validate();
                }
            }
            part.known = known;
            part.moved();
            self.arrange(&key);
            self.announce(&key);
        }
    }

    /// What the leaders have said about these positions, or nothing if they are too old to know.
    pub fn checked(
        &mut self,
        checks: Vec<Check>,
        result: Result<Option<OffsetForLeaderEpochResponse>>,
        now: Instant,
    ) {
        let mut ends = BTreeMap::new();
        let failure = match result {
            Ok(None) => {
                for check in checks {
                    self.position_is(&check, Ok(()));
                }
                return;
            }
            Ok(Some(resp)) => {
                for t in resp.topics {
                    let topic: Arc<str> = t.topic.0.as_str().into();
                    for p in t.partitions {
                        ends.insert((topic.clone(), p.partition), p);
                    }
                }
                None
            }
            Err(e) => Some(e),
        };
        for check in checks {
            let error = match (&failure, ends.get(&check.key)) {
                (Some(e), _) if e.is_retriable() => None,
                (Some(e), _) => Some(e.clone()),
                (None, Some(p)) => match E::try_from_code(p.error_code) {
                    None => {
                        let good = if p.end_offset < 0 || p.leader_epoch < 0 {
                            Err(None)
                        } else if p.end_offset < check.position.offset {
                            Err(Some(Position {
                                offset: p.end_offset,
                                epoch: Some(p.leader_epoch),
                            }))
                        } else {
                            Ok(())
                        };
                        self.position_is(&check, good);
                        continue;
                    }
                    Some(e @ E::TopicAuthorizationFailed) => {
                        Some(Error::broker("OffsetForLeaderEpoch", e))
                    }
                    Some(e) => {
                        tracing::debug!("cannot check the position of {:?}: {e:?}", check.key);
                        None
                    }
                },
                // Not all of them have to be there.
                (None, None) => None,
            };
            if !self.is_current(&check) {
                continue;
            }
            self.refresh.insert(check.key.0.clone());
            match error {
                Some(e) => self.fail(&check.key, e, Phase::Failed),
                None => self.retry(&check.key, now),
            }
            self.arrange(&check.key);
        }
    }

    /// Whether nothing has changed since the leader was asked.
    fn is_current(&self, check: &Check) -> bool {
        self.parts.get(&check.key).is_some_and(|p| {
            matches!(p.phase, Phase::Validating { .. })
                && p.position == check.position
                && p.known.leader == check.leader
        })
    }

    /// The error says where the log of the leader ends that has the epoch of this position, if it knows.
    fn position_is(&mut self, check: &Check, good: Result<(), Option<Position>>) {
        if !self.is_current(check) {
            return;
        }
        let key = &check.key;
        let Some(mut part) = self.parts.remove(key) else {
            return;
        };
        let out_of_range = part.phase == Phase::Validating { out_of_range: true };
        let offset = part.position.offset;
        part.phase = Phase::Fetching;
        let error = match good {
            Ok(()) if out_of_range => Some(Error::OffsetOutOfRange { offset }),
            Ok(()) => None,
            Err(diverged) => match part.chunks.front() {
                // What was read ahead is not in the log any more. What the reader has already may still be.
                Some(Ok(first)) => {
                    part.position = first.start;
                    part.end = None;
                    self.drop_chunks(&mut part);
                    part.moved();
                    part.validate();
                    None
                }
                _ => Some(Error::LogTruncated { offset, diverged }),
            },
        };
        self.parts.insert(key.clone(), part);
        if let Some(e) = error {
            self.fail(key, e, Phase::Stopped);
        }
        self.arrange(key);
        self.announce(key);
    }

    fn fail(&mut self, key: &Key, error: Error, phase: Phase) {
        if let Some(part) = self.parts.get_mut(key) {
            part.phase = phase;
            part.chunks.push_back(Err(error));
            part.moved();
        }
        self.arrange(key);
        self.announce(key);
    }

    // Requests.

    /// What can be started now.
    pub fn todo(&mut self, now: Instant) -> Todo {
        while let Some((at, _)) = self.timers.first()
            && *at <= now
        {
            let (at, key) = self.timers.pop_first().expect("there is a first one");
            let Some(part) = self.parts.get_mut(&key) else {
                continue;
            };
            if part.retry_at == Some(at) {
                part.retry_at = None;
            }
            if part.preferred.is_some_and(|(_, until)| until < now) {
                part.preferred = None;
                part.moved();
            }
            self.arrange(&key);
        }
        let mut todo = Todo {
            wake_at: self.timers.first().map(|(at, _)| *at),
            ..Todo::default()
        };
        for key in std::mem::take(&mut self.unchecked) {
            let Some(part) = self.parts.get_mut(&key) else {
                continue;
            };
            match part.known.leader.broker {
                Some(broker) => {
                    part.checking = true;
                    todo.checks.entry(broker).or_default().push(Check {
                        position: part.position,
                        leader: part.known.leader,
                        key,
                    });
                }
                None => drop(self.refresh.insert(key.0.clone())),
            }
        }
        for id in self.brokers.keys().copied().collect::<Vec<_>>() {
            self.start(id, now, &mut todo);
        }
        todo.refresh = std::mem::take(&mut self.refresh);
        todo
    }

    fn start(&mut self, id: i32, now: Instant, todo: &mut Todo) {
        let config = &self.config;
        let broker = self.brokers.get_mut(&id).expect("it is in the map");
        if let Some(at) = broker.retry_at {
            if at > now {
                todo.wake_at = todo.wake_at.min(Some(at)).or(Some(at));
                return;
            }
            broker.retry_at = None;
        }
        while let Some(slot) = broker.slots.iter().position(Option::is_none) {
            let waiting = broker.has(|k| k != Kind::Now);
            let (kind, keys) = if broker.quiet > 0 && broker.has(|k| k == Kind::Long) == 0 {
                broker.fresh.clear();
                (Kind::Long, Vec::new())
            } else if !broker.fresh.is_empty() && waiting < WAITING {
                let wait = config.fetch_max_wait / 8u32.pow(waiting as u32);
                let until = now + wait;
                broker.fresh.clear();
                let mut keys = Vec::new();
                for key in &broker.touched {
                    let Some(part) = self.parts.get_mut(key) else {
                        continue;
                    };
                    let is_later = part.short.is_none_or(|(_, end)| end < until);
                    if part.place == Place::Quiet(id) && !part.in_session && is_later {
                        part.short = Some((slot, until));
                        keys.push(key.clone());
                    }
                }
                (Kind::Short(wait), keys)
            } else if !broker.new.is_empty() {
                (Kind::Now, broker.new.iter().cloned().collect())
            } else if !broker.behind.is_empty()
                && self.queued < config.fetch_max_bytes as usize
                && broker.reading() < config.fits()
            {
                // The other free places get something as well.
                let free = broker.slots.iter().filter(|s| s.is_none()).count();
                let left = config.fits() - broker.reading();
                let count = broker.behind.len().div_ceil(free).min(left);
                let keys = broker.behind.iter().take(count);
                (Kind::Now, keys.map(|(_, k)| k.clone()).collect())
            } else {
                break;
            };
            if kind == Kind::Now {
                for key in &keys {
                    let part = self.parts.get_mut(key).expect("it has a place");
                    part.busy = Some(slot);
                    match std::mem::replace(&mut part.place, Place::Nowhere) {
                        Place::Behind(_, turn) => broker.behind.remove(&(turn, key.clone())),
                        _ => broker.new.remove(key),
                    };
                }
            }
            broker.slots[slot] = Some(Flight {
                kind,
                keys,
                asked: BTreeMap::new(),
                version: 0,
            });
            todo.fetches.push((id, slot));
        }
    }

    /// The request for this place, with the version that both sides know, and the version to use. `None` if there is nothing
    /// left to ask, and then the place is free.
    pub fn request(&mut self, id: i32, slot: usize, version: i16) -> Option<(FetchRequest, i16)> {
        let config = &self.config;
        let broker = self.brokers.get_mut(&id)?;
        let flight = broker.slots[slot].as_mut()?;
        let version = version.min(NEWEST);
        let (mut send, mut forget) = (Vec::new(), Vec::new());
        let (mut session, mut has_ids) = ((0, -1), true);
        if flight.kind == Kind::Long {
            for key in std::mem::take(&mut broker.touched) {
                match self.parts.get_mut(&key) {
                    Some(part) if part.place == Place::Quiet(id) => {
                        broker.fresh.remove(&key);
                        broker.session.set(key, part.asked(config));
                        part.in_session = true;
                        part.short = None;
                    }
                    part => {
                        broker.session.remove(&key);
                        if let Some(part) = part.filter(|p| Self::reads_from(p) == Some(id)) {
                            part.in_session = false;
                        }
                    }
                }
            }
            if broker.quiet > 0 {
                let delta = broker.session.request();
                session = (delta.session_id, delta.epoch);
                has_ids = delta.has_ids;
                send = delta.send;
                forget = delta.forget;
                if has_ids && version > NAMES {
                    forget.extend(delta.replaced);
                }
            }
        } else {
            for key in &flight.keys {
                let part = self.parts.get(key).filter(|p| match flight.kind {
                    Kind::Now => p.busy == Some(slot) && Self::reads_from(p) == Some(id),
                    _ => p.place == Place::Quiet(id) && p.short.is_some_and(|(s, _)| s == slot),
                });
                if let Some(part) = part {
                    let asked = part.asked(config);
                    has_ids &= !asked.topic_id.is_nil();
                    flight.asked.insert(key.clone(), asked);
                    send.push((key.clone(), asked));
                }
            }
        }
        if flight.kind == Kind::Long && broker.quiet == 0
            || flight.kind != Kind::Long && send.is_empty()
        {
            let keys = std::mem::take(&mut flight.keys);
            broker.slots[slot] = None;
            self.land(id, slot, &keys);
            return None;
        }
        let version = if has_ids { version } else { version.min(NAMES) };
        flight.version = version;
        let wait = match flight.kind {
            Kind::Long => config.fetch_max_wait,
            Kind::Short(wait) => wait,
            Kind::Now => Duration::ZERO,
        };
        let request = FetchRequest::default()
            .with_replica_id(BrokerId(-1))
            .with_max_wait_ms(wait.as_micros().div_ceil(1000) as i32)
            .with_min_bytes(config.fetch_min_bytes)
            .with_max_bytes(config.fetch_max_bytes)
            .with_isolation_level(config.isolation_level as i8)
            .with_session_id(session.0)
            .with_session_epoch(session.1)
            .with_topics(topics(send, version))
            .with_forgotten_topics_data(forgotten(forget, version));
        let request = match version {
            11.. => request.with_rack_id(str_bytes(&config.client_rack)),
            _ => request,
        };
        Some((request, version))
    }

    fn reads_from(part: &Part) -> Option<i32> {
        part.preferred.map(|(b, _)| b).or(part.known.leader.broker)
    }

    /// These partitions are not in a request any more.
    fn land(&mut self, id: i32, slot: usize, keys: &[Key]) {
        for key in keys {
            let Some(part) = self.parts.get_mut(key) else {
                continue;
            };
            if Self::reads_from(part) != Some(id) {
                continue;
            }
            if part.busy == Some(slot) {
                part.busy = None;
            } else if part.short.is_some_and(|(s, _)| s == slot) {
                part.short = None;
            } else {
                continue;
            }
            self.arrange(key);
        }
    }

    /// What a broker has answered, or why it did not. Leaders that it has named are returned.
    pub fn answer(
        &mut self,
        id: i32,
        slot: usize,
        result: Result<FetchResponse>,
        now: Instant,
    ) -> Hints {
        let mut hints = Hints::default();
        let broker = self.brokers.get_mut(&id);
        let Some((broker, flight)) = broker.and_then(|b| {
            let flight = b.slots[slot].take()?;
            Some((b, flight))
        }) else {
            return hints;
        };
        let is_long = flight.kind == Kind::Long;
        let resp = match result {
            Ok(resp) => resp,
            Err(e) => {
                tracing::debug!("a fetch from broker {id} failed: {e}");
                if is_long {
                    broker.session.failed();
                }
                // All that were on their way fail together, and that counts once.
                if broker.retry_at.is_none() {
                    let backoff = self.retry_backoff * 2u32.pow(broker.failures.min(3));
                    broker.retry_at = Some(now + backoff);
                    broker.failures += 1;
                }
                self.land(id, slot, &flight.keys);
                self.broker_failed(id, &e);
                return hints;
            }
        };
        broker.failures = 0;
        let mut strange = None;
        let mut got = Vec::new();
        for t in resp.responses {
            let topic: Option<Arc<str>> = if flight.version <= NAMES {
                Some(t.topic.0.as_str().into())
            } else if is_long {
                broker.session.topic(&t.topic_id).cloned()
            } else {
                let of = |(k, a): (&Key, &Asked)| (a.topic_id == t.topic_id).then(|| k.0.clone());
                flight.asked.iter().find_map(of)
            };
            match topic {
                Some(topic) => got.extend(
                    t.partitions
                        .into_iter()
                        .map(|p| ((topic.clone(), p.partition_index), p)),
                ),
                None => strange = Some(format!("nobody has asked for topic {}", t.topic_id)),
            }
        }
        let keys: BTreeSet<&Key> = got.iter().map(|(k, _)| k).collect();
        let throttled = resp.throttle_time_ms > 0;
        let verdict = if is_long {
            broker
                .session
                .answer(resp.error_code, resp.session_id, throttled, &keys, strange)
        } else if let Some(e) = E::try_from_code(resp.error_code) {
            Err(Refused::Error(e))
        } else if keys.is_empty() && throttled {
            Err(Refused::Throttled)
        } else if let Some(strange) = strange {
            Err(Refused::Partitions(strange))
        } else if !keys.iter().copied().eq(flight.asked.keys()) {
            Err(Refused::Partitions("not the ones that were asked".into()))
        } else {
            Ok(())
        };
        if let Err(why) = verdict {
            match why {
                Refused::Session(E::FetchSessionTopicIdError) => {
                    let topics = broker.session.keys().map(|(t, _)| t.clone());
                    self.refresh.extend(topics);
                }
                Refused::Session(_) | Refused::Throttled => {}
                Refused::Error(_) | Refused::Partitions(_) => {
                    broker.retry_at = Some(now + self.retry_backoff);
                }
            }
            tracing::debug!("broker {id} did not answer a fetch: {why:?}");
            self.land(id, slot, &flight.keys);
            return hints;
        }
        let mut has_something = false;
        let mut heard = BTreeSet::new();
        for (key, data) in got {
            let asked = match is_long {
                true => broker_session(&self.brokers, id).and_then(|s| s.get(&key)),
                false => flight.asked.get(&key),
            };
            let Some(asked) = asked.copied() else {
                continue;
            };
            has_something |= self.partition(&key, asked, data, now, &mut hints);
            heard.insert(key);
        }
        if !is_long && !has_something {
            // Even if there should be something, asking again right away does not help.
            for (key, asked) in &flight.asked {
                if let Some(part) = self.parts.get_mut(key)
                    && part.position.offset == asked.offset
                {
                    part.end = Some(asked.offset);
                }
            }
        }
        self.land(id, slot, &flight.keys);
        if is_long {
            for key in &self.listeners {
                if let Some(part) = self.parts.get_mut(key)
                    && !heard.contains(key)
                    && part.place == Place::Quiet(id)
                    && part.in_session
                {
                    Self::nothing(part);
                }
            }
        }
        if !hints.leaders.is_empty() {
            hints.nodes = resp.node_endpoints;
        }
        hints
    }

    /// Nothing can be read from this broker.
    fn broker_failed(&mut self, id: i32, error: &Error) {
        let of_it =
            |(key, part): (&Key, &Part)| (Self::reads_from(part) == Some(id)).then(|| key.clone());
        let keys: Vec<Key> = self.parts.iter().filter_map(of_it).collect();
        let mut told = false;
        for key in keys {
            self.refresh.insert(key.0.clone());
            let Some(part) = self.parts.get_mut(&key) else {
                continue;
            };
            if part.preferred.take().is_some() {
                part.moved();
                self.arrange(&key);
            } else if !error.is_retriable() && part.phase == Phase::Fetching {
                // Such as a login that is wrong. Each stream has to hear it, and the queue once.
                let is_queue = matches!(part.reader, Reader::Queue);
                if !(is_queue && told) {
                    told |= is_queue;
                    self.fail(&key, error.clone(), Phase::Failed);
                }
            }
        }
    }

    fn nothing(part: &mut Part) {
        part.empty += 1;
        if let Reader::Stream(wake) = &part.reader {
            wake.notify_one();
        }
    }

    /// Returns whether there was anything that changes what is asked next.
    fn partition(
        &mut self,
        key: &Key,
        asked: Asked,
        data: PartitionData,
        now: Instant,
        hints: &mut Hints,
    ) -> bool {
        let error = E::try_from_code(data.error_code);
        if let Some(E::NotLeaderOrFollower | E::FencedLeaderEpoch) = error {
            let leader = &data.current_leader;
            if leader.leader_id.0 >= 0 && leader.leader_epoch >= 0 {
                let (topic, p) = key.clone();
                (hints.leaders).push((topic, p, leader.leader_id.0, leader.leader_epoch));
            }
        }
        let committed = self.config.isolation_level == IsolationLevel::ReadCommitted;
        let Some(part) = self.parts.get_mut(key) else {
            return false;
        };
        // It may have been given to somebody else, or moved, in the meantime.
        if part.phase != Phase::Fetching || part.position.offset != asked.offset {
            return false;
        }
        if let Some(error) = error {
            self.partition_failed(key, error, now);
            self.arrange(key);
            return true;
        }
        let known = |offset: i64| (offset >= 0).then_some(offset);
        let (high_watermark, last_stable_offset) =
            (known(data.high_watermark), known(data.last_stable_offset));
        let end = match committed {
            true => last_stable_offset,
            false => high_watermark,
        };
        if data.preferred_read_replica.0 >= 0 {
            let preferred = data.preferred_read_replica.0;
            if part.preferred.is_none_or(|(b, _)| b != preferred) {
                part.moved();
                if self.cluster.is_online(preferred, &key.0, key.1) {
                    let until = now + self.metadata_max_age;
                    part.preferred = Some((preferred, until));
                    let after = until + Duration::from_millis(1);
                    self.timers.insert((after, key.clone()));
                } else {
                    // The metadata is too old, or this is the broker that is just going away.
                    part.preferred = None;
                    self.refresh.insert(key.0.clone());
                    self.retry(key, now);
                }
                self.arrange(key);
            }
            return true;
        }
        let records = data.records.unwrap_or_default();
        if records.is_empty() {
            part.end = end.or(Some(asked.offset));
            if part.end <= Some(asked.offset) {
                Self::nothing(part);
            }
            self.arrange(key);
            return false;
        }
        let prefix = matches!(part.reader, Reader::Queue);
        let next = match records::end_of(&records, prefix) {
            Ok(Some((next, epoch))) if next > asked.offset => Position {
                offset: next,
                epoch,
            },
            other => {
                let why = match other {
                    Err(e) => e.to_string(),
                    Ok(None) => "no batch is complete".into(),
                    Ok(Some((next, _))) => format!("the records end at {next}"),
                };
                let (topic, p) = key;
                let e = format!(
                    "failed to make progress reading {topic}/{p} at offset {}: {why}",
                    asked.offset
                );
                self.fail(key, Error::protocol(e), Phase::Stopped);
                return true;
            }
        };
        let fetched = Fetched {
            records,
            check_crcs: self.config.check_crcs,
            aborted: committed.then(|| {
                let aborted = data.aborted_transactions.unwrap_or_default();
                let aborted = aborted.iter().map(|a| (a.producer_id.0, a.first_offset));
                aborted.collect()
            }),
            start: part.position,
            next,
            next_offset: next.offset,
            end_offset: end.unwrap_or(next.offset),
            high_watermark,
            last_stable_offset,
            log_start_offset: known(data.log_start_offset),
        };
        if matches!(part.reader, Reader::Queue) && !part.paused {
            self.queued += fetched.size();
        }
        part.position = next;
        // Without an end, there may be more.
        part.end = Some(end.unwrap_or(next.offset + 1));
        part.chunks.push_back(Ok(fetched));
        part.moved();
        self.counter += 1;
        part.turn = self.counter;
        self.arrange(key);
        self.announce(key);
        true
    }

    /// What Java does with each error, see `FetchCollector.handleInitializeErrors`.
    fn partition_failed(&mut self, key: &Key, error: E, now: Instant) {
        let Some(part) = self.parts.get_mut(key) else {
            return;
        };
        let (topic, p) = key;
        match error {
            E::NotLeaderOrFollower
            | E::ReplicaNotAvailable
            | E::KafkaStorageError
            | E::FencedLeaderEpoch
            | E::OffsetNotAvailable
            | E::UnknownTopicOrPartition
            | E::UnknownTopicId
            | E::InconsistentTopicId => {
                tracing::debug!("cannot fetch {topic}/{p}: {error:?}");
                part.preferred = None;
                part.moved();
                self.refresh.insert(topic.clone());
                self.retry(key, now);
            }
            E::OffsetOutOfRange => {
                let position = part.position;
                if part.preferred.take().is_some() {
                    // A follower may not have it yet. The leader has the last word.
                    part.moved();
                } else if position.epoch.is_some() && part.known.leader.epoch.is_some() {
                    // A log that has lost its end looks the same.
                    part.phase = Phase::Validating { out_of_range: true };
                    part.checking = false;
                    part.moved();
                } else {
                    let offset = position.offset;
                    self.fail(key, Error::OffsetOutOfRange { offset }, Phase::Stopped);
                }
            }
            E::UnknownLeaderEpoch | E::UnknownServerError => {
                tracing::debug!("cannot fetch {topic}/{p}: {error:?}");
                self.retry(key, now);
            }
            error => {
                tracing::warn!("cannot fetch {topic}/{p}: {error:?}");
                let e = check("Fetch", error.code()).expect_err("it is an error");
                self.fail(key, e, Phase::Failed);
            }
        }
    }

    /// Brokers that remember a session, and the request that ends it.
    pub fn close(&mut self) -> Vec<(i32, FetchRequest)> {
        let brokers = self.brokers.iter().filter(|(_, b)| b.session.id() != 0);
        let request = |(id, broker): (&i32, &Broker)| {
            let request = FetchRequest::default()
                .with_replica_id(BrokerId(-1))
                .with_session_id(broker.session.id())
                .with_session_epoch(-1);
            (*id, request)
        };
        brokers.map(request).collect()
    }
}

fn broker_session(brokers: &BTreeMap<i32, Broker>, id: i32) -> Option<&Session> {
    brokers.get(&id).map(|b| &b.session)
}

/// Neighbours of the same topic are together. The order stays, because brokers fill an answer in this order.
fn topics(send: Vec<(Key, Asked)>, version: i16) -> Vec<FetchTopic> {
    let mut topics: Vec<(Arc<str>, FetchTopic)> = Vec::new();
    for ((topic, p), asked) in send {
        let partition = FetchPartition::default()
            .with_partition(p)
            .with_current_leader_epoch(match version {
                9.. => asked.leader_epoch.unwrap_or(-1),
                _ => -1,
            })
            .with_fetch_offset(asked.offset)
            .with_partition_max_bytes(asked.max_bytes);
        match topics.last_mut() {
            Some((last, t)) if *last == topic => t.partitions.push(partition),
            _ => {
                let (name, id) = named(&topic, asked.topic_id, version);
                let t = FetchTopic::default()
                    .with_topic(name)
                    .with_topic_id(id)
                    .with_partitions(vec![partition]);
                topics.push((topic, t));
            }
        }
    }
    topics.into_iter().map(|(_, t)| t).collect()
}

fn forgotten(forget: Vec<(Key, Uuid)>, version: i16) -> Vec<ForgottenTopic> {
    let mut topics: Vec<((Arc<str>, Uuid), ForgottenTopic)> = Vec::new();
    for ((topic, p), id) in forget {
        match topics.last_mut() {
            Some((last, t)) if last.0 == topic && last.1 == id => t.partitions.push(p),
            _ => {
                let (name, of) = named(&topic, id, version);
                let t = ForgottenTopic::default()
                    .with_topic(name)
                    .with_topic_id(of)
                    .with_partitions(vec![p]);
                topics.push(((topic, id), t));
            }
        }
    }
    topics.into_iter().map(|(_, t)| t).collect()
}

fn named(topic: &str, id: Uuid, version: i16) -> (TopicName, Uuid) {
    match version > NAMES {
        true => (TopicName::default(), id),
        false => (topic_name(topic), Uuid::nil()),
    }
}

/// Asks a leader where its log ends that has the epochs of these positions.
pub(super) fn check_request(checks: &[Check]) -> OffsetForLeaderEpochRequest {
    let mut topics: Vec<(Arc<str>, OffsetForLeaderTopic)> = Vec::new();
    for check in checks {
        let (topic, p) = &check.key;
        let partition = OffsetForLeaderPartition::default()
            .with_partition(*p)
            .with_leader_epoch(check.position.epoch.unwrap_or(-1))
            .with_current_leader_epoch(check.leader.epoch.unwrap_or(-1));
        match topics.last_mut() {
            Some((last, t)) if last == topic => t.partitions.push(partition),
            _ => {
                let t = OffsetForLeaderTopic::default()
                    .with_topic(topic_name(topic))
                    .with_partitions(vec![partition]);
                topics.push((topic.clone(), t));
            }
        }
    }
    OffsetForLeaderEpochRequest::default()
        .with_replica_id(BrokerId(-1))
        .with_topics(topics.into_iter().map(|(_, t)| t).collect())
}
