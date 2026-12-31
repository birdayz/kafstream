//! What we know about the cluster: brokers, topics, and who leads which partition. `Metadata` in Java.
//!
//! [`Metadata`] is a picture of one moment that never changes. [`Tracker`] decides what to ask for and when, and makes a new
//! picture from each answer. It knows no network and no clock.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Duration;

use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::MetadataResponse;
use kafka_protocol::messages::metadata_response::MetadataResponsePartition;
use tokio::time::Instant;
use uuid::Uuid;

use crate::backoff::Backoff;
use crate::config::ClientConfig;
use crate::network::address;
use crate::{Error, Result};

/// A broker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Node {
    /// Negative if it is only known from `bootstrap_servers`.
    pub id: i32,
    pub host: Arc<str>,
    pub port: u16,
    pub rack: Option<Arc<str>>,
    pub(crate) address: Arc<str>,
}

impl Node {
    pub fn new(id: i32, host: &str, port: u16, rack: Option<&str>) -> Self {
        Node {
            id,
            host: host.into(),
            port,
            rack: rack.map(Arc::from),
            address: address(host, port).into(),
        }
    }

    /// `host:port`
    pub fn address(&self) -> &str {
        &self.address
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Partition {
    pub index: i32,
    /// `None` while there is an election, or if we have heard of a newer one that we do not know yet.
    pub leader: Option<i32>,
    /// Goes up with each new leader. `None` if the broker is too old for it.
    pub epoch: Option<i32>,
    pub replicas: Vec<i32>,
    /// Those that have everything.
    pub isr: Vec<i32>,
    /// Those that cannot be reached.
    pub offline: Vec<i32>,
    pub error: Option<ResponseError>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Topic {
    /// Such as `UnknownTopicOrPartition` or `TopicAuthorizationFailed`. Then there are no partitions.
    pub error: Option<ResponseError>,
    /// Zero if the broker is too old for it. A topic that is deleted and created again has another one.
    pub id: Uuid,
    /// Such as `__consumer_offsets`.
    pub internal: bool,
    /// Ordered by their index.
    pub partitions: Vec<Partition>,
}

impl Topic {
    pub fn partition(&self, index: i32) -> Option<&Partition> {
        // Normally all are there.
        let at = usize::try_from(index).ok()?;
        match self.partitions.get(at) {
            Some(p) if p.index == index => Some(p),
            _ => {
                let at = self.partitions.binary_search_by_key(&index, |p| p.index);
                Some(&self.partitions[at.ok()?])
            }
        }
    }
}

/// A picture of the cluster. It never changes, so everything in it fits together.
#[derive(Debug, Clone, Default)]
pub struct Metadata {
    /// Larger for each new picture.
    pub version: u64,
    pub cluster_id: Option<Arc<str>>,
    pub controller: Option<i32>,
    pub brokers: BTreeMap<i32, Node>,
    pub topics: BTreeMap<Arc<str>, Arc<Topic>>,
    names: HashMap<Uuid, Arc<str>>,
}

impl Metadata {
    pub fn partition(&self, topic: &str, partition: i32) -> Option<&Partition> {
        self.topics.get(topic)?.partition(partition)
    }

    /// The leader of a partition, if it is known and can be reached.
    pub fn leader(&self, topic: &str, partition: i32) -> Option<&Node> {
        let leader = self.partition(topic, partition)?.leader?;
        self.brokers.get(&leader)
    }

    /// A broker, if it has this partition and can be reached.
    pub fn replica(&self, topic: &str, partition: i32, broker: i32) -> Option<&Node> {
        let p = self.partition(topic, partition)?;
        let online = p.replicas.contains(&broker) && !p.offline.contains(&broker);
        online.then(|| self.brokers.get(&broker))?
    }

    /// If the broker has told us.
    pub fn topic_id(&self, topic: &str) -> Option<Uuid> {
        self.topics
            .get(topic)
            .map(|t| t.id)
            .filter(|id| !id.is_nil())
    }

    pub fn topic_name(&self, id: Uuid) -> Option<&Arc<str>> {
        self.names.get(&id)
    }

    /// We know nothing yet except for `bootstrap_servers`.
    pub fn is_bootstrap(&self) -> bool {
        self.brokers.keys().all(|id| *id < 0)
    }
}

/// Why a topic is of interest.
#[derive(Debug)]
struct Wanted {
    /// When somebody has last asked about it.
    used: Instant,
    /// How many want to know about changes.
    followers: usize,
    /// The broker may create it.
    create: bool,
}

/// A request that is due.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Ask {
    /// Everything that was asked for up to here is in it.
    pub(crate) number: u64,
    /// The answer says nothing about topics that are not in it.
    pub(crate) partial: bool,
    /// `None` for all topics.
    pub(crate) topics: Option<Vec<Arc<str>>>,
    pub(crate) create: bool,
}

pub(crate) struct Tracker {
    picture: Arc<Metadata>,
    bootstrap: Vec<Node>,
    /// The last epoch of each partition that we have heard of. It stays when a topic is away, so that old answers do not
    /// count.
    epochs: BTreeMap<Arc<str>, BTreeMap<i32, i32>>,
    /// The last ID of each topic, for the same reason.
    wanted: BTreeMap<Arc<str>, Wanted>,
    /// How many want to know about all topics.
    all: usize,
    /// What is known about these is wrong, since this request.
    stale: BTreeMap<Arc<str>, u64>,
    /// The next request has to have these.
    asked: BTreeMap<Arc<str>, u64>,
    /// The broker may create these, and did not know them.
    to_create: BTreeSet<Arc<str>>,

    /// How often somebody has asked for something.
    number: u64,
    /// The last time that everything was asked for, and the last one that was answered.
    full: (u64, u64),
    /// The same for some topics.
    some: (u64, u64),

    backoff: Backoff,
    max_age: Duration,
    max_idle: Duration,
    /// The last answer or failure. `None` allows a request right now.
    last: Option<Instant>,
    last_success: Option<Instant>,
    failures: u32,
    /// Answers that had nothing new.
    same: u32,
    chance: f64,
}

impl Tracker {
    pub(crate) fn new(config: &ClientConfig, bootstrap: Vec<Node>) -> Self {
        let mut new = Tracker {
            picture: Arc::default(),
            bootstrap,
            epochs: BTreeMap::new(),
            wanted: BTreeMap::new(),
            all: 0,
            stale: BTreeMap::new(),
            asked: BTreeMap::new(),
            to_create: BTreeSet::new(),
            number: 0,
            full: (0, 0),
            some: (0, 0),
            backoff: Backoff::new(config.retry_backoff, config.retry_backoff_max),
            max_age: config.metadata_max_age,
            max_idle: config.metadata_max_idle,
            last: None,
            last_success: None,
            failures: 0,
            same: 0,
            chance: 0.5,
        };
        new.begin_again();
        new
    }

    pub(crate) fn picture(&self) -> &Arc<Metadata> {
        &self.picture
    }

    /// Forgets the cluster, except for `bootstrap_servers`.
    pub(crate) fn begin_again(&mut self) {
        self.picture = Arc::new(Metadata {
            version: self.picture.version + 1,
            brokers: self.bootstrap.iter().map(|n| (n.id, n.clone())).collect(),
            ..Metadata::default()
        });
        self.ask_for_all(false);
    }

    // What is wanted.

    /// Asks for everything again, not too often. `new` if the answer should have something new, and not if something has failed
    /// and may only fail again. Returns the number that [`Ask::number`] has to reach.
    pub(crate) fn ask_for_all(&mut self, new: bool) -> u64 {
        if new {
            self.same = 0;
        }
        self.number += 1;
        self.full.0 = self.number;
        self.number
    }

    /// The same right now.
    pub(crate) fn ask_for_all_now(&mut self) -> u64 {
        self.last = None;
        self.ask_for_all(true)
    }

    /// Asks for these right now, and for nothing else.
    pub(crate) fn ask_for<'a>(
        &mut self,
        topics: impl IntoIterator<Item = &'a str>,
        now: Instant,
    ) -> u64 {
        self.last = None;
        self.same = 0;
        self.number += 1;
        self.some.0 = self.number;
        for topic in topics {
            self.touch(topic, now);
            self.asked.insert(topic.into(), self.number);
        }
        self.number
    }

    /// The number of a request for this topic that is due or on its way.
    pub(crate) fn asked_for(&self, topic: &str) -> Option<u64> {
        self.asked.get(topic).copied()
    }

    /// Somebody uses this topic, so it is not forgotten. Returns whether it was known.
    pub(crate) fn touch(&mut self, topic: &str, now: Instant) -> bool {
        match self.wanted.get_mut(topic) {
            Some(w) => w.used = w.used.max(now),
            None => {
                let new = Wanted {
                    used: now,
                    followers: 0,
                    create: false,
                };
                self.wanted.insert(topic.into(), new);
            }
        }
        self.picture.topics.contains_key(topic)
    }

    pub(crate) fn follow(&mut self, topics: &BTreeSet<Arc<str>>, create: bool, now: Instant) {
        for topic in topics {
            self.touch(topic, now);
            let w = self.wanted.get_mut(topic).expect("it was touched");
            w.followers += 1;
            w.create |= create;
        }
        let new = topics
            .iter()
            .filter(|t| !self.picture.topics.contains_key(*t));
        let new: Vec<_> = new.cloned().collect();
        if !new.is_empty() {
            self.ask_for(new.iter().map(|t| &**t), now);
        }
    }

    pub(crate) fn unfollow(&mut self, topics: &BTreeSet<Arc<str>>, now: Instant) {
        for topic in topics {
            if let Some(w) = self.wanted.get_mut(topic) {
                w.followers = w.followers.saturating_sub(1);
                w.used = now;
            }
        }
    }

    pub(crate) fn follow_all(&mut self, yes: bool) {
        match yes {
            true => {
                self.all += 1;
                self.ask_for_all_now();
            }
            false => self.all = self.all.saturating_sub(1),
        }
    }

    /// What we know about this topic has led to an error.
    pub(crate) fn is_wrong(&mut self, topic: &str) -> u64 {
        let number = self.ask_for_all(false);
        self.stale.insert(topic.into(), number);
        number
    }

    pub(crate) fn is_stale(&self, topic: &str) -> bool {
        self.stale.contains_key(topic)
    }

    fn is_wanted(&self, topic: &str, now: Instant) -> bool {
        self.all > 0
            // Not before the first answer.
            || self.asked.contains_key(topic)
            || self
                .wanted
                .get(topic)
                .is_some_and(|w| w.followers > 0 || w.used + self.max_idle > now)
    }

    // Requests.

    fn is_old(&self, now: Instant) -> bool {
        self.last_success.is_none_or(|at| at + self.max_age <= now)
    }

    pub(crate) fn needs_update(&self) -> bool {
        self.full.0 > self.full.1 || self.some.0 > self.some.1 || !self.to_create.is_empty()
    }

    /// How long until the next request.
    pub(crate) fn next_update(&mut self, now: Instant) -> Duration {
        if self.is_old(now) {
            // It is time, no matter what the last answers had.
            self.same = 0;
        }
        let wait = |until: Option<Instant>| {
            until.map_or(Duration::ZERO, |at| at.saturating_duration_since(now))
        };
        let due = match self.needs_update() {
            true => Duration::ZERO,
            false => wait(self.last_success.map(|at| at + self.max_age)),
        };
        // The first wait is also there without a failure, so that nobody asks all the time.
        let mut pause = self
            .backoff
            .after(self.failures.saturating_sub(1), self.chance);
        if self.same > 0 {
            pause = pause.max(self.backoff.after(self.same - 1, self.chance));
        }
        due.max(wait(self.last.map(|at| at + pause)))
    }

    /// What to ask for now.
    pub(crate) fn next_ask(&mut self, now: Instant) -> Ask {
        let number = self.number;
        let creates = |topics: &[Arc<str>], wanted: &BTreeMap<Arc<str>, Wanted>| {
            !topics.is_empty()
                && topics
                    .iter()
                    .all(|t| wanted.get(t).is_some_and(|w| w.create))
        };
        if self.full.0 > self.full.1 || self.is_old(now) {
            let topics: Vec<_> = self
                .wanted
                .keys()
                .filter(|t| self.is_wanted(t, now))
                .cloned()
                .collect();
            let create = creates(&topics, &self.wanted);
            return Ask {
                number,
                partial: false,
                topics: (self.all == 0).then_some(topics),
                create: self.all == 0 && create,
            };
        }
        if self.some.0 <= self.some.1 && !self.to_create.is_empty() {
            return Ask {
                number: self.some.1,
                partial: true,
                topics: Some(self.to_create.iter().cloned().collect()),
                create: true,
            };
        }
        let topics: Vec<_> = self.asked.keys().cloned().collect();
        Ask {
            number,
            partial: true,
            create: creates(&topics, &self.wanted),
            topics: Some(topics),
        }
    }

    // Answers.

    /// There was no answer. `chance` is from 0 to 1.
    pub(crate) fn failed(&mut self, now: Instant, chance: f64) {
        self.last = Some(now);
        self.failures += 1;
        self.same = 0;
        self.chance = chance;
    }

    /// `version` is that of the answer.
    pub(crate) fn answered(
        &mut self,
        ask: &Ask,
        resp: &MetadataResponse,
        version: i16,
        now: Instant,
        chance: f64,
    ) {
        self.some.1 = self.some.1.max(ask.number);
        self.last = Some(now);
        self.failures = 0;
        self.same += 1;
        self.chance = chance;
        if !ask.partial {
            self.full.1 = ask.number;
            self.last_success = Some(now);
        }
        let old = self.picture.clone();
        let mut topics = BTreeMap::new();
        let mut again = false;
        for t in &resp.topics {
            // Only a topic that was asked for by its ID can have no name.
            let Some(name) = t.name.as_ref().map(|n| n.0.as_str()) else {
                continue;
            };
            let error = ResponseError::try_from_code(t.error_code);
            let is_new = |id: Uuid| {
                // Between the end of a topic and the next one of this name, we may have lost its ID.
                !id.is_nil() && old.topic_id(name) != Some(id)
            };
            if !self.is_wanted(name, now) {
                continue;
            }
            let name: Arc<str> = match old.topics.get_key_value(name) {
                Some((name, _)) => name.clone(),
                None => name.into(),
            };
            let mut topic = Topic {
                error,
                id: t.topic_id,
                internal: t.is_internal,
                partitions: Vec::new(),
            };
            if ask.create {
                self.to_create.remove(&name);
            }
            if let Some(error) = error {
                let w = self.wanted.get(&name);
                let missing = error == ResponseError::UnknownTopicOrPartition;
                if missing && !ask.create && w.is_some_and(|w| w.create) {
                    self.to_create.insert(name.clone());
                }
                // Nobody has to ask again and again for a topic that nobody waits for.
                again |= Error::broker("metadata", error).is_stale_metadata()
                    && w.is_some_and(|w| w.followers > 0);
            } else {
                let is_new = is_new(t.topic_id);
                for p in &t.partitions {
                    let old = old.partition(&name, p.partition_index);
                    topic
                        .partitions
                        .extend(self.newer(&name, p, old, is_new, version));
                    let error = ResponseError::try_from_code(p.error_code);
                    again |=
                        error.is_some_and(|e| Error::broker("metadata", e).is_stale_metadata());
                }
                topic.partitions.sort_by_key(|p| p.index);
                topic.partitions.dedup_by_key(|p| p.index);
            }
            topics.insert(name, Arc::new(topic));
        }
        if ask.partial {
            for (name, topic) in &old.topics {
                if !topics.contains_key(name) && self.is_wanted(name, now) {
                    topics.insert(name.clone(), topic.clone());
                }
            }
        }
        let brokers = resp.brokers.iter().filter_map(|b| {
            let port = u16::try_from(b.port).ok()?;
            let node = Node::new(b.node_id.0, &b.host, port, b.rack.as_deref());
            Some((node.id, node))
        });
        self.show(Metadata {
            version: 0,
            cluster_id: resp.cluster_id.as_ref().map(|id| id.as_str().into()),
            controller: Some(resp.controller_id.0).filter(|id| *id >= 0),
            brokers: brokers.collect(),
            topics,
            names: HashMap::new(),
        });
        self.stale.retain(|_, n| *n > ask.number);
        let unwanted = |t: &Arc<str>| !self.is_wanted(t, now);
        let gone: Vec<_> = self
            .wanted
            .keys()
            .filter(|t| unwanted(t))
            .cloned()
            .collect();
        for topic in gone {
            self.wanted.remove(&topic);
            self.to_create.remove(&topic);
        }
        let known = std::mem::take(&mut self.epochs);
        let known = known.into_iter().filter(|(t, _)| self.is_wanted(t, now));
        self.epochs = known.collect();
        self.asked.retain(|_, n| *n > ask.number);
        if again {
            self.ask_for_all(false);
        }
    }

    /// The next picture.
    fn show(&mut self, mut new: Metadata) {
        new.version = self.picture.version + 1;
        let named = new.topics.iter().filter(|(_, t)| !t.id.is_nil());
        new.names = named.map(|(name, t)| (t.id, name.clone())).collect();
        self.picture = Arc::new(new);
    }

    /// What counts from now on: `new`, or what we had if that is newer.
    fn newer(
        &mut self,
        topic: &Arc<str>,
        new: &MetadataResponsePartition,
        old: Option<&Partition>,
        topic_is_new: bool,
        version: i16,
    ) -> Option<Partition> {
        let ids = |all: &[kafka_protocol::messages::BrokerId]| all.iter().map(|b| b.0).collect();
        // Before version 9, a broker could name an epoch that does not fit to the leader (KAFKA-9212).
        let epoch = Some(new.leader_epoch).filter(|e| *e >= 0 && version >= 9);
        let partition = Partition {
            index: new.partition_index,
            leader: Some(new.leader_id.0).filter(|id| *id >= 0),
            epoch,
            replicas: ids(&new.replica_nodes),
            isr: ids(&new.isr_nodes),
            offline: ids(&new.offline_replicas),
            error: ResponseError::try_from_code(new.error_code),
        };
        let Some(epoch) = epoch else {
            if let Some(known) = self.epochs.get_mut(topic) {
                known.remove(&new.partition_index);
            }
            self.same = 0;
            return Some(partition);
        };
        let known = self.epochs.entry(topic.clone()).or_default();
        let seen = known.get(&new.partition_index).copied();
        if !topic_is_new && seen.is_some_and(|seen| epoch < seen) {
            return old.cloned();
        }
        if topic_is_new || seen.is_none_or(|seen| epoch > seen) {
            self.same = 0;
        }
        known.insert(new.partition_index, epoch);
        Some(partition)
    }

    pub(crate) fn last_epoch(&self, topic: &str, partition: i32) -> Option<i32> {
        self.epochs.get(topic)?.get(&partition).copied()
    }

    /// An answer that is not about metadata has named this epoch. If it is new, the leader that we know is not the right one
    /// any more.
    pub(crate) fn epoch_seen(&mut self, topic: &str, partition: i32, epoch: i32) -> bool {
        let known = self
            .epochs
            .get_mut(topic)
            .and_then(|t| t.get_mut(&partition));
        // Without one, we cannot know what is newer.
        let Some(known) = known.filter(|known| **known < epoch) else {
            return false;
        };
        *known = epoch;
        self.change(&[(topic, partition, None, epoch)]);
        self.ask_for_all(false);
        true
    }

    /// New leaders that came with another answer (KIP-951). Returns those that we did not know.
    pub(crate) fn update_leaders(
        &mut self,
        leaders: &[(&str, i32, i32, i32)],
        nodes: &[Node],
    ) -> Vec<(Arc<str>, i32)> {
        let mut changes = Vec::new();
        let mut out = Vec::new();
        for &(topic, partition, leader, epoch) in leaders {
            if leader < 0 || epoch < 0 {
                continue;
            }
            let known = |n: &i32| nodes.iter().any(|node| node.id == *n);
            let seen = self.last_epoch(topic, partition);
            if seen.is_some_and(|seen| epoch <= seen)
                || !(known(&leader) || self.picture.brokers.contains_key(&leader))
                || self.picture.partition(topic, partition).is_none()
            {
                continue;
            }
            let Some((name, _)) = self.picture.topics.get_key_value(topic) else {
                continue;
            };
            let name = name.clone();
            let known = self.epochs.entry(name.clone()).or_default();
            known.insert(partition, epoch);
            changes.push((topic, partition, Some(leader), epoch));
            out.push((name, partition));
        }
        if changes.is_empty() {
            return out;
        }
        let mut new = (*self.picture).clone();
        new.brokers.extend(nodes.iter().map(|n| (n.id, n.clone())));
        self.show(new);
        self.change(&changes);
        for (topic, _) in &out {
            self.stale.remove(topic);
        }
        out
    }

    fn change(&mut self, partitions: &[(&str, i32, Option<i32>, i32)]) {
        let mut new = (*self.picture).clone();
        for &(topic, partition, leader, epoch) in partitions {
            let Some(t) = new.topics.get_mut(topic) else {
                continue;
            };
            let t = Arc::make_mut(t);
            if let Some(p) = t.partitions.iter_mut().find(|p| p.index == partition) {
                p.leader = leader;
                p.epoch = Some(epoch);
            }
        }
        self.show(new);
    }

    pub(crate) fn number(&self) -> u64 {
        self.number
    }

    /// `None` if it is not known, or has turned out to be the wrong one.
    pub(crate) fn controller(&self) -> Option<Node> {
        let id = self.picture.controller?;
        self.picture.brokers.get(&id).cloned()
    }

    pub(crate) fn controller_is_wrong(&mut self) {
        if self.picture.controller.is_some() {
            let mut new = (*self.picture).clone();
            new.controller = None;
            self.show(new);
        }
        self.ask_for_all(false);
    }

    /// The leader of a partition, or why there is none.
    pub(crate) fn leader(&self, topic: &str, partition: i32) -> Result<Node> {
        if let Some(node) = self.picture.leader(topic, partition) {
            return Ok(node.clone());
        }
        let unknown = ResponseError::UnknownTopicOrPartition;
        let error = match self.picture.topics.get(topic) {
            None => unknown,
            Some(t) => match (t.error, t.partition(partition)) {
                (Some(e), _) => e,
                (None, None) => unknown,
                (None, Some(_)) => ResponseError::LeaderNotAvailable,
            },
        };
        Err(Error::broker("looking for a leader", error))
    }
}

#[cfg(test)]
mod tests {
    //! Ported from Apache Kafka, see `tests/java/LICENSE-kafka`.

    use kafka_protocol::messages::metadata_response::{
        MetadataResponseBroker, MetadataResponseTopic,
    };
    use kafka_protocol::messages::{BrokerId, TopicName};
    use kafka_protocol::protocol::StrBytes;

    use super::*;

    const MS: Duration = Duration::from_millis(1);
    /// The newest version of the answer.
    const NEW: i16 = 13;

    fn tracker() -> Tracker {
        tracker_with(100, 1000, 1000)
    }

    fn tracker_with(backoff: u32, backoff_max: u32, max_age: u32) -> Tracker {
        let config = ClientConfig {
            retry_backoff: backoff * MS,
            retry_backoff_max: backoff_max * MS,
            metadata_max_age: max_age * MS,
            metadata_max_idle: 60_000 * MS,
            ..ClientConfig::default()
        };
        let mut t = Tracker::new(&config, vec![Node::new(-1, "localhost", 9002, None)]);
        // Java starts without anything to do.
        t.full = (0, 0);
        t
    }

    fn text(s: &str) -> StrBytes {
        StrBytes::from_string(s.to_string())
    }

    fn id(n: u128) -> Uuid {
        Uuid::from_u128(n)
    }

    fn part(index: i32, leader: i32, epoch: i32) -> MetadataResponsePartition {
        let nodes = |all: &[i32]| all.iter().map(|n| BrokerId(*n)).collect::<Vec<_>>();
        MetadataResponsePartition::default()
            .with_partition_index(index)
            .with_leader_id(BrokerId(leader))
            .with_leader_epoch(epoch)
            .with_replica_nodes(nodes(&[leader]))
            .with_isr_nodes(nodes(&[leader]))
    }

    fn topic(
        name: &str,
        id: Uuid,
        partitions: Vec<MetadataResponsePartition>,
    ) -> MetadataResponseTopic {
        MetadataResponseTopic::default()
            .with_name(Some(TopicName(text(name))))
            .with_topic_id(id)
            .with_partitions(partitions)
    }

    fn failed(name: &str, error: ResponseError) -> MetadataResponseTopic {
        topic(name, Uuid::nil(), Vec::new()).with_error_code(error.code())
    }

    fn answer(brokers: i32, topics: Vec<MetadataResponseTopic>) -> MetadataResponse {
        let broker = |n| {
            MetadataResponseBroker::default()
                .with_node_id(BrokerId(n))
                .with_host(text("localhost"))
                .with_port(1969 + n)
        };
        MetadataResponse::default()
            .with_cluster_id(Some(text("cluster")))
            .with_controller_id(BrokerId(-1))
            .with_brokers((0..brokers).map(broker).collect())
            .with_topics(topics)
    }

    /// An answer to everything that was asked for. All topics in it are of interest.
    fn update(t: &mut Tracker, resp: MetadataResponse, partial: bool, now: Instant) {
        for topic in &resp.topics {
            t.touch(topic.name.as_ref().unwrap(), now);
        }
        let ask = Ask {
            number: t.number(),
            partial,
            topics: None,
            create: false,
        };
        t.answered(&ask, &resp, NEW, now, 0.5);
    }

    fn epoch(t: &Tracker, topic: &str) -> Option<i32> {
        t.last_epoch(topic, 0)
    }

    /// Java: MetadataTest.testTimeToNextUpdate
    #[test]
    fn the_next_update_is_after_the_pause_and_when_metadata_is_old() {
        for (backoff, max_age) in [(100, 1000), (1000, 100), (0, 0), (0, 100), (100, 0)] {
            let mut now = Instant::now();
            let mut t = tracker_with(backoff, backoff, max_age);
            let larger = backoff.max(max_age) * MS;
            assert_eq!(t.next_update(now), Duration::ZERO);
            update(&mut t, answer(1, vec![]), false, now);
            assert_eq!(t.next_update(now), larger);
            t.ask_for_all(true);
            assert_eq!(t.next_update(now), backoff * MS);
            update(&mut t, answer(1, vec![]), false, now);
            assert_eq!(t.next_update(now), larger);
            now += larger;
            assert_eq!(t.next_update(now), Duration::ZERO);
            assert_eq!(t.next_update(now + MS), Duration::ZERO);
        }
    }

    /// Java: MetadataTest.testUpdateMetadataAllowedImmediatelyAfterBootstrap
    #[test]
    fn the_first_update_is_right_away() {
        let mut t = Tracker::new(&ClientConfig::default(), Vec::new());
        assert!(t.needs_update());
        assert_eq!(t.next_update(Instant::now()), Duration::ZERO);
    }

    /// Java: MetadataTest.testTimeToNextUpdateRetryBackoff, AdminMetadataManagerTest.testMetadataRefreshBackoff
    #[test]
    fn there_is_a_pause_after_a_failure() {
        let now = Instant::now();
        for chance in [0.0, 0.5, 1.0] {
            let mut t = tracker();
            t.failed(now, chance);
            let pause = (80.0 + 40.0 * chance) as u32 * MS;
            assert_eq!(t.next_update(now), pause);
            // Asking for it does not make it faster.
            t.ask_for_all(true);
            assert_eq!(t.next_update(now), pause);
            assert_eq!(t.next_update(now + pause), Duration::ZERO);
        }
        let mut t = tracker();
        for pause in [100, 200, 400, 800, 1000, 1000] {
            t.failed(now, 0.5);
            assert_eq!(t.next_update(now), pause * MS);
        }
    }

    /// Java: MetadataTest.testFailedUpdate
    #[test]
    fn a_failure_does_not_make_metadata_newer() {
        let start = Instant::now();
        let mut t = tracker();
        update(&mut t, answer(1, vec![]), false, start + 100 * MS);
        assert_eq!(t.next_update(start + 1000 * MS), 100 * MS);
        t.failed(start + 1100 * MS, 0.5);
        assert_eq!(t.next_update(start + 1100 * MS), 100 * MS);
        assert_eq!(t.last_success, Some(start + 100 * MS));
        update(&mut t, answer(1, vec![]), false, start + 100 * MS);
        assert_eq!(t.next_update(start + 1000 * MS), 100 * MS);
    }

    /// Java: ProducerMetadataTest.testMetadataEquivalentResponsesBackoff
    #[test]
    fn answers_without_news_make_the_pause_longer() {
        let mut now = Instant::now();
        let mut t = tracker_with(100, 1000, 100_000);
        let resp = || answer(1, vec![topic("t", Uuid::nil(), vec![part(0, 0, 5)])]);
        update(&mut t, resp(), false, now);
        for pause in [100, 100, 200, 400, 800, 1000, 1000] {
            t.ask_for_all(false);
            assert_eq!(t.next_update(now), pause * MS);
            now += pause * MS;
            update(&mut t, resp(), false, now);
        }
        // Something new starts again from the beginning.
        let resp = answer(1, vec![topic("t", Uuid::nil(), vec![part(0, 0, 6)])]);
        update(&mut t, resp, false, now);
        t.ask_for_all(false);
        assert_eq!(t.next_update(now), 100 * MS);
    }

    /// Java: MetadataTest.testIgnoreLeaderEpochInOlderMetadataResponse
    #[test]
    fn epochs_of_old_versions_are_not_trusted() {
        let now = Instant::now();
        let mut t = tracker();
        t.touch("topic", now);
        for version in 1..=NEW {
            let resp = answer(6, vec![topic("topic", Uuid::nil(), vec![part(0, 5, 10)])]);
            let ask = t.next_ask(now);
            t.answered(&ask, &resp, version, now, 0.5);
            let p = t.picture().partition("topic", 0).unwrap();
            assert_eq!(p.epoch, (version >= 9).then_some(10), "{version}");
            assert_eq!(t.leader("topic", 0).unwrap().id, 5);
        }
    }

    /// Java: MetadataTest.testStaleMetadata
    #[test]
    fn an_older_epoch_changes_nothing() {
        let now = Instant::now();
        let mut t = tracker();
        let nodes = |all: &[i32]| all.iter().map(|n| BrokerId(*n)).collect::<Vec<_>>();
        let p = |epoch, isr| {
            let p = part(0, 1, epoch).with_replica_nodes(nodes(&[1, 2, 3]));
            vec![topic(
                "topic",
                Uuid::nil(),
                vec![p.with_isr_nodes(nodes(isr))],
            )]
        };
        update(&mut t, answer(4, p(10, &[1, 2, 3])), false, now);
        update(&mut t, answer(4, p(9, &[1, 2])), false, now + MS);
        assert_eq!(epoch(&t, "topic"), Some(10));
        let known = t.picture().partition("topic", 0).unwrap();
        assert_eq!((&known.isr[..], known.epoch), (&[1, 2, 3][..], Some(10)));
    }

    /// Java: MetadataTest.testRequestUpdate
    #[test]
    fn a_new_epoch_asks_for_an_update() {
        let now = Instant::now();
        let mut t = tracker();
        assert!(!t.needs_update());
        let resp = answer(1, vec![topic("topic", Uuid::nil(), vec![part(0, 0, 0)])]);
        update(&mut t, resp, false, now);
        let epochs = [42, 42, 41, 41, 42, 43, 43, 42, 41, 44];
        let new = [
            true, false, false, false, false, true, false, false, false, true,
        ];
        for (epoch, new) in epochs.into_iter().zip(new) {
            assert_eq!(t.epoch_seen("topic", 0, epoch), new);
            assert_eq!(t.needs_update(), new);
            update(&mut t, answer(1, vec![]), false, now);
            assert!(!t.needs_update());
        }
    }

    /// Java: MetadataTest.testUpdateLastEpoch
    #[test]
    fn epochs_never_go_back() {
        let now = Instant::now();
        let mut t = tracker();
        update(&mut t, answer(1, vec![]), false, now);
        // Without one, nobody knows what is newer.
        for e in 0..3 {
            assert!(!t.epoch_seen("t", 0, e));
        }
        assert_eq!(epoch(&t, "t"), None);
        let resp = |e| answer(1, vec![topic("t", Uuid::nil(), vec![part(0, 0, e)])]);
        update(&mut t, resp(10), false, now);
        assert_eq!(epoch(&t, "t"), Some(10));
        assert!(!t.epoch_seen("t", 0, 1));
        assert!(!t.epoch_seen("t", 0, 10));
        assert_eq!(epoch(&t, "t"), Some(10));
        assert!(t.epoch_seen("t", 0, 12));
        assert_eq!(epoch(&t, "t"), Some(12));
        update(&mut t, resp(12), false, now);
        assert_eq!(epoch(&t, "t"), Some(12));
        update(&mut t, resp(11), false, now);
        assert_eq!(epoch(&t, "t"), Some(12));
    }

    /// Java: MetadataTest.testEpochUpdateAfterTopicDeletion
    #[test]
    fn a_topic_that_is_created_again_begins_with_new_epochs() {
        let now = Instant::now();
        let mut t = tracker();
        update(
            &mut t,
            answer(1, vec![topic("t", id(1), vec![part(0, 0, 10)])]),
            false,
            now,
        );
        assert_eq!(epoch(&t, "t"), Some(10));
        let gone = failed("t", ResponseError::UnknownTopicOrPartition);
        update(&mut t, answer(1, vec![gone]), false, now);
        assert_eq!(epoch(&t, "t"), Some(10));
        assert!(t.picture().partition("t", 0).is_none());
        update(
            &mut t,
            answer(1, vec![topic("t", id(2), vec![part(0, 0, 5)])]),
            false,
            now,
        );
        assert_eq!(epoch(&t, "t"), Some(5));
        assert_eq!(t.leader("t", 0).unwrap().id, 0);
    }

    /// Java: MetadataTest.testEpochUpdateOnChangedTopicIds
    #[test]
    fn epochs_belong_to_the_id_of_a_topic() {
        let now = Instant::now();
        let mut t = tracker();
        // ID, epoch in the answer, and what is known then.
        for (n, new, known) in [
            (0, 100, 100),
            (1, 10, 10),
            (1, 10, 10),
            (1, 12, 12),
            (1, 11, 12),
            (2, 3, 3),
            (3, 20, 20),
        ] {
            update(
                &mut t,
                answer(1, vec![topic("t", id(n), vec![part(0, 0, new)])]),
                false,
                now,
            );
            assert_eq!(epoch(&t, "t"), Some(known), "{n} {new}");
        }
    }

    /// Java: MetadataTest.testRejectOldMetadata
    #[test]
    fn old_metadata_is_not_accepted() {
        let now = Instant::now();
        let mut t = tracker();
        let resp = |e, isr: &[i32]| {
            let isr = isr.iter().map(|n| BrokerId(*n)).collect();
            answer(
                1,
                vec![topic(
                    "t",
                    Uuid::nil(),
                    vec![part(0, 0, e).with_isr_nodes(isr)],
                )],
            )
        };
        let isr = |t: &Tracker| t.picture().partition("t", 0).map(|p| p.isr.len());
        update(&mut t, resp(100, &[0]), false, now);
        assert_eq!((isr(&t), epoch(&t, "t")), (Some(1), Some(100)));
        update(&mut t, resp(99, &[]), false, now);
        assert_eq!((isr(&t), epoch(&t, "t")), (Some(1), Some(100)));
        update(&mut t, resp(100, &[]), false, now);
        assert_eq!((isr(&t), epoch(&t, "t")), (Some(0), Some(100)));
        // It is gone, but its epoch is not.
        update(&mut t, answer(1, vec![]), false, now);
        assert_eq!((isr(&t), epoch(&t, "t")), (None, Some(100)));
        update(&mut t, resp(99, &[0]), false, now);
        assert_eq!((isr(&t), epoch(&t, "t")), (None, Some(100)));
    }

    /// Java: MetadataTest.testOutOfBandEpochUpdate, ConsumerMetadataTest.testInvalidPartitionLeadershipUpdates
    #[test]
    fn a_leader_does_not_count_when_there_is_a_newer_one() {
        let now = Instant::now();
        let mut t = tracker();
        assert!(!t.epoch_seen("t", 0, 99));
        let resp = |e| {
            let all = (0..5).map(|p| part(p, 0, e)).collect();
            answer(1, vec![topic("t", Uuid::nil(), all)])
        };
        update(&mut t, resp(100), false, now);
        assert_eq!(t.leader("t", 0).unwrap().id, 0);
        assert!(t.epoch_seen("t", 0, 101));
        for _ in 0..2 {
            assert_eq!(t.picture().topics["t"].partitions.len(), 5);
            let e = t.leader("t", 0).unwrap_err();
            assert_eq!(e.code(), Some(ResponseError::LeaderNotAvailable));
            assert_eq!(epoch(&t, "t"), Some(101));
            // An old answer does not change that.
            update(&mut t, resp(100), false, now);
        }
        update(&mut t, resp(101), false, now);
        assert_eq!(t.leader("t", 0).unwrap().id, 0);
    }

    /// Java: MetadataTest.testNoEpoch
    #[test]
    fn it_works_without_epochs() {
        let now = Instant::now();
        let mut t = tracker();
        update(
            &mut t,
            answer(1, vec![topic("t", Uuid::nil(), vec![part(0, 0, -1)])]),
            false,
            now,
        );
        assert_eq!(epoch(&t, "t"), None);
        assert_eq!(t.leader("t", 0).unwrap().id, 0);
        assert!(!t.epoch_seen("t", 0, 10));
        assert_eq!(t.leader("t", 0).unwrap().id, 0);
        assert_eq!(t.picture().partition("t", 0).unwrap().epoch, None);
    }

    /// Java: MetadataTest.testClusterCopy, MetadataTest.testInvalidTopicError, MetadataTest.testTopicAuthorizationError
    /// Java: MetadataTest.testMetadataTopicErrors
    #[test]
    fn each_topic_has_its_own_error() {
        use ResponseError::{InvalidTopicException, TopicAuthorizationFailed};
        let now = Instant::now();
        let mut t = tracker();
        let parts = |n| (0..n).map(|p| part(p, 0, 0)).collect::<Vec<_>>();
        let internal = topic("__consumer_offsets", id(3), parts(3)).with_is_internal(true);
        let resp = answer(
            4,
            vec![
                topic("topic1", id(1), parts(2)),
                topic("topic2", id(2), parts(3)),
                internal,
                failed("topic3", InvalidTopicException),
                failed("topic4", TopicAuthorizationFailed),
            ],
        );
        update(&mut t, resp, false, now);
        let m = t.picture().clone();
        assert_eq!(m.cluster_id.as_deref(), Some("cluster"));
        assert_eq!(m.brokers.len(), 4);
        assert_eq!(m.topics["topic1"].partitions.len(), 2);
        assert_eq!(m.topics["topic2"].partitions.len(), 3);
        let internal: Vec<_> = m.topics.iter().filter(|t| t.1.internal).collect();
        assert_eq!(&**internal[0].0, "__consumer_offsets");
        assert_eq!(internal.len(), 1);
        for (name, error) in [
            ("topic3", InvalidTopicException),
            ("topic4", TopicAuthorizationFailed),
        ] {
            assert_eq!(m.topics[name].error, Some(error));
            let e = t.leader(name, 0).unwrap_err();
            assert_eq!(e.code(), Some(error));
            assert!(!e.is_retriable());
        }
        // The next good answer ends it.
        update(
            &mut t,
            answer(4, vec![topic("topic4", id(4), parts(1))]),
            false,
            now,
        );
        assert!(t.leader("topic4", 0).is_ok());
        assert!(!t.picture().topics.contains_key("topic3"));
    }

    /// Java: MetadataTest.testRequestVersion
    #[test]
    fn what_is_asked_for_during_a_request_needs_another_one() {
        let now = Instant::now();
        let mut t = tracker();
        t.ask_for_all(true);
        let ask = t.next_ask(now);
        t.answered(&ask, &answer(1, vec![]), NEW, now, 0.5);
        assert!(!t.needs_update());
        t.ask_for(["a"], now);
        let ask = t.next_ask(now);
        t.ask_for(["b"], now);
        t.answered(
            &ask,
            &answer(1, vec![topic("a", id(1), vec![])]),
            NEW,
            now,
            0.5,
        );
        assert!(t.needs_update());
        let ask = t.next_ask(now);
        assert_eq!(ask.topics, Some(vec!["b".into()]));
        t.answered(
            &ask,
            &answer(1, vec![topic("b", id(2), vec![])]),
            NEW,
            now,
            0.5,
        );
        assert!(!t.needs_update());
        assert_eq!(t.picture().topics.len(), 2);
        // The same for everything. Java forgets this one.
        t.ask_for_all(true);
        let ask = t.next_ask(now);
        t.ask_for_all(true);
        t.answered(&ask, &answer(1, vec![]), NEW, now, 0.5);
        assert!(t.needs_update());
    }

    /// Java: MetadataTest.testPartialMetadataUpdate, ProducerMetadataTest.testMetadataPartialUpdate
    /// Java: ProducerMetadataTest.testRequestUpdateForTopic
    #[test]
    fn new_topics_are_asked_for_alone() {
        let mut now = Instant::now();
        let mut t = tracker();
        let t1 = || topic("t1", id(1), vec![part(0, 0, 1)]);
        t.ask_for_all(true);
        assert!(!t.next_ask(now).partial);
        update(&mut t, answer(1, vec![t1()]), false, now);
        assert!(!t.needs_update());
        t.ask_for(["t2"], now);
        // At once, although there has just been an answer.
        assert_eq!(t.next_update(now), Duration::ZERO);
        let ask = t.next_ask(now);
        assert!(ask.partial);
        assert_eq!(ask.topics, Some(vec!["t2".into()]));
        t.answered(
            &ask,
            &answer(1, vec![topic("t2", id(2), vec![])]),
            NEW,
            now,
            0.5,
        );
        assert!(!t.needs_update());
        // What the answer does not name is still there.
        assert!(t.leader("t1", 0).is_ok());
        // Both together are one request for everything.
        t.ask_for_all(true);
        t.ask_for(["t3"], now);
        let ask = t.next_ask(now);
        assert!(!ask.partial);
        assert_eq!(ask.topics.as_ref().unwrap().len(), 3);
        // An answer about some does not end the wish for all.
        update(&mut t, answer(1, vec![t1()]), true, now);
        assert!(t.needs_update());
        update(&mut t, answer(1, vec![t1()]), false, now);
        assert!(!t.needs_update());
        // It is so old that all of it is due anyway.
        t.ask_for(["t4"], now);
        now += 1000 * MS;
        assert!(!t.next_ask(now).partial);
    }

    /// Java: ProducerMetadataTest.testTimeToNextUpdateOverwriteBackoff
    #[test]
    fn only_topics_that_are_new_are_asked_for_at_once() {
        let now = Instant::now();
        let mut t = tracker();
        update(&mut t, answer(1, vec![]), false, now);
        assert!(!t.touch("new", now));
        t.ask_for(["new"], now);
        assert_eq!(t.next_update(now), Duration::ZERO);
        update(
            &mut t,
            answer(1, vec![topic("new", id(1), vec![])]),
            false,
            now,
        );
        assert!(t.touch("new", now));
        assert_eq!(t.next_update(now), 1000 * MS);
    }

    /// Java: ProducerMetadataTest.testTopicExpiry
    #[test]
    fn topics_that_nobody_uses_are_forgotten() {
        let idle = 60_000 * MS;
        let mut now = Instant::now();
        let mut t = tracker();
        let resp = |name| answer(1, vec![topic(name, id(1), vec![])]);
        let next = |t: &mut Tracker, name, now| {
            let ask = t.next_ask(now);
            t.answered(&ask, &resp(name), NEW, now, 0.5);
            t.picture().topics.contains_key(name)
        };
        t.ask_for(["topic1"], now);
        assert!(next(&mut t, "topic1", now));
        now += idle;
        assert!(!next(&mut t, "topic1", now));
        assert_eq!(t.next_ask(now + idle).topics, Some(vec![]));
        t.ask_for(["topic2"], now);
        assert!(next(&mut t, "topic2", now));
        for _ in 0..3 {
            now += idle / 2;
            assert!(next(&mut t, "topic2", now));
            t.touch("topic2", now);
        }
        // Nobody forgets a topic before the first answer.
        t.ask_for(["topic3"], now);
        now += idle * 2;
        assert_eq!(t.next_ask(now).topics, Some(vec!["topic3".into()]));
        assert!(next(&mut t, "topic3", now));
        // Somebody follows it, so it stays.
        t.follow(&BTreeSet::from(["topic4".into()]), false, now);
        now += idle * 2;
        assert!(next(&mut t, "topic4", now));
        now += idle * 2;
        assert!(next(&mut t, "topic4", now));
        t.unfollow(&BTreeSet::from(["topic4".into()]), now);
        now += idle;
        assert!(!next(&mut t, "topic4", now));
    }

    /// Java: MetadataTest.testNodeIfOffline, MetadataTest.testNodeIfOnlineWhenNotInReplicaSet
    /// Java: MetadataTest.testNodeIfOnlineNonExistentTopicPartition
    #[test]
    fn a_replica_has_to_be_online() {
        let now = Instant::now();
        let mut t = tracker();
        let all = |n: &[i32]| n.iter().map(|n| BrokerId(*n)).collect::<Vec<_>>();
        let p = part(0, 0, 99)
            .with_replica_nodes(all(&[0, 1]))
            .with_offline_replicas(all(&[1]));
        update(
            &mut t,
            answer(3, vec![topic("t", id(1), vec![p])]),
            false,
            now,
        );
        let m = t.picture();
        assert_eq!(m.replica("t", 0, 0).unwrap().id, 0);
        assert!(m.replica("t", 0, 1).is_none(), "offline");
        assert!(m.replica("t", 0, 2).is_none(), "not a replica");
        assert!(m.replica("t", 1, 0).is_none(), "no such partition");
        assert_eq!(m.brokers.len(), 3);
    }

    /// A broker is away and comes back as the leader, and we hear of it in the other order.
    ///
    /// Java: MetadataTest.testLeaderMetadataInconsistentWithBrokerMetadata, MetadataSnapshotTest.testMissingLeaderEndpoint
    #[test]
    fn a_leader_that_is_not_among_the_brokers_does_not_count() {
        let now = Instant::now();
        let mut t = tracker();
        update(
            &mut t,
            answer(3, vec![topic("t", Uuid::nil(), vec![part(0, 0, 10)])]),
            false,
            now,
        );
        let mut second = answer(3, vec![topic("t", Uuid::nil(), vec![part(0, 1, 8)])]);
        second.brokers.remove(0);
        update(&mut t, second, false, now);
        assert!(t.picture().leader("t", 0).is_none());
        assert!(t.leader("t", 0).unwrap_err().is_retriable());
        assert_eq!(epoch(&t, "t"), Some(10));
    }

    /// Java: MetadataTest.testMetadataMerge, MetadataSnapshotTest.testMergeWithThatPreExistingPartitionIsRetainedPostMerge
    /// Java: MetadataSnapshotTest.testTopicNamesCacheBuiltFromTopicIds, MetadataSnapshotTest.testEmptyTopicNamesCacheBuiltFromTopicIds
    #[test]
    fn an_answer_about_some_topics_keeps_the_others() {
        let now = Instant::now();
        let mut t = tracker();
        assert_eq!(t.picture().topic_name(id(1)), None);
        let unauthorized = |name| failed(name, ResponseError::TopicAuthorizationFailed);
        let first = vec![
            topic("old", id(1), vec![part(0, 0, 100)]),
            topic("keep", id(2), vec![part(0, 0, 100), part(1, 0, 100)]),
            unauthorized("oldBad"),
            unauthorized("keepBad"),
        ];
        update(&mut t, answer(2, first), true, now);
        // Time passes, and nobody uses the old ones.
        let now = now + 60_000 * MS;
        t.touch("keepBad", now);
        t.touch("other", now);
        let mut second = answer(
            3,
            vec![
                topic("keep", id(2), vec![part(0, 0, 200)]),
                topic("new", id(3), vec![part(0, 0, 200)]),
            ],
        );
        second.cluster_id = Some(text("new"));
        update(&mut t, second, true, now);
        let m = t.picture();
        let names: Vec<&str> = m.topics.keys().map(|t| &**t).collect();
        assert_eq!(names, ["keep", "keepBad", "new"]);
        assert_eq!(m.cluster_id.as_deref(), Some("new"));
        assert_eq!(m.brokers.len(), 3);
        assert_eq!(m.topics["keep"].partitions.len(), 1);
        for (n, name) in [(1, None), (2, Some("keep")), (3, Some("new"))] {
            assert_eq!(m.topic_name(id(n)).map(|t| &**t), name);
            assert_eq!(name.and_then(|t| m.topic_id(t)), name.map(|_| id(n)));
        }
    }

    /// Java: MetadataTest.testMetadataMergeOnIdDowngrade
    #[test]
    fn a_topic_can_lose_its_id() {
        let now = Instant::now();
        let mut t = tracker();
        let resp = |n, e| {
            let a = topic("a", id(n), vec![part(0, 0, e)]);
            answer(2, vec![a, topic("b", id(2), vec![part(0, 0, e)])])
        };
        update(&mut t, resp(1, 100), true, now);
        assert_eq!(t.picture().topic_id("a"), Some(id(1)));
        update(&mut t, resp(0, 200), true, now);
        assert_eq!(t.picture().topic_id("a"), None);
        assert_eq!(t.picture().topic_name(id(1)), None);
        assert_eq!(t.picture().topic_id("b"), Some(id(2)));
        assert_eq!(t.picture().topics["a"].partitions.len(), 1);
    }

    /// Java: MetadataSnapshotTest.testLeaderEpochFor
    #[test]
    fn partitions_know_their_epoch() {
        let now = Instant::now();
        let mut t = tracker();
        let all = vec![part(1, 0, -1), part(0, 0, 10), part(7, 0, 3)];
        update(&mut t, answer(1, vec![topic("t", id(1), all)]), false, now);
        let epoch = |p| t.picture().partition("t", p).map(|p| p.epoch);
        assert_eq!(epoch(0), Some(Some(10)));
        assert_eq!(epoch(1), Some(None));
        // Not all have to be there.
        assert_eq!(epoch(7), Some(Some(3)));
        for p in [-1, 2, 8, i32::MAX] {
            assert_eq!(epoch(p), None);
        }
        assert!(t.picture().partition("missing", 0).is_none());
    }

    /// Java: MetadataTest.testTopicMetadataOnUpdatePartitionLeadership
    /// Java: ConsumerMetadataTest.testValidPartitionLeadershipUpdate
    #[test]
    fn leaders_can_come_with_other_answers() {
        let now = Instant::now();
        let mut t = tracker();
        let parts = vec![part(0, 1, 1), part(1, 1, 1)];
        update(
            &mut t,
            answer(3, vec![topic("t", id(1), parts)]),
            false,
            now,
        );
        let nodes = [
            Node::new(4, "new", 1, None),
            Node::new(1, "moved", 9091, None),
        ];
        let leader = |t: &Tracker, p| t.leader("t", p).unwrap();
        // Broker 2 is known from before.
        let changed = t.update_leaders(&[("t", 1, 2, 3)], &nodes[..1]);
        assert_eq!(changed, [("t".into(), 1)]);
        assert_eq!((leader(&t, 0).id, leader(&t, 1).id), (1, 2));
        assert_eq!(t.picture().topic_id("t"), Some(id(1)));
        for wrong in [
            ("t", 1, 0, 3),
            ("t", 1, 0, 2),
            ("t", 1, -1, 9),
            ("t", 1, 0, -1),
            ("t", 1, 9, 9),
            ("t", 5, 0, 9),
            ("u", 0, 0, 9),
        ] {
            assert_eq!(t.update_leaders(&[wrong], &[]), [], "{wrong:?}");
        }
        assert_eq!(
            t.update_leaders(&[("t", 0, 4, 2), ("t", 1, 1, 4)], &nodes)
                .len(),
            2
        );
        assert_eq!(leader(&t, 0).address(), "new:1");
        assert_eq!(leader(&t, 1).address(), "moved:9091");
        // It counts for later answers as well.
        update(
            &mut t,
            answer(3, vec![topic("t", id(1), vec![part(0, 0, 1)])]),
            false,
            now,
        );
        assert_eq!(epoch(&t, "t"), Some(2));
    }

    #[test]
    fn the_broker_may_only_create_topics_that_want_it() {
        let now = Instant::now();
        let mut t = tracker();
        let missing = |name| failed(name, ResponseError::UnknownTopicOrPartition);
        update(&mut t, answer(1, vec![]), false, now);
        t.ask_for(["looked-at"], now);
        t.follow(&BTreeSet::from(["produced".into()]), true, now);
        let ask = t.next_ask(now);
        assert!(!ask.create);
        assert_eq!(ask.topics.as_ref().unwrap().len(), 2);
        let resp = answer(1, vec![missing("looked-at"), missing("produced")]);
        t.answered(&ask, &resp, NEW, now, 0.5);
        // The other one comes in a request of its own.
        t.full.1 = t.full.0;
        let ask = t.next_ask(now);
        assert!(ask.create && ask.partial);
        assert_eq!(ask.topics, Some(vec!["produced".into()]));
        let resp = answer(1, vec![topic("produced", id(1), vec![part(0, 0, 0)])]);
        t.answered(&ask, &resp, NEW, now, 0.5);
        assert!(!t.needs_update());
        // If all of them want it, one request is enough.
        t.follow(&BTreeSet::from(["also".into()]), true, now);
        assert!(t.next_ask(now).create);
    }

    #[test]
    fn wrong_leaders_are_asked_for_again() {
        let now = Instant::now();
        let mut t = tracker();
        update(
            &mut t,
            answer(2, vec![topic("t", id(1), vec![part(0, 0, 1)])]),
            false,
            now,
        );
        t.is_wrong("t");
        assert!(t.is_stale("t") && t.needs_update());
        // This one was on its way before we knew.
        let old = Ask {
            number: t.number() - 1,
            partial: false,
            topics: None,
            create: false,
        };
        let resp = answer(2, vec![topic("t", id(1), vec![part(0, 0, 1)])]);
        t.answered(&old, &resp, NEW, now, 0.5);
        assert!(t.is_stale("t") && t.needs_update());
        let ask = t.next_ask(now);
        t.answered(&ask, &resp, NEW, now, 0.5);
        assert!(!t.is_stale("t") && !t.needs_update());
    }
}
