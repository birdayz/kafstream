//! The task of a producer: sends what the [`Sender`] says, and tells it what happens.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::Ordering::{Relaxed, Release};
use std::time::Duration;

use futures::FutureExt;
use futures::future::{BoxFuture, OptionFuture};
use futures::stream::{FuturesUnordered, StreamExt};
use kafka_protocol::messages::add_partitions_to_txn_request::AddPartitionsToTxnTopic;
use kafka_protocol::messages::txn_offset_commit_request::{
    TxnOffsetCommitRequestPartition, TxnOffsetCommitRequestTopic,
};
use kafka_protocol::messages::{
    AddOffsetsToTxnRequest, AddPartitionsToTxnRequest, EndTxnRequest, GroupId,
    InitProducerIdRequest, ProduceRequest, ProducerId, TransactionalId, TxnOffsetCommitRequest,
};
use kafka_protocol::protocol::{Message as _, Request as _};
use parking_lot::Mutex;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::Instant;

use super::outcome::{Outcome, Promise};
use super::queues::{NOBODY, Queues, Topic};
use super::sender::{Produce, Reply, Sender};
use super::transactions::{Answer, Identity, Offsets, Request, TopicPartition};
use super::{GroupMetadata, later};
use crate::client::{
    Client, Coordinator, Follow, Interest, Lane, ProducerLane, To, str_bytes, topic_name,
};
use crate::conn::Conn;
use crate::metadata::{Metadata, Node};
use crate::{Error, Result};

/// What the application wants, and where the result goes.
pub(super) enum Command {
    Initialize(oneshot::Sender<Result<Promise>>),
    Begin(oneshot::Sender<Result<()>>),
    SendOffsets(
        u64,
        Offsets,
        GroupMetadata,
        oneshot::Sender<Result<Promise>>,
    ),
    Commit(oneshot::Sender<Result<Promise>>),
    Abort(oneshot::Sender<Result<Promise>>),
    /// Everything that is not written yet.
    Incomplete(oneshot::Sender<Vec<Arc<Outcome>>>),
    /// A record was not added.
    Refused(Error),
    Close {
        by_force: bool,
    },
}

/// Topics that the producer has used not too long ago. The client keeps their metadata up to date.
pub(super) struct Following {
    follow: Follow,
    used: BTreeMap<Arc<str>, Instant>,
}

/// The time of the last use does not have to be exact.
const USED: Duration = Duration::from_secs(1);

impl Following {
    pub fn new(client: &Client) -> Mutex<Self> {
        Mutex::new(Following {
            follow: client.follow(Interest::default()),
            used: BTreeMap::new(),
        })
    }

    pub fn using(&mut self, topic: &Arc<str>, now: Instant) {
        if let Some(used) = self.used.get_mut(topic) {
            *used = now;
            return;
        }
        self.used.insert(topic.clone(), now);
        self.show();
    }

    /// Register all offset topics before publishing the new interest once.
    pub fn using_offsets(&mut self, topics: &BTreeSet<&Arc<str>>, now: Instant) {
        let before = self.used.len();
        for &topic in topics {
            self.used.insert(topic.clone(), now);
        }
        if self.used.len() != before {
            self.show();
        }
    }

    /// Forgets those that nobody has used for so long (`metadata.max.idle.ms`).
    fn expire(&mut self, queues: &Queues, max_idle: Duration, now: Instant) {
        let before = self.used.len();
        self.used.retain(|name, used| {
            let keep = now - *used < max_idle;
            if !keep && let Some(topic) = queues.topic(name) {
                topic.metadata_known.store(false, Release);
            }
            keep
        });
        if self.used.len() < before {
            self.show();
        }
    }

    fn show(&mut self) {
        // Like in Java, a broker may create the topic if it is configured to do that.
        let interest = Interest::topics(self.used.keys()).auto_create(true);
        self.follow.set(interest);
    }
}

/// Takes over partitions and leaders from the metadata.
pub(super) fn update_topic(queues: &Queues, topic: &Topic, metadata: &Metadata) {
    let Some(known) = metadata.topics.get(&topic.name) else {
        return;
    };
    if known.partitions.is_empty() {
        return;
    }
    let old = topic.partitions.len();
    for gone in known.partitions.len() as u32..old {
        if let Some(partition) = topic.partitions.get(gone) {
            partition.leader.store(NOBODY, Relaxed);
        }
    }
    queues.set_partitions(topic, known.partitions.len() as u32);
    for (new, partition) in known.partitions.iter().zip(topic.partitions.iter()) {
        // The epoch first: a new leader with an old epoch would look as if nothing had changed.
        let epoch = new.epoch.unwrap_or(NOBODY);
        partition.leader_epoch.store(epoch, Relaxed);
        partition
            .leader
            .store(new.leader.unwrap_or(NOBODY), Relaxed);
    }
    topic.metadata_known.store(true, Release);
}

pub(super) struct Task {
    client: Client,
    queues: Arc<Queues>,
    sender: Sender,
    commands: mpsc::UnboundedReceiver<Command>,
    following: Arc<Mutex<Following>>,
    /// Used topics, so that not every batch needs the lock.
    used: BTreeMap<Arc<str>, Instant>,
    metadata: watch::Receiver<Arc<Metadata>>,
    conns: BTreeMap<i32, Arc<Conn>>,
    opening: FuturesUnordered<BoxFuture<'static, (i32, Result<Arc<Conn>>)>>,
    /// Brokers that we connect to right now, and those that we cannot connect to before some time.
    busy: BTreeSet<i32>,
    away: BTreeMap<i32, Instant>,
    replies: FuturesUnordered<BoxFuture<'static, (u64, Reply)>>,
    /// The request to a coordinator. There is only one at a time.
    call: OptionFuture<BoxFuture<'static, Asked>>,
    lane: ProducerLane,
    /// Notify the caller after the lane and connections are released.
    _finished: Finished,
}

struct Finished(Promise);

impl Drop for Finished {
    fn drop(&mut self) {
        self.0.done();
    }
}

/// The answer, and whether the broker can give out new epochs, if we have talked to a coordinator.
type Asked = (Answer, Option<bool>);

enum Event {
    Reply((u64, Reply)),
    Answer(Asked),
    Connected(i32, Result<Arc<Conn>>),
    Command(Option<Command>),
    Metadata,
    /// Something to send, or the time is over.
    Look,
}

impl Task {
    pub fn new(
        client: Client,
        queues: Arc<Queues>,
        commands: mpsc::UnboundedReceiver<Command>,
        following: Arc<Mutex<Following>>,
        finished: Promise,
    ) -> Result<Self> {
        Ok(Task {
            lane: client.producer_lane(),
            sender: Sender::new(queues.clone())?,
            metadata: client.watch_metadata(),
            client,
            queues,
            commands,
            following,
            used: BTreeMap::new(),
            conns: BTreeMap::new(),
            opening: FuturesUnordered::new(),
            busy: BTreeSet::new(),
            away: BTreeMap::new(),
            replies: FuturesUnordered::new(),
            call: None.into(),
            _finished: Finished(finished),
        })
    }

    pub async fn run(mut self) {
        let mut drop_deadline = None;
        let expire = self.client.config().metadata_max_idle / 2;
        let mut next_expire = Instant::now() + expire;
        let sleep = tokio::time::sleep_until(next_expire);
        tokio::pin!(sleep);
        while drop_deadline.is_none_or(|at| Instant::now() < at) && !self.sender.is_finished() {
            let next = self.look();
            // An empty transaction can finish locally without another event.
            if self.sender.is_finished() {
                break;
            }
            let next = next.map_or(next_expire, |at| at.min(next_expire));
            let next = drop_deadline.map_or(next, |at| at.min(next));
            sleep.as_mut().reset(next);
            let mut event = tokio::select! {
                biased;
                Some(reply) = self.replies.next() => Event::Reply(reply),
                Some(asked) = &mut self.call => {
                    self.call = None.into();
                    Event::Answer(asked)
                }
                Some((broker, conn)) = self.opening.next() => Event::Connected(broker, conn),
                command = self.commands.recv(), if drop_deadline.is_none() => Event::Command(command),
                Ok(()) = self.metadata.changed() => Event::Metadata,
                () = self.queues.wake.notified() => Event::Look,
                () = &mut sleep => Event::Look,
            };
            // Everything that has happened already, before the next look.
            loop {
                if matches!(event, Event::Command(None)) {
                    let config = &self.queues.config;
                    let transaction = if config.transactional_id.is_some() {
                        config.transaction_timeout
                    } else {
                        Duration::ZERO
                    };
                    let budget = self.queues.delivery_timeout.saturating_add(transaction);
                    drop_deadline = Some(later(Instant::now(), budget));
                }
                self.handle(event);
                event = if let Some(Some(reply)) = self.replies.next().now_or_never() {
                    Event::Reply(reply)
                } else if let Ok(command) = self.commands.try_recv() {
                    Event::Command(Some(command))
                } else {
                    break;
                };
            }
            let now = Instant::now();
            if next_expire <= now {
                next_expire = now + expire;
                let max_idle = self.client.config().metadata_max_idle;
                self.following.lock().expire(&self.queues, max_idle, now);
            }
        }
    }

    fn handle(&mut self, event: Event) {
        match event {
            Event::Look => {}
            Event::Reply((id, reply)) => {
                let nodes = match &reply {
                    Reply::Answer(r) if !r.node_endpoints.is_empty() => {
                        let nodes = r.node_endpoints.iter().map(|n| {
                            let rack = n.rack.as_deref();
                            Node::new(n.node_id.0, &n.host, n.port as u16, rack)
                        });
                        nodes.collect()
                    }
                    _ => Vec::new(),
                };
                self.sender.reply(id, reply, Instant::now());
                let new = std::mem::take(&mut self.sender.new_leaders);
                if !new.is_empty() {
                    let new: Vec<_> = new
                        .iter()
                        .map(|l| (&*l.topic, l.partition, l.leader, l.epoch))
                        .collect();
                    self.client.update_leaders(&new, &nodes);
                }
            }
            Event::Answer((answer, can_bump)) => {
                if let (Some(txn), Some(can_bump)) = (&mut self.sender.txn, can_bump) {
                    txn.coordinator_is_ready(can_bump);
                }
                self.sender.answer(answer, Instant::now());
            }
            Event::Connected(broker, conn) => {
                self.busy.remove(&broker);
                match conn {
                    Ok(conn) => drop(self.conns.insert(broker, conn)),
                    Err(e) => {
                        tracing::debug!("no connection to broker {broker}: {e}");
                        let pause = self.client.retry_backoff(0);
                        self.away.insert(broker, Instant::now() + pause);
                        self.client.failed(To::Broker(broker), &e);
                    }
                }
            }
            Event::Metadata => {
                let metadata = self.metadata.borrow_and_update().clone();
                for name in self.following.lock().used.keys() {
                    if let Some(topic) = self.queues.topic(name) {
                        update_topic(&self.queues, topic, &metadata);
                    }
                }
            }
            Event::Command(command) => self.command(command),
        }
    }

    fn command(&mut self, command: Option<Command>) {
        let s = &mut self.sender;
        // If the caller does not wait any more, that changes nothing.
        match command {
            Some(Command::Initialize(to)) => drop(to.send(s.initialize())),
            Some(Command::Begin(to)) => drop(to.send(s.begin())),
            Some(Command::SendOffsets(transaction, offsets, group, to)) => {
                drop(to.send(s.send_offsets(transaction, offsets, group, &self.client.metadata())))
            }
            Some(Command::Commit(to)) => drop(to.send(s.commit())),
            Some(Command::Abort(to)) => drop(to.send(s.abort())),
            Some(Command::Incomplete(to)) => drop(to.send(s.incomplete())),
            Some(Command::Refused(e)) => s.refused(e),
            Some(Command::Close { by_force: true }) => s.close_by_force(),
            // Nobody has the producer any more, but somebody may still wait for a record.
            Some(Command::Close { by_force: false }) | None => s.close(),
        }
    }

    /// Sends what can be sent now. Returns when to look again.
    fn look(&mut self) -> Option<Instant> {
        let now = Instant::now();
        if let Some(txn) = &mut self.sender.txn {
            txn.set_v2(self.client.feature("transaction.version") >= Some(2));
        }
        let mut wanted = Vec::new();
        let (conns, away) = (&mut self.conns, &self.away);
        let mut is_usable = |broker: i32| {
            if let Some(conn) = conns.get(&broker) {
                if conn.is_usable() {
                    return conn.throttled_until().map_or(Ok(()), |at| Err(Some(at)));
                }
                conns.remove(&broker);
            }
            match away.get(&broker) {
                Some(at) if *at > now => return Err(Some(*at)),
                _ => wanted.push(broker),
            }
            Err(None)
        };
        let step = self.sender.poll(now, &mut is_usable);
        for request in step.produce {
            self.send(request, now);
        }
        for broker in wanted {
            if self.busy.insert(broker) {
                self.away.remove(&broker);
                let (client, lane) = (self.client.clone(), self.lane.lane());
                let open = async move { (broker, client.conn(broker, lane).await) };
                self.opening.push(open.boxed());
            }
        }
        if !step.stale.is_empty() {
            let topics: Vec<_> = step.stale.iter().map(|t| &**t).collect();
            step.stale.iter().for_each(|t| self.using(t, now));
            self.client.request_metadata(&topics);
        }
        if let Some(call) = self.sender.next_call() {
            let pause = if call.is_retry {
                call.backoff
            } else {
                Duration::ZERO
            };
            let asking = Asking {
                client: self.client.clone(),
                lane: self.lane.lane(),
                id: self.queues.config.transactional_id.clone(),
                transaction_timeout: self.queues.config.transaction_timeout,
                timeout: self.queues.request_timeout,
            };
            let request = call.request.clone();
            let ask = async move {
                tokio::time::sleep(pause).await;
                asking.ask(request).await
            };
            self.call = Some(ask.boxed()).into();
        }
        step.next
    }

    fn using(&mut self, topic: &Arc<str>, now: Instant) {
        let used = self.used.get(topic);
        if used.is_none_or(|used| now - *used > USED) {
            self.used.insert(topic.clone(), now);
            self.following.lock().using(topic, now);
        }
    }

    fn send(&mut self, request: Produce, now: Instant) {
        let id = request.id;
        let topics = self.sender.topics(request);
        for topic in &topics {
            self.using(topic, now);
        }
        let config = &self.queues.config;
        let conn = &self.conns[&request.broker];
        let metadata = self.metadata.borrow().clone();
        let has_ids = || {
            if let [topic] = topics.as_slice() {
                return metadata.topic_id(topic).is_some();
            }
            let mut names = BTreeMap::new();
            topics.iter().all(|topic| {
                metadata
                    .topic_id(topic)
                    .is_some_and(|id| names.insert(id, topic).is_none_or(|old| old == topic))
            })
        };
        let txn = self.sender.txn.as_ref().filter(|t| t.is_transactional());
        let oldest = if txn.is_some_and(|t| t.v2) {
            // V2 relies on Produce to add the partition, including on retries.
            12
        } else {
            config.compression.oldest_produce()
        };
        let newest = match () {
            // From the next one on, a batch adds its partition to the transaction.
            () if txn.is_some_and(|t| !t.v2) => 11,
            () if has_ids() => ProduceRequest::VERSIONS.max,
            () => ProduceRequest::VERSIONS.max.min(12),
        };
        let version = match conn.version_in::<ProduceRequest>(oldest..=newest) {
            Ok(version) => version,
            Err(e) => {
                self.replies
                    .push(async move { (id, Reply::Unsupported(e)) }.boxed());
                return;
            }
        };
        let topic_id = |t: &str| metadata.topic_id(t).unwrap_or_default();
        let body = self.sender.body(request, version, topic_id);
        let timeout = self.queues.request_timeout;
        // Queued here and not in the future, so that everything stays in its order.
        let reply = if config.acks.code() == 0 {
            let written = conn.start_unanswered::<ProduceRequest>(version, body, timeout);
            async move {
                match async { written?.done().await }.await {
                    Ok(()) => Reply::Written,
                    Err(e) => Reply::Lost(e),
                }
            }
            .boxed()
        } else {
            let reply = conn.start_parts::<ProduceRequest>(version, body, timeout);
            async move {
                let reply = match reply {
                    Ok(reply) => reply,
                    Err(e) => return Reply::NotSent(e),
                };
                match reply.recv().await {
                    Ok(answer) => Reply::Answer(answer),
                    Err(e @ Error::UnsupportedVersion(_)) => Reply::Unsupported(e),
                    Err(e) => Reply::Lost(e),
                }
            }
            .boxed()
        };
        self.replies.push(async move { (id, reply.await) }.boxed());
    }
}

impl Drop for Task {
    /// Also if the runtime ends, or something panics: nobody has to wait forever.
    fn drop(&mut self) {
        self.sender.close_by_force();
    }
}

/// Sends requests to coordinators.
struct Asking {
    client: Client,
    lane: Lane,
    id: Option<String>,
    transaction_timeout: Duration,
    timeout: Duration,
}

impl Asking {
    /// One attempt.
    async fn ask(self, request: Request) -> Asked {
        let to = match &request {
            Request::FindCoordinator(kind, key) => {
                let to = To::Coordinator(*kind, key);
                self.client.forget_coordinator(*kind, key);
                let found = self.client.conn_to(to, self.lane).await;
                return match found {
                    Ok(conn) => (
                        Answer::Coordinator { code: 0, broker: 0 },
                        can_bump(*kind, &conn),
                    ),
                    Err(e) => match e.code() {
                        Some(e) => {
                            let code = e.code();
                            (Answer::Coordinator { code, broker: -1 }, None)
                        }
                        None => (no_answer(e), None),
                    },
                };
            }
            Request::CommitOffsets { group, .. } => {
                To::Coordinator(Coordinator::Group, &group.group_id)
            }
            _ => match &self.id {
                Some(id) => To::Coordinator(Coordinator::Transaction, id),
                None => To::Any,
            },
        };
        let conn = match self.client.conn_to(to, self.lane).await {
            Ok(conn) => conn,
            Err(e) => {
                self.client.failed(to, &e);
                return match e.is_retriable() {
                    true => (Answer::NotSent, None),
                    false => (Answer::Unsupported(e), None),
                };
            }
        };
        let can_bump = match to {
            To::Coordinator(kind, _) => can_bump(kind, &conn),
            _ => None,
        };
        let answer = self.ask_on(&conn, &request).await;
        (answer.unwrap_or_else(no_answer), can_bump)
    }

    async fn ask_on(&self, conn: &Conn, request: &Request) -> Result<Answer> {
        let id = TransactionalId(str_bytes(self.id.as_deref().unwrap_or_default()));
        let timeout = self.timeout;
        Ok(match request {
            Request::FindCoordinator(..) => return Err(Error::protocol("already answered")),
            Request::InitProducerId { current } => {
                let request = InitProducerIdRequest::default()
                    .with_transactional_id(self.id.is_some().then_some(id))
                    .with_transaction_timeout_ms(match self.id {
                        Some(_) => self.transaction_timeout.as_millis() as i32,
                        None => i32::MAX,
                    })
                    .with_producer_id(ProducerId(current.id))
                    .with_producer_epoch(current.epoch);
                let version = conn.version::<InitProducerIdRequest>()?;
                let r = conn.start(&request, version, timeout)?.recv().await?;
                Answer::ProducerId {
                    code: r.error_code,
                    new: Identity {
                        id: r.producer_id.0,
                        epoch: r.producer_epoch,
                    },
                }
            }
            Request::AddPartitions { by, partitions } => {
                let topics = by_topic(partitions.iter().map(|p| (p, p.1)));
                let topics = topics.into_iter().map(|(topic, partitions)| {
                    AddPartitionsToTxnTopic::default()
                        .with_name(topic_name(topic))
                        .with_partitions(partitions)
                });
                let request = AddPartitionsToTxnRequest::default()
                    .with_v3_and_below_transactional_id(id)
                    .with_v3_and_below_producer_id(ProducerId(by.id))
                    .with_v3_and_below_producer_epoch(by.epoch)
                    .with_v3_and_below_topics(topics.collect());
                // The later ones are for brokers.
                let version = conn.version_in::<AddPartitionsToTxnRequest>(0..=3)?;
                let r = conn.start(&request, version, timeout)?.recv().await?;
                let codes = r.results_by_topic_v3_and_below.iter().flat_map(|t| {
                    let topic: Arc<str> = t.name.as_str().into();
                    let all = t.results_by_partition.iter();
                    all.map(move |p| ((topic.clone(), p.partition_index), p.partition_error_code))
                });
                Answer::Partitions(codes.collect())
            }
            Request::AddOffsets { by, group, .. } => {
                let request = AddOffsetsToTxnRequest::default()
                    .with_transactional_id(id)
                    .with_producer_id(ProducerId(by.id))
                    .with_producer_epoch(by.epoch)
                    .with_group_id(GroupId(str_bytes(&group.group_id)));
                let version = conn.version::<AddOffsetsToTxnRequest>()?;
                let r = conn.start(&request, version, timeout)?.recv().await?;
                Answer::Code(r.error_code)
            }
            Request::CommitOffsets {
                by,
                group,
                offsets,
                ids,
                v2,
            } => {
                let names: BTreeMap<_, _> =
                    ids.iter().map(|(name, id)| (*id, name.clone())).collect();
                let versions = if !v2 {
                    0..=4
                } else if names.len() == ids.len()
                    && offsets.keys().all(|(name, _)| ids.contains_key(name))
                {
                    5..=6
                } else {
                    5..=5
                };
                let version = conn.version_in::<TxnOffsetCommitRequest>(versions)?;
                let has_member = !group.member_id.is_empty()
                    || group.generation_id != -1
                    || group.group_instance_id.is_some();
                if version < 3 && has_member {
                    let e = "the broker does not know members of groups in transactions";
                    return Err(Error::UnsupportedVersion(e.into()));
                }
                let topics = by_topic(offsets.iter().map(|(p, o)| {
                    let partition = TxnOffsetCommitRequestPartition::default()
                        .with_partition_index(p.1)
                        .with_committed_offset(o.offset)
                        .with_committed_leader_epoch(o.leader_epoch.unwrap_or(-1))
                        .with_committed_metadata(Some(str_bytes(&o.metadata)));
                    (p, partition)
                }));
                let topics = topics.into_iter().map(|(topic, partitions)| {
                    let t = TxnOffsetCommitRequestTopic::default().with_partitions(partitions);
                    if version >= 6 {
                        t.with_topic_id(ids[topic])
                    } else {
                        t.with_name(topic_name(topic))
                    }
                });
                let mut request = TxnOffsetCommitRequest::default()
                    .with_transactional_id(id)
                    .with_group_id(GroupId(str_bytes(&group.group_id)))
                    .with_producer_id(ProducerId(by.id))
                    .with_producer_epoch(by.epoch)
                    .with_topics(topics.collect());
                if version >= 3 {
                    let instance = group.group_instance_id.as_deref().map(str_bytes);
                    request.generation_id_or_member_epoch = group.generation_id;
                    request.member_id = str_bytes(&group.member_id);
                    request.group_instance_id = instance;
                }
                let r = conn.start(&request, version, timeout)?.recv().await?;
                let codes = r
                    .topics
                    .iter()
                    .filter_map(|t| {
                        let name: Arc<str> = if version >= 6 {
                            names.get(&t.topic_id)?.clone()
                        } else {
                            t.name.as_str().into()
                        };
                        Some((name, t))
                    })
                    .flat_map(|(topic, t)| {
                        let all = t.partitions.iter();
                        all.map(move |p| ((topic.clone(), p.partition_index), p.error_code))
                    });
                Answer::Partitions(codes.collect())
            }
            Request::End { by, commit, v2 } => {
                let request = EndTxnRequest::default()
                    .with_transactional_id(id)
                    .with_producer_id(ProducerId(by.id))
                    .with_producer_epoch(by.epoch)
                    .with_committed(*commit);
                let versions = if *v2 { 5..=5 } else { 0..=4 };
                let version = conn.version_in::<EndTxnRequest>(versions)?;
                let r = conn.start(&request, version, timeout)?.recv().await?;
                let next = Identity {
                    id: r.producer_id.0,
                    epoch: r.producer_epoch,
                };
                Answer::Ended {
                    code: r.error_code,
                    next: (version >= 5).then_some(next),
                }
            }
        })
    }
}

fn can_bump(kind: Coordinator, conn: &Conn) -> Option<bool> {
    let versions = conn.broker_versions(InitProducerIdRequest::KEY);
    (kind == Coordinator::Transaction).then(|| versions.is_some_and(|(_, newest)| newest >= 3))
}

/// Everything that can be cured by another attempt counts as lost.
fn no_answer(e: Error) -> Answer {
    match e.is_retriable() {
        true => Answer::Lost,
        false => Answer::Unsupported(e),
    }
}

fn by_topic<'a, T>(
    all: impl Iterator<Item = (&'a TopicPartition, T)>,
) -> BTreeMap<&'a Arc<str>, Vec<T>> {
    let mut topics: BTreeMap<_, Vec<T>> = BTreeMap::new();
    for ((topic, _), v) in all {
        topics.entry(topic).or_default().push(v);
    }
    topics
}
