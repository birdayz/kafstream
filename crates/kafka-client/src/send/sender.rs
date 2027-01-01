//! Decides what is sent when, and what an answer means, as a state machine (K-21).
//!
//! It knows neither the network nor a clock, and behaves like `Sender` and `RecordAccumulator` of the Java client.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::Ordering::{Relaxed, Release};
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use kafka_protocol::error::ResponseError as E;
use kafka_protocol::messages::ProduceResponse;
use kafka_protocol::messages::produce_response::PartitionProduceResponse;
use tokio::time::Instant;
use uuid::Uuid;

use super::GroupMetadata;
use super::batch::Batch;
use super::compress::Compress;
use super::config::{MAX_UNANSWERED, ProducerConfig};
use super::outcome::{Done, Outcome, Promise};
use super::queues::{NOBODY, Queues, closed};
use super::sequences::{Part, Parts};
use super::transactions::{Answer, Call, Offsets, State, Transactions};
use crate::error::check;
use crate::pace::Pace;
use crate::{Error, Result};

/// What has become of a request with batches.
pub(super) enum Reply {
    /// With `acks=0`: it is on its way, and nobody will say more.
    Written,
    Answer(ProduceResponse),
    /// No answer, so nobody knows whether the broker has the batches.
    Lost(Error),
    /// The connection refused the request before it was queued.
    NotSent(Error),
    /// The broker does not know the request.
    Unsupported(Error),
}

/// A request with batches. [`Sender::body`] has its bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Produce {
    pub id: u64,
    pub broker: i32,
}

#[derive(Default)]
pub(super) struct Step {
    pub produce: Vec<Produce>,
    /// Nobody knows the leader of a partition of these topics, or it is another one now.
    pub stale: BTreeSet<Arc<str>>,
    /// When to look again, if nothing happens before.
    pub next: Option<Instant>,
}

impl Step {
    fn wait_until(&mut self, at: Instant) {
        self.next = Some(self.next.map_or(at, |n| n.min(at)));
    }
}

/// Says whether a broker can take a request now. If not, when to ask again, or `None` if there will be an event.
pub(super) type IsUsable<'a> = &'a mut dyn FnMut(i32) -> Result<(), Option<Instant>>;

/// A leader that a broker has told us in an answer (KIP-951).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct NewLeader {
    pub topic: Arc<str>,
    pub partition: i32,
    pub leader: i32,
    pub epoch: i32,
}

struct OnItsWay {
    broker: i32,
    /// Partition and batch.
    batches: Vec<(u32, u64)>,
    /// The IDs of the topics, if the request had these instead of names.
    topics: BTreeMap<Uuid, Arc<str>>,
}

#[derive(Default)]
struct Broker {
    in_flight: usize,
    /// The next request begins with the partition after this one, so that all get their turn.
    last: Option<u32>,
    /// When there was something to send for the last time, and when it could be sent.
    pub ready: Option<Instant>,
    pub drained: Option<Instant>,
    slow: bool,
}

pub(super) struct Sender {
    pub queues: Arc<Queues>,
    /// Only for an idempotent producer.
    pub txn: Option<Transactions>,
    pub parts: Parts,
    /// Those with batches, or with something else that is to be done.
    active: BTreeSet<u32>,
    brokers: BTreeMap<i32, Broker>,
    on_its_way: BTreeMap<u64, OnItsWay>,
    ids: u64,
    /// The number of the current transaction.
    transaction: u64,
    pub compress: Compress,
    /// Topics whose metadata is outdated, and leaders that we have heard of.
    stale: BTreeSet<Arc<str>>,
    pub new_leaders: Vec<NewLeader>,
    closing: bool,
    pace: Pace,
}

/// What to do with a partition.
enum Turn {
    Nothing,
    /// It waits for more records, but goes along if there is a request to its leader anyway.
    Later,
    Send,
    /// The leader is not known.
    Lost,
}

impl Sender {
    pub fn new(queues: Arc<Queues>) -> Result<Self> {
        let config = &queues.config;
        let txn = config.is_idempotent().then(|| {
            Transactions::new(
                config.transactional_id.clone(),
                queues.retry_backoff.min(queues.retry_backoff_max),
            )
        });
        let sender = Sender {
            compress: Compress::new(config)?,
            txn,
            queues,
            parts: Parts::new(),
            active: BTreeSet::new(),
            brokers: BTreeMap::new(),
            on_its_way: BTreeMap::new(),
            ids: 0,
            transaction: 1,
            stale: BTreeSet::new(),
            new_leaders: Vec::new(),
            closing: false,
            pace: Pace::default(),
        };
        sender.update_gate();
        Ok(sender)
    }

    fn config(&self) -> &ProducerConfig {
        &self.queues.config
    }

    // Calls of the application.

    fn transactions(&mut self) -> Result<&mut Transactions> {
        let none = || Error::State("this producer has no transactional.id".into());
        self.txn.as_mut().ok_or_else(none)
    }

    fn call<T>(&mut self, f: impl FnOnce(&mut Transactions) -> Result<T>) -> Result<T> {
        if self.closing {
            return Err(closed());
        }
        let txn = self.transactions()?;
        txn.in_background = false;
        let result = f(txn);
        self.update_gate();
        result
    }

    pub fn initialize(&mut self) -> Result<Promise> {
        self.call(Transactions::initialize)
    }

    pub fn begin(&mut self) -> Result<()> {
        if self.closing {
            return Err(closed());
        }
        let txn = self.transactions()?;
        txn.in_background = false;
        let result = txn.begin();
        if result.is_ok() {
            // Publish the new transaction number, never the number of the one that ended.
            self.transaction += 1;
        }
        self.update_gate();
        result
    }

    pub fn commit(&mut self) -> Result<Promise> {
        // After this, no record gets into the transaction any more, and we know all of its partitions.
        let ending = Error::State("the transaction is about to end".into());
        self.queues.gate.close(ending);
        self.look_at_queues();
        self.call(Transactions::commit)
    }

    pub fn abort(&mut self) -> Result<Promise> {
        self.call(Transactions::abort)
    }

    pub fn send_offsets(
        &mut self,
        transaction: u64,
        offsets: Offsets,
        group: GroupMetadata,
        metadata: &crate::metadata::Metadata,
    ) -> Result<Promise> {
        if transaction != self.transaction {
            return Err(super::transaction_ended());
        }
        self.call(|txn| txn.send_offsets(offsets, group, metadata))
    }

    /// A record was not even added, because of this error.
    pub fn refused(&mut self, e: Error) {
        if let Some(txn) = &mut self.txn {
            txn.in_background = false;
            txn.failed(e);
            self.update_gate();
        }
    }

    /// Everything that is not written yet.
    pub fn incomplete(&mut self) -> Vec<Arc<Outcome>> {
        self.look_at_queues();
        let parts = self.active.iter().filter_map(|id| self.parts.get(id));
        let all = parts.flat_map(|part| {
            let queue = part.partition.queue();
            let all = part.sent.iter().chain(queue.iter());
            all.map(|b| b.outcome.clone()).collect::<Vec<_>>()
        });
        all.collect()
    }

    pub fn has_incomplete(&self) -> bool {
        self.active.iter().any(|id| {
            let part = &self.parts[id];
            !part.sent.is_empty() || !part.partition.queue().is_empty()
        })
    }

    fn has_unsent(&self) -> bool {
        self.active.iter().any(|id| {
            let part = &self.parts[id];
            part.has_waiting() || !part.partition.queue().is_empty()
        })
    }

    /// Sends what is there, and takes nothing new.
    pub fn close(&mut self) {
        self.closing = true;
        self.queues.memory.close();
        self.update_gate();
        self.look_at_queues();
    }

    /// Gives up on everything.
    pub fn close_by_force(&mut self) {
        self.close();
        if let Some(txn) = &mut self.txn {
            txn.close();
        }
        self.look_at_queues();
        self.fail_all(&Error::State("the producer was closed by force".into()));
        self.on_its_way.clear();
    }

    /// Whether there is nothing more to do after [`close`](Self::close). Aborts a transaction that is still open.
    pub fn is_finished(&mut self) -> bool {
        if !self.closing || self.has_unsent() || !self.on_its_way.is_empty() {
            return false;
        }
        let Some(txn) = &mut self.txn else {
            return true;
        };
        if !txn.is_ongoing() {
            return true;
        }
        if !txn.has_calls() && txn.in_flight().is_none() && !txn.is_ending() {
            txn.in_background = false;
            if txn.abort().is_err() {
                return true;
            }
            self.queues.wake.notify_one();
        }
        false
    }

    fn update_gate(&self) {
        let gate = &self.queues.gate;
        if self.closing {
            return gate.close(closed());
        }
        let Some(txn) = &self.txn else {
            return gate.open(self.transaction);
        };
        if let Err(e) = txn.fail_if_broken() {
            return gate.close(e);
        }
        match txn.state {
            _ if !txn.is_transactional() => gate.open(self.transaction),
            State::InTransaction => gate.open(self.transaction),
            state => gate.close(Error::State(format!(
                "records need a transaction, but the state is {state:?}"
            ))),
        }
    }

    // What comes next.

    /// Finds partitions that have got records, and tells the transaction of them.
    fn look_at_queues(&mut self) {
        for p in self.queues.take_fresh() {
            self.active.insert(p.id);
            let part = self.parts.entry(p.id).or_insert_with(|| Part::new(p));
            let first = part.partition.queue().front().map(|b| b.transaction);
            if let Some(txn) = &mut self.txn
                && txn.is_transactional()
                && first == Some(self.transaction)
            {
                let partition = (part.partition.topic.clone(), part.partition.index);
                txn.in_background = false;
                // If it cannot be added any more, its batches fail when it is their turn.
                let _ = txn.add_partition(&partition);
            }
        }
    }

    pub fn poll(&mut self, now: Instant, is_usable: IsUsable<'_>) -> Step {
        let mut step = Step::default();
        self.look_at_queues();
        if !self.look_at_transaction() {
            step.stale = std::mem::take(&mut self.stale);
            return step;
        }
        self.expire(now, &mut step);
        let too_early = self.pace.not_before().filter(|at| *at > now);
        too_early.iter().for_each(|at| step.wait_until(*at));
        while too_early.is_none() {
            let ready = self.ready(now, &mut step);
            let before = step.produce.len();
            for (broker, parts) in ready {
                if self.can_send(broker, now, is_usable, &mut step) {
                    self.drain(broker, &parts, now, &mut step);
                }
            }
            if step.produce.len() == before {
                break;
            }
            self.pace.sent(now);
        }
        step.stale.append(&mut self.stale);
        self.update_gate();
        step
    }

    /// The next request to a coordinator, if there is one.
    pub fn next_call(&mut self) -> Option<&Call> {
        if self.txn.as_ref()?.in_flight().is_some() {
            return None;
        }
        let incomplete = self.has_incomplete();
        let txn = self.txn.as_mut()?;
        txn.in_background = true;
        let is_next = txn.next(incomplete).is_some();
        self.update_gate();
        is_next.then(|| self.txn.as_ref()?.in_flight()).flatten()
    }

    /// Returns false if nothing can be sent at all.
    fn look_at_transaction(&mut self) -> bool {
        self.resolve();
        let Some(txn) = &mut self.txn else {
            return true;
        };
        txn.in_background = true;
        let error = txn.last_error.clone();
        if txn.has_fatal_error() {
            self.fail_all(&error.unwrap_or(Error::Closed));
            return false;
        }
        let denied = matches!(
            error.as_ref().and_then(Error::code),
            Some(E::TransactionalIdAuthorizationFailed | E::ClusterAuthorizationFailed)
        );
        match error {
            // Somebody may give us the permission, and then it can go on.
            Some(e) if denied && txn.has_error() => {
                txn.fail_calls(&e);
                txn.uninitialize(e.clone());
                self.fail_all(&e);
                self.update_gate();
                false
            }
            Some(e) if txn.has_error() => {
                self.fail_unsent(&e);
                true
            }
            _ if txn.state == State::Aborting => {
                self.fail_unsent(&Error::Aborted);
                true
            }
            _ => {
                txn.bump_epoch(&mut self.parts);
                true
            }
        }
    }

    /// Finds out what has become of batches that we gave up on, once nothing of their partition is on its way.
    fn resolve(&mut self) {
        let Some(txn) = &mut self.txn else {
            return;
        };
        for id in &self.active {
            let part = self.parts.get_mut(id).expect("active parts exist");
            if part.unresolved.is_none() || !part.sent.is_empty() {
                continue;
            }
            part.unresolved = None;
            // Otherwise a later batch was written, so all of those before it were as well.
            if !part.is_next(part.next_sequence) {
                txn.in_background = true;
                if txn.is_transactional() {
                    txn.lost_batches();
                } else {
                    txn.bump_required = true;
                    part.renumber = true;
                }
            }
        }
    }

    /// Gives up on batches that are too old. What that means for others is found out in the next step, so that comes at once.
    fn expire(&mut self, now: Instant, step: &mut Step) {
        let timeout = self.queues.delivery_timeout;
        for id in self.active.clone() {
            let part = self.parts.get_mut(&id).expect("active parts exist");
            while let Some(b) = part.sent.first() {
                if !b.is_older_than(timeout, now) {
                    step.wait_until(b.created + timeout);
                    break;
                }
                let (id, last) = (b.id, b.last_sequence());
                let batch = part.take(id).expect("it is the first one");
                if let Some(last) = last {
                    part.mark_unresolved(last);
                }
                let e = expired(&batch, now);
                handle_failed(&mut self.txn, part, &batch, &e, false);
                batch.fail(e);
                step.wait_until(now);
            }
            loop {
                let mut queue = part.partition.queue();
                match queue.front() {
                    Some(b) if b.is_older_than(timeout, now) => {}
                    Some(b) => {
                        step.wait_until(b.created + timeout);
                        break;
                    }
                    None => break,
                }
                let batch = queue.pop_front().expect("it is there");
                drop(queue);
                part.partition.waiting.fetch_sub(1, Relaxed);
                let e = expired(&batch, now);
                handle_failed(&mut self.txn, part, &batch, &e, false);
                batch.fail(e);
                step.wait_until(now);
            }
        }
    }

    /// Partitions that have something for their leaders now. Forgets those that have nothing to do.
    fn ready(&mut self, now: Instant, step: &mut Step) -> BTreeMap<i32, Vec<u32>> {
        let mut ready: BTreeMap<i32, Vec<u32>> = BTreeMap::new();
        let mut later = Vec::new();
        let mut idle = Vec::new();
        let avoids_slow = !self.config().partitioner_availability_timeout.is_zero();
        for &id in &self.active {
            let part = self.parts.get_mut(&id).expect("active parts exist");
            if avoids_slow {
                // Without batches it gets another chance, because nobody asks its broker then.
                let p = &part.partition;
                let broker = self.brokers.get(&p.leader.load(Relaxed));
                let is_slow = broker.is_some_and(|b| b.slow) && p.waiting.load(Relaxed) > 0;
                p.is_slow.store(is_slow, Relaxed);
            }
            let is_ending = self.txn.as_ref().is_some_and(Transactions::is_ending);
            let at_once = self.closing
                || is_ending
                || self.queues.is_flushing()
                || self.queues.memory.is_exhausted();
            match turn(
                part,
                &self.txn,
                &self.queues.config,
                self.transaction,
                at_once,
                now,
                step,
            ) {
                Turn::Nothing => {
                    let done = part.sent.is_empty() && part.unresolved.is_none();
                    if done && part.partition.queue().is_empty() {
                        idle.push(id);
                    }
                }
                Turn::Later => later.push((part.partition.leader.load(Relaxed), id)),
                Turn::Lost => drop(step.stale.insert(part.partition.topic.clone())),
                Turn::Send => {
                    let leader = part.partition.leader.load(Relaxed);
                    ready.entry(leader).or_default().push(id);
                }
            }
        }
        for (leader, id) in later {
            if let Some(parts) = ready.get_mut(&leader) {
                parts.push(id);
            }
        }
        ready.values_mut().for_each(|parts| parts.sort_unstable());
        for id in idle {
            self.active.remove(&id);
            // Somebody may have added something since we have looked. Then it is in the list of the fresh ones, because its
            // queue was empty, and comes back with the next look.
        }
        ready
    }

    fn can_send(
        &mut self,
        id: i32,
        now: Instant,
        is_usable: IsUsable<'_>,
        step: &mut Step,
    ) -> bool {
        let most = self.config().max_in_flight_requests_per_connection;
        let timeout = self.config().partitioner_availability_timeout;
        let broker = self.brokers.entry(id).or_default();
        let usable = match is_usable(id) {
            _ if broker.in_flight >= most => false,
            Ok(()) => true,
            Err(at) => {
                at.into_iter().for_each(|at| step.wait_until(at));
                false
            }
        };
        if !timeout.is_zero() {
            broker.ready = Some(now);
            if usable || broker.drained.is_none() {
                broker.drained = Some(now);
            }
            broker.slow = broker.drained.is_some_and(|d| now - d > timeout);
        }
        usable
    }

    /// Makes a request with one batch of each of these partitions, as many as fit.
    fn drain(&mut self, broker: i32, parts: &[u32], now: Instant, step: &mut Step) {
        let most = self.config().max_request_size;
        let state = self.brokers.entry(broker).or_default();
        let from = parts.partition_point(|id| state.last.is_some_and(|last| *id <= last));
        let mut size = 0;
        let mut batches = Vec::new();
        for &id in parts[from..].iter().chain(&parts[..from]) {
            let part = self.parts.get_mut(&id).expect("active parts exist");
            let next = match part.sent.iter().position(|b| !b.in_flight) {
                Some(i) => {
                    if size + part.sent[i].size() > most && !batches.is_empty() {
                        break;
                    }
                    i
                }
                None => {
                    let mut queue = part.partition.queue();
                    let Some(first) = queue.front() else {
                        continue;
                    };
                    if size + first.size() > most && !batches.is_empty() {
                        break;
                    }
                    let mut batch = queue.pop_front().expect("it is the first one");
                    if queue.is_empty() {
                        let partition = &part.partition;
                        partition.stickies.is_empty(partition.index as u32);
                    }
                    drop(queue);
                    if let Some(txn) = &self.txn {
                        let transactional = txn.is_transactional();
                        batch.stamp = Some(part.stamp(txn.identity, batch.count, transactional));
                    }
                    self.ids += 1;
                    batch.id = self.ids;
                    batch.see_leader(epoch(part));
                    part.sent.push(batch);
                    part.sent.len() - 1
                }
            };
            part.partition.waiting.fetch_sub(1, Relaxed);
            let batch = &mut part.sent[next];
            batch.in_flight = true;
            batch.renumbered = false;
            batch.not_before = None;
            state.last = Some(id);
            match batch.pack(|raw| self.compress.run(raw)) {
                Ok(ratio) => {
                    if let Some(ratio) = ratio.filter(|_| batch.is_compressed()) {
                        self.queues.learn_ratio(&part.partition.topic, ratio);
                    }
                    size += batch.size();
                    batches.push((id, batch.id));
                }
                // Nobody has it, so its numbers are free. What that means for others is found out in the next step.
                Err(e) => {
                    step.wait_until(now);
                    let failed = batch.id;
                    let batch = part.take(failed).expect("it was just there");
                    handle_failed(&mut self.txn, part, &batch, &e, true);
                    batch.fail(e);
                }
            }
        }
        if batches.is_empty() {
            return;
        }
        state.in_flight += 1;
        self.ids += 1;
        let on_its_way = OnItsWay {
            broker,
            batches,
            topics: BTreeMap::new(),
        };
        self.on_its_way.insert(self.ids, on_its_way);
        let id = self.ids;
        step.produce.push(Produce { id, broker });
    }

    /// The topics of a request that was not sent yet.
    pub fn topics(&self, request: Produce) -> Vec<Arc<str>> {
        let batches = &self.on_its_way[&request.id].batches;
        let topics = batches
            .iter()
            .map(|(part, _)| self.parts[part].partition.topic.clone());
        let mut topics: Vec<_> = topics.collect();
        topics.dedup();
        topics
    }

    /// The body of a request in this version. The batches are not copied. `topic_id` is asked from version 13 on.
    pub fn body(
        &mut self,
        request: Produce,
        version: i16,
        topic_id: impl Fn(&str) -> Uuid,
    ) -> Vec<Bytes> {
        let id = self.txn.as_ref().and_then(|t| t.id.as_deref());
        let config = &self.queues.config;
        let request = self
            .on_its_way
            .get_mut(&request.id)
            .expect("it was not sent yet");
        let mut topics: BTreeMap<&Arc<str>, Vec<(i32, &Batch)>> = BTreeMap::new();
        for (part, batch) in &request.batches {
            let part = &self.parts[part];
            if let Some(b) = part.sent.iter().find(|b| b.id == *batch) {
                let topic = topics.entry(&part.partition.topic).or_default();
                topic.push((part.partition.index, b));
            }
        }
        // Since version 9, lengths are varints, and there are optional fields.
        let compact = version >= 9;
        let len = |out: &mut BytesMut, n: usize| match compact {
            true => put_uvarint(out, n + 1),
            false => out.put_i32(n as i32),
        };
        let text = |out: &mut BytesMut, s: Option<&str>| {
            match (s, compact) {
                (None, true) => out.put_u8(0),
                (None, false) => out.put_i16(-1),
                (Some(s), true) => put_uvarint(out, s.len() + 1),
                (Some(s), false) => out.put_i16(s.len() as i16),
            }
            out.extend_from_slice(s.unwrap_or_default().as_bytes());
        };
        let no_more_fields = |out: &mut BytesMut| {
            if compact {
                out.put_u8(0);
            }
        };
        let mut pieces = Vec::with_capacity(2 * request.batches.len() + 1);
        let mut out = BytesMut::with_capacity(256 + 128 * request.batches.len());
        text(&mut out, id);
        out.put_i16(config.acks.code());
        out.put_i32(self.queues.request_timeout.as_millis() as i32);
        len(&mut out, topics.len());
        for (topic, batches) in topics {
            if version >= 13 {
                let id = topic_id(topic);
                out.extend_from_slice(id.as_bytes());
                request.topics.insert(id, topic.clone());
            } else {
                text(&mut out, Some(topic));
            }
            len(&mut out, batches.len());
            for (partition, batch) in batches {
                out.put_i32(partition);
                len(&mut out, batch.size());
                let records = batch.encode(&mut out);
                pieces.push(out.split().freeze());
                pieces.extend_from_slice(records);
                no_more_fields(&mut out);
            }
            no_more_fields(&mut out);
        }
        no_more_fields(&mut out);
        if !out.is_empty() {
            pieces.push(out.freeze());
        }
        pieces
    }

    // Answers.

    /// The answer to the last [`next_call`](Self::next_call).
    pub fn answer(&mut self, answer: Answer, now: Instant) {
        if matches!(answer, Answer::Ended { next: Some(_), .. }) {
            self.pace.ended(now);
        }
        if let Some(txn) = &mut self.txn {
            txn.in_background = true;
            if let Err(e) = txn.answer(answer, &mut self.parts) {
                tracing::error!("a mistake in the producer: {e}");
            }
            self.update_gate();
        }
    }

    pub fn reply(&mut self, request: u64, reply: Reply, now: Instant) {
        let Some(sent) = self.on_its_way.remove(&request) else {
            return;
        };
        if let Some(broker) = self.brokers.get_mut(&sent.broker) {
            broker.in_flight -= 1;
        }
        self.pace.answered(now);
        if matches!(reply, Reply::Lost(_))
            && let Some(txn) = &mut self.txn
        {
            txn.request_lost();
        }
        for (part, batch) in sent.batches {
            let p = &self.parts[&part].partition;
            let result = match &reply {
                Reply::Written => PartitionProduceResponse::default().with_base_offset(-1),
                Reply::Answer(response) => {
                    let topic = response.responses.iter().find(|t| {
                        let by_id = sent.topics.get(&t.topic_id);
                        **t.name == *p.topic || by_id.is_some_and(|name| *name == p.topic)
                    });
                    let all = topic.map_or(&[][..], |t| &t.partition_responses);
                    match all.iter().find(|r| r.index == p.index) {
                        Some(result) => result.clone(),
                        None => {
                            self.settle(part, batch, Err(Error::Closed), true, now);
                            continue;
                        }
                    }
                }
                Reply::Lost(e) | Reply::NotSent(e) | Reply::Unsupported(e) => {
                    let sent = matches!(reply, Reply::Lost(_));
                    self.settle(part, batch, Err(e.clone()), sent, now);
                    continue;
                }
            };
            self.settle(part, batch, Ok(result), true, now);
        }
        if let Some(txn) = &mut self.txn {
            txn.in_background = false;
        }
        self.update_gate();
    }

    /// What a broker says about a batch.
    fn settle(
        &mut self,
        id: u32,
        batch: u64,
        result: Result<PartitionProduceResponse>,
        sent: bool,
        now: Instant,
    ) {
        if let Some(txn) = &mut self.txn {
            txn.in_background = true;
        }
        let part = self.parts.get_mut(&id).expect("it was sent");
        // We have given up on it before.
        let Some(at) = part.sent.iter().position(|b| b.id == batch) else {
            return;
        };
        let config = &self.queues.config;
        let error = match &result {
            Ok(r) => check("Produce", r.error_code).err().map(|e| match e {
                Error::Broker { context, error, .. } => Error::Broker {
                    context,
                    error,
                    message: r.error_message.as_deref().map(Into::into),
                },
                e => e,
            }),
            Err(e) => Some(e.clone()),
        };
        let code = error.as_ref().and_then(Error::code);
        let Some(e) = error.filter(|_| code != Some(E::DuplicateSequenceNumber)) else {
            let batch = part.take(batch).expect("it is there");
            let r = result.unwrap_or_default();
            let base = (r.base_offset >= 0 && code.is_none()).then_some(r.base_offset);
            if let Some(last) = batch.last_sequence() {
                let offset = base.map(|b| b + i64::from(batch.count) - 1);
                part.acknowledge(last, offset);
            }
            let time = Some(r.log_append_time_ms).filter(|t| *t >= 0 && code.is_none());
            batch.finish(Done::Written { base, time });
            return;
        };
        let log_start = result.as_ref().map_or(-1, |r| r.log_start_offset);
        let b = &mut part.sent[at];
        // Coordinator and replica checks can refuse the write before append. Other retriable
        // errors can arrive while waiting for replicas, after the leader has written it.
        let before_append = matches!(
            code,
            Some(
                E::CoordinatorLoadInProgress
                    | E::CoordinatorNotAvailable
                    | E::NotCoordinator
                    | E::ConcurrentTransactions
                    | E::NotEnoughReplicas
            )
        );
        b.may_be_written |=
            sent && b.stamp.is_some_and(|s| s.transactional) && e.is_retriable() && !before_append;
        if code == Some(E::MessageTooLarge) && b.count > 1 && !b.may_be_written {
            // The parts count as if they were never sent.
            let ratio = self
                .queues
                .reset_ratio(&part.partition.topic, b.ratio.unwrap_or(1.0));
            let size = config.batch_size.max(1);
            let batch = part.take(batch).expect("it is there");
            match batch.split(size, ratio) {
                Ok(split) => {
                    part.partition
                        .waiting
                        .fetch_add(split.len() as u32, Relaxed);
                    for (i, mut b) in split.into_iter().enumerate() {
                        self.ids += 1;
                        b.id = self.ids;
                        part.sent.insert(at + i, b);
                    }
                }
                Err(e) => tracing::error!("cannot read our own batch: {e}"),
            }
            return;
        }
        let too_old = b.is_older_than(self.queues.delivery_timeout, now);
        let again = !too_old
            && b.attempts < config.retries
            && match &mut self.txn {
                None => e.is_retriable(),
                Some(txn) => can_retry(txn, part, at, &e, log_start),
            };
        let may_be_recreated = !again
            && code == Some(E::OutOfOrderSequenceNumber)
            && self
                .txn
                .as_ref()
                .is_some_and(|txn| txn.is_transactional() && !txn.v2);
        if may_be_recreated && let Some(topic) = self.queues.topic(&part.partition.topic) {
            // Produce v11 has no topic ID. A new log may not know these sequences.
            topic.metadata_known.store(false, Release);
        }
        if is_stale_metadata(&e) || may_be_recreated {
            self.stale.insert(part.partition.topic.clone());
        }
        if let (Some(E::NotLeaderOrFollower | E::FencedLeaderEpoch), Ok(r)) = (code, &result)
            && r.current_leader.leader_id.0 != -1
            && r.current_leader.leader_epoch != -1
        {
            self.new_leaders.push(NewLeader {
                topic: part.partition.topic.clone(),
                partition: part.partition.index,
                leader: r.current_leader.leader_id.0,
                epoch: r.current_leader.leader_epoch,
            });
        }
        if again {
            let b = &mut part.sent[at];
            tracing::debug!(
                "{}: a batch is sent again after: {e}",
                part.partition.name()
            );
            b.in_flight = false;
            b.not_before = Some(now + backoff(&self.queues, b.attempts));
            b.attempts += 1;
            part.partition.waiting.fetch_add(1, Relaxed);
            return;
        }
        let batch = part.take(batch).expect("it is there");
        // A refusal only rules out this attempt. An earlier one could have reached the log,
        // even with a broker reply (NotEnoughReplicasAfterAppend). Do not reuse its numbers.
        let is_unclear = batch.may_be_written || (too_old && e.is_retriable());
        if let Some(last) = batch.last_sequence().filter(|_| is_unclear) {
            part.mark_unresolved(last);
        }
        let is_refused = batch.attempts < config.retries && !is_unclear;
        handle_failed(&mut self.txn, part, &batch, &e, is_refused);
        let each = result.map_or_else(|_| BTreeMap::new(), |r| record_errors(&r, &e));
        let rest = match each.is_empty() {
            true => e,
            false => Error::OtherRecords,
        };
        batch.finish(Done::Failed(rest, each));
    }

    fn fail_all(&mut self, e: &Error) {
        self.fail_unsent(e);
        for id in self.active.clone() {
            let part = self.parts.get_mut(&id).expect("active parts exist");
            while let Some(first) = part.sent.first().map(|b| b.id) {
                part.take(first)
                    .expect("it is the first one")
                    .fail(e.clone());
            }
        }
    }

    /// Those that no broker can have.
    fn fail_unsent(&mut self, e: &Error) {
        for id in &self.active {
            let part = &self.parts[id];
            let all = std::mem::take(&mut *part.partition.queue());
            part.partition.waiting.fetch_sub(all.len() as u32, Relaxed);
            all.into_iter().for_each(|b| b.fail(e.clone()));
        }
    }

    /// When there was something to send to a broker for the last time, and when it could be sent.
    #[cfg(test)]
    pub fn latency(&self, broker: i32) -> (Option<Instant>, Option<Instant>) {
        let broker = &self.brokers[&broker];
        (broker.ready, broker.drained)
    }
}

fn epoch(part: &Part) -> Option<i32> {
    Some(part.partition.leader_epoch.load(Relaxed)).filter(|e| *e != NOBODY)
}

/// Whether it is the turn of a partition.
fn turn(
    part: &mut Part,
    txn: &Option<Transactions>,
    config: &ProducerConfig,
    transaction: u64,
    at_once: bool,
    now: Instant,
    step: &mut Step,
) -> Turn {
    let has_leader = part.partition.leader.load(Relaxed) != NOBODY;
    let send = match has_leader {
        true => Turn::Send,
        false => Turn::Lost,
    };
    // With a single request at a time, everything stays in order even without sequence numbers.
    let in_order = config.max_in_flight_requests_per_connection == 1;
    if in_order && part.in_flight() > 0 {
        return Turn::Nothing;
    }
    let epoch = epoch(part);
    if let Some(i) = part.sent.iter().position(|b| !b.in_flight) {
        if !has_leader {
            return Turn::Lost;
        }
        // One after the other, because the broker refuses all that come after the first one that is missing. And none
        // while we wait for a new ID.
        let has_to_wait = |t: &Transactions| i > 0 || !t.identity.is_valid();
        if txn.as_ref().is_some_and(has_to_wait) {
            return Turn::Nothing;
        }
        let batch = &mut part.sent[i];
        batch.see_leader(epoch);
        return match batch.not_before {
            Some(at) if at > now && !batch.has_new_leader() => {
                step.wait_until(at);
                Turn::Nothing
            }
            _ => send,
        };
    }
    let mut queue = part.partition.queue();
    // Somebody has added these at the last moment, when their transaction was about to end.
    while let Some(b) = queue.pop_front_if(|b| b.transaction != transaction) {
        part.partition.waiting.fetch_sub(1, Relaxed);
        b.fail(Error::State("the transaction has ended".into()));
    }
    let Some(first) = queue.front() else {
        return Turn::Nothing;
    };
    if !has_leader {
        return Turn::Lost;
    }
    if let Some(txn) = txn {
        let of = (part.partition.topic.clone(), part.partition.index);
        // Without V2 transaction verification, Kafka may accept a nonzero first sequence.
        let first_is_pending = !(txn.is_transactional() && txn.v2)
            && part.last_acked.is_none()
            && !part.sent.is_empty();
        let is_blocked = !txn.identity.is_valid()
            || part.sent.len() >= MAX_UNANSWERED
            || first_is_pending
            || part.unresolved.is_some()
            // Those with the old numbers have to come first.
            || part.owner != txn.identity && !part.sent.is_empty()
            || !txn.may_send_to(&of);
        if is_blocked {
            return Turn::Nothing;
        }
    }
    // Like in Java, which has a limit there as well.
    let linger = first.created + config.linger.min(Duration::from_millis(i32::MAX as u64));
    if at_once || queue.len() > 1 || first.is_full() || linger <= now {
        return send;
    }
    step.wait_until(linger);
    Turn::Later
}

fn expired(batch: &Batch, now: Instant) -> Error {
    Error::Expired(format!(
        "{} record(s) for {}-{} could not be written within {} ms",
        batch.count,
        batch.outcome.topic,
        batch.outcome.partition,
        (now - batch.created).as_millis()
    ))
}

/// Growing pauses, and a bit of chance, so that not all come back at the same time.
fn backoff(queues: &Queues, attempts: u32) -> Duration {
    let (first, most) = (queues.retry_backoff, queues.retry_backoff_max);
    if first >= most {
        return most;
    }
    let grown = first.as_secs_f64() * f64::from(attempts.min(31)).exp2();
    let jitter = 0.8 + 0.4 * (queues.dice.roll() as f64 / u64::MAX as f64);
    Duration::from_secs_f64((grown.min(most.as_secs_f64()) * jitter).min(most.as_secs_f64()))
}

/// The leader is not where we thought.
fn is_stale_metadata(e: &Error) -> bool {
    match e.code() {
        None => matches!(e, Error::Closed | Error::Io(_) | Error::Timeout(_)),
        Some(code) => matches!(
            code,
            E::UnknownTopicOrPartition
                | E::LeaderNotAvailable
                | E::NotLeaderOrFollower
                | E::ReplicaNotAvailable
                | E::NetworkException
                | E::KafkaStorageError
                | E::ListenerNotFound
                | E::FencedLeaderEpoch
                | E::UnknownTopicId
                | E::InconsistentTopicId
        ),
    }
}

/// Records that the broker does not like for themselves (KIP-467).
fn record_errors(r: &PartitionProduceResponse, all: &Error) -> BTreeMap<u32, Error> {
    let only = r.record_errors.len() == 1;
    let each = r.record_errors.iter().map(|record| {
        let text = record.batch_index_error_message.as_ref();
        let text = text.or(r.error_message.as_ref());
        // With more than one, nobody knows which of them the code of the whole batch is for.
        let error = all.code().filter(|_| only).unwrap_or(E::InvalidRecord);
        let e = Error::Broker {
            context: "Produce",
            error,
            message: text.map(|t| t.as_str().into()),
        };
        (record.batch_index as u32, e)
    });
    each.collect()
}

/// The producer needs a new epoch, in which the numbers of this partition start again.
fn ask_for_epoch(txn: &mut Transactions, part: &mut Part) {
    txn.bump_required = true;
    part.renumber = true;
}

/// Whether another attempt with a batch makes sense.
fn can_retry(
    txn: &mut Transactions,
    part: &mut Part,
    at: usize,
    e: &Error,
    log_start: i64,
) -> bool {
    let batch = &part.sent[at];
    let Some(stamp) = batch.stamp else {
        return e.is_retriable();
    };
    match e.code() {
        Some(E::UnknownProducerId) => {
            // The broker does not know where the log starts, for example because the partition has just moved. Or this
            // answer is for the old numbers.
            if log_start == -1 || batch.renumbered {
                return true;
            }
            // Everything of this producer was deleted because of its age, so nothing is missing.
            if part.last_offset.unwrap_or(-1) < log_start {
                match txn.is_transactional() {
                    true => part.start_again(txn.identity),
                    false => ask_for_epoch(txn, part),
                }
                return true;
            }
            if !txn.is_transactional() {
                ask_for_epoch(txn, part);
                return true;
            }
        }
        Some(E::OutOfOrderSequenceNumber) => {
            // Resending this one under a new number would write it after the later records.
            if part.was_overtaken(batch) {
                return false;
            }
            // Another one before it has to be sent again first.
            let has_to_wait = batch.renumbered || !part.is_next(stamp.sequence);
            if part.unresolved.is_none() && has_to_wait {
                return true;
            }
            if !txn.is_transactional() {
                if part.unresolved.is_none_or(|next| next == stamp.sequence) {
                    ask_for_epoch(txn, part);
                }
                return true;
            }
        }
        _ => {}
    }
    e.is_retriable()
}

/// We have given up on a batch. `is_refused` says that the broker does not have it for sure.
fn handle_failed(
    txn: &mut Option<Transactions>,
    part: &mut Part,
    batch: &Batch,
    e: &Error,
    is_refused: bool,
) {
    let Some(txn) = txn else {
        return;
    };
    txn.failed(e.clone());
    if txn.has_fatal_error() {
        return;
    }
    let is_ours = !txn.is_transactional();
    match e.code() {
        Some(E::OutOfOrderSequenceNumber) if part.was_overtaken(batch) => {}
        // There is a gap.
        Some(E::OutOfOrderSequenceNumber) if is_ours => ask_for_epoch(txn, part),
        // The broker knows nothing of us, so the numbers start at 0 again.
        Some(E::UnknownProducerId) if part.unresolved.is_none() => part.forget(),
        _ if !is_refused => {}
        _ if is_ours => ask_for_epoch(txn, part),
        _ => {
            if let Some(stamp) = batch.stamp {
                part.close_gap(stamp, batch.count);
            }
        }
    }
}

fn put_uvarint(out: &mut BytesMut, n: usize) {
    let mut n = n;
    while n >= 0x80 {
        out.put_u8(n as u8 | 0x80);
        n >>= 7;
    }
    out.put_u8(n as u8);
}
