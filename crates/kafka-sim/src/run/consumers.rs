//! Clients that use the general consumer, alone or in a group.

pub(super) mod offsets;
pub(super) mod replays;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::Duration;

use futures::FutureExt;
use kafka_client::admin::{Admin, GroupState};
use kafka_client::assignor::Strategy;
use kafka_client::client::{Coordinator, Lane, To};
use kafka_client::consumer::{
    CloseOptions, ConsumerError, Event, GroupMetadata as Membership, GroupProtocol, LeaveGroup,
    OffsetReset, Records,
};
use kafka_client::send::{GroupMetadata, Producer, ProducerConfig, Record, TransactionOffset};
use kafka_client::{
    Client, Consumer, ConsumerConfig, Error, OffsetAndMetadata, Result, TopicPartition,
};
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::leave_group_request::MemberIdentity;
use kafka_protocol::messages::{GroupId, LeaveGroupRequest};
use kafka_protocol::protocol::StrBytes;
use tokio::time::{Instant, sleep, timeout};

use super::{Me, group_name, isolation, outcome, polled, topic};
use crate::history::{Content, Outcome, Tp, What};
use crate::workload::Consumer as Plan;

fn tp((topic, partition): &TopicPartition) -> Tp {
    let number = topic.trim_start_matches('t').parse();
    Tp(number.expect("only our topics"), *partition)
}

fn tps<'a>(all: impl IntoIterator<Item = &'a TopicPartition>) -> Vec<Tp> {
    all.into_iter().map(tp).collect()
}

fn config(me: &Me, plan: &Plan) -> ConsumerConfig {
    let ms = |ms: u32| Duration::from_millis(ms.into());
    let mut config = ConsumerConfig {
        group_id: plan.group.map(group_name),
        group_instance_id: plan.is_static.then(|| format!("instance-{}", me.name)),
        max_poll_interval: ms(plan.max_poll_ms),
        max_poll_records: plan.max_poll_records as usize,
        enable_auto_commit: Some(plan.auto_commit_ms.is_some()),
        auto_commit_interval: ms(plan.auto_commit_ms.unwrap_or(5000)),
        auto_offset_reset: OffsetReset::Earliest,
        isolation_level: isolation(plan.committed),
        fetch_max_bytes: plan.fetch.max_bytes,
        fetch_max_wait: ms(plan.fetch.max_wait_ms),
        max_partition_fetch_bytes: plan.fetch.partition_max_bytes,
        ..ConsumerConfig::default()
    };
    if plan.consumer_protocol {
        config.group_protocol = GroupProtocol::Consumer;
    } else {
        config.session_timeout = ms(plan.session_ms);
        config.heartbeat_interval = ms(plan.session_ms / 4);
        config.partition_assignment_strategy = plan
            .strategies
            .iter()
            .map(|s| Strategy::ALL[usize::from(*s)])
            .collect();
    }
    config
}

pub(super) async fn consumer(me: &Me, plan: &Plan, at: &AtomicUsize) {
    let client = me.connect().await;
    let mut processed = me.w.processed.subscribe();
    loop {
        let shift = plan.shifts.get(at.fetch_add(1, Relaxed));
        let (stay, away) = shift.map_or((u32::MAX, 0), |s| *s);
        let mut c = Reading::new(me, plan, &client);
        let until = Instant::now() + Duration::from_millis(stay.into());
        let is_done = match plan.closes {
            // What was returned is processed before the end, because closing can commit it.
            true => c.run(until).await,
            // It stops anywhere.
            false => tokio::select! {
                biased;
                Ok(_) = processed.wait_for(|p| *p), if plan.group.is_some() => true,
                () = tokio::time::sleep_until(until) => false,
                is_done = c.run(until) => is_done,
            },
        };
        let exact = if !is_done
            && shift.is_some()
            && !plan.consumer_protocol
            && plan.is_static
            && c.topic_denied
        {
            c.empty_membership()
        } else {
            None
        };
        let left = c.leave(exact.as_ref()).await;
        if is_done || !left {
            return;
        }
        sleep(Duration::from_millis(away.into())).await;
        // A dropped consumer could not leave. The application still knows the exact ID on restart.
        if !plan.closes
            && let Some(group) = exact
        {
            let leave = leave_static_member(&client, &group.group_id, &group.member_id);
            if me
                .sure("recover dropped static membership", leave)
                .await
                .is_err()
            {
                return;
            }
        }
    }
}

struct Reading<'a> {
    me: &'a Me,
    plan: &'a Plan,
    consumer: Consumer,
    /// This membership has seen a topic authorization error while polling.
    topic_denied: bool,
    /// Numbers of readers: one for each time that a partition is read from somewhere on.
    readers: BTreeMap<Tp, u64>,
    /// Where a seek has gone to.
    sought: BTreeMap<Tp, i64>,
    client: &'a Client,
    /// Writes results.
    producer: Option<(u64, Producer)>,
    /// What the producer has committed.
    committed: BTreeMap<Tp, i64>,
}

impl<'a> Reading<'a> {
    fn new(me: &'a Me, plan: &'a Plan, client: &'a Client) -> Self {
        let consumer = Consumer::new(client.clone(), config(me, plan));
        Reading {
            me,
            plan,
            consumer: consumer.expect("the settings are fine"),
            topic_denied: false,
            readers: BTreeMap::new(),
            sought: BTreeMap::new(),
            client,
            producer: None,
            committed: BTreeMap::new(),
        }
    }

    fn group(&self) -> Option<String> {
        self.plan.group.map(group_name)
    }

    fn released(&self, parts: Vec<Tp>) {
        if let Some(group) = self.group() {
            self.me.add(What::Released { group, parts });
        }
    }

    /// Until everything is read, or time is up. Returns whether there is nothing more to do.
    async fn run(&mut self, until: Instant) -> bool {
        let (me, plan) = (self.me, self.plan);
        let topics = plan.topics.iter().map(|t| topic(*t));
        let begins = match plan.group {
            Some(_) => self.consumer.subscribe(topics),
            None => {
                let parts = topics.flat_map(|t| {
                    let n = me.w.cluster.partitions(&t);
                    (0..n).map(move |p| (t.clone(), p))
                });
                self.consumer.assign(parts)
            }
        };
        begins.expect("it has just been made");
        let mut idle = 0;
        loop {
            if plan.group.is_none() && self.is_complete().await {
                return true;
            }
            if plan.group.is_some() && *me.w.processed.borrow() {
                return true;
            }
            if Instant::now() >= until {
                return false;
            }
            if plan.to.is_some() && self.producer.is_none() {
                if self.open_producer().await.is_err() {
                    sleep(Duration::from_millis(100)).await;
                }
                continue;
            }
            self.finish_replays().await;
            let cancel = me.chance(plan.cancels).then(|| me.number(4));
            let next = timeout(Duration::from_millis(500), self.consumer.event());
            let Some(next) = polled(next, cancel).await else {
                // Nothing may be lost by that.
                tokio::task::yield_now().await;
                continue;
            };
            match next {
                Err(_) => {
                    idle += 1;
                    if !self.idle(idle).await {
                        return true;
                    }
                    continue;
                }
                Ok(Ok(event)) => {
                    if !self.event(event).await {
                        return true;
                    }
                }
                Ok(Err(e)) => {
                    me.failed("poll", &e);
                    self.topic_denied |=
                        matches!(e, Error::Consumer(ConsumerError::TopicAuthorization(_)));
                    // A fault can corrupt the bytes in transit. Fetch the same record again.
                    if let Error::Consumer(ConsumerError::Unreadable {
                        partition, offset, ..
                    }) = &e
                        && let Err(error) = self.consumer.seek(&partition.0, partition.1, *offset)
                    {
                        me.failed("retry fetch", &error);
                    }
                    self.recover_membership(&e);
                    sleep(Duration::from_millis(100)).await;
                }
            }
            idle = 0;
            if me.chance(plan.seeks) {
                self.seek();
            }
        }
    }

    /// Nothing has come for a while, so offsets get to the end, also behind what readers do not see.
    async fn idle(&mut self, times: u32) -> bool {
        if self.plan.consumer_protocol
            && self.me.w.replays.lock().unwrap().is_draining()
            && self.missing_assignment().await
        {
            self.me
                .add(What::Failed("missing assignment in a stable group".into()));
            self.replace_consumer();
            return true;
        }
        if self.plan.group.is_none() || self.plan.auto_commit_ms.is_some() {
            return true;
        }
        match self.plan.to {
            Some(_) if times % 5 == 1 => {
                let done = self.transaction(None).await;
                return self.after_transaction(done).await;
            }
            None if times % 5 == 1 => self.commit().await,
            _ => {}
        }
        true
    }

    // A disconnected heartbeat can pick up a grant after the retry. Kafka does
    // not repeat it on later incremental replies. Check through the same public
    // API available to a real application, not the simulated coordinator state.
    async fn missing_assignment(&self) -> bool {
        let Ok(member) = self.consumer.group_metadata() else {
            return false;
        };
        if member.generation <= 0 {
            return false;
        }
        let admin = Admin::new(self.client.clone());
        let Ok(groups) = admin.describe_consumer_groups([&member.group_id]).await else {
            return false;
        };
        let Some(Ok(group)) = groups.get(&member.group_id) else {
            return false;
        };
        group.state == GroupState::Stable
            && self.consumer.group_metadata().ok().as_ref() == Some(&member)
            && group.members.iter().any(|m| {
                m.member_id == member.member_id
                    && m.instance_id == member.group_instance_id
                    && m.member_epoch == Some(member.generation)
                    && !m.assignment.is_subset(&self.consumer.assignment())
            })
    }

    async fn event(&mut self, event: Event) -> bool {
        let me = self.me;
        match event {
            Event::Records(records) => {
                if me.chance(self.plan.pauses) {
                    // It takes some time to process them. Until then, nobody may count them as processed.
                    let ms = me.number(self.plan.longest_pause_ms);
                    sleep(Duration::from_millis(ms.into())).await;
                }
                if self.plan.to.is_some() {
                    let done = self.transaction(Some(&records)).await;
                    return self.after_transaction(done).await;
                }
                if let Err(e) = self.read(&records) {
                    me.failed("records", &e);
                }
                if self.plan.group.is_some()
                    && self.plan.auto_commit_ms.is_none()
                    && me.chance(self.plan.commits)
                {
                    self.commit().await;
                }
            }
            Event::Assigned(new) => {
                for tp in tps(&new) {
                    self.readers.remove(&tp);
                    self.sought.remove(&tp);
                    self.committed.remove(&tp);
                }
                let Some(group) = self.group() else {
                    return true;
                };
                let generation = if self.plan.consumer_protocol {
                    self.consumer.assignment_epoch().expect("broker assignment")
                } else {
                    self.consumer.group_metadata().map_or(-1, |g| g.generation)
                };
                me.add(What::Assigned {
                    group,
                    generation: generation as u64,
                    parts: tps(&self.consumer.assignment()),
                });
            }
            Event::Revoked(old) => {
                if self.plan.auto_commit_ms.is_none() && self.plan.to.is_none() {
                    self.commit().await;
                }
                self.released(tps(&old));
                for tp in tps(&old) {
                    self.readers.remove(&tp);
                }
            }
            Event::Lost(old) => {
                self.released(tps(&old));
                for tp in tps(&old) {
                    self.readers.remove(&tp);
                }
            }
        }
        true
    }

    /// Writes down what has come. Returns the numbers and offsets of the records of each partition.
    fn read(&mut self, records: &Records) -> Result<Vec<(Tp, Option<u64>)>> {
        let mut all = Vec::new();
        for r in records.iter() {
            let r = r?;
            let from = tp(&(r.topic.to_string(), r.partition));
            let id = Content::id(r.key, r.value, Some(r.timestamp));
            let reader = match self.readers.get(&from) {
                Some(reader) => *reader,
                None => {
                    let start = if self.plan.group.is_some() { -1 } else { 0 };
                    self.reader(from, start)
                }
            };
            self.me.add(What::Read {
                reader,
                offset: r.offset,
                id,
            });
            all.push((from, id));
        }
        Ok(all)
    }

    fn reader(&mut self, from: Tp, start: i64) -> u64 {
        let reader = self.me.w.history.number();
        self.me.add(What::Subscribed {
            reader,
            group: self.group(),
            from,
            offset: self.sought.remove(&from).unwrap_or(start),
            committed: self.plan.committed,
        });
        self.readers.insert(from, reader);
        reader
    }

    /// Reads something again. Not with a producer, because its results are there already.
    fn seek(&mut self) {
        let group = self.plan.group;
        let ending = match group {
            Some(_) => self.me.w.replays.lock().unwrap().is_draining(),
            None => self.me.w.ends.borrow().is_some(),
        };
        if self.plan.to.is_some() || ending {
            return;
        }
        let all = self.consumer.assignment();
        let Some(at) = (!all.is_empty()).then(|| self.me.number(all.len() as u32)) else {
            return;
        };
        let to = all.into_iter().nth(at as usize).expect("there are enough");
        let offset = i64::from(self.me.number(20));
        // Only back, so that nothing is left out.
        let back = self.readers.contains_key(&tp(&to)) && offset == 0;
        if !back {
            return;
        }
        let before = match group {
            Some(_) => match self.replay_position(&to) {
                Ok(Some(before)) => Some(before),
                Ok(None) => return,
                Err(e) => {
                    self.replay_error(&e);
                    return;
                }
            },
            None => None,
        };
        if self.consumer.seek(&to.0, to.1, offset).is_ok() {
            self.readers.remove(&tp(&to));
            self.sought.insert(tp(&to), offset);
            if let Some((group, before)) = group.zip(before).filter(|(_, before)| *before > offset)
            {
                self.me
                    .w
                    .replays
                    .lock()
                    .unwrap()
                    .seek(group, tp(&to), before);
            }
        }
    }

    fn replay_position(&mut self, of: &TopicPartition) -> Result<Option<i64>> {
        self.consumer
            .position(&of.0, of.1)
            .now_or_never()
            .transpose()
    }

    fn replay_error(&mut self, e: &Error) {
        note(self.me, "replay position", e);
        self.recover_membership(e);
    }

    async fn finish_replays(&mut self) {
        let Some(group) = self.plan.group.filter(|_| self.plan.to.is_none()) else {
            return;
        };
        let owed = self.me.w.replays.lock().unwrap().targets(group);
        if owed.is_empty() {
            return;
        }
        let mut offsets = BTreeMap::new();
        for of in self.consumer.assignment() {
            let Some(through) = owed.get(&tp(&of)) else {
                continue;
            };
            match self.replay_position(&of) {
                Ok(Some(at)) if at >= *through => {
                    offsets.insert(of, OffsetAndMetadata::from(at));
                }
                Ok(_) => {}
                Err(e) => {
                    self.replay_error(&e);
                    return;
                }
            }
        }
        if offsets.is_empty() {
            return;
        }
        let committed: Vec<_> = offsets.iter().map(|(of, at)| (tp(of), at.offset)).collect();
        let call = self.me.w.history.number();
        self.me.add(What::Called(call, "commit replay".into()));
        let result = self.consumer.commit_offsets(offsets).await;
        let traced = Some(result.clone());
        self.me.add(What::Returned(call, commit_outcome(&traced)));
        match result {
            Ok(()) => self
                .me
                .w
                .replays
                .lock()
                .unwrap()
                .acknowledge(group, committed),
            Err(e) => self.recover_membership(&e),
        }
    }

    /// Without a group: whether nothing more comes.
    async fn is_complete(&mut self) -> bool {
        let Some(ends) = self.me.w.ends.borrow().clone() else {
            return false;
        };
        let mut all = Vec::new();
        for of in self.consumer.assignment() {
            let position = self.consumer.position(&of.0, of.1);
            match self.me.sure("position", position).await {
                Ok(at) if at >= ends[&tp(&of)] => all.push(tp(&of)),
                _ => return false,
            }
        }
        for from in all {
            let reader = match self.readers.get(&from) {
                Some(reader) => *reader,
                None => self.reader(from, 0),
            };
            self.me.add(What::Complete(reader));
        }
        true
    }

    async fn commit(&mut self) {
        let me = self.me;
        if me.chance(self.plan.async_commits) {
            match self.consumer.commit_async() {
                // Nobody waits for it.
                Ok(commit) => drop(commit),
                Err(e) => note(me, "commit without waiting", &e),
            }
            return;
        }
        let cancel = me.chance(self.plan.cancels).then(|| me.number(6));
        let call = me.w.history.number();
        me.add(What::Called(call, "commit".into()));
        let result = polled(self.consumer.commit(), cancel).await;
        me.add(What::Returned(call, commit_outcome(&result)));
        if let Some(Err(e)) = &result {
            self.recover_membership(e);
        }
    }

    fn recover_membership(&mut self, error: &Error) {
        use ResponseError as E;

        // Only this application uses its static ID. The old process may not have expired yet.
        let fenced = self.plan.is_static
            && matches!(
                error.code(),
                Some(E::FencedInstanceId | E::UnreleasedInstanceId)
            );
        // The injected refusal can pass, but a fatal consumer never heartbeats again.
        let denied = matches!(
            error,
            Error::Broker {
                context: "ConsumerGroupHeartbeat",
                error: E::GroupAuthorizationFailed | E::GroupMaxSizeReached | E::UnknownServerError,
                ..
            }
        );
        if fenced || denied {
            self.replace_consumer();
        }
    }

    fn replace_consumer(&mut self) {
        self.released(tps(&self.consumer.assignment()));
        let replacement = Consumer::new(self.client.clone(), config(self.me, self.plan));
        self.consumer = replacement.expect("the settings are fine");
        self.topic_denied = false;
        self.producer = None;
        self.readers.clear();
        self.committed.clear();
        self.sought.clear();
        let topics = self.plan.topics.iter().map(|t| topic(*t));
        self.consumer
            .subscribe(topics)
            .expect("it has just been made");
    }

    /// Before anything is read: the offsets of an old transaction are only known when it has ended.
    async fn open_producer(&mut self) -> Result<()> {
        let me = self.me;
        let config = ProducerConfig {
            transaction_timeout: Duration::from_millis(self.plan.timeout_ms.into()),
            linger: Duration::ZERO,
            ..ProducerConfig::transactional(format!("results-{}", me.name))
        };
        let producer = Producer::new(self.client.clone(), config)?;
        me.w.outputs.observe(me.host(), producer.closed());
        me.sure("init transactions", producer.init_transactions())
            .await?;
        self.producer = Some((me.w.history.number(), producer));
        Ok(())
    }

    /// Writes a result for each record, in one transaction with the offsets.
    async fn transaction(&mut self, records: Option<&Records>) -> Result<()> {
        let me = self.me;
        let to = self.plan.to.expect("only with results");
        let mut offsets: BTreeMap<TopicPartition, i64> = BTreeMap::new();
        for p in records.iter().flat_map(|r| r.partitions()) {
            offsets.insert((p.topic.to_string(), p.partition), p.next.offset);
        }
        if records.is_none() {
            for of in self.consumer.assignment() {
                let position = self.consumer.position(&of.0, of.1);
                let Ok(Ok(at)) = timeout(Duration::from_secs(1), position).await else {
                    continue;
                };
                if at > 0 && self.committed.get(&tp(&of)) != Some(&at) {
                    offsets.insert(of, at);
                }
            }
            if offsets.is_empty() {
                return Ok(());
            }
        }
        let read = match records {
            Some(records) => self.read(records)?,
            None => Vec::new(),
        };
        let (number, producer) = self.producer.as_ref().expect("just made");
        producer.begin().await?;
        let txn = me.w.history.number();
        let results = topic(to);
        let partitions = me.w.cluster.partitions(&results);
        let mut waiting = Vec::new();
        for (from, source) in read {
            let id = me.w.history.number();
            let c = Content::new(id, 0);
            let partition = from.1 % partitions;
            me.add(What::Write {
                producer: *number,
                txn: Some(txn),
                to: Tp(to, partition),
                id,
                source,
            });
            let mut r = Record::new(&results)
                .partition(partition)
                .value(&c.value)
                .timestamp(c.timestamp);
            if let Some(key) = &c.key {
                r = r.key(key);
            }
            waiting.push(producer.send(r).await?);
        }
        let of = self.consumer.group_metadata()?;
        // A poll timeout can make the member leave while processing these records.
        // Without its ID and epoch the broker would accept an anonymous commit.
        if of.generation <= 0 || of.member_id.is_empty() {
            return Err(Error::Consumer(ConsumerError::CommitFailed(
                "lost membership while processing",
            )));
        }
        let group = GroupMetadata {
            group_id: of.group_id.clone(),
            generation_id: of.generation,
            member_id: of.member_id,
            group_instance_id: of.group_instance_id,
        };
        let all = offsets.iter().map(|(tp, offset)| {
            let offset = TransactionOffset {
                offset: *offset,
                leader_epoch: None,
                metadata: String::new(),
            };
            ((tp.0.as_str(), tp.1), offset)
        });
        let attempt =
            me.w.cluster
                .watcher::<offsets::OffsetAttempts>()
                .map(|watcher| watcher.expect(format!("results-{}", me.name), &group, &offsets));
        let call = me.w.history.number();
        me.add(What::Called(call, "send offsets".into()));
        let result = producer.send_offsets(all, &group).await;
        let answer = match (attempt, &result) {
            (Some(attempt), Err(e)) => attempt.outcome(e),
            _ => outcome(&Some(result.clone())),
        };
        let rejected = matches!(answer, Outcome::Later(_));
        me.add(What::Returned(call, answer));
        if rejected {
            return Err(Error::Consumer(ConsumerError::CommitFailed(
                "the coordinator advanced the group generation or member epoch",
            )));
        }
        result?;
        me.add(What::End {
            txn,
            commit: true,
            offsets: (offsets.iter())
                .map(|(of, at)| (group.group_id.clone(), tp(of), *at))
                .collect(),
        });
        let result = me.sure("commit results", producer.commit()).await;
        me.add(What::Ended {
            txn,
            commit: true,
            outcome: outcome(&Some(result.clone())),
        });
        result?;
        let done = offsets.iter().map(|(of, at)| (tp(of), *at));
        self.committed.extend(done);
        Ok(())
    }

    /// After an error, nobody knows what is committed. So it begins again as a new member, like an application that restarts.
    async fn after_transaction(&mut self, done: Result<()>) -> bool {
        let Err(e) = done else { return true };
        note(self.me, "transaction", &e);
        self.producer = None;
        self.committed.clear();
        let old = tps(&self.consumer.assignment());
        let new = Consumer::new(self.client.clone(), config(self.me, self.plan));
        let old_consumer =
            std::mem::replace(&mut self.consumer, new.expect("the settings are fine"));
        self.topic_denied = false;
        self.released(old);
        // A successful close by itself does not confirm that the coordinator removed the member.
        let exact = old_consumer
            .group_metadata()
            .ok()
            .filter(|_| !self.plan.consumer_protocol)
            .filter(|group| group.group_instance_id.is_some() && !group.member_id.is_empty());
        let how = if exact.is_some() {
            LeaveGroup::Never
        } else {
            LeaveGroup::Always
        };
        let leave = async {
            old_consumer
                .close_with(CloseOptions {
                    leave_group: how,
                    ..CloseOptions::default()
                })
                .await;
            if let Some(group) = exact {
                leave_static_member(self.client, &group.group_id, &group.member_id).await?;
            }
            Ok(())
        };
        if self
            .me
            .sure("leave after transaction failure", leave)
            .await
            .is_err()
        {
            return false;
        }
        self.readers.clear();
        let topics = self.plan.topics.iter().map(|t| topic(*t));
        let subscribed = self.consumer.subscribe(topics);
        subscribed.expect("it has just been made");
        sleep(Duration::from_millis(200)).await;
        true
    }

    fn empty_membership(&self) -> Option<Membership> {
        if !self.consumer.assignment().is_empty() {
            return None;
        }
        self.consumer
            .group_metadata()
            .ok()
            .filter(|group| group.group_instance_id.is_some() && !group.member_id.is_empty())
    }

    async fn leave(self, exact: Option<&Membership>) -> bool {
        self.released(tps(&self.consumer.assignment()));
        if !self.plan.closes {
            return true;
        }
        let name = if exact.is_some() {
            "leave empty static membership"
        } else {
            "close"
        };
        let close = async {
            self.consumer.close().await;
            if let Some(group) = exact {
                leave_static_member(self.client, &group.group_id, &group.member_id).await?;
            }
            Ok(())
        };
        self.me.sure(name, close).await.is_ok()
    }
}

async fn leave_static_member(client: &Client, group: &str, member: &str) -> Result<()> {
    let call = || {
        client
            .call(To::Coordinator(Coordinator::Group, group), |_| {
                LeaveGroupRequest::default()
                    .with_group_id(GroupId(StrBytes::from_string(group.to_string())))
                    .with_members(vec![
                        MemberIdentity::default()
                            .with_member_id(StrBytes::from_string(member.to_string())),
                    ])
            })
            .versions(3..=5)
            .lane(Lane::Group)
            .check(|response| {
                let code = if response.error_code != 0 {
                    response.error_code
                } else if let [answer] = response.members.as_slice()
                    && answer.member_id.as_str() == member
                {
                    answer.error_code
                } else {
                    return Err(Error::protocol(
                        "LeaveGroup did not answer for the requested member",
                    ));
                };
                match ResponseError::try_from_code(code) {
                    None if code == 0 => Ok(()),
                    Some(ResponseError::UnknownMemberId) => Ok(()),
                    Some(error) => Err(Error::broker("LeaveGroup", error)),
                    None => Err(Error::protocol(format_args!(
                        "unknown LeaveGroup error {code}"
                    ))),
                }
            })
            .send()
    };
    let retry = async {
        loop {
            match call().await {
                // The simulated network can transiently refuse a leave with this code.
                Err(error) if error.code() == Some(ResponseError::UnknownServerError) => {
                    sleep(client.config().retry_backoff).await;
                }
                result => return result.map(|_| ()),
            }
        }
    };
    timeout(client.config().default_api_timeout, retry)
        .await
        .map_err(|_| Error::Timeout("leaving the old static group membership"))?
}

fn commit_outcome(result: &Option<Result<()>>) -> Outcome {
    match result {
        Some(Err(e)) if is_later(e) => Outcome::Later(e.to_string()),
        other => outcome(other),
    }
}

/// Somebody else has the partitions, or will have them soon.
fn is_later(e: &Error) -> bool {
    use kafka_protocol::error::ResponseError as E;
    matches!(
        e,
        Error::Consumer(ConsumerError::CommitFailed(_) | ConsumerError::RebalanceInProgress)
    ) || matches!(
        e.code(),
        Some(E::RebalanceInProgress | E::IllegalGeneration | E::UnknownMemberId)
    )
}

fn note(me: &Me, what: &str, e: &Error) {
    if !is_later(e) {
        me.failed(what, e);
    }
}
