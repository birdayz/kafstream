//! Reads topics, alone or as a member of a group.
//!
//! All decisions are in `core`, which knows no network and no clock. Around it is one task that sends requests. The
//! [`Consumer`] of the application shares the state with that task and does not wait for it, except where it says so.

mod calls;
mod classic;
mod config;
mod core;
mod driver;
mod heartbeat;
mod modern;
mod records;
mod subscription;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use futures::FutureExt;
use kafka_protocol::error::ResponseError;
use tokio::sync::oneshot;
use tokio::time::Instant;

pub use config::{ConsumerConfig, GroupProtocol, OffsetReset};
pub use records::{ConsumerRecord, PartitionRecords, Records};

use self::core::{Asker, Committer, Core, Times};
use self::driver::Shared;
use self::records::Reader;
use crate::assignor::{Builtin, PartitionAssignor, TopicPartition};
use crate::client::Client;
use crate::fetcher::{FetchConfig, Fetcher};
pub use crate::fetcher::{IsolationLevel, Position};
use crate::metadata::Topic;
pub use crate::offsets::FoundOffset;
use crate::offsets::OffsetSpec;
use crate::{Error, Result};

/// What a group commits for a partition: the next record that it wants to have.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OffsetAndMetadata {
    pub offset: i64,
    /// Of the last record before it. With that, a reader notices if the partition has lost records.
    pub leader_epoch: Option<i32>,
    /// Whatever the application wants to remember.
    pub metadata: String,
}

impl From<i64> for OffsetAndMetadata {
    fn from(offset: i64) -> Self {
        OffsetAndMetadata {
            offset,
            ..Self::default()
        }
    }
}

/// What the application gets, one after the other.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    Records(Records),
    /// The group has given these to us. An empty list says that a rebalance has changed nothing. The next call goes on
    /// with reading, so this is the time for a [`Consumer::seek`].
    Assigned(Vec<TopicPartition>),
    /// The group will give these to somebody else, but not before the next call. So this is the time to finish what has
    /// begun and to commit it.
    Revoked(Vec<TopicPartition>),
    /// Somebody else may have these already, because the group did not hear from us. Nothing can be committed for them.
    Lost(Vec<TopicPartition>),
}

impl Event {
    fn assigned(partitions: &BTreeSet<TopicPartition>) -> Self {
        Event::Assigned(partitions.iter().cloned().collect())
    }

    fn revoked(partitions: &BTreeSet<TopicPartition>) -> Self {
        Event::Revoked(partitions.iter().cloned().collect())
    }

    fn lost(partitions: &BTreeSet<TopicPartition>) -> Self {
        Event::Lost(partitions.iter().cloned().collect())
    }
}

/// What only a consumer can run into.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ConsumerError {
    /// This call does not fit to what the consumer is doing.
    #[error("{0}")]
    State(String),
    /// The group has committed nothing for these, and there is no `auto.offset.reset`.
    #[error("undefined offset with no reset policy for partitions: {0:?}")]
    NoOffset(Vec<TopicPartition>),
    /// The partitions belong to somebody else now, who will process again what was not committed.
    #[error("cannot commit: {0}")]
    CommitFailed(&'static str),
    /// Try it again after the next call of [`Consumer::poll`].
    #[error("cannot commit during a rebalance, call poll() to complete it and then try again")]
    RebalanceInProgress,
    #[error("not authorized to access topics: {0:?}")]
    TopicAuthorization(Vec<String>),
    #[error("invalid topics: {0:?}")]
    InvalidTopics(Vec<String>),
    /// The partition does not have this offset (any more), and there is no `auto.offset.reset`. Seek to another one.
    #[error("offset {offset} of {}-{} is out of range, and there is no reset policy", partition.0, partition.1)]
    OffsetOutOfRange {
        partition: TopicPartition,
        offset: i64,
    },
    /// The partition has lost records that we have read already, and there is no `auto.offset.reset`.
    #[error("{}-{} was truncated before offset {offset}", partition.0, partition.1)]
    LogTruncated {
        partition: TopicPartition,
        offset: i64,
        /// Up to here, it has what we have read.
        diverged: Option<Position>,
    },
    /// Seek to the same offset to retry, or past it to skip the unreadable data.
    #[error("the records of {}-{} at offset {offset} cannot be read: {text}", partition.0, partition.1)]
    Unreadable {
        partition: TopicPartition,
        offset: i64,
        text: String,
    },
}

/// Whether a consumer that closes says goodbye to its group (KIP-1092).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum LeaveGroup {
    /// Yes, except for a static member.
    #[default]
    Default,
    Always,
    /// Java `REMAIN_IN_GROUP`. Classic and static members stay until session timeout
    /// (static consumer protocol: epoch −2). With the consumer protocol in 4.1.1 a
    /// dynamic member still leaves (epoch −1), immediately if no heartbeat is pending,
    /// otherwise after its reply within the close timeout.
    Never,
}

/// Where a consumer starts with what it has and what it knows about it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupMetadata {
    pub group_id: String,
    /// The generation of the group, or the epoch of the member. -1 before it has joined.
    pub generation: i32,
    /// Empty before it has joined.
    pub member_id: String,
    pub group_instance_id: Option<String>,
}

/// How a consumer closes (KIP-1092).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CloseOptions {
    /// For committing and for saying goodbye. It is never longer than `request.timeout.ms`.
    pub timeout: Duration,
    pub leave_group: LeaveGroup,
}

impl Default for CloseOptions {
    fn default() -> Self {
        CloseOptions {
            timeout: Duration::from_secs(30),
            leave_group: LeaveGroup::Default,
        }
    }
}

/// A commit that is on its way. It does not have to be waited for.
pub struct Commit(futures::future::Shared<oneshot::Receiver<Result<()>>>);

impl Future for Commit {
    type Output = Result<()>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // Without an answer, the consumer is gone.
        let result = Pin::new(&mut self.0).poll(cx);
        result.map(|r| r.unwrap_or(Err(Error::Closed)))
    }
}

/// Reads topics, alone or as a member of a group.
///
/// It belongs to one task of the application. Whoever stops waiting for one of its functions loses nothing: `poll` can be a
/// branch of a `select!` or inside of a timeout. Heartbeats go on in the background.
///
/// ```no_run
/// # use kafka_client::{Client, Consumer, ConsumerConfig, Result};
/// # async fn run(client: Client, bill: impl Fn(&[u8])) -> Result<()> {
/// let mut consumer = Consumer::new(client, ConsumerConfig::group("billing"))?;
/// consumer.subscribe(["orders"])?;
/// loop {
///     let records = consumer.poll().await?;
///     for record in records.iter() {
///         bill(record?.value.unwrap_or_default());
///     }
///     consumer.commit().await?;
/// }
/// # }
/// ```
///
/// With `enable.auto.commit`, which is the default, `commit` is not necessary: each call of `poll` says that everything
/// before has been processed. Dropping a consumer leaves its group without a commit, see [`Consumer::close`].
pub struct Consumer {
    client: Client,
    shared: Arc<Shared>,
    records: Reader,
    api_timeout: Duration,
    request_timeout: Duration,
    isolation: IsolationLevel,
    closed: bool,
    last_async: Option<Commit>,
}

/// The application waits, so it is there.
struct Waiting<'a>(&'a Shared);

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.core.lock().end_poll(Instant::now());
        // The time until the next call counts from now on.
        self.0.task.notify_one();
    }
}

/// The driver should look up positions while the application is waiting for one.
struct WaitingForPosition<'a>(&'a Shared);

impl<'a> WaitingForPosition<'a> {
    fn new(shared: &'a Shared) -> Self {
        shared.core.lock().positions_wanted = true;
        shared.task.notify_one();
        Self(shared)
    }
}

impl Drop for WaitingForPosition<'_> {
    fn drop(&mut self) {
        self.0.core.lock().positions_wanted = false;
    }
}

impl Consumer {
    /// Has to be called inside of a tokio runtime.
    pub fn new(client: Client, config: ConsumerConfig) -> Result<Self> {
        let strategies = config.partition_assignment_strategy.iter();
        let assignors =
            strategies.map(|s| Box::new(Builtin::new(*s)) as Box<dyn PartitionAssignor>);
        let assignors = assignors.collect();
        Self::with_assignors(client, config, assignors)
    }

    /// With assignors of the application instead of `partition.assignment.strategy`.
    pub fn with_assignors(
        client: Client,
        config: ConsumerConfig,
        assignors: Vec<Box<dyn PartitionAssignor>>,
    ) -> Result<Self> {
        let fetcher = Fetcher::new(
            client.clone(),
            FetchConfig {
                fetch_min_bytes: config.fetch_min_bytes,
                fetch_max_bytes: config.fetch_max_bytes,
                fetch_max_wait: config.fetch_max_wait,
                max_partition_fetch_bytes: config.max_partition_fetch_bytes,
                isolation_level: config.isolation_level,
                check_crcs: config.check_crcs,
                client_rack: config.client_rack.clone().unwrap_or_default(),
                ..FetchConfig::default()
            },
        );
        let settings = client.config();
        let times = Times {
            request_timeout: settings.request_timeout,
            retry_backoff: settings.retry_backoff,
            retry_backoff_max: settings.retry_backoff_max,
        };
        let consumer = Consumer {
            records: Reader::new(fetcher.queue(), config.max_poll_records),
            api_timeout: settings.default_api_timeout,
            request_timeout: settings.request_timeout,
            isolation: config.isolation_level,
            shared: Arc::new(Shared::new(Core::new(
                config,
                times,
                assignors,
                client.random(),
                Instant::now(),
            )?)),
            client: client.clone(),
            closed: false,
            last_async: None,
        };
        tokio::spawn(driver::run(client, consumer.shared.clone()));
        Ok(consumer)
    }

    /// Changes something, and lets the task look at it.
    fn change<T>(&self, f: impl FnOnce(&mut Core, Instant) -> T) -> T {
        let result = f(&mut self.shared.core.lock(), Instant::now());
        self.shared.task.notify_one();
        result
    }

    // What to read.

    /// Reads these topics as a member of the group, instead of those from before. The group decides who gets which
    /// partitions, during the next calls of [`poll`](Self::poll). No topics are the same as [`unsubscribe`](Self::unsubscribe).
    pub fn subscribe(&mut self, topics: impl IntoIterator<Item = impl Into<String>>) -> Result<()> {
        let topics: BTreeSet<String> = topics.into_iter().map(Into::into).collect();
        self.change(|core, _| core.check_can_subscribe())?;
        if topics.iter().any(|t| t.trim().is_empty()) {
            return Err(ConsumerError::State("a topic must have a name".into()).into());
        }
        if topics.is_empty() {
            self.unsubscribe();
            return Ok(());
        }
        self.change(|core, _| core.subscribe(topics))
    }

    /// Reads all topics whose whole name matches this regular expression, also those that come later.
    ///
    /// With [`GroupProtocol::Classic`], new topics are found after `metadata.max.age.ms`, and the expression is one of the crate
    /// `regex`. With [`GroupProtocol::Consumer`], the broker does all of that (with RE2/J, which is nearly the same).
    pub fn subscribe_pattern(&mut self, pattern: &str) -> Result<()> {
        self.change(|core, _| {
            core.check_can_subscribe()?;
            core.subscribe_pattern(pattern)
        })
    }

    /// Leaves the group and gives up all partitions. Returns what a call of [`event`](Self::event) would say about that.
    pub fn unsubscribe(&mut self) -> Option<Event> {
        self.change(|core, now| core.unsubscribe(now))
    }

    /// Reads these partitions, instead of those from before. There is no group then, except for commits. No partitions are the
    /// same as [`unsubscribe`](Self::unsubscribe).
    pub fn assign(
        &mut self,
        partitions: impl IntoIterator<Item = (impl Into<String>, i32)>,
    ) -> Result<()> {
        let partitions = partitions.into_iter().map(|(t, p)| (t.into(), p));
        let partitions: BTreeSet<TopicPartition> = partitions.collect();
        if partitions.iter().any(|(t, _)| t.trim().is_empty()) {
            return Err(ConsumerError::State("a topic must have a name".into()).into());
        }
        if partitions.is_empty() {
            self.unsubscribe();
            return Ok(());
        }
        self.change(|core, now| core.assign_by_hand(partitions, now))
    }

    /// The partitions that this consumer has now.
    pub fn assignment(&self) -> BTreeSet<TopicPartition> {
        self.shared.core.lock().subscriptions.assigned()
    }

    /// Member epoch of the broker assignment being delivered or last accepted with
    /// [`GroupProtocol::Consumer`]. Topic names may resolve after the next heartbeat.
    /// For commits use [`Self::group_metadata`], which tracks the latest epoch instead.
    pub fn assignment_epoch(&self) -> Option<i32> {
        self.shared.core.lock().modern.assignment_epoch()
    }

    /// The topics that this consumer has subscribed to, or that its pattern matches.
    pub fn subscription(&self) -> BTreeSet<String> {
        self.shared.core.lock().subscriptions.subscription()
    }

    // Reading.

    /// The next records, of one or more partitions. Waits until there are some.
    ///
    /// The call says that all records from before are processed, which allows a commit of them and a rebalance. What a rebalance
    /// changes is not told here, see [`event`](Self::event).
    pub async fn poll(&mut self) -> Result<Records> {
        loop {
            if let Event::Records(records) = self.event().await? {
                return Ok(records);
            }
        }
    }

    /// Like [`poll`](Self::poll), but also says what the group gives to this consumer and what it takes away. When that comes,
    /// it is the time to load or save what belongs to a partition: nothing more happens with it until the next call. All
    /// functions of the consumer can be used meanwhile.
    ///
    /// ```no_run
    /// # use kafka_client::{Consumer, Result, consumer::Event};
    /// # async fn run(mut consumer: Consumer) -> Result<()> {
    /// match consumer.event().await? {
    ///     Event::Records(records) => println!("{} records", records.len()),
    ///     Event::Assigned(partitions) => println!("new: {partitions:?}"),
    ///     // Somebody else goes on from here.
    ///     Event::Revoked(_) => consumer.commit().await?,
    ///     Event::Lost(partitions) => println!("too late for a commit: {partitions:?}"),
    /// }
    /// # Ok(()) }
    /// ```
    pub async fn event(&mut self) -> Result<Event> {
        self.change(|core, now| {
            core.in_poll = true;
            core.begin_poll(now)
        })
        .inspect_err(|_| self.shared.core.lock().end_poll(Instant::now()))?;
        let _waiting = Waiting(&self.shared);
        loop {
            let changed = self.shared.application.notified();
            {
                let mut core = self.shared.core.lock();
                if let Some(event) = core.take_event() {
                    return event;
                }
                self.records.follow(&core.subscriptions);
                if let Some(records) = self.records.take(&mut core)? {
                    return Ok(Event::Records(records));
                }
                if std::mem::take(&mut core.positions_lost) {
                    self.shared.task.notify_one();
                }
                if core.has_event() {
                    continue;
                }
            }
            tokio::select! {
                biased;
                () = changed => {}
                () = self.records.wait() => {}
            }
        }
    }

    /// Nothing comes from these partitions until they are resumed. What has been fetched is kept. A partition that goes away and
    /// comes back is not paused.
    pub fn pause(&mut self, partitions: &[TopicPartition]) -> Result<()> {
        self.change(|core, _| core.each(partitions, |s, tp| s.pause(tp)))
    }

    pub fn resume(&mut self, partitions: &[TopicPartition]) -> Result<()> {
        self.change(|core, _| core.each(partitions, |s, tp| s.resume(tp)))
    }

    pub fn paused(&self) -> BTreeSet<TopicPartition> {
        self.shared.core.lock().subscriptions.paused()
    }

    // Positions.

    /// Goes on from this offset. With a leader epoch, the broker is asked whether it still has the record that was there.
    pub fn seek(
        &mut self,
        topic: &str,
        partition: i32,
        offset: impl Into<OffsetAndMetadata>,
    ) -> Result<()> {
        let offset = offset.into();
        if offset.offset < 0 {
            return Err(ConsumerError::State("an offset cannot be negative".into()).into());
        }
        let position = Position {
            offset: offset.offset,
            epoch: offset.leader_epoch,
        };
        let tp = (topic.to_string(), partition);
        self.change(|core, _| Ok(core.subscriptions.seek(&tp, position)?))
    }

    /// Goes on from the first record of these partitions, or of all that it has. The offset is looked up during the next
    /// [`poll`](Self::poll) or [`position`](Self::position).
    pub fn seek_to_beginning(&mut self, partitions: &[TopicPartition]) -> Result<()> {
        self.reset(partitions, OffsetReset::Earliest)
    }

    /// The same for the end: only what comes from now on.
    pub fn seek_to_end(&mut self, partitions: &[TopicPartition]) -> Result<()> {
        self.reset(partitions, OffsetReset::Latest)
    }

    fn reset(&mut self, partitions: &[TopicPartition], to: OffsetReset) -> Result<()> {
        self.change(|core, _| match partitions {
            [] => {
                let all: Vec<_> = core.subscriptions.assigned().into_iter().collect();
                core.each(&all, |s, tp| s.request_reset(tp, to))
            }
            some => core.each(some, |s, tp| s.request_reset(tp, to)),
        })
    }

    /// The offset of the next record that [`poll`](Self::poll) returns. Waits if it is not known yet.
    pub async fn position(&mut self, topic: &str, partition: i32) -> Result<i64> {
        let tp = (topic.to_string(), partition);
        let find = async {
            let mut waiting = None;
            loop {
                let changed = self.shared.application.notified();
                {
                    let mut core = self.shared.core.lock();
                    if let Some(position) = core.subscriptions.position(&tp)? {
                        return Ok(position.offset);
                    }
                    if let Some(error) = core.failures.pop_front() {
                        return Err(error);
                    }
                }
                // A notification may be for an event that only event() takes.
                waiting.get_or_insert_with(|| WaitingForPosition::new(&self.shared));
                changed.await;
            }
        };
        self.in_time("the position of a partition", find).await
    }

    /// How many records are between the position and the end, as far as that is known. If it is not, it is asked for, and a later
    /// call knows it.
    pub fn current_lag(&mut self, topic: &str, partition: i32) -> Result<Option<i64>> {
        let tp = (topic.to_string(), partition);
        self.change(|core, _| core.lag(&tp))
    }

    // Commits.

    /// Commits the positions of all partitions: everything that this consumer has returned counts as processed. Temporary errors
    /// are tried again for `default.api.timeout.ms`. After [`ConsumerError::CommitFailed`], others have the partitions.
    pub async fn commit(&mut self) -> Result<()> {
        let offsets = self.shared.core.lock().subscriptions.all_consumed();
        self.commit_offsets(offsets).await
    }

    /// Commits these offsets. Each is that of the *next* record that somebody should read.
    /// With the consumer group protocol, waits for the last async commit but not for its caller
    /// to read the result. An error from that commit goes only to its own future.
    pub async fn commit_offsets(
        &mut self,
        offsets: BTreeMap<TopicPartition, OffsetAndMetadata>,
    ) -> Result<()> {
        // Submit first: the coordinator can receive both requests before either reply arrives.
        let (rx, _) = self.start_commit(offsets, Committer::Sync)?;
        let wait = async {
            if let Some(last) = &mut self.last_async {
                let _ = last.await;
                self.last_async = None;
            }
            rx.await.unwrap_or(Err(Error::Closed))
        };
        tokio::time::timeout(self.api_timeout, wait)
            .await
            .unwrap_or(Err(Error::Timeout("a commit")))
    }

    /// Like [`commit`](Self::commit), but goes on at once and does not try again: a later commit will have more anyway.
    pub fn commit_async(&mut self) -> Result<Commit> {
        let offsets = self.shared.core.lock().subscriptions.all_consumed();
        self.commit_offsets_async(offsets)
    }

    pub fn commit_offsets_async(
        &mut self,
        offsets: BTreeMap<TopicPartition, OffsetAndMetadata>,
    ) -> Result<Commit> {
        let (rx, modern) = self.start_commit(offsets, Committer::Async)?;
        let result = rx.shared();
        if modern {
            self.last_async = Some(Commit(result.clone()));
        }
        Ok(Commit(result))
    }

    fn start_commit(
        &self,
        offsets: BTreeMap<TopicPartition, OffsetAndMetadata>,
        by: fn(oneshot::Sender<Result<()>>) -> Committer,
    ) -> Result<(oneshot::Receiver<Result<()>>, bool)> {
        let (tx, rx) = oneshot::channel();
        self.change(|core, now| {
            core.group_id()?;
            core.commit(offsets, by(tx), now);
            Ok((rx, core.is_modern()))
        })
    }

    /// What the group has committed for these partitions. `None` if that is nothing.
    pub async fn committed(
        &mut self,
        partitions: &[TopicPartition],
    ) -> Result<BTreeMap<TopicPartition, Option<OffsetAndMetadata>>> {
        let (tx, rx) = oneshot::channel();
        let shared = self.change(|core, now| {
            core.group_id()?;
            if partitions.is_empty() {
                return Ok::<_, Error>(false);
            }
            let partitions = partitions.iter().cloned().collect();
            Ok(core.committed(partitions, Asker::Application(tx), now))
        })?;
        if partitions.is_empty() {
            return Ok(BTreeMap::new());
        }
        let answer = async {
            match rx.await {
                Ok(result) => result,
                // Java chains the duplicate to one attempt. On retry it receives no further
                // result; the original API deadline below ends the call.
                Err(_) if shared => std::future::pending().await,
                Err(_) => Err(Error::Closed),
            }
        };
        self.in_time("committed offsets", answer).await
    }

    async fn in_time<T>(
        &self,
        what: &'static str,
        f: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        let in_time = tokio::time::timeout(self.api_timeout, f).await;
        in_time.unwrap_or(Err(Error::Timeout(what)))
    }

    // About the cluster.

    /// The offsets of the first records of these partitions.
    pub async fn beginning_offsets(
        &mut self,
        partitions: &[TopicPartition],
    ) -> Result<BTreeMap<TopicPartition, i64>> {
        self.ends(partitions, OffsetSpec::Earliest).await
    }

    /// The offsets that the next records of these partitions will get. With [`IsolationLevel::ReadCommitted`], that of the first
    /// open transaction.
    pub async fn end_offsets(
        &mut self,
        partitions: &[TopicPartition],
    ) -> Result<BTreeMap<TopicPartition, i64>> {
        let ends = self.ends(partitions, OffsetSpec::Latest).await?;
        self.change(|core, _| core.on_ends(&ends));
        Ok(ends)
    }

    async fn ends(
        &self,
        partitions: &[TopicPartition],
        spec: OffsetSpec,
    ) -> Result<BTreeMap<TopicPartition, i64>> {
        let asked = partitions.iter().map(|tp| (tp, spec));
        let found = self.offsets(asked).await?;
        let found = found.into_iter();
        Ok(found.filter_map(|(tp, o)| Some((tp, o?.offset))).collect())
    }

    async fn offsets<'a>(
        &self,
        asked: impl Iterator<Item = (&'a TopicPartition, OffsetSpec)>,
    ) -> Result<BTreeMap<TopicPartition, Option<FoundOffset>>> {
        let asked: Vec<_> = asked.map(|((t, p), spec)| (t.as_str(), *p, spec)).collect();
        let timeout = Some(self.api_timeout);
        let found = self.client.offsets(&asked, self.isolation, timeout).await?;
        let mut all: BTreeMap<TopicPartition, Option<FoundOffset>> = asked
            .iter()
            .map(|(t, p, _)| ((t.to_string(), *p), None))
            .collect();
        for ((topic, partition), offset) in found {
            all.insert((topic.to_string(), partition), Some(offset));
        }
        Ok(all)
    }

    /// For each partition the first record that has this timestamp (milliseconds since 1970) or a later one. `None` if there is
    /// none.
    pub async fn offsets_for_times(
        &mut self,
        times: &BTreeMap<TopicPartition, i64>,
    ) -> Result<BTreeMap<TopicPartition, Option<FoundOffset>>> {
        if let Some(((topic, partition), time)) = times.iter().find(|(_, t)| **t < 0) {
            let text =
                format!("the time for {topic}-{partition} is {time}, and must not be negative");
            return Err(ConsumerError::State(text).into());
        }
        let asked = times.iter().map(|(tp, t)| (tp, OffsetSpec::Timestamp(*t)));
        self.offsets(asked).await
    }

    /// The partitions of a topic, their leaders and replicas. `None` if there is no such topic.
    pub async fn partitions_for(&mut self, topic: &str) -> Result<Option<Arc<Topic>>> {
        let ask = async {
            let mut attempts = 0;
            loop {
                if let Some(found) = self.client.metadata().topics.get(topic)
                    && found.error.is_none()
                {
                    return Ok(Some(found.clone()));
                }
                let metadata = self.client.update_metadata(&[topic]).await?;
                let found = metadata.topics.get(topic);
                match found.and_then(|t| t.error) {
                    None if found.is_some() => return Ok(found.cloned()),
                    None | Some(ResponseError::UnknownTopicOrPartition) => return Ok(None),
                    Some(e) if !e.is_retriable() => return Err(Error::broker("Metadata", e)),
                    Some(_) => {}
                }
                tokio::time::sleep(self.client.retry_backoff(attempts)).await;
                attempts += 1;
            }
        };
        self.in_time("metadata of a topic", ask).await
    }

    /// All topics that this client may see.
    pub async fn list_topics(&mut self) -> Result<BTreeMap<Arc<str>, Arc<Topic>>> {
        let ask = async {
            let metadata = self.client.update_all_metadata().await?;
            let topics = metadata.topics.iter().filter(|(_, t)| t.error.is_none());
            Ok(topics.map(|(n, t)| (n.clone(), t.clone())).collect())
        };
        self.in_time("metadata of all topics", ask).await
    }

    // About the group.

    /// For a transaction that commits the offsets of this consumer.
    pub fn group_metadata(&self) -> Result<GroupMetadata> {
        self.shared.core.lock().group_metadata()
    }

    /// The group assigns its partitions again, during the next [`poll`](Self::poll). Only with [`GroupProtocol::Classic`]; the
    /// broker does not need that.
    pub fn enforce_rebalance(&mut self, reason: Option<&str>) -> Result<()> {
        self.change(|core, _| core.enforce_rebalance(reason))
    }

    /// Commits what was processed (with auto commit) and says goodbye, so that the others get the partitions at once.
    pub async fn close(self) {
        self.close_with(CloseOptions::default()).await;
    }

    /// Errors are only logged: the consumer is gone in any case.
    pub async fn close_with(mut self, options: CloseOptions) {
        self.closed = true;
        let timeout = options.timeout.min(self.request_timeout);
        self.change(|core, now| core.close(options.leave_group, now + timeout, now));
        self.shared.ended.notified().await;
    }
}

impl Drop for Consumer {
    fn drop(&mut self) {
        if self.closed {
            return;
        }
        // Somebody who drops it in the middle of something does not want that to count as processed.
        let timeout = self.request_timeout;
        self.change(|core, now| core.abandon(now + timeout, now));
    }
}
