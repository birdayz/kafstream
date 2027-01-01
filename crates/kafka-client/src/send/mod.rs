//! A producer for single records: it chooses partitions, collects records in batches and sends these (K-23).
//!
//! What it does is decided by state machines that know neither the network nor a clock: [`sender`] for batches, and
//! [`transactions`]. One [`task`] for each producer runs them. The application only shares the [`queues`] with it, where
//! records are added without any other task.

mod batch;
mod compress;
mod config;
mod outcome;
mod partitioner;
mod queues;
mod sender;
mod sequences;
mod task;
#[cfg(test)]
mod tests;
mod topics;
mod transactions;

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::Ordering::{AcqRel, Acquire, Release};
use std::task::{Context, Poll};
use std::time::Duration;

use futures::FutureExt;
use futures::future::BoxFuture;
use kafka_protocol::error::ResponseError;
use parking_lot::Mutex;
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;

use self::batch::Row;
use self::outcome::{Outcome, Promise};
use self::partitioner::partition_for_key;
use self::queues::{Grant, Memory, Queues, Refusal, Topic, closed};
use self::task::{Command, Following, Task};
use crate::client::Client;
use crate::records::{Headers, HeadersRef};
use crate::{Error, Result};

pub use config::{Acks, ProducerConfig};
pub use outcome::{RecordMetadata, Sent};
pub use transactions::TransactionOffset;

/// A member of a consumer group, for offsets that are part of a transaction. With it, the broker refuses offsets of a
/// member that the group has replaced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupMetadata {
    pub group_id: String,
    /// -1 if it is not known.
    pub generation_id: i32,
    pub member_id: String,
    pub group_instance_id: Option<String>,
}

impl GroupMetadata {
    /// Only the name of the group, so the broker does not check the member.
    pub fn new(group_id: impl Into<String>) -> Self {
        GroupMetadata {
            group_id: group_id.into(),
            generation_id: -1,
            member_id: String::new(),
            group_instance_id: None,
        }
    }
}

/// A record that is to be sent. It only borrows, and [`Producer::send`] copies it into a batch.
#[derive(Debug, Clone, Copy)]
pub struct Record<'a> {
    topic: &'a str,
    partition: Option<i32>,
    timestamp: Option<i64>,
    key: Option<&'a [u8]>,
    value: Option<&'a [u8]>,
    headers: HeadersRef<'a>,
}

impl<'a> Record<'a> {
    /// Without a key and a value, and for any partition.
    pub fn new(topic: &'a str) -> Self {
        Record {
            topic,
            partition: None,
            timestamp: None,
            key: None,
            value: None,
            headers: HeadersRef::default(),
        }
    }

    /// Records with the same key go to the same partition, and stay in order.
    pub fn key(self, key: &'a (impl AsRef<[u8]> + ?Sized)) -> Self {
        let key = Some(key.as_ref());
        Record { key, ..self }
    }

    pub fn value(self, value: &'a (impl AsRef<[u8]> + ?Sized)) -> Self {
        let value = Some(value.as_ref());
        Record { value, ..self }
    }

    pub fn headers(self, headers: &'a Headers) -> Self {
        let headers = headers.as_ref();
        Record { headers, ..self }
    }

    /// Exactly this one, whatever the key says.
    pub fn partition(self, partition: i32) -> Self {
        let partition = Some(partition);
        Record { partition, ..self }
    }

    /// Milliseconds since 1970. Without it, this is the time of the call.
    pub fn timestamp(self, timestamp: i64) -> Self {
        let timestamp = Some(timestamp);
        Record { timestamp, ..self }
    }
}

/// Sends records. Clones are the same producer, and can be used from many tasks at once.
///
/// ```no_run
/// # async fn example(client: kafka_client::Client) -> kafka_client::Result<()> {
/// use kafka_client::send::{Producer, ProducerConfig, Record};
///
/// let producer = Producer::new(client, ProducerConfig::default())?;
/// let sent = producer.send(Record::new("orders").key("ann").value("tea")).await?;
/// let at = sent.await?;
/// println!("{} in partition {}", at.offset.unwrap_or(-1), at.partition);
/// # Ok(())
/// # }
/// ```
///
/// When the last clone is dropped, everything that was given to [`send`](Self::send) before is still sent, at most until
/// `delivery.timeout.ms` is over. The producer tries to end an open transaction, with at most
/// `transaction.timeout.ms` added to the delivery deadline. To wait with a caller-provided timeout,
/// use [`close`](Self::close).
#[derive(Clone)]
pub struct Producer(Arc<Handle>);

struct Handle {
    client: Client,
    queues: Arc<Queues>,
    commands: mpsc::UnboundedSender<Command>,
    following: Arc<Mutex<Following>>,
    finished: Promise,
}

impl Producer {
    /// Fails if the settings do not fit together. Does not wait for anything, but needs a tokio runtime.
    pub fn new(client: Client, config: ProducerConfig) -> Result<Self> {
        config.check(client.config())?;
        let queues = Arc::new(Queues::new(config, client.config(), client.random()));
        let (commands, rx) = mpsc::unbounded_channel();
        let following = Arc::new(Following::new(&client));
        let finished = Promise::default();
        let task = Task::new(
            client.clone(),
            queues.clone(),
            rx,
            following.clone(),
            finished.clone(),
        )?;
        tokio::spawn(task.run());
        Ok(Producer(Arc::new(Handle {
            client,
            queues,
            commands,
            following,
            finished,
        })))
    }

    /// Adds a record to a batch, and returns a future that says what has become of it. Records of one task for the same
    /// partition are written in the order of these calls.
    ///
    /// Waits if the topic is not known yet or if `buffer.memory` is full, at most for `max.block.ms`. If the caller stops
    /// waiting, the record is not sent.
    #[inline]
    pub fn send<'a>(&'a self, record: Record<'a>) -> Sending<'a> {
        Sending {
            producer: self,
            record,
            slow: None,
        }
    }

    // Always in line, because its result would otherwise be copied several times, which takes as long as everything else.
    #[inline(always)]
    fn append(
        &self,
        topic: &Topic,
        record: &Record<'_>,
        grant: &mut Option<Grant>,
    ) -> Result<Sent, Box<Refusal>> {
        let queues = &self.0.queues;
        let config = &queues.config;
        let partition = match (record.partition, record.key) {
            (Some(p), _) => Some(p as u32),
            (None, Some(key)) if !config.partitioner_ignore_keys => {
                Some(partition_for_key(key, topic.partitions.len().max(1)))
            }
            _ => None,
        };
        let row = Row {
            timestamp: record.timestamp.unwrap_or_else(|| self.0.client.now_ms()),
            key: record.key,
            value: record.value,
            headers: record.headers,
        };
        if row.timestamp < 0 {
            let e = format!("timestamp {} is negative", row.timestamp);
            return Err(Refusal::Error(Error::State(e)).into());
        }
        let size = row.upper_bound();
        let most = config.max_request_size.min(queues.memory.total());
        if size > most {
            let e = format!(
                "a record needs {size} bytes, and max.request.size and buffer.memory allow {most}"
            );
            return Err(Refusal::Error(Error::TooLarge(e)).into());
        }
        queues.append(topic, partition, &row, Instant::now, grant)
    }

    async fn send_slowly(&self, record: Record<'_>) -> Result<Sent> {
        let result = self.try_to_send(record).await;
        if let Err(e) = &result
            && !matches!(e, Error::State(_) | Error::Earlier(_))
        {
            // Without this record, a transaction must not be committed.
            let _ = self.0.commands.send(Command::Refused(e.clone()));
        }
        result
    }

    async fn try_to_send(&self, record: Record<'_>) -> Result<Sent> {
        if let Some(p) = record.partition.filter(|p| *p < 0) {
            return Err(Error::State(format!("partition {p} is negative")));
        }
        let queues = &self.0.queues;
        let start = Instant::now();
        let topic = self.wait_for(record.topic, record.partition, start).await?;
        let mut grant = None;
        loop {
            let refusal = match self.append(&topic, &record, &mut grant) {
                Ok(sent) => return Ok(sent),
                Err(refusal) => refusal,
            };
            let size = match *refusal {
                Refusal::Ended => return Err(transaction_ended()),
                Refusal::Error(e) => return Err(e),
                Refusal::Memory(size) => size,
            };
            let max_block = queues.config.max_block;
            let wait = Memory::get(&queues.memory, size, || queues.wake.notify_one());
            grant = match tokio::time::timeout_at(later(start, max_block), wait).await {
                Ok(grant) => Some(grant?),
                // It has waited for more than this record needs.
                Err(_) => Memory::try_get(&queues.memory, size),
            };
            if grant.is_none() {
                return Err(Error::Expired(format!(
                    "no memory for {size} bytes within {} ms (buffer.memory)",
                    max_block.as_millis()
                )));
            }
        }
    }

    /// Waits until the topic and the partition are known.
    async fn wait_for(
        &self,
        name: &str,
        partition: Option<i32>,
        start: Instant,
    ) -> Result<Arc<Topic>> {
        let Handle {
            client,
            queues,
            following,
            finished,
            ..
        } = &*self.0;
        let is_there = |topic: &Topic| match partition {
            None => topic.partitions.len() > 0,
            Some(p) => (p as u32) < topic.partitions.len(),
        };
        let cached = queues.topic(name);
        let expired = cached.is_some_and(|t| !t.metadata_known.load(Acquire));
        if !expired && let Some(topic) = cached.filter(|t| is_there(t)) {
            following.lock().using(&topic.name, start);
            return Ok(topic.clone());
        }
        if finished.get().is_some() {
            return Err(closed());
        }
        let name: Arc<str> = name.into();
        following.lock().using(&name, start);
        let mut last_error = None;
        let wait = async {
            let mut first = true;
            let mut now = client.metadata();
            loop {
                if !(first && expired)
                    && let Some(topic) = now.topics.get(&name)
                {
                    match topic.error {
                        Some(
                            e @ (ResponseError::InvalidTopicException
                            | ResponseError::TopicAuthorizationFailed),
                        ) => return Err(Error::broker("Metadata", e)),
                        e => last_error = e.map(|e| Error::broker("Metadata", e)),
                    }
                    let topic = queues.topic_or_new(&name);
                    task::update_topic(queues, topic, &now);
                    if is_there(topic) {
                        return Ok(topic.clone());
                    }
                    // It is too early to ask again.
                    tokio::time::sleep(client.retry_backoff(0)).await;
                }
                first = false;
                match client.update_metadata(&[&name]).await {
                    Ok(new) => now = new,
                    Err(e) if e.is_retriable() => {
                        last_error = Some(e);
                        tokio::time::sleep(client.retry_backoff(0)).await;
                    }
                    // Nobody can answer us, for example because the password is wrong.
                    Err(e) => return Err(e),
                }
            }
        };
        let wait = async {
            tokio::select! {
                biased;
                _ = finished.wait() => Err(closed()),
                topic = wait => topic,
            }
        };
        let max_block = queues.config.max_block;
        if let Ok(result) = tokio::time::timeout_at(later(start, max_block), wait).await {
            return result;
        }
        let what = match (partition, queues.topic(&name).map(|t| t.partitions.len())) {
            (Some(p), Some(n)) if n > 0 => {
                format!("partition {p} of topic {name}, which has {n} partitions,")
            }
            _ => format!("topic {name}"),
        };
        let why = last_error.map(|e| format!(": {e}")).unwrap_or_default();
        Err(Error::Expired(format!(
            "{what} is not in the metadata after {} ms{why}",
            max_block.as_millis()
        )))
    }

    /// The number of partitions of a topic. Waits like [`send`](Self::send) if it is not known.
    pub async fn partitions(&self, topic: &str) -> Result<i32> {
        let topic = self.wait_for(topic, None, Instant::now()).await?;
        Ok(topic.partitions.len() as i32)
    }

    /// Sends everything at once, without waiting for more records, and returns when all records that were given to
    /// [`send`](Self::send) before have a result. Their futures say what it is.
    pub async fn flush(&self) {
        struct Flushing<'a>(&'a Queues);
        impl Drop for Flushing<'_> {
            fn drop(&mut self) {
                self.0.flushing.fetch_sub(1, AcqRel);
            }
        }
        self.0.queues.flushing.fetch_add(1, Release);
        let _flushing = Flushing(&self.0.queues);
        let all: Vec<Arc<Outcome>> = self.ask(Command::Incomplete).await.unwrap_or_default();
        for outcome in all {
            outcome.finished().await;
        }
    }

    /// Tells the task to do something. It is done even if the caller does not wait for the result.
    async fn ask<T>(&self, command: impl FnOnce(oneshot::Sender<T>) -> Command) -> Result<T> {
        let (to, result) = oneshot::channel();
        let command = command(to);
        self.0.commands.send(command).map_err(|_| closed())?;
        result.await.map_err(|_| closed())
    }

    /// The same for something that takes more than a moment.
    async fn ask_and_wait(
        &self,
        what: &str,
        command: impl FnOnce(oneshot::Sender<Result<Promise>>) -> Command,
    ) -> Result<()> {
        self.ask_from(Instant::now(), what, command).await
    }

    async fn ask_from(
        &self,
        start: Instant,
        what: &str,
        command: impl FnOnce(oneshot::Sender<Result<Promise>>) -> Command,
    ) -> Result<()> {
        let max_block = self.0.queues.config.max_block;
        let result = self.ask(command).await??;
        match tokio::time::timeout_at(later(start, max_block), result.wait()).await {
            Ok(result) => result,
            Err(_) => Err(Error::Expired(format!(
                "{what} was not done within {} ms: call it again to wait longer",
                max_block.as_millis()
            ))),
        }
    }

    /// Takes over the `transactional.id`: an open transaction of another producer with this ID is aborted, and that one
    /// can write nothing more. Has to be called once, before the first transaction.
    pub async fn init_transactions(&self) -> Result<()> {
        self.ask_and_wait("init_transactions", Command::Initialize)
            .await
    }

    /// Begins a transaction. Everything that is sent until [`commit`](Self::commit) belongs to it.
    pub async fn begin(&self) -> Result<()> {
        self.ask(Command::Begin).await?
    }

    /// Commits these offsets as part of the transaction, for partitions that a consumer of this group has read. They are
    /// those of the next record to read. Looking up uncached topics and waiting for the commit
    /// share one `max.block.ms` deadline.
    pub async fn send_offsets<T: Into<Arc<str>>>(
        &self,
        offsets: impl IntoIterator<Item = ((T, i32), TransactionOffset)>,
        group: &GroupMetadata,
    ) -> Result<()> {
        if group.generation_id > 0 && group.member_id.is_empty() {
            return Err(Error::State("a generation without a member ID".into()));
        }
        let offsets = offsets
            .into_iter()
            .map(|((topic, p), o)| ((topic.into(), p), o));
        let (offsets, group): (transactions::Offsets, _) = (offsets.collect(), group.clone());
        if self.0.queues.config.transactional_id.is_none() {
            return Err(Error::State("this producer has no transactional.id".into()));
        }
        if offsets.is_empty() {
            if self.0.queues.memory.is_closed() {
                return Err(closed());
            }
            return Ok(());
        }
        let start = Instant::now();
        let transaction = self.0.queues.gate.pass()?;
        let client = &self.0.client;
        let topics: std::collections::BTreeSet<_> =
            offsets.keys().map(|(topic, _)| topic).collect();
        let known = client.metadata();
        let missing: Vec<_> = topics
            .iter()
            .filter(|name| !known.topics.contains_key(**name))
            .map(|name| name.as_ref())
            .collect();
        self.0.following.lock().using_offsets(&topics, start);
        if !missing.is_empty() {
            let deadline = later(start, self.0.queues.config.max_block);
            let refresh = async {
                for attempt in 0.. {
                    match client.update_metadata(&missing).await {
                        Err(e) if e.is_retriable() => {
                            tokio::time::sleep(client.retry_backoff(attempt)).await
                        }
                        result => return result,
                    }
                }
                unreachable!()
            };
            tokio::select! {
                biased;
                _ = self.0.finished.wait() => return Err(closed()),
                update = tokio::time::timeout_at(deadline, refresh) => {
                    update.map_err(|_| Error::Expired("waiting for offset topic metadata".into()))??;
                }
            }
        }
        let command = |to| Command::SendOffsets(transaction, offsets, group, to);
        self.ask_from(start, "send_offsets", command).await
    }

    /// Writes everything that belongs to the transaction, and commits it. If a record has failed, this fails as well, and
    /// [`abort`](Self::abort) is what comes next.
    pub async fn commit(&self) -> Result<()> {
        self.ask_and_wait("commit", Command::Commit).await
    }

    /// Aborts the transaction, also after an error. If this fails, the producer cannot be used any more, and a new one
    /// has to be made.
    pub async fn abort(&self) -> Result<()> {
        self.ask_and_wait("abort", Command::Abort).await
    }

    /// Resolves when the sender task stops. This does not start closing or keep the producer alive:
    /// the future can be kept across the last handle's drop. For delivery results use the individual
    /// records' futures.
    pub fn closed(&self) -> impl Future<Output = ()> + Send + 'static + use<> {
        let finished = self.0.finished.clone();
        async move {
            let _ = finished.wait().await;
        }
    }

    /// Takes no more records, and waits until those that are there are written, and the transaction has come to its end.
    /// After `timeout`, everything that is left fails.
    pub async fn close(&self, timeout: Duration) {
        let Handle {
            commands, finished, ..
        } = &*self.0;
        if !timeout.is_zero() {
            let _ = commands.send(Command::Close { by_force: false });
            if tokio::time::timeout_at(later(Instant::now(), timeout), finished.wait())
                .await
                .is_ok()
            {
                return;
            }
        }
        let _ = commands.send(Command::Close { by_force: true });
        let _ = finished.wait().await;
    }
}

/// The future of [`Producer::send`]. It is written by hand because the compiler would copy the record and the result more often,
/// and most of the time that is all there is to do.
#[must_use = "nothing is sent without waiting"]
pub struct Sending<'a> {
    producer: &'a Producer,
    record: Record<'a>,
    /// If it has to wait. That is rare, so it has memory of its own.
    slow: Option<BoxFuture<'a, Result<Sent>>>,
}

impl Future for Sending<'_> {
    type Output = Result<Sent>;

    #[inline]
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.slow.is_none()
            && let Some(topic) = self.producer.0.queues.topic(self.record.topic)
            && topic.metadata_known.load(Acquire)
        {
            match self.producer.append(topic, &self.record, &mut None) {
                Ok(sent) => return Poll::Ready(Ok(sent)),
                Err(refusal) if matches!(*refusal, Refusal::Ended) => {
                    return Poll::Ready(Err(transaction_ended()));
                }
                Err(_) => {}
            }
        }
        let (producer, record) = (self.producer, self.record);
        let slow = self
            .slow
            .get_or_insert_with(|| producer.send_slowly(record).boxed());
        slow.as_mut().poll(cx)
    }
}

fn transaction_ended() -> Error {
    Error::State("the transaction has ended or the producer was closed".into())
}

/// Some settings allow times that a clock cannot show.
fn later(from: Instant, by: Duration) -> Instant {
    let long = Duration::from_secs(86400 * 365);
    from.checked_add(by).unwrap_or(from + long)
}
