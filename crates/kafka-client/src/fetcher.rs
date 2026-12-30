//! Fetches many partitions with few requests and hands each partition its own stream.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicI32, Ordering::Relaxed};
use std::time::Duration;

use bytes::Bytes;
use futures::future::BoxFuture;
use futures::stream::{FuturesUnordered, StreamExt};
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
use kafka_protocol::messages::fetch_response::PartitionData;
use kafka_protocol::messages::{BrokerId, FetchRequest, FetchResponse};
use tokio::sync::{Notify, mpsc, watch};
use tokio::time::Instant;

use crate::client::{Client, Lane, request_timeout, topic_name};
use crate::error::check;
use crate::records::{self, Batch};
use crate::{Error, Result};

/// Parallel fetches per broker. While one waits for new data on idle partitions, the other keeps busy
/// partitions going.
const LANES: u8 = 2;
const ERROR_BACKOFF: Duration = Duration::from_millis(100);

#[derive(Debug, Clone)]
pub struct FetchConfig {
    pub max_wait: Duration,
    pub max_bytes: i32,
    pub partition_max_bytes: i32,
    /// Fetched chunks per partition that may wait for the consumer.
    pub buffered: usize,
    pub read_committed: bool,
}

impl Default for FetchConfig {
    fn default() -> Self {
        FetchConfig {
            max_wait: Duration::from_millis(250),
            max_bytes: 32 << 20,
            partition_max_bytes: 1 << 20,
            buffered: 2,
            read_committed: true,
        }
    }
}

/// Bytes for a partition, and for all of them together.
type Limits = (AtomicI32, AtomicI32);

/// What one fetch returned for a partition. Not decoded yet, so that this work happens in the
/// consumer's task.
pub struct Fetched {
    records: Bytes,
    /// `Some` when reading committed data only.
    aborted: Option<Vec<(i64, i64)>>,
    pub next_offset: i64,
    /// End of the partition at the time of the fetch.
    pub end_offset: i64,
}

impl Fetched {
    /// Everything, with the markers that end transactions, see [`Batch::marker`].
    pub fn with_markers(&self) -> Result<Vec<Batch>> {
        records::batches(self.records.clone())
    }

    /// Everything, with what has become of it. If it was not fetched with `read_committed`, all data counts as committed.
    pub fn fates(&self) -> Result<Vec<(Batch, records::Fate)>> {
        let aborted = self.aborted.as_deref().unwrap_or_default();
        records::fates(records::batches(self.records.clone())?, aborted)
    }

    pub fn batches(&self) -> Result<Vec<Batch>> {
        let batches = records::batches(self.records.clone())?;
        match &self.aborted {
            Some(aborted) => records::committed(batches, aborted),
            None => Ok(batches.into_iter().filter(|b| !b.is_control()).collect()),
        }
    }
}

type Key = (Arc<str>, i32);

enum Command {
    Add(Key, Part),
    Remove(Key, u64),
}

struct Part {
    id: u64,
    offset: i64,
    tx: mpsc::Sender<Result<Fetched>>,
    /// The offset at which the last answer had nothing.
    dry: watch::Sender<i64>,
    fetching: bool,
    not_before: Option<Instant>,
    /// Partitions that were served longest ago go first.
    served: u64,
}

pub struct Fetcher {
    commands: mpsc::UnboundedSender<Command>,
    wake: Arc<Notify>,
    buffered: usize,
    limits: Arc<Limits>,
    next_id: std::sync::atomic::AtomicU64,
}

/// Data of one partition, in order. Dropping it ends the subscription.
pub struct PartitionStream {
    key: Key,
    id: u64,
    rx: mpsc::Receiver<Result<Fetched>>,
    dry: watch::Receiver<i64>,
    commands: mpsc::UnboundedSender<Command>,
    wake: Arc<Notify>,
}

impl PartitionStream {
    pub async fn recv(&mut self) -> Result<Fetched> {
        let item = self.rx.recv().await;
        self.wake.notify_one();
        item.unwrap_or(Err(Error::Closed))
    }

    /// Like `recv`, but does not wait for something that is not there yet: `None` means that the broker has been asked
    /// for `offset`, and had nothing. That has to be the offset where the last chunk ended.
    pub async fn recv_now(&mut self, offset: i64) -> Option<Result<Fetched>> {
        let item = tokio::select! {
            biased;
            item = self.rx.recv() => item,
            Ok(_) = self.dry.wait_for(|dry| *dry == offset) => return None,
        };
        self.wake.notify_one();
        Some(item.unwrap_or(Err(Error::Closed)))
    }

    /// Like `recv`, but `None` each time that the broker answers that there is nothing. While it cannot be reached, this
    /// waits: that it says nothing does not mean that nothing is there.
    pub async fn recv_or_nothing(&mut self) -> Option<Result<Fetched>> {
        let item = tokio::select! {
            biased;
            item = self.rx.recv() => item,
            Ok(()) = self.dry.changed() => return None,
        };
        self.wake.notify_one();
        Some(item.unwrap_or(Err(Error::Closed)))
    }

    /// Only what has arrived already.
    pub fn try_recv(&mut self) -> Option<Result<Fetched>> {
        let item = match self.rx.try_recv() {
            Ok(item) => item,
            Err(mpsc::error::TryRecvError::Empty) => return None,
            Err(mpsc::error::TryRecvError::Disconnected) => Err(Error::Closed),
        };
        self.wake.notify_one();
        Some(item)
    }
}

impl Drop for PartitionStream {
    fn drop(&mut self) {
        let _ = self
            .commands
            .send(Command::Remove(self.key.clone(), self.id));
    }
}

impl Fetcher {
    /// From the next request on, `partition_max_bytes` and `max_bytes`.
    pub fn limit(&self, partition: i32, all: i32) {
        self.limits.0.store(partition, Relaxed);
        self.limits.1.store(all, Relaxed);
    }

    pub fn new(client: Client, config: FetchConfig) -> Self {
        let limits = Arc::new((
            AtomicI32::new(config.partition_max_bytes),
            AtomicI32::new(config.max_bytes),
        ));
        let (commands, rx) = mpsc::unbounded_channel();
        let wake = Arc::new(Notify::new());
        let buffered = config.buffered;
        tokio::spawn(run(client, config, limits.clone(), rx, wake.clone()));
        Fetcher {
            commands,
            wake,
            buffered,
            limits,
            next_id: Default::default(),
        }
    }

    pub fn subscribe(&self, topic: &str, partition: i32, offset: i64) -> PartitionStream {
        let key: Key = (topic.into(), partition);
        let id = self
            .next_id
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let (tx, rx) = mpsc::channel(self.buffered);
        let (dry, is_dry) = watch::channel(-1);
        let part = Part {
            id,
            offset,
            tx,
            dry,
            fetching: false,
            not_before: None,
            served: 0,
        };
        // If the fetcher is gone, `recv` reports it.
        let _ = self.commands.send(Command::Add(key.clone(), part));
        PartitionStream {
            key,
            id,
            rx,
            dry: is_dry,
            commands: self.commands.clone(),
            wake: self.wake.clone(),
        }
    }
}

struct Done {
    broker: i32,
    lane: u8,
    parts: Vec<(Key, u64)>,
    result: Result<FetchResponse>,
}

async fn run(
    client: Client,
    config: FetchConfig,
    limits: Arc<Limits>,
    mut commands: mpsc::UnboundedReceiver<Command>,
    wake: Arc<Notify>,
) {
    let mut parts: BTreeMap<Key, Part> = BTreeMap::new();
    let mut busy: HashSet<(i32, u8)> = HashSet::new();
    let mut fetches: FuturesUnordered<BoxFuture<'static, Done>> = FuturesUnordered::new();
    let mut tick = 0;
    loop {
        let retry_at = start_fetches(
            &client,
            &config,
            &limits,
            &mut parts,
            &mut busy,
            &mut fetches,
        )
        .await;
        let retry = async {
            match retry_at {
                Some(at) => tokio::time::sleep_until(at).await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            command = commands.recv() => match command {
                None => return,
                Some(Command::Add(key, part)) => drop(parts.insert(key, part)),
                Some(Command::Remove(key, id)) => {
                    if parts.get(&key).is_some_and(|p| p.id == id) {
                        parts.remove(&key);
                    }
                }
            },
            Some(done) = fetches.next() => {
                tick += 1;
                busy.remove(&(done.broker, done.lane));
                finish(&client, &config, &mut parts, done, tick).await;
            }
            () = wake.notified() => {}
            () = retry => {}
        }
    }
}

/// Starts a fetch on every idle lane that has partitions with room for more data. Returns when to look
/// again for partitions that are waiting after an error.
async fn start_fetches(
    client: &Client,
    config: &FetchConfig,
    limits: &Limits,
    parts: &mut BTreeMap<Key, Part>,
    busy: &mut HashSet<(i32, u8)>,
    fetches: &mut FuturesUnordered<BoxFuture<'static, Done>>,
) -> Option<Instant> {
    let now = Instant::now();
    let mut retry_at: Option<Instant> = None;
    let mut ready: BTreeMap<i32, Vec<Key>> = BTreeMap::new();
    for (key, part) in parts.iter_mut() {
        if part.fetching || part.tx.capacity() == 0 {
            continue;
        }
        if part.not_before.is_none_or(|t| t <= now) {
            match client.leader(&key.0, key.1).await {
                Ok(leader) => {
                    ready.entry(leader).or_default().push(key.clone());
                    continue;
                }
                Err(e) => {
                    tracing::debug!("no leader for {}/{}: {e}", key.0, key.1);
                    part.not_before = Some(now + ERROR_BACKOFF);
                }
            }
        }
        retry_at = retry_at.min(part.not_before).or(part.not_before);
    }
    for (broker, mut keys) in ready {
        let Some(lane) = (0..LANES).find(|l| !busy.contains(&(broker, *l))) else {
            continue;
        };
        keys.sort_by_key(|k| parts[k].served);
        let mut topics: BTreeMap<Arc<str>, Vec<FetchPartition>> = BTreeMap::new();
        let mut started = Vec::with_capacity(keys.len());
        for key in keys {
            let part = parts.get_mut(&key).expect("key comes from the map");
            part.fetching = true;
            topics.entry(key.0.clone()).or_default().push(
                FetchPartition::default()
                    .with_partition(key.1)
                    .with_current_leader_epoch(-1)
                    .with_fetch_offset(part.offset)
                    .with_partition_max_bytes(limits.0.load(Relaxed)),
            );
            started.push((key, part.id));
        }
        let topics = topics
            .into_iter()
            .map(|(t, ps)| {
                FetchTopic::default()
                    .with_topic(topic_name(&t))
                    .with_partitions(ps)
            })
            .collect();
        let req = FetchRequest::default()
            .with_replica_id(BrokerId(-1))
            .with_max_wait_ms(config.max_wait.as_millis() as i32)
            .with_min_bytes(1)
            .with_max_bytes(limits.1.load(Relaxed))
            .with_isolation_level(config.read_committed as i8)
            .with_session_epoch(-1)
            .with_topics(topics);
        busy.insert((broker, lane));
        let client = client.clone();
        let timeout = config.max_wait + Duration::from_secs(30);
        fetches.push(Box::pin(async move {
            let result = async {
                let conn = client.conn(broker, Lane::Fetch(lane)).await?;
                let resp = request_timeout(&conn, &req, 11, timeout).await?;
                check("Fetch", resp.error_code)?;
                Ok(resp)
            }
            .await;
            Done {
                broker,
                lane,
                parts: started,
                result,
            }
        }));
    }
    retry_at
}

async fn finish(
    client: &Client,
    config: &FetchConfig,
    parts: &mut BTreeMap<Key, Part>,
    done: Done,
    tick: u64,
) {
    let mut data: HashMap<Key, PartitionData> = HashMap::new();
    let mut stale: BTreeSet<Arc<str>> = BTreeSet::new();
    match done.result {
        Ok(resp) => {
            for t in resp.responses {
                let topic: Arc<str> = t.topic.0.as_str().into();
                for p in t.partitions {
                    data.insert((topic.clone(), p.partition_index), p);
                }
            }
        }
        Err(e) => {
            tracing::warn!("fetch from broker {} failed: {e}", done.broker);
            stale.extend(done.parts.iter().map(|(k, _)| k.0.clone()));
        }
    }
    for (key, id) in done.parts {
        // The partition may have been removed, or removed and added again, in the meantime.
        let Some(part) = parts.get_mut(&key).filter(|p| p.id == id) else {
            continue;
        };
        part.fetching = false;
        part.not_before = None;
        let Some(p) = data.remove(&key) else {
            part.not_before = Some(Instant::now() + ERROR_BACKOFF);
            continue;
        };
        if let Err(e) = check("Fetch", p.error_code) {
            if e.is_retriable() && e.code() != Some(ResponseError::OffsetOutOfRange) {
                stale.insert(key.0.clone());
                part.not_before = Some(Instant::now() + ERROR_BACKOFF);
            } else {
                let _ = part.tx.try_send(Err(e));
                parts.remove(&key);
            }
            continue;
        }
        let records = p.records.unwrap_or_default();
        let next_offset = match records::checked_next_offset(&records) {
            Ok(Some(offset)) => offset,
            Ok(None) => {
                part.dry.send_replace(part.offset);
                continue;
            }
            Err(e) => {
                let _ = part.tx.try_send(Err(e));
                parts.remove(&key);
                continue;
            }
        };
        part.offset = next_offset;
        part.served = tick;
        let fetched = Fetched {
            records,
            aborted: config.read_committed.then(|| {
                let aborted = p.aborted_transactions.unwrap_or_default();
                aborted
                    .iter()
                    .map(|a| (a.producer_id.0, a.first_offset))
                    .collect()
            }),
            next_offset,
            end_offset: match config.read_committed {
                true => p.last_stable_offset,
                false => p.high_watermark,
            },
        };
        // There is room: only this task sends, and it checked before the fetch.
        let _ = part.tx.try_send(Ok(fetched));
    }
    if !stale.is_empty() {
        let topics: Vec<&str> = stale.iter().map(|t| &**t).collect();
        if let Err(e) = client.refresh_metadata(&topics).await {
            tracing::warn!("metadata refresh failed: {e}");
        }
    }
}
