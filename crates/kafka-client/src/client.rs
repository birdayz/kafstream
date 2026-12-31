//! Cluster metadata, connection pool and coordinator lookup.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::create_topics_request::{CreatableTopic, CreatableTopicConfig};
use kafka_protocol::messages::list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
use kafka_protocol::messages::metadata_request::MetadataRequestTopic;
use kafka_protocol::messages::offset_fetch_request::OffsetFetchRequestTopic;
use kafka_protocol::messages::{
    CreateTopicsRequest, DeleteTopicsRequest, FindCoordinatorRequest, GroupId, ListOffsetsRequest,
    MetadataRequest, OffsetFetchRequest, TopicName,
};
use kafka_protocol::protocol::{Decodable, HeaderVersion, Request, StrBytes};
use parking_lot::Mutex;

use crate::conn::{Conn, Reply};
use crate::error::check;
use crate::network::{Network, Tcp};
use crate::security::Security;
use crate::{Error, Result};

pub const EARLIEST: i64 = -2;
pub const LATEST: i64 = -1;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// Brokers answer the requests of a connection in order, so a long poll holds up everything behind
/// it. Each kind of traffic gets its own connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Lane {
    Control,
    Produce,
    Group,
    Fetch(u8),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Coordinator {
    Group,
    Transaction,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommittedOffset {
    pub offset: i64,
    pub metadata: String,
}

#[derive(Default)]
struct Metadata {
    brokers: BTreeMap<i32, String>,
    /// Leader of each partition, by partition index.
    leaders: HashMap<String, Vec<i32>>,
}

type Slot = Arc<tokio::sync::Mutex<Option<Arc<Conn>>>>;

struct Inner {
    seeds: Vec<String>,
    client_id: String,
    network: Arc<dyn Network>,
    security: Security,
    metadata: Mutex<Metadata>,
    conns: Mutex<HashMap<(String, Lane), Slot>>,
    coordinators: Mutex<HashMap<(Coordinator, String), i32>>,
}

#[derive(Clone)]
pub struct Client(Arc<Inner>);

/// These tasks must make progress even while their owners are not polled, but not outlive them.
pub(crate) struct AbortOnDrop(pub tokio::task::AbortHandle);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

pub(crate) fn str_bytes(s: &str) -> StrBytes {
    StrBytes::from_string(s.to_string())
}

pub(crate) fn topic_name(s: &str) -> TopicName {
    TopicName(str_bytes(s))
}

impl Client {
    /// `brokers` is a comma-separated list of `host:port`. The connections run on the current tokio
    /// runtime.
    pub async fn connect(brokers: &str, client_id: &str) -> Result<Self> {
        Self::connect_with(brokers, client_id, Security::default()).await
    }

    /// With TLS or a login.
    pub async fn connect_with(brokers: &str, client_id: &str, security: Security) -> Result<Self> {
        Self::connect_on(Arc::new(Tcp), brokers, client_id, security).await
    }

    /// The same with connections that are made by `network`.
    pub async fn connect_on(
        network: Arc<dyn Network>,
        brokers: &str,
        client_id: &str,
        security: Security,
    ) -> Result<Self> {
        let client = Client(Arc::new(Inner {
            seeds: brokers.split(',').map(|s| s.trim().to_string()).collect(),
            client_id: client_id.to_string(),
            network,
            security,
            metadata: Mutex::default(),
            conns: Mutex::default(),
            coordinators: Mutex::default(),
        }));
        client.refresh_metadata(&[]).await?;
        Ok(client)
    }

    async fn conn_to(&self, addr: &str, lane: Lane) -> Result<Arc<Conn>> {
        let slot = self
            .0
            .conns
            .lock()
            .entry((addr.to_string(), lane))
            .or_default()
            .clone();
        let is_open = |c: &&Arc<Conn>| c.is_usable();
        if let Ok(slot) = slot.try_lock()
            && let Some(conn) = slot.as_ref().filter(is_open)
        {
            return Ok(conn.clone());
        }
        // Not by the caller: nobody may poll it for a while, for example because it is one of several requests
        // and the others are not needed any more. Everybody else would wait for its lock (K-14).
        let (to, inner) = (addr.to_string(), self.0.clone());
        let connect = async move {
            let mut slot = slot.lock().await;
            if let Some(conn) = slot.as_ref().filter(is_open) {
                return Ok(conn.clone());
            }
            let conn =
                Conn::connect(&*inner.network, &to, &inner.client_id, &inner.security).await?;
            let conn = Arc::new(conn);
            *slot = Some(conn.clone());
            Ok(conn)
        };
        let connect = tokio::spawn(connect);
        let _guard = AbortOnDrop(connect.abort_handle());
        connect.await.map_err(Error::protocol)?
    }

    pub async fn conn(&self, broker: i32, lane: Lane) -> Result<Arc<Conn>> {
        let addr = self
            .0
            .metadata
            .lock()
            .brokers
            .get(&broker)
            .cloned()
            // It may just have left the cluster.
            .ok_or(Error::Broker {
                context: "unknown broker",
                error: ResponseError::LeaderNotAvailable,
            })?;
        self.conn_to(&addr, lane).await
    }

    /// A connection to any broker that can be reached.
    pub async fn any_conn(&self) -> Result<Arc<Conn>> {
        let mut addrs: Vec<String> = self.0.metadata.lock().brokers.values().cloned().collect();
        addrs.extend(self.0.seeds.iter().cloned());
        // Do not wait for one that is gone if there is a connection to another.
        let open = |addr: &String| {
            let conns = self.0.conns.lock();
            let slot = conns.get(&(addr.clone(), Lane::Control));
            let conn = slot.and_then(|s| s.try_lock().ok()?.clone());
            conn.is_some_and(|c| c.is_usable())
        };
        addrs.sort_by_cached_key(|addr| !open(addr));
        let mut last = Error::protocol("no brokers configured");
        for addr in addrs {
            match self.conn_to(&addr, Lane::Control).await {
                Ok(conn) => return Ok(conn),
                Err(e) => last = e,
            }
        }
        Err(last)
    }

    /// Reloads brokers and the given topics.
    pub async fn refresh_metadata(&self, topics: &[&str]) -> Result<()> {
        let topics = topics
            .iter()
            .map(|t| MetadataRequestTopic::default().with_name(Some(topic_name(t))))
            .collect();
        let req = MetadataRequest::default()
            .with_topics(Some(topics))
            .with_allow_auto_topic_creation(false);
        let resp = request(&*self.any_conn().await?, &req, 9).await?;
        let mut md = self.0.metadata.lock();
        md.brokers = resp
            .brokers
            .iter()
            .map(|b| (b.node_id.0, format!("{}:{}", b.host.as_str(), b.port)))
            .collect();
        for t in &resp.topics {
            let name = t.name.as_ref().map_or("", |n| n.0.as_str()).to_string();
            if t.error_code != 0 {
                md.leaders.remove(&name);
                continue;
            }
            let mut leaders = vec![-1; t.partitions.len()];
            for p in &t.partitions {
                if let Some(slot) = leaders.get_mut(p.partition_index as usize) {
                    *slot = p.leader_id.0;
                }
            }
            md.leaders.insert(name, leaders);
        }
        Ok(())
    }

    /// Leader from the cache, looked up if it is not known.
    pub async fn leader(&self, topic: &str, partition: i32) -> Result<i32> {
        for refresh in [false, true] {
            if refresh {
                self.refresh_metadata(&[topic]).await?;
            }
            let md = self.0.metadata.lock();
            if let Some(&leader) = md
                .leaders
                .get(topic)
                .and_then(|l| l.get(partition as usize))
                .filter(|l| **l >= 0)
            {
                return Ok(leader);
            }
        }
        Err(Error::Broker {
            context: "leader lookup",
            error: ResponseError::LeaderNotAvailable,
        })
    }

    /// Number of partitions, or `None` if the topic does not exist.
    pub async fn partition_count(&self, topic: &str) -> Result<Option<i32>> {
        self.refresh_metadata(&[topic]).await?;
        Ok(self
            .0
            .metadata
            .lock()
            .leaders
            .get(topic)
            .map(|l| l.len() as i32))
    }

    pub async fn coordinator(&self, kind: Coordinator, key: &str) -> Result<i32> {
        let cache_key = (kind, key.to_string());
        if let Some(&id) = self.0.coordinators.lock().get(&cache_key) {
            return Ok(id);
        }
        let req = FindCoordinatorRequest::default()
            .with_key(str_bytes(key))
            .with_key_type((kind == Coordinator::Transaction) as i8);
        let id = retry(|| async {
            let resp = request(&*self.any_conn().await?, &req, 3).await?;
            check("FindCoordinator", resp.error_code)?;
            Ok(resp.node_id.0)
        })
        .await?;
        if !self.0.metadata.lock().brokers.contains_key(&id) {
            self.refresh_metadata(&[]).await?;
        }
        self.0.coordinators.lock().insert(cache_key, id);
        Ok(id)
    }

    /// Sends a request to a coordinator. `code` reads the response's error code. Moved coordinators
    /// and other temporary errors are retried.
    pub async fn coordinator_request<R: Request>(
        &self,
        (kind, key): (Coordinator, &str),
        context: &'static str,
        req: &R,
        max_version: i16,
        code: impl Fn(&R::Response) -> i16,
    ) -> Result<R::Response> {
        let lost = AtomicBool::new(false);
        self.coordinator_request_once((kind, key), context, req, max_version, code, &lost)
            .await
    }

    /// The same for requests that must not have an effect later. Says in `lost` whether a copy may still be on its way.
    pub async fn coordinator_request_once<R: Request>(
        &self,
        (kind, key): (Coordinator, &str),
        context: &'static str,
        req: &R,
        max_version: i16,
        code: impl Fn(&R::Response) -> i16,
        lost: &AtomicBool,
    ) -> Result<R::Response> {
        retry(|| async {
            let result = async {
                let broker = self.coordinator(kind, key).await?;
                let conn = self.conn(broker, Lane::Control).await?;
                let resp = request(&conn, req, max_version).await?;
                check(context, code(&resp))?;
                Ok(resp)
            }
            .await;
            if let Err(Error::Io(_) | Error::Closed | Error::Timeout(_)) = &result {
                lost.store(true, Ordering::Relaxed);
            }
            if let Err(
                Error::Io(_)
                | Error::Closed
                | Error::Timeout(_)
                | Error::Broker {
                    error:
                        ResponseError::NotCoordinator
                        | ResponseError::CoordinatorNotAvailable
                        | ResponseError::LeaderNotAvailable,
                    ..
                },
            ) = &result
            {
                self.forget_coordinator(kind, key);
            }
            result
        })
        .await
    }

    /// The next one who needs the leader of a partition of this topic asks for it again (K-10).
    pub fn forget_leaders(&self, topic: &str) {
        self.0.metadata.lock().leaders.remove(topic);
    }

    pub fn forget_coordinator(&self, kind: Coordinator, key: &str) {
        self.0.coordinators.lock().remove(&(kind, key.to_string()));
    }

    /// Offset for a timestamp, or for [`EARLIEST`] or [`LATEST`].
    pub async fn list_offset(
        &self,
        topic: &str,
        partition: i32,
        timestamp: i64,
        read_committed: bool,
    ) -> Result<i64> {
        let req = ListOffsetsRequest::default()
            .with_replica_id((-1).into())
            .with_isolation_level(read_committed as i8)
            .with_topics(vec![
                ListOffsetsTopic::default()
                    .with_name(topic_name(topic))
                    .with_partitions(vec![
                        ListOffsetsPartition::default()
                            .with_partition_index(partition)
                            .with_timestamp(timestamp),
                    ]),
            ]);
        retry(|| async {
            let result = async {
                let leader = self.leader(topic, partition).await?;
                request(&*self.conn(leader, Lane::Control).await?, &req, 5).await
            };
            let resp = result.await.inspect_err(|_| self.forget_leaders(topic))?;
            let p = resp
                .topics
                .first()
                .and_then(|t| t.partitions.first())
                .ok_or_else(|| Error::protocol("empty ListOffsets response"))?;
            check("ListOffsets", p.error_code).inspect_err(|_| self.forget_leaders(topic))?;
            Ok(p.offset)
        })
        .await
    }

    /// High watermarks, including open transactions (T-3, T-4). One request per leader.
    pub async fn end_offsets(
        &self,
        partitions: &[(&str, i32)],
    ) -> Result<BTreeMap<(String, i32), i64>> {
        retry(|| async {
            let mut leaders: BTreeMap<i32, BTreeMap<&str, BTreeSet<i32>>> = BTreeMap::new();
            for &(topic, partition) in partitions {
                let leader = self.leader(topic, partition).await?;
                leaders
                    .entry(leader)
                    .or_default()
                    .entry(topic)
                    .or_default()
                    .insert(partition);
            }
            let mut ends = BTreeMap::new();
            for (leader, mut pending) in leaders {
                let topics = pending
                    .iter()
                    .map(|(topic, ps)| {
                        let partitions = ps
                            .iter()
                            .map(|&p| {
                                ListOffsetsPartition::default()
                                    .with_partition_index(p)
                                    .with_timestamp(LATEST)
                            })
                            .collect();
                        ListOffsetsTopic::default()
                            .with_name(topic_name(topic))
                            .with_partitions(partitions)
                    })
                    .collect();
                let req = ListOffsetsRequest::default()
                    .with_replica_id((-1).into())
                    .with_isolation_level(0)
                    .with_topics(topics);
                let result =
                    async { request(&*self.conn(leader, Lane::Control).await?, &req, 5).await };
                let resp = result.await.inspect_err(|_| {
                    for topic in pending.keys() {
                        self.forget_leaders(topic);
                    }
                })?;
                for t in resp.topics {
                    let topic = t.name.0.as_str();
                    for p in t.partitions {
                        check("ListOffsets", p.error_code)
                            .inspect_err(|_| self.forget_leaders(topic))?;
                        if p.offset < 0
                            || !pending
                                .get_mut(topic)
                                .is_some_and(|ps| ps.remove(&p.partition_index))
                        {
                            return Err(Error::protocol("invalid ListOffsets response"));
                        }
                        ends.insert((topic.to_string(), p.partition_index), p.offset);
                    }
                }
                if pending.values().any(|ps| !ps.is_empty()) {
                    return Err(Error::protocol("incomplete ListOffsets response"));
                }
            }
            Ok(ends)
        })
        .await
    }

    /// Committed offsets of a group. Waits for open transactions that contain offsets.
    pub async fn committed_offsets(
        &self,
        group: &str,
        partitions: &[(&str, i32)],
    ) -> Result<BTreeMap<(String, i32), CommittedOffset>> {
        self.fetch_offsets(group, Some(partitions), true).await
    }

    /// For time polling, not takeover: returns the last committed offsets and metadata
    /// without waiting for pending transactions (V-A8).
    pub async fn latest_committed_offsets(
        &self,
        group: &str,
        partitions: &[(&str, i32)],
    ) -> Result<BTreeMap<(String, i32), CommittedOffset>> {
        self.fetch_offsets(group, Some(partitions), false).await
    }

    /// The same for all partitions that the group has ever committed something for.
    pub async fn all_committed_offsets(
        &self,
        group: &str,
    ) -> Result<BTreeMap<(String, i32), CommittedOffset>> {
        self.fetch_offsets(group, None, false).await
    }

    async fn fetch_offsets(
        &self,
        group: &str,
        partitions: Option<&[(&str, i32)]>,
        require_stable: bool,
    ) -> Result<BTreeMap<(String, i32), CommittedOffset>> {
        let topics = partitions.map(|partitions| {
            let mut by_topic: BTreeMap<&str, Vec<i32>> = BTreeMap::new();
            for (t, p) in partitions {
                by_topic.entry(t).or_default().push(*p);
            }
            let topics = by_topic.into_iter().map(|(t, ps)| {
                OffsetFetchRequestTopic::default()
                    .with_name(topic_name(t))
                    .with_partition_indexes(ps)
            });
            topics.collect()
        });
        let req = OffsetFetchRequest::default()
            .with_group_id(GroupId(str_bytes(group)))
            .with_topics(topics)
            .with_require_stable(require_stable);
        let resp = self
            .coordinator_request((Coordinator::Group, group), "OffsetFetch", &req, 7, |r| {
                let mut parts = r.topics.iter().flat_map(|t| &t.partitions);
                match r.error_code {
                    0 => parts.find_map(|p| (p.error_code != 0).then_some(p.error_code)),
                    code => Some(code),
                }
                .unwrap_or(0)
            })
            .await?;
        let mut out = BTreeMap::new();
        for t in resp.topics {
            for p in t.partitions.iter().filter(|p| p.committed_offset >= 0) {
                out.insert(
                    (t.name.0.to_string(), p.partition_index),
                    CommittedOffset {
                        offset: p.committed_offset,
                        metadata: p.metadata.as_ref().map_or(String::new(), |m| m.to_string()),
                    },
                );
            }
        }
        Ok(out)
    }

    /// Creates a topic. An existing topic is left as it is.
    pub async fn create_topic(
        &self,
        topic: &str,
        partitions: i32,
        replication: i16,
        config: &[(&str, &str)],
    ) -> Result<()> {
        let configs = config
            .iter()
            .map(|(k, v)| {
                CreatableTopicConfig::default()
                    .with_name(str_bytes(k))
                    .with_value(Some(str_bytes(v)))
            })
            .collect();
        let req = CreateTopicsRequest::default()
            .with_timeout_ms(REQUEST_TIMEOUT.as_millis() as i32)
            .with_topics(vec![
                CreatableTopic::default()
                    .with_name(topic_name(topic))
                    .with_num_partitions(partitions)
                    .with_replication_factor(replication)
                    .with_configs(configs),
            ]);
        let resp = request(&*self.any_conn().await?, &req, 6).await?;
        for t in &resp.topics {
            match check("CreateTopics", t.error_code) {
                Err(e) if e.code() == Some(ResponseError::TopicAlreadyExists) => {}
                r => r?,
            }
        }
        // Leaders are elected in the background, and Kafka names them before they accept anything (K-12).
        for p in 0..partitions {
            self.list_offset(topic, p, LATEST, false).await?;
        }
        Ok(())
    }

    pub async fn delete_topic(&self, topic: &str) -> Result<()> {
        let req = DeleteTopicsRequest::default()
            .with_timeout_ms(REQUEST_TIMEOUT.as_millis() as i32)
            .with_topic_names(vec![topic_name(topic)]);
        let resp = request(&*self.any_conn().await?, &req, 4).await?;
        self.0.metadata.lock().leaders.remove(topic);
        for t in &resp.responses {
            match check("DeleteTopics", t.error_code) {
                Err(e) if e.code() == Some(ResponseError::UnknownTopicOrPartition) => {}
                r => r?,
            }
        }
        Ok(())
    }
}

/// Sends a request and waits for the response.
pub async fn request<R: Request>(conn: &Conn, req: &R, max_version: i16) -> Result<R::Response>
where
    R::Response: Decodable + HeaderVersion,
{
    request_timeout(conn, req, max_version, REQUEST_TIMEOUT).await
}

pub async fn request_timeout<R: Request>(
    conn: &Conn,
    req: &R,
    max_version: i16,
    timeout: Duration,
) -> Result<R::Response> {
    answer(conn, conn.send(req, max_version)?, timeout).await
}

/// Waits for a response. Without one, the connection is closed: what comes behind it would have to wait as well,
/// and nobody knows whether the broker is still there (K-11).
pub(crate) async fn answer<T: Decodable + HeaderVersion>(
    conn: &Conn,
    reply: Reply<T>,
    timeout: Duration,
) -> Result<T> {
    match tokio::time::timeout(timeout, reply.recv()).await {
        Ok(r) => r,
        Err(_) => {
            conn.close();
            Err(Error::Timeout("response"))
        }
    }
}

/// Retries temporary errors with backoff, for about 30 seconds.
pub async fn retry<T, F: Future<Output = Result<T>>>(mut f: impl FnMut() -> F) -> Result<T> {
    let deadline = tokio::time::Instant::now() + REQUEST_TIMEOUT;
    let mut backoff = Duration::from_millis(5);
    loop {
        match f().await {
            Err(e) if e.is_retriable() && tokio::time::Instant::now() < deadline => {
                tracing::debug!("retrying in {backoff:?}: {e}");
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_millis(500));
            }
            r => return r,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Nobody answers, and connections fail after a second.
    #[derive(Default)]
    struct Away(std::sync::atomic::AtomicUsize);

    impl Network for Away {
        fn connect<'a>(
            &'a self,
            _: &'a str,
        ) -> futures::future::BoxFuture<
            'a,
            std::io::Result<(crate::network::ReadHalf, crate::network::WriteHalf)>,
        > {
            Box::pin(async {
                self.0.fetch_add(1, Ordering::Relaxed);
                tokio::time::sleep(Duration::from_secs(1)).await;
                Err(std::io::ErrorKind::ConnectionRefused.into())
            })
        }
    }

    fn unavailable(network: Arc<Away>) -> Client {
        Client(Arc::new(Inner {
            seeds: vec!["a".into(), "b".into()],
            client_id: String::new(),
            network,
            security: Security::default(),
            metadata: Mutex::default(),
            conns: Mutex::default(),
            coordinators: Mutex::default(),
        }))
    }

    #[tokio::test(start_paused = true)]
    async fn abandoned_connections_do_not_start() {
        let away = Arc::<Away>::default();
        let client = unavailable(away.clone());
        let mut connects = [(); 2].map(|_| Box::pin(client.conn_to("a", Lane::Control)));
        for c in &mut connects {
            assert!(futures::poll!(c).is_pending());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(away.0.load(Ordering::Relaxed), 1);
        drop(connects);
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert_eq!(away.0.load(Ordering::Relaxed), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn dropping_the_last_subscription_stops_discovery() {
        let away = Arc::<Away>::default();
        let fetcher = crate::fetcher::Fetcher::new(unavailable(away.clone()), Default::default());
        let stream = fetcher.subscribe("topic", 0, 0);
        drop(fetcher);
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(away.0.load(Ordering::Relaxed), 1);
        drop(stream);
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert_eq!(away.0.load(Ordering::Relaxed), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_connection_does_not_depend_on_who_asked_first() {
        let client = unavailable(Arc::default());
        let mut first = Box::pin(client.conn_to("a", Lane::Control));
        assert!(futures::poll!(&mut first).is_pending());
        // From here on, nobody looks at the first one.
        let second = client.conn_to("a", Lane::Control);
        let second = tokio::time::timeout(Duration::from_secs(10), second).await;
        assert!(second.expect("it does not hang").is_err());
        assert!(first.await.is_err());
    }
}
