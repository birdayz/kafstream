//! Short forms for what this repository needs most.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::RangeInclusive;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::create_topics_request::{CreatableTopic, CreatableTopicConfig};
use kafka_protocol::messages::delete_topics_request::DeleteTopicState;
use kafka_protocol::messages::list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
use kafka_protocol::messages::offset_fetch_request::{
    OffsetFetchRequestGroup, OffsetFetchRequestTopic, OffsetFetchRequestTopics,
};
use kafka_protocol::messages::{
    CreateTopicsRequest, CreateTopicsResponse, DeleteTopicsRequest, DeleteTopicsResponse, GroupId,
    ListOffsetsRequest, ListOffsetsResponse, OffsetFetchRequest, OffsetFetchResponse,
};
use kafka_protocol::protocol::Request;

use super::{Client, Coordinator, Lane, To, str_bytes, topic_name};
use crate::conn::Conn;
use crate::error::{check, check_with};
use crate::{Error, Result};

pub const EARLIEST: i64 = -2;
pub const LATEST: i64 = -1;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommittedOffset {
    pub offset: i64,
    pub metadata: String,
}

impl Client {
    /// A connection to any broker that can be reached.
    pub async fn any_conn(&self) -> Result<std::sync::Arc<Conn>> {
        self.conn_to(To::Any, Lane::Control).await
    }

    /// Reloads brokers and the given topics.
    pub async fn refresh_metadata(&self, topics: &[&str]) -> Result<()> {
        self.update_metadata(topics).await.map(drop)
    }

    /// Leader from the cache, looked up if it is not known.
    pub async fn leader(&self, topic: &str, partition: i32) -> Result<i32> {
        Ok(self.inner().leader(topic, partition).await?.id)
    }

    /// Number of partitions, or `None` if the topic does not exist.
    pub async fn partition_count(&self, topic: &str) -> Result<Option<i32>> {
        let metadata = self.update_metadata(&[topic]).await?;
        let Some(topic) = metadata.topics.get(topic) else {
            return Ok(None);
        };
        match topic.error {
            None => Ok(Some(topic.partitions.len() as i32)),
            Some(ResponseError::UnknownTopicOrPartition) => Ok(None),
            Some(e) => Err(Error::broker("Metadata", e)),
        }
    }

    pub async fn coordinator(&self, kind: Coordinator, key: &str) -> Result<i32> {
        let node = retry(|| self.inner().coordinator(kind, key)).await?;
        Ok(node.id)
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
    ) -> Result<R::Response>
    where
        R::Response: 'static,
    {
        let lost = AtomicBool::new(false);
        let of = (kind, key, Lane::Control);
        self.coordinator_request_once(of, context, req, max_version, code, &lost)
            .await
    }

    /// The same for requests that must not have an effect later. Says in `lost` whether a copy may still be on its way.
    pub async fn coordinator_request_once<R: Request>(
        &self,
        of: (Coordinator, &str, Lane),
        context: &'static str,
        req: &R,
        max_version: i16,
        code: impl Fn(&R::Response) -> i16,
        lost: &AtomicBool,
    ) -> Result<R::Response>
    where
        R::Response: 'static,
    {
        self.coordinator_request_in(of, context, req, 0..=max_version, |_, r| code(r), lost)
            .await
    }

    /// Check the version range on the actual connection, including after a coordinator move.
    pub(crate) async fn coordinator_request_in<R: Request>(
        &self,
        (kind, key, lane): (Coordinator, &str, Lane),
        context: &'static str,
        req: &R,
        versions: RangeInclusive<i16>,
        code: impl Fn(i16, &R::Response) -> i16,
        lost: &AtomicBool,
    ) -> Result<R::Response>
    where
        R::Response: 'static,
    {
        retry(|| async {
            let result = async {
                let conn = self.conn_to(To::Coordinator(kind, key), lane).await?;
                let version = conn.version_in::<R>(versions.clone())?;
                let resp = conn
                    .start(req, version, self.config().request_timeout)?
                    .recv()
                    .await?;
                check(context, code(version, &resp))?;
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

    /// Offset for a timestamp, or for [`EARLIEST`] or [`LATEST`].
    pub async fn list_offset(
        &self,
        topic: &str,
        partition: i32,
        timestamp: i64,
        read_committed: bool,
    ) -> Result<i64> {
        let req = |_| {
            let epoch = self.metadata();
            let epoch = epoch.partition(topic, partition).and_then(|p| p.epoch);
            let partition = ListOffsetsPartition::default()
                .with_partition_index(partition)
                .with_current_leader_epoch(epoch.unwrap_or(-1))
                .with_timestamp(timestamp);
            ListOffsetsRequest::default()
                .with_replica_id((-1).into())
                .with_isolation_level(read_committed as i8)
                .with_timeout_ms(REQUEST_TIMEOUT.as_millis() as i32)
                .with_topics(vec![
                    ListOffsetsTopic::default()
                        .with_name(topic_name(topic))
                        .with_partitions(vec![partition]),
                ])
        };
        let first = |resp: &ListOffsetsResponse| {
            let p = resp.topics.first().and_then(|t| t.partitions.first());
            let p = p.ok_or_else(|| Error::protocol("empty ListOffsets response"))?;
            check("ListOffsets", p.error_code)?;
            Ok(p.offset)
        };
        let call = || {
            let call = self.call(To::Leader(topic, partition), req);
            call.versions(crate::offsets::versions(read_committed, [timestamp]))
                .check(move |resp| first(resp).map(drop))
                .once()
                .send()
        };
        first(&retry(call).await?)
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
                    .with_timeout_ms(REQUEST_TIMEOUT.as_millis() as i32)
                    .with_topics(topics);
                let result = async {
                    request(
                        &*self.conn(leader, Lane::Control).await?,
                        &req,
                        crate::offsets::LATEST_VERSION,
                    )
                    .await
                };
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
        let mut topics: BTreeMap<&str, Vec<i32>> = BTreeMap::new();
        for (t, p) in partitions.unwrap_or_default() {
            topics.entry(t).or_default().push(*p);
        }
        let req = |version| {
            let req = OffsetFetchRequest::default().with_require_stable(require_stable);
            if version >= 8 {
                let topics = topics.iter().map(|(t, ps)| {
                    OffsetFetchRequestTopics::default()
                        .with_name(topic_name(t))
                        .with_partition_indexes(ps.clone())
                });
                return req.with_groups(vec![
                    OffsetFetchRequestGroup::default()
                        .with_group_id(GroupId(str_bytes(group)))
                        .with_topics(partitions.map(|_| topics.collect())),
                ]);
            }
            let topics = topics.iter().map(|(t, ps)| {
                OffsetFetchRequestTopic::default()
                    .with_name(topic_name(t))
                    .with_partition_indexes(ps.clone())
            });
            req.with_group_id(GroupId(str_bytes(group)))
                .with_topics(partitions.map(|_| topics.collect()))
        };
        let oldest = if require_stable {
            7
        } else if partitions.is_none() {
            2
        } else {
            1
        };
        let offsets = |version, resp: OffsetFetchResponse| {
            let group = super::offset_fetch::group(version, resp, GroupId(str_bytes(group)))?;
            check("OffsetFetch", group.error_code)?;
            let mut out = BTreeMap::new();
            for topic in group.topics {
                for p in topic.partitions {
                    check("OffsetFetch", p.error_code)?;
                    if p.committed_offset >= 0 {
                        let offset = CommittedOffset {
                            offset: p.committed_offset,
                            metadata: p.metadata.map_or_else(String::new, |m| m.to_string()),
                        };
                        out.insert((topic.name.0.to_string(), p.partition_index), offset);
                    }
                }
            }
            Ok(out)
        };
        retry(|| {
            // From 10 on, topics have IDs instead of names.
            self.call(To::Coordinator(Coordinator::Group, group), req)
                .versions(oldest..=9)
                .once()
                .send_with(offsets)
        })
        .await
    }

    /// Topics are created and deleted by the controller. Newer clusters do not say which one it is, and all brokers pass it on.
    fn controller(&self) -> To<'static> {
        match self.metadata().controller {
            Some(_) => To::Controller,
            None => To::Any,
        }
    }

    /// Creates a topic. An existing topic is left as it is.
    pub async fn create_topic(
        &self,
        topic: &str,
        partitions: i32,
        replication: i16,
        config: &[(&str, &str)],
    ) -> Result<()> {
        let req = |_| {
            let configs = config.iter().map(|(k, v)| {
                CreatableTopicConfig::default()
                    .with_name(str_bytes(k))
                    .with_value(Some(str_bytes(v)))
            });
            CreateTopicsRequest::default()
                .with_timeout_ms(REQUEST_TIMEOUT.as_millis() as i32)
                .with_topics(vec![
                    CreatableTopic::default()
                        .with_name(topic_name(topic))
                        .with_num_partitions(partitions)
                        .with_replication_factor(replication)
                        .with_configs(configs.collect()),
                ])
        };
        let done = |resp: &CreateTopicsResponse| {
            resp.topics.iter().try_for_each(|t| {
                let why = t.error_message.as_deref();
                check_with("CreateTopics", t.error_code, why)
            })
        };
        let call = || self.call(self.controller(), req).check(done).once().send();
        match retry(call).await {
            Err(e) if e.code() == Some(ResponseError::TopicAlreadyExists) => {}
            r => drop(r?),
        }
        // Leaders are elected in the background, and Kafka names them before they accept anything (K-12).
        for p in 0..partitions {
            self.list_offset(topic, p, LATEST, false).await?;
        }
        Ok(())
    }

    pub async fn delete_topic(&self, topic: &str) -> Result<()> {
        let req = |version| {
            let req =
                DeleteTopicsRequest::default().with_timeout_ms(REQUEST_TIMEOUT.as_millis() as i32);
            match version {
                6.. => req.with_topics(vec![
                    DeleteTopicState::default().with_name(Some(topic_name(topic))),
                ]),
                _ => req.with_topic_names(vec![topic_name(topic)]),
            }
        };
        let done = |resp: &DeleteTopicsResponse| {
            resp.responses.iter().try_for_each(|t| {
                let why = t.error_message.as_deref();
                check_with("DeleteTopics", t.error_code, why)
            })
        };
        let call = || self.call(self.controller(), req).check(done).once().send();
        let result = retry(call).await;
        self.forget_leaders(topic);
        match result {
            Err(e) if e.code() == Some(ResponseError::UnknownTopicOrPartition) => Ok(()),
            r => r.map(drop),
        }
    }
}

/// Sends a request and waits for the response.
pub async fn request<R: Request>(conn: &Conn, req: &R, max_version: i16) -> Result<R::Response>
where
    R::Response: 'static,
{
    conn.send(req, max_version)?.recv().await
}

pub async fn request_timeout<R: Request>(
    conn: &Conn,
    req: &R,
    max_version: i16,
    timeout: Duration,
) -> Result<R::Response>
where
    R::Response: 'static,
{
    let version = conn.version_in::<R>(0..=max_version)?;
    conn.start(req, version, timeout)?.recv().await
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
