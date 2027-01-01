//! Finds offsets by time, and the first and the last ones. `OffsetFetcher` in Java.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use futures::stream::{FuturesUnordered, StreamExt};
use kafka_protocol::error::ResponseError as E;
use kafka_protocol::messages::list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
use kafka_protocol::messages::{BrokerId, ListOffsetsRequest, ListOffsetsResponse};
use tokio::time::Instant;

use crate::client::{Client, Interest, Lane, To, topic_name};
use crate::fetcher::IsolationLevel;
use crate::metadata::Metadata;
use crate::{Error, Result};

/// Which offset of a partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OffsetSpec {
    /// The first record that is still there.
    Earliest,
    /// The end: where the next record comes, or the first open transaction with [`IsolationLevel::ReadCommitted`].
    Latest,
    /// The first record that is not older, in milliseconds since 1970.
    Timestamp(i64),
}

impl OffsetSpec {
    fn timestamp(self) -> i64 {
        match self {
            OffsetSpec::Earliest => -2,
            OffsetSpec::Latest => -1,
            OffsetSpec::Timestamp(ms) => ms,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FoundOffset {
    pub offset: i64,
    /// Of the record, if one was looked for by its time.
    pub timestamp: Option<i64>,
    /// Of the leader that has written the record, if it is known.
    pub leader_epoch: Option<i32>,
}

type Key = (Arc<str>, i32);

/// What is found already, and what is not.
struct Search {
    left: BTreeMap<Key, OffsetSpec>,
    found: BTreeMap<Key, FoundOffset>,
    isolation: IsolationLevel,
}

/// Partitions that are asked for in a request, with the epoch of the leader.
type Asked = Vec<(Key, OffsetSpec, Option<i32>)>;

impl Search {
    fn new(wanted: &[(&str, i32, OffsetSpec)], isolation: IsolationLevel) -> Self {
        let left = wanted
            .iter()
            .map(|(t, p, spec)| ((Arc::from(*t), *p), *spec));
        Search {
            left: left.collect(),
            found: BTreeMap::new(),
            isolation,
        }
    }

    /// What to ask each leader. Partitions without one have to wait for new metadata.
    fn by_leader(&self, metadata: &Metadata) -> BTreeMap<i32, Asked> {
        let mut leaders: BTreeMap<i32, Asked> = BTreeMap::new();
        for (key, spec) in &self.left {
            if let Some(p) = metadata.partition(&key.0, key.1)
                && let Some(leader) = p.leader
            {
                let asked = leaders.entry(leader).or_default();
                asked.push((key.clone(), *spec, p.epoch));
            }
        }
        leaders
    }

    /// Takes what is good. The rest is asked again.
    fn answer(&mut self, resp: ListOffsetsResponse) -> Result<()> {
        let mut denied = None;
        for t in resp.topics {
            let topic: Arc<str> = t.name.0.as_str().into();
            for p in t.partitions {
                let key = (topic.clone(), p.partition_index);
                match E::try_from_code(p.error_code) {
                    None => {
                        if self.left.remove(&key).is_some() && p.offset >= 0 {
                            let found = FoundOffset {
                                offset: p.offset,
                                timestamp: Some(p.timestamp).filter(|t| *t >= 0),
                                leader_epoch: Some(p.leader_epoch).filter(|e| *e >= 0),
                            };
                            self.found.insert(key, found);
                        }
                    }
                    // Messages from before 0.10 have no time.
                    Some(E::UnsupportedForMessageFormat) => drop(self.left.remove(&key)),
                    Some(e @ E::TopicAuthorizationFailed) => denied = Some(e),
                    Some(
                        e @ (E::NotLeaderOrFollower
                        | E::ReplicaNotAvailable
                        | E::KafkaStorageError
                        | E::OffsetNotAvailable
                        | E::LeaderNotAvailable
                        | E::FencedLeaderEpoch
                        | E::UnknownLeaderEpoch),
                    ) => tracing::debug!("no offset for {key:?} yet: {e:?}"),
                    Some(e) => tracing::warn!("no offset for {key:?} yet: {e:?}"),
                }
            }
        }
        match denied {
            Some(e) => Err(Error::broker("ListOffsets", e)),
            None => Ok(()),
        }
    }
}

pub(crate) const LATEST_VERSION: i16 = 11;

/// One ListOffsets version must cover every partition sent to this leader.
pub(crate) fn versions(
    read_committed: bool,
    timestamps: impl IntoIterator<Item = i64>,
) -> std::ops::RangeInclusive<i16> {
    let isolation = if read_committed { 2 } else { 1 };
    let minimum = timestamps
        .into_iter()
        .map(|t| match t {
            -6 => 11, // Earliest pending upload.
            -5 => 9,  // Latest tiered.
            -4 => 8,  // Earliest local.
            -3 => 7,  // Maximum timestamp.
            _ => 1,
        })
        .fold(isolation, i16::max);
    minimum..=LATEST_VERSION
}

fn request(
    asked: &Asked,
    isolation: IsolationLevel,
    version: i16,
    timeout: Duration,
) -> ListOffsetsRequest {
    let mut topics: Vec<(Arc<str>, ListOffsetsTopic)> = Vec::new();
    for ((topic, p), spec, epoch) in asked {
        let mut partition = ListOffsetsPartition::default()
            .with_partition_index(*p)
            .with_timestamp(spec.timestamp());
        if version >= 4 {
            partition.current_leader_epoch = epoch.unwrap_or(-1);
        }
        match topics.last_mut() {
            Some((last, t)) if last == topic => t.partitions.push(partition),
            _ => {
                let t = ListOffsetsTopic::default()
                    .with_name(topic_name(topic))
                    .with_partitions(vec![partition]);
                topics.push((topic.clone(), t));
            }
        }
    }
    let mut request = ListOffsetsRequest::default()
        .with_replica_id(BrokerId(-1))
        .with_topics(topics.into_iter().map(|(_, t)| t).collect());
    if version >= 2 {
        request.isolation_level = isolation as i8;
    }
    if version >= 10 {
        request.timeout_ms = timeout.as_millis() as i32;
    }
    request
}

impl Client {
    /// Offsets of many partitions, with one request to each leader. What can be tried again is, until `timeout` is over
    /// (`default.api.timeout.ms` if there is none).
    ///
    /// A partition without such an offset is not in the result: no record is as new as that. With a timeout of zero, nothing is
    /// asked, as in Java.
    pub async fn offsets(
        &self,
        wanted: &[(&str, i32, OffsetSpec)],
        isolation: IsolationLevel,
        timeout: Option<Duration>,
    ) -> Result<BTreeMap<(Arc<str>, i32), FoundOffset>> {
        let mut search = Search::new(wanted, isolation);
        let timeout = timeout.unwrap_or(self.config().default_api_timeout);
        if search.left.is_empty() || timeout.is_zero() {
            return Ok(search.found);
        }
        let until = Instant::now() + timeout;
        let _follow = self.follow(Interest::topics(wanted.iter().map(|(t, ..)| t)));
        let mut why = Error::Timeout("offsets");
        match tokio::time::timeout_at(until, self.search(&mut search, &mut why)).await {
            Ok(result) => result.map(|()| search.found),
            Err(_) => Err(Error::GaveUp(Arc::new(why))),
        }
    }

    /// One attempt at one leader. The consumer handles retries so that the offsets
    /// we already have can be used without waiting for the others.
    pub(crate) async fn reset_offsets(
        &self,
        broker: i32,
        wanted: &[(&str, i32, OffsetSpec)],
        isolation: IsolationLevel,
        timeout: Duration,
    ) -> Result<BTreeMap<Key, FoundOffset>> {
        let mut search = Search::new(wanted, isolation);
        if let Some(asked) = search.by_leader(&self.metadata()).remove(&broker) {
            let ask = self.ask_for_offsets(broker, &asked, isolation);
            let result = tokio::time::timeout(timeout, ask)
                .await
                .unwrap_or(Err(Error::Timeout("offsets")));
            let response = result.inspect_err(|e| self.failed(To::Broker(broker), e))?;
            search.answer(response)?;
            self.offset_epochs(&search);
        }
        if !search.left.is_empty() {
            let topics: Vec<_> = search.left.keys().map(|(t, _)| &**t).collect();
            self.request_metadata(&topics);
        }
        Ok(search.found)
    }

    fn offset_epochs(&self, search: &Search) {
        for ((topic, p), found) in &search.found {
            if let Some(epoch) = found.leader_epoch {
                self.epoch_seen(topic, *p, epoch);
            }
        }
    }

    async fn search(&self, search: &mut Search, why: &mut Error) -> Result<()> {
        let isolation = search.isolation;
        for attempt in 0.. {
            let leaders = search.by_leader(&self.metadata());
            let mut asks: FuturesUnordered<_> = leaders
                .into_iter()
                .map(|(broker, asked)| async move {
                    (
                        broker,
                        self.ask_for_offsets(broker, &asked, isolation).await,
                    )
                })
                .collect();
            let mut retries = BTreeMap::new();
            // A terminal error ends the lookup even if other leaders have not answered.
            while let Some((broker, result)) = asks.next().await {
                match result {
                    Ok(resp) => search.answer(resp)?,
                    Err(e) if e.is_retriable() => {
                        retries.insert(broker, e);
                    }
                    Err(e) => return Err(e),
                }
            }
            // Retriable failures are handled in broker order once all replies are in.
            for (broker, e) in retries {
                self.failed(To::Broker(broker), &e);
                *why = e;
            }
            self.offset_epochs(search);
            if search.left.is_empty() {
                break;
            }
            let topics: std::collections::BTreeSet<&str> =
                search.left.keys().map(|(t, _)| &**t).collect();
            let topics: Vec<_> = topics.into_iter().collect();
            match self.update_metadata(&topics).await {
                Err(e) if !e.is_retriable() => return Err(e),
                Err(e) => *why = e,
                Ok(metadata) => {
                    let error = |t: &&str| metadata.topics.get(*t).and_then(|t| t.error);
                    let error = topics.iter().find_map(error);
                    if let Some(e) = error {
                        *why = Error::broker("Metadata", e);
                    }
                    if error == Some(E::TopicAuthorizationFailed) {
                        return Err(why.clone());
                    }
                }
            }
            tokio::time::sleep(self.retry_backoff(attempt)).await;
        }
        Ok(())
    }

    async fn ask_for_offsets(
        &self,
        broker: i32,
        asked: &Asked,
        isolation: IsolationLevel,
    ) -> Result<ListOffsetsResponse> {
        let conn = self.conn(broker, Lane::Control).await?;
        let times = asked.iter().map(|(_, spec, _)| spec.timestamp());
        let allowed = versions(isolation == IsolationLevel::ReadCommitted, times);
        let version = conn.version_in::<ListOffsetsRequest>(allowed)?;
        let timeout = self.config().request_timeout;
        let request = request(asked, isolation, version, timeout);
        conn.start(&request, version, timeout)?.recv().await
    }
}

#[cfg(test)]
mod tests {
    //! These come from Apache Kafka 4.1.1, see `LICENSE-kafka` and `NOTICE-kafka`.

    use kafka_protocol::messages::list_offsets_response::{
        ListOffsetsPartitionResponse, ListOffsetsTopicResponse,
    };

    use super::*;

    fn key(p: i32) -> Key {
        ("t".into(), p)
    }

    fn search(wanted: &[(i32, OffsetSpec)]) -> Search {
        Search {
            left: wanted.iter().map(|(p, spec)| (key(*p), *spec)).collect(),
            found: BTreeMap::new(),
            isolation: IsolationLevel::ReadUncommitted,
        }
    }

    fn part(p: i32, error: Option<E>, offset: i64) -> ListOffsetsPartitionResponse {
        ListOffsetsPartitionResponse::default()
            .with_partition_index(p)
            .with_error_code(error.map_or(0, |e| e.code()))
            .with_offset(offset)
            .with_timestamp(if offset < 0 { -1 } else { 1000 })
            .with_leader_epoch(3)
    }

    fn answer(parts: Vec<ListOffsetsPartitionResponse>) -> ListOffsetsResponse {
        let topic = ListOffsetsTopicResponse::default()
            .with_name(topic_name("t"))
            .with_partitions(parts);
        ListOffsetsResponse::default().with_topics(vec![topic])
    }

    /// Java: OffsetsRequestManagerTest.testListOffsetsRequest_Success, OffsetsRequestManagerTest.testListOffsetsRequestMultiplePartitions, OffsetFetcherTest.testBeginningOffsetsMultipleTopicPartitions, OffsetFetcherTest.testEndOffsetsMultipleTopicPartitions
    #[test]
    fn one_answer_can_have_all() {
        let mut s = search(&[(0, OffsetSpec::Earliest), (1, OffsetSpec::Latest)]);
        s.answer(answer(vec![part(0, None, 2), part(1, None, 4)]))
            .unwrap();
        assert!(s.left.is_empty());
        let offsets: Vec<_> = s.found.values().map(|f| f.offset).collect();
        assert_eq!(offsets, [2, 4]);
        let first = s.found[&key(0)];
        assert_eq!((first.timestamp, first.leader_epoch), (Some(1000), Some(3)));
    }

    /// Java: OffsetsRequestManagerTest.testListOffsetsRequestUnknownOffset, OffsetsRequestManagerTest.testRequestWithUnknownOffsetInResponseReturnsNullOffset, OffsetsRequestManagerTest.testRequestNotSupportedErrorReturnsNullOffset
    #[test]
    fn there_may_be_no_such_offset() {
        for error in [None, Some(E::UnsupportedForMessageFormat)] {
            let mut s = search(&[(0, OffsetSpec::Timestamp(5))]);
            s.answer(answer(vec![part(0, error, -1)])).unwrap();
            assert!(s.left.is_empty() && s.found.is_empty());
        }
    }

    /// Java: OffsetsRequestManagerTest.testRequestPartiallyFailsWithRetriableError_RetrySucceeds, OffsetsRequestManagerTest.testRequestFailsWithRetriableError_RetrySucceeds, OffsetFetcherTest.testFetchOffsetErrors, OffsetFetcherTest.testGetOffsetsForTimes, OffsetFetcherTest.testBatchedListOffsetsMetadataErrors, OffsetFetcherTest.testGetOffsetsFencedLeaderEpoch, OffsetFetcherTest.testGetOffsetsUnknownLeaderEpoch
    #[test]
    fn only_what_failed_is_asked_again() {
        let errors = [
            E::NotLeaderOrFollower,
            E::ReplicaNotAvailable,
            E::KafkaStorageError,
            E::OffsetNotAvailable,
            E::LeaderNotAvailable,
            E::FencedLeaderEpoch,
            E::UnknownLeaderEpoch,
            E::UnknownTopicOrPartition,
            E::InvalidRequest,
            E::BrokerNotAvailable,
        ];
        for error in errors {
            let mut s = search(&[(0, OffsetSpec::Latest), (1, OffsetSpec::Latest)]);
            s.answer(answer(vec![part(0, None, 4), part(1, Some(error), -1)]))
                .unwrap();
            assert_eq!(s.left.keys().collect::<Vec<_>>(), [&key(1)]);
            s.answer(answer(vec![part(1, None, 5)])).unwrap();
            assert!(s.left.is_empty());
            assert_eq!((s.found[&key(0)].offset, s.found[&key(1)].offset), (4, 5));
        }
    }

    /// Java: OffsetsRequestManagerTest.testRequestFailedResponse_NonRetriableAuthError
    #[test]
    fn without_the_right_to_read_there_is_an_error() {
        let mut s = search(&[(0, OffsetSpec::Latest)]);
        let denied = E::TopicAuthorizationFailed;
        let e = s.answer(answer(vec![part(0, Some(denied), -1)]));
        assert_eq!(e.unwrap_err().code(), Some(denied));
    }

    /// Java: OffsetFetcherTest.testGetOffsetsIncludesLeaderEpoch, OffsetFetcherTest.testListOffsetSendsReadCommitted, OffsetFetcherTest.testListOffsetSendsReadUncommitted, OffsetsRequestManagerTest.testRemoteListOffsetsRequestTimeoutMs, ListOffsetsRequestTest.testToListOffsetsTopics
    #[test]
    fn a_request_has_what_its_version_has() {
        let asked = vec![
            (key(0), OffsetSpec::Earliest, Some(99)),
            (key(1), OffsetSpec::Latest, None),
            (("u".into(), 0), OffsetSpec::Timestamp(7), Some(1)),
        ];
        let committed = IsolationLevel::ReadCommitted;
        let timeout = Duration::from_millis(1234);
        let r = request(&asked, committed, 10, timeout);
        assert_eq!(
            (r.isolation_level, r.timeout_ms, r.replica_id.0),
            (1, 1234, -1)
        );
        let all: Vec<_> = r
            .topics
            .iter()
            .flat_map(|t| {
                let of = |p: &ListOffsetsPartition| {
                    (p.partition_index, p.timestamp, p.current_leader_epoch)
                };
                t.partitions
                    .iter()
                    .map(move |p| (t.name.0.to_string(), of(p)))
            })
            .collect();
        assert_eq!(
            all,
            [
                ("t".to_string(), (0, -2, 99)),
                ("t".to_string(), (1, -1, -1)),
                ("u".to_string(), (0, 7, 1)),
            ]
        );
        assert_eq!(r.topics.len(), 2);
        let old = request(&asked, IsolationLevel::ReadUncommitted, 1, timeout);
        assert_eq!((old.isolation_level, old.timeout_ms), (0, 0));
        assert_eq!(old.topics[0].partitions[0].current_leader_epoch, -1);
    }

    /// Java: ListOffsetsRequestTest.testListOffsetsRequestOldestVersion
    #[test]
    fn old_brokers_do_not_know_what_is_committed() {
        assert_eq!(*versions(false, [-1]).start(), 1);
        assert_eq!(*versions(true, [-1]).start(), 2);
        assert_eq!(versions(true, [-1, -6, -5, 0]), 11..=11);
        assert_eq!(versions(false, [-3, -4, -5, -2]), 9..=11);
    }
}
