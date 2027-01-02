//! Offsets and records of partitions, and which of their replicas leads.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use kafka_protocol::messages::delete_records_request::{
    DeleteRecordsPartition, DeleteRecordsTopic,
};
use kafka_protocol::messages::elect_leaders_request::TopicPartitions;
use kafka_protocol::messages::list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
use kafka_protocol::messages::{
    BrokerId, DeleteRecordsRequest, ElectLeadersRequest, ListOffsetsRequest, ListOffsetsResponse,
};

use super::driver::{Node, Reply, Route};
use super::run::{Api, Call, Sent, start};
use super::{Admin, Results, by_topic, check, invalid_partition, missing, split, topic_name};
use crate::conn::Conn;
use crate::fetcher::IsolationLevel;
use crate::{Error, Result, TopicPartition};

/// Which offset of a partition is asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OffsetSpec {
    Earliest,
    Latest,
    /// The record with the highest timestamp. Kafka 3.0.
    MaxTimestamp,
    /// The first that the broker has on its disks, with tiered storage. Kafka 3.4.
    EarliestLocal,
    /// The last that is in the tiered storage. Kafka 3.5.
    LatestTiered,
    /// First offset pending upload to remote storage, or -1 without tiered storage. Kafka 4.4.
    EarliestPendingUpload,
    /// The first with this timestamp or a later one, in milliseconds.
    Timestamp(i64),
}

impl OffsetSpec {
    fn wire(self) -> i64 {
        match self {
            OffsetSpec::Latest => -1,
            OffsetSpec::Earliest => -2,
            OffsetSpec::MaxTimestamp => -3,
            OffsetSpec::EarliestLocal => -4,
            OffsetSpec::LatestTiered => -5,
            OffsetSpec::EarliestPendingUpload => -6,
            OffsetSpec::Timestamp(t) => t,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ListOffsetsOptions {
    /// With `ReadCommitted`, the latest offset is where the first open transaction begins.
    pub isolation_level: IsolationLevel,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ListedOffset {
    /// -1 if there is no record for a timestamp.
    pub offset: i64,
    pub timestamp: i64,
    /// Raw broker value, absent before v4 or when the broker reports −1.
    pub leader_epoch: Option<i32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ElectionType {
    /// The first of the replicas, if it is in sync.
    Preferred,
    /// Any replica, if none that is in sync is there. Records can be lost.
    Unclean,
}

struct ListOffsets {
    /// What the broker may take to answer: as in Java, the time of the whole call.
    call_timeout: Duration,
    specs: BTreeMap<TopicPartition, i64>,
    isolation: IsolationLevel,
}

impl Api for ListOffsets {
    type Key = TopicPartition;
    type Value = ListedOffset;
    type Response = ListOffsetsResponse;

    fn route(&self, key: &TopicPartition) -> Route {
        Route::Leader(key.clone())
    }

    fn send(
        &mut self,
        conn: &Conn,
        _: Node,
        keys: &[TopicPartition],
        timeout: Duration,
    ) -> Result<Sent<TopicPartition, ListOffsetsResponse>> {
        let times = keys.iter().map(|k| self.specs[k]);
        let allowed =
            crate::offsets::versions(self.isolation == IsolationLevel::ReadCommitted, times);
        let (_, answer) = start(conn, allowed, timeout, |version| {
            let of_keys = keys.iter().map(|k| (k, self.specs[k]));
            let topics = by_topic(of_keys).into_iter().map(|(topic, partitions)| {
                let partitions = partitions.into_iter().map(|(p, spec)| {
                    ListOffsetsPartition::default()
                        .with_partition_index(p)
                        .with_timestamp(spec)
                });
                ListOffsetsTopic::default()
                    .with_name(topic_name(topic))
                    .with_partitions(partitions.collect())
            });
            let request = ListOffsetsRequest::default()
                .with_replica_id(BrokerId(-1))
                .with_isolation_level(self.isolation as i8)
                .with_topics(topics.collect());
            match version >= 10 {
                true => request.with_timeout_ms(self.call_timeout.as_millis() as i32),
                false => request,
            }
        })?;
        Ok((keys.to_vec(), answer))
    }

    fn receive(
        &mut self,
        _: Node,
        keys: &[TopicPartition],
        response: ListOffsetsResponse,
    ) -> Result<Reply<TopicPartition, ListedOffset>> {
        let answers = response.topics.iter().flat_map(|t| {
            t.partitions.iter().map(|p| {
                let offset = ListedOffset {
                    offset: p.offset,
                    timestamp: p.timestamp,
                    leader_epoch: (p.leader_epoch != -1).then_some(p.leader_epoch),
                };
                let key = (t.name.0.to_string(), p.partition_index);
                (key, p.error_code, offset)
            })
        });
        Ok(of_leaders("ListOffsets", keys, answers, |error| {
            use kafka_protocol::error::ResponseError::*;
            matches!(error.code(), Some(LeaderNotAvailable | NotLeaderOrFollower))
        }))
    }

    fn unsupported(
        &mut self,
        keys: &[TopicPartition],
        error: Error,
    ) -> Reply<TopicPartition, ListedOffset> {
        // Only those that ask for the highest timestamp fail, and the others go again with an older version.
        let max: Vec<_> = keys.iter().filter(|k| self.specs[*k] == -3).collect();
        let more = !max.is_empty();
        let failing = if more { max } else { keys.iter().collect() };
        Reply {
            done: failing
                .into_iter()
                .map(|k| (k.clone(), Err(error.clone())))
                .collect(),
            more,
            ..Default::default()
        }
    }

    fn tolerate_unknown_topics(&self) -> bool {
        false
    }
}

/// The answers of the leader of partitions, for the requests that go there.
fn of_leaders<V>(
    context: &'static str,
    keys: &[TopicPartition],
    answers: impl Iterator<Item = (TopicPartition, i16, V)>,
    remap: impl Fn(&Error) -> bool,
) -> Reply<TopicPartition, V> {
    let mut reply = Reply::default();
    let mut open: BTreeSet<&TopicPartition> = keys.iter().collect();
    for (key, code, value) in answers {
        if !open.remove(&key) {
            continue;
        }
        match check(context, code, None) {
            Ok(()) => reply.done.push((key, Ok(value))),
            Err(e) if remap(&e) => reply.unmap.push(key),
            Err(e) if e.is_retriable() => {}
            Err(e) => reply.done.push((key, Err(e))),
        }
    }
    // A leader that has moved need not say anything about the others.
    if reply.unmap.is_empty() {
        let open = open.into_iter().map(|k| (k.clone(), Err(missing(context))));
        reply.done.extend(open);
    }
    reply
}

impl Admin {
    pub async fn list_offsets(
        &self,
        partitions: impl IntoIterator<Item = (TopicPartition, OffsetSpec)>,
    ) -> Result<Results<TopicPartition, ListedOffset>> {
        self.list_offsets_with(partitions, Default::default()).await
    }

    pub async fn list_offsets_with(
        &self,
        partitions: impl IntoIterator<Item = (TopicPartition, OffsetSpec)>,
        options: ListOffsetsOptions,
    ) -> Result<Results<TopicPartition, ListedOffset>> {
        let specs: BTreeMap<TopicPartition, i64> =
            partitions.into_iter().map(|(p, s)| (p, s.wire())).collect();
        let (keys, invalid) = split(specs.keys().cloned(), invalid_partition);
        let call = ListOffsets {
            call_timeout: self.call_timeout(),
            specs,
            isolation: options.isolation_level,
        };
        let mut results = self
            .run_with_limit(call, keys, self.partition_retries)
            .await;
        results.extend(invalid.into_iter().map(|(k, e)| (k, Err(e))));
        Ok(results)
    }

    /// Deletes the records before these offsets, or all of them for -1. The result is the new start of each partition.
    pub async fn delete_records(
        &self,
        before: impl IntoIterator<Item = (TopicPartition, i64)>,
    ) -> Result<Results<TopicPartition, i64>> {
        let before: BTreeMap<_, _> = before.into_iter().collect();
        let (keys, invalid) = split(before.keys().cloned(), invalid_partition);
        let call_timeout = self.call_timeout();
        let call = Call::new(
            |key: &TopicPartition| Route::Leader(key.clone()),
            0..=2,
            |keys: &[TopicPartition], _, _| {
                let of_keys = keys.iter().map(|k| (k, before[k]));
                let topics = by_topic(of_keys).into_iter().map(|(topic, partitions)| {
                    let partitions = partitions.into_iter().map(|(p, offset)| {
                        DeleteRecordsPartition::default()
                            .with_partition_index(p)
                            .with_offset(offset)
                    });
                    DeleteRecordsTopic::default()
                        .with_name(topic_name(topic))
                        .with_partitions(partitions.collect())
                });
                DeleteRecordsRequest::default()
                    .with_topics(topics.collect())
                    .with_timeout_ms(call_timeout.as_millis() as i32)
            },
            |_, keys: &[TopicPartition], response| {
                let answers = response.topics.iter().flat_map(|t| {
                    t.partitions.iter().map(|p| {
                        let key = (t.name.0.to_string(), p.partition_index);
                        (key, p.error_code, p.low_watermark)
                    })
                });
                Ok(of_leaders(
                    "DeleteRecords",
                    keys,
                    answers,
                    Error::is_stale_metadata,
                ))
            },
        );
        let mut results = self
            .run_with_limit(call, keys, self.partition_retries)
            .await;
        results.extend(invalid.into_iter().map(|(k, e)| (k, Err(e))));
        Ok(results)
    }

    /// Elects leaders for these partitions, or for all of them.
    pub async fn elect_leaders(
        &self,
        election: ElectionType,
        partitions: Option<Vec<TopicPartition>>,
    ) -> Result<Results<TopicPartition, ()>> {
        let topics = partitions.map(|partitions| {
            let topics = by_topic(partitions.iter().map(|p| (p, ()))).into_iter();
            let topics = topics.map(|(topic, ps)| {
                TopicPartitions::default()
                    .with_topic(topic_name(topic))
                    .with_partitions(ps.into_iter().map(|(p, ())| p).collect())
            });
            topics.collect::<Vec<_>>()
        });
        let unclean = election == ElectionType::Unclean;
        self.one(
            Route::Controller,
            i16::from(unclean)..=2,
            |version, timeout| {
                let request = ElectLeadersRequest::default()
                    .with_topic_partitions(topics.clone())
                    .with_timeout_ms(timeout.as_millis() as i32);
                match version {
                    0 => request,
                    _ => request.with_election_type(i8::from(unclean)),
                }
            },
            |response| {
                if let Err(e) = check("ElectLeaders", response.error_code, None) {
                    return Ok(Err(e));
                }
                let results = response.replica_election_results.iter().flat_map(|t| {
                    t.partition_result.iter().map(|p| {
                        let message = p.error_message.as_ref();
                        let result = check("ElectLeaders", p.error_code, message);
                        ((t.topic.0.to_string(), p.partition_id), result)
                    })
                });
                Ok(Ok(results.collect()))
            },
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use kafka_protocol::error::ResponseError;

    use super::*;

    #[test]
    fn a_leader_that_has_moved_is_looked_up_again() {
        let keys = [
            ("a".to_string(), 0),
            ("a".to_string(), 1),
            ("a".to_string(), 2),
        ];
        let code = |e: ResponseError| e.code();
        let answers = [
            (keys[0].clone(), code(ResponseError::NotLeaderOrFollower), 0),
            (keys[1].clone(), code(ResponseError::RequestTimedOut), 0),
        ];
        let reply = of_leaders("test", &keys, answers.into_iter(), Error::is_stale_metadata);
        assert_eq!(reply.unmap, [keys[0].clone()]);
        assert!(reply.done.is_empty());
    }
}
