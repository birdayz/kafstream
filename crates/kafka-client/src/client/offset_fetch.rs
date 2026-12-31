//! OffsetFetchResponse.group in the Java client. Before v8 the request names the only group.

use std::collections::BTreeMap;

use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::offset_fetch_response::{
    OffsetFetchResponseGroup, OffsetFetchResponsePartitions, OffsetFetchResponseTopics,
};
use kafka_protocol::messages::{GroupId, OffsetFetchResponse};

use crate::{Error, Result};

pub(crate) fn group(
    version: i16,
    response: OffsetFetchResponse,
    id: GroupId,
) -> Result<OffsetFetchResponseGroup> {
    groups(version, response, &id)?
        .remove(&id)
        .ok_or_else(|| Error::protocol(format!("OffsetFetch: missing group {}", id.0)))
}

pub(crate) fn groups(
    version: i16,
    response: OffsetFetchResponse,
    single: &GroupId,
) -> Result<BTreeMap<GroupId, OffsetFetchResponseGroup>> {
    if version >= 8 {
        let mut by_id = BTreeMap::new();
        for group in response.groups {
            if let Some(old) = by_id.insert(group.group_id.clone(), group) {
                return Err(Error::protocol(format!(
                    "OffsetFetch: duplicate group {}",
                    old.group_id.0
                )));
            }
        }
        return Ok(by_id);
    }

    let error = if version < 2 {
        first_group_error(&response)
    } else {
        response.error_code
    };
    let mut group = OffsetFetchResponseGroup::default()
        .with_group_id(single.clone())
        .with_error_code(error);
    if error == 0 {
        group.topics = response
            .topics
            .into_iter()
            .map(|t| {
                let partitions = t.partitions.into_iter().map(|p| {
                    OffsetFetchResponsePartitions::default()
                        .with_partition_index(p.partition_index)
                        .with_committed_offset(p.committed_offset)
                        .with_committed_leader_epoch(p.committed_leader_epoch)
                        .with_metadata(p.metadata)
                        .with_error_code(p.error_code)
                });
                OffsetFetchResponseTopics::default()
                    .with_name(t.name)
                    .with_partitions(partitions.collect())
            })
            .collect();
    }
    Ok(BTreeMap::from([(single.clone(), group)]))
}

/// Version 1 has no group error field. Only two errors are local to the partition.
fn first_group_error(response: &OffsetFetchResponse) -> i16 {
    use ResponseError::*;
    for p in response.topics.iter().flat_map(|t| &t.partitions) {
        match ResponseError::try_from_code(p.error_code) {
            None | Some(UnknownTopicOrPartition | TopicAuthorizationFailed) => {}
            Some(Unknown(_)) => return UnknownServerError.code(),
            Some(error) => return error.code(),
        }
    }
    0
}
