//! The messages of the consumer protocol: what a member sends with JoinGroup, and what it gets with SyncGroup. Both
//! start with a version. A newer one than we know is read as the newest one that we know, because new versions only
//! add fields at the end.
//!
//! One difference to Java: a negative length other than -1, and names that are not UTF-8, are errors here. Java takes
//! them for null and replaces the bytes. No client sends them.

use std::collections::{BTreeMap, HashMap};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use kafka_protocol::messages::{
    ConsumerProtocolAssignment, ConsumerProtocolSubscription, TopicName,
    consumer_protocol_assignment, consumer_protocol_subscription,
};
use kafka_protocol::protocol::{Decodable, Encodable, StrBytes};

use super::TopicPartition;
use crate::client::str_bytes;
use crate::{Error, Result};

/// The protocol type of consumer groups in JoinGroup.
pub const PROTOCOL_TYPE: &str = "consumer";

const NEWEST: i16 = 3;

/// What a member tells the leader of its group.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Subscription {
    pub topics: Vec<String>,
    /// What the assignor of the member has to say to that of the leader.
    pub user_data: Option<Bytes>,
    /// What the member has now. Since version 1.
    pub owned: Vec<TopicPartition>,
    /// In which generation of the group it got that. Since version 2.
    pub generation: Option<i32>,
    /// Since version 3.
    pub rack: Option<String>,
    /// `group.instance.id` of a static member. Not part of the message: the leader gets it with JoinGroup.
    pub instance_id: Option<String>,
}

/// What a member gets from the leader.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Assignment {
    pub partitions: Vec<TopicPartition>,
    pub user_data: Option<Bytes>,
}

fn known(version: i16) -> Result<i16> {
    if version < 0 {
        return Err(Error::protocol(format!(
            "unsupported consumer protocol version {version}"
        )));
    }
    Ok(version.min(NEWEST))
}

fn header(data: &mut Bytes) -> Result<i16> {
    if data.len() < 2 {
        return Err(Error::protocol(
            "consumer protocol message without a version",
        ));
    }
    known(data.get_i16())
}

fn message(version: i16, body: &impl Encodable) -> Result<Bytes> {
    let mut out = BytesMut::new();
    out.put_i16(version);
    body.encode(&mut out, version).map_err(Error::protocol)?;
    Ok(out.freeze())
}

/// Topics with their partitions, one entry for each run of the same topic.
fn runs<'a>(partitions: impl Iterator<Item = &'a TopicPartition>) -> Vec<(&'a str, Vec<i32>)> {
    let mut runs: Vec<(&str, Vec<i32>)> = Vec::new();
    for (topic, partition) in partitions {
        match runs.last_mut() {
            Some((last, list)) if last == topic => list.push(*partition),
            _ => runs.push((topic, vec![*partition])),
        }
    }
    runs
}

fn name(topic: &str) -> TopicName {
    TopicName(str_bytes(topic))
}

impl Subscription {
    /// In the newest version.
    pub fn encode(&self) -> Result<Bytes> {
        self.encode_version(NEWEST)
    }

    /// In an older version, which leaves out what that one does not have.
    pub fn encode_version(&self, version: i16) -> Result<Bytes> {
        let version = known(version)?;
        let mut topics: Vec<&str> = self.topics.iter().map(String::as_str).collect();
        topics.sort_unstable();
        let mut owned: Vec<&TopicPartition> = self.owned.iter().collect();
        owned.sort_unstable();
        let owned = runs(owned.into_iter())
            .into_iter()
            .map(|(topic, partitions)| {
                consumer_protocol_subscription::TopicPartition::default()
                    .with_topic(name(topic))
                    .with_partitions(partitions)
            })
            .collect();
        let body = ConsumerProtocolSubscription::default()
            .with_topics(topics.into_iter().map(str_bytes).collect())
            .with_user_data(self.user_data.clone())
            .with_owned_partitions(owned)
            .with_generation_id(self.generation.unwrap_or(-1))
            .with_rack_id(self.rack.as_deref().map(str_bytes));
        message(version, &body)
    }

    /// What comes after the fields that we know is ignored.
    pub fn decode(mut data: Bytes) -> Result<Self> {
        let version = header(&mut data)?;
        let body =
            ConsumerProtocolSubscription::decode(&mut data, version).map_err(Error::protocol)?;
        Ok(Self {
            topics: body.topics.iter().map(StrBytes::to_string).collect(),
            user_data: body.user_data,
            owned: body
                .owned_partitions
                .iter()
                .flat_map(|t| t.partitions.iter().map(|&p| (t.topic.0.to_string(), p)))
                .collect(),
            generation: (body.generation_id >= 0).then_some(body.generation_id),
            rack: body
                .rack_id
                .filter(|r| !r.is_empty())
                .map(|r| r.to_string()),
            instance_id: None,
        })
    }
}

impl Assignment {
    /// In the newest version.
    pub fn encode(&self) -> Result<Bytes> {
        self.encode_version(NEWEST)
    }

    pub fn encode_version(&self, version: i16) -> Result<Bytes> {
        let version = known(version)?;
        // Topics in the order in which they appear first.
        let mut topics: Vec<consumer_protocol_assignment::TopicPartition> = Vec::new();
        let mut at: HashMap<&str, usize> = HashMap::new();
        for (topic, partition) in &self.partitions {
            let i = *at.entry(topic).or_insert_with(|| {
                topics.push(
                    consumer_protocol_assignment::TopicPartition::default().with_topic(name(topic)),
                );
                topics.len() - 1
            });
            topics[i].partitions.push(*partition);
        }
        let body = ConsumerProtocolAssignment::default()
            .with_assigned_partitions(topics)
            .with_user_data(self.user_data.clone());
        message(version, &body)
    }

    pub fn decode(mut data: Bytes) -> Result<Self> {
        let version = header(&mut data)?;
        let body =
            ConsumerProtocolAssignment::decode(&mut data, version).map_err(Error::protocol)?;
        Ok(Self {
            partitions: body
                .assigned_partitions
                .iter()
                .flat_map(|t| t.partitions.iter().map(|&p| (t.topic.0.to_string(), p)))
                .collect(),
            user_data: body.user_data,
        })
    }
}

/// The user data of `sticky`: what the member had, and since which generation. It is not a message of Kafka's
/// protocol files, so it is read and written here.
pub(super) fn sticky_user_data(owned: &[TopicPartition], generation: Option<i32>) -> Bytes {
    let mut topics: BTreeMap<&str, Vec<i32>> = BTreeMap::new();
    for (topic, partition) in owned {
        topics.entry(topic).or_default().push(*partition);
    }
    let mut out = BytesMut::new();
    out.put_i32(topics.len() as i32);
    for (topic, partitions) in topics {
        // A topic name has at most 249 bytes.
        out.put_i16(topic.len() as i16);
        out.put_slice(topic.as_bytes());
        out.put_i32(partitions.len() as i32);
        for partition in partitions {
            out.put_i32(partition);
        }
    }
    if let Some(generation) = generation {
        out.put_i32(generation);
    }
    out.freeze()
}

/// The first version of this data had no generation. Data that is neither counts as nothing owned, in generation -1.
pub(super) fn read_sticky_user_data(mut data: &[u8]) -> (Vec<TopicPartition>, Option<i32>) {
    match read_owned(&mut data) {
        Some(owned) => (owned, data.try_get_i32().ok()),
        None => (Vec::new(), Some(-1)),
    }
}

fn read_owned(data: &mut &[u8]) -> Option<Vec<TopicPartition>> {
    // Nothing takes less than a byte, so a length beyond the end is wrong.
    fn length(n: i64, data: &[u8]) -> Option<usize> {
        usize::try_from(n).ok().filter(|&n| n <= data.len())
    }
    let mut owned = Vec::new();
    let topics = data.try_get_i32().ok()?;
    for _ in 0..length(topics.into(), data)? {
        let n = data.try_get_i16().ok()?;
        let (topic, rest) = data.split_at(length(n.into(), data)?);
        *data = rest;
        let topic = String::from_utf8_lossy(topic);
        let partitions = data.try_get_i32().ok()?;
        for _ in 0..length(partitions.into(), data)? {
            owned.push((topic.to_string(), data.try_get_i32().ok()?));
        }
    }
    Some(owned)
}
