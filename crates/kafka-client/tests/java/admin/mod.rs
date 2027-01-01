//! The admin client. Java: `KafkaAdminClientTest` and the tests of its handlers, with [`mock::Mock`] for `MockClient`.

mod groups;
pub(super) mod mock;
mod offsets;
mod others;
mod rest;
mod share;
mod topics;

use std::collections::BTreeMap;

use kafka_client::admin::Results;
use kafka_client::{Error, TopicPartition};
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::TopicName;
use kafka_protocol::protocol::StrBytes;

fn str_bytes(s: &str) -> StrBytes {
    StrBytes::from_string(s.to_string())
}

fn topic(s: &str) -> TopicName {
    TopicName(str_bytes(s))
}

fn tp(topic: &str, partition: i32) -> TopicPartition {
    (topic.to_string(), partition)
}

fn code(error: ResponseError) -> i16 {
    error.code()
}

/// Each key with `None` for success, or with the error of the broker that it failed with.
fn outcomes<K: Ord + Clone, V>(results: &Results<K, V>) -> BTreeMap<K, Option<ResponseError>> {
    let of = |r: &Result<V, Error>| match r {
        Ok(_) => None,
        Err(e) => Some(e.code().unwrap_or_else(|| panic!("not from a broker: {e}"))),
    };
    results.iter().map(|(k, r)| (k.clone(), of(r))).collect()
}
