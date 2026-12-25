//! Kafka client for kstreams-rs, built on the `kafka-protocol` message definitions.
//!
//! So far this holds only the parts that need no network: record batch compression, partitioners
//! and consumer group balancers.

pub mod compression;
pub mod group_balancer;
pub mod partitioner;
