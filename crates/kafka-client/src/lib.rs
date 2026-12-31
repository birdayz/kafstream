//! Kafka client for kstreams-rs, built on the `kafka-protocol` message definitions.
//!
//! Reads message formats v0, v1 and v2. Writes v2.

// The order of a hash map is different in each run, so nothing may depend on it (V-10).
#![warn(clippy::iter_over_hash_type)]

pub mod admin;
pub mod assignor;
mod backoff;
pub mod client;
pub mod compression;
mod config;
pub mod conn;
pub mod consumer;
mod dial;
mod error;
pub mod fetcher;
pub mod group;
#[expect(
    clippy::iter_over_hash_type,
    reason = "ported, and not used in the simulation"
)]
pub mod group_balancer;
pub mod metadata;
pub mod network;
pub mod offsets;
mod pace;
pub mod partitioner;
mod produce_body;
pub mod producer;
pub mod records;
pub mod security;
pub mod send;
pub mod settings;

pub use assignor::TopicPartition;
pub use client::Client;
pub use config::{ClientConfig, Recovery};
pub use consumer::{Consumer, ConsumerConfig, OffsetAndMetadata};
pub use error::{Error, Result, check, check_with};
pub use security::{Login, Security, Tls};
