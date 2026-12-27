//! Kafka client for kstreams-rs, built on the `kafka-protocol` message definitions.
//!
//! Not supported: message formats before v2.

// The order of a hash map is different in each run, so nothing may depend on it (V-10).
#![warn(clippy::iter_over_hash_type)]

pub mod client;
pub mod compression;
pub mod conn;
mod error;
pub mod fetcher;
pub mod group;
#[expect(
    clippy::iter_over_hash_type,
    reason = "ported, and not used in the simulation"
)]
pub mod group_balancer;
pub mod network;
pub mod partitioner;
pub mod producer;
pub mod records;
pub mod security;

pub use client::Client;
pub use error::{Error, Result};
pub use security::{Login, Security, Tls};
