//! Kafka client for kstreams-rs, built on the `kafka-protocol` message definitions.
//!
//! Not supported yet: TLS, SASL, message formats before v2.

pub mod client;
pub mod compression;
pub mod conn;
mod error;
pub mod fetcher;
pub mod group;
pub mod group_balancer;
pub mod partitioner;
pub mod producer;
pub mod records;

pub use client::Client;
pub use error::{Error, Result};
