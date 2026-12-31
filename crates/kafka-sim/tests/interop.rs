//! Our clients together with the Java client of Apache Kafka and with librdkafka, on Apache Kafka and on Redpanda
//! (K-19). The other clients run in containers of their own, see `dev/interop`. Run with `--features containers`.
//!
//! A difference is a bug of ours unless it can be shown otherwise.

#![cfg(feature = "containers")]

#[path = "interop/groups.rs"]
mod groups;
#[path = "interop/harness.rs"]
mod harness;
#[path = "interop/offsets.rs"]
mod offsets;
#[path = "interop/records.rs"]
mod records;
