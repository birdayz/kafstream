//! Tests of the Java client, ported to Rust (K-19 in `docs/spec`). They come from Apache Kafka 4.1.1 and stay under its
//! license, see `LICENSE-kafka` and `NOTICE-kafka` at the root of the crate.
//!
//! Each test names what it comes from, and `dev/java-tests.py` shows what is left.

mod admin;
mod assignment;
mod assignor;
mod batch_end;
mod batch_init;
mod batch_offsets;
mod batch_produce;
mod network;
#[cfg(feature = "oidc")]
mod oidc;
mod sasl;
mod send;
mod ssl;
mod txn_offsets;
