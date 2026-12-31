//! A Kafka cluster in simulated time: `docs/spec/13-simulation.md`.
//!
//! It speaks the real protocol on simulated connections. Everything that chance decides comes from one seed.

pub mod check;
#[cfg(feature = "containers")]
pub mod compare;
pub mod conformance;
pub mod faults;
pub mod history;
pub mod host;
pub mod kafka;
pub mod network;
pub mod requests;
pub mod run;
pub mod shrink;
pub mod sim;
pub mod tls;
pub mod workload;

pub use host::Host;
pub use kafka::{Cluster, Era, Raw, SaslConfig};
pub use sim::Sim;
