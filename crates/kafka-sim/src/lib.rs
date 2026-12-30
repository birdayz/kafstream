//! A Kafka cluster in simulated time: `docs/spec/13-simulation.md`.
//!
//! It speaks the real protocol on simulated connections. Everything that chance decides comes from one seed.

pub mod conformance;
pub mod host;
pub mod kafka;
pub mod network;
pub mod sim;

pub use host::Host;
pub use kafka::{Cluster, Era, Raw, SaslConfig};
pub use sim::Sim;
