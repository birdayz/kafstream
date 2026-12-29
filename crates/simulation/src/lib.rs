//! A simulated world for kstreams applications: `docs/spec/13-simulation.md`.

pub mod app;
pub mod conformance;
mod early;
pub mod host;
mod iceberg;
mod joins;
pub mod kafka;
pub mod network;
pub mod objects;
mod outside;
pub mod registry;
pub mod run;
mod sales;
pub mod sim;
mod sink;
mod ticks;
mod windows;

pub use host::Host;
pub use kafka::{Cluster, Raw};
pub use sim::Sim;
