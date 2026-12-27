//! A simulated world for kstreams applications: `docs/spec/13-simulation.md`.

pub mod app;
pub mod conformance;
pub mod host;
mod iceberg;
mod joins;
pub mod kafka;
pub mod network;
pub mod objects;
pub mod run;
pub mod sim;
mod sink;
mod ticks;
mod windows;

pub use host::Host;
pub use kafka::Cluster;
pub use sim::Sim;
