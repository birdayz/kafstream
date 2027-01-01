//! A simulated world for kafstream applications: `docs/spec/13-simulation.md`.

pub mod app;
pub mod clock;
mod early;
mod iceberg;
mod joins;
pub mod objects;
mod outside;
pub mod registry;
pub mod run;
mod sales;
mod sink;
mod ticks;
mod windows;

use std::sync::Arc;

pub use clock::Clocks;
pub use kafka_sim::{Cluster, Host, Raw, Sim, host, kafka, network, sim};

/// A Kafka cluster that checks what the application `app` commits.
pub fn cluster(sim: Arc<Sim>) -> Arc<Cluster> {
    Cluster::start_watched(sim, Some(Arc::new(ticks::Histories::default())))
}
