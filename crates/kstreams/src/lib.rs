//! Stream processing on Kafka, with state in object storage instead of changelog topics.
//!
//! A [`Topology`] describes what to do with the records of some topics. [`App`] runs it: tasks are
//! spread over all instances of the application, and each task commits its output, its input offsets
//! and its state together.

mod app;
mod assign;
pub mod layout;
pub mod meter;
mod output;
pub mod state;
mod store;
mod task;
mod topology;

pub use app::{App, Config, Histogram, Stats, StatsSnapshot, TaskId};
pub use kafka_client::records::Record;
pub use output::{Output, partition_for};
pub use store::{Slot, StateStore, Store};
pub use task::{CustomTask, failpoint};
pub use topology::{Emit, Processor, StoreInfo, Stream, SubTopology, Table, Topology, Work};

pub type Result<T, E = anyhow::Error> = std::result::Result<T, E>;
