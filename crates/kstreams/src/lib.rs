//! Stream processing on Kafka, with state in object storage.
//!
//! If you know [`Iterator`], you know most of this library: a [`Stream`] has `filter`, `map` and
//! `flat_map`, with your own types. What is different: it never ends, it runs on many machines, and each
//! record counts exactly once.
//!
//! ```
//! use kstreams::{Json, Key, Topic, Topology};
//! use serde::{Deserialize, Serialize};
//!
//! #[derive(Json, Serialize, Deserialize)]
//! struct Order {
//!     customer: String,
//!     cents: u64,
//!     paid: bool,
//! }
//!
//! #[derive(Json, Serialize, Deserialize, Default, Debug, PartialEq)]
//! struct Totals {
//!     orders: u64,
//!     cents: u64,
//! }
//!
//! #[derive(Key, Debug, PartialEq)]
//! struct CustomerId(String);
//!
//! const ORDERS: Topic<(), Order> = Topic::new("orders");
//! const TOTALS: Topic<CustomerId, Totals> = Topic::new("totals");
//!
//! fn topology() -> Topology {
//!     let t = Topology::new("order-totals");
//!     t.stream(ORDERS)
//!         .filter(|o| o.paid)
//!         .key_by("by-customer", |o| CustomerId(o.customer.clone()))
//!         .aggregate("customers", |t: &mut Totals, o| {
//!             t.orders += 1;
//!             t.cents += o.cents;
//!         })
//!         .to(TOTALS);
//!     t
//! }
//!
//! // Tests need no Kafka.
//! use kstreams::testing::TestDriver;
//!
//! let mut app = TestDriver::new(topology());
//! for cents in [500, 700] {
//!     app.send(ORDERS, (), Order { customer: "alice".into(), cents, paid: true });
//! }
//! let alice = CustomerId("alice".into());
//! assert_eq!(app.received(TOTALS), [(alice, Totals { orders: 2, cents: 1200 })]);
//! ```
//!
//! In production, [`App`] runs the same topology until the process is asked to stop:
//!
//! ```no_run
//! # fn topology() -> kstreams::Topology { kstreams::Topology::new("x") }
//! use kstreams::{App, Config};
//!
//! #[tokio::main]
//! async fn main() -> kstreams::Result<()> {
//!     App::new(topology(), Config::new("localhost:9092", "s3://bucket/state")).run().await
//! }
//! ```
//!
//! # Good to know
//!
//! - **Names are only needed for what stays.** State and the topics in between have a name, because they
//!   outlive the process. You can change everything else at any time.
//! - **Only [`key_by`](Stream::key_by) moves records.** It is the only operator that changes keys, and it
//!   sends the records through a topic, so that all records of a key end up in the same task.
//! - **Topics have types.** Reading or writing a topic with other types does not compile.

// The order of a hash map is different in each run, so nothing may depend on it (V-10).
#![warn(clippy::iter_over_hash_type)]

// So that the derives work inside of this crate too.
extern crate self as kstreams;

mod app;
mod assign;
mod graph;
mod key;
pub mod layout;
pub mod meter;
mod output;
mod processor;
mod record;
mod registry;
mod sink;
mod split;
pub mod state;
mod store;
mod stream;
mod task;
pub mod testing;
mod topic;
mod topology;
mod value;
mod world;

pub use app::{App, Config, Histogram, Stats, StatsSnapshot, TaskId};
pub use key::{Key, KeySchema};
pub use kstreams_derive::{Json, Key, Split, Stores};
pub use processor::{Map, Processor, Stores};
pub use record::{Headers, Record, Timestamp};
pub use sink::{ExactlyOnceSink, SinkRecord, SinkTask, SinkWriter, Written};
pub use split::Split;
pub use state::SinkStorage;
pub use stream::{Context, State, Stream, Table};
pub use topic::{Store, Topic};
pub use topology::{OnError, Topology};
pub use value::{Value, ValueSchema};

/// For keys and values that are encoded by hand.
pub use bytes;

pub type Error = anyhow::Error;
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Parts for building connectors such as `kstreams-iceberg`. Applications do not need them.
pub mod runtime {
    pub use crate::output::{Output, partition_for};
    pub use crate::sink::Binding;
    pub use crate::store::{Cache, Slot, StateStore};
    pub use crate::task::{CustomTask, failpoint};
    pub use crate::topology::{
        NewCustom, NewProcessor, StoreInfo, SubTopology, TaskProcessor, Work,
    };
    pub use crate::world::{Bug, World};
    pub use kafka_client::records::Record as RawRecord;
}

#[doc(hidden)]
pub use value::json as __json;

/// For the code that `#[derive(Stores)]` and `#[derive(Split)]` generate.
#[doc(hidden)]
pub mod __derive {
    pub use crate::processor::{Access, Declare, Field, Options};
    pub use crate::split::{Port, Route, Splitter};
}

/// Compiles the example in the README.
#[cfg(doctest)]
#[doc = include_str!("../../../README.md")]
struct Readme;
