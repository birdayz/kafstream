//! Stream processing on Kafka, with state in object storage.
//!
//! If you know [`Iterator`], you know most of this library: a [`Stream`] has `filter`, `map` and
//! `flat_map`, with your own types. What is different: it never ends, it runs on many machines, and each
//! record counts exactly once by default. See [`Guarantee`] for lower latency across `repartition`.
//!
//! ```
//! use kafstream::{Json, Key, Topic, Topology};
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
//!         .repartition("by-customer", |o| CustomerId(o.customer.clone()))
//!         .aggregate("customers", |t: &mut Totals, o| {
//!             t.orders += 1;
//!             t.cents += o.cents;
//!         })
//!         .to(TOTALS);
//!     t
//! }
//!
//! // Tests need no Kafka.
//! use kafstream::testing::TestDriver;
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
//! # fn topology() -> kafstream::Topology { kafstream::Topology::new("x") }
//! use kafstream::{App, Config};
//!
//! #[tokio::main]
//! async fn main() -> kafstream::Result<()> {
//!     App::new(topology(), Config::new("localhost:9092", "s3://bucket/state")).run().await
//! }
//! ```
//!
//! # Good to know
//!
//! - **Names are only needed for what stays.** State and the topics in between have a name, because they
//!   outlive the process. You can change everything else at any time.
//! - **[`repartition`](Stream::repartition) sends records through a Kafka topic.** All records
//!   with the same new key reach the same task. To change only the output key, use
//!   [`with_key`](Topic::with_key) without an intermediate topic.
//! - **Topics have types.** Reading or writing a topic with other types does not compile.

// The order of a hash map is different in each run, so nothing may depend on it (V-10).
#![warn(clippy::iter_over_hash_type)]

// So that the derives work inside of this crate too.
extern crate self as kafstream;

mod activity;
pub mod aggregate;
mod app;
mod assign;
mod avro;
mod block_cache;
mod calls;
mod compression;
mod dedupe;
mod every;
mod exit;
mod gate;
mod graph;
mod groups;
mod index;
mod key;
mod lanes;
pub mod layout;
mod loose;
mod machine;
mod memory;
pub mod meter;
mod near;
mod output;
mod preload;
mod processor;
#[cfg(test)]
mod protocol;
mod range;
mod record;
mod registry;
mod repair;
mod replay;
pub mod row;
mod scheduler;
mod schemas;
mod segments;
mod sink;
mod split;
pub mod state;
mod store;
mod stream;
mod table;
mod task;
mod telemetry;
pub mod testing;
mod tick;
mod time;
mod topic;
mod topology;
mod value;
mod wait_on_miss;
mod wal;
mod window;
mod world;

pub use aggregate::{Aggregate, Reversible};
pub use app::{App, Config, Guarantee, Histogram, Stats, StatsSnapshot, TaskId};
pub use assign::{Assignment, Assignor, TaskAssignor};
pub use compression::{Codec, Compression};
pub use every::{Sending, ToTopic};
pub use groups::Groups;
pub use kafstream_derive::{Avro, Json, Key, Row, Split, Stores};
pub use key::{Key, KeySchema};
pub use loose::Delivering;
pub use near::Near;
pub use processor::{Map, PartitionOf, Processor, Stores, TickContext};
pub use range::{Drain, Range, Ref};
pub use record::{Headers, Record, Timestamp};
pub use row::Row;
pub use sink::{
    AtLeastOnceSink, Delivery, ExactlyOnceSink, Failed, SinkRecord, SinkTask, SinkWriter, Written,
};
pub use split::Split;
pub use state::SinkStorage;
pub use stream::{Context, IntoTopic, State, Stream, SyncContext};
pub use table::{JoinTarget, Table};
pub use topic::{Input, Keyed, OwnedTopic, Store, Topic};
pub use topology::{OnError, Topology};
pub use value::{Buffa, ReadMode, Value, ValueSchema};
pub use wait_on_miss::WaitOnMiss;
pub use window::{
    Calendar, Hopping, Session, Tumbling, Window, WindowTable, Windowed, WindowedStream,
};

/// How to connect to Kafka with TLS and a login, see [`Config::security`].
pub use kafka_client::security::{Login, Security, Tls};

/// A connection to Kafka, for [`state::AppReader::with_wal`].
pub use kafka_client::Client;

/// Where the schemas of topics are, so that other tools can read them, see [`Config::schema_registry`].
pub use schema_registry::{SchemaId, SchemaRegistry};

/// For keys and values that are encoded by hand.
pub use bytes;

/// For spans and metrics of your own. Two versions of it do not know each other, so take this one.
pub use opentelemetry;

pub type Error = anyhow::Error;
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Shared with the command line, examples and simulation.
pub mod runtime {
    pub use crate::aggregate::list_of;
    pub use crate::groups::member_of;
    pub use crate::key::show_bounds;
    pub use crate::machine::{Machine, Room};
    pub use crate::output::partition_for;
    pub use crate::telemetry::is_untraced;
    pub use crate::topology::StoreInfo;
    pub use crate::wait_on_miss::{match_of, pending_of};
    pub use crate::window::{COUNTERS, NOTES, sessions_of};
    pub use crate::world::{Bug, Files, World};
    pub use kafka_client::records::Record as RawRecord;
}

#[doc(hidden)]
pub use value::json as __json;

/// For the code that `#[derive(Avro)]` generates.
#[doc(hidden)]
pub mod __avro {
    pub use crate::avro::{Schemas, Type, load, read, save, write};
    pub use kafka_client::records::HeadersRef;
}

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
