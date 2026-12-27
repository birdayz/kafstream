//! A client for the Schema Registry of Confluent and Redpanda, as far as somebody needs it who writes records:
//! registering schemas, and marking records with their IDs. It knows nothing about streams.
//!
//! The rules are in `docs/spec/18-schema-registry.md`.

mod client;
mod proto;
pub mod wire;

pub use client::{
    Answer, Error, Http, Reference, Registered, Request, Result, Schema, SchemaRegistry,
    SchemaType, Stored, Transport,
};
pub use proto::{ProtoError, ProtoSchemas};

/// Where records have the ID of their schema.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SchemaId {
    /// In the header `__value_schema_id`. The value stays as it is, so whoever does not know the registry can read it. The
    /// registry has to have GUIDs, as those of Confluent Platform 8 and Redpanda 26.
    Header,
    /// In the first 5 bytes of the value, for consumers that do not know the header.
    Prefix,
    /// Nowhere, and nothing is registered.
    None,
}
