//! Redpanda module for [`testcontainers`], until it is part of `testcontainers-modules`.
//!
//! `src/redpanda` can be moved there as it is. That is why this library has the name of that crate.
#![deny(missing_docs)]
#![cfg_attr(docsrs, deny(rustdoc::broken_intra_doc_links))]
#![cfg_attr(docsrs, feature(doc_cfg))]

#[cfg(feature = "redpanda")]
#[cfg_attr(docsrs, doc(cfg(feature = "redpanda")))]
/// **Redpanda** (Kafka compatible data streaming) testcontainer
pub mod redpanda;

/// Re-exported version of `testcontainers` to avoid version conflicts
pub use testcontainers;
