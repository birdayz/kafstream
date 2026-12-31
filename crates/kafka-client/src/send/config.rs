//! Settings of a [`Producer`](super::Producer), with the names, defaults and limits of the Java client (K-22).

use std::time::Duration;

use crate::compression::KafkaCompression;
use crate::settings::Settings;
use crate::{ClientConfig, Error, Result};

/// Who has to have a record before it counts as written.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Acks {
    /// Nobody. The broker does not even answer, so errors go unnoticed.
    None,
    /// Only the leader. If it fails right after that, the record is lost.
    Leader,
    /// All replicas that are in sync.
    #[default]
    All,
}

impl Acks {
    pub(super) fn code(self) -> i16 {
        match self {
            Acks::None => 0,
            Acks::Leader => 1,
            Acks::All => -1,
        }
    }
}

/// Each field has the name of the setting in Java, without `.ms`.
#[derive(Debug, Clone, PartialEq)]
pub struct ProducerConfig {
    pub acks: Acks,
    /// Each record is written once and in order, even if it had to be sent again. Without a value, this is on, except
    /// if `acks` or `retries` do not allow it.
    pub enable_idempotence: Option<bool>,
    /// Makes transactions possible. Of all producers with the same ID, only the newest one can write.
    pub transactional_id: Option<String>,
    /// The broker aborts a transaction that takes longer.
    pub transaction_timeout: Duration,
    /// A batch is sent when it has this size. 0 means that each record is a batch.
    pub batch_size: usize,
    /// A batch is sent after this time, even if it is not full.
    pub linger: Duration,
    /// All records that are not written yet. When it is full, [`send`](super::Producer::send) waits.
    pub buffer_memory: usize,
    /// The longest time that a call waits for memory, metadata or the coordinator of the transactions.
    pub max_block: Duration,
    pub max_request_size: usize,
    /// For all attempts, from the call of [`send`](super::Producer::send) on. Without a value, 2 minutes, or more if
    /// `linger` and the client’s `request_timeout` need that.
    pub delivery_timeout: Option<Duration>,
    pub retries: u32,
    pub max_in_flight_requests_per_connection: usize,
    pub compression: KafkaCompression,
    /// The effort, from 1 to 9. Without a value, this and the others have the default of their codec.
    pub compression_gzip_level: Option<i32>,
    /// From 1 to 17.
    pub compression_lz4_level: Option<i32>,
    /// From -131072 to 22.
    pub compression_zstd_level: Option<i32>,
    /// Keys have no influence on the partition.
    pub partitioner_ignore_keys: bool,
    /// Records without a key prefer partitions whose broker is fast.
    pub partitioner_adaptive_partitioning: bool,
    /// Records without a key avoid brokers that have not taken anything for so long. 0 means never.
    pub partitioner_availability_timeout: Duration,
}

impl Default for ProducerConfig {
    fn default() -> Self {
        ProducerConfig {
            acks: Acks::All,
            enable_idempotence: None,
            transactional_id: None,
            transaction_timeout: Duration::from_secs(60),
            batch_size: 16 * 1024,
            linger: Duration::from_millis(5),
            buffer_memory: 32 << 20,
            max_block: Duration::from_secs(60),
            max_request_size: 1 << 20,
            delivery_timeout: None,
            retries: i32::MAX as u32,
            max_in_flight_requests_per_connection: 5,
            compression: KafkaCompression::None,
            compression_gzip_level: None,
            compression_lz4_level: None,
            compression_zstd_level: None,
            partitioner_ignore_keys: false,
            partitioner_adaptive_partitioning: true,
            partitioner_availability_timeout: Duration::ZERO,
        }
    }
}

impl ProducerConfig {
    /// Transactions with this ID, and the defaults for everything else.
    pub fn transactional(id: impl Into<String>) -> Self {
        ProducerConfig {
            transactional_id: Some(id.into()),
            ..Default::default()
        }
    }

    /// Takes producer settings only. Pass the same [`Settings`] to [`ClientConfig::from_settings`]
    /// for the request timeout, retry backoffs and other shared settings.
    pub fn from_settings(all: &mut Settings) -> Result<Self> {
        const INT: u64 = i32::MAX as u64;
        const LONG: u64 = i64::MAX as u64;
        let mut c = Self::default();
        if let Some(value) = all.exact("acks") {
            c.acks = match value.as_str() {
                "all" | "-1" => Acks::All,
                "1" => Acks::Leader,
                "0" => Acks::None,
                _ => return Err(Error::Config("acks has to be all, -1, 0 or 1".into())),
            };
        }
        c.enable_idempotence = all.flag("enable.idempotence")?;
        c.transactional_id = all.exact("transactional.id");
        c.transaction_timeout = all
            .millis("transaction.timeout.ms", ..=INT)?
            .unwrap_or(c.transaction_timeout);
        c.batch_size = all
            .number("batch.size", ..=i32::MAX as usize)?
            .unwrap_or(c.batch_size);
        c.linger = all.millis("linger.ms", ..=LONG)?.unwrap_or(c.linger);
        c.buffer_memory = all
            .number("buffer.memory", ..=i64::MAX as usize)?
            .unwrap_or(c.buffer_memory);
        c.max_block = all.millis("max.block.ms", ..=LONG)?.unwrap_or(c.max_block);
        c.max_request_size = all
            .number("max.request.size", ..=i32::MAX as usize)?
            .unwrap_or(c.max_request_size);
        c.delivery_timeout = all.millis("delivery.timeout.ms", ..=INT)?;
        c.retries = all
            .number("retries", ..=i32::MAX as u32)?
            .unwrap_or(c.retries);
        c.max_in_flight_requests_per_connection = all
            .number(
                "max.in.flight.requests.per.connection",
                1..=i32::MAX as usize,
            )?
            .unwrap_or(c.max_in_flight_requests_per_connection);
        if let Some(value) = all.exact("compression.type") {
            c.compression = match value.as_str() {
                "none" => KafkaCompression::None,
                "gzip" => KafkaCompression::Gzip,
                "snappy" => KafkaCompression::Snappy,
                "lz4" => KafkaCompression::Lz4,
                "zstd" => KafkaCompression::Zstd,
                _ => {
                    return Err(Error::Config(
                        "compression.type has to be none, gzip, snappy, lz4 or zstd".into(),
                    ));
                }
            };
        }
        c.compression_gzip_level = match all.number("compression.gzip.level", -1..=9)? {
            Some(-1) => None,
            Some(0) => {
                return Err(Error::Config(
                    "compression.gzip.level has to be -1 or between 1 and 9".into(),
                ));
            }
            level => level,
        };
        c.compression_lz4_level = all.number("compression.lz4.level", 1..=17)?;
        c.compression_zstd_level = all.number("compression.zstd.level", -131_072..=22)?;
        c.partitioner_ignore_keys = all
            .flag("partitioner.ignore.keys")?
            .unwrap_or(c.partitioner_ignore_keys);
        c.partitioner_adaptive_partitioning = all
            .flag("partitioner.adaptive.partitioning.enable")?
            .unwrap_or(c.partitioner_adaptive_partitioning);
        c.partitioner_availability_timeout = all
            .millis("partitioner.availability.timeout.ms", ..=LONG)?
            .unwrap_or(c.partitioner_availability_timeout);
        Ok(c)
    }

    pub fn is_idempotent(&self) -> bool {
        let possible = self.acks == Acks::All && self.retries > 0;
        self.enable_idempotence.unwrap_or(possible)
    }

    pub fn delivery_timeout(&self, client: &ClientConfig) -> Duration {
        let default = Duration::from_secs(120).max(self.least_delivery_timeout(client));
        self.delivery_timeout.unwrap_or(default)
    }

    fn least_delivery_timeout(&self, client: &ClientConfig) -> Duration {
        let least = self.linger.saturating_add(client.request_timeout);
        least.min(Duration::from_millis(i32::MAX as u64))
    }

    /// Whether the settings fit together.
    pub fn check(&self, client: &ClientConfig) -> Result<()> {
        let bad = |why: &str| Err(Error::Config(why.to_string()));
        let delivery_timeout = self.delivery_timeout.unwrap_or_default();
        let limited = [
            ("batch.size", self.batch_size as u128),
            ("max.request.size", self.max_request_size as u128),
            ("retries", u128::from(self.retries)),
            ("request.timeout.ms", client.request_timeout.as_millis()),
            ("delivery.timeout.ms", delivery_timeout.as_millis()),
            (
                "transaction.timeout.ms",
                self.transaction_timeout.as_millis(),
            ),
        ];
        if let Some((name, _)) = limited.iter().find(|(_, n)| *n > i32::MAX as u128) {
            return bad(&format!("{name} must be at most {}", i32::MAX));
        }
        if self.is_idempotent() {
            if self.retries == 0 {
                return bad("an idempotent producer needs retries");
            }
            if self.acks != Acks::All {
                return bad("an idempotent producer needs acks=all");
            }
            if self.max_in_flight_requests_per_connection > MAX_UNANSWERED {
                return bad(
                    "an idempotent producer can have at most 5 for max.in.flight.requests.per.connection",
                );
            }
        }
        if self.transactional_id.is_some() && !self.is_idempotent() {
            return bad("transactional.id needs enable.idempotence");
        }
        if self.transactional_id.as_ref().is_some_and(String::is_empty) {
            return bad("transactional.id must not be empty");
        }
        if self.max_in_flight_requests_per_connection == 0 {
            return bad("max.in.flight.requests.per.connection must be at least 1");
        }
        if self.delivery_timeout(client) < self.least_delivery_timeout(client) {
            return bad("delivery.timeout.ms must be at least linger.ms + request.timeout.ms");
        }
        Ok(())
    }
}

/// A broker recognizes the last 5 batches of a producer when they come again.
pub(super) const MAX_UNANSWERED: usize = 5;
