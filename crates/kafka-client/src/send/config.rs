//! Settings of a [`Producer`](super::Producer), with the names, defaults and limits of the Java client (K-22).

use std::time::Duration;

use crate::compression::KafkaCompression;
use crate::{Error, Result};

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
    /// For one attempt.
    pub request_timeout: Duration,
    /// For all attempts, from the call of [`send`](super::Producer::send) on. Without a value, 2 minutes, or more if
    /// `linger` and `request_timeout` need that.
    pub delivery_timeout: Option<Duration>,
    pub retries: u32,
    pub retry_backoff: Duration,
    pub retry_backoff_max: Duration,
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
            request_timeout: Duration::from_secs(30),
            delivery_timeout: None,
            retries: i32::MAX as u32,
            retry_backoff: Duration::from_millis(100),
            retry_backoff_max: Duration::from_secs(1),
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

    /// Reads one setting as it is in a properties file. Returns false if this is not a setting of a producer.
    pub fn set(&mut self, name: &str, value: &str) -> Result<bool> {
        // Java also takes texts as they are.
        let text = value;
        let value = value.trim();
        let bad = |why: &str| Error::Config(format!("{name}={value}: {why}"));
        let int = |min: i64, max: i64| match value.parse::<i64>() {
            Ok(n) if (min..=max).contains(&n) => Ok(n),
            Ok(_) => Err(bad(&format!("has to be between {min} and {max}"))),
            Err(_) => Err(bad("has to be a number")),
        };
        let small = i64::from(i32::MAX);
        let millis = |max: i64| int(0, max).map(|n| Duration::from_millis(n as u64));
        let flag = || match value.to_ascii_lowercase().as_str() {
            "true" => Ok(true),
            "false" => Ok(false),
            _ => Err(bad("has to be true or false")),
        };
        match name {
            "acks" => {
                self.acks = match text {
                    "all" | "-1" => Acks::All,
                    "1" => Acks::Leader,
                    "0" => Acks::None,
                    _ => return Err(bad("has to be all, -1, 0 or 1")),
                }
            }
            "enable.idempotence" => self.enable_idempotence = Some(flag()?),
            "transactional.id" => {
                if text.is_empty() {
                    return Err(bad("must not be empty"));
                }
                self.transactional_id = Some(text.to_string());
            }
            "transaction.timeout.ms" => self.transaction_timeout = millis(small)?,
            "batch.size" => self.batch_size = int(0, small)? as usize,
            "linger.ms" => self.linger = millis(i64::MAX)?,
            "buffer.memory" => self.buffer_memory = int(0, i64::MAX)? as usize,
            "max.block.ms" => self.max_block = millis(i64::MAX)?,
            "max.request.size" => self.max_request_size = int(0, small)? as usize,
            "request.timeout.ms" => self.request_timeout = millis(small)?,
            "delivery.timeout.ms" => self.delivery_timeout = Some(millis(small)?),
            "retries" => self.retries = int(0, small)? as u32,
            "retry.backoff.ms" => self.retry_backoff = millis(i64::MAX)?,
            "retry.backoff.max.ms" => self.retry_backoff_max = millis(i64::MAX)?,
            "max.in.flight.requests.per.connection" => {
                self.max_in_flight_requests_per_connection = int(1, small)? as usize
            }
            "compression.type" => {
                self.compression = match text {
                    "none" => KafkaCompression::None,
                    "gzip" => KafkaCompression::Gzip,
                    "snappy" => KafkaCompression::Snappy,
                    "lz4" => KafkaCompression::Lz4,
                    "zstd" => KafkaCompression::Zstd,
                    _ => return Err(bad("has to be none, gzip, snappy, lz4 or zstd")),
                }
            }
            "compression.gzip.level" => {
                self.compression_gzip_level = match int(-1, 9)? {
                    -1 => None,
                    0 => return Err(bad("has to be -1 or between 1 and 9")),
                    level => Some(level as i32),
                }
            }
            "compression.lz4.level" => self.compression_lz4_level = Some(int(1, 17)? as i32),
            "compression.zstd.level" => {
                self.compression_zstd_level = Some(int(-131_072, 22)? as i32)
            }
            "partitioner.ignore.keys" => self.partitioner_ignore_keys = flag()?,
            "partitioner.adaptive.partitioning.enable" => {
                self.partitioner_adaptive_partitioning = flag()?
            }
            "partitioner.availability.timeout.ms" => {
                self.partitioner_availability_timeout = millis(i64::MAX)?
            }
            _ => return Ok(false),
        }
        Ok(true)
    }

    pub fn is_idempotent(&self) -> bool {
        let possible = self.acks == Acks::All && self.retries > 0;
        self.enable_idempotence.unwrap_or(possible)
    }

    pub fn delivery_timeout(&self) -> Duration {
        let default = Duration::from_secs(120).max(self.least_delivery_timeout());
        self.delivery_timeout.unwrap_or(default)
    }

    fn least_delivery_timeout(&self) -> Duration {
        let least = self.linger.saturating_add(self.request_timeout);
        least.min(Duration::from_millis(i32::MAX as u64))
    }

    /// Whether the settings fit together.
    pub fn check(&self) -> Result<()> {
        let bad = |why: &str| Err(Error::Config(why.to_string()));
        let delivery_timeout = self.delivery_timeout.unwrap_or_default();
        let limited = [
            ("batch.size", self.batch_size as u128),
            ("max.request.size", self.max_request_size as u128),
            ("retries", u128::from(self.retries)),
            ("request.timeout.ms", self.request_timeout.as_millis()),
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
        if self.delivery_timeout() < self.least_delivery_timeout() {
            return bad("delivery.timeout.ms must be at least linger.ms + request.timeout.ms");
        }
        Ok(())
    }
}

/// A broker recognizes the last 5 batches of a producer when they come again.
pub(super) const MAX_UNANSWERED: usize = 5;
