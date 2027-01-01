//! A record with everything that belongs to it.

use std::fmt;
use std::ops::{Add, Sub};
use std::time::{Duration, SystemTime};

pub use kafka_client::records::Headers;

/// A value with its key, time and headers. Most operators only see the value;
/// [`Stream::records`](crate::Stream::records) is for those that need more.
#[derive(Debug, Clone, PartialEq)]
pub struct Record<K, V> {
    // Not public, because changing it would leave the record in the wrong partition.
    key: K,
    pub value: V,
    pub timestamp: Timestamp,
    pub headers: Headers,
}

impl<K, V> Record<K, V> {
    /// A record without headers and time. `TestDriver` gives it a time when it is sent.
    pub fn new(key: impl Into<K>, value: impl Into<V>) -> Self {
        Record {
            key: key.into(),
            value: value.into(),
            timestamp: Timestamp::UNSET,
            headers: Headers::new(),
        }
    }

    pub(crate) fn with(key: K, value: V, timestamp: Timestamp, headers: Headers) -> Self {
        Record {
            key,
            value,
            timestamp,
            headers,
        }
    }

    /// To change the key, use [`Stream::repartition_by`](crate::Stream::repartition_by).
    pub fn key(&self) -> &K {
        &self.key
    }

    pub fn at(mut self, timestamp: impl Into<Timestamp>) -> Self {
        self.timestamp = timestamp.into();
        self
    }

    pub fn header(mut self, name: &str, value: impl AsRef<[u8]>) -> Self {
        self.headers.append(name, value);
        self
    }

    pub fn into_key_value(self) -> (K, V) {
        (self.key, self.value)
    }
}

/// Milliseconds since 1970, like in Kafka.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Timestamp(i64);

impl Timestamp {
    /// Kafka uses this for records without a time.
    pub const UNSET: Timestamp = Timestamp(-1);

    pub const fn from_millis(millis: i64) -> Self {
        Timestamp(millis)
    }

    pub const fn as_millis(self) -> i64 {
        self.0
    }
}

/// The years from 1 to 9999. Most often somebody has written microseconds or nanoseconds, or the largest number there is.
/// A window with such a time would never end.
#[inline]
pub(crate) fn possible(millis: i64) -> crate::Result<()> {
    const YEARS: std::ops::Range<i64> = -62_135_596_800_000..253_402_300_800_000;
    anyhow::ensure!(
        YEARS.contains(&millis),
        "the time of the record cannot be right: {millis} milliseconds since 1970 is not between the years 1 and 9999"
    );
    Ok(())
}

impl From<SystemTime> for Timestamp {
    fn from(t: SystemTime) -> Self {
        Timestamp(match t.duration_since(SystemTime::UNIX_EPOCH) {
            Ok(d) => d.as_millis() as i64,
            Err(e) => -(e.duration().as_millis() as i64),
        })
    }
}

impl From<Timestamp> for SystemTime {
    fn from(t: Timestamp) -> Self {
        let d = Duration::from_millis(t.0.unsigned_abs());
        match t.0 {
            0.. => SystemTime::UNIX_EPOCH + d,
            _ => SystemTime::UNIX_EPOCH - d,
        }
    }
}

impl Add<Duration> for Timestamp {
    type Output = Timestamp;

    fn add(self, d: Duration) -> Timestamp {
        Timestamp(self.0.saturating_add(d.as_millis() as i64))
    }
}

impl Sub<Duration> for Timestamp {
    type Output = Timestamp;

    fn sub(self, d: Duration) -> Timestamp {
        Timestamp(self.0.saturating_sub(d.as_millis() as i64))
    }
}

/// Zero if the other one is later, like with `Instant`.
impl Sub for Timestamp {
    type Output = Duration;

    fn sub(self, other: Timestamp) -> Duration {
        Duration::from_millis(self.0.saturating_sub(other.0).max(0) as u64)
    }
}

impl fmt::Debug for Timestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} ms", self.0)
    }
}
