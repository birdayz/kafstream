//! The time of a run, for SlateDB.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use kafka_sim::Sim;
use kafka_sim::sim::EPOCH;
use slatedb_common::clock::{SystemClock, SystemClockTicker};
use tokio::time::Instant;

pub trait Clocks {
    fn clock(&self) -> Arc<dyn SystemClock> {
        self.clock_that_is(0)
    }

    /// A clock that is ahead by some milliseconds, or behind.
    fn clock_that_is(&self, ahead: i64) -> Arc<dyn SystemClock>;
}

impl Clocks for Arc<Sim> {
    fn clock_that_is(&self, ahead: i64) -> Arc<dyn SystemClock> {
        Arc::new(Clock(self.start(), TimeDelta::milliseconds(ahead)))
    }
}

/// The clock for SlateDB.
#[derive(Debug)]
struct Clock(Instant, TimeDelta);

impl SystemClock for Clock {
    fn now(&self) -> DateTime<Utc> {
        DateTime::from_timestamp(EPOCH, 0).expect("in range") + self.0.elapsed() + self.1
    }

    fn sleep<'a>(&'a self, d: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(tokio::time::sleep(d))
    }

    fn ticker<'a>(&'a self, d: Duration) -> SystemClockTicker<'a> {
        SystemClockTicker::new(self, d)
    }
}
