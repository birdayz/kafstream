//! When the first batch of a transaction goes out.
//!
//! With the transactions of Kafka 4, the first batch adds its partition to the transaction. If the end of the transaction before
//! is not written everywhere at that time, the broker waits before it tries again, 20 ms each time
//! (`add.partitions.to.txn.retry.backoff.ms`), although a few milliseconds would have been enough. So it is faster to come a bit
//! later. How much later is learned from the answers.

use std::time::Duration;

use tokio::time::Instant;

/// An answer that takes longer than this has waited in the broker.
const PUNISHED: Duration = Duration::from_millis(18);
const SHORTEST: Duration = Duration::from_micros(500);
const LONGEST: Duration = Duration::from_millis(10);

#[derive(Debug, Default)]
pub(crate) struct Pace {
    /// How long the end of a transaction is given.
    pause: Duration,
    ended: Option<Instant>,
    /// When the first batch of the current transaction was sent.
    first: Option<Instant>,
}

impl Pace {
    /// A transaction has ended for the coordinator.
    pub fn ended(&mut self, now: Instant) {
        self.ended = Some(now);
        self.first = None;
    }

    /// The next batch is the first one of its transaction, and should not be sent before this time.
    pub fn not_before(&self) -> Option<Instant> {
        Some(self.ended? + self.pause)
    }

    pub fn sent(&mut self, now: Instant) {
        if self.ended.take_if(|at| now < *at + LONGEST).is_some() {
            self.first = Some(now);
        }
        self.ended = None;
    }

    /// The first answer in a transaction.
    pub fn answered(&mut self, now: Instant) {
        let Some(first) = self.first.take() else {
            return;
        };
        self.pause = match now - first > PUNISHED {
            true => (self.pause * 2).clamp(SHORTEST, LONGEST),
            // Slowly, because one time too early costs as much as many that are a bit too late.
            false => self.pause.mul_f64(0.98),
        };
    }
}
