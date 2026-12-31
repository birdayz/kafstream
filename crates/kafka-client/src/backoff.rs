//! How long to wait before the next attempt.

use std::time::Duration;

/// Twice as long after each failure, up to a limit, and 20% more or less by chance, so that not everybody comes back at once
/// (KIP-144 and KIP-580).
#[derive(Debug, Clone, Copy)]
pub struct Backoff {
    first: Duration,
    most: Duration,
}

impl Backoff {
    /// If `most` is not more than `first`, it is always `most`, and not by chance.
    pub fn new(first: Duration, most: Duration) -> Self {
        let first = first.min(most);
        Backoff { first, most }
    }

    /// After so many failures before this one. `chance` is from 0 to 1.
    pub fn after(&self, failures: u32, chance: f64) -> Duration {
        self.jittered(failures, 0.8 + 0.4 * chance)
    }

    /// Java 4.1.1 passes max.poll.interval.ms as the jitter in AbstractHeartbeatRequestManager.
    /// A negative backoff is already due.
    pub(crate) fn heartbeat_after(&self, failures: u32, chance: f64, poll: Duration) -> Duration {
        let jitter = poll.as_millis().min(i32::MAX as u128) as f64;
        self.jittered(failures, (1.0 - jitter + 2.0 * jitter * chance).max(0.0))
    }

    fn jittered(&self, failures: u32, jittered: f64) -> Duration {
        if self.first >= self.most {
            return self.first;
        }
        // Java grows from 0 ms as if it were 1 ms, but 0 stays 0.
        let first = self.first.as_secs_f64();
        let growth = self.most.as_secs_f64() / first.max(0.001);
        let factor = 2f64.powi(failures.min(64) as i32).min(growth);
        let millis = first * factor * jittered * 1e3;
        // Whole milliseconds, without the error of the numbers above.
        Duration::from_millis((millis + 1e-6) as u64).min(self.most)
    }
}

#[cfg(test)]
mod tests {
    //! Ported from Apache Kafka, see `tests/java/LICENSE-kafka`.

    use super::*;

    const MS: Duration = Duration::from_millis(1);

    /// Java: ExponentialBackoffTest.testExponentialBackoff
    #[test]
    fn it_grows_by_chance() {
        let b = Backoff::new(100 * MS, 2000 * MS);
        for step in 0..=100 {
            let chance = f64::from(step) / 100.0;
            for failures in 0..=10 {
                let wait = b.after(failures, chance);
                if failures <= 4 {
                    let middle = 100 * MS * 2u32.pow(failures);
                    assert!(wait.abs_diff(middle) <= middle / 5, "{wait:?}");
                }
                if failures >= 5 {
                    assert!(wait >= 1600 * MS, "{wait:?}");
                }
                assert!(wait <= 2000 * MS, "{wait:?}");
            }
        }
    }

    /// Java: ExponentialBackoffTest.testExponentialBackoffWithoutJitter
    #[test]
    fn the_middle_is_exact() {
        let b = Backoff::new(100 * MS, 400 * MS);
        let waits = [0, 1, 2, 3, 1000].map(|n| b.after(n, 0.5));
        assert_eq!(waits, [100 * MS, 200 * MS, 400 * MS, 400 * MS, 400 * MS]);
    }

    #[test]
    fn heartbeat_jitter_uses_the_poll_interval() {
        let b = Backoff::new(100 * MS, 1000 * MS);
        let poll = 300_000 * MS;
        assert_eq!(b.heartbeat_after(0, 0.49, poll), Duration::ZERO);
        assert_eq!(b.heartbeat_after(0, 0.50, poll), 100 * MS);
        assert_eq!(b.heartbeat_after(1, 0.50, poll), 200 * MS);
        assert_eq!(b.heartbeat_after(0, 0.51, poll), 1000 * MS);
        // A small interval also distinguishes milliseconds from seconds.
        assert_eq!(b.heartbeat_after(0, 0.75, 4 * MS), 300 * MS);
        let fixed = Backoff::new(100 * MS, 100 * MS);
        assert_eq!(fixed.heartbeat_after(0, 0.01, poll), 100 * MS);
    }

    #[test]
    fn it_can_stay_the_same() {
        let b = Backoff::new(100 * MS, 100 * MS);
        for n in 0..5 {
            assert_eq!(b.after(n, 0.1), 100 * MS);
        }
        // The maximum wins.
        assert_eq!(Backoff::new(100 * MS, 10 * MS).after(3, 0.9), 10 * MS);
        let never = Backoff::new(Duration::ZERO, 1000 * MS);
        assert_eq!(never.after(3, 0.9), Duration::ZERO);
    }
}
