//! When a member has to say that it is there, and when it or its coordinator counts as gone.

use std::time::Duration;

use tokio::time::Instant;

use super::ConsumerConfig;

#[derive(Debug, Clone)]
pub(super) struct Heartbeat {
    interval: Duration,
    session_timeout: Duration,
    max_poll_interval: Duration,
    next: Instant,
    session_ends: Instant,
    poll_until: Instant,
    pub attempts: u32,
}

impl Heartbeat {
    pub fn new(config: &ConsumerConfig, now: Instant) -> Self {
        Heartbeat {
            interval: config.heartbeat_interval,
            session_timeout: config.session_timeout,
            max_poll_interval: config.max_poll_interval,
            next: now + config.heartbeat_interval,
            session_ends: now + config.session_timeout,
            poll_until: now + config.max_poll_interval,
            attempts: 0,
        }
    }

    /// The application is there.
    pub fn poll(&mut self, now: Instant) {
        self.poll_until = now + self.max_poll_interval;
    }

    pub fn sent(&mut self, now: Instant) {
        self.next = now + self.interval;
    }

    pub fn failed(&mut self, now: Instant, backoff: Duration) {
        self.attempts += 1;
        self.next = now + backoff;
    }

    pub fn received(&mut self, now: Instant) {
        self.attempts = 0;
        self.session_ends = now + self.session_timeout;
    }

    pub fn is_due(&self, now: Instant) -> bool {
        now >= self.next
    }

    pub fn next(&self) -> Instant {
        self.next
    }

    pub fn session_expired(&self, now: Instant) -> bool {
        now >= self.session_ends
    }

    pub fn session_ends(&self) -> Instant {
        self.session_ends
    }

    pub fn poll_expired(&self, now: Instant) -> bool {
        now >= self.poll_until
    }

    pub fn poll_until(&self) -> Instant {
        self.poll_until
    }

    pub fn reset_session(&mut self, now: Instant) {
        self.session_ends = now + self.session_timeout;
    }

    pub fn reset_all(&mut self, now: Instant) {
        self.reset_session(now);
        self.poll(now);
        self.next = now + self.interval;
    }
}

#[cfg(test)]
mod tests {
    //! From Apache Kafka 4.1.1, see `tests/java/LICENSE-kafka`.
    use super::*;

    const SESSION: Duration = Duration::from_millis(300);
    const INTERVAL: Duration = Duration::from_millis(100);
    const MAX_POLL: Duration = Duration::from_millis(900);
    const MS: Duration = Duration::from_millis(1);

    fn heartbeat() -> (Heartbeat, Instant) {
        let now = Instant::now();
        let config = ConsumerConfig {
            session_timeout: SESSION,
            heartbeat_interval: INTERVAL,
            max_poll_interval: MAX_POLL,
            ..ConsumerConfig::group("group")
        };
        (Heartbeat::new(&config, now), now)
    }

    /// Java: HeartbeatTest.testShouldHeartbeat, HeartbeatTest.testShouldNotHeartbeat
    #[test]
    fn it_is_due_after_the_interval() {
        let (mut heartbeat, now) = heartbeat();
        heartbeat.sent(now);
        assert!(heartbeat.is_due(now + INTERVAL.mul_f64(1.1)));
        assert!(!heartbeat.is_due(now + INTERVAL / 2));
    }

    /// Java: HeartbeatTest.testTimeToNextHeartbeat
    #[test]
    fn the_next_one() {
        let (mut heartbeat, now) = heartbeat();
        heartbeat.sent(now);
        assert_eq!(heartbeat.next() - now, INTERVAL);
        assert_eq!(heartbeat.next() - (now + INTERVAL), Duration::ZERO);
    }

    /// Java: HeartbeatTest.testSessionTimeoutExpired
    #[test]
    fn the_session_ends_without_an_answer() {
        let (mut heartbeat, now) = heartbeat();
        heartbeat.sent(now);
        assert!(heartbeat.session_expired(now + SESSION + 5 * MS));
    }

    /// Java: HeartbeatTest.testResetSession
    #[test]
    fn an_answer_makes_the_session_longer() {
        let (mut heartbeat, now) = heartbeat();
        heartbeat.sent(now);
        let later = now + SESSION + 5 * MS;
        heartbeat.reset_session(later);
        assert!(!heartbeat.session_expired(later));
        // It does not change when the next one is due.
        assert!(heartbeat.is_due(later));
    }

    /// Java: HeartbeatTest.testResetTimeouts
    #[test]
    fn everything_starts_again() {
        let (mut heartbeat, now) = heartbeat();
        let later = now + MAX_POLL;
        assert!(heartbeat.session_expired(later));
        assert!(heartbeat.is_due(later));
        assert!(heartbeat.poll_expired(later));
        heartbeat.reset_all(later);
        assert!(!heartbeat.session_expired(later));
        assert!(!heartbeat.is_due(later));
        assert!(!heartbeat.poll_expired(later));
    }

    /// Java: HeartbeatTest.testPollTimeout
    #[test]
    fn the_application_has_to_come_back() {
        let (mut heartbeat, now) = heartbeat();
        assert!(!heartbeat.poll_expired(now));
        assert!(!heartbeat.poll_expired(now + MAX_POLL / 2));
        let later = now + MAX_POLL + MS;
        assert!(heartbeat.poll_expired(later));
        heartbeat.poll(later);
        assert!(!heartbeat.poll_expired(later));
    }
}
