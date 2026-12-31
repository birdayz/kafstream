//! When and where to connect to a broker: `ClusterConnectionStates` in Java, for one connection.

use std::time::Duration;

use tokio::time::Instant;

use crate::backoff::Backoff;
use crate::config::ClientConfig;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Away,
    Connecting,
    Connected,
}

/// What has happened with a connection so far. Without a clock and a network.
#[derive(Debug)]
pub(crate) struct Dial {
    reconnect: Backoff,
    setup: Backoff,
    phase: Phase,
    /// The last attempt or the end of the last connection.
    last: Option<Instant>,
    /// Before the next attempt.
    wait: Duration,
    /// For the next attempt.
    timeout: Duration,
    /// Since the last connection that worked.
    failures: u32,
    /// Attempts that have failed since then.
    failed_attempts: u32,
    addresses: Vec<String>,
    next_address: usize,
    last_address: Option<String>,
}

impl Dial {
    pub(crate) fn new(config: &ClientConfig, chance: f64) -> Self {
        let setup = Backoff::new(
            config.socket_connection_setup_timeout,
            config.socket_connection_setup_timeout_max,
        );
        Dial {
            reconnect: Backoff::new(config.reconnect_backoff, config.reconnect_backoff_max),
            setup,
            phase: Phase::Away,
            last: None,
            wait: Duration::ZERO,
            timeout: setup.after(0, chance),
            failures: 0,
            failed_attempts: 0,
            addresses: Vec::new(),
            next_address: 0,
            last_address: None,
        }
    }

    /// How long to wait before the next attempt.
    pub(crate) fn delay(&self, now: Instant) -> Duration {
        match (self.phase, self.last) {
            (Phase::Away, Some(last)) => (last + self.wait).saturating_duration_since(now),
            _ => Duration::ZERO,
        }
    }

    pub(crate) fn is_connecting(&self) -> bool {
        self.phase == Phase::Connecting
    }

    pub(crate) fn last(&self) -> Option<Instant> {
        self.last
    }

    /// An attempt begins. Returns how long it may take.
    pub(crate) fn connecting(&mut self, now: Instant) -> Duration {
        self.last = Some(now);
        self.phase = Phase::Connecting;
        self.timeout
    }

    /// The next address to try. `None` means that the name has to be looked up (again), see [`resolved`](Self::resolved).
    pub(crate) fn address(&mut self) -> Option<String> {
        let address = self.addresses.get(self.next_address)?.clone();
        self.next_address += 1;
        self.last_address = Some(address.clone());
        Some(address)
    }

    pub(crate) fn resolved(&mut self, addresses: Vec<String>) {
        // Not the one again that has just failed, if there are others.
        let same = addresses.first() == self.last_address.as_ref();
        self.next_address = usize::from(same && addresses.len() > 1);
        self.addresses = addresses;
    }

    pub(crate) fn connected(&mut self, chance: f64) {
        self.phase = Phase::Connected;
        self.failures = 0;
        self.failed_attempts = 0;
        self.timeout = self.setup.after(0, chance);
    }

    /// An attempt has failed, or a connection has ended.
    pub(crate) fn disconnected(&mut self, now: Instant, chance: f64) {
        match self.phase {
            Phase::Connecting => self.failed_attempts += 1,
            // The name may mean something else by now.
            _ => self.addresses.clear(),
        }
        self.phase = Phase::Away;
        self.last = Some(now);
        self.wait = self.reconnect.after(self.failures, chance);
        self.failures += 1;
        self.timeout = self.setup.after(self.failed_attempts, chance);
    }
}

#[cfg(test)]
mod tests {
    //! Ported from Apache Kafka, see `tests/java/LICENSE-kafka`.

    use rand::rngs::SmallRng;
    use rand::{Rng, SeedableRng};

    use super::*;

    const SEC: Duration = Duration::from_secs(1);

    fn dial() -> (Dial, SmallRng) {
        let config = ClientConfig {
            reconnect_backoff: 10 * SEC,
            reconnect_backoff_max: 60 * SEC,
            socket_connection_setup_timeout: 10 * SEC,
            socket_connection_setup_timeout_max: 127 * SEC,
            ..ClientConfig::default()
        };
        let mut rng = SmallRng::seed_from_u64(1);
        (Dial::new(&config, rng.r#gen()), rng)
    }

    fn assert_about(actual: Duration, expected: Duration) {
        let off = actual.abs_diff(expected);
        assert!(
            off <= expected.mul_f64(0.2),
            "{actual:?} is not {expected:?}"
        );
    }

    /// Java: ClusterConnectionStatesTest.testClusterConnectionStateChanges
    /// Java: ClusterConnectionStatesTest.testIsPreparingConnection, NetworkClientTest.testConnectionDelay
    #[tokio::test(start_paused = true)]
    async fn a_connection_comes_and_goes() {
        let (mut d, mut rng) = dial();
        let mut now = Instant::now();
        assert_eq!(d.delay(now), Duration::ZERO);
        assert!(!d.is_connecting());
        assert_about(d.connecting(now), 10 * SEC);
        assert!(d.is_connecting());
        d.connected(rng.r#gen());
        assert!(!d.is_connecting());
        now += 15 * SEC;
        d.disconnected(now, rng.r#gen());
        assert!(!d.is_connecting());
        let wait = d.delay(now);
        assert_about(wait, 10 * SEC);
        assert!(d.delay(now + wait / 2) > Duration::ZERO);
        assert_eq!(d.delay(now + wait), Duration::ZERO);
    }

    /// Java: ClusterConnectionStatesTest.testMaxReconnectBackoff, NetworkClientTest.testConnectionDelayDisconnected
    /// Java: ClusterConnectionStatesTest.testExponentialReconnectBackoff
    #[tokio::test(start_paused = true)]
    async fn waits_grow_with_each_failure_and_start_again_after_success() {
        let (mut d, mut rng) = dial();
        let mut now = Instant::now();
        for round in 0..2 {
            for n in 0..100 {
                d.connecting(now);
                d.disconnected(now, rng.r#gen());
                let wait = d.delay(now);
                let expected = (10 * SEC * 2u32.pow(n.min(4))).min(60 * SEC);
                // The maximum is one for the wait with its chance.
                assert!(wait <= 60 * SEC, "{round}");
                assert_about(wait, expected);
                now += wait;
            }
            d.connecting(now);
            d.connected(rng.r#gen());
        }
    }

    /// Java: NetworkClientTest.testConnectionDelayWithNoExponentialBackoff
    /// Java: NetworkClientTest.testConnectionDelayDisconnectedWithNoExponentialBackoff
    #[tokio::test(start_paused = true)]
    async fn a_failed_connection_can_use_a_fixed_reconnect_delay() {
        let config = ClientConfig {
            reconnect_backoff: SEC,
            reconnect_backoff_max: SEC,
            ..ClientConfig::default()
        };
        let mut d = Dial::new(&config, 0.1);
        let mut now = Instant::now();
        assert_eq!(d.delay(now), Duration::ZERO);
        d.connecting(now);
        d.connected(0.9);
        for chance in [0.1, 0.9, 0.1] {
            d.disconnected(now, chance);
            assert_eq!(d.delay(now), SEC);
            assert_eq!(d.delay(now + SEC), Duration::ZERO);
            now += SEC;
            d.connecting(now);
        }
    }

    /// Java: ClusterConnectionStatesTest.testExponentialConnectionSetupTimeout
    #[tokio::test(start_paused = true)]
    async fn attempts_get_more_time_with_each_failure() {
        let (mut d, mut rng) = dial();
        let now = Instant::now();
        for n in 0..4 {
            assert_about(d.connecting(now), 10 * SEC * 2u32.pow(n));
            d.disconnected(now, rng.r#gen());
        }
        assert_about(d.connecting(now), 127 * SEC);
        d.connected(rng.r#gen());
        // The end of a connection that has worked is no reason for more time.
        d.disconnected(now, rng.r#gen());
        assert_about(d.connecting(now), 10 * SEC);
    }

    /// Java: ClusterConnectionStatesTest.testMultipleNodeConnectionStates
    #[tokio::test(start_paused = true)]
    async fn connections_do_not_wait_for_each_other() {
        let ((mut a, mut rng), (mut b, _)) = (dial(), dial());
        let mut now = Instant::now();
        a.connecting(now);
        b.connecting(now);
        a.connected(rng.r#gen());
        b.connected(rng.r#gen());
        a.disconnected(now, rng.r#gen());
        assert!(a.delay(now) > Duration::ZERO);
        assert_eq!(b.delay(now), Duration::ZERO);
        now += a.delay(now);
        b.disconnected(now, rng.r#gen());
        assert_eq!(a.delay(now), Duration::ZERO);
        assert!(b.delay(now) > Duration::ZERO);
    }

    fn ips(all: &[&str]) -> Vec<String> {
        all.iter().map(|a| a.to_string()).collect()
    }

    /// Java: ClusterConnectionStatesTest.testSingleIP
    #[tokio::test(start_paused = true)]
    async fn one_address_is_tried_again() {
        let (mut d, _) = dial();
        assert_eq!(d.address(), None);
        d.resolved(ips(&["127.0.0.1"]));
        assert_eq!(d.address().unwrap(), "127.0.0.1");
        assert_eq!(d.address(), None);
        d.resolved(ips(&["127.0.0.1"]));
        assert_eq!(d.address().unwrap(), "127.0.0.1");
    }

    /// Java: ClusterConnectionStatesTest.testMultipleIPs, ClusterConnectionStatesTest.testSkipLastAttemptedIp
    #[tokio::test(start_paused = true)]
    async fn addresses_are_tried_one_after_the_other() {
        let (mut d, _) = dial();
        let all = ips(&["a", "b"]);
        d.resolved(all.clone());
        assert_eq!(d.address().unwrap(), "a");
        assert_eq!(d.address().unwrap(), "b");
        assert_eq!(d.address(), None);
        // The one that failed last is not the next one.
        d.resolved(ips(&["b", "a"]));
        assert_eq!(d.address().unwrap(), "a");
        assert_eq!(d.address(), None);
    }

    /// Java: ClusterConnectionStatesTest.testHostResolveChange
    #[tokio::test(start_paused = true)]
    async fn a_name_is_looked_up_again_after_a_connection() {
        let (mut d, mut rng) = dial();
        let now = Instant::now();
        d.connecting(now);
        d.resolved(ips(&["a", "b", "c"]));
        assert_eq!(d.address().unwrap(), "a");
        // Not after a failure: there are more.
        d.disconnected(now, rng.r#gen());
        d.connecting(now);
        assert_eq!(d.address().unwrap(), "b");
        d.connected(rng.r#gen());
        d.disconnected(now, rng.r#gen());
        assert_eq!(d.address(), None);
    }
}
