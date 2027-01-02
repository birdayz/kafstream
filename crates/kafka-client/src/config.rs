//! Settings that all parts of the client share (K-22).

use std::sync::Arc;
use std::time::Duration;

use crate::network::{Network, Socket, Tcp};
use crate::security::Security;
use crate::settings::Settings;
use crate::{Error, Result};

/// With the names of Java: `retry_backoff` is `retry.backoff.ms`.
///
/// ```
/// # use kafka_client::ClientConfig;
/// let config = ClientConfig {
///     client_id: "billing".into(),
///     ..ClientConfig::new("kafka-1:9092,kafka-2:9092")
/// };
/// ```
#[derive(Clone)]
pub struct ClientConfig {
    /// `host:port` of some brokers. The others are found with them.
    pub bootstrap_servers: Vec<String>,
    /// For the logs and quotas of the brokers.
    pub client_id: String,
    /// How long one request may take, from when it is sent. Without an answer, the connection is closed.
    pub request_timeout: Duration,
    /// How long a call may take with all its attempts.
    pub default_api_timeout: Duration,
    /// Before the second attempt. It doubles each time up to `retry_backoff_max`, and is 20% more or less by chance.
    /// KIP-848 heartbeats instead use `max.poll.interval.ms` as the jitter factor, even on success,
    /// as in Java 4.1.1. Joining and acknowledging bypass the wait.
    pub retry_backoff: Duration,
    pub retry_backoff_max: Duration,
    /// The same for connections to a broker.
    pub reconnect_backoff: Duration,
    pub reconnect_backoff_max: Duration,
    /// How long it may take until a connection can be used. It doubles with each failure up to the maximum.
    pub socket_connection_setup_timeout: Duration,
    pub socket_connection_setup_timeout_max: Duration,
    /// A connection that nobody has used for so long is closed. `None` keeps it.
    pub connections_max_idle: Option<Duration>,
    /// Metadata is loaded again when it is so old, to find new brokers and partitions.
    pub metadata_max_age: Duration,
    /// A topic that nobody has asked about for so long is forgotten.
    pub metadata_max_idle: Duration,
    /// What to do when no known broker can be reached.
    pub metadata_recovery_strategy: Recovery,
    /// Begins again with `bootstrap_servers` when there was no metadata for so long.
    pub metadata_recovery_rebootstrap_trigger: Duration,
    /// Sizes of the socket buffers. The default of Java is 128 KB to send and 32 or 64 KB to receive. Here it is `None`: the
    /// operating system chooses. A fixed size switches off that Linux makes the buffers as large as the network needs, and with
    /// 64 KB and 20 ms between the machines, no more than 3 MB/s get through.
    pub send_buffer: Option<u32>,
    pub receive_buffer: Option<u32>,
    /// For requests with a write deadline, stop waiting for the answer this long after the deadline.
    /// On Linux this also sets TCP_USER_TIMEOUT for the socket. Neither limit can recall bytes
    /// already sent or bound how long the broker takes to process them.
    pub patience: Option<Duration>,
    pub security: Security,
    /// Where connections, chance and the wall clock come from.
    pub network: Arc<dyn Network>,
}

/// `metadata.recovery.strategy` (KIP-899, KIP-1102)
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Recovery {
    /// Goes on with the brokers that it knows.
    None,
    /// Begins again with `bootstrap_servers`.
    #[default]
    Rebootstrap,
}

impl Default for ClientConfig {
    fn default() -> Self {
        ClientConfig {
            bootstrap_servers: Vec::new(),
            client_id: String::new(),
            request_timeout: Duration::from_secs(30),
            default_api_timeout: Duration::from_secs(60),
            retry_backoff: Duration::from_millis(100),
            retry_backoff_max: Duration::from_secs(1),
            reconnect_backoff: Duration::from_millis(50),
            reconnect_backoff_max: Duration::from_secs(1),
            socket_connection_setup_timeout: Duration::from_secs(10),
            socket_connection_setup_timeout_max: Duration::from_secs(30),
            connections_max_idle: Some(Duration::from_secs(9 * 60)),
            metadata_max_age: Duration::from_secs(5 * 60),
            metadata_max_idle: Duration::from_secs(5 * 60),
            metadata_recovery_strategy: Recovery::default(),
            metadata_recovery_rebootstrap_trigger: Duration::from_secs(5 * 60),
            send_buffer: None,
            receive_buffer: None,
            patience: None,
            security: Security::default(),
            network: Arc::new(Tcp),
        }
    }
}

impl std::fmt::Debug for ClientConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClientConfig")
            .field("bootstrap_servers", &self.bootstrap_servers)
            .field("client_id", &self.client_id)
            .field("security", &self.security)
            .finish_non_exhaustive()
    }
}

impl ClientConfig {
    /// `brokers` are `host:port` with commas between them.
    pub fn new(brokers: &str) -> Self {
        let brokers = brokers.split(',').map(str::trim);
        ClientConfig {
            bootstrap_servers: brokers
                .filter(|b| !b.is_empty())
                .map(String::from)
                .collect(),
            ..ClientConfig::default()
        }
    }

    /// Like [`Self::from_settings`], but for a dedicated Admin client. An explicit
    /// `default.api.timeout.ms` shorter than `request.timeout.ms` is an error.
    /// Only an omitted default can be raised to cover one request.
    /// `bootstrap.resolve.timeout.ms` may be omitted or zero; positive budgets are unsupported.
    pub fn from_admin_settings(all: &mut Settings) -> Result<Self> {
        all.millis("bootstrap.resolve.timeout.ms", ..=0)?;
        let explicit = all.millis("default.api.timeout.ms", ..=i32::MAX as u64)?;
        let mut config = Self::from_settings(all)?;
        if let Some(timeout) = explicit {
            if timeout < config.request_timeout {
                return Err(Error::Config(
                    "default.api.timeout.ms must be no smaller than request.timeout.ms".into(),
                ));
            }
            config.default_api_timeout = timeout;
        } else {
            config.default_api_timeout = config.default_api_timeout.max(config.request_timeout);
        }
        Ok(config)
    }

    /// Takes its settings out of `all`. What is left there is for others, see [`Settings`].
    pub fn from_settings(all: &mut Settings) -> Result<Self> {
        let mut c = ClientConfig::default();
        let or = |value: Option<Duration>, field: &mut Duration| {
            if let Some(value) = value {
                *field = value;
            }
        };
        c.bootstrap_servers = all.list("bootstrap.servers").unwrap_or_default();
        c.client_id = all.text("client.id").unwrap_or_default();
        or(
            all.millis("request.timeout.ms", ..=i32::MAX as u64)?,
            &mut c.request_timeout,
        );
        or(
            all.millis("default.api.timeout.ms", ..)?,
            &mut c.default_api_timeout,
        );
        or(
            all.millis("retry.backoff.ms", ..=i64::MAX as u64)?,
            &mut c.retry_backoff,
        );
        or(
            all.millis("retry.backoff.max.ms", ..=i64::MAX as u64)?,
            &mut c.retry_backoff_max,
        );
        if c.retry_backoff > c.retry_backoff_max {
            tracing::warn!(
                "retry.backoff.ms is more than retry.backoff.max.ms, so all waits are as long as the latter"
            );
        }
        let first = all.millis("reconnect.backoff.ms", ..)?;
        let most = all.millis("reconnect.backoff.max.ms", ..)?;
        or(first, &mut c.reconnect_backoff);
        // Who sets only the first one wants it to stay as it is.
        or(most.or(first), &mut c.reconnect_backoff_max);
        or(
            all.millis("socket.connection.setup.timeout.ms", ..)?,
            &mut c.socket_connection_setup_timeout,
        );
        or(
            all.millis("socket.connection.setup.timeout.max.ms", ..)?,
            &mut c.socket_connection_setup_timeout_max,
        );
        if let Some(ms) = all.number("connections.max.idle.ms", i64::MIN..)? {
            // Negative means never.
            c.connections_max_idle = u64::try_from(ms).ok().map(Duration::from_millis);
        }
        or(
            all.millis("metadata.max.age.ms", ..)?,
            &mut c.metadata_max_age,
        );
        or(
            all.millis("metadata.max.idle.ms", 5000..)?,
            &mut c.metadata_max_idle,
        );
        if let Some(strategy) = all.text("metadata.recovery.strategy") {
            c.metadata_recovery_strategy = match strategy.to_ascii_lowercase().as_str() {
                "none" => Recovery::None,
                "rebootstrap" => Recovery::Rebootstrap,
                _ => {
                    return Err(Error::Config(format!(
                        "metadata.recovery.strategy is {strategy:?}, and not none or rebootstrap"
                    )));
                }
            };
        }
        or(
            all.millis("metadata.recovery.rebootstrap.trigger.ms", ..)?,
            &mut c.metadata_recovery_rebootstrap_trigger,
        );
        for (name, field) in [
            ("send.buffer.bytes", &mut c.send_buffer),
            ("receive.buffer.bytes", &mut c.receive_buffer),
        ] {
            if let Some(size) = all.number(name, -1..=i32::MAX)? {
                *field = u32::try_from(size).ok();
            }
        }
        match all.text("client.dns.lookup").as_deref() {
            None | Some("use_all_dns_ips") => {}
            Some(other) => {
                return Err(Error::Config(format!(
                    "client.dns.lookup is {other:?}, and only use_all_dns_ips is supported"
                )));
            }
        }
        Ok(c)
    }

    pub(crate) fn socket(&self) -> Socket {
        Socket {
            send_buffer: self.send_buffer,
            receive_buffer: self.receive_buffer,
            patience: self.patience,
        }
    }

    /// Hosts and ports of `bootstrap_servers`.
    pub(crate) fn brokers(&self) -> Result<Vec<(String, u16)>> {
        let all: Result<Vec<_>> = self
            .bootstrap_servers
            .iter()
            .map(|b| host_and_port(b))
            .collect();
        match all? {
            none if none.is_empty() => Err(Error::Config("bootstrap.servers is empty".into())),
            all => Ok(all),
        }
    }
}

/// `host:port`, `[ipv6]:port`, and with something like `SSL://` before it, which does not matter.
fn host_and_port(url: &str) -> Result<(String, u16)> {
    let wrong = |why| Error::Config(format!("bootstrap.servers has {url:?}: {why}"));
    let rest = url.split_once("://").map_or(url, |(_, rest)| rest);
    let (host, port) = rest
        .rsplit_once(':')
        .ok_or_else(|| wrong("there is no port"))?;
    let port = port
        .parse()
        .map_err(|_| wrong("the port is not a number up to 65535"))?;
    let ipv6 = host.strip_prefix('[').and_then(|h| h.strip_suffix(']'));
    let host = ipv6.unwrap_or(host);
    let valid = |c: char| c.is_ascii_alphanumeric() || "-%._:".contains(c);
    if host.is_empty() || !host.chars().all(valid) {
        return Err(wrong("there is no host"));
    }
    if ipv6.is_none() && host.contains(':') {
        return Err(wrong("an IPv6 address needs brackets around it"));
    }
    Ok((host.to_string(), port))
}

#[cfg(test)]
mod tests {
    //! Ported from Apache Kafka, see `tests/java/LICENSE-kafka`.

    use super::*;

    fn read(all: &[(&str, &str)]) -> Result<ClientConfig> {
        let mut settings = all.iter().copied().collect::<Settings>();
        let config = ClientConfig::from_settings(&mut settings)?;
        settings.finish()?;
        Ok(config)
    }

    fn brokers(all: &[&str]) -> Result<Vec<(String, u16)>> {
        ClientConfig::new(&all.join(",")).brokers()
    }

    /// Java: ClientUtilsTest.testParseAndValidateAddresses, ClientUtilsTest.testValidBrokerAddress
    #[test]
    fn addresses_of_brokers() {
        let ok = |url, host: &str, port| {
            assert_eq!(
                brokers(&[url]).unwrap(),
                [(host.to_string(), port)],
                "{url}"
            );
        };
        ok("127.0.0.1:8000", "127.0.0.1", 8000);
        ok("localhost:8080", "localhost", 8080);
        ok("[::1]:8000", "::1", 8000);
        ok(
            "[2001:db8:85a3:8d3:1319:8a2e:370:7348]:1234",
            "2001:db8:85a3:8d3:1319:8a2e:370:7348",
            1234,
        );
        ok("PLAINTEXT://mydomain.com:10000", "mydomain.com", 10000);
        let all = brokers(&["mydomain.com:8080", "localhost:10000"]).unwrap();
        assert_eq!(all[0], ("mydomain.com".into(), 8080));
        assert_eq!(all[1], ("localhost".into(), 10000));
    }

    /// Java: ClientUtilsTest.testInvalidConfig, ClientUtilsTest.testNoPort, ClientUtilsTest.testInvalidPort
    /// Java: ClientUtilsTest.testInvalidBrokerAddress
    #[test]
    fn wrong_addresses_are_errors() {
        for url in [
            "localhost:10000?",
            "127.0.0.1",
            "localhost:70000",
            "localhost:-1",
            "local_host::9092",
            "",
        ] {
            assert!(matches!(brokers(&[url]), Err(Error::Config(_))), "{url}");
        }
    }

    /// Java: CommonClientConfigsTest.testExponentialBackoffDefaults
    #[test]
    fn who_sets_only_the_first_backoff_has_no_growth() {
        let ms = Duration::from_millis;
        let both = |c: ClientConfig| (c.reconnect_backoff, c.reconnect_backoff_max);
        assert_eq!(both(read(&[]).unwrap()), (ms(50), ms(1000)));
        let c = read(&[("reconnect.backoff.ms", "123")]).unwrap();
        assert_eq!(both(c), (ms(123), ms(123)));
        let c = read(&[
            ("reconnect.backoff.ms", "123"),
            ("reconnect.backoff.max.ms", "12345"),
        ]);
        assert_eq!(both(c.unwrap()), (ms(123), ms(12345)));
    }

    /// Java: KafkaProducerTest.testOsDefaultSocketBufferSizes, KafkaProducerTest.testInvalidSocketSendBufferSize,
    /// Java: KafkaProducerTest.testInvalidSocketReceiveBufferSize
    #[test]
    fn socket_buffer_limits_allow_the_os_default_but_not_other_negative_values() {
        let c = read(&[("send.buffer.bytes", "-1"), ("receive.buffer.bytes", "-1")]).unwrap();
        let socket = c.socket();
        assert_eq!((socket.send_buffer, socket.receive_buffer), (None, None));
        for name in ["send.buffer.bytes", "receive.buffer.bytes"] {
            assert!(
                matches!(read(&[(name, "-2")]), Err(Error::Config(_))),
                "{name}"
            );
        }
    }

    /// Java: AdminClientConfigTest.testDefaultMetadataRecoveryStrategy, AdminClientConfigTest.testInvalidMetadataRecoveryStrategy
    /// Java: ProducerConfigTest.testDefaultMetadataRecoveryStrategy, ProducerConfigTest.testInvalidMetadataRecoveryStrategy
    /// Java: ConsumerConfigTest.testDefaultMetadataRecoveryStrategy, ConsumerConfigTest.testInvalidMetadataRecoveryStrategy
    #[test]
    fn metadata_recovery_and_its_errors_are_shared_by_all_clients() {
        assert_eq!(
            read(&[]).unwrap().metadata_recovery_strategy,
            Recovery::Rebootstrap
        );
        let name = "metadata.recovery.strategy";
        let error = read(&[(name, "abc")]).unwrap_err();
        assert!(matches!(error, Error::Config(message) if message.contains(name)));
    }

    #[test]
    fn settings_are_checked() {
        let c = read(&[
            ("bootstrap.servers", "a:1, b:2"),
            ("connections.max.idle.ms", "-1"),
            ("receive.buffer.bytes", "65536"),
            ("send.buffer.bytes", "-1"),
            ("metadata.recovery.strategy", "NONE"),
        ]);
        let c = c.unwrap();
        assert_eq!(c.bootstrap_servers, ["a:1", "b:2"]);
        assert_eq!(c.connections_max_idle, None);
        assert_eq!((c.send_buffer, c.receive_buffer), (None, Some(65536)));
        assert_eq!(c.metadata_recovery_strategy, Recovery::None);
        for wrong in [
            ("metadata.max.idle.ms", "4999"),
            ("request.timeout.ms", "-1"),
            ("receive.buffer.bytes", "-2"),
            ("metadata.recovery.strategy", "maybe"),
            ("client.dns.lookup", "default"),
            ("retries.backoff.ms", "1"),
        ] {
            assert!(matches!(read(&[wrong]), Err(Error::Config(_))), "{wrong:?}");
        }
    }
}
