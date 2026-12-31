//! The settings of a [`Consumer`](super::Consumer): names, defaults and limits are those of `ConsumerConfig` in Java (K-22).

use std::time::Duration;

use crate::assignor::Strategy;
use crate::fetcher::IsolationLevel;
use crate::settings::Settings;
use crate::{Error, Result};

/// How members of a group agree on who gets what.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum GroupProtocol {
    /// One of the members assigns. Works with every broker.
    #[default]
    Classic,
    /// The broker assigns (KIP-848). Needs Apache Kafka 4.0, or 4.1 for patterns.
    Consumer,
}

/// Where to begin in a partition for which the group has committed nothing, or if the position is not there any more.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OffsetReset {
    Earliest,
    #[default]
    Latest,
    /// With the records of the last hour, for example.
    ByDuration(Duration),
    /// That is an error.
    None,
}

impl OffsetReset {
    /// `earliest`, `latest`, `none`, or `by_duration:` with an ISO 8601 duration such as `P1DT2H`.
    pub fn parse(text: &str) -> Result<Self> {
        match text {
            "earliest" => Ok(OffsetReset::Earliest),
            "latest" => Ok(OffsetReset::Latest),
            "none" => Ok(OffsetReset::None),
            _ => text
                .strip_prefix("by_duration:")
                .and_then(iso_duration)
                .map(OffsetReset::ByDuration)
                .ok_or_else(|| invalid("auto.offset.reset", text)),
        }
    }
}

/// `PnDTnHnMn.nS`. Every part may be missing, but not all of them.
fn iso_duration(text: &str) -> Option<Duration> {
    let text = text.to_ascii_uppercase();
    let (days, time) = match text.strip_prefix('P')?.split_once('T') {
        Some((_, "")) => return None,
        Some(parts) => parts,
        None => (text.strip_prefix('P')?, ""),
    };
    let mut total = Duration::ZERO;
    let mut found = false;
    for (mut rest, units) in [
        (days, &[('D', 86_400)][..]),
        (time, &[('H', 3_600), ('M', 60), ('S', 1)]),
    ] {
        for &(unit, seconds) in units {
            let Some((number, after)) = rest.split_once(unit) else {
                continue;
            };
            rest = after;
            found = true;
            let (whole, fraction) = match number.split_once('.') {
                Some((whole, fraction)) if unit == 'S' && fraction.len() <= 9 => (whole, fraction),
                Some(_) => return None,
                None => (number, ""),
            };
            let digits = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
            if whole.is_empty() || !digits(whole) || !digits(fraction) {
                return None;
            }
            let whole: u64 = whole.parse().ok()?;
            let nanos: u32 = format!("{fraction:0<9}").parse().ok()?;
            total = total.checked_add(Duration::new(whole.checked_mul(seconds)?, nanos))?;
        }
        if !rest.is_empty() {
            return None;
        }
    }
    found.then_some(total)
}

#[derive(Debug, Clone, PartialEq)]
pub struct ConsumerConfig {
    /// `group.id`. Without one, there is only [`assign`](super::Consumer::assign), and nothing can be committed.
    pub group_id: Option<String>,
    /// `group.instance.id`: a static member. If it comes back within the session timeout, nobody else is disturbed. It
    /// does not leave the group when it is closed.
    pub group_instance_id: Option<String>,
    /// `group.protocol`
    pub group_protocol: GroupProtocol,
    /// `group.remote.assignor`, only with [`GroupProtocol::Consumer`]. Without one, the broker chooses.
    pub group_remote_assignor: Option<String>,
    /// `session.timeout.ms`, only with [`GroupProtocol::Classic`]
    pub session_timeout: Duration,
    /// `heartbeat.interval.ms`, only with [`GroupProtocol::Classic`]
    pub heartbeat_interval: Duration,
    /// `partition.assignment.strategy`, only with [`GroupProtocol::Classic`]. The group uses the first one that all
    /// members have.
    pub partition_assignment_strategy: Vec<Strategy>,
    /// `max.poll.interval.ms`: who does not ask for records for so long loses its partitions.
    pub max_poll_interval: Duration,
    /// `max.poll.records`: the most records to return at once, across all partitions.
    pub max_poll_records: usize,
    /// `enable.auto.commit`: what [`poll`](super::Consumer::poll) has returned is committed by later calls. `None` is yes
    /// for a consumer with a group.
    pub enable_auto_commit: Option<bool>,
    /// `auto.commit.interval.ms`
    pub auto_commit_interval: Duration,
    /// `auto.offset.reset`
    pub auto_offset_reset: OffsetReset,
    /// `isolation.level`
    pub isolation_level: IsolationLevel,
    /// `fetch.min.bytes`
    pub fetch_min_bytes: i32,
    /// `fetch.max.bytes`
    pub fetch_max_bytes: i32,
    /// `fetch.max.wait.ms`
    pub fetch_max_wait: Duration,
    /// `max.partition.fetch.bytes`
    pub max_partition_fetch_bytes: i32,
    /// `check.crcs`
    pub check_crcs: bool,
    /// `client.rack`
    pub client_rack: Option<String>,
    /// `allow.auto.create.topics`
    pub allow_auto_create_topics: bool,
    /// `exclude.internal.topics`: patterns do not match them.
    pub exclude_internal_topics: bool,
}

impl Default for ConsumerConfig {
    fn default() -> Self {
        ConsumerConfig {
            group_id: None,
            group_instance_id: None,
            group_protocol: GroupProtocol::Classic,
            group_remote_assignor: None,
            session_timeout: Duration::from_secs(45),
            heartbeat_interval: Duration::from_secs(3),
            partition_assignment_strategy: vec![Strategy::Range, Strategy::CooperativeSticky],
            max_poll_interval: Duration::from_secs(300),
            max_poll_records: 500,
            enable_auto_commit: None,
            auto_commit_interval: Duration::from_secs(5),
            auto_offset_reset: OffsetReset::Latest,
            isolation_level: IsolationLevel::ReadUncommitted,
            fetch_min_bytes: 1,
            fetch_max_bytes: 50 << 20,
            fetch_max_wait: Duration::from_millis(500),
            max_partition_fetch_bytes: 1 << 20,
            check_crcs: true,
            client_rack: None,
            allow_auto_create_topics: true,
            exclude_internal_topics: true,
        }
    }
}

fn invalid(name: &str, value: &str) -> Error {
    Error::Config(format!("invalid value {value:?} for {name}"))
}

/// Only the broker decides about these in the new protocol.
const CLASSIC_ONLY: [&str; 3] = [
    "partition.assignment.strategy",
    "heartbeat.interval.ms",
    "session.timeout.ms",
];

impl ConsumerConfig {
    /// The defaults for a member of this group.
    pub fn group(id: impl Into<String>) -> Self {
        ConsumerConfig {
            group_id: Some(id.into()),
            ..Self::default()
        }
    }

    /// Takes the settings of a consumer out of these. Their names are those of Java.
    pub fn from_settings(settings: &mut Settings) -> Result<Self> {
        // All numbers of Java have 32 bits here.
        const MOST: u64 = i32::MAX as u64;
        let mut config = Self::default();
        let mut given = Vec::new();
        if let Some(id) = settings.text("group.id") {
            config.group_id = Some(id);
        }
        if let Some(id) = settings.text("group.instance.id") {
            config.group_instance_id = Some(id);
        }
        if let Some(protocol) = settings.text("group.protocol") {
            config.group_protocol = match protocol.to_ascii_lowercase().as_str() {
                "classic" => GroupProtocol::Classic,
                "consumer" => GroupProtocol::Consumer,
                _ => return Err(invalid("group.protocol", &protocol)),
            };
        }
        if let Some(names) = settings.list("partition.assignment.strategy") {
            const NAME: &str = "partition.assignment.strategy";
            let strategies = names
                .iter()
                .map(|s| strategy(s).ok_or_else(|| invalid(NAME, s)));
            config.partition_assignment_strategy = strategies.collect::<Result<_>>()?;
            if !names.is_empty() {
                given.push(NAME);
            }
        }
        if let Some(text) = settings.text("auto.offset.reset") {
            config.auto_offset_reset = OffsetReset::parse(&text)?;
        }
        if let Some(text) = settings.text("isolation.level") {
            config.isolation_level = match text.to_ascii_lowercase().as_str() {
                "read_uncommitted" => IsolationLevel::ReadUncommitted,
                "read_committed" => IsolationLevel::ReadCommitted,
                _ => return Err(invalid("isolation.level", &text)),
            };
        }
        let mut text = |name: &str| settings.text(name).filter(|t| !t.is_empty());
        config.group_remote_assignor = text("group.remote.assignor");
        config.client_rack = text("client.rack");
        for (name, least, field) in [
            ("session.timeout.ms", 0, &mut config.session_timeout),
            ("heartbeat.interval.ms", 0, &mut config.heartbeat_interval),
            ("max.poll.interval.ms", 1, &mut config.max_poll_interval),
            (
                "auto.commit.interval.ms",
                0,
                &mut config.auto_commit_interval,
            ),
            ("fetch.max.wait.ms", 0, &mut config.fetch_max_wait),
        ] {
            if let Some(time) = settings.millis(name, least..=MOST)? {
                *field = time;
                if CLASSIC_ONLY.contains(&name) {
                    given.push(name);
                }
            }
        }
        for (name, field) in [
            ("fetch.min.bytes", &mut config.fetch_min_bytes),
            ("fetch.max.bytes", &mut config.fetch_max_bytes),
            (
                "max.partition.fetch.bytes",
                &mut config.max_partition_fetch_bytes,
            ),
        ] {
            if let Some(bytes) = settings.number(name, 0..=i32::MAX)? {
                *field = bytes;
            }
        }
        if let Some(n) = settings.number("max.poll.records", 1..=i32::MAX)? {
            config.max_poll_records = n as usize;
        }
        config.enable_auto_commit = settings.flag("enable.auto.commit")?;
        for (name, field) in [
            ("check.crcs", &mut config.check_crcs),
            (
                "allow.auto.create.topics",
                &mut config.allow_auto_create_topics,
            ),
            (
                "exclude.internal.topics",
                &mut config.exclude_internal_topics,
            ),
        ] {
            if let Some(yes) = settings.flag(name)? {
                *field = yes;
            }
        }
        if config.group_protocol == GroupProtocol::Consumer && !given.is_empty() {
            return Err(Error::Config(format!(
                "{} cannot be set when group.protocol=CONSUMER",
                given.join(", ")
            )));
        }
        config.check()?;
        Ok(config)
    }

    /// Whether positions are committed without being asked.
    pub fn auto_commit(&self) -> bool {
        self.enable_auto_commit.unwrap_or(self.group_id.is_some())
    }

    /// What cannot work together.
    pub(super) fn check(&self) -> Result<()> {
        let problem = |text: &str| Err(Error::Config(text.to_string()));
        let default = Self::default();
        if !(1..=i32::MAX as usize).contains(&self.max_poll_records) {
            return problem("max.poll.records must be a positive 32-bit integer");
        }
        if self.group_id.as_ref().is_some_and(|g| g.trim().is_empty()) {
            return problem("group.id must not be empty");
        }
        if self.group_id.is_none() && self.auto_commit() {
            return problem("enable.auto.commit needs a group.id");
        }
        if let Some(id) = &self.group_instance_id {
            let allowed = |c: char| c.is_ascii_alphanumeric() || "._-".contains(c);
            if id.is_empty()
                || id == "."
                || id == ".."
                || id.len() > 249
                || !id.chars().all(allowed)
            {
                return Err(invalid("group.instance.id", id));
            }
        }
        match self.group_protocol {
            GroupProtocol::Classic if self.group_remote_assignor.is_some() => {
                problem("group.remote.assignor cannot be set when group.protocol=CLASSIC")
            }
            GroupProtocol::Classic if self.heartbeat_interval >= self.session_timeout => {
                problem("heartbeat.interval.ms must be lower than session.timeout.ms")
            }
            GroupProtocol::Consumer
                if self.session_timeout != default.session_timeout
                    || self.heartbeat_interval != default.heartbeat_interval
                    || self.partition_assignment_strategy
                        != default.partition_assignment_strategy =>
            {
                Err(Error::Config(format!(
                    "{} cannot be set when group.protocol=CONSUMER",
                    CLASSIC_ONLY.join(", ")
                )))
            }
            _ => Ok(()),
        }
    }
}

/// By the name in the protocol, or by that of the class in Java.
fn strategy(name: &str) -> Option<Strategy> {
    let class = name.strip_prefix("org.apache.kafka.clients.consumer.");
    match class.unwrap_or(name) {
        "RangeAssignor" => Some(Strategy::Range),
        "RoundRobinAssignor" => Some(Strategy::RoundRobin),
        "StickyAssignor" => Some(Strategy::Sticky),
        "CooperativeStickyAssignor" => Some(Strategy::CooperativeSticky),
        name => Strategy::from_name(name),
    }
}
