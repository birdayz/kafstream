//! What a run consists of. All of it follows from a seed, and it is plain data, so that parts can be left out to find
//! the smallest run that still fails.

use std::fmt::{self, Write};

use fastrand::Rng;
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::ApiKey;
use serde::{Deserialize, Serialize};

use crate::faults::answers::possible;
use crate::faults::{APIS, Fault, Happens, Kind, Rule, What, Which};
use crate::history::Tp;
use crate::kafka::BROKERS;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Plan {
    /// For everything that is left to chance: how long things take, and in which order they are done.
    pub seed: u64,
    /// Whether the cluster advertises transaction.version 2.
    #[serde(default)]
    pub transaction_v2: bool,
    /// The number of partitions of each topic.
    pub topics: Vec<i32>,
    /// Whether connections break and replicas are missing now and then, in addition to `faults`.
    pub chance: bool,
    /// So many bytes fit into a connection.
    pub buffer: usize,
    pub clients: Vec<Client>,
    pub faults: Vec<Fault>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Client {
    /// Stays the same if others are left out.
    pub name: u32,
    /// Milliseconds.
    pub starts: u32,
    /// So far is its clock ahead, in milliseconds.
    pub clock: i64,
    pub role: Role,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Role {
    /// Writes with a `BatchProducer`.
    Batches(Batches),
    /// Writes with a `Producer`.
    Records(Records),
    /// Reads with a `Consumer`, alone or in a group.
    Consumer(Consumer),
    /// Reads a topic with a `Fetcher`, until nothing more comes.
    Reader(Reader),
    /// Is a member of a group, and writes a result for each record, in one transaction with the offsets.
    Worker(Worker),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Batches {
    pub transactional: bool,
    pub timeout_ms: u32,
    pub codec: u8,
    pub steps: Vec<Step>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Records {
    pub transactional: bool,
    pub idempotent: bool,
    /// 0, 1, or everything else for all.
    pub acks: i8,
    /// Leaves the partition to the producer.
    pub any_partition: bool,
    pub timeout_ms: u32,
    pub codec: u8,
    pub batch_size: u32,
    pub linger_ms: u32,
    pub buffer_memory: u32,
    pub max_block_ms: u32,
    pub request_timeout_ms: u32,
    pub delivery_timeout_ms: u32,
    pub in_flight: u8,
    pub steps: Vec<Step>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Consumer {
    /// Without one, it has all partitions of its topics.
    pub group: Option<u8>,
    /// The broker assigns partitions to this group (KIP-848).
    #[serde(default)]
    pub consumer_protocol: bool,
    pub topics: Vec<u8>,
    /// Writes a result for each record to this topic, in one transaction with the offsets.
    pub to: Option<u8>,
    pub timeout_ms: u32,
    /// Numbers of `Strategy::ALL`.
    pub strategies: Vec<u8>,
    pub is_static: bool,
    pub session_ms: u32,
    pub max_poll_ms: u32,
    pub max_poll_records: u32,
    pub committed: bool,
    /// Without it, the application commits.
    pub auto_commit_ms: Option<u32>,
    pub fetch: Fetch,
    /// So often in 100 calls.
    pub pauses: u8,
    pub longest_pause_ms: u32,
    pub cancels: u8,
    pub commits: u8,
    pub async_commits: u8,
    pub seeks: u8,
    /// Whether it says goodbye before it is dropped.
    pub closes: bool,
    /// As with a [`Worker`].
    pub shifts: Vec<(u32, u32)>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Step {
    pub what: Do,
    /// Does not wait any more after so many polls.
    pub cancel: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Do {
    Send(Vec<Part>),
    Flush,
    End {
        commit: bool,
        /// If it was cancelled: whether to ask again, or to begin again with a new producer.
        again: bool,
    },
    Pause(u32),
    /// Without waiting for anything.
    Reopen,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Part {
    pub to: Tp,
    pub count: u8,
    pub size: u32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Reader {
    pub topic: u8,
    pub committed: bool,
    pub fetch: Fetch,
    /// So often in 100 chunks.
    pub pauses: u8,
    pub subscribes_again: u8,
    pub cancels: u8,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Fetch {
    pub partition_max_bytes: i32,
    pub max_bytes: i32,
    pub buffered: usize,
    pub max_wait_ms: u32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Worker {
    pub group: u8,
    pub from: u8,
    pub to: u8,
    pub session_ms: u32,
    pub is_static: bool,
    pub timeout_ms: u32,
    /// Stays and is away for so many milliseconds. After that, it stays until the end.
    pub shifts: Vec<(u32, u32)>,
    pub fetch: Fetch,
}

fn one_in(r: &mut Rng, n: u32) -> bool {
    r.u32(..n) == 0
}

impl Fetch {
    fn random(r: &mut Rng) -> Self {
        Fetch {
            partition_max_bytes: r.i32(1..8000),
            max_bytes: r.i32(1..16000),
            buffered: r.usize(1..4),
            max_wait_ms: r.u32(1..500),
        }
    }
}

impl Plan {
    pub fn new(seed: u64) -> Self {
        // Independent of the workload: it can also be replayed with fixed protocols.
        let mut protocols = Rng::with_seed(!seed);
        Self::with_protocols(seed, protocols.bool(), protocols.bool())
    }

    pub fn with_protocols(seed: u64, transaction_v2: bool, consumer_protocol: bool) -> Self {
        let r = &mut Rng::with_seed(seed);
        let mut topics: Vec<i32> = (0..r.i32(1..=3)).map(|_| r.i32(1..=4)).collect();
        let inputs = topics.len();
        let length = r.u32(2_000..30_000);
        let mut clients = Vec::new();
        let mut add = |r: &mut Rng, role| {
            let name = clients.len() as u32;
            let starts = if one_in(r, 3) { r.u32(..length / 2) } else { 0 };
            // Clocks are not the same everywhere.
            let clock = if one_in(r, 3) {
                r.i64(-30_000..30_000)
            } else {
                0
            };
            clients.push(Client {
                name,
                starts,
                clock,
                role,
            });
        };
        for _ in 0..r.u8(1..=3) {
            let role = match one_in(r, 3) {
                true => Role::Batches(Batches::random(r, &topics, length)),
                false => Role::Records(Records::random(r, &topics, length)),
            };
            add(r, role);
        }
        if !one_in(r, 3) {
            let mut of: Vec<u8> = (0..inputs as u8).filter(|_| r.bool()).collect();
            if of.is_empty() {
                of.push(0);
            }
            let to = one_in(r, 3).then(|| {
                topics.push(r.i32(1..=4));
                topics.len() as u8 - 1
            });
            let group = Consumer::random(r, length, of, Some(1), to);
            for _ in 0..r.u8(1..=4) {
                let member = Consumer::random(r, length, group.topics.clone(), group.group, to);
                let member = Consumer {
                    consumer_protocol,
                    strategies: group.strategies.clone(),
                    committed: group.committed,
                    ..member
                };
                add(r, Role::Consumer(member));
            }
        }
        if one_in(r, 3) {
            let from = r.usize(..inputs);
            let to = topics.len() as u8;
            topics.push(topics[from]);
            for _ in 0..r.u8(1..=3) {
                let mut shifts = Vec::new();
                while one_in(r, 3) {
                    shifts.push((r.u32(..length), r.u32(..length / 2)));
                }
                let worker = Worker {
                    group: 0,
                    from: from as u8,
                    to,
                    session_ms: r.u32(6_000..15_000),
                    is_static: one_in(r, 3),
                    timeout_ms: r.u32(5_000..60_000),
                    shifts,
                    fetch: Fetch::random(r),
                };
                add(r, Role::Worker(worker));
            }
        }
        for _ in 0..r.u8(1..=2) {
            if r.bool() {
                let mut of: Vec<u8> = (0..topics.len() as u8).filter(|_| one_in(r, 3)).collect();
                if of.is_empty() {
                    of.push(r.u8(..topics.len() as u8));
                }
                let role = Consumer::random(r, length, of, None, None);
                add(r, Role::Consumer(role));
                continue;
            }
            let reader = Reader {
                topic: r.usize(..topics.len()) as u8,
                committed: r.bool(),
                fetch: Fetch::random(r),
                pauses: r.u8(..30),
                subscribes_again: r.u8(..10),
                cancels: r.u8(..30),
            };
            add(r, Role::Reader(reader));
        }
        let quiet = one_in(r, 10);
        if quiet {
            // Nobody may be too slow for a transaction.
            for c in &mut clients {
                match &mut c.role {
                    Role::Batches(b) => b.timeout_ms = 120_000,
                    Role::Worker(w) => w.timeout_ms = 120_000,
                    Role::Records(p) => {
                        p.timeout_ms = 120_000;
                        p.max_block_ms = 60_000;
                        p.request_timeout_ms = 30_000;
                        p.delivery_timeout_ms = 120_000;
                    }
                    Role::Consumer(c) => {
                        c.timeout_ms = 120_000;
                        c.max_poll_ms = 300_000;
                        c.session_ms = 45_000;
                    }
                    Role::Reader(_) => {}
                }
            }
        }
        let mut faults = match quiet {
            true => Vec::new(),
            false => random_faults(r, clients.len() as u32, length, consumer_protocol),
        };
        let is_static = |c: &Client| matches!(&c.role, Role::Consumer(c) if c.is_static && c.group.is_some() && !c.consumer_protocol);
        if !faults.is_empty() && clients.iter().any(is_static) {
            // Not later than the rest is over: whatever else goes wrong keeps its time.
            let calm = faults.iter().map(Fault::end).max().unwrap_or(0);
            faults.extend(refused_description(seed, calm));
        }
        faults.sort_by_key(|f| f.at);
        Plan {
            seed,
            transaction_v2,
            topics,
            chance: !quiet && one_in(r, 2),
            buffer: match r.u8(..4) {
                0 => r.usize(1..100),
                1 => r.usize(100..5_000),
                _ => 1 << 16,
            },
            clients,
            faults,
        }
    }

    /// When everything that is planned to go wrong is over.
    pub fn calm_at(&self) -> u32 {
        self.faults.iter().map(Fault::end).max().unwrap_or(0)
    }

    pub fn has_faults(&self) -> bool {
        self.chance || !self.faults.is_empty()
    }

    /// Whether a request can arrive after the next one, on another connection.
    pub fn can_be_late(&self) -> bool {
        let is_late = |f: &Fault| matches!(&f.what, What::Request(r) if matches!(r.happens, Happens::Late(_)));
        self.chance || self.faults.iter().any(is_late)
    }

    /// How many clients, faults and steps there are.
    pub fn size(&self) -> (usize, usize, usize) {
        let steps = self.clients.iter().map(|c| match &c.role {
            Role::Batches(b) => b.steps.len(),
            Role::Records(b) => b.steps.len(),
            Role::Reader(_) => 0,
            Role::Worker(w) => w.shifts.len(),
            Role::Consumer(w) => w.shifts.len(),
        });
        (self.clients.len(), self.faults.len(), steps.sum())
    }
}

impl Batches {
    fn random(r: &mut Rng, topics: &[i32], length: u32) -> Self {
        let transactional = r.bool();
        Batches {
            transactional,
            timeout_ms: r.u32(5_000..60_000),
            codec: r.u8(..5),
            steps: random_steps(r, topics, length, transactional),
        }
    }
}

impl Records {
    fn random(r: &mut Rng, topics: &[i32], length: u32) -> Self {
        let transactional = one_in(r, 3);
        let idempotent = transactional || !one_in(r, 4);
        let linger_ms = r.u32(..100) * u32::from(r.bool());
        let request_timeout_ms = r.u32(1_000..30_000);
        Records {
            transactional,
            idempotent,
            acks: match idempotent {
                true => -1,
                false => r.i8(-1..=1),
            },
            any_partition: r.bool(),
            timeout_ms: r.u32(5_000..60_000),
            codec: r.u8(..5),
            batch_size: [0, r.u32(1..500), 16_384][r.usize(..3)],
            linger_ms,
            // Not always enough for everything at once.
            buffer_memory: r.u32(25_000..500_000),
            max_block_ms: r.u32(1_000..60_000),
            request_timeout_ms,
            delivery_timeout_ms: linger_ms + request_timeout_ms + r.u32(..60_000),
            in_flight: match idempotent {
                true => r.u8(1..=5),
                false => r.u8(1..10),
            },
            steps: random_steps(r, topics, length, transactional),
        }
    }
}

impl Consumer {
    fn random(
        r: &mut Rng,
        length: u32,
        topics: Vec<u8>,
        group: Option<u8>,
        to: Option<u8>,
    ) -> Self {
        let mut shifts = Vec::new();
        while group.is_some() && one_in(r, 3) {
            shifts.push((r.u32(..length), r.u32(..length / 2)));
        }
        let session_ms = r.u32(6_000..20_000);
        Consumer {
            group,
            consumer_protocol: false,
            topics,
            to,
            timeout_ms: r.u32(5_000..60_000),
            strategies: match r.u8(..6) {
                0 => vec![0, 3],
                1 => vec![0],
                2 => vec![1],
                3 => vec![2],
                _ => vec![3],
            },
            is_static: group.is_some() && one_in(r, 4),
            session_ms,
            max_poll_ms: if one_in(r, 3) { session_ms } else { 60_000 },
            max_poll_records: r.u32(1..100),
            // Results are only right if they come from what is committed.
            committed: to.is_some() || r.bool(),
            auto_commit_ms: match group {
                Some(_) if to.is_none() => r.bool().then(|| r.u32(1..3_000)),
                _ => None,
            },
            fetch: Fetch::random(r),
            pauses: r.u8(..30),
            longest_pause_ms: if one_in(r, 5) { 15_000 } else { 500 },
            cancels: r.u8(..30),
            commits: r.u8(..=100),
            async_commits: r.u8(..=100) * u8::from(r.bool()),
            seeks: r.u8(..20) * u8::from(r.bool()),
            closes: !one_in(r, 3),
            shifts,
        }
    }
}

fn random_steps(r: &mut Rng, topics: &[i32], length: u32, transactional: bool) -> Vec<Step> {
    let count = r.usize(3..60);
    let pause = 2 * length / count as u32;
    let cancels = r.u8(..20) * u8::from(r.bool());
    let big = one_in(r, 5);
    let mut steps = Vec::new();
    for _ in 0..count {
        let what = match r.u8(..20) {
            0..10 => {
                let mut parts: Vec<Part> = Vec::new();
                for _ in 0..r.u8(1..=4) {
                    let topic = r.usize(..topics.len());
                    let to = Tp(topic as u8, r.i32(0..topics[topic]));
                    if parts.iter().all(|p| p.to != to) {
                        parts.push(Part {
                            to,
                            count: r.u8(1..=20),
                            size: match big {
                                true => r.u32(..20_000),
                                false => r.u32(..100),
                            },
                        });
                    }
                }
                Do::Send(parts)
            }
            10..12 => Do::Flush,
            12..15 if transactional => Do::End {
                commit: !one_in(r, 4),
                again: r.bool(),
            },
            19 if one_in(r, 3) => Do::Reopen,
            _ => Do::Pause(r.u32(..=pause)),
        };
        let cancel = (r.u8(..100) < cancels).then(|| r.u32(..12));
        steps.push(Step { what, cancel });
    }
    if transactional && !one_in(r, 5) {
        let what = Do::End {
            commit: true,
            again: true,
        };
        steps.push(Step { what, cancel: None });
    } else if !one_in(r, 5) {
        let what = Do::Flush;
        steps.push(Step { what, cancel: None });
    }
    steps
}

/// A static member that comes back asks about its group (K-27), and the coordinator may not be ready. This has its own
/// dice, so that a seed keeps the rest of its plan. A rule for a numbered request holds from the start; `calm` only
/// says that it does not hold the others up. A permanent refusal leaves the member as Java is, which strands
/// partitions; only a targeted test does that.
fn refused_description(seed: u64, calm: u32) -> Option<Fault> {
    let r = &mut Rng::with_seed(seed.rotate_left(32) ^ 0x27);
    let codes = possible(ApiKey::DescribeGroups, Kind::Passing);
    let code = codes[r.usize(..codes.len())].code();
    let rule = Rule {
        client: None,
        api: Some(ApiKey::DescribeGroups as i16),
        which: Which::Nth(1 + r.u32(..3)),
        happens: Happens::Refuse(code),
    };
    r.bool().then_some(Fault {
        at: calm,
        what: What::Request(rule),
    })
}

/// Only some kinds of faults in each run, so that each of them gets its chance to do harm alone.
fn random_faults(r: &mut Rng, clients: u32, length: u32, consumer_protocol: bool) -> Vec<Fault> {
    let apis: Vec<_> = APIS
        .into_iter()
        .filter(|api| consumer_protocol || *api != ApiKey::ConsumerGroupHeartbeat)
        .collect();
    let kinds: Vec<u8> = (0..r.u8(1..=4)).map(|_| r.u8(..14)).collect();
    let mut faults = Vec::new();
    for _ in 0..r.u8(1..=15) {
        let client = r.u32(..clients);
        // Mostly short.
        let ms = (r.f64().powi(3) * 20_000.0) as u32;
        let request = |r: &mut Rng, happens: Option<Happens>, kind: Kind| {
            let api = apis[r.usize(..apis.len())];
            let happens = happens.unwrap_or_else(|| {
                let codes = possible(api, kind);
                let code = codes[r.usize(..codes.len())].code();
                match kind {
                    Kind::AfterEffect => Happens::Fail(code, r.bool().then(|| r.u8(..))),
                    _ => Happens::Refuse(code),
                }
            });
            // Codes belong to a kind of request.
            let any = !matches!(happens, Happens::Refuse(_) | Happens::Fail(..));
            What::Request(Rule {
                client: r.bool().then_some(client),
                api: (!any || r.bool()).then_some(api as i16),
                which: match r.bool() {
                    true => Which::Nth(1 + (r.f64().powi(2) * 40.0) as u32),
                    false => Which::Some {
                        percent: r.u8(1..=100),
                        ms,
                    },
                },
                happens,
            })
        };
        let what = match kinds[r.usize(..kinds.len())] {
            0 => What::StopBroker {
                broker: r.i32(0..BROKERS),
                ms,
            },
            1 => What::MoveLeaders,
            2 => What::Hang { client, ms },
            3 => What::Cut {
                client,
                broker: r.i32(0..BROKERS),
                ms,
            },
            4 => What::Kill {
                client,
                silent: r.bool(),
                back: ms,
            },
            5 => What::Jump { ms: ms / 2 },
            6 | 7 => request(r, None, Kind::Passing),
            8 => request(r, None, Kind::AfterEffect),
            9 => request(r, None, Kind::Final),
            10 => {
                let ms = r.u32(..5_000);
                let slow = r.bool();
                let happens = if slow {
                    Happens::Slow(ms)
                } else {
                    Happens::Throttle(ms)
                };
                request(r, Some(happens), Kind::Passing)
            }
            11 => {
                let happens = match r.u8(..5) {
                    0 => Happens::BreakBefore,
                    1 => Happens::BreakRequest(r.u8(..100)),
                    2 | 3 => Happens::BreakAnswer(r.u8(..100)),
                    _ => Happens::Silent,
                };
                request(r, Some(happens), Kind::Passing)
            }
            12 => {
                let late = Happens::Late(r.u32(..2_000));
                request(r, Some(late), Kind::Passing)
            }
            _ => {
                let at = r.u8(..100);
                let happens = match r.bool() {
                    true => Happens::Truncate(at),
                    false => Happens::Corrupt(at),
                };
                let rule = request(r, Some(happens), Kind::Passing);
                match rule {
                    What::Request(rule) => What::Request(Rule {
                        api: Some(kafka_protocol::messages::ApiKey::Fetch as i16),
                        ..rule
                    }),
                    other => other,
                }
            }
        };
        faults.push(Fault {
            at: r.u32(..length),
            what,
        });
    }
    faults
}

fn show_steps(f: &mut fmt::Formatter<'_>, steps: &[Step]) -> fmt::Result {
    for s in steps {
        let mut line = match &s.what {
            Do::Send(parts) => parts.iter().fold("send".to_string(), |mut l, p| {
                let _ = write!(l, " {}x{}B to {:?}", p.count, p.size, p.to);
                l
            }),
            other => format!("{other:?}").to_lowercase(),
        };
        if let Some(n) = s.cancel {
            let _ = write!(line, ", dropped after {n} polls");
        }
        writeln!(f, "  {line}")?;
    }
    Ok(())
}

/// For people.
impl fmt::Display for Plan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "seed {}, transactions V{}, partitions {:?}, buffers of {} bytes{}",
            self.seed,
            if self.transaction_v2 { 2 } else { 1 },
            self.topics,
            self.buffer,
            if self.chance {
                ", and small faults by chance"
            } else {
                ""
            }
        )?;
        for c in &self.clients {
            write!(f, "client {} from {} ms: ", c.name, c.starts)?;
            match &c.role {
                Role::Batches(b) => {
                    let kind = match b.transactional {
                        true => format!("transactions of up to {} ms", b.timeout_ms),
                        false => "batches".into(),
                    };
                    writeln!(f, "writes {kind}, codec {}", b.codec)?;
                    show_steps(f, &b.steps)?;
                }
                Role::Records(b) => {
                    let settings = Records {
                        steps: Vec::new(),
                        ..b.clone()
                    };
                    writeln!(f, "{settings:?}")?;
                    show_steps(f, &b.steps)?;
                }
                Role::Consumer(c) => writeln!(f, "{c:?}")?,
                Role::Reader(r) => writeln!(f, "{r:?}")?,
                Role::Worker(w) => writeln!(f, "{w:?}")?,
            }
        }
        for fault in &self.faults {
            let what = match &fault.what {
                What::Request(r) => {
                    let api = r.api.and_then(|a| ApiKey::try_from(a).ok());
                    let who = r
                        .client
                        .map_or("everybody".into(), |c| format!("client {c}"));
                    let code = |c: i16| ResponseError::try_from_code(c);
                    let happens = match r.happens {
                        Happens::Refuse(c) => format!("refused with {:?}", code(c)),
                        Happens::Fail(c, of) => {
                            format!("done, but fails with {:?} for {of:?}", code(c))
                        }
                        other => format!("{other:?}"),
                    };
                    format!("{who}, {api:?}, {:?}: {happens}", r.which)
                }
                other => format!("{other:?}"),
            };
            writeln!(f, "fault at {} ms: {what}", fault.at)?;
        }
        Ok(())
    }
}
