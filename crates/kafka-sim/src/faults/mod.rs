//! What can go wrong between a client and a cluster.
//!
//! [`Faulty`] is a network around another one, simulated or real. It reads the requests, so it can break a connection in
//! the middle of one, answer with an error, or change an answer. What a broker or a machine does as a whole is
//! done by the cluster and the host.

pub mod answers;
#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use fastrand::Rng;
use futures::future::BoxFuture;
use kafka_client::network::{Network, ReadHalf, Socket, WriteHalf};
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::{ApiKey, RequestKind};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
use tokio::sync::mpsc;
use tokio::time::Instant;

use answers::Frame;

/// Something bad, and when it begins, in milliseconds.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Fault {
    pub at: u32,
    pub what: What,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum What {
    StopBroker {
        broker: i32,
        ms: u32,
    },
    MoveLeaders,
    /// The machine of a client does nothing for a while, and then goes on.
    Hang {
        client: u32,
        ms: u32,
    },
    Cut {
        client: u32,
        broker: i32,
        ms: u32,
    },
    /// The process is gone, and a new one starts later. With `silent`, nobody gets to know.
    Kill {
        client: u32,
        silent: bool,
        back: u32,
    },
    /// Nothing happens for a while, and then every timer is due at once.
    Jump {
        ms: u32,
    },
    Request(Rule),
}

/// What happens to some requests.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Rule {
    /// Everybody, or only this one.
    pub client: Option<u32>,
    /// All kinds, or only this one.
    pub api: Option<i16>,
    pub which: Which,
    pub happens: Happens,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub enum Which {
    /// The nth of its kind and client, no matter when.
    Nth(u32),
    Some {
        percent: u8,
        ms: u32,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Kind {
    /// It works when it is tried again.
    Passing,
    /// The same, but the request had its effect.
    AfterEffect,
    /// Trying again is of no use.
    Final,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub enum Happens {
    /// An error instead of the effect.
    Refuse(i16),
    /// The effect, and an error for all partitions or one of them.
    Fail(i16, Option<u8>),
    /// The answer takes longer.
    Slow(u32),
    /// The broker asks the client to wait, and does not listen to it meanwhile.
    Throttle(u32),
    /// The connection breaks before anything arrives.
    BreakBefore,
    /// It breaks when this part of the request has arrived, in percent.
    BreakRequest(u8),
    /// It breaks when this part of the answer has arrived.
    BreakAnswer(u8),
    /// It breaks, and the request arrives after that.
    Late(u32),
    /// It stays open, and nothing comes any more.
    Silent,
    /// Only this part of the records is there. The last batch is not complete.
    Truncate(u8),
    /// A byte of the records is wrong.
    Corrupt(u8),
}

type ObserveRequest = dyn Fn(u32, &RequestKind) + Send + Sync;

/// What the clients have in common.
pub struct Faults {
    rules: Vec<(Duration, Rule)>,
    start: Instant,
    rng: Mutex<Rng>,
    counts: Mutex<BTreeMap<(u32, i16), u32>>,
    over: AtomicBool,
    log: Box<dyn Fn(String) + Send + Sync>,
    /// Sees each request of a client.
    seen: Box<ObserveRequest>,
    /// Connections that are not closed on the side of the client.
    open: Arc<AtomicUsize>,
    pub happened: AtomicUsize,
}

impl Faults {
    pub fn new(
        seed: u64,
        faults: &[Fault],
        log: impl Fn(String) + Send + Sync + 'static,
        seen: impl Fn(u32, &RequestKind) + Send + Sync + 'static,
    ) -> Self {
        let rule = |f: &Fault| match &f.what {
            What::Request(r) => Some((Duration::from_millis(f.at.into()), r.clone())),
            _ => None,
        };
        Faults {
            rules: faults.iter().filter_map(rule).collect(),
            start: Instant::now(),
            rng: Mutex::new(Rng::with_seed(seed)),
            counts: Mutex::default(),
            over: AtomicBool::new(false),
            log: Box::new(log),
            seen: Box::new(seen),
            open: Arc::default(),
            happened: AtomicUsize::new(0),
        }
    }

    /// From now on, nothing happens any more.
    pub fn end(&self) {
        self.over.store(true, Relaxed);
    }

    pub fn open(&self) -> usize {
        self.open.load(Relaxed)
    }

    fn happens(&self, client: u32, api: i16) -> Option<Happens> {
        let nth = {
            let mut counts = self.counts.lock().expect("no panics here");
            let n = counts.entry((client, api)).or_default();
            *n += 1;
            *n
        };
        if self.over.load(Relaxed) {
            return None;
        }
        let now = self.start.elapsed();
        let applies = |(at, r): &&(Duration, Rule)| {
            r.client.is_none_or(|c| c == client)
                && r.api.is_none_or(|a| a == api)
                && match r.which {
                    Which::Nth(n) => n == nth,
                    Which::Some { percent, ms } => {
                        (*at..*at + Duration::from_millis(ms.into())).contains(&now)
                            && self.rng.lock().expect("no panics here").u8(..100) < percent
                    }
                }
        };
        let (_, rule) = self.rules.iter().find(applies)?;
        self.happened.fetch_add(1, Relaxed);
        Some(rule.happens)
    }
}

/// The network of a client.
pub struct Faulty {
    pub inner: Arc<dyn Network>,
    pub faults: Arc<Faults>,
    pub client: u32,
    /// So many bytes fit into a connection.
    pub buffer: usize,
    /// So many milliseconds is its clock ahead of others.
    pub clock: i64,
}

/// Counts a connection as long as the client has it.
struct Open(Arc<AtomicUsize>);

impl Drop for Open {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Relaxed);
    }
}

impl Network for Faulty {
    fn connect<'a>(
        &'a self,
        addr: &'a str,
        socket: &'a Socket,
    ) -> BoxFuture<'a, io::Result<(ReadHalf, WriteHalf)>> {
        Box::pin(async move {
            let (from_broker, to_broker) = self.inner.connect(addr, socket).await?;
            // One for each direction, so that dropping one half closes it, as with TCP.
            let (writer, requests) = tokio::io::duplex(self.buffer);
            let (answers, reader) = tokio::io::duplex(self.buffer);
            self.faults.open.fetch_add(1, Relaxed);
            let link = Link {
                requests,
                answers,
                from_broker,
                to_broker,
                faults: self.faults.clone(),
                client: self.client,
                addr: addr.to_string(),
            };
            let open = Open(self.faults.open.clone());
            tokio::spawn(async move {
                let _open = open;
                // An error is the end of the connection for both sides.
                let _ = link.run().await;
            });
            Ok((Box::new(reader) as ReadHalf, Box::new(writer) as WriteHalf))
        })
    }

    fn resolve<'a>(&'a self, host: &'a str) -> BoxFuture<'a, io::Result<Vec<String>>> {
        self.inner.resolve(host)
    }

    fn random(&self) -> [u8; 24] {
        self.inner.random()
    }

    fn now_ms(&self) -> i64 {
        self.inner.now_ms() + self.clock
    }
}

/// What comes next on the way back.
enum Next {
    /// The broker answers.
    Theirs(Frame, Option<Happens>),
    /// We do.
    Ours(Bytes, Instant),
    /// Partitions that the broker has not seen.
    Never,
}

struct Link {
    requests: DuplexStream,
    answers: DuplexStream,
    from_broker: ReadHalf,
    to_broker: WriteHalf,
    faults: Arc<Faults>,
    client: u32,
    addr: String,
}

async fn read_frame(from: &mut (impl AsyncReadExt + Unpin)) -> io::Result<Bytes> {
    let len = from.read_i32().await? as usize;
    let mut frame = vec![0; len];
    from.read_exact(&mut frame).await?;
    Ok(frame.into())
}

async fn write_frame(to: &mut (impl AsyncWriteExt + Unpin), frame: &[u8]) -> io::Result<()> {
    let mut out = BytesMut::with_capacity(frame.len() + 4);
    out.put_i32(frame.len() as i32);
    out.extend_from_slice(frame);
    to.write_all(&out).await?;
    to.flush().await
}

/// The first bytes of a frame, and then the end.
async fn write_part(
    to: &mut (impl AsyncWriteExt + Unpin),
    frame: &[u8],
    percent: u8,
) -> io::Result<()> {
    let mut out = (frame.len() as i32).to_be_bytes().to_vec();
    out.extend_from_slice(frame);
    let part = (out.len() - 1) * usize::from(percent.min(100)) / 100;
    to.write_all(&out[..part]).await?;
    to.flush().await?;
    to.shutdown().await
}

fn broken() -> io::Error {
    io::ErrorKind::ConnectionReset.into()
}

fn wrong(e: anyhow::Error) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, format!("{e:#}"))
}

impl Link {
    /// Ends when one side has closed the connection, or when it breaks.
    async fn run(self) -> io::Result<()> {
        let Link {
            mut requests,
            mut answers,
            mut from_broker,
            mut to_broker,
            faults,
            client,
            addr,
        } = self;
        let say = |what: String| (faults.log)(format!("client {client}, {addr}: {what}"));
        let (tx, mut rx) = mpsc::unbounded_channel::<Next>();
        let verbose = std::env::var("SIM_TRACE").is_ok_and(|v| v == "all");
        let muted = tokio::sync::watch::Sender::new(Instant::now());
        // A request that comes after the connection is lost for the client.
        let mut late = None;
        let there = async {
            loop {
                let frame = read_frame(&mut requests).await?;
                let until = *muted.borrow();
                tokio::time::sleep_until(until).await;
                let (head, body) = Frame::request(frame.clone()).map_err(wrong)?;
                let api = head.api;
                (faults.seen)(client, &body);
                if verbose {
                    eprintln!("          client {client} > {addr} {}: {body:?}", head.id);
                }
                let happens = faults.happens(client, api as i16);
                if let Some(h) = happens {
                    say(format!("{api:?}: {}", h.describe()));
                }
                let answered = !matches!(&body, RequestKind::Produce(p) if p.acks == 0);
                match happens {
                    Some(Happens::Refuse(_)) if !answered => return Err(broken()),
                    Some(Happens::Refuse(code)) => {
                        if let Some(answer) = answers::refuse(&body, code) {
                            let answer = head.encode_answer(&answer).map_err(wrong)?;
                            // This answer bypasses Wire, but not the round trip. Otherwise
                            // immediate retries can keep a timed refusal alive forever.
                            let due = Instant::now() + 2 * crate::network::HOP;
                            let _ = tx.send(Next::Ours(answer, due));
                            continue;
                        }
                        // It only reads.
                        let _ = tx.send(Next::Theirs(head, Some(Happens::Fail(code, None))));
                    }
                    Some(Happens::BreakBefore) => return Err(broken()),
                    Some(Happens::BreakRequest(percent)) => {
                        write_part(&mut to_broker, &frame, percent).await?;
                        return Err(broken());
                    }
                    Some(Happens::Late(ms)) => {
                        late = Some((frame, ms, answered));
                        return Err(broken());
                    }
                    Some(Happens::Fail(..)) if !answered => {
                        write_frame(&mut to_broker, &frame).await?;
                        return Err(broken());
                    }
                    Some(Happens::Silent) => {
                        write_frame(&mut to_broker, &frame).await?;
                        let _ = tx.send(Next::Never);
                        continue;
                    }
                    other if answered => drop(tx.send(Next::Theirs(head, other))),
                    _ => {}
                }
                write_frame(&mut to_broker, &frame).await?;
            }
        };
        let back = async {
            while let Some(next) = rx.recv().await {
                let (mut head, happens) = match next {
                    Next::Ours(answer, due) => {
                        tokio::time::sleep_until(due).await;
                        write_frame(&mut answers, &answer).await?;
                        continue;
                    }
                    Next::Never => std::future::pending().await,
                    Next::Theirs(head, happens) => (head, happens),
                };
                let mut frame = read_frame(&mut from_broker).await?;
                let mut change = |f: &dyn Fn(&mut kafka_protocol::messages::ResponseKind)| {
                    let (version, mut answer) =
                        head.versioned_answer(frame.clone()).map_err(wrong)?;
                    head.version = version;
                    f(&mut answer);
                    frame = head.encode_answer(&answer).map_err(wrong)?;
                    Ok::<_, io::Error>(())
                };
                match happens {
                    Some(Happens::Fail(code, only)) => change(&|a| answers::fail(a, code, only))?,
                    Some(Happens::Slow(ms)) => {
                        tokio::time::sleep(Duration::from_millis(ms.into())).await;
                    }
                    Some(Happens::Throttle(ms)) => {
                        change(&|a| answers::throttle(a, ms as i32))?;
                        muted.send_replace(Instant::now() + Duration::from_millis(ms.into()));
                    }
                    Some(Happens::BreakAnswer(percent)) => {
                        return write_part(&mut answers, &frame, percent).await;
                    }
                    Some(Happens::Truncate(percent)) => change(&|a| {
                        answers::records(a, |r| r.truncate(r.len() * usize::from(percent) / 100));
                    })?,
                    Some(Happens::Corrupt(percent)) => change(&|a| {
                        // Somewhere in the first batch, where the checksum protects it.
                        answers::records(a, |r| {
                            let size = r.get(8..).and_then(|r| r.first_chunk());
                            let size = size.map_or(0, |s| i32::from_be_bytes(*s) as usize + 12);
                            if size > r.len() || size <= 21 {
                                return;
                            }
                            let at = 21 + (size - 22) * usize::from(percent) / 100;
                            r[at] ^= 0x55;
                        });
                    })?,
                    _ => {}
                }
                if verbose {
                    let answer = head.answer(frame.clone());
                    eprintln!("          client {client} < {addr} {}: {answer:?}", head.id);
                }
                write_frame(&mut answers, &frame).await?;
            }
            Ok(())
        };
        let result = tokio::select! {
            biased;
            r = back => r,
            r = there => r,
        };
        drop((requests, answers));
        if let Some((frame, ms, answered)) = late {
            let faults = faults.clone();
            // Not part of the client any more.
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(ms.into())).await;
                (faults.log)(format!("client {client}, {addr}: a late request arrives"));
                if write_frame(&mut to_broker, &frame).await.is_ok() && answered {
                    // A superseded JoinGroup never gets a reply. Let the broker see
                    // the disconnect even while we drain a possible answer.
                    let _ = to_broker.shutdown().await;
                    let _ = read_frame(&mut from_broker).await;
                }
            });
        }
        result
    }
}

impl Happens {
    fn describe(&self) -> String {
        let name = |code: i16| {
            ResponseError::try_from_code(code).map_or("no error".into(), |e| format!("{e:?}"))
        };
        match self {
            Happens::Refuse(code) => format!("refused with {}", name(*code)),
            Happens::Fail(code, None) => format!("done, but the answer is {}", name(*code)),
            Happens::Fail(code, Some(n)) => {
                format!("done, but the answer has {} for one ({n})", name(*code))
            }
            other => format!("{other:?}"),
        }
    }
}

impl Fault {
    /// When everything is as before again, if it is not about a certain request.
    pub fn end(&self) -> u32 {
        let ms = match self.what {
            What::StopBroker { ms, .. }
            | What::Hang { ms, .. }
            | What::Cut { ms, .. }
            | What::Jump { ms } => ms,
            What::Kill { back, .. } => back,
            What::Request(Rule {
                which: Which::Some { ms, .. },
                ..
            }) => ms,
            What::MoveLeaders | What::Request(_) => 0,
        };
        self.at + ms
    }

    /// The client that it is about, if there is only one.
    pub fn client(&self) -> Option<u32> {
        match &self.what {
            What::Hang { client, .. } | What::Cut { client, .. } | What::Kill { client, .. } => {
                Some(*client)
            }
            What::Request(rule) => rule.client,
            _ => None,
        }
    }
}

/// Requests that a client can send, as far as rules are about one kind of them.
pub const APIS: [ApiKey; 18] = [
    ApiKey::Produce,
    ApiKey::Fetch,
    ApiKey::ListOffsets,
    ApiKey::Metadata,
    ApiKey::OffsetCommit,
    ApiKey::OffsetFetch,
    ApiKey::FindCoordinator,
    ApiKey::JoinGroup,
    ApiKey::Heartbeat,
    ApiKey::LeaveGroup,
    ApiKey::SyncGroup,
    ApiKey::ApiVersions,
    ApiKey::InitProducerId,
    ApiKey::AddPartitionsToTxn,
    ApiKey::AddOffsetsToTxn,
    ApiKey::EndTxn,
    ApiKey::TxnOffsetCommit,
    ApiKey::ConsumerGroupHeartbeat,
];
