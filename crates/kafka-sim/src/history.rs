//! What was asked for and what came back, with times.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use tokio::time::Instant;

/// A record. Its key, value, headers and time follow from it, see [`Content`].
pub type Id = u64;

/// Topic and partition.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Tp(pub u8, pub i32);

impl fmt::Debug for Tp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "t{}/{}", self.0, self.1)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    Ok,
    Err(String),
    /// Not now, and that is no failure: somebody else has the partitions.
    Later(String),
    /// Whoever asked has not waited for the answer.
    Cancelled,
}

#[derive(Debug, Clone, PartialEq)]
pub enum What {
    Called(u64, String),
    Returned(u64, Outcome),
    /// A record is given to a producer, in the order of these events. `source` is the record that it was made from.
    Write {
        producer: u64,
        txn: Option<u64>,
        to: Tp,
        id: Id,
        source: Option<Id>,
    },
    /// What can be expected of a producer. Without it, everything.
    Producer {
        producer: u64,
        /// No record is there twice.
        once: bool,
        /// Its records stay in order.
        ordered: bool,
        /// The brokers say that they have a record.
        sure: bool,
    },
    /// The partition that the producer has chosen for a record.
    Placed(Id, i32),
    /// The producer says that it is there. Without an offset if it does not say where.
    Acked(Id, Option<i64>),
    /// It says that it is not there, or that it does not know.
    Refused(Id),
    /// Nobody has waited for the answer.
    Unknown(Id),
    /// Whoever wanted to send it has stopped waiting before the producer took it.
    Withdrawn(Id),
    /// A transaction is about to end, with offsets of groups.
    End {
        txn: u64,
        commit: bool,
        offsets: Vec<(String, Tp, i64)>,
    },
    Ended {
        txn: u64,
        commit: bool,
        outcome: Outcome,
    },
    /// Somebody reads from here on. The offset is -1 if only the reader knows where that is.
    Subscribed {
        reader: u64,
        group: Option<String>,
        from: Tp,
        offset: i64,
        committed: bool,
    },
    /// `None` if it is nothing that anybody has written.
    Read {
        reader: u64,
        offset: i64,
        id: Option<Id>,
    },
    /// A reader says that it has everything.
    Complete(u64),
    Assigned {
        group: String,
        generation: u64,
        parts: Vec<Tp>,
    },
    /// Something that is not the answer to a call has failed.
    Failed(String),
    /// The client does not use them any more, and others may have them.
    Released {
        group: String,
        parts: Vec<Tp>,
    },
    /// The client asks the group to remember these offsets, without a transaction.
    Commit {
        group: String,
        offsets: Vec<(Tp, i64)>,
    },
    /// The process of the client is gone.
    Died,
    /// There are no more faults.
    Calm,
    /// Every client is dropped.
    Dropped,
    /// What is left some time after that.
    Left {
        tasks: usize,
        connections: usize,
    },
    /// Nothing has happened for too long. Groups that are not at the end, and where they are.
    Stuck(Vec<(String, Tp, i64, i64)>),
}

#[derive(Debug, Clone, PartialEq)]
pub struct Event {
    pub at: Duration,
    pub client: u32,
    pub what: What,
}

impl fmt::Display for Event {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let at = self.at.as_secs_f64();
        write!(f, "{at:>9.3} client {}: {:?}", self.client, self.what)
    }
}

pub struct History {
    start: Instant,
    events: Mutex<Vec<Event>>,
    next: AtomicU64,
    /// How many events there are.
    count: watch::Sender<usize>,
}

impl Default for History {
    fn default() -> Self {
        History {
            start: Instant::now(),
            events: Mutex::default(),
            next: AtomicU64::new(1),
            count: watch::Sender::new(0),
        }
    }
}

impl History {
    fn events(&self) -> MutexGuard<'_, Vec<Event>> {
        self.events.lock().expect("no panics while it is locked")
    }

    pub fn add(&self, client: u32, what: What) {
        let event = Event {
            at: self.start.elapsed(),
            client,
            what,
        };
        if std::env::var_os("SIM_TRACE").is_some() {
            eprintln!("{event}");
        }
        let count = {
            let mut events = self.events();
            events.push(event);
            events.len()
        };
        self.count.send_replace(count);
    }

    /// A number that nobody else has.
    pub fn number(&self) -> u64 {
        self.next.fetch_add(1, Relaxed)
    }

    pub fn all(&self) -> Vec<Event> {
        self.events().clone()
    }

    /// To wait for something to happen.
    pub fn count(&self) -> watch::Receiver<usize> {
        self.count.subscribe()
    }
}

/// A record of a partition, in the end.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub offset: i64,
    /// `None` if it is nothing that anybody has written.
    pub id: Option<Id>,
    /// Whether readers get to see it that want only what is committed.
    pub committed: bool,
}

/// What the cluster has in the end.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Logs {
    pub parts: BTreeMap<Tp, Vec<Entry>>,
    pub ends: BTreeMap<Tp, i64>,
    /// Positions of groups.
    pub groups: BTreeMap<(String, Tp), i64>,
}

/// Everything about a record follows from its ID, so a wrong byte is noticed.
#[derive(Debug, PartialEq, Eq)]
pub struct Content {
    pub key: Option<Vec<u8>>,
    pub value: Vec<u8>,
    pub timestamp: i64,
}

impl Content {
    /// `size` is that of the value, which is not shorter than 12 bytes.
    pub fn new(id: Id, size: u32) -> Self {
        let size = size.max(12);
        let mut value = id.to_be_bytes().to_vec();
        value.extend_from_slice(&size.to_be_bytes());
        let mut next = id.wrapping_mul(0x9e37_79b9_7f4a_7c15);
        while value.len() < size as usize {
            // Words that repeat, so that there is something to compress.
            next = next.wrapping_mul(0x5851_f42d_4c95_7f2d).wrapping_add(1);
            let word = [&b"tea "[..], b"cake ", b"\0", b"sugar"][(next >> 62) as usize];
            let left = size as usize - value.len();
            value.extend_from_slice(&word[..word.len().min(left)]);
        }
        Content {
            key: match id % 4 {
                0 => None,
                1 => Some(Vec::new()),
                _ => Some((id % 10).to_string().into_bytes()),
            },
            value,
            timestamp: 1_800_000_000_000 + (id.wrapping_mul(7919) % 100_000) as i64,
        }
    }

    /// The ID, if everything belongs to it.
    pub fn id(key: Option<&[u8]>, value: Option<&[u8]>, timestamp: Option<i64>) -> Option<Id> {
        let value = value?;
        let id = Id::from_be_bytes(*value.first_chunk()?);
        let size = u32::from_be_bytes(*value.get(8..)?.first_chunk()?);
        if size as usize != value.len() {
            return None;
        }
        let want = Content::new(id, size);
        let same = want.key.as_deref() == key
            && want.value == value
            && timestamp.is_none_or(|t| t == want.timestamp);
        same.then_some(id)
    }
}
