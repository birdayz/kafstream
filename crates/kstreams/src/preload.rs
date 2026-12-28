//! Loading the state of a task while it works already (S-5 in `docs/spec`).
//!
//! A scan reads everything in large pieces, which is much cheaper than one key at a time. Meanwhile, the keys that are needed
//! are loaded one by one, as for any state that does not fit into memory. What the scan brings may be older than what is
//! in memory. So it only adds entries that are not there, and nobody may leave until it is done: an entry that was
//! changed, written to the database and dropped would come back with its old value. There is a proof in `Preload.lean`.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::time::Duration;

use anyhow::Context;
use slatedb::IterationOrder;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::Result;
use crate::state::TaskDb;
use crate::world::World;

/// So many keys may be loaded one by one in any case, and one more for so many entries that the scan has read. All tasks
/// share the requests to object storage (P-6), and with more of them, the scan had to wait in line: with random
/// keys, everything took twice as long.
const LOADS: usize = 256;
const SCANNED: usize = 2048;

/// Keys and values in one piece. Those of SlateDB are parts of a block that is shared, and two threads would wait for each
/// other to count who still uses it.
#[derive(Default)]
pub(crate) struct Entries {
    data: Vec<u8>,
    /// Where each key and each value ends.
    ends: Vec<(usize, usize)>,
}

impl Entries {
    fn push(&mut self, key: &[u8], value: &[u8]) {
        self.data.extend_from_slice(key);
        let key = self.data.len();
        self.data.extend_from_slice(value);
        self.ends.push((key, self.data.len()));
    }

    pub fn len(&self) -> usize {
        self.ends.len()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&[u8], &[u8])> {
        let mut start = 0;
        self.ends.iter().map(move |(key, value)| {
            let from = std::mem::replace(&mut start, *value);
            (&self.data[from..*key], &self.data[*key..*value])
        })
    }
}

pub(crate) enum Loaded {
    /// Entries of the store with this number.
    Some(usize, Entries),
    /// That was all, or as much as there may be.
    End { whole: bool },
}

pub(crate) struct Preload {
    loaded: mpsc::Receiver<Result<Loaded>>,
    scan: JoinHandle<()>,
    /// Stores that have no more room.
    full: Arc<[AtomicBool]>,
    pub started: Instant,
    /// Entries that the scan has read, and keys that were loaded one by one.
    pub scanned: usize,
    pub loads: usize,
    /// Of the last slice: how many keys were loaded before it, and for how many records.
    last: (usize, usize),
}

impl Drop for Preload {
    fn drop(&mut self) {
        self.scan.abort();
    }
}

impl Preload {
    /// Loads up to `limit` entries of each store, some at a time.
    pub fn start(
        db: TaskDb,
        stores: Vec<(u8, IterationOrder)>,
        limit: usize,
        world: &World,
    ) -> Self {
        let (together, pause) = (world.round, world.scan_pause);
        let full: Arc<[AtomicBool]> = stores.iter().map(|_| AtomicBool::new(false)).collect();
        let (tx, loaded) = mpsc::channel(4);
        let is_full = full.clone();
        let scan = tokio::spawn(async move {
            if let Err(e) = scan(&db, &stores, limit, (together, pause), &is_full, &tx).await {
                let _ = tx.send(Err(e)).await;
            }
        });
        Preload {
            loaded,
            scan,
            full,
            started: Instant::now(),
            scanned: 0,
            loads: 0,
            last: (0, 1),
        }
    }

    pub async fn next(&mut self) -> Result<Loaded> {
        let next = self.loaded.recv().await;
        next.context("the scan of the state has stopped")?
    }

    /// There is no room for more entries of this store.
    pub fn is_full(&self, store: usize) {
        self.full[store].store(true, Relaxed);
    }

    /// How many records to process next, if they need as many keys as the last ones. `None` if the scan has to go on first.
    pub fn slice(&self) -> Option<usize> {
        let budget = (LOADS + self.scanned / SCANNED).saturating_sub(self.loads);
        let (loads, records) = self.last;
        // Not just a few: each slice unpacks what was fetched once more.
        match budget * records / loads.max(1) {
            _ if loads == 0 && budget > 0 => Some(usize::MAX),
            n => (n >= LOADS).then_some(n),
        }
    }

    /// After a slice. `before` is what `loads` was then.
    pub fn processed(&mut self, records: usize, before: usize) {
        self.last = (self.loads - before, records);
    }
}

async fn scan(
    db: &TaskDb,
    stores: &[(u8, IterationOrder)],
    limit: usize,
    (together, pause): (usize, Duration),
    full: &[AtomicBool],
    tx: &mpsc::Sender<Result<Loaded>>,
) -> Result<()> {
    let mut whole = true;
    for (i, (id, order)) in stores.iter().enumerate() {
        let mut entries = db.scan(*id, *order).await?;
        let (mut left, mut some) = (limit, Entries::default());
        loop {
            let next = entries.next().await?;
            let no_room = next.is_some() && (left == 0 || full[i].load(Relaxed));
            whole &= !no_room;
            let next = next.filter(|_| !no_room);
            let is_last = next.is_none();
            if let Some(kv) = &next {
                some.push(&kv.key[1..], &kv.value);
            }
            left = left.saturating_sub(1);
            if some.len() >= together || is_last && some.len() > 0 {
                let some = std::mem::take(&mut some);
                if tx.send(Ok(Loaded::Some(i, some))).await.is_err() {
                    return Ok(());
                }
                // Reading does not always wait for something, and others want to run too.
                tokio::task::yield_now().await;
                if !pause.is_zero() {
                    tokio::time::sleep(pause).await;
                }
            }
            if is_last {
                break;
            }
        }
    }
    let _ = tx.send(Ok(Loaded::End { whole })).await;
    Ok(())
}

/// Never, if there is nothing to load.
pub(crate) async fn next(preload: &mut Option<Preload>) -> Result<Loaded> {
    match preload {
        Some(preload) => preload.next().await,
        None => std::future::pending().await,
    }
}
