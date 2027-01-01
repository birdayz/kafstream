//! Our write-ahead log: one for all tasks of an instance (`docs/spec/16-wal.md`).
//!
//! All checkpoints of an instance come through here. A task hands over its changes and gets the place where they are. Then
//! it commits to Kafka, and the commit names that place. So Kafka decides what counts, and nothing else has to:
//!
//! - Objects do not depend on each other. Whoever takes over reads the places that the last commit names, and looks for
//!   nothing.
//! - An owner that was replaced can still write objects. But it cannot commit, so nobody will ever read them.
//! - An object that no commit names can be deleted, once it is so old that nobody can still be about to name it.
//!
//! There is a proof in `Wal.lean`.

use std::collections::BTreeSet;
use std::fmt;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};
use std::time::Duration;

use anyhow::{Context, ensure};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use futures::{StreamExt, TryStreamExt};
use slatedb::object_store::path::Path;
use slatedb::object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use tokio::sync::{Semaphore, mpsc, oneshot};
use tokio::time::Instant;

use crate::compression::unpack;
use crate::{Codec, Result};

/// Objects do not have to be in order, so a slow one does not hold up those after it.
const AT_ONCE: usize = 4;
const MAX_OBJECT: usize = 64 << 20;
/// Tries for an object, on top of those of the client.
const TRIES: u32 = 5;

/// Where the changes of a checkpoint are.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Place {
    pub object: Arc<str>,
    at: u64,
    len: u64,
}

impl Place {
    /// In bytes.
    pub fn len(&self) -> u64 {
        self.len
    }
}

impl fmt::Display for Place {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{:x}.{:x}", self.object, self.at, self.len)
    }
}

impl FromStr for Place {
    type Err = crate::Error;

    fn from_str(s: &str) -> Result<Self> {
        let mut parts = s.split('.');
        let mut next = || parts.next().with_context(|| format!("not a place: {s:?}"));
        Ok(Place {
            object: next()?.into(),
            at: u64::from_str_radix(next()?, 16)?,
            len: u64::from_str_radix(next()?, 16)?,
        })
    }
}

/// What a task saves with a checkpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Entry {
    /// The path of its database.
    pub task: String,
    pub epoch: u64,
    /// Batches for sinks.
    pub output: Vec<(Arc<str>, Bytes)>,
    /// Changes that are not from the checkpoint itself. When it is read, they are a part of the others.
    pub notes: Bytes,
    pub changes: Bytes,
}

impl Entry {
    /// In pieces, so that nothing large is copied.
    fn encode(self) -> Vec<Bytes> {
        let mut head = BytesMut::new();
        let text = |s: &str, head: &mut BytesMut| {
            head.put_u16(s.len() as u16);
            head.put_slice(s.as_bytes());
        };
        text(&self.task, &mut head);
        head.put_u64(self.epoch);
        head.put_u32(self.output.len() as u32);
        for (name, data) in &self.output {
            text(name, &mut head);
            head.put_u32(data.len() as u32);
        }
        let output = self.output.into_iter().map(|(_, data)| data);
        let all = [head.freeze()].into_iter().chain(output);
        all.chain([self.notes, self.changes]).collect()
    }

    fn decode(mut data: Bytes) -> Result<Self> {
        fn text(data: &mut Bytes) -> Result<String> {
            let len = data.try_get_u16()? as usize;
            ensure!(data.len() >= len, "cut off");
            Ok(str::from_utf8(&data.split_to(len))?.to_string())
        }
        let task = text(&mut data)?;
        let epoch = data.try_get_u64()?;
        let mut names = Vec::new();
        for _ in 0..data.try_get_u32()? {
            names.push((text(&mut data)?, data.try_get_u32()? as usize));
        }
        let mut output = Vec::new();
        for (name, len) in names {
            ensure!(data.len() >= len, "cut off");
            output.push((name.into(), data.split_to(len)));
        }
        Ok(Entry {
            task,
            epoch,
            output,
            notes: Bytes::new(),
            changes: data,
        })
    }
}

/// What is at a place, as it was written.
pub(crate) struct Packed {
    place: Place,
    data: Bytes,
}

impl Packed {
    /// Fails if it is not what this task has saved with this checkpoint.
    pub fn open(self, task: &str, epoch: u64) -> Result<Entry> {
        let place = self.place;
        let why = || format!("cannot read checkpoint {epoch} of {task} at {place}");
        let entry = unpack(self.data).and_then(Entry::decode);
        let entry = entry.with_context(why)?;
        ensure!(
            entry.task == task && entry.epoch == epoch,
            "{}: there is checkpoint {} of {}",
            why(),
            entry.epoch,
            entry.task
        );
        Ok(entry)
    }
}

struct Request {
    data: Vec<Bytes>,
    done: oneshot::Sender<Result<Place, String>>,
}

#[derive(Clone)]
pub(crate) struct Wal {
    store: Arc<dyn ObjectStore>,
    /// Where the objects are.
    folder: Arc<str>,
    /// For what is written. Each entry says how it was, so it can be another one than before.
    codec: Codec,
    requests: mpsc::UnboundedSender<Request>,
}

impl Wal {
    /// `name` has to be another one for each start of an instance. `tasks` is how many there are: once all of them are
    /// here, nobody waits any longer, and otherwise for `wait` at most.
    pub fn start(
        store: Arc<dyn ObjectStore>,
        folder: &str,
        codec: Codec,
        name: u64,
        wait: Duration,
        tasks: Arc<AtomicU32>,
    ) -> Self {
        let (requests, waiting) = mpsc::unbounded_channel();
        let wal = Wal {
            store: store.clone(),
            folder: folder.into(),
            codec,
            requests,
        };
        tokio::spawn(collect(store, folder.into(), name, wait, tasks, waiting));
        wal
    }

    /// Only to read.
    pub fn outside(store: Arc<dyn ObjectStore>, folder: &str) -> Self {
        let (requests, _) = mpsc::unbounded_channel();
        Wal {
            store,
            folder: folder.into(),
            codec: Codec::None,
            requests,
        }
    }

    /// For a single task, in tests.
    pub fn alone(store: Arc<dyn ObjectStore>) -> Self {
        let one = Arc::new(AtomicU32::new(1));
        let name = fastrand::u64(..);
        // One after the other, so that all of them are tried.
        let codec = [Codec::None, Codec::Lz4, Codec::Zstd][name as usize % 3];
        Self::start(store, "wal", codec, name, Duration::ZERO, one)
    }

    fn path(folder: &str, object: &str) -> Path {
        format!("{folder}/{object}").into()
    }

    /// Returns when it is durable.
    pub async fn save(&self, entry: Entry) -> Result<Place> {
        let (done, saved) = oneshot::channel();
        let data = self.codec.pack(entry.encode())?;
        let gone = "the log has ended";
        let request = Request { data, done };
        self.requests.send(request).ok().context(gone)?;
        saved.await.context(gone)?.map_err(crate::Error::msg)
    }

    /// Not unpacked yet.
    pub async fn fetch(&self, place: &Place) -> Result<Packed> {
        let path = Self::path(&self.folder, &place.object);
        let range = place.at..place.at + place.len;
        let data = self.store.get_range(&path, range).await;
        let data = data.with_context(|| format!("cannot read the log at {place}"))?;
        let place = place.clone();
        Ok(Packed { place, data })
    }

    /// Deletes what is older than `keep` and not `named` by any commit. Returns how many there were.
    pub async fn clean<F: Future<Output = Result<BTreeSet<Arc<str>>>>>(
        &self,
        keep: Duration,
        named: impl FnOnce() -> F,
    ) -> Result<usize> {
        let folder = Path::from(&*self.folder);
        let all: Vec<_> = self.store.list(Some(&folder)).try_collect().await?;
        // Our own clock may be wrong. This is never too late.
        let Some(now) = all.iter().map(|o| o.last_modified).max() else {
            return Ok(0);
        };
        let is_old =
            |at: chrono::DateTime<chrono::Utc>| (now - at).to_std().is_ok_and(|age| age > keep);
        let old: Vec<_> = all
            .into_iter()
            .filter(|o| is_old(o.last_modified))
            .collect();
        if old.is_empty() {
            return Ok(0);
        }
        // Only now: whoever is about to name one of these is not that slow.
        let named = named().await?;
        let old = old.into_iter().map(|o| o.location);
        let old: Vec<_> = old
            .filter(|at| at.filename().is_some_and(|name| !named.contains(name)))
            .collect();
        let count = old.len();
        let deleted = futures::stream::iter(old.into_iter().map(Ok)).boxed();
        let mut deleted = self.store.delete_stream(deleted);
        while let Some(done) = deleted.next().await {
            done?;
        }
        Ok(count)
    }
}

/// The point where all tasks come together.
async fn collect(
    store: Arc<dyn ObjectStore>,
    folder: Arc<str>,
    name: u64,
    wait: Duration,
    tasks: Arc<AtomicU32>,
    mut waiting: mpsc::UnboundedReceiver<Request>,
) {
    let slots = Arc::new(Semaphore::new(AT_ONCE));
    for n in 0u64.. {
        let Some(first) = waiting.recv().await else {
            return;
        };
        let until = Instant::now() + wait;
        let mut size = first.data.iter().map(Bytes::len).sum::<usize>();
        let mut all = vec![first];
        while all.len() < tasks.load(Relaxed) as usize && size < MAX_OBJECT {
            let Ok(Some(next)) = tokio::time::timeout_at(until, waiting.recv()).await else {
                break;
            };
            size += next.data.iter().map(Bytes::len).sum::<usize>();
            all.push(next);
        }
        let slot = slots.clone().acquire_owned().await;
        // More may have come while all slots were taken.
        while size < MAX_OBJECT
            && let Ok(next) = waiting.try_recv()
        {
            size += next.data.iter().map(Bytes::len).sum::<usize>();
            all.push(next);
        }
        let (store, object) = (store.clone(), Arc::from(format!("{name:016x}-{n:x}")));
        let path = Wal::path(&folder, &object);
        tokio::spawn(async move {
            write(|data| store.put(&path, data), &path, object, all).await;
            drop(slot);
        });
    }
}

async fn write<T, E: fmt::Display>(
    mut put: impl FnMut(PutPayload) -> T,
    path: &Path,
    object: Arc<str>,
    mut all: Vec<Request>,
) where
    T: Future<Output = Result<slatedb::object_store::PutResult, E>>,
{
    let data: PutPayload = all.iter().flat_map(|r| r.data.iter().cloned()).collect();
    let save = async {
        let mut tries = 0;
        loop {
            tries += 1;
            // It is always the same, so it does not matter if one of them has worked without us knowing it.
            match put(data.clone()).await {
                Ok(_) => break Ok(()),
                Err(e) if tries == TRIES => break Err(format!("cannot write {path}: {e}")),
                Err(e) => tracing::warn!("writing {path} once more: {e}"),
            }
            tokio::time::sleep(Duration::from_millis(100) * tries).await;
        }
    };
    // Do not start a PUT, or retry one, after all checkpoints in this batch have gone away.
    let result = tokio::select! {
        biased;
        () = async { for request in &mut all { request.done.closed().await; } } => return,
        result = save => result,
    };
    let mut at = 0;
    for r in all {
        let len = r.data.iter().map(Bytes::len).sum::<usize>() as u64;
        let object = object.clone();
        let place = Place { object, at, len };
        at += len;
        // The task may be gone.
        let _ = r.done.send(result.clone().map(|()| place));
    }
}

#[cfg(test)]
mod tests {
    use slatedb::object_store::memory::InMemory;

    use super::*;

    fn entry(task: &str, epoch: u64) -> Entry {
        Entry {
            task: task.into(),
            epoch,
            output: vec![
                ("a".into(), Bytes::from(vec![1; epoch as usize])),
                ("b".into(), Bytes::new()),
            ],
            notes: Bytes::new(),
            changes: Bytes::from(format!("{task} {epoch}")),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn no_write_after_the_last_checkpoint_leaves() {
        let store = Arc::new(InMemory::new());
        let tasks = Arc::new(AtomicU32::new(2));
        let wait = Duration::from_secs(1);
        let wal = Wal::start(store.clone(), "wal", Codec::None, 1, wait, tasks);
        {
            let mut save = std::pin::pin!(wal.save(entry("task", 1)));
            assert!(futures::poll!(&mut save).is_pending());
            tokio::task::yield_now().await;
        }
        drop(wal);
        tokio::time::sleep(wait * 2).await;
        assert!(store.list(None).next().await.is_none());

        // Drop the receiver during backoff after a failed PUT.
        let (done, receiver) = oneshot::channel();
        let all = vec![Request {
            data: vec![Bytes::new()],
            done,
        }];
        let mut attempts = 0;
        let put = |_: PutPayload| {
            attempts += 1;
            std::future::ready(Err(std::io::Error::other("not available")))
        };
        let path = Path::from("where");
        let mut writing = Box::pin(write(put, &path, "object".into(), all));
        assert!(futures::poll!(&mut writing).is_pending());
        drop(receiver);
        writing.await;
        assert_eq!(attempts, 1);
    }

    #[tokio::test]
    async fn tasks_share_an_object_and_find_their_part() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let tasks = Arc::new(AtomicU32::new(3));
        let wait = Duration::from_secs(60);
        let wal = Wal::start(store.clone(), "app/wal", Codec::Lz4, 7, wait, tasks);
        let save = |task| wal.save(entry(task, 5));
        let (x, y, z) = tokio::try_join!(save("x"), save("y"), save("z")).unwrap();
        assert!(x.object == y.object && y.object == z.object);
        let read = async |place: &Place, task: &str, epoch| {
            let saved = wal.fetch(place).await?;
            saved.open(task, epoch)
        };
        for (task, place) in [("x", &x), ("y", &y), ("z", &z)] {
            let place: Place = place.to_string().parse().unwrap();
            assert_eq!(read(&place, task, 5).await.unwrap(), entry(task, 5));
        }
        assert!(read(&x, "y", 5).await.is_err());
        assert!(read(&x, "x", 4).await.is_err());
    }
}
