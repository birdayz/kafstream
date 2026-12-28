//! Object storage as one host sees it: slow, and sometimes failing.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use futures::stream::{self, BoxStream};
use futures::{StreamExt, TryStreamExt};
use slatedb::object_store::memory::InMemory;
use slatedb::object_store::path::Path;
use slatedb::object_store::{
    CopyOptions, Error, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
    UploadPart,
};

use crate::{Host, Sim};

const READ: Duration = Duration::from_millis(15);
const WRITE: Duration = Duration::from_millis(40);

/// What all hosts share. The objects have simulated times too, because SlateDB deletes those that are old.
#[derive(Debug, Default)]
pub struct Objects {
    all: InMemory,
    written: Mutex<BTreeMap<Path, DateTime<Utc>>>,
}

impl Objects {
    /// Databases that nobody has closed hold themselves in memory, and all of this with them.
    pub async fn clear(&self) {
        let all: Vec<_> = self.all.list(None).map_ok(|o| o.location).collect().await;
        for at in all.into_iter().flatten() {
            let _ = self.all.delete(&at).await;
        }
        self.written.lock().expect("no panics here").clear();
    }

    fn note(&self, at: &Path, sim: &Sim) {
        let now = DateTime::from_timestamp_millis(sim.now_ms()).expect("in range");
        let mut written = self.written.lock().expect("no panics here");
        written.insert(at.clone(), now);
    }

    fn correct(&self, mut meta: ObjectMeta) -> ObjectMeta {
        let written = self.written.lock().expect("no panics here");
        if let Some(at) = written.get(&meta.location) {
            meta.last_modified = *at;
        }
        meta
    }
}

#[derive(Clone)]
pub struct Storage {
    pub sim: Arc<Sim>,
    pub host: Arc<Host>,
    pub shared: Arc<Objects>,
}

impl fmt::Debug for Storage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Storage")
    }
}

impl fmt::Display for Storage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("simulated storage")
    }
}

impl Storage {
    fn error(&self, what: &str) -> Error {
        self.sim
            .log(format_args!("{}: {what} fails", self.host.name));
        Error::Generic {
            store: "simulated",
            source: format!("{what} failed").into(),
        }
    }

    /// Does something. It can fail before it had an effect, or after that.
    async fn request<T>(
        &self,
        what: String,
        typical: Duration,
        f: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        self.host.pass().await;
        tokio::time::sleep(self.sim.delay(typical / 2)).await;
        // The request may have been sent before the host failed, or not.
        if self.sim.dice().bool() {
            self.host.pass().await;
        }
        if self.sim.fault(0.003) {
            return Err(self.error(&what));
        }
        let result = f.await;
        self.sim.log(format_args!(
            "{}: {what} {}",
            self.host.name,
            if result.is_ok() { "ok" } else { "refused" }
        ));
        tokio::time::sleep(self.sim.delay(typical / 2)).await;
        self.host.pass().await;
        if self.sim.fault(0.003) {
            return Err(self.error(&format!("the answer to {what}")));
        }
        result
    }
}

#[async_trait::async_trait]
impl ObjectStore for Storage {
    async fn put_opts(&self, at: &Path, data: PutPayload, o: PutOptions) -> Result<PutResult> {
        let what = format!("put {at} ({} bytes)", data.content_length());
        let put = async {
            let done = self.shared.all.put_opts(at, data, o).await?;
            self.shared.note(at, &self.sim);
            Ok(done)
        };
        self.request(what, WRITE, put).await
    }

    async fn put_multipart_opts(
        &self,
        at: &Path,
        o: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        let begin = self.shared.all.put_multipart_opts(at, o);
        let inner = self.request(format!("begin {at}"), WRITE, begin).await?;
        Ok(Box::new(Upload {
            at: at.clone(),
            storage: self.clone(),
            inner,
        }))
    }

    async fn get_opts(&self, at: &Path, o: GetOptions) -> Result<GetResult> {
        let what = format!("get {at}");
        let get = async {
            let mut found = self.shared.all.get_opts(at, o).await?;
            found.meta = self.shared.correct(found.meta);
            Ok(found)
        };
        self.request(what, READ, get).await
    }

    fn delete_stream(
        &self,
        all: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let storage = self.clone();
        let delete = move |at: Result<Path>| {
            let storage = storage.clone();
            async move {
                let at = at?;
                let what = format!("delete {at}");
                storage
                    .request(what, WRITE, storage.shared.all.delete(&at))
                    .await?;
                Ok(at)
            }
        };
        all.then(delete).boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        let (storage, prefix) = (self.clone(), prefix.cloned());
        let list = async move {
            let what = format!("list {}", prefix.as_ref().map_or("", |p| p.as_ref()));
            let all = async { Ok(storage.shared.all.list(prefix.as_ref())) };
            match storage.request(what, READ, all).await {
                Ok(all) => {
                    let shared = storage.shared.clone();
                    all.map_ok(move |meta| shared.correct(meta)).boxed()
                }
                Err(e) => stream::once(async { Err(e) }).boxed(),
            }
        };
        stream::once(list).flatten().boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        let what = format!("list {}", prefix.map_or("", |p| p.as_ref()));
        let list = async {
            let mut found = self.shared.all.list_with_delimiter(prefix).await?;
            let all = std::mem::take(&mut found.objects).into_iter();
            found.objects = all.map(|meta| self.shared.correct(meta)).collect();
            Ok(found)
        };
        self.request(what, READ, list).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, o: CopyOptions) -> Result<()> {
        let what = format!("copy {from} {to}");
        let copy = async {
            self.shared.all.copy_opts(from, to, o).await?;
            self.shared.note(to, &self.sim);
            Ok(())
        };
        self.request(what, WRITE, copy).await
    }
}

#[derive(Debug)]
struct Upload {
    at: Path,
    storage: Storage,
    inner: Box<dyn MultipartUpload>,
}

#[async_trait::async_trait]
impl MultipartUpload for Upload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let (storage, at) = (self.storage.clone(), self.at.clone());
        let part = self.inner.put_part(data);
        Box::pin(async move { storage.request(format!("part of {at}"), WRITE, part).await })
    }

    async fn complete(&mut self) -> Result<PutResult> {
        let what = format!("complete {}", self.at);
        let complete = async {
            let done = self.inner.complete().await?;
            self.storage.shared.note(&self.at, &self.storage.sim);
            Ok(done)
        };
        self.storage.request(what, WRITE, complete).await
    }

    async fn abort(&mut self) -> Result<()> {
        self.inner.abort().await
    }
}
