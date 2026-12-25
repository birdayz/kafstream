//! Object storage as one host sees it: slow, and sometimes failing.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use futures::stream::{self, BoxStream};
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

#[derive(Clone)]
pub struct Storage {
    pub sim: Arc<Sim>,
    pub host: Arc<Host>,
    pub shared: Arc<InMemory>,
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
        self.request(what, WRITE, self.shared.put_opts(at, data, o))
            .await
    }

    async fn put_multipart_opts(
        &self,
        at: &Path,
        o: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        let begin = self.shared.put_multipart_opts(at, o);
        let inner = self.request(format!("begin {at}"), WRITE, begin).await?;
        Ok(Box::new(Upload {
            at: at.clone(),
            storage: self.clone(),
            inner,
        }))
    }

    async fn get_opts(&self, at: &Path, o: GetOptions) -> Result<GetResult> {
        let what = format!("get {at}");
        self.request(what, READ, self.shared.get_opts(at, o)).await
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
                    .request(what, WRITE, storage.shared.delete(&at))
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
            let all = async { Ok(storage.shared.list(prefix.as_ref())) };
            match storage.request(what, READ, all).await {
                Ok(all) => all,
                Err(e) => stream::once(async { Err(e) }).boxed(),
            }
        };
        stream::once(list).flatten().boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        let what = format!("list {}", prefix.map_or("", |p| p.as_ref()));
        self.request(what, READ, self.shared.list_with_delimiter(prefix))
            .await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, o: CopyOptions) -> Result<()> {
        let what = format!("copy {from} {to}");
        self.request(what, WRITE, self.shared.copy_opts(from, to, o))
            .await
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
        self.storage
            .request(what, WRITE, self.inner.complete())
            .await
    }

    async fn abort(&mut self) -> Result<()> {
        self.inner.abort().await
    }
}
