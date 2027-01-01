//! An object store that counts requests and can add latency, to see what S3 would cost.

use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::{BoxStream, StreamExt};
use slatedb::object_store::path::Path;
use slatedb::object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};

#[derive(Debug, Default)]
pub struct Requests {
    /// PUT, POST, COPY and LIST: S3 charges the same for them.
    pub writes: AtomicU64,
    pub lists: AtomicU64,
    pub reads: AtomicU64,
    pub bytes_written: AtomicU64,
    #[cfg(test)]
    pub(crate) flushing: tokio::sync::Notify,
    #[cfg(test)]
    pub(crate) replaying: tokio::sync::Notify,
}

impl Requests {
    /// US dollars at S3 Standard prices in us-east-1: $5 per million writes and lists, $0.40 per
    /// million reads.
    pub fn cost(&self) -> f64 {
        let writes = self.writes.load(Relaxed) + self.lists.load(Relaxed);
        (writes as f64 * 5.0 + self.reads.load(Relaxed) as f64 * 0.4) / 1e6
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct Latency {
    pub write: Duration,
    pub read: Duration,
}

#[derive(Debug)]
pub struct Metered {
    inner: Arc<dyn ObjectStore>,
    requests: Arc<Requests>,
    latency: Latency,
}

impl Metered {
    pub fn new(inner: Arc<dyn ObjectStore>, latency: Latency) -> (Self, Arc<Requests>) {
        let requests = Arc::<Requests>::default();
        (
            Metered {
                inner,
                requests: requests.clone(),
                latency,
            },
            requests,
        )
    }

    async fn write(&self, _at: &Path, bytes: usize) {
        #[cfg(test)]
        if _at.as_ref().ends_with(".sst") {
            self.requests.flushing.notify_one();
        }
        self.requests.writes.fetch_add(1, Relaxed);
        self.requests.bytes_written.fetch_add(bytes as u64, Relaxed);
        delay(self.latency.write).await;
    }

    async fn read(&self) {
        self.requests.reads.fetch_add(1, Relaxed);
        delay(self.latency.read).await;
    }
}

async fn delay(d: Duration) {
    if !d.is_zero() {
        tokio::time::sleep(d).await;
    }
}

impl fmt::Display for Metered {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Metered({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for Metered {
    async fn put_opts(&self, at: &Path, data: PutPayload, opts: PutOptions) -> Result<PutResult> {
        self.write(at, data.content_length()).await;
        self.inner.put_opts(at, data, opts).await
    }

    /// The parts are not counted, only the upload as a whole.
    async fn put_multipart_opts(
        &self,
        at: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.write(at, 0).await;
        self.inner.put_multipart_opts(at, opts).await
    }

    async fn get_opts(&self, at: &Path, options: GetOptions) -> Result<GetResult> {
        #[cfg(test)]
        if at.as_ref().starts_with("wal/") {
            self.requests.replaying.notify_one();
        }
        self.read().await;
        self.inner.get_opts(at, options).await
    }

    async fn get_ranges(&self, at: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        self.read().await;
        self.inner.get_ranges(at, ranges).await
    }

    /// Deletes are free.
    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.requests.lists.fetch_add(1, Relaxed);
        let latency = self.latency.read;
        let list = self.inner.list(prefix);
        futures::stream::once(delay(latency))
            .flat_map(|()| futures::stream::empty())
            .chain(list)
            .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.requests.lists.fetch_add(1, Relaxed);
        delay(self.latency.read).await;
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.write(to, 0).await;
        self.inner.copy_opts(from, to, options).await
    }
}
