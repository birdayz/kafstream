//! Where the state of an application is, and what it contains.
//!
//! ```text
//! <app>/app.json          sub-topologies and stores
//! <app>/descriptors.pb    protobuf types of the stores
//! <app>/state/<sub>/<partition>/   one SlateDB per task
//! ```

use std::collections::BTreeMap;
use std::sync::Arc;

use anyhow::{Context, bail, ensure};
use serde::{Deserialize, Serialize};
use slatedb::object_store::path::Path;
use slatedb::object_store::prefix::PrefixStore;
use slatedb::object_store::{
    self, ObjectStore, ObjectStoreExt, PutMode, PutOptions, UpdateVersion, parse_url_opts,
};

use crate::Result;
use crate::topology::{StoreInfo, SubTopology, Work};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppInfo {
    pub app_id: String,
    pub subs: Vec<SubInfo>,
    /// Topics that any version has read, and the sub-topology that did it.
    pub topics: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubInfo {
    pub name: String,
    pub partitions: i32,
    pub sources: Vec<String>,
    pub sinks: Vec<String>,
    pub stores: Vec<StoreInfo>,
}

impl SubInfo {
    pub(crate) fn new(sub: &SubTopology, partitions: i32) -> Self {
        SubInfo {
            name: sub.name.clone(),
            partitions,
            sources: sub.sources.clone(),
            sinks: sub.sinks.clone(),
            stores: sub.stores.clone(),
        }
    }
}

impl AppInfo {
    /// Which sub-topology reads which topic. Custom work keeps track of its progress on its own.
    pub(crate) fn topics(subs: &[SubTopology]) -> BTreeMap<String, String> {
        let tasks = subs.iter().filter(|s| matches!(s.work, Work::Process(_)));
        let topics = tasks.flat_map(|s| s.sources.iter().map(|t| (t.clone(), s.name.clone())));
        topics.collect()
    }

    /// What is known after this version has joined the ones before.
    fn after(&self, before: &AppInfo) -> Result<AppInfo> {
        let mut now = self.clone();
        for (topic, sub) in &before.topics {
            let known = now.topics.entry(topic.clone()).or_insert(sub.clone());
            ensure!(
                known == sub,
                "the topic {topic} was processed together with others as {sub:?}, and would now be part of \
                 {known:?}. Tasks cannot be merged or split later, so this needs a new application ID"
            );
        }
        Ok(now)
    }
}

#[derive(Debug, Clone)]
pub struct Layout {
    app_id: String,
}

impl Layout {
    pub fn new(app_id: &str) -> Self {
        Layout {
            app_id: app_id.to_string(),
        }
    }

    pub fn task_db(&self, sub: &str, partition: i32) -> String {
        format!("{}/state/{sub}/{partition}", self.app_id)
    }

    fn info(&self) -> Path {
        format!("{}/app.json", self.app_id).into()
    }

    fn descriptors(&self) -> Path {
        format!("{}/descriptors.pb", self.app_id).into()
    }

    /// Saves what the application consists of. Fails if its tasks are not compatible with an earlier version.
    ///
    /// Has to be done before any task starts, so that others know about this version.
    pub(crate) async fn save(
        &self,
        store: &dyn ObjectStore,
        info: &AppInfo,
        descriptors: Vec<u8>,
    ) -> Result<()> {
        self.join(store, info).await?;
        store.put(&self.descriptors(), descriptors.into()).await?;
        Ok(())
    }

    async fn join(&self, store: &dyn ObjectStore, info: &AppInfo) -> Result<()> {
        // Others may do the same right now. One of them wins, and the rest has to look again.
        for _ in 0..100 {
            let (now, mode) = match store.get(&self.info()).await {
                Ok(old) => {
                    let version = UpdateVersion {
                        e_tag: old.meta.e_tag.clone(),
                        version: old.meta.version.clone(),
                    };
                    let before: AppInfo = serde_json::from_slice(&old.bytes().await?)
                        .with_context(|| format!("cannot read {}", self.info()))?;
                    let now = info.after(&before)?;
                    if now == before {
                        return Ok(());
                    }
                    (now, PutMode::Update(version))
                }
                Err(object_store::Error::NotFound { .. }) => (info.clone(), PutMode::Create),
                Err(e) => return Err(e.into()),
            };
            let json = serde_json::to_vec_pretty(&now)?;
            let options = PutOptions {
                mode,
                ..Default::default()
            };
            match (store.put_opts(&self.info(), json.clone().into(), options)).await {
                Ok(_) => return Ok(()),
                Err(
                    object_store::Error::AlreadyExists { .. }
                    | object_store::Error::Precondition { .. },
                ) => {}
                // Directories cannot do it. They are for experiments with one instance.
                Err(
                    object_store::Error::NotImplemented { .. }
                    | object_store::Error::NotSupported { .. },
                ) => {
                    store.put(&self.info(), json.into()).await?;
                    return Ok(());
                }
                Err(e) => return Err(e.into()),
            }
        }
        bail!("{} is changed by others all the time", self.info())
    }

    /// The application and its encoded `FileDescriptorSet`.
    pub async fn load(&self, store: &dyn ObjectStore) -> Result<(AppInfo, Vec<u8>)> {
        let info = store.get(&self.info()).await?.bytes().await?;
        let descriptors = store.get(&self.descriptors()).await?.bytes().await?;
        Ok((serde_json::from_slice(&info)?, descriptors.to_vec()))
    }
}

/// Opens the object store behind a URL such as `s3://bucket/prefix` or `file:///path`. Credentials and
/// options come from the environment (`AWS_ACCESS_KEY_ID`, `AWS_ENDPOINT_URL`, `AWS_ALLOW_HTTP`, ...).
pub fn open_store(url: &str) -> Result<Arc<dyn ObjectStore>> {
    let env = std::env::vars().map(|(k, v)| (k.to_ascii_lowercase(), v));
    let (store, prefix) = parse_url_opts(&url.parse()?, env)?;
    Ok(match prefix.as_ref() {
        "" => store.into(),
        _ => Arc::new(PrefixStore::new(store, prefix)),
    })
}

#[cfg(test)]
mod tests {
    use futures::stream::BoxStream;
    use slatedb::object_store::memory::InMemory;
    use slatedb::object_store::{
        CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
        PutMultipartOptions, PutPayload, PutResult,
    };

    use super::*;
    use crate::{Topic, Topology};

    const A: Topic<String, u64> = Topic::new("a");
    const B: Topic<String, u64> = Topic::new("b");
    const C: Topic<String, u64> = Topic::new("c");

    /// Starts a version of an application.
    async fn start(objects: &dyn ObjectStore, build: impl FnOnce(&Topology)) -> Result<()> {
        let t = Topology::new("app");
        build(&t);
        let subs = t.subs()?;
        let info = AppInfo {
            app_id: "app".into(),
            subs: subs.iter().map(|s| SubInfo::new(s, 1)).collect(),
            topics: AppInfo::topics(&subs),
        };
        Layout::new("app").save(objects, &info, Vec::new()).await
    }

    fn separate(t: &Topology) {
        t.stream(A).count("a");
        t.stream(B).count("b");
    }

    #[tokio::test]
    async fn tasks_cannot_be_merged_or_split() {
        let objects = InMemory::new();
        start(&objects, separate).await.unwrap();
        let merged = |t: &Topology| drop(t.stream(A).merge(t.stream(B)).count("both"));
        let error = start(&objects, merged).await.unwrap_err().to_string();
        assert!(error.contains("new application ID"), "{error}");
        // Not even after a version that did not have the topic at all.
        start(&objects, |t| drop(t.stream(A).count("a")))
            .await
            .unwrap();
        assert!(start(&objects, merged).await.is_err());
        start(&objects, separate).await.unwrap();
        // A topic that nobody has read yet can join, whatever the order in the code is.
        start(&objects, |t| {
            drop(t.stream(C).merge(t.stream(A)).count("a"))
        })
        .await
        .unwrap();
        assert!(
            start(&objects, |t| drop(t.stream(C).count("c")))
                .await
                .is_err()
        );
    }

    /// Lets others go first at every operation, so that everything that can overlap does.
    #[derive(Debug, Default)]
    struct Busy(InMemory);

    impl std::fmt::Display for Busy {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("busy")
        }
    }

    type Stored<T> = object_store::Result<T>;

    #[async_trait::async_trait]
    impl ObjectStore for Busy {
        async fn put_opts(&self, at: &Path, data: PutPayload, o: PutOptions) -> Stored<PutResult> {
            tokio::task::yield_now().await;
            self.0.put_opts(at, data, o).await
        }

        async fn put_multipart_opts(
            &self,
            at: &Path,
            o: PutMultipartOptions,
        ) -> Stored<Box<dyn MultipartUpload>> {
            self.0.put_multipart_opts(at, o).await
        }

        async fn get_opts(&self, at: &Path, o: GetOptions) -> Stored<GetResult> {
            tokio::task::yield_now().await;
            self.0.get_opts(at, o).await
        }

        fn delete_stream(
            &self,
            all: BoxStream<'static, Stored<Path>>,
        ) -> BoxStream<'static, Stored<Path>> {
            self.0.delete_stream(all)
        }

        fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Stored<ObjectMeta>> {
            self.0.list(prefix)
        }

        async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Stored<ListResult> {
            self.0.list_with_delimiter(prefix).await
        }

        async fn copy_opts(&self, from: &Path, to: &Path, o: CopyOptions) -> Stored<()> {
            self.0.copy_opts(from, to, o).await
        }
    }

    /// Two versions that start at the same time and do not fit together: one of them has to fail.
    #[tokio::test]
    async fn one_of_two_versions_wins() {
        let merged = |t: &Topology| drop(t.stream(A).merge(t.stream(B)).count("both"));
        for before in [false, true] {
            let objects = Busy::default();
            if before {
                // Now they replace the file instead of creating it.
                start(&objects, |t| drop(t.stream(C).count("c")))
                    .await
                    .unwrap();
            }
            let (x, y) = tokio::join!(start(&objects, separate), start(&objects, merged));
            assert!(x.is_ok() != y.is_ok(), "{x:?} {y:?}");
        }
    }
}
