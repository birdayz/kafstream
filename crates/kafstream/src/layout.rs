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
use crate::topology::{StoreInfo, SubTopology};
use crate::world::World;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppInfo {
    pub app_id: String,
    pub subs: Vec<SubInfo>,
    /// Topics that any version has read, and the sub-topology that did it.
    pub topics: BTreeMap<String, String>,
    /// Stores that any version has had, as `<sub-topology>/<store>`, and the number of partitions that their keys
    /// are divided into.
    #[serde(default)]
    pub stores: BTreeMap<String, i32>,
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
    pub(crate) fn new(
        app_id: &str,
        subs: &[SubTopology],
        partitions: impl Fn(&SubTopology) -> i32,
    ) -> Self {
        let infos: Vec<_> = subs
            .iter()
            .map(|s| SubInfo::new(s, partitions(s)))
            .collect();
        let stores = infos.iter().flat_map(|s| {
            let names = s
                .stores
                .iter()
                .map(|store| format!("{}/{}", s.name, store.name));
            names.map(|name| (name, s.partitions))
        });
        AppInfo {
            app_id: app_id.to_string(),
            topics: AppInfo::topics(subs),
            stores: stores.collect(),
            subs: infos,
        }
    }

    /// Which sub-topology reads which topic.
    fn topics(subs: &[SubTopology]) -> BTreeMap<String, String> {
        let topics = subs
            .iter()
            .flat_map(|s| s.sources.iter().map(|t| (t.clone(), s.name.clone())));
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
        for (store, &count) in &before.stores {
            let known = *now.stores.entry(store.clone()).or_insert(count);
            ensure!(
                known == count,
                "the state of the store {store:?} is divided into {count} partitions, but its source topics now \
                 have {known}. Most keys would be in another partition than their state. Go back to {count} \
                 partitions, or give the store a new name to start with an empty one. With a `repartition_by` before the \
                 state, its number of partitions does not depend on the source any more"
            );
        }
        Ok(now)
    }
}

/// Somebody else has written down the time between two looks at our clock, without the fraction of the second.
fn ahead(before: i64, written: i64, after: i64) -> i64 {
    match written {
        _ if written + 1000 < before => before - written - 1000,
        _ if written > after => after - written,
        _ => 0,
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

    /// Where the log of all tasks is.
    pub(crate) fn wal(&self) -> String {
        format!("{}/wal", self.app_id)
    }

    fn info(&self) -> Path {
        format!("{}/app.json", self.app_id).into()
    }

    fn descriptors(&self) -> Path {
        format!("{}/descriptors.pb", self.app_id).into()
    }

    /// Saves what the application consists of. Fails if its tasks are not compatible with an earlier version.
    ///
    /// Has to be done before any task starts, so that others know about this version. Returns by how many milliseconds
    /// our clock is ahead of that of the object storage, or behind (R-19).
    pub(crate) async fn save(
        &self,
        store: &dyn ObjectStore,
        info: &AppInfo,
        descriptors: Vec<u8>,
        world: &World,
    ) -> Result<i64> {
        self.join(store, info).await?;
        let before = world.now();
        store.put(&self.descriptors(), descriptors.into()).await?;
        // If others have written it again since, that does not matter: it was also right now.
        let written = store.head(&self.descriptors()).await?.last_modified;
        Ok(ahead(before, written.timestamp_millis(), world.now()))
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
        start_with(objects, 1, build).await
    }

    async fn start_with(
        objects: &dyn ObjectStore,
        partitions: i32,
        build: impl FnOnce(&Topology),
    ) -> Result<()> {
        let t = Topology::new("app");
        build(&t);
        let info = AppInfo::new("app", &t.subs()?, |_| partitions);
        let world = World::real();
        let layout = Layout::new("app");
        layout
            .save(objects, &info, Vec::new(), &world)
            .await
            .map(drop)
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

    /// With another number of partitions, a key would be in another task than its state.
    #[tokio::test]
    async fn state_keeps_its_number_of_partitions() {
        let objects = InMemory::new();
        let count = |name: &'static str| move |t: &Topology| drop(t.stream(A).count(name));
        let stateless = |t: &Topology| {
            t.stream(A).to(B);
        };
        start_with(&objects, 4, count("a")).await.unwrap();
        start_with(&objects, 4, count("a")).await.unwrap();
        for n in [2, 8] {
            let error = start_with(&objects, n, count("a")).await.unwrap_err();
            let error = error.to_string();
            assert!(error.contains("divided into 4") && error.contains(&format!("have {n}")));
        }
        // Without state it does not matter. But the old state is still divided as before.
        start_with(&objects, 8, stateless).await.unwrap();
        assert!(start_with(&objects, 8, count("a")).await.is_err());
        start_with(&objects, 8, count("b")).await.unwrap();
        assert!(start_with(&objects, 4, count("b")).await.is_err());
        start_with(&objects, 4, count("a")).await.unwrap();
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

    #[test]
    fn a_wrong_clock_is_noticed() {
        // The question takes 300 ms, and the answer has no fraction of the second.
        let ahead = |by: i64| {
            let now = 1_800_000_000_700;
            super::ahead(now + by, (now + 100) / 1000 * 1000, now + 300 + by)
        };
        for by in [0, 200, -300, 1000, -1000] {
            assert!(ahead(by).abs() < 2000, "{by}");
        }
        for by in [10_000, 3_600_000, -10_000, -3_600_000] {
            assert!((ahead(by) - by).abs() < 2000, "{by}");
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
