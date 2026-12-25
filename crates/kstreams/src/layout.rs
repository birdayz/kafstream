//! Where the state of an application is, and what it contains.
//!
//! ```text
//! <app>/app.json          sub-topologies and stores
//! <app>/descriptors.pb    protobuf types of the stores
//! <app>/state/<sub>/<partition>/   one SlateDB per task
//! ```

use std::sync::Arc;

use serde::{Deserialize, Serialize};
use slatedb::object_store::path::Path;
use slatedb::object_store::prefix::PrefixStore;
use slatedb::object_store::{ObjectStore, ObjectStoreExt, parse_url_opts};

use crate::Result;
use crate::topology::{StoreInfo, SubTopology};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppInfo {
    pub app_id: String,
    pub subs: Vec<SubInfo>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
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

    pub(crate) async fn save(
        &self,
        store: &dyn ObjectStore,
        info: &AppInfo,
        descriptors: Vec<u8>,
    ) -> Result<()> {
        store.put(&self.descriptors(), descriptors.into()).await?;
        store
            .put(&self.info(), serde_json::to_vec_pretty(info)?.into())
            .await?;
        Ok(())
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
