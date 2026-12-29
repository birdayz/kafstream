//! Somebody who reads the state from outside while the application runs (C-19).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Error, Result, bail, ensure};
use kafka_client::{Client, Security};
use kstreams::layout::{Layout, SubInfo};
use kstreams::state::AppReader;
use slatedb::object_store::ObjectStore;

use crate::network::Wire;
use crate::objects::{Objects, Storage};
use crate::{Cluster, Host, Sim};

pub(crate) struct Outside {
    sim: Arc<Sim>,
    cluster: Arc<Cluster>,
    host: Arc<Host>,
    objects: Arc<dyn ObjectStore>,
    /// The last checkpoint of each task that was seen.
    seen: BTreeMap<(String, i32), u64>,
}

impl Outside {
    pub fn new(sim: Arc<Sim>, cluster: Arc<Cluster>, shared: Arc<Objects>) -> Self {
        let host = Arc::new(Host::new("outside".into()));
        let objects = Arc::new(Storage {
            sim: sim.clone(),
            host: host.clone(),
            shared,
        });
        Outside {
            sim,
            cluster,
            host,
            objects,
            seen: BTreeMap::new(),
        }
    }

    /// Only returns if something is wrong. Requests can fail, and that is not.
    pub async fn watch(&mut self) -> Error {
        loop {
            let pause = self.sim.dice().u64(100..5000);
            tokio::time::sleep(Duration::from_millis(pause)).await;
            let look = tokio::time::timeout(Duration::from_secs(60), self.look(false));
            if let Ok(Err(e)) = look.await {
                let e = e.context("somebody reads the state from outside");
                let what = format!("{e:#}");
                if what.contains("WRONG") || what.contains("changed or deleted") {
                    return e;
                }
                self.sim.log(format_args!("outside: {what}"));
            }
        }
    }

    /// When nothing fails any more.
    pub async fn look_at_all(&mut self) -> Result<()> {
        self.look(true).await
    }

    async fn look(&mut self, all: bool) -> Result<()> {
        let wire = Wire {
            sim: self.sim.clone(),
            host: self.host.clone(),
            cluster: self.cluster.clone(),
        };
        let on = tokio::runtime::Handle::current();
        let (brokers, security) = (Cluster::address(), Security::default());
        let client = Client::connect_on(on, Arc::new(wire), &brokers, "outside", security).await?;
        let (info, _) = Layout::new("app").load(&*self.objects).await?;
        for sub in &info.subs {
            let partitions = match all {
                true => 0..sub.partitions,
                false => {
                    let p = self.sim.dice().i32(0..sub.partitions);
                    p..p + 1
                }
            };
            for p in partitions {
                self.read(&client, sub, p, all).await?;
            }
        }
        Ok(())
    }

    async fn read(&mut self, client: &Client, sub: &SubInfo, p: i32, all: bool) -> Result<()> {
        let least = self.visible(sub, p);
        let states = AppReader::new(self.objects.clone(), "app");
        // Only the files, sometimes. Then it does not know how old they are.
        let files_only = !all && self.sim.dice().u8(..4) == 0;
        let states = match files_only {
            true => states,
            false => states.with_wal(client.clone()),
        };
        let Some(reader) = states.task(sub, p).await? else {
            ensure!(least == 0, "WRONG: {}/{p} has no state", sub.name);
            return Ok(());
        };
        let epoch = reader.epoch();
        reader.close().await?;
        let most = self.cluster.decided_checkpoint("app", &sub.name, p);
        if files_only {
            ensure!(
                epoch <= most,
                "WRONG: {}/{p} has {epoch} in files, committed is {most}",
                sub.name
            );
            return Ok(());
        }
        let seen = self.seen.entry((sub.name.clone(), p)).or_default();
        if epoch < least || epoch > most || epoch < *seen {
            bail!(
                "WRONG: {}/{p} is at checkpoint {epoch}, it was {seen} before, and {least} to {most} are committed",
                sub.name
            );
        }
        *seen = epoch;
        Ok(())
    }

    /// What everybody can already see of the commits.
    fn visible(&self, sub: &SubInfo, p: i32) -> u64 {
        let epoch = |topic: &String| {
            let (_, metadata) = self.cluster.progress("app", topic, p).0?;
            metadata.split(':').nth(1)?.parse().ok()
        };
        sub.sources.iter().filter_map(epoch).max().unwrap_or(0)
    }
}
