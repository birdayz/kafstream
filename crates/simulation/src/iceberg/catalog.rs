//! The catalog and table files are on the other side of the instance's host.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::Duration;

use anyhow::{Result, ensure};
use async_trait::async_trait;
use iceberg::io::FileIOBuilder;
use iceberg::spec::{FormatVersion, Schema};
use iceberg::table::Table;
use iceberg::{Runtime, TableIdent, TableRequirement, TableUpdate};
use kafstream_iceberg::{Catalog, MemoryCatalog};

use super::files::Files;
use crate::kafka::BROKERS;
use crate::{Host, Sim};

pub(crate) const CATALOG: i32 = BROKERS;
pub(crate) const FILES: i32 = BROKERS + 1;
const REQUEST: Duration = Duration::from_millis(30);

pub(crate) struct Server {
    pub memory: MemoryCatalog,
    pub pending: AtomicUsize,
    published: Box<dyn Fn(Table) + Send + Sync>,
}

impl Server {
    pub(crate) fn new(published: impl Fn(Table) + Send + Sync + 'static) -> Self {
        Self {
            memory: MemoryCatalog::default(),
            pending: AtomicUsize::new(0),
            published: Box::new(published),
        }
    }

    pub(crate) fn client(self: &Arc<Self>, sim: Arc<Sim>, host: Arc<Host>) -> Client {
        Client {
            server: self.clone(),
            link: Link {
                sim,
                host,
                endpoint: CATALOG,
            },
        }
    }

    pub async fn publish(
        &self,
        table: &TableIdent,
        requirements: Vec<TableRequirement>,
        updates: Vec<TableUpdate>,
    ) -> Result<Table> {
        self.memory.commit(table, requirements, updates).await?;
        let table = self.memory.load(table).await?;
        (self.published)(table.clone());
        Ok(table)
    }
}

pub(crate) struct Client {
    server: Arc<Server>,
    link: Link,
}

#[derive(Clone)]
pub(super) struct Link {
    pub sim: Arc<Sim>,
    pub host: Arc<Host>,
    endpoint: i32,
}

impl fmt::Debug for Link {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Link")
            .field("host", &self.host.name)
            .field("endpoint", &self.endpoint)
            .finish()
    }
}

impl Link {
    async fn pass(&self) {
        self.host.pass().await;
        self.host.pass_to(self.endpoint).await;
    }

    pub async fn request(&self, what: &str, typical: Duration) -> Result<()> {
        self.pass().await;
        self.log(format_args!("{what}"));
        tokio::time::sleep(self.sim.delay(typical)).await;
        self.pass().await;
        self.maybe_fail(what)
    }

    fn maybe_fail(&self, what: &str) -> Result<()> {
        ensure!(
            !self.sim.fault(0.02),
            "{}: {what} failed before effect",
            self.host.name
        );
        Ok(())
    }

    pub fn log(&self, step: fmt::Arguments<'_>) {
        self.sim
            .log(format_args!("{}: Iceberg {step}", self.host.name));
    }
}

impl Client {
    async fn commit_after(
        &self,
        table: &TableIdent,
        requirements: Vec<TableRequirement>,
        updates: Vec<TableUpdate>,
        after: Duration,
    ) -> Result<()> {
        self.link.pass().await;
        self.link.log(format_args!(
            "send commit to {table}, arrives after {after:?}"
        ));
        let link = self.link.clone();
        let server = self.server.clone();
        let table = table.clone();
        server.pending.fetch_add(1, Relaxed);
        let request = tokio::spawn(async move {
            // The server can finish this request after the caller is gone.
            tokio::time::sleep(after).await;
            let outcome = match link.maybe_fail("catalog commit") {
                Ok(()) => server.publish(&table, requirements, updates).await,
                Err(e) => Err(e),
            };
            server.pending.fetch_sub(1, Relaxed);
            match outcome {
                Ok(table) => {
                    let metadata = table.metadata();
                    link.log(format_args!(
                        "commit {} snapshot {:?}",
                        table.identifier(),
                        metadata.current_snapshot_id()
                    ));
                    Ok(())
                }
                Err(e) => {
                    link.log(format_args!("reject commit to {table}: {e:#}"));
                    Err(e)
                }
            }
        });
        let result = request.await?;
        if result.is_ok() && self.link.sim.fault(0.05) {
            self.link.log(format_args!("catalog commit answer lost"));
            std::future::pending::<()>().await;
        }
        self.link.pass().await;
        result
    }
}

#[async_trait]
impl Catalog for Client {
    async fn create(
        &self,
        table: &TableIdent,
        schema: Schema,
        version: FormatVersion,
    ) -> Result<()> {
        self.link
            .request(&format!("create {table}"), REQUEST)
            .await?;
        self.server.memory.create(table, schema, version).await
    }

    async fn load(&self, table: &TableIdent) -> Result<Table> {
        self.link.request(&format!("load {table}"), REQUEST).await?;
        let found = self.server.memory.load(table).await?;
        let link = Link {
            endpoint: FILES,
            ..self.link.clone()
        };
        let files = Files::new(link, found.file_io().clone());
        Ok(Table::builder()
            .identifier(found.identifier().clone())
            .metadata(found.metadata_ref())
            .file_io(FileIOBuilder::new(Arc::new(files)).build())
            .runtime(Runtime::current())
            .build()?)
    }

    async fn commit(
        &self,
        table: &TableIdent,
        requirements: Vec<TableRequirement>,
        updates: Vec<TableUpdate>,
    ) -> Result<()> {
        let after = if self.link.sim.fault(0.08) {
            Duration::from_secs(self.link.sim.dice().u64(31..91))
        } else {
            self.link.sim.delay(REQUEST)
        };
        self.commit_after(table, requirements, updates, after).await
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_commit_can_arrive_after_its_caller_gives_up() -> Result<()> {
        let sim = Sim::new(1);
        sim.calm();
        let host = Arc::new(Host::new("writer".into()));
        let server = Arc::new(Server::new(drop));
        let catalog = server.client(sim, host.clone());
        let table = TableIdent::from_strs(["iceberg", "late"])?;
        catalog
            .create(&table, Schema::builder().build()?, FormatVersion::V2)
            .await?;
        let update = TableUpdate::SetProperties {
            updates: [("committed".to_string(), "yes".to_string())].into(),
        };
        let mut request =
            Box::pin(catalog.commit_after(&table, vec![], vec![update], Duration::from_secs(60)));
        assert!(
            tokio::time::timeout(Duration::from_secs(1), &mut request)
                .await
                .is_err()
        );
        drop(request);
        host.set(crate::host::Health::Killed);
        assert!(
            !server
                .memory
                .load(&table)
                .await?
                .metadata()
                .properties()
                .contains_key("committed")
        );
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(
            server.memory.load(&table).await?.metadata().properties()["committed"],
            "yes"
        );
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn files_are_shared_but_go_through_the_callers_host() -> Result<()> {
        let sim = Sim::new(2);
        sim.calm();
        let host = Arc::new(Host::new("writer".into()));
        let server = Arc::new(Server::new(drop));
        let catalog = server.client(sim.clone(), host.clone());
        let table = TableIdent::from_strs(["iceberg", "files"])?;
        catalog
            .create(&table, Schema::builder().build()?, FormatVersion::V2)
            .await?;
        let loaded = catalog.load(&table).await?;
        let path = "memory://iceberg.files/test";
        loaded
            .file_io()
            .new_output(path)?
            .write(Bytes::from_static(b"hello"))
            .await?;
        let reader = server.client(sim, Arc::new(Host::new("reader".into())));
        let found = reader.load(&table).await?;
        assert_eq!(
            found
                .file_io()
                .new_input(path)?
                .reader()
                .await?
                .read(1..4)
                .await?,
            &b"ell"[..]
        );
        host.cut(FILES);
        let input = loaded.file_io().new_input(path)?;
        assert!(
            tokio::time::timeout(Duration::from_secs(1), input.read())
                .await
                .is_err()
        );
        host.mend();
        assert_eq!(input.read().await?, &b"hello"[..]);
        Ok(())
    }
}
