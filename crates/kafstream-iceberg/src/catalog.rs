//! What the sink needs from a catalog.

use std::collections::HashMap;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use iceberg::spec::{FormatVersion, Schema};
use iceberg::table::Table;
use iceberg::{
    Catalog as _, CatalogBuilder, ErrorKind, NamespaceIdent, Runtime, TableCreation, TableIdent,
    TableRequirement, TableUpdate,
};
use iceberg_catalog_rest::{
    REST_CATALOG_PROP_URI, REST_CATALOG_PROP_WAREHOUSE, RestCatalog, RestCatalogBuilder,
};
use iceberg_storage_opendal::OpenDalResolvingStorageFactory;
use reqwest::StatusCode;
use serde::{Deserialize, Serialize};
use tokio::sync::OnceCell;

const TIMEOUT: Duration = Duration::from_secs(30);

/// A catalog of tables. There is one for the REST protocol, and [`MemoryCatalog`](crate::MemoryCatalog) for tests.
#[async_trait]
pub trait Catalog: Send + Sync + 'static {
    /// Creates the table and its namespace, if they do not exist.
    async fn create(
        &self,
        table: &TableIdent,
        schema: Schema,
        version: FormatVersion,
    ) -> Result<()>;

    /// The table as it is now, with new credentials for its files. The file writer must
    /// time out individual uploads, as OpenDAL does for the REST catalog.
    async fn load(&self, table: &TableIdent) -> Result<Table>;

    /// Does all updates or none, and only if the table fulfills the requirements. After an error, they may still have
    /// been done, or will be.
    async fn commit(
        &self,
        table: &TableIdent,
        requirements: Vec<TableRequirement>,
        updates: Vec<TableUpdate>,
    ) -> Result<()>;
}

/// iceberg-rust can only append so far. It also loads the table again before each commit and applies the change to
/// whatever it finds, while we depend on the exact version that we have seen. So commits are sent from here.
pub(crate) struct Rest {
    properties: HashMap<String, String>,
    connected: OnceCell<Connected>,
}

struct Connected {
    catalog: RestCatalog,
    http: reqwest::Client,
    /// `<uri>/v1/<prefix>`
    base: String,
}

#[derive(Deserialize)]
struct CatalogConfig {
    #[serde(default)]
    defaults: HashMap<String, String>,
    #[serde(default)]
    overrides: HashMap<String, String>,
}

#[derive(Serialize)]
struct CommitRequest<'a> {
    identifier: &'a TableIdent,
    requirements: Vec<TableRequirement>,
    updates: Vec<TableUpdate>,
}

impl Rest {
    pub fn new(properties: HashMap<String, String>) -> Self {
        Rest {
            properties,
            connected: OnceCell::new(),
        }
    }

    async fn connected(&self) -> Result<&Connected> {
        self.connected
            .get_or_try_init(|| Connected::new(&self.properties))
            .await
    }
}

impl Connected {
    async fn new(properties: &HashMap<String, String>) -> Result<Self> {
        use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderName, HeaderValue};
        let catalog = RestCatalogBuilder::default()
            .with_storage_factory(std::sync::Arc::new(OpenDalResolvingStorageFactory::new()))
            .load("kstreams", properties.clone())
            .await?;
        let mut headers = HeaderMap::new();
        #[expect(
            clippy::iter_over_hash_type,
            reason = "the order of headers does not matter"
        )]
        for (k, v) in properties {
            if let Some(name) = k.strip_prefix("header.") {
                headers.insert(HeaderName::try_from(name)?, HeaderValue::from_str(v)?);
            }
        }
        if let Some(token) = properties.get("token") {
            headers.insert(
                AUTHORIZATION,
                HeaderValue::from_str(&format!("Bearer {token}"))?,
            );
        }
        let http = reqwest::Client::builder()
            .default_headers(headers)
            .timeout(TIMEOUT)
            .build()?;
        let uri = properties[REST_CATALOG_PROP_URI].trim_end_matches('/');
        let warehouse = &properties[REST_CATALOG_PROP_WAREHOUSE];
        let config: CatalogConfig = http
            .get(format!("{uri}/v1/config"))
            .query(&[("warehouse", warehouse)])
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        let find = |k: &str| config.overrides.get(k).or(config.defaults.get(k)).cloned();
        let uri = find("uri").unwrap_or(uri.to_string());
        let mut base = format!("{}/v1", uri.trim_end_matches('/'));
        if let Some(prefix) = find("prefix") {
            base = format!("{base}/{prefix}");
        }
        Ok(Connected {
            catalog,
            http,
            base,
        })
    }
}

#[async_trait]
impl Catalog for Rest {
    async fn create(
        &self,
        table: &TableIdent,
        schema: Schema,
        version: FormatVersion,
    ) -> Result<()> {
        let catalog = &self.connected().await?.catalog;
        let namespace = table.namespace();
        if !catalog.namespace_exists(namespace).await? {
            ignore(catalog.create_namespace(namespace, HashMap::new()).await)?;
        }
        if !catalog.table_exists(table).await? {
            let version = (version as u8).to_string();
            let creation = TableCreation::builder()
                .name(table.name().to_string())
                .schema(schema)
                // `TableCreation` has a field for this, but iceberg-rust does not send it.
                .properties([("format-version".to_string(), version)])
                .build();
            ignore(catalog.create_table(namespace, creation).await)?;
        }
        Ok(())
    }

    async fn load(&self, table: &TableIdent) -> Result<Table> {
        let found = self.connected().await?.catalog.load_table(table).await?;
        // The runtime that made the connection may be gone.
        Ok(Table::builder()
            .identifier(found.identifier().clone())
            .metadata(found.metadata_ref())
            .file_io(found.file_io().clone())
            .runtime(Runtime::current())
            .build()?)
    }

    async fn commit(
        &self,
        table: &TableIdent,
        requirements: Vec<TableRequirement>,
        updates: Vec<TableUpdate>,
    ) -> Result<()> {
        let Connected { http, base, .. } = self.connected().await?;
        let url = format!(
            "{base}/namespaces/{}/tables/{}",
            namespace_path(table.namespace()),
            table.name()
        );
        let request = CommitRequest {
            identifier: table,
            requirements,
            updates,
        };
        let response = http.post(url).json(&request).send().await?;
        match response.status() {
            StatusCode::OK => Ok(()),
            status => {
                let text = response.text().await.unwrap_or_default();
                bail!(
                    "the catalog answered {status}: {}",
                    text.chars().take(500).collect::<String>()
                )
            }
        }
    }
}

/// Somebody else may have created it at the same time.
fn ignore<T>(created: iceberg::Result<T>) -> Result<()> {
    match created {
        Err(e)
            if !matches!(
                e.kind(),
                ErrorKind::NamespaceAlreadyExists | ErrorKind::TableAlreadyExists
            ) =>
        {
            Err(e).context("cannot create the table")
        }
        _ => Ok(()),
    }
}

/// Levels of a namespace are separated by an unprintable character, as the REST specification says.
fn namespace_path(namespace: &NamespaceIdent) -> String {
    namespace.as_ref().join("%1F")
}
