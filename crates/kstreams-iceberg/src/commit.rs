//! Commits that add and remove data files and deletion vectors in one snapshot.
//!
//! iceberg-rust can only append so far. It also loads the table again before each commit and applies
//! the change to whatever it finds, while we depend on the exact version that we have seen. So this
//! writes the manifests with the library, and sends the commit to the REST catalog itself.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use iceberg::spec::{
    DataFile, FormatVersion, Manifest, ManifestContentType, ManifestFile, ManifestListWriter,
    ManifestWriter, ManifestWriterBuilder, Operation, Snapshot, SnapshotReference,
    SnapshotRetention, Summary,
};
use iceberg::table::Table;
use iceberg::{NamespaceIdent, TableIdent, TableRequirement, TableUpdate};
use iceberg_catalog_rest::{REST_CATALOG_PROP_URI, REST_CATALOG_PROP_WAREHOUSE};
use reqwest::StatusCode;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

const MAIN: &str = "main";
const TIMEOUT: Duration = Duration::from_secs(60);

/// What a commit does to the files of a table.
#[derive(Debug, Clone, Default)]
pub(crate) struct Change {
    pub snapshot_id: i64,
    pub added: Vec<DataFile>,
    /// New deletion vectors.
    pub added_deletes: Vec<DataFile>,
    /// Paths of data files to remove. Their deletion vectors go with them.
    pub removed: HashSet<String>,
    /// Paths of data files whose current deletion vector is replaced.
    pub replaced_deletes: HashSet<String>,
}

impl Change {
    pub fn new(table: &Table) -> Self {
        let snapshot_id = loop {
            let (a, b) = Uuid::new_v4().as_u64_pair();
            let id = ((a ^ b) >> 1) as i64;
            if table.metadata().snapshot_by_id(id).is_none() {
                break id;
            }
        };
        Change {
            snapshot_id,
            ..Default::default()
        }
    }

    fn operation(&self) -> Operation {
        match self.removed.is_empty() && self.added_deletes.is_empty() {
            true => Operation::Append,
            false => Operation::Overwrite,
        }
    }
}

pub(crate) struct Committer {
    http: reqwest::Client,
    /// `<uri>/v1/<prefix>`
    base: String,
    /// Manifests never change, and most of them are part of many snapshots.
    manifests: HashMap<String, Arc<Manifest>>,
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

impl Committer {
    pub async fn connect(properties: &HashMap<String, String>) -> Result<Self> {
        use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderName, HeaderValue};
        let mut headers = HeaderMap::new();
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
        Ok(Committer {
            http,
            base,
            manifests: HashMap::new(),
        })
    }

    /// Fails if the table is not in the state of `table` anymore. After an error the commit may still
    /// have worked: compare the current snapshot of the table with that of the change.
    pub async fn commit(
        &mut self,
        table: &Table,
        change: Change,
        properties: HashMap<String, String>,
    ) -> Result<()> {
        let metadata = table.metadata();
        let mut requirements = vec![
            TableRequirement::UuidMatch {
                uuid: metadata.uuid(),
            },
            TableRequirement::RefSnapshotIdMatch {
                r#ref: MAIN.to_string(),
                snapshot_id: metadata.current_snapshot_id(),
            },
        ];
        requirements.push(TableRequirement::CurrentSchemaIdMatch {
            current_schema_id: metadata.current_schema_id(),
        });
        let snapshot = self.write_snapshot(table, &change).await?;
        let reference = SnapshotReference::new(
            change.snapshot_id,
            SnapshotRetention::branch(None, None, None),
        );
        let updates = vec![
            TableUpdate::AddSnapshot { snapshot },
            TableUpdate::SetSnapshotRef {
                ref_name: MAIN.to_string(),
                reference,
            },
            TableUpdate::SetProperties {
                updates: properties,
            },
        ];
        let identifier = table.identifier();
        let request = CommitRequest {
            identifier,
            requirements,
            updates,
        };
        let url = format!(
            "{}/namespaces/{}/tables/{}",
            self.base,
            namespace_path(identifier.namespace()),
            identifier.name()
        );
        let response = self.http.post(url).json(&request).send().await?;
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

    async fn write_snapshot(&mut self, table: &Table, change: &Change) -> Result<Snapshot> {
        let metadata = table.metadata();
        let v3 = metadata.format_version() == FormatVersion::V3;
        ensure!(
            v3 || metadata.format_version() == FormatVersion::V2,
            "format version 1"
        );
        ensure!(
            v3 || change.added_deletes.is_empty(),
            "deletion vectors need format version 3"
        );
        let mut files = Files::new(table, change.snapshot_id);
        let mut manifests = Vec::new();
        let mut live = HashSet::new();
        let mut totals = Totals::default();
        for file in current_manifests(table).await? {
            let manifest = self.manifest(table, &file).await?;
            live.insert(file.manifest_path.clone());
            let is_removed = |f: &DataFile| match file.content {
                ManifestContentType::Data => change.removed.contains(f.file_path()),
                ManifestContentType::Deletes => f.referenced_data_file().is_some_and(|d| {
                    change.removed.contains(&d) || change.replaced_deletes.contains(&d)
                }),
            };
            let alive = || manifest.entries().iter().filter(|e| e.is_alive());
            alive().for_each(|e| totals.add(e.data_file(), !is_removed(e.data_file())));
            if !alive().any(|e| is_removed(e.data_file())) {
                // Entries that say "deleted" only matter in the snapshot that deleted them.
                if alive().next().is_some() {
                    manifests.push(file);
                }
                continue;
            }
            let mut writer = files.manifest(file.content)?;
            for e in alive() {
                let sequence = e.sequence_number().context("no sequence number")?;
                let data_file = e.data_file().clone();
                if is_removed(e.data_file()) {
                    writer.add_delete_file(data_file, sequence, e.file_sequence_number)?;
                } else {
                    let snapshot = e.snapshot_id().context("no snapshot ID")?;
                    writer.add_existing_file(
                        data_file,
                        snapshot,
                        sequence,
                        e.file_sequence_number,
                    )?;
                }
            }
            manifests.push(writer.write_manifest_file().await?);
        }
        self.manifests.retain(|path, _| live.contains(path));

        let sequence = metadata.next_sequence_number();
        for (content, added) in [
            (ManifestContentType::Data, &change.added),
            (ManifestContentType::Deletes, &change.added_deletes),
        ] {
            if added.is_empty() {
                continue;
            }
            let mut writer = files.manifest(content)?;
            for f in added {
                totals.add(f, true);
                writer.add_file(f.clone(), sequence)?;
            }
            manifests.push(writer.write_manifest_file().await?);
        }

        let parent = metadata.current_snapshot_id();
        let location = format!(
            "{}/metadata/snap-{}-1-{}.avro",
            metadata.location().trim_end_matches('/'),
            change.snapshot_id,
            files.uuid
        );
        let output = table.file_io().new_output(&location)?.writer().await?;
        let first_row_id = metadata.next_row_id();
        let id = change.snapshot_id;
        let mut list = match v3 {
            true => ManifestListWriter::v3(output, id, parent, sequence, Some(first_row_id)),
            false => ManifestListWriter::v2(output, id, parent, sequence),
        };
        list.add_manifests(manifests.into_iter())?;
        let next_row_id = list.next_row_id();
        list.close().await?;

        let snapshot = Snapshot::builder()
            .with_snapshot_id(change.snapshot_id)
            .with_parent_snapshot_id(parent)
            .with_sequence_number(sequence)
            .with_timestamp_ms(now_ms().max(metadata.last_updated_ms() + 1))
            .with_manifest_list(location)
            .with_schema_id(metadata.current_schema_id())
            .with_summary(Summary {
                operation: change.operation(),
                additional_properties: totals.summary(change),
            });
        Ok(match next_row_id.filter(|_| v3) {
            Some(next) => snapshot
                .with_row_range(first_row_id, next - first_row_id)
                .build(),
            None => snapshot.build(),
        })
    }

    async fn manifest(&mut self, table: &Table, file: &ManifestFile) -> Result<Arc<Manifest>> {
        if let Some(m) = self.manifests.get(&file.manifest_path) {
            return Ok(m.clone());
        }
        let manifest = Arc::new(table.manifest_reader().read(file).await?);
        self.manifests
            .insert(file.manifest_path.clone(), manifest.clone());
        Ok(manifest)
    }
}

pub(crate) async fn current_manifests(table: &Table) -> Result<Vec<ManifestFile>> {
    match table.metadata().current_snapshot() {
        None => Ok(Vec::new()),
        Some(s) => {
            let list = table.manifest_list_reader(s).load().await?;
            Ok(list.consume_entries().into_iter().collect())
        }
    }
}

fn now_ms() -> i64 {
    std::time::UNIX_EPOCH
        .elapsed()
        .map_or(0, |d| d.as_millis() as i64)
}

/// Levels of a namespace are separated by an unprintable character, as the REST specification says.
fn namespace_path(namespace: &NamespaceIdent) -> String {
    namespace.as_ref().join("%1F")
}

/// Creates the manifests of a snapshot.
struct Files<'a> {
    table: &'a Table,
    snapshot_id: i64,
    uuid: Uuid,
    count: u32,
}

impl<'a> Files<'a> {
    fn new(table: &'a Table, snapshot_id: i64) -> Self {
        Files {
            table,
            snapshot_id,
            uuid: Uuid::new_v4(),
            count: 0,
        }
    }

    fn manifest(&mut self, content: ManifestContentType) -> Result<ManifestWriter> {
        let metadata = self.table.metadata();
        let dir = metadata.location().trim_end_matches('/');
        let path = format!("{dir}/metadata/{}-m{}.avro", self.uuid, self.count);
        self.count += 1;
        let builder = ManifestWriterBuilder::new(
            self.table.file_io().new_output(path)?,
            Some(self.snapshot_id),
            metadata.current_schema().clone(),
            metadata.default_partition_spec().as_ref().clone(),
        );
        Ok(match (metadata.format_version(), content) {
            (FormatVersion::V3, ManifestContentType::Data) => builder.build_v3_data(),
            (FormatVersion::V3, ManifestContentType::Deletes) => builder.build_v3_deletes(),
            (_, ManifestContentType::Data) => builder.build_v2_data(),
            (_, ManifestContentType::Deletes) => builder.build_v2_deletes(),
        })
    }
}

#[derive(Default)]
struct Totals {
    files: u64,
    records: u64,
    bytes: u64,
    deletes: u64,
    deleted_rows: u64,
    removed_records: u64,
}

impl Totals {
    fn add(&mut self, f: &DataFile, stays: bool) {
        let is_data = f.content_type() == iceberg::spec::DataContentType::Data;
        match (is_data, stays) {
            (true, true) => {
                self.files += 1;
                self.records += f.record_count();
                self.bytes += f.file_size_in_bytes();
            }
            (true, false) => self.removed_records += f.record_count(),
            (false, true) => {
                self.deletes += 1;
                self.deleted_rows += f.record_count();
            }
            (false, false) => {}
        }
    }

    fn summary(&self, change: &Change) -> HashMap<String, String> {
        let added_rows: u64 = change.added.iter().map(DataFile::record_count).sum();
        let entries = [
            ("added-data-files", change.added.len() as u64),
            ("added-records", added_rows),
            ("deleted-data-files", change.removed.len() as u64),
            ("deleted-records", self.removed_records),
            ("added-delete-files", change.added_deletes.len() as u64),
            ("added-dvs", change.added_deletes.len() as u64),
            ("total-data-files", self.files),
            ("total-records", self.records),
            ("total-files-size", self.bytes),
            ("total-delete-files", self.deletes),
            ("total-position-deletes", self.deleted_rows),
            ("total-equality-deletes", 0),
        ];
        entries
            .into_iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }
}
