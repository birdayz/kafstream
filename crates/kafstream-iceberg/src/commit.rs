//! Snapshots that add and remove data files and deletion vectors.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use anyhow::{Context, Result, bail, ensure};
use iceberg::spec::{
    DataContentType, DataFile, FormatVersion, Manifest, ManifestContentType, ManifestFile,
    ManifestListWriter, ManifestWriter, ManifestWriterBuilder, Operation, Snapshot,
    SnapshotReference, SnapshotRetention, Summary,
};
use iceberg::table::Table;
use iceberg::{TableRequirement, TableUpdate};
use roaring::RoaringTreemap;
use uuid::Uuid;

use crate::{deletes, request, unique};

const MAIN: &str = "main";

/// What a commit does to the files of a table.
#[derive(Default)]
pub(crate) struct Change {
    pub added: Vec<DataFile>,
    /// Rows to delete, by the path of their data file.
    pub deleted: BTreeMap<String, RoaringTreemap>,
    /// Paths of data files to remove. Their deletion vectors go with them.
    pub removed: BTreeSet<String>,
    pub properties: HashMap<String, String>,
}

/// The files of a snapshot.
#[derive(Default)]
pub(crate) struct Content {
    pub data: BTreeMap<String, DataFile>,
    /// The entry of the deletion vector of a data file.
    pub vectors: HashMap<String, DataFile>,
}

/// Makes snapshots. Remembers what does not change, because most of it is part of many snapshots.
#[derive(Default)]
pub(crate) struct Snapshots {
    #[cfg(feature = "simulation")]
    pub bug: Option<crate::simulation::Bug>,
    manifests: HashMap<String, Arc<Manifest>>,
    /// By the path of the data file, with the place where it is saved.
    vectors: HashMap<String, (Place, Arc<RoaringTreemap>)>,
}

/// Path and offset.
type Place = (String, Option<i64>);

fn place(entry: &DataFile) -> Place {
    (entry.file_path().to_string(), entry.content_offset())
}

/// An ID that no snapshot of this table has.
pub(crate) fn new_snapshot_id(table: &Table) -> i64 {
    loop {
        let (a, b) = unique().as_u64_pair();
        let id = ((a ^ b) >> 1) as i64;
        if id != 0 && table.metadata().snapshot_by_id(id).is_none() {
            return id;
        }
    }
}

impl Snapshots {
    #[cfg(feature = "simulation")]
    pub fn with_bug(mut self, bug: Option<crate::simulation::Bug>) -> Self {
        self.bug = bug;
        self
    }

    pub async fn content(&mut self, table: &Table) -> Result<Content> {
        let mut content = Content::default();
        for file in manifests(table).await? {
            let manifest = self.manifest(table, &file).await?;
            for e in manifest.entries().iter().filter(|e| e.is_alive()) {
                let f = e.data_file();
                match f.content_type() {
                    DataContentType::Data => {
                        content.data.insert(f.file_path().to_string(), f.clone());
                    }
                    DataContentType::PositionDeletes => {
                        let of = f.referenced_data_file().context("no data file")?;
                        content.vectors.insert(of, f.clone());
                    }
                    DataContentType::EqualityDeletes => bail!("equality deletes are not supported"),
                }
            }
        }
        self.vectors
            .retain(|path, (at, _)| content.vectors.get(path).map(place).as_ref() == Some(at));
        Ok(content)
    }

    /// Which rows of a data file are deleted.
    pub async fn deleted(
        &mut self,
        table: &Table,
        content: &Content,
        path: &str,
    ) -> Result<Arc<RoaringTreemap>> {
        let Some(entry) = content.vectors.get(path) else {
            return Ok(Arc::default());
        };
        if let Some((at, rows)) = self.vectors.get(path)
            && *at == place(entry)
        {
            return Ok(rows.clone());
        }
        let rows = Arc::new(deletes::read(table, entry).await?);
        self.vectors
            .insert(path.to_string(), (place(entry), rows.clone()));
        Ok(rows)
    }

    /// What the catalog has to do for this change, and only if the table is still like this.
    pub async fn prepare(
        &mut self,
        table: &Table,
        content: &Content,
        id: i64,
        change: Change,
    ) -> Result<(Vec<TableRequirement>, Vec<TableUpdate>)> {
        let metadata = table.metadata();
        let requirements = vec![
            TableRequirement::UuidMatch {
                uuid: metadata.uuid(),
            },
            TableRequirement::RefSnapshotIdMatch {
                r#ref: MAIN.to_string(),
                snapshot_id: metadata.current_snapshot_id(),
            },
            TableRequirement::CurrentSchemaIdMatch {
                current_schema_id: metadata.current_schema_id(),
            },
        ];
        #[cfg(feature = "simulation")]
        let requirements = requirements
            .into_iter()
            .filter(|r| {
                self.bug != Some(crate::simulation::Bug::NoVersionCheck)
                    || !matches!(r, TableRequirement::RefSnapshotIdMatch { .. })
            })
            .collect();
        let snapshot = self.write(table, content, id, &change).await?;
        let updates = vec![
            TableUpdate::AddSnapshot { snapshot },
            TableUpdate::SetSnapshotRef {
                ref_name: MAIN.to_string(),
                reference: SnapshotReference::new(id, SnapshotRetention::branch(None, None, None)),
            },
            TableUpdate::SetProperties {
                updates: change.properties,
            },
        ];
        Ok((requirements, updates))
    }

    async fn write(
        &mut self,
        table: &Table,
        content: &Content,
        id: i64,
        change: &Change,
    ) -> Result<Snapshot> {
        let metadata = table.metadata();
        let v3 = metadata.format_version() == FormatVersion::V3;
        ensure!(
            v3 || metadata.format_version() == FormatVersion::V2,
            "format version 1"
        );
        ensure!(
            v3 || change.deleted.is_empty(),
            "deletion vectors need format version 3"
        );
        let mut vectors = Vec::new();
        for (path, new) in &change.deleted {
            if !change.removed.contains(path) {
                let old = self.deleted(table, content, path).await?;
                let rows = &*old | new;
                #[cfg(feature = "simulation")]
                let rows = if self.bug == Some(crate::simulation::Bug::ReplaceDeleteVector) {
                    new.clone()
                } else {
                    rows
                };
                vectors.push((path.as_str(), rows));
            }
        }
        let added_deletes = deletes::write(table, &vectors).await?;
        let has_new_vector: BTreeSet<&str> = vectors.iter().map(|v| v.0).collect();
        for (entry, (path, rows)) in added_deletes.iter().zip(&vectors) {
            // Forgotten again if the commit does not work.
            let known = (place(entry), Arc::new(rows.clone()));
            self.vectors.insert(path.to_string(), known);
        }

        let mut files = Files::new(table, id);
        let mut list = Vec::new();
        let mut live = BTreeSet::new();
        let mut totals = Totals::default();
        for file in manifests(table).await? {
            let manifest = self.manifest(table, &file).await?;
            live.insert(file.manifest_path.clone());
            let is_removed = |f: &DataFile| match file.content {
                ManifestContentType::Data => change.removed.contains(f.file_path()),
                ManifestContentType::Deletes => f
                    .referenced_data_file()
                    .is_some_and(|d| change.removed.contains(&d) || has_new_vector.contains(&*d)),
            };
            let alive = || manifest.entries().iter().filter(|e| e.is_alive());
            alive().for_each(|e| totals.add(e.data_file(), !is_removed(e.data_file())));
            if !alive().any(|e| is_removed(e.data_file())) {
                // Entries that say "deleted" only matter in the snapshot that deleted them.
                if alive().next().is_some() {
                    list.push(file);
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
            list.push(request("writing a manifest timed out", writer.write_manifest_file()).await?);
        }
        self.manifests.retain(|path, _| live.contains(path));

        let sequence = metadata.next_sequence_number();
        for (content, added) in [
            (ManifestContentType::Data, &change.added),
            (ManifestContentType::Deletes, &added_deletes),
        ] {
            if added.is_empty() {
                continue;
            }
            let mut writer = files.manifest(content)?;
            for f in added {
                totals.add(f, true);
                writer.add_file(f.clone(), sequence)?;
            }
            list.push(request("writing a manifest timed out", writer.write_manifest_file()).await?);
        }

        let parent = metadata.current_snapshot_id();
        let location = format!(
            "{}/metadata/snap-{id}-1-{}.avro",
            metadata.location().trim_end_matches('/'),
            files.uuid
        );
        let output = request(
            "opening the manifest list timed out",
            table.file_io().new_output(&location)?.writer(),
        )
        .await?;
        let first_row_id = metadata.next_row_id();
        let mut lists = match v3 {
            true => ManifestListWriter::v3(output, id, parent, sequence, Some(first_row_id)),
            false => ManifestListWriter::v2(output, id, parent, sequence),
        };
        lists.add_manifests(list.into_iter())?;
        let next_row_id = lists.next_row_id();
        request("writing the manifest list timed out", lists.close()).await?;

        let operation = match change.removed.is_empty() && added_deletes.is_empty() {
            true => Operation::Append,
            false => Operation::Overwrite,
        };
        let snapshot = Snapshot::builder()
            .with_snapshot_id(id)
            .with_parent_snapshot_id(parent)
            .with_sequence_number(sequence)
            .with_timestamp_ms(now_ms().max(metadata.last_updated_ms() + 1))
            .with_manifest_list(location)
            .with_schema_id(metadata.current_schema_id())
            .with_summary(Summary {
                operation,
                additional_properties: totals.summary(change, added_deletes.len() as u64),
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
        let manifest = Arc::new(
            request("reading a manifest timed out", async {
                #[cfg(test)]
                crate::tests::delay_manifest().await;
                table.manifest_reader().read(file).await
            })
            .await?,
        );
        self.manifests
            .insert(file.manifest_path.clone(), manifest.clone());
        Ok(manifest)
    }
}

async fn manifests(table: &Table) -> Result<Vec<ManifestFile>> {
    match table.metadata().current_snapshot() {
        None => Ok(Vec::new()),
        Some(s) => {
            let list = request(
                "reading the manifest list timed out",
                table.manifest_list_reader(s).load(),
            )
            .await?;
            Ok(list.consume_entries().into_iter().collect())
        }
    }
}

/// The only use of the clock. It is just for people who look at the snapshots.
#[cfg(not(feature = "simulation"))]
fn now_ms() -> i64 {
    std::time::UNIX_EPOCH
        .elapsed()
        .map_or(0, |d| d.as_millis() as i64)
}

#[cfg(feature = "simulation")]
fn now_ms() -> i64 {
    0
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
            uuid: unique(),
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
        let is_data = f.content_type() == DataContentType::Data;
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

    fn summary(&self, change: &Change, added_deletes: u64) -> HashMap<String, String> {
        let added_rows: u64 = change.added.iter().map(DataFile::record_count).sum();
        let entries = [
            ("added-data-files", change.added.len() as u64),
            ("added-records", added_rows),
            ("deleted-data-files", change.removed.len() as u64),
            ("deleted-records", self.removed_records),
            ("added-delete-files", added_deletes),
            ("added-dvs", added_deletes),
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
