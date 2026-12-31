//! A catalog for tests.

use std::collections::HashMap;
use std::sync::Mutex;

use anyhow::{Context, Result};
use async_trait::async_trait;
use iceberg::io::FileIO;
use iceberg::spec::{FormatVersion, Schema, TableMetadata, TableMetadataBuilder};
use iceberg::table::Table;
use iceberg::{Runtime, TableCreation, TableIdent, TableRequirement, TableUpdate};

use crate::catalog::Catalog;

#[cfg(feature = "simulation")]
fn keep_simulated_time(
    metadata: TableMetadata,
    previous: Option<&TableMetadata>,
) -> Result<TableMetadata> {
    // Iceberg's builder samples the wall clock for metadata-only changes and has no setter.
    let at = previous.map_or(0, TableMetadata::last_updated_ms);
    let mut json = serde_json::to_value(&metadata)?;
    json["last-updated-ms"] = at.into();
    if let Some(log) = json["snapshot-log"].as_array_mut() {
        let before = previous.map_or(&[][..], TableMetadata::history);
        for (entry, snapshot) in log.iter_mut().zip(metadata.history()) {
            if !before.contains(snapshot) {
                entry["timestamp-ms"] = at.into();
            }
        }
    }
    Ok(serde_json::from_value(json)?)
}

/// Tables in memory, with all of their files.
pub struct MemoryCatalog {
    files: FileIO,
    tables: Mutex<HashMap<TableIdent, TableMetadata>>,
}

impl Default for MemoryCatalog {
    fn default() -> Self {
        MemoryCatalog {
            files: FileIO::new_with_memory(),
            tables: Mutex::default(),
        }
    }
}

#[async_trait]
impl Catalog for MemoryCatalog {
    async fn create(
        &self,
        table: &TableIdent,
        schema: Schema,
        version: FormatVersion,
    ) -> Result<()> {
        let mut tables = self.tables.lock().expect("nothing panics");
        if !tables.contains_key(table) {
            let creation = TableCreation::builder()
                .name(table.name().to_string())
                .location(format!("memory://{table}"))
                .schema(schema)
                .format_version(version)
                .build();
            let builder = TableMetadataBuilder::from_table_creation(creation)?;
            #[cfg(feature = "simulation")]
            let builder = builder.assign_uuid(crate::unique());
            let metadata = builder.build()?.metadata;
            #[cfg(feature = "simulation")]
            let metadata = keep_simulated_time(metadata, None)?;
            tables.insert(table.clone(), metadata);
        }
        Ok(())
    }

    async fn load(&self, table: &TableIdent) -> Result<Table> {
        let tables = self.tables.lock().expect("nothing panics");
        let metadata = tables.get(table).context("no such table")?.clone();
        let builder = Table::builder()
            .identifier(table.clone())
            .metadata(metadata)
            .file_io(self.files.clone())
            .runtime(Runtime::current());
        // A scan past the cache's wall-time deadline wakes the reader an extra time (V-23).
        #[cfg(feature = "simulation")]
        let builder = builder.disable_cache();
        Ok(builder.build()?)
    }

    async fn commit(
        &self,
        table: &TableIdent,
        requirements: Vec<TableRequirement>,
        updates: Vec<TableUpdate>,
    ) -> Result<()> {
        let mut tables = self.tables.lock().expect("nothing panics");
        let metadata = tables.get_mut(table).context("no such table")?;
        for r in requirements {
            r.check(Some(metadata))?;
        }
        let mut builder = metadata.clone().into_builder(None);
        for u in updates {
            builder = u.apply(builder)?;
        }
        let result = builder.build()?;
        #[cfg(feature = "simulation")]
        let result = if result
            .changes
            .iter()
            .any(|change| matches!(change, TableUpdate::AddSnapshot { .. }))
        {
            result.metadata
        } else {
            keep_simulated_time(result.metadata, Some(metadata))?
        };
        #[cfg(not(feature = "simulation"))]
        let result = result.metadata;
        *metadata = result;
        Ok(())
    }
}

#[cfg(all(test, feature = "simulation"))]
mod tests {
    use super::*;
    use iceberg::spec::{NestedField, Operation, PrimitiveType, Snapshot, Summary, Type};

    #[tokio::test(start_paused = true)]
    async fn metadata_only_updates_keep_the_previous_timestamp() -> Result<()> {
        let catalog = MemoryCatalog::default();
        let table = TableIdent::from_strs(["iceberg", "clock"])?;
        let first = NestedField::optional(1, "first", Type::Primitive(PrimitiveType::Long));
        let second = NestedField::optional(2, "second", Type::Primitive(PrimitiveType::Long));
        catalog
            .create(
                &table,
                Schema::builder()
                    .with_fields([first.clone().into()])
                    .build()?,
                FormatVersion::V2,
            )
            .await?;
        let snapshot = Snapshot::builder()
            .with_snapshot_id(1)
            .with_timestamp_ms(17)
            .with_sequence_number(1)
            .with_schema_id(0)
            .with_manifest_list("memory://clock/17.avro")
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::new(),
            })
            .build();
        catalog
            .commit(&table, vec![], vec![TableUpdate::AddSnapshot { snapshot }])
            .await?;
        assert_eq!(catalog.load(&table).await?.metadata().last_updated_ms(), 17);
        let schema = Schema::builder()
            .with_fields([first.into(), second.into()])
            .build()?;
        catalog
            .commit(
                &table,
                vec![],
                vec![
                    TableUpdate::AddSchema { schema },
                    TableUpdate::SetCurrentSchema { schema_id: -1 },
                ],
            )
            .await?;
        let table = catalog.load(&table).await?;
        assert_eq!(table.metadata().last_updated_ms(), 17);
        assert!(
            table
                .metadata()
                .current_schema()
                .field_by_name("second")
                .is_some()
        );
        Ok(())
    }
}
