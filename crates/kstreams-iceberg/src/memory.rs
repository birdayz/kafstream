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
            let made = TableMetadataBuilder::from_table_creation(creation)?.build()?;
            tables.insert(table.clone(), made.metadata);
        }
        Ok(())
    }

    async fn load(&self, table: &TableIdent) -> Result<Table> {
        let tables = self.tables.lock().expect("nothing panics");
        let metadata = tables.get(table).context("no such table")?.clone();
        Ok(Table::builder()
            .identifier(table.clone())
            .metadata(metadata)
            .file_io(self.files.clone())
            .runtime(Runtime::current())
            .build()?)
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
        *metadata = builder.build()?.metadata;
        Ok(())
    }
}
