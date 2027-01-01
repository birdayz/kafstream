//! Hooks for deterministic simulation, not part of the production sink.

use std::sync::Arc;

use anyhow::Result;
use futures::TryStreamExt;
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::table::Table;
use iceberg::{TableRequirement, TableUpdate};

use crate::commit::{Change, Snapshots, new_snapshot_id};
use crate::files;
use crate::schema::conform;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Bug {
    ForgetAttempts,
    NoVersionCheck,
    SaveAfterCommit,
    IgnoreExternal,
    ReplaceDeleteVector,
    OutdatedMerge,
    NoMergeCountCheck,
}

pub enum Event {
    Saved(String),
    /// The index does not fit to the table, although nobody else has changed the table and nothing was lost.
    LostTrack {
        task: String,
        what: String,
    },
}

pub struct Settings {
    pub bug: Option<Bug>,
    pub small_files: usize,
    pub observe: Arc<dyn Fn(Event) + Send + Sync>,
}

/// The work of an independent writer, with nothing but the loaded table.
pub async fn external_snapshot(
    table: &Table,
    compact: bool,
) -> Result<(Vec<TableRequirement>, Vec<TableUpdate>)> {
    let mut snapshots = Snapshots::default();
    let content = snapshots.content(table).await?;
    let mut change = Change::default();
    if compact {
        let mut batches = table
            .scan()
            .with_concurrency_limit(1)
            .build()?
            .to_arrow()
            .await?;
        let mut writer = None;
        let wanted = Arc::new(schema_to_arrow_schema(table.metadata().current_schema())?);
        while let Some(batch) = batches.try_next().await? {
            // The scan has the columns of the last snapshot, and the table may have got new ones since.
            let batch = conform(&batch, &wanted)?;
            files::write(&mut writer, table, batch).await?;
        }
        change.added = files::close(writer).await?;
        change.removed.extend(content.data.keys().cloned());
    }
    snapshots
        .prepare(table, &content, new_snapshot_id(table), change)
        .await
}
