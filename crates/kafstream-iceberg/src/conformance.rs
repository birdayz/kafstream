//! The catalog comparison and atomic update that the sink relies on (V-A6).

use anyhow::{Result, ensure};
use iceberg::spec::{FormatVersion, NestedField, PrimitiveType, Schema, Type};
use iceberg::{TableIdent, TableUpdate};

use crate::commit::{Change, Snapshots, new_snapshot_id};
use crate::committer::add_columns;
use crate::{Catalog, MemoryCatalog};

async fn suite(catalog: &dyn Catalog) -> Result<()> {
    let schema = Schema::builder()
        .with_fields([
            NestedField::required(1, "value", Type::Primitive(PrimitiveType::Long)).into(),
        ])
        .build()?;
    let name = TableIdent::from_strs(["conformance", "catalog"])?;
    catalog
        .create(&name, schema.clone(), FormatVersion::V2)
        .await?;
    let first = catalog.load(&name).await?;
    catalog.create(&name, schema, FormatVersion::V2).await?;
    let empty = catalog.load(&name).await?;
    ensure!(
        first.metadata().uuid() == empty.metadata().uuid(),
        "create replaced the table"
    );
    ensure!(
        empty.metadata().current_snapshot_id().is_none(),
        "create published data"
    );

    let mut snapshots = Snapshots::default();
    let mark = |s: &str| Change {
        properties: [("test.marker".to_string(), s.to_string())].into(),
        ..Change::default()
    };
    let change = snapshots.content(&empty).await?;
    let a = new_snapshot_id(&empty);
    let (a_req, a_update) = snapshots.prepare(&empty, &change, a, mark("a")).await?;
    let b = new_snapshot_id(&empty);
    let (b_req, b_update) = snapshots.prepare(&empty, &change, b, mark("b")).await?;
    let (a_result, b_result) = tokio::join!(biased;
        catalog.commit(&name, a_req.clone(), a_update.clone()),
        catalog.commit(&name, b_req.clone(), b_update.clone()),
    );
    ensure!(
        a_result.is_ok() != b_result.is_ok(),
        "wanted one winner: a={a_result:?}, b={b_result:?}"
    );
    let (winner, marker, stale_req, stale_update) = if a_result.is_ok() {
        (a, "a", b_req, b_update)
    } else {
        (b, "b", a_req, a_update)
    };
    let committed = catalog.load(&name).await?;
    ensure!(committed.metadata().current_snapshot_id() == Some(winner));
    ensure!(
        committed
            .metadata()
            .properties()
            .get("test.marker")
            .is_some_and(|p| p == marker)
    );
    ensure!(committed.metadata().snapshots().count() == 1);
    ensure!(
        catalog
            .commit(&name, stale_req, stale_update)
            .await
            .is_err(),
        "allowed a stale version"
    );

    let change = snapshots.content(&committed).await?;
    let c = new_snapshot_id(&committed);
    let (requires, mut updates) = snapshots
        .prepare(&committed, &change, c, mark("invalid"))
        .await?;
    updates.push(TableUpdate::SetCurrentSchema {
        schema_id: i32::MAX,
    });
    ensure!(
        catalog.commit(&name, requires, updates).await.is_err(),
        "allowed an invalid update"
    );
    let got = catalog.load(&name).await?;
    ensure!(got.metadata().current_snapshot_id() == Some(winner));
    ensure!(got.metadata().snapshots().count() == 1);
    ensure!(
        got.metadata()
            .properties()
            .get("test.marker")
            .is_some_and(|p| p == marker)
    );

    // Two instances add the same column (O-14).
    let last = got.metadata().last_column_id();
    let ours = got.metadata().current_schema().as_struct().fields();
    let new = NestedField::optional(last + 1, "new", Type::Primitive(PrimitiveType::String));
    let schema = Schema::builder()
        .with_schema_id(got.metadata().current_schema_id() + 1)
        .with_fields(ours.iter().cloned().chain([new.into()]))
        .build()?;
    for wanted in [true, false] {
        let (requires, updates) = add_columns(&got, schema.clone());
        let result = catalog.commit(&name, requires, updates).await;
        ensure!(result.is_ok() == wanted, "adding a column: {result:?}");
    }
    let got = catalog.load(&name).await?;
    let schema = got.metadata().current_schema();
    ensure!(schema.field_id_by_name("new") == Some(last + 1));
    ensure!(got.metadata().last_column_id() == last + 1);
    ensure!(got.metadata().current_snapshot_id() == Some(winner));
    Ok(())
}

#[tokio::test]
async fn memory_catalog() -> Result<()> {
    suite(&MemoryCatalog::default()).await
}

#[cfg(feature = "containers")]
#[tokio::test]
async fn lakekeeper() -> Result<()> {
    use iceberg_catalog_rest::{REST_CATALOG_PROP_URI, REST_CATALOG_PROP_WAREHOUSE};

    let catalog = crate::catalog::Rest::new(
        [
            (
                REST_CATALOG_PROP_URI.to_string(),
                "http://127.0.0.1:18181/catalog".to_string(),
            ),
            (REST_CATALOG_PROP_WAREHOUSE.to_string(), "dev".to_string()),
            (
                "header.X-Iceberg-Access-Delegation".to_string(),
                "vended-credentials".to_string(),
            ),
        ]
        .into(),
    );
    suite(&catalog).await
}
