//! What is different between our columns, those of the table, and those of its files.

use std::sync::Arc;

use anyhow::{Context, Result, bail, ensure};
use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, ListArray, RecordBatch, StructArray, new_null_array};
use arrow_schema::{DataType, Field, Fields, SchemaRef};
use iceberg::spec::{ListType, NestedField, NestedFieldRef, Schema, StructType, Type};
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;

/// The columns that we write. In `fields`, one is required if there always is a value.
#[derive(Clone)]
pub(crate) struct Columns {
    pub fields: Vec<NestedFieldRef>,
    /// These have to be in the table from the start: the key and our own ones.
    pub fixed: Vec<String>,
    /// Of these, the first ones are the key. Only for tables with one row per key.
    pub identifier: usize,
}

impl Columns {
    /// For a new table. The IDs are placeholders: the catalog assigns new ones. Values are optional, so that columns
    /// can come and go.
    pub fn schema(&self) -> Result<Schema> {
        let mut id = 0;
        let fields: Vec<_> = self
            .fields
            .iter()
            .map(|f| {
                let f = fresh(f, &mut id);
                match self.fixed.contains(&f.name) {
                    true => Arc::new(NestedField::required(f.id, &f.name, *f.field_type.clone())),
                    false => f,
                }
            })
            .collect();
        let key: Vec<_> = self.fixed[..self.identifier]
            .iter()
            .filter_map(|k| fields.iter().find(|f| f.name == *k))
            .map(|f| f.id)
            .collect();
        Ok(Schema::builder()
            .with_fields(fields)
            .with_identifier_field_ids(key)
            .build()?)
    }

    /// What the schema of the table has to become. `None` if it has all of our columns. An error if they do not fit.
    pub fn missing(&self, table: &Schema, last_id: i32) -> Result<Option<Schema>> {
        for name in &self.fixed {
            ensure!(
                table.as_struct().field_by_name(name).is_some(),
                "the table has no column {name:?}, and it cannot be added to a table that exists"
            );
        }
        let mut id = last_id;
        let fields = merge(table.as_struct(), &self.fields, "", &mut id)?;
        if id == last_id {
            return Ok(None);
        }
        Ok(Some(
            Schema::builder()
                .with_schema_id(table.schema_id() + 1)
                .with_fields(fields)
                .with_identifier_field_ids(table.identifier_field_ids())
                .build()?,
        ))
    }
}

/// The same with new IDs, and everything in it is optional.
fn fresh(f: &NestedField, id: &mut i32) -> NestedFieldRef {
    *id += 1;
    let own = *id;
    let t = match &*f.field_type {
        Type::Struct(s) => {
            let fields = s.fields().iter().map(|f| fresh(f, id));
            Type::Struct(StructType::new(fields.collect()))
        }
        Type::List(l) => {
            let item = fresh(&l.element_field, id);
            let item = NestedField::list_element(item.id, *item.field_type.clone(), false);
            Type::List(ListType::new(Arc::new(item)))
        }
        t => t.clone(),
    };
    Arc::new(NestedField::optional(own, &f.name, t))
}

/// The fields of the table, and then those that it does not have.
fn merge(
    table: &StructType,
    ours: &[NestedFieldRef],
    path: &str,
    id: &mut i32,
) -> Result<Vec<NestedFieldRef>> {
    let mut fields = Vec::new();
    for theirs in table.fields() {
        let name = format!("{path}{}", theirs.name);
        let Some(f) = ours.iter().find(|f| f.name == theirs.name) else {
            ensure!(
                !theirs.required,
                "the column {name:?} is required, but we have no value for it"
            );
            fields.push(theirs.clone());
            continue;
        };
        fields.push(merge_field(theirs, f, &name, id)?);
    }
    for f in ours {
        if table.field_by_name(&f.name).is_none() {
            fields.push(fresh(f, id));
        }
    }
    Ok(fields)
}

fn merge_field(
    theirs: &NestedFieldRef,
    ours: &NestedField,
    name: &str,
    id: &mut i32,
) -> Result<NestedFieldRef> {
    ensure!(
        ours.required || !theirs.required,
        "the column {name:?} is required, but there may be no value for it"
    );
    let t = match (&*theirs.field_type, &*ours.field_type) {
        (Type::Struct(t), Type::Struct(o)) => {
            let fields = merge(t, o.fields(), &format!("{name}."), id)?;
            Type::Struct(StructType::new(fields))
        }
        (Type::List(t), Type::List(o)) => {
            let name = format!("{name}.element");
            let item = merge_field(&t.element_field, &o.element_field, &name, id)?;
            Type::List(ListType::new(item))
        }
        (t, o) => {
            ensure!(
                t == o,
                "the column {name:?} is a {t}, and a {o} does not fit"
            );
            return Ok(theirs.clone());
        }
    };
    let mut merged = (**theirs).clone();
    merged.field_type = Box::new(t);
    Ok(Arc::new(merged))
}

fn field_id(f: &Field) -> Option<i32> {
    f.metadata().get(PARQUET_FIELD_ID_META_KEY)?.parse().ok()
}

/// Which columns of a file are wanted.
pub(crate) fn needed(fields: &Fields, wanted: &Fields) -> Vec<usize> {
    let has_ids = fields.iter().any(|f| field_id(f).is_some());
    let same = |f: &Field, w: &Field| match has_ids {
        true => field_id(f).is_some() && field_id(f) == field_id(w),
        false => f.name() == w.name(),
    };
    let fields = fields.iter().enumerate();
    fields
        .filter(|(_, f)| wanted.iter().any(|w| same(f, w)))
        .map(|(i, _)| i)
        .collect()
}

/// The columns of a file as the table has them now. They are found by their ID, because their names may change. A
/// file without IDs has the names.
pub(crate) fn conform(batch: &RecordBatch, wanted: &SchemaRef) -> Result<RecordBatch> {
    let schema = batch.schema();
    let columns = conform_all(
        schema.fields(),
        batch.columns(),
        wanted.fields(),
        batch.num_rows(),
    )?;
    Ok(RecordBatch::try_new(wanted.clone(), columns)?)
}

fn conform_all(
    fields: &Fields,
    columns: &[ArrayRef],
    wanted: &Fields,
    len: usize,
) -> Result<Vec<ArrayRef>> {
    let has_ids = fields.iter().any(|f| field_id(f).is_some());
    let columns = wanted.iter().map(|w| {
        let found = fields.iter().position(|f| match has_ids {
            true => field_id(f).is_some() && field_id(f) == field_id(w),
            false => f.name() == w.name(),
        });
        match found {
            Some(i) => conform_one(&fields[i], &columns[i], w.data_type())
                .with_context(|| format!("column {:?}", w.name())),
            None if w.is_nullable() => Ok(new_null_array(w.data_type(), len)),
            None => bail!("a file has no column {:?}", w.name()),
        }
    });
    columns.collect()
}

fn conform_one(field: &Field, column: &ArrayRef, wanted: &DataType) -> Result<ArrayRef> {
    Ok(match (field.data_type(), wanted) {
        (DataType::Struct(fields), DataType::Struct(wanted)) => {
            let s = column.as_struct();
            let columns = conform_all(fields, s.columns(), wanted, s.len())?;
            Arc::new(StructArray::try_new(
                wanted.clone(),
                columns,
                s.nulls().cloned(),
            )?)
        }
        (DataType::List(item), DataType::List(wanted)) => {
            let l = column.as_list::<i32>();
            let items = conform_one(item, l.values(), wanted.data_type())?;
            Arc::new(ListArray::try_new(
                wanted.clone(),
                l.offsets().clone(),
                items,
                l.nulls().cloned(),
            )?)
        }
        _ => arrow_cast::cast(column, wanted)?,
    })
}
