//! What a task writes, as Arrow columns.

use std::sync::Arc;

use anyhow::{Context, Result, bail, ensure};
use arrow_array::builder::{
    BooleanBuilder, Int32Builder, Int64Builder, TimestampMicrosecondBuilder,
};
use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Int32Type, Int64Type, Time64MicrosecondType, TimestampMicrosecondType,
};
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::{DataType, Fields, SchemaRef};
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
use kafstream::bytes::{BufMut, Bytes, BytesMut};
use kafstream::row::{Shape, names};
use kafstream::{Row, SinkRecord};

use crate::cells::{Lake, micros};
use crate::schema::Columns;

/// Where a row comes from, and when.
const OWN: [&str; 5] = ["_task", "_checkpoint", "_row", "_timestamp", "_tombstone"];

/// Where a row comes from: the partition of the task, its checkpoint, and the number of the row in it.
#[derive(Clone, Copy)]
pub(crate) struct Origin {
    pub partition: i32,
    pub checkpoint: u64,
    pub row: u64,
}

pub(crate) struct Rows<K, V> {
    len: usize,
    columns: Columns,
    schema: SchemaRef,
    keys: Arc<[String]>,
    values: Vec<String>,
    partition: Int32Builder,
    checkpoint: Int64Builder,
    row: Int64Builder,
    timestamp: TimestampMicrosecondBuilder,
    /// Only in tables with one row per change.
    deleted: Option<BooleanBuilder>,
    key: Lake,
    value: Lake,
    write_key: fn(&K, &mut Lake) -> Result<()>,
    describe_key: fn(&mut Lake),
    shape: Arc<dyn Shape<V, Lake>>,
}

impl<K: Row<Lake>, V: 'static> Rows<K, V> {
    pub fn new(
        key_name: Option<&str>,
        value_name: Option<&str>,
        shape: Arc<dyn Shape<V, Lake>>,
        upsert: bool,
    ) -> Result<Self> {
        ensure!(
            K::COMPLETE,
            "all fields of the key have to be columns, otherwise two keys can share a row"
        );
        let (mut key, mut value) = (Lake::row(), Lake::row());
        K::columns(&mut key);
        shape.columns(&mut value);
        let keys = names(key.columns().names(), key_name, "key")?;
        let values = names(value.columns().names(), value_name, "value")?;

        let mut fields = Vec::new();
        for (name, field) in keys.iter().zip(&key.columns().fields) {
            let t = field.iceberg_type()?;
            let simple = matches!(&t, Type::Primitive(p)
                if !matches!(p, PrimitiveType::Float | PrimitiveType::Double));
            ensure!(
                simple && !field.optional(),
                "the column {name:?} is a {t}, which cannot be part of a key"
            );
            fields.push(NestedField::required(0, name, t));
        }
        let own = OWN.iter().zip([
            PrimitiveType::Int,
            PrimitiveType::Long,
            PrimitiveType::Long,
            PrimitiveType::Timestamptz,
            PrimitiveType::Boolean,
        ]);
        let own: Vec<_> = own.take(if upsert { 4 } else { 5 }).collect();
        let fixed = own.iter().map(|(name, _)| name.to_string());
        let fixed = keys.iter().cloned().chain(fixed).collect();
        fields.extend(
            own.into_iter()
                .map(|(name, t)| NestedField::required(0, *name, Type::Primitive(t))),
        );
        for (name, field) in values.iter().zip(&value.columns().fields) {
            // In a history, a deletion has no values.
            let required = upsert && !field.optional();
            let t = field.iceberg_type()?;
            fields.push(NestedField::new(0, name, t, required));
        }
        for (i, name) in keys.iter().chain(&values).enumerate() {
            // Iceberg also reserves pos and file_path, but only in delete files.
            let reserved = OWN.contains(&&**name)
                || name.starts_with('_')
                    && iceberg::metadata_columns::get_metadata_field_id(name).is_ok();
            ensure!(!reserved, "{name} is a reserved column name");
            ensure!(!name.is_empty(), "a column has no name");
            ensure!(
                keys.iter().chain(&values).take(i).all(|n| n != name),
                "two columns are called {name:?}. If the value repeats the key, leave the field out with \
                 `#[row(skip)]`, or give the key another name with `.key(..)`"
            );
        }
        let columns = Columns {
            fields: fields.into_iter().map(Arc::new).collect(),
            fixed,
            identifier: if upsert { keys.len() } else { 0 },
        };
        let schema = Arc::new(schema_to_arrow_schema(&columns.schema()?)?);
        Ok(Rows {
            len: 0,
            columns,
            schema,
            keys: keys.into(),
            values,
            partition: Default::default(),
            checkpoint: Default::default(),
            row: Default::default(),
            timestamp: TimestampMicrosecondBuilder::new().with_timezone("+00:00"),
            deleted: (!upsert).then(Default::default),
            key,
            value,
            write_key: K::write_columns,
            describe_key: K::columns,
            shape,
        })
    }
}

impl<K, V: 'static> Rows<K, V> {
    pub fn columns(&self) -> &Columns {
        &self.columns
    }

    /// Takes over the columns of the table and their IDs. The committer has added ours before.
    pub fn use_table(&mut self, table: &Schema) -> Result<()> {
        ensure!(
            self.columns.missing(table, i32::MAX / 2)?.is_none(),
            "the table does not have all columns yet"
        );
        self.schema = Arc::new(schema_to_arrow_schema(table)?);
        Ok(())
    }

    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// The names of the columns of the key.
    pub fn keys(&self) -> &Arc<[String]> {
        &self.keys
    }

    pub fn len(&self) -> usize {
        self.len
    }

    /// About how much memory they need.
    pub fn bytes(&self) -> usize {
        self.key.bytes() + self.value.bytes() + 28 * self.len
    }

    /// Without rows, also after an error in the middle of one.
    pub fn clear(&mut self) {
        self.len = 0;
        self.partition = Default::default();
        self.checkpoint = Default::default();
        self.row = Default::default();
        self.timestamp = TimestampMicrosecondBuilder::new().with_timezone("+00:00");
        if let Some(deleted) = &mut self.deleted {
            *deleted = Default::default();
        }
        (self.key, self.value) = (Lake::row(), Lake::row());
        (self.describe_key)(&mut self.key);
        self.shape.columns(&mut self.value);
    }

    /// After an error, they have to be cleared.
    pub fn push(&mut self, from: Origin, item: &SinkRecord<K, V>) -> Result<()> {
        (self.write_key)(&item.key, &mut self.key)?;
        self.key.end_row()?;
        match &item.value {
            Some(value) => {
                self.shape.write(value, &mut self.value)?;
                self.value.end_row()?;
            }
            None => self.value.push_null(),
        }
        self.partition.append_value(from.partition);
        self.checkpoint.append_value(from.checkpoint as i64);
        self.row.append_value(from.row as i64);
        self.timestamp.append_value(micros(item.timestamp));
        if let Some(deleted) = &mut self.deleted {
            deleted.append_value(item.value.is_none());
        }
        self.len += 1;
        Ok(())
    }

    pub fn finish(&mut self) -> Result<RecordBatch> {
        self.len = 0;
        let mut own: Vec<ArrayRef> = vec![
            Arc::new(self.partition.finish()),
            Arc::new(self.checkpoint.finish()),
            Arc::new(self.row.finish()),
            Arc::new(self.timestamp.finish()),
        ];
        if let Some(deleted) = &mut self.deleted {
            own.push(Arc::new(deleted.finish()));
        }
        // First those from the key and value, with nothing for the others, and then ours in their places.
        let fields = self.schema.fields();
        let is_own = |name: &str| OWN[..own.len()].iter().position(|n| *n == name);
        let of_key: Fields = fields
            .iter()
            .filter(|f| self.keys.contains(f.name()))
            .cloned()
            .collect();
        let of_value: Fields = fields
            .iter()
            .filter(|f| is_own(f.name()).is_none() && !self.keys.contains(f.name()))
            .cloned()
            .collect();
        let keys = self.key.columns().finish(&self.keys, &of_key)?;
        let values = self.value.columns().finish(&self.values, &of_value)?;
        let (mut keys, mut values) = (keys.into_iter(), values.into_iter());
        let columns = fields.iter().map(|f| match is_own(f.name()) {
            Some(i) => Some(own[i].clone()),
            None if self.keys.contains(f.name()) => keys.next(),
            None => values.next(),
        });
        let columns: Option<Vec<_>> = columns.collect();
        Ok(RecordBatch::try_new(
            self.schema.clone(),
            columns.context("a column got lost")?,
        )?)
    }

    /// The keys of all items, as the index has them.
    pub fn encoded_keys(&self, items: &[SinkRecord<K, V>]) -> Result<Vec<Bytes>> {
        let mut keys = Lake::row();
        (self.describe_key)(&mut keys);
        for item in items {
            (self.write_key)(&item.key, &mut keys)?;
            keys.end_row()?;
        }
        let fields: Option<Fields> = self
            .keys
            .iter()
            .map(|k| self.schema.fields().find(k).map(|(_, f)| f.clone()))
            .collect();
        let fields = fields.context("the table has no key")?;
        let keys = Keys(keys.columns().finish(&self.keys, &fields)?);
        (0..items.len()).map(|i| keys.get(i)).collect()
    }
}

/// The columns of the key. The index identifies a row by what is in them, so it can be built from the table.
pub(crate) struct Keys(Vec<ArrayRef>);

impl Keys {
    pub fn of(batch: &RecordBatch, names: &[String]) -> Result<Self> {
        let columns = names
            .iter()
            .map(|n| crate::files::column(batch, n).cloned());
        Ok(Keys(columns.collect::<Result<_>>()?))
    }

    /// A single text as it is, and otherwise each part with its length. This is saved, so it must not change.
    pub fn get(&self, row: usize) -> Result<Bytes> {
        if let [column] = &self.0[..]
            && let Some(text) = column.as_string_opt::<i32>()
        {
            return Ok(Bytes::copy_from_slice(text.value(row).as_bytes()));
        }
        let mut out = BytesMut::new();
        for column in &self.0 {
            let start = out.len();
            out.put_u32(0);
            match column.data_type() {
                DataType::Boolean => out.put_u8(column.as_boolean().value(row).into()),
                DataType::Int32 => out.put_i32(column.as_primitive::<Int32Type>().value(row)),
                DataType::Int64 => out.put_i64(column.as_primitive::<Int64Type>().value(row)),
                DataType::Utf8 => out.put_slice(column.as_string::<i32>().value(row).as_bytes()),
                DataType::LargeBinary => out.put_slice(column.as_binary::<i64>().value(row)),
                DataType::FixedSizeBinary(_) => {
                    out.put_slice(column.as_fixed_size_binary().value(row));
                }
                DataType::Date32 => out.put_i32(column.as_primitive::<Date32Type>().value(row)),
                DataType::Time64(_) => {
                    out.put_i64(column.as_primitive::<Time64MicrosecondType>().value(row));
                }
                DataType::Timestamp(..) => {
                    out.put_i64(column.as_primitive::<TimestampMicrosecondType>().value(row));
                }
                t => bail!("a {t} cannot be part of a key"),
            }
            let len = u32::try_from(out.len() - start - 4)?;
            out[start..start + 4].copy_from_slice(&len.to_be_bytes());
        }
        Ok(out.freeze())
    }
}
