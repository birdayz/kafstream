//! Turns protobuf messages into Arrow columns, without a detour through message structs.

use std::sync::Arc;

use anyhow::{Context, Result, bail, ensure};
use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Float32Builder, Float64Builder, Int32Builder, Int64Builder,
    StringBuilder, TimestampMicrosecondBuilder,
};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::SchemaRef;
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
use prost_reflect::{Cardinality, EnumDescriptor, Kind, MessageDescriptor};

enum Column {
    Bool(BooleanBuilder),
    I32(Int32Builder),
    I64(Int64Builder),
    F32(Float32Builder),
    F64(Float64Builder),
    String(StringBuilder),
    Bytes(BinaryBuilder),
    Enum(StringBuilder, EnumDescriptor),
}

struct Field {
    name: String,
    number: u32,
    kind: Kind,
    /// Tells "not set" from the default value.
    presence: bool,
    column: Column,
}

/// A field as it is on the wire.
#[derive(Clone, Copy)]
enum Raw<'a> {
    Varint(u64),
    Fixed64(u64),
    Bytes(&'a [u8]),
    Fixed32(u32),
}

/// Where a row comes from: the partition of the task, its checkpoint, and the number of the row in it.
#[derive(Clone, Copy)]
pub(crate) struct Origin {
    pub partition: i32,
    pub checkpoint: u64,
    pub row: u64,
}

pub(crate) struct Rows {
    len: usize,
    schema: SchemaRef,
    key: StringBuilder,
    partition: Int32Builder,
    checkpoint: Int64Builder,
    row: Int64Builder,
    timestamp: TimestampMicrosecondBuilder,
    /// Only in tables with one row per change.
    deleted: Option<BooleanBuilder>,
    fields: Vec<Field>,
}

impl Rows {
    pub(crate) fn new(message: &MessageDescriptor, upsert: bool) -> Result<Self> {
        let mut fields = Vec::new();
        for f in message.fields() {
            let name = f.name();
            // Iceberg also reserves pos and file_path, but only in delete files.
            ensure!(
                !matches!(
                    name,
                    "_key" | "_task" | "_checkpoint" | "_row" | "_timestamp" | "_tombstone"
                ) && !(name.starts_with('_')
                    && iceberg::metadata_columns::get_metadata_field_id(name).is_ok()),
                "{}: {name} is a reserved Iceberg column name",
                f.full_name()
            );
            let column = match f.kind() {
                _ if f.cardinality() == Cardinality::Repeated => {
                    bail!("{}: repeated fields are not supported yet", f.full_name())
                }
                Kind::Message(_) => {
                    bail!("{}: nested messages are not supported yet", f.full_name())
                }
                Kind::Bool => Column::Bool(Default::default()),
                Kind::Int32 | Kind::Sint32 | Kind::Sfixed32 => Column::I32(Default::default()),
                // Iceberg has no unsigned types.
                Kind::Uint32 | Kind::Fixed32 => Column::I64(Default::default()),
                Kind::Int64 | Kind::Sint64 | Kind::Sfixed64 | Kind::Uint64 | Kind::Fixed64 => {
                    Column::I64(Default::default())
                }
                Kind::Float => Column::F32(Default::default()),
                Kind::Double => Column::F64(Default::default()),
                Kind::String => Column::String(Default::default()),
                Kind::Bytes => Column::Bytes(Default::default()),
                Kind::Enum(e) => Column::Enum(Default::default(), e),
            };
            fields.push(Field {
                name: f.name().to_string(),
                number: f.number(),
                kind: f.kind(),
                presence: f.supports_presence(),
                column,
            });
        }
        let schema = iceberg_schema(&fields, upsert)?;
        Ok(Rows {
            len: 0,
            schema: Arc::new(schema_to_arrow_schema(&schema)?),
            key: Default::default(),
            partition: Default::default(),
            checkpoint: Default::default(),
            row: Default::default(),
            timestamp: TimestampMicrosecondBuilder::new().with_timezone("+00:00"),
            deleted: (!upsert).then(Default::default),
            fields,
        })
    }

    pub(crate) fn iceberg_schema(&self) -> Result<Schema> {
        iceberg_schema(&self.fields, self.deleted.is_none())
    }

    /// Takes over the field IDs of the table, if it has the columns that we write.
    pub(crate) fn use_table(&mut self, table: &Schema) -> Result<()> {
        let columns = |s: &Schema| -> Vec<(String, Type)> {
            let fields = s.as_struct().fields().iter();
            fields
                .map(|f| (f.name.clone(), (*f.field_type).clone()))
                .collect()
        };
        let ours = columns(&self.iceberg_schema()?);
        ensure!(
            columns(table) == ours,
            "the table does not have these columns: {ours:?}"
        );
        self.schema = Arc::new(schema_to_arrow_schema(table)?);
        Ok(())
    }

    pub(crate) fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    pub(crate) fn len(&self) -> usize {
        self.len
    }

    pub(crate) fn push(
        &mut self,
        from: Origin,
        timestamp: i64,
        key: &[u8],
        value: Option<&[u8]>,
    ) -> Result<()> {
        // First what can fail, so that all columns stay equally long.
        let key = str::from_utf8(key).context("the key is not text")?;
        let mut raw = [None; 64];
        let raw = raw
            .get_mut(..self.fields.len())
            .context("more than 64 fields")?;
        if let Some(value) = value {
            parse(&self.fields, value, raw)
                .with_context(|| format!("malformed message of {key:?}"))?;
        }
        self.key.append_value(key);
        self.partition.append_value(from.partition);
        self.checkpoint.append_value(from.checkpoint as i64);
        self.row.append_value(from.row as i64);
        self.timestamp.append_value(timestamp * 1000);
        if let Some(deleted) = &mut self.deleted {
            deleted.append_value(value.is_none());
        }
        self.len += 1;
        for (f, raw) in self.fields.iter_mut().zip(raw) {
            f.append(*raw, value.is_none());
        }
        Ok(())
    }

    pub(crate) fn finish(&mut self) -> Result<RecordBatch> {
        self.len = 0;
        let mut columns: Vec<ArrayRef> = vec![
            Arc::new(self.key.finish()),
            Arc::new(self.partition.finish()),
            Arc::new(self.checkpoint.finish()),
            Arc::new(self.row.finish()),
            Arc::new(self.timestamp.finish()),
        ];
        columns.extend(
            self.deleted
                .iter_mut()
                .map(|d| -> ArrayRef { Arc::new(d.finish()) }),
        );
        columns.extend(self.fields.iter_mut().map(|f| -> ArrayRef {
            match &mut f.column {
                Column::Bool(b) => Arc::new(b.finish()),
                Column::I32(b) => Arc::new(b.finish()),
                Column::I64(b) => Arc::new(b.finish()),
                Column::F32(b) => Arc::new(b.finish()),
                Column::F64(b) => Arc::new(b.finish()),
                Column::String(b) | Column::Enum(b, _) => Arc::new(b.finish()),
                // Iceberg's `binary` is Arrow's large variant.
                Column::Bytes(b) => {
                    let a = b.finish();
                    Arc::new(arrow_array::LargeBinaryArray::from_iter(a.iter()))
                }
            }
        }));
        Ok(RecordBatch::try_new(self.schema.clone(), columns)?)
    }
}

/// The IDs are placeholders: the catalog assigns new ones when it creates the table.
fn iceberg_schema(fields: &[Field], upsert: bool) -> Result<Schema> {
    let required =
        |id, name: &str, t| Arc::new(NestedField::required(id, name, Type::Primitive(t)));
    let mut columns = vec![
        required(1, "_key", PrimitiveType::String),
        required(2, "_task", PrimitiveType::Int),
        required(3, "_checkpoint", PrimitiveType::Long),
        required(4, "_row", PrimitiveType::Long),
        required(5, "_timestamp", PrimitiveType::Timestamptz),
    ];
    if !upsert {
        columns.push(required(6, "_tombstone", PrimitiveType::Boolean));
    }
    for (id, f) in (7..).zip(fields) {
        let t = match f.column {
            Column::Bool(_) => PrimitiveType::Boolean,
            Column::I32(_) => PrimitiveType::Int,
            Column::I64(_) => PrimitiveType::Long,
            Column::F32(_) => PrimitiveType::Float,
            Column::F64(_) => PrimitiveType::Double,
            Column::String(_) | Column::Enum(..) => PrimitiveType::String,
            Column::Bytes(_) => PrimitiveType::Binary,
        };
        columns.push(Arc::new(NestedField::optional(
            id,
            &f.name,
            Type::Primitive(t),
        )));
    }
    let key = if upsert { vec![1] } else { Vec::new() };
    Ok(Schema::builder()
        .with_fields(columns)
        .with_identifier_field_ids(key)
        .build()?)
}

impl Field {
    fn append(&mut self, raw: Option<Raw<'_>>, deleted: bool) {
        let raw = match raw {
            None if deleted || self.presence => None,
            None => Some(match self.column {
                Column::String(_) | Column::Bytes(_) => Raw::Bytes(&[]),
                _ => Raw::Varint(0),
            }),
            raw => raw,
        };
        let int = |raw| match raw {
            Raw::Varint(v) if matches!(self.kind, Kind::Sint32 | Kind::Sint64) => {
                (v >> 1) as i64 ^ -((v & 1) as i64)
            }
            Raw::Varint(v) | Raw::Fixed64(v) => v as i64,
            Raw::Fixed32(v) if matches!(self.kind, Kind::Sfixed32) => i64::from(v as i32),
            Raw::Fixed32(v) => i64::from(v),
            Raw::Bytes(_) => 0,
        };
        let bytes = |raw| match raw {
            Raw::Bytes(b) => b,
            _ => &[],
        };
        match &mut self.column {
            Column::Bool(b) => b.append_option(raw.map(|r| int(r) != 0)),
            Column::I32(b) => b.append_option(raw.map(|r| int(r) as i32)),
            Column::I64(b) => b.append_option(raw.map(int)),
            Column::F32(b) => b.append_option(raw.map(|r| match r {
                Raw::Fixed32(v) => f32::from_bits(v),
                _ => 0.0,
            })),
            Column::F64(b) => b.append_option(raw.map(|r| match r {
                Raw::Fixed64(v) => f64::from_bits(v),
                _ => 0.0,
            })),
            Column::String(b) => b.append_option(raw.map(|r| String::from_utf8_lossy(bytes(r)))),
            Column::Bytes(b) => b.append_option(raw.map(bytes)),
            Column::Enum(b, e) => match raw.map(|r| int(r) as i32) {
                None => b.append_null(),
                Some(n) => match e.get_value(n) {
                    Some(v) => b.append_value(v.name()),
                    None => b.append_value(n.to_string()),
                },
            },
        }
    }
}

/// Finds the known fields of a message. The last occurrence counts, as the specification says.
fn parse<'a>(fields: &[Field], mut b: &'a [u8], out: &mut [Option<Raw<'a>>]) -> Option<()> {
    let mut guess = 0;
    while !b.is_empty() {
        let tag = varint(&mut b)?;
        let raw = match tag & 7 {
            0 => Raw::Varint(varint(&mut b)?),
            1 => Raw::Fixed64(u64::from_le_bytes(take(&mut b, 8)?.try_into().ok()?)),
            2 => {
                let len = varint(&mut b)?;
                Raw::Bytes(take(&mut b, usize::try_from(len).ok()?)?)
            }
            5 => Raw::Fixed32(u32::from_le_bytes(take(&mut b, 4)?.try_into().ok()?)),
            _ => return None,
        };
        // Fields are usually in order.
        let number = (tag >> 3) as u32;
        let next = fields[guess..]
            .iter()
            .position(|f| f.number == number)
            .map(|i| i + guess);
        if let Some(i) = next.or_else(|| fields.iter().position(|f| f.number == number)) {
            out[i] = Some(raw);
            guess = i;
        }
    }
    Some(())
}

fn take<'a>(b: &mut &'a [u8], n: usize) -> Option<&'a [u8]> {
    let (head, tail) = b.split_at_checked(n)?;
    *b = tail;
    Some(head)
}

fn varint(b: &mut &[u8]) -> Option<u64> {
    let mut v = 0;
    for (i, &byte) in b.iter().enumerate().take(10) {
        v |= u64::from(byte & 0x7f) << (7 * i);
        if byte < 0x80 {
            *b = &b[i + 1..];
            return Some(v);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Int32Type, Int64Type};
    use prost_reflect::prost_types::{
        DescriptorProto, EnumDescriptorProto, EnumValueDescriptorProto, FieldDescriptorProto,
        FileDescriptorProto, FileDescriptorSet, field_descriptor_proto::Type as T,
    };
    use prost_reflect::{DescriptorPool, DynamicMessage, Value, prost::Message};

    use super::*;

    fn descriptor() -> MessageDescriptor {
        let field = |name: &str, number, t: T, type_name: Option<&str>| FieldDescriptorProto {
            name: Some(name.into()),
            number: Some(number),
            r#type: Some(t.into()),
            type_name: type_name.map(Into::into),
            ..Default::default()
        };
        let value = |name: &str, number| EnumValueDescriptorProto {
            name: Some(name.into()),
            number: Some(number),
            options: None,
        };
        let file = FileDescriptorProto {
            name: Some("t.proto".into()),
            syntax: Some("proto3".into()),
            enum_type: vec![EnumDescriptorProto {
                name: Some("E".into()),
                value: vec![value("NONE", 0), value("SOME", 3)],
                ..Default::default()
            }],
            message_type: vec![DescriptorProto {
                name: Some("M".into()),
                field: vec![
                    field("s", 1, T::String, None),
                    field("i", 2, T::Int64, None),
                    field("z", 3, T::Sint32, None),
                    field("u", 4, T::Uint32, None),
                    field("d", 5, T::Double, None),
                    field("e", 6, T::Enum, Some(".E")),
                    field("b", 7, T::Bytes, None),
                    field("t", 20, T::Bool, None),
                ],
                ..Default::default()
            }],
            ..Default::default()
        };
        let pool = DescriptorPool::from_file_descriptor_set(FileDescriptorSet { file: vec![file] });
        pool.unwrap().get_message_by_name("M").unwrap()
    }

    #[test]
    fn decodes_all_types_defaults_and_deletions() {
        let d = descriptor();
        let mut m = DynamicMessage::new(d.clone());
        m.set_field_by_name("s", Value::String("hä".into()));
        m.set_field_by_name("i", Value::I64(-5));
        m.set_field_by_name("z", Value::I32(-7));
        m.set_field_by_name("u", Value::U32(u32::MAX));
        m.set_field_by_name("d", Value::F64(1.5));
        m.set_field_by_name("e", Value::EnumNumber(3));
        m.set_field_by_name("b", Value::Bytes(vec![1, 2].into()));
        m.set_field_by_name("t", Value::Bool(true));
        let bytes = m.encode_to_vec();
        let mut rows = Rows::new(&d, false).unwrap();
        let from = |row| Origin {
            partition: 9,
            checkpoint: 5,
            row,
        };
        for (row, value) in (0..).zip([Some(&bytes[..]), Some(&[][..]), None]) {
            rows.push(from(row), 1, b"k", value).unwrap();
            // What cannot be read leaves nothing behind.
            assert!(rows.push(from(row), 1, b"k", Some(&bytes[..3])).is_err());
            assert!(rows.push(from(row), 1, &[0xff], None).is_err());
        }
        let batch = rows.finish().unwrap();
        assert_eq!((batch.num_rows(), batch.num_columns()), (3, 14));
        let col = |name: &str| batch.column_by_name(name).unwrap();
        let strings = |n: &str| {
            col(n)
                .as_string::<i32>()
                .iter()
                .map(|s| s.map(String::from))
                .collect()
        };
        let s: Vec<Option<String>> = strings("s");
        assert_eq!(s, [Some("hä".into()), Some(String::new()), None]);
        let e: Vec<Option<String>> = strings("e");
        assert_eq!(e, [Some("SOME".into()), Some("NONE".into()), None]);
        let longs = |n: &str| {
            col(n)
                .as_primitive::<Int64Type>()
                .iter()
                .collect::<Vec<_>>()
        };
        assert_eq!(longs("i"), [Some(-5), Some(0), None]);
        assert_eq!(longs("u"), [Some(i64::from(u32::MAX)), Some(0), None]);
        assert_eq!(longs("_row"), [Some(0), Some(1), Some(2)]);
        assert_eq!(longs("_checkpoint"), [Some(5); 3]);
        let z: Vec<_> = col("z").as_primitive::<Int32Type>().iter().collect();
        assert_eq!(z, [Some(-7), Some(0), None]);
        assert_eq!(col("b").as_binary::<i64>().value(0), [1, 2]);
        assert_eq!(
            col("_tombstone")
                .as_boolean()
                .iter()
                .map(|b| b.unwrap())
                .collect::<Vec<_>>(),
            [false, false, true]
        );
    }
}
