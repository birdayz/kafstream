//! Protobuf messages as columns. They are read from their encoded form, with their descriptor.

use std::borrow::Cow;

use anyhow::{Context, Result, bail};
use kafstream::Value;
use kafstream::row::{Field as _, Shape};
use prost_reflect::{Cardinality, DescriptorPool, EnumDescriptor, Kind, MessageDescriptor};

use crate::cells::{Lake, Node};

/// How [`IcebergSink::protobuf`](crate::IcebergSink::protobuf) makes a row.
pub struct Protobuf {
    fields: Vec<Field>,
}

struct Field {
    name: String,
    number: u32,
    kind: Kind,
    /// Tells "not set" from the default value.
    presence: bool,
}

/// A field as it is on the wire.
#[derive(Clone, Copy)]
enum Raw<'a> {
    Varint(u64),
    Fixed64(u64),
    Bytes(&'a [u8]),
    Fixed32(u32),
}

const MAX_FIELDS: usize = 64;

impl Protobuf {
    pub(crate) fn new<V: prost::Name>(file_descriptor_set: &[u8]) -> Result<Self> {
        let message = DescriptorPool::decode(file_descriptor_set)?
            .get_message_by_name(&V::full_name())
            .with_context(|| format!("no descriptor for {}", V::full_name()))?;
        Self::of(&message)
    }

    fn of(message: &MessageDescriptor) -> Result<Self> {
        let mut fields = Vec::new();
        for f in message.fields() {
            let nested = matches!(f.kind(), Kind::Message(_));
            if nested || f.cardinality() == Cardinality::Repeated {
                bail!(
                    "{}: only simple fields can be read with a descriptor. Derive `Row` for the generated \
                     types, or use `.row(..)`",
                    f.full_name()
                );
            }
            fields.push(Field {
                name: f.name().to_string(),
                number: f.number(),
                kind: f.kind(),
                presence: f.supports_presence(),
            });
        }
        if fields.len() > MAX_FIELDS {
            bail!("more than {MAX_FIELDS} fields");
        }
        Ok(Protobuf { fields })
    }

    fn write_message(&self, message: &[u8], to: &mut Lake) -> Result<()> {
        let mut raw = [None; MAX_FIELDS];
        let raw = &mut raw[..self.fields.len()];
        parse(&self.fields, message, raw).context("malformed message")?;
        for ((f, raw), node) in self.fields.iter().zip(raw).zip(&mut to.columns().fields) {
            f.append(*raw, node)?;
        }
        Ok(())
    }
}

impl<V: Value> Shape<V, Lake> for Protobuf {
    fn columns(&self, to: &mut Lake) {
        for f in &self.fields {
            let mut cell = Lake::text();
            match &f.kind {
                Kind::Bool => bool::describe(&mut cell),
                Kind::Int32 | Kind::Sint32 | Kind::Sfixed32 => i32::describe(&mut cell),
                // Iceberg has no unsigned types.
                Kind::Uint32 | Kind::Fixed32 => u32::describe(&mut cell),
                Kind::Int64 | Kind::Sint64 | Kind::Sfixed64 | Kind::Uint64 | Kind::Fixed64 => {
                    i64::describe(&mut cell)
                }
                Kind::Float => f32::describe(&mut cell),
                Kind::Double => f64::describe(&mut cell),
                Kind::Bytes => Vec::<u8>::describe(&mut cell),
                Kind::String | Kind::Enum(_) => {}
                Kind::Message(_) => unreachable!("checked in `of`"),
            }
            let name = Cow::Owned(f.name.clone());
            to.columns().add(Some(name), cell.optional_if(f.presence));
        }
    }

    fn write(&self, value: &V, to: &mut Lake) -> Result<()> {
        let mut message = std::mem::take(&mut to.scratch);
        message.clear();
        value.write(&mut message);
        let result = self.write_message(&message, to);
        to.scratch = message;
        result?;
        to.columns().written_directly();
        Ok(())
    }
}

impl Field {
    fn append(&self, raw: Option<Raw<'_>>, to: &mut Lake) -> Result<()> {
        let raw = match raw {
            Some(raw) => raw,
            None if self.presence => {
                to.push_null();
                return Ok(());
            }
            None => match self.kind {
                Kind::String | Kind::Bytes => Raw::Bytes(&[]),
                _ => Raw::Varint(0),
            },
        };
        let int = match raw {
            Raw::Varint(v) if matches!(self.kind, Kind::Sint32 | Kind::Sint64) => {
                (v >> 1) as i64 ^ -((v & 1) as i64)
            }
            Raw::Varint(v) | Raw::Fixed64(v) => v as i64,
            Raw::Fixed32(v) if matches!(self.kind, Kind::Sfixed32) => i64::from(v as i32),
            Raw::Fixed32(v) => i64::from(v),
            Raw::Bytes(_) => 0,
        };
        let bytes = match raw {
            Raw::Bytes(b) => b,
            _ => &[],
        };
        match &mut to.node {
            Node::Bool(b) => b.append_value(int != 0),
            Node::Int(b) => b.append_value(int as i32),
            Node::Long(b) => b.append_value(int),
            Node::Float(b) => b.append_value(match raw {
                Raw::Fixed32(v) => f32::from_bits(v),
                _ => 0.0,
            }),
            Node::Double(b) => b.append_value(match raw {
                Raw::Fixed64(v) => f64::from_bits(v),
                _ => 0.0,
            }),
            Node::Binary(b) => b.append_value(bytes),
            Node::Text(b) => match &self.kind {
                Kind::Enum(e) => b.append_value(name_of(e, int as i32)),
                _ => b.append_value(String::from_utf8_lossy(bytes)),
            },
            _ => bail!("{}: unexpected type", self.name),
        }
        Ok(())
    }
}

fn name_of(e: &EnumDescriptor, n: i32) -> Cow<'static, str> {
    match e.get_value(n) {
        Some(v) => v.name().to_string().into(),
        None => n.to_string().into(),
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
    use std::sync::Arc;

    use arrow_array::cast::AsArray;
    use arrow_array::types::{Int32Type, Int64Type};
    use kafstream::bytes::Bytes;
    use kafstream::{SinkRecord, Timestamp};
    use prost_reflect::prost_types::{
        DescriptorProto, EnumDescriptorProto, EnumValueDescriptorProto, FieldDescriptorProto,
        FileDescriptorProto, FileDescriptorSet, field_descriptor_proto::Type as T,
    };
    use prost_reflect::{DynamicMessage, Value, prost::Message};

    use super::*;
    use crate::rows::{Origin, Rows};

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
        let bytes = Bytes::from(m.encode_to_vec());
        let shape = Arc::new(Protobuf::of(&d).unwrap());
        // The encoded message is the value, so that it can also be a broken one.
        let mut rows = Rows::<String, Bytes>::new(None, None, shape, false).unwrap();
        let from = |row| Origin {
            partition: 9,
            checkpoint: 5,
            row,
        };
        let item = |value: Option<Bytes>| SinkRecord {
            key: "k".to_string(),
            value,
            timestamp: Timestamp::from_millis(1),
        };
        let broken = item(Some(bytes.slice(..3)));
        assert!(rows.push(from(0), &broken).is_err());
        rows.clear();
        for (row, value) in (0..).zip([Some(bytes), Some(Bytes::new()), None]) {
            rows.push(from(row), &item(value)).unwrap();
        }
        let batch = rows.finish().unwrap();
        assert_eq!((batch.num_rows(), batch.num_columns()), (3, 14));
        let col = |name: &str| batch.column_by_name(name).unwrap();
        let strings = |n: &str| -> Vec<Option<String>> {
            let all = col(n).as_string::<i32>().iter();
            all.map(|s| s.map(String::from)).collect()
        };
        assert_eq!(strings("key"), ["k"; 3].map(|k| Some(k.to_string())));
        assert_eq!(strings("s"), [Some("hä".into()), Some(String::new()), None]);
        assert_eq!(
            strings("e"),
            [Some("SOME".into()), Some("NONE".into()), None]
        );
        let longs =
            |n: &str| -> Vec<Option<i64>> { col(n).as_primitive::<Int64Type>().iter().collect() };
        assert_eq!(longs("i"), [Some(-5), Some(0), None]);
        assert_eq!(longs("u"), [Some(i64::from(u32::MAX)), Some(0), None]);
        assert_eq!(longs("_row"), [Some(0), Some(1), Some(2)]);
        assert_eq!(longs("_checkpoint"), [Some(5); 3]);
        let z: Vec<_> = col("z").as_primitive::<Int32Type>().iter().collect();
        assert_eq!(z, [Some(-7), Some(0), None]);
        assert_eq!(col("b").as_binary::<i64>().value(0), [1, 2]);
        let deleted: Vec<_> = col("_tombstone").as_boolean().iter().collect();
        assert_eq!(deleted, [Some(false), Some(false), Some(true)]);
    }
}
