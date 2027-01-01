//! Values as Arrow columns, also nested ones.

use std::borrow::Cow;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail, ensure};
use arrow_array::builder::{
    BooleanBuilder, Date32Builder, FixedSizeBinaryBuilder, Float32Builder, Float64Builder,
    Int32Builder, Int64Builder, LargeBinaryBuilder, StringBuilder, Time64MicrosecondBuilder,
    TimestampMicrosecondBuilder,
};
use arrow_array::{ArrayRef, ListArray, StructArray, new_null_array};
use arrow_buffer::{NullBufferBuilder, OffsetBuffer};
use arrow_schema::{DataType, Fields};
use chrono::{DateTime, Datelike, NaiveDate, NaiveDateTime, NaiveTime, TimeZone, Timelike};
use iceberg::spec::{ListType, NestedField, PrimitiveType, StructType, Type};
use kafstream::bytes::{Bytes, BytesMut};
use kafstream::row::{Accepts, AcceptsJson, AcceptsRow, Field};
use kafstream::{Row, Timestamp};
use serde::Serialize;
use std::sync::Arc;
use uuid::Uuid;

/// The destination of a [`Row`] in Iceberg: the cells of a row, or of one column.
///
/// It accepts `bool`, `i16`, `i32`, `i64`, `u16`, `u32`, `f32`, `f64`, `String`, bytes, `Uuid`, [`SystemTime`],
/// [`Timestamp`] and the types of `chrono` for dates and times. Structs with the derive, `Option` and `Vec` can be
/// nested. Iceberg has no unsigned numbers, so there is no `u64`.
pub struct Lake {
    pub(crate) node: Node,
    /// Whether there can be no value.
    optional: bool,
    pub(crate) scratch: BytesMut,
}

pub(crate) enum Node {
    Undefined,
    Bool(BooleanBuilder),
    Int(Int32Builder),
    Long(Int64Builder),
    Float(Float32Builder),
    Double(Float64Builder),
    Text(StringBuilder),
    Binary(LargeBinaryBuilder),
    Date(Date32Builder),
    Time(Time64MicrosecondBuilder),
    Timestamp(TimestampMicrosecondBuilder),
    Timestamptz(TimestampMicrosecondBuilder),
    Uuid(FixedSizeBinaryBuilder),
    List(Box<List>),
    Struct(Struct),
}

pub(crate) struct List {
    /// Where each list starts, and where the last one ends.
    offsets: Vec<i32>,
    valid: NullBufferBuilder,
    len: i32,
    item: Lake,
}

pub(crate) struct Struct {
    names: Vec<Option<Cow<'static, str>>>,
    pub fields: Vec<Lake>,
    valid: NullBufferBuilder,
    next: usize,
}

impl Default for Struct {
    fn default() -> Self {
        Struct {
            names: Vec::new(),
            fields: Vec::new(),
            valid: NullBufferBuilder::new(0),
            next: 0,
        }
    }
}

impl Struct {
    pub fn add(&mut self, name: Option<Cow<'static, str>>, field: Lake) {
        self.names.push(name);
        self.fields.push(field);
    }

    pub fn names(&self) -> impl Iterator<Item = Option<&str>> {
        self.names.iter().map(|n| n.as_deref())
    }

    fn end_row(&mut self) -> Result<()> {
        ensure!(self.next == self.fields.len(), "a row has fewer columns");
        self.next = 0;
        self.valid.append_non_null();
        Ok(())
    }

    /// All fields have got a value without `put`.
    pub fn written_directly(&mut self) {
        self.next = self.fields.len();
    }

    fn push_null(&mut self) {
        self.valid.append_null();
        self.fields.iter_mut().for_each(Lake::push_null);
    }

    /// The columns that a table wants, in its order. `names` are those of our fields.
    pub fn finish(&mut self, names: &[String], wanted: &Fields) -> Result<Vec<ArrayRef>> {
        let len = self.valid.len();
        self.valid = NullBufferBuilder::new(0);
        let columns = wanted.iter().map(|f| {
            match names.iter().position(|n| n == f.name()) {
                Some(i) => self.fields[i].finish(f.data_type()),
                // Another version of the program has written it, or somebody else has added it.
                None => Ok(new_null_array(f.data_type(), len)),
            }
        });
        columns.collect()
    }
}

impl Lake {
    fn of(node: Node) -> Self {
        Lake {
            node,
            optional: false,
            scratch: BytesMut::new(),
        }
    }

    /// For rows. Their columns come next.
    pub(crate) fn row() -> Self {
        Self::of(Node::Struct(Struct::default()))
    }

    pub(crate) fn text() -> Self {
        Self::of(Node::Text(Default::default()))
    }

    pub(crate) fn columns(&mut self) -> &mut Struct {
        match &mut self.node {
            Node::Struct(s) => s,
            _ => unreachable!("only used for rows"),
        }
    }

    pub(crate) fn optional(&self) -> bool {
        self.optional
    }

    pub(crate) fn optional_if(mut self, optional: bool) -> Self {
        self.optional = optional;
        self
    }

    /// The rows of a struct that was made with `row`.
    pub(crate) fn end_row(&mut self) -> Result<()> {
        self.columns().end_row()
    }

    pub(crate) fn push_null(&mut self) {
        match &mut self.node {
            Node::Undefined => {}
            Node::Bool(b) => b.append_null(),
            Node::Int(b) => b.append_null(),
            Node::Long(b) => b.append_null(),
            Node::Float(b) => b.append_null(),
            Node::Double(b) => b.append_null(),
            Node::Text(b) => b.append_null(),
            Node::Binary(b) => b.append_null(),
            Node::Date(b) => b.append_null(),
            Node::Time(b) => b.append_null(),
            Node::Timestamp(b) | Node::Timestamptz(b) => b.append_null(),
            Node::Uuid(b) => b.append_null(),
            Node::List(l) => {
                l.offsets.push(l.len);
                l.valid.append_null();
            }
            Node::Struct(s) => s.push_null(),
        }
    }

    /// About how much memory the cells need.
    pub(crate) fn bytes(&self) -> usize {
        use arrow_array::builder::ArrayBuilder;
        match &self.node {
            Node::Undefined => 0,
            Node::Bool(b) => b.len() / 8,
            Node::Int(b) => b.len() * 4,
            Node::Long(b) => b.len() * 8,
            Node::Float(b) => b.len() * 4,
            Node::Double(b) => b.len() * 8,
            Node::Text(b) => b.values_slice().len() + b.len() * 4,
            Node::Binary(b) => b.values_slice().len() + b.len() * 8,
            Node::Date(b) => b.len() * 4,
            Node::Time(b) => b.len() * 8,
            Node::Timestamp(b) | Node::Timestamptz(b) => b.len() * 8,
            Node::Uuid(b) => b.len() * 16,
            Node::List(l) => l.offsets.len() * 4 + l.item.bytes(),
            Node::Struct(s) => s.fields.iter().map(Lake::bytes).sum(),
        }
    }

    /// The type in Iceberg. A field is required if there always is a value.
    pub(crate) fn iceberg_type(&self) -> Result<Type> {
        let t = match &self.node {
            Node::Undefined => bail!("a column without a type"),
            Node::Bool(_) => PrimitiveType::Boolean,
            Node::Int(_) => PrimitiveType::Int,
            Node::Long(_) => PrimitiveType::Long,
            Node::Float(_) => PrimitiveType::Float,
            Node::Double(_) => PrimitiveType::Double,
            Node::Text(_) => PrimitiveType::String,
            Node::Binary(_) => PrimitiveType::Binary,
            Node::Date(_) => PrimitiveType::Date,
            Node::Time(_) => PrimitiveType::Time,
            Node::Timestamp(_) => PrimitiveType::Timestamp,
            Node::Timestamptz(_) => PrimitiveType::Timestamptz,
            Node::Uuid(_) => PrimitiveType::Uuid,
            Node::List(l) => {
                let item = l.item.iceberg_type()?;
                let item = NestedField::list_element(0, item, !l.item.optional);
                return Ok(Type::List(ListType::new(Arc::new(item))));
            }
            Node::Struct(s) => {
                let mut fields = Vec::new();
                for (name, field) in s.names.iter().zip(&s.fields) {
                    let name = name.as_deref().context("a field has no name")?;
                    let field = NestedField::new(0, name, field.iceberg_type()?, !field.optional);
                    fields.push(Arc::new(field));
                }
                return Ok(Type::Struct(StructType::new(fields)));
            }
        };
        Ok(Type::Primitive(t))
    }

    fn finish(&mut self, wanted: &DataType) -> Result<ArrayRef> {
        Ok(match &mut self.node {
            Node::Undefined => bail!("a column without a type"),
            Node::Bool(b) => Arc::new(b.finish()),
            Node::Int(b) => Arc::new(b.finish()),
            Node::Long(b) => Arc::new(b.finish()),
            Node::Float(b) => Arc::new(b.finish()),
            Node::Double(b) => Arc::new(b.finish()),
            Node::Text(b) => Arc::new(b.finish()),
            Node::Binary(b) => Arc::new(b.finish()),
            Node::Date(b) => Arc::new(b.finish()),
            Node::Time(b) => Arc::new(b.finish()),
            Node::Timestamp(b) | Node::Timestamptz(b) => {
                let zone = match wanted {
                    DataType::Timestamp(_, zone) => zone.clone(),
                    _ => None,
                };
                Arc::new(b.finish().with_timezone_opt(zone))
            }
            Node::Uuid(b) => Arc::new(b.finish()),
            Node::List(l) => {
                let DataType::List(item) = wanted else {
                    bail!("a list is not a {wanted}");
                };
                let offsets = std::mem::replace(&mut l.offsets, vec![0]);
                l.len = 0;
                Arc::new(ListArray::try_new(
                    item.clone(),
                    OffsetBuffer::new(offsets.into()),
                    l.item.finish(item.data_type())?,
                    l.valid.finish(),
                )?)
            }
            Node::Struct(s) => {
                let DataType::Struct(fields) = wanted else {
                    bail!("a struct is not a {wanted}");
                };
                let nulls = s.valid.finish_cloned();
                let names: Option<Vec<_>> = s.names().map(|n| n.map(str::to_string)).collect();
                let names = names.context("a field has no name")?;
                let columns = s.finish(&names, fields)?;
                Arc::new(StructArray::try_new(fields.clone(), columns, nulls)?)
            }
        })
    }

    fn next(&mut self) -> Result<&mut Lake> {
        let Node::Struct(s) = &mut self.node else {
            bail!("this is not a row");
        };
        let next = s.next;
        s.next += 1;
        s.fields.get_mut(next).context("a row has more columns")
    }

    /// Which column went wrong.
    #[cold]
    fn last_name(&self) -> String {
        match &self.node {
            Node::Struct(s) => match s.names.get(s.next.wrapping_sub(1)) {
                Some(Some(name)) => format!("column {name:?}"),
                _ => "the column".to_string(),
            },
            _ => "the column".to_string(),
        }
    }
}

impl<T: Field<Lake>> Accepts<T> for Lake {
    fn column(&mut self, name: Option<&'static str>) {
        let mut field = Lake::of(Node::Undefined);
        T::describe(&mut field);
        self.columns().add(name.map(Cow::Borrowed), field);
    }

    #[inline]
    fn put(&mut self, value: &T) -> Result<()> {
        match value.write_field(self.next()?) {
            Ok(()) => Ok(()),
            Err(e) => Err(e.context(self.last_name())),
        }
    }
}

/// As text, because most engines cannot read a JSON type yet. What is `null` in JSON is NULL.
impl AcceptsJson for Lake {
    fn json_column(&mut self, name: Option<&'static str>) {
        let field = Lake::text().optional_if(true);
        self.columns().add(name.map(Cow::Borrowed), field);
    }

    fn put_json<T: Serialize>(&mut self, value: &T) -> Result<()> {
        let text = serde_json::to_string(value)?;
        match (self.next()?, &*text) {
            (field, "null") => field.push_null(),
            (field, text) => text.to_string().write_field(field)?,
        }
        Ok(())
    }
}

impl AcceptsRow for Lake {
    fn describe_row<R: Row<Self>>(&mut self) {
        self.node = Node::Struct(Struct::default());
        R::columns(self);
    }

    fn write_row<R: Row<Self>>(&mut self, row: &R) -> Result<()> {
        row.write_columns(self)?;
        self.end_row()
    }
}

/// `$t`: the cell, and how to get from a value to what the builder takes.
macro_rules! field {
    ($t:ty, $node:ident, $new:expr, |$v:ident| $value:expr $(, $($generics:tt)*)?) => {
        impl $(<$($generics)*>)? Field<Lake> for $t {
            fn describe(to: &mut Lake) {
                to.node = Node::$node($new);
            }

            #[inline]
            fn write_field(&self, to: &mut Lake) -> Result<()> {
                let $v = self;
                match &mut to.node {
                    Node::$node(b) => b.append_value($value),
                    _ => bail!("it is not a {}", stringify!($t)),
                }
                Ok(())
            }
        }
    };
}

field!(bool, Bool, Default::default(), |v| *v);
field!(i16, Int, Default::default(), |v| i32::from(*v));
field!(u16, Int, Default::default(), |v| i32::from(*v));
field!(i32, Int, Default::default(), |v| *v);
field!(u32, Long, Default::default(), |v| i64::from(*v));
field!(i64, Long, Default::default(), |v| *v);
field!(f32, Float, Default::default(), |v| *v);
field!(f64, Double, Default::default(), |v| *v);
field!(String, Text, Default::default(), |v| v);
field!(Vec<u8>, Binary, Default::default(), |v| v);
field!(Bytes, Binary, Default::default(), |v| v);
field!(NaiveDate, Date, Default::default(), |v| {
    v.num_days_from_ce() - UNIX_EPOCH_DAY
});
field!(NaiveTime, Time, Default::default(), |v| {
    i64::from(v.num_seconds_from_midnight()) * 1_000_000
        + i64::from(v.nanosecond() / 1000).min(999_999)
});
field!(NaiveDateTime, Timestamp, Default::default(), |v| v
    .and_utc()
    .timestamp_micros());
field!(DateTime<Z>, Timestamptz, Default::default(), |v| v.timestamp_micros(), Z: TimeZone);
field!(Timestamp, Timestamptz, Default::default(), |v| micros(*v));
field!(SystemTime, Timestamptz, Default::default(), |v| {
    match v.duration_since(UNIX_EPOCH) {
        Ok(after) => i64::try_from(after.as_micros())?,
        // Rounded down, like everywhere else.
        Err(before) => -i64::try_from(before.duration().as_nanos().div_ceil(1000))?,
    }
});

/// 1970-01-01, where the first of January of the year 1 is the first day.
const UNIX_EPOCH_DAY: i32 = 719_163;

pub(crate) fn micros(at: Timestamp) -> i64 {
    at.as_millis().saturating_mul(1000)
}

impl Field<Lake> for Uuid {
    fn describe(to: &mut Lake) {
        to.node = Node::Uuid(FixedSizeBinaryBuilder::new(16));
    }

    fn write_field(&self, to: &mut Lake) -> Result<()> {
        match &mut to.node {
            Node::Uuid(b) => Ok(b.append_value(self.as_bytes())?),
            _ => bail!("it is not a UUID"),
        }
    }
}

impl<T: Field<Lake>> Field<Lake> for Option<T> {
    fn describe(to: &mut Lake) {
        T::describe(to);
        to.optional = true;
    }

    fn write_field(&self, to: &mut Lake) -> Result<()> {
        match self {
            Some(v) => v.write_field(to),
            None => {
                to.push_null();
                Ok(())
            }
        }
    }
}

impl<T: Field<Lake>> Field<Lake> for Vec<T> {
    fn describe(to: &mut Lake) {
        let mut item = Lake::of(Node::Undefined);
        T::describe(&mut item);
        to.node = Node::List(Box::new(List {
            offsets: vec![0],
            valid: NullBufferBuilder::new(0),
            len: 0,
            item,
        }));
    }

    fn write_field(&self, to: &mut Lake) -> Result<()> {
        let Node::List(l) = &mut to.node else {
            bail!("it is not a list");
        };
        self.iter().try_for_each(|v| v.write_field(&mut l.item))?;
        l.len = l
            .len
            .checked_add(i32::try_from(self.len())?)
            .context("too many items")?;
        l.offsets.push(l.len);
        l.valid.append_non_null();
        Ok(())
    }
}
