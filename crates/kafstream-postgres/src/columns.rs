//! Values as columns, each one an array in the binary format of Postgres.

use std::error::Error;

use anyhow::{Context, anyhow, ensure};
use kafstream::bytes::{BufMut, BytesMut};
use kafstream::row::{Accepts, AcceptsJson};
use kafstream::{Result, Timestamp};
use serde::Serialize;
use tokio_postgres::types::{IsNull, Kind, ToSql, Type, to_sql_checked};

/// The destination of a [`Row`](kafstream::Row) in Postgres. It accepts every type that is
/// [`ToSql`](tokio_postgres::types::ToSql).
#[derive(Default)]
pub struct Pg {
    pub(crate) columns: Vec<Column>,
    next: usize,
}

#[derive(Clone)]
pub(crate) struct Column {
    /// The name in the struct.
    pub name: Option<&'static str>,
    /// The type of the field.
    pub rust: &'static str,
    pub accepts: fn(&Type) -> bool,
    pub cells: Array,
}

impl Pg {
    /// The same columns without rows.
    pub fn empty(&self) -> Self {
        Self {
            columns: self.columns.clone(),
            next: 0,
        }
    }

    fn next(&mut self, rust: &str) -> Result<&mut Array> {
        let n = self.next;
        let column = self.columns.get_mut(n).context("a row has more columns")?;
        ensure!(
            column.rust == rust,
            "column {n} is a {} and not a {rust}",
            column.rust
        );
        self.next += 1;
        Ok(&mut column.cells)
    }

    pub fn end_row(&mut self) -> Result<()> {
        ensure!(self.next == self.columns.len(), "a row has fewer columns");
        self.next = 0;
        Ok(())
    }
}

impl<T: ToSql> Accepts<T> for Pg {
    fn column(&mut self, name: Option<&'static str>) {
        self.columns.push(Column {
            name,
            rust: std::any::type_name::<T>(),
            accepts: T::accepts,
            cells: Array::new(Type::UNKNOWN),
        });
    }

    fn put(&mut self, value: &T) -> Result<()> {
        let cells = self.next(std::any::type_name::<T>())?;
        let ty = cells.ty.clone();
        cells
            .push(|out| value.to_sql(&ty, out))
            .with_context(|| format!("a {} as {ty}", std::any::type_name::<T>()))
    }
}

const JSON: &str = "JSON";

impl AcceptsJson for Pg {
    fn json_column(&mut self, name: Option<&'static str>) {
        self.columns.push(Column {
            name,
            rust: JSON,
            accepts: |ty| matches!(*ty, Type::JSONB | Type::JSON),
            cells: Array::new(Type::UNKNOWN),
        });
    }

    /// What is `null` in JSON is NULL in the table.
    fn put_json<T: Serialize>(&mut self, value: &T) -> Result<()> {
        let cells = self.next(JSON)?;
        let binary = cells.ty == Type::JSONB;
        cells.push(|out| {
            if binary {
                out.put_u8(1); // The version of the format.
            }
            let start = out.len();
            serde_json::to_writer(out.writer(), value)?;
            Ok(match &out[start..] {
                b"null" => IsNull::Yes,
                _ => IsNull::No,
            })
        })
    }
}

/// The cells of a column, as an array with one dimension.
#[derive(Debug, Clone)]
pub(crate) struct Array {
    pub ty: Type,
    len: i32,
    pub nulls: bool,
    cells: BytesMut,
}

impl Array {
    pub fn new(ty: Type) -> Self {
        Self {
            ty,
            len: 0,
            nulls: false,
            cells: BytesMut::new(),
        }
    }

    fn push(
        &mut self,
        write: impl FnOnce(&mut BytesMut) -> Result<IsNull, Box<dyn Error + Sync + Send>>,
    ) -> Result<()> {
        let at = self.cells.len();
        self.cells.put_i32(-1);
        match write(&mut self.cells).map_err(|e| anyhow!(e))? {
            IsNull::Yes => {
                self.cells.truncate(at + 4);
                self.nulls = true;
            }
            IsNull::No => {
                let len = i32::try_from(self.cells.len() - at - 4)?;
                self.cells[at..at + 4].copy_from_slice(&len.to_be_bytes());
            }
        }
        self.len += 1;
        Ok(())
    }

    /// For a column with the type `timestamptz`. What it cannot store becomes `infinity` or `-infinity`.
    pub fn push_time(&mut self, at: Timestamp) {
        const START: i64 = 946_684_800_000; // 2000-01-01
        const MIN: i64 = -211_813_488_000_000_000; // 4714-11-24 BC
        const END: i64 = 9_223_371_331_200_000_000; // 294277-01-01
        let micros = at.as_millis().saturating_sub(START).saturating_mul(1000);
        let micros = match micros {
            ..MIN => i64::MIN,
            END.. => i64::MAX,
            _ => micros,
        };
        self.cells.put_i32(8);
        self.cells.put_i64(micros);
        self.len += 1;
    }

    pub fn len(&self) -> i32 {
        self.len
    }
}

impl ToSql for Array {
    fn to_sql(&self, _: &Type, out: &mut BytesMut) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        out.reserve(20 + self.cells.len());
        out.put_i32(1);
        out.put_i32(i32::from(self.nulls));
        out.put_u32(self.ty.oid());
        out.put_i32(self.len);
        out.put_i32(1);
        out.put_slice(&self.cells);
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        matches!(ty.kind(), Kind::Array(_))
    }

    to_sql_checked!();
}
