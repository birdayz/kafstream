//! Columns, for sinks that write tables.

use bytes::Bytes;
use serde::Serialize;

use crate::Result;

/// A value that is written as columns, to a destination `D`. Derive it for a struct: each field is a column.
///
/// The derive works for every destination that [`Accepts`] the types of all fields. So the same struct can go
/// to several systems, and one that cannot store a field does not compile.
///
/// - `#[row(name = "..")]`: another name for the column.
/// - `#[row(skip)]`: no column.
/// - `#[row(json)]`: the field as JSON, for anything that is `Serialize`.
/// - `#[row(as = "i64")]`: converts it with `TryFrom` first. A value that does not fit is an error, and the
///   sink does not go on. So use it only if that cannot happen.
///
/// Strings, numbers, `bool` and bytes are rows with a single column without a name. A struct such as
/// `CustomerId(String)` is like its field.
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot be written as columns to `{D}`",
    note = "add `#[derive(kstreams::Row)]` to a struct, or let the sink make a row from it",
    note = "if it is a row already, `{D}` does not accept the type of one of its columns"
)]
pub trait Row<D> {
    /// Whether all fields are columns. If not, different values can look the same.
    const COMPLETE: bool = true;

    /// Tells the destination the columns.
    fn columns(to: &mut D);

    /// Writes the columns of one row, in the same order.
    fn write_columns(&self, to: &mut D) -> Result<()>;
}

/// Implemented by the destination of a sink, for each type that it can store in a column.
#[diagnostic::on_unimplemented(
    message = "`{Self}` has no column type for `{T}`",
    note = "in a struct, `#[row(as = \"..\")]` converts a field and `#[row(json)]` writes it as JSON"
)]
pub trait Accepts<T> {
    /// The next column. Without a name if the value has only this one.
    fn column(&mut self, name: Option<&'static str>);

    /// The next column of the current row.
    fn put(&mut self, value: &T) -> Result<()>;
}

/// Implemented by a destination that can store JSON.
pub trait AcceptsJson {
    fn json_column(&mut self, name: Option<&'static str>);

    fn put_json<T: Serialize>(&mut self, value: &T) -> Result<()>;
}

macro_rules! plain {
    ($($t:ty),*) => {$(
        impl<D: Accepts<$t>> Row<D> for $t {
            fn columns(to: &mut D) {
                to.column(None);
            }

            #[inline]
            fn write_columns(&self, to: &mut D) -> Result<()> {
                to.put(self)
            }
        }
    )*};
}

plain!(bool, i32, i64, u32, u64, f32, f64, String, Vec<u8>, Bytes);

/// For the code that `#[derive(Row)]` generates.
#[doc(hidden)]
pub mod convert {
    use std::fmt::Display;

    pub fn convert<T, U>(value: &T, name: &str) -> crate::Result<U>
    where
        T: Clone,
        U: TryFrom<T>,
        U::Error: Display,
    {
        U::try_from(value.clone()).map_err(|e| anyhow::anyhow!("column {name:?}: {e}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Row;

    /// Accepts only what the tests need.
    #[derive(Default)]
    struct Text {
        names: Vec<Option<&'static str>>,
        cells: Vec<String>,
    }

    macro_rules! accepts {
        ($($t:ty),*) => {$(
            impl Accepts<$t> for Text {
                fn column(&mut self, name: Option<&'static str>) {
                    self.names.push(name);
                }

                fn put(&mut self, value: &$t) -> Result<()> {
                    self.cells.push(format!("{value:?}"));
                    Ok(())
                }
            }
        )*};
    }
    accepts!(i64, String, Option<String>);

    impl AcceptsJson for Text {
        fn json_column(&mut self, name: Option<&'static str>) {
            self.names.push(name);
        }

        fn put_json<T: Serialize>(&mut self, value: &T) -> Result<()> {
            self.cells.push(serde_json::to_string(value)?);
            Ok(())
        }
    }

    fn write<R: Row<Text>>(row: &R) -> Result<(Vec<Option<&'static str>>, Vec<String>)> {
        let mut out = Text::default();
        R::columns(&mut out);
        row.write_columns(&mut out)?;
        Ok((out.names, out.cells))
    }

    #[derive(Row)]
    struct Total<T> {
        cents: i64,
        #[row(as = "i64")]
        orders: u64,
        #[row(name = "comment")]
        note: Option<String>,
        #[row(json)]
        items: Vec<u32>,
        #[row(skip)]
        #[allow(dead_code)]
        internal: std::time::Duration,
        r#type: T,
    }

    #[derive(Row)]
    struct CustomerId(String);

    #[test]
    fn each_field_is_a_column() {
        let mut total = Total {
            cents: 5,
            orders: 2,
            note: None,
            items: vec![1, 2],
            internal: Default::default(),
            r#type: "x".to_string(),
        };
        let (names, cells) = write(&total).unwrap();
        let expected = ["cents", "orders", "comment", "items", "type"];
        assert_eq!(names, expected.map(Some));
        assert_eq!(cells, ["5", "2", "None", "[1,2]", "\"x\""]);
        const { assert!(!<Total<String> as Row<Text>>::COMPLETE) };
        total.orders = u64::MAX;
        let error = write(&total).unwrap_err().to_string();
        assert!(error.contains("\"orders\""), "{error}");
    }

    #[test]
    fn a_single_value_has_no_name() {
        let expected = (vec![None], vec!["\"a\"".to_string()]);
        assert_eq!(write(&"a".to_string()).unwrap(), expected);
        assert_eq!(write(&CustomerId("a".into())).unwrap(), expected);
        const { assert!(<CustomerId as Row<Text>>::COMPLETE) };
    }
}
