//! Columns, for sinks that write tables.
//!
//! Applications only need the derive [`Row`](derive@crate::Row). Everything else is for those who write a sink.

use std::fmt::Display;
use std::marker::PhantomData;

use anyhow::ensure;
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
    note = "add `#[derive(kafstream::Row)]` to a struct, or let the sink make a row from it",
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

/// A value inside of a column: in a list, or in a struct in it. Implemented by the derive for structs, and by a
/// destination with nested types for everything else that it can store.
#[diagnostic::on_unimplemented(message = "`{Self}` cannot be stored in a column by `{D}`")]
pub trait Field<D> {
    /// Tells the destination the type.
    fn describe(to: &mut D);

    fn write_field(&self, to: &mut D) -> Result<()>;
}

/// Implemented by a destination that can store structs in a column.
pub trait AcceptsRow: Sized {
    fn describe_row<R: Row<Self>>(&mut self);

    fn write_row<R: Row<Self>>(&mut self, row: &R) -> Result<()>;
}

/// How the values of a stream become rows.
pub trait Shape<V, D>: Send + Sync + 'static {
    fn columns(&self, to: &mut D);

    fn write(&self, value: &V, to: &mut D) -> Result<()>;
}

/// The value is the row.
pub struct AsItIs;

impl<V: Row<D>, D> Shape<V, D> for AsItIs {
    fn columns(&self, to: &mut D) {
        V::columns(to);
    }

    fn write(&self, value: &V, to: &mut D) -> Result<()> {
        value.write_columns(to)
    }
}

/// A function makes the row.
pub struct Mapped<F, R>(F, PhantomData<fn() -> R>);

impl<F, R> Mapped<F, R> {
    pub fn new(make: F) -> Self {
        Self(make, PhantomData)
    }
}

impl<V, D, F, R> Shape<V, D> for Mapped<F, R>
where
    R: Row<D> + 'static,
    F: Fn(&V) -> R + Send + Sync + 'static,
{
    fn columns(&self, to: &mut D) {
        R::columns(to);
    }

    fn write(&self, value: &V, to: &mut D) -> Result<()> {
        (self.0)(value).write_columns(to)
    }
}

/// The names of the columns of a `key` or `value`. One without a name gets `given`, or else `what`: that is a single
/// value, or the key of a [`Windowed`](crate::Windowed) one.
pub fn names<'a>(
    columns: impl IntoIterator<Item = Option<&'a str>>,
    given: Option<&str>,
    what: &str,
) -> Result<Vec<String>> {
    let columns: Vec<_> = columns.into_iter().collect();
    let unnamed = columns.iter().filter(|c| c.is_none()).count();
    ensure!(
        given.is_none() || unnamed == 1,
        "the {what} is a struct, and its fields are the names of the columns"
    );
    ensure!(unnamed <= 1, "a column of the {what} has no name");
    let name = |c: &Option<&str>| c.unwrap_or(given.unwrap_or(what)).to_string();
    Ok(columns.iter().map(name).collect())
}

/// For the code that `#[derive(Row)]` generates.
#[doc(hidden)]
pub fn convert<T, U>(value: &T, name: &str) -> Result<U>
where
    T: Clone,
    U: TryFrom<T>,
    U::Error: Display,
{
    U::try_from(value.clone()).map_err(|e| anyhow::anyhow!("column {name:?}: {e}"))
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

    /// Lists and structs are written like in JSON, but without names.
    impl<T: Field<Text>> Accepts<Vec<T>> for Text {
        fn column(&mut self, name: Option<&'static str>) {
            self.names.push(name);
            self.names.push(Some("["));
            T::describe(self);
            self.names.push(Some("]"));
        }

        fn put(&mut self, value: &Vec<T>) -> Result<()> {
            self.cells.push("[".into());
            value.iter().try_for_each(|v| v.write_field(self))?;
            self.cells.push("]".into());
            Ok(())
        }
    }

    impl Field<Text> for i64 {
        fn describe(to: &mut Text) {
            to.names.push(None);
        }

        fn write_field(&self, to: &mut Text) -> Result<()> {
            to.put(self)
        }
    }

    impl AcceptsRow for Text {
        fn describe_row<R: Row<Self>>(&mut self) {
            R::columns(self);
        }

        fn write_row<R: Row<Self>>(&mut self, row: &R) -> Result<()> {
            row.write_columns(self)
        }
    }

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

    #[derive(Row)]
    struct Cents(i64);

    #[derive(Row)]
    struct Item {
        name: String,
        prices: Vec<Cents>,
    }

    #[derive(Row)]
    struct Order {
        items: Vec<Item>,
    }

    #[test]
    fn structs_can_be_in_lists() {
        let item = |name: &str, prices: [i64; 2]| Item {
            name: name.into(),
            prices: prices.map(Cents).into(),
        };
        let items = vec![item("a", [1, 2]), item("b", [3, 4])];
        let (names, cells) = write(&Order { items }).unwrap();
        let some = |names: &[&'static str]| names.iter().map(|n| Some(*n)).collect::<Vec<_>>();
        let mut expected = some(&["items", "[", "name", "prices", "["]);
        expected.push(None);
        expected.extend(some(&["]", "]"]));
        assert_eq!(names, expected);
        let expected = "[ \"a\" [ 1 2 ] \"b\" [ 3 4 ] ]";
        assert_eq!(cells.join(" "), expected);
    }

    #[test]
    fn one_column_can_get_its_name_later() {
        let ok = |columns: &[_], given| names(columns.iter().copied(), given, "key").unwrap();
        assert_eq!(ok(&[None], None), ["key"]);
        assert_eq!(
            ok(&[None, Some("window_start")], Some("page")),
            ["page", "window_start"]
        );
        assert_eq!(ok(&[Some("a"), Some("b")], None), ["a", "b"]);
        assert!(names([Some("a")], Some("page"), "key").is_err());
        assert!(names([None, None], None, "key").is_err());
    }

    #[test]
    fn a_single_value_has_no_name() {
        let expected = (vec![None], vec!["\"a\"".to_string()]);
        assert_eq!(write(&"a".to_string()).unwrap(), expected);
        assert_eq!(write(&CustomerId("a".into())).unwrap(), expected);
        const { assert!(<CustomerId as Row<Text>>::COMPLETE) };
    }
}
