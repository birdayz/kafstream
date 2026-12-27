//! Types that can be the value of a topic or store.

use std::any::Any;

use anyhow::Context;
use bytes::{BufMut, Bytes, BytesMut};
use serde::{Deserialize, Serialize};

use crate::{KeySchema, Result};

/// A type that can be the value of a [`Topic`](crate::Topic) and of the state.
///
/// - **Protobuf** messages are values as they are, if `prost_build` generates their names
///   (`Config::enable_type_names`).
/// - **JSON**: derive [`Json`](derive@crate::Json) for a type that is `Serialize` and `Deserialize`.
/// - Strings, bytes and numbers are values too, and look like those of the Java serializers.
/// - For anything else, implement this trait.
///
/// ```
/// use kstreams::Json;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Json, Serialize, Deserialize)]
/// struct Click {
///     page: String,
/// }
/// ```
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot be the value of a topic or store",
    label = "not a value",
    note = "for JSON, add `#[derive(kstreams::Json, serde::Serialize, serde::Deserialize)]`",
    note = "for protobuf, generate the code with `prost_build::Config::enable_type_names`",
    note = "if this comes from an async function, use `map_async` instead of `map`"
)]
pub trait Value: Sized + Send + Sync + 'static {
    fn write(&self, out: &mut BytesMut);

    fn read(bytes: &[u8]) -> Result<Self>;

    /// For tools that show values.
    fn schema() -> ValueSchema;
}

/// What a value looks like, so that tools can show it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ValueSchema {
    /// Full name of the message.
    Proto(String),
    /// Name of the Rust type.
    Json(String),
    Text,
    Bytes,
    /// Name of the Rust type. Big-endian, and one byte for `bool`.
    Number(String),
    /// Several numbers, each with its name and the name of its Rust type.
    Numbers(Vec<(String, String)>),
    /// Values one after the other, each with its length.
    List(Box<ValueSchema>),
    /// The sessions of a key, see [`Session`](crate::Session).
    Sessions(Box<ValueSchema>),
    /// The number of members as `u64`, and what they add up to, see [`Group`](crate::aggregate::Group).
    Group(Box<ValueSchema>),
    /// The length of a group as `u32`, the group, and what the key has added to it.
    Member(KeySchema, Box<ValueSchema>),
    /// Anything else, with a name.
    Other(String),
}

impl ValueSchema {
    /// Whether state of one can be read as the other. Names of types may change.
    pub(crate) fn same_format(&self, other: &ValueSchema) -> bool {
        use ValueSchema::{Group, Json, List, Member, Proto, Sessions};
        match (self, other) {
            (Proto(_), Proto(_)) | (Json(_), Json(_)) => true,
            (List(a), List(b)) | (Sessions(a), Sessions(b)) | (Group(a), Group(b)) => {
                a.same_format(b)
            }
            (Member(k, a), Member(l, b)) => k == l && a.same_format(b),
            _ => self == other,
        }
    }
}

impl std::fmt::Display for ValueSchema {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ValueSchema::Proto(name) => f.write_str(name),
            ValueSchema::Json(name) => write!(f, "{name} (JSON)"),
            ValueSchema::Text => f.write_str("text"),
            ValueSchema::Bytes => f.write_str("bytes"),
            ValueSchema::Number(name) | ValueSchema::Other(name) => f.write_str(name),
            ValueSchema::Numbers(all) => {
                let all: Vec<_> = all.iter().map(|(name, t)| format!("{name}: {t}")).collect();
                f.write_str(&all.join(", "))
            }
            ValueSchema::List(of) => write!(f, "list of {of}"),
            ValueSchema::Sessions(of) => write!(f, "sessions with {of}"),
            ValueSchema::Group(of) => write!(f, "group with {of}"),
            ValueSchema::Member(_, of) => write!(f, "member with {of}"),
        }
    }
}

impl<T: prost::Message + prost::Name + Default + 'static> Value for T {
    #[inline]
    fn write(&self, out: &mut BytesMut) {
        if !write_plain(self, out) {
            out.reserve(self.encoded_len());
            self.encode(&mut out.limit(usize::MAX))
                .expect("the buffer grows");
        }
    }

    #[inline]
    fn read(bytes: &[u8]) -> Result<Self> {
        match read_plain(bytes) {
            Some(plain) => plain,
            None => T::decode(bytes).with_context(|| format!("this is not a {}", T::full_name())),
        }
    }

    fn schema() -> ValueSchema {
        let plain = T::default();
        let plain = &plain as &dyn Any;
        if plain.is::<String>() {
            ValueSchema::Text
        } else if plain.is::<Vec<u8>>() || plain.is::<Bytes>() {
            ValueSchema::Bytes
        } else if T::PACKAGE == "google.protobuf" && T::NAME.ends_with("Value") {
            ValueSchema::Number(std::any::type_name::<T>().to_string())
        } else {
            ValueSchema::Proto(T::full_name())
        }
    }
}

// `prost` implements `Message` for strings, bytes and numbers too, as the wrapper messages of protobuf.
// Nobody expects those in a topic of strings. The compiler knows the type, so these checks cost nothing.

macro_rules! numbers {
    ($do:ident) => {
        $do!(u32, u64, i32, i64, f32, f64)
    };
}

#[inline(always)]
fn write_plain<T: 'static>(value: &T, out: &mut BytesMut) -> bool {
    let value = value as &dyn Any;
    macro_rules! number {
        ($($t:ty),*) => {$(
            if let Some(n) = value.downcast_ref::<$t>() {
                out.put_slice(&n.to_be_bytes());
                return true;
            }
        )*};
    }
    numbers!(number);
    if let Some(v) = value.downcast_ref::<bool>() {
        out.put_u8(u8::from(*v));
    } else if let Some(v) = value.downcast_ref::<String>() {
        out.put_slice(v.as_bytes());
    } else if let Some(v) = value.downcast_ref::<Vec<u8>>() {
        out.put_slice(v);
    } else if let Some(v) = value.downcast_ref::<Bytes>() {
        out.put_slice(v);
    } else {
        return false;
    }
    true
}

/// `None` if this is not a plain type.
#[inline(always)]
fn read_plain<T: Default + 'static>(bytes: &[u8]) -> Option<Result<T>> {
    let mut value = T::default();
    let any = &mut value as &mut dyn Any;
    macro_rules! number {
        ($($t:ty),*) => {$(
            if let Some(n) = any.downcast_mut::<$t>() {
                let Ok(bytes) = bytes.try_into() else {
                    let (name, len) = (stringify!($t), bytes.len());
                    return Some(Err(anyhow::anyhow!("a value of type {name} has {len} bytes")));
                };
                *n = <$t>::from_be_bytes(bytes);
                return Some(Ok(value));
            }
        )*};
    }
    numbers!(number);
    if let Some(v) = any.downcast_mut::<bool>() {
        *v = bytes != [0];
    } else if let Some(v) = any.downcast_mut::<String>() {
        match str::from_utf8(bytes) {
            Ok(text) => text.clone_into(v),
            Err(e) => return Some(Err(e.into())),
        }
    } else if let Some(v) = any.downcast_mut::<Vec<u8>>() {
        v.extend_from_slice(bytes);
    } else {
        *any.downcast_mut::<Bytes>()? = Bytes::copy_from_slice(bytes);
    }
    Some(Ok(value))
}

/// For the code that `#[derive(Json)]` generates.
#[doc(hidden)]
pub mod json {
    use super::*;

    pub fn write<T: Serialize>(value: &T, out: &mut BytesMut) {
        serde_json::to_writer(out.writer(), value)
            .expect("only fails for maps whose keys are not strings, or if `Serialize` fails");
    }

    pub fn read<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T> {
        let name = || std::any::type_name::<T>();
        serde_json::from_slice(bytes).with_context(|| format!("this is not a {} in JSON", name()))
    }

    pub fn schema<T>() -> ValueSchema {
        let name = std::any::type_name::<T>();
        let short = name.rsplit("::").next().filter(|_| !name.contains('<'));
        ValueSchema::Json(short.unwrap_or(name).to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Json;

    fn check<T: Value + PartialEq + std::fmt::Debug>(value: T, bytes: &[u8]) {
        let mut out = BytesMut::new();
        value.write(&mut out);
        assert_eq!(out, bytes);
        assert_eq!(T::read(bytes).unwrap(), value);
    }

    #[derive(Clone, PartialEq, prost::Message)]
    struct Point {
        #[prost(int32, tag = "1")]
        x: i32,
    }

    impl prost::Name for Point {
        const NAME: &'static str = "Point";
        const PACKAGE: &'static str = "test";
    }

    #[derive(Json, Serialize, Deserialize, PartialEq, Debug)]
    struct Click {
        page: String,
    }

    #[test]
    fn formats() {
        check(Point { x: 5 }, &[8, 5]);
        check(Click { page: "/a".into() }, br#"{"page":"/a"}"#);
        check("text".to_string(), b"text");
        check(vec![1u8, 2], &[1, 2]);
        check(258u64, &[0, 0, 0, 0, 0, 0, 1, 2]);
        check(-1i32, &[0xff; 4]);
        check(1.0f64, &1.0f64.to_be_bytes());
        check(true, &[1]);
        assert_eq!(Point::schema(), ValueSchema::Proto("test.Point".into()));
        assert_eq!(u64::schema(), ValueSchema::Number("u64".into()));
        assert_eq!(String::schema(), ValueSchema::Text);
        assert!(u64::read(&[1]).is_err());
        let error = format!("{:#}", Click::read(b"{}").unwrap_err());
        assert!(error.contains("Click") && error.contains("page"), "{error}");
    }
}
