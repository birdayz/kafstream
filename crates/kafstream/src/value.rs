//! Types that can be the value of a topic or store.

use std::any::{Any, TypeId};

use anyhow::Context;
use bytes::{BufMut, Bytes, BytesMut};
use kafka_client::records::HeadersRef;
use serde::{Deserialize, Serialize};

use crate::avro::Schemas;
use crate::{KeySchema, Result};

/// A codec for a [`Topic`](crate::Topic) value. A bound of `Value` alone means `Value<()>`.
///
/// Both Protobuf runtimes work for streams, topic tables, plain stream-table joins, processor inputs
/// and non-windowed `aggregate` and `reduce`. Processor state (including `process`), window
/// state, `near`, `group_by` and external sinks still require the default `Value`, not
/// `Value<Buffa>`. [`wait_on_miss`](crate::Table::wait_on_miss) requires owned values with the
/// default codec on both sides. Reading an owned message does not change its codec.
///
/// - **Protobuf**: use Buffa messages with `MessageName` or Prost messages with `Name`
///   (`prost_build::Config::enable_type_names`). The codec marker is inferred at each boundary.
/// - **JSON**: derive [`Json`](derive@crate::Json) for a type that is `Serialize` and `Deserialize`.
/// - **Avro**: derive [`Avro`](derive@crate::Avro) for a type that is also `apache_avro::AvroSchema`. It needs a
///   [schema registry](crate::Config::schema_registry).
/// - Strings, bytes and numbers are values too, and look like those of the Java serializers.
/// - For anything else, implement this trait.
///
/// ```
/// use kafstream::Json;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Json, Serialize, Deserialize)]
/// struct Click {
///     page: String,
/// }
/// ```
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a supported value at this boundary",
    label = "unsupported value or codec",
    note = "for JSON, add `#[derive(kafstream::Json, serde::Serialize, serde::Deserialize)]`",
    note = "Prost requires Name; Buffa requires MessageName and a boundary accepting Value<Buffa>, not plain Value",
    note = "if this comes from an async function, use `map_async` instead of `map`"
)]
pub trait Value<C = ()>: Sized + Send + Sync + 'static {
    fn write(&self, out: &mut BytesMut);

    fn read(bytes: &[u8]) -> Result<Self>;

    /// For tools that show values.
    fn schema() -> ValueSchema;

    /// Estimate memory outside the value itself. Use the encoded size for values that can own memory.
    #[doc(hidden)]
    fn heap_bytes(&self, buf: &mut BytesMut) -> usize {
        if !std::mem::needs_drop::<Self>() {
            return 0;
        }
        buf.clear();
        self.write(buf);
        buf.len()
    }

    /// The value without the ID of a schema, which some producers write before it (G-1). `read` and `write` never have one.
    #[doc(hidden)]
    fn bare(bytes: &[u8]) -> &[u8] {
        bytes
    }

    /// For the schema registry, if this is JSON.
    #[doc(hidden)]
    fn json_schema() -> Option<String> {
        None
    }

    /// Whether topics have another format than state, which needs the schema of the writer.
    #[doc(hidden)]
    const OWN_FORMAT: bool = false;

    /// Appends the value as it is in a topic that others read too.
    #[doc(hidden)]
    fn write_topic(&self, out: &mut BytesMut) {
        self.write(out);
    }

    /// Reads a value of a topic that others write too.
    #[doc(hidden)]
    fn read_topic(bytes: &[u8], _headers: HeadersRef<'_>, _schemas: &Schemas) -> Result<Self> {
        Self::read(Self::bare(bytes))
    }

    #[doc(hidden)]
    fn avro_type() -> Option<&'static crate::avro::Type> {
        None
    }
}

/// Whether the application only sees bytes, and has to know itself what they mean.
pub(crate) fn is_bytes<V: 'static>() -> bool {
    let of = TypeId::of::<V>();
    of == TypeId::of::<Vec<u8>>() || of == TypeId::of::<Bytes>()
}

/// What a value looks like, so that tools can show it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ValueSchema {
    /// Full name of the message.
    Proto(String),
    /// Name of the Rust type.
    Json(String),
    /// Name of the Rust type. In state, it is MessagePack with the names of the fields.
    Avro(String),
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
    /// An unsent stream record with its timestamp and headers.
    Pending(Box<ValueSchema>),
    /// A value and the exclusive end of the range it matched.
    Matched(Box<ValueSchema>),
    /// Anything else, with a name.
    Other(String),
}

impl ValueSchema {
    /// Whether state of one can be read as the other. Names of types may change.
    pub(crate) fn same_format(&self, other: &ValueSchema) -> bool {
        use ValueSchema::{Avro, Group, Json, List, Member, Proto, Sessions};
        match (self, other) {
            (Proto(_), Proto(_)) | (Json(_), Json(_)) | (Avro(_), Avro(_)) => true,
            (List(a), List(b)) | (Sessions(a), Sessions(b)) | (Group(a), Group(b)) => {
                a.same_format(b)
            }
            (Member(k, a), Member(l, b)) => k == l && a.same_format(b),
            (Self::Pending(a), Self::Pending(b)) | (Self::Matched(a), Self::Matched(b)) => {
                a.same_format(b)
            }
            _ => self == other,
        }
    }
}

impl std::fmt::Display for ValueSchema {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ValueSchema::Proto(name) => f.write_str(name),
            ValueSchema::Json(name) => write!(f, "{name} (JSON)"),
            ValueSchema::Avro(name) => write!(f, "{name} (Avro)"),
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
            ValueSchema::Pending(of) => write!(f, "pending {of}"),
            ValueSchema::Matched(of) => write!(f, "matched {of}"),
        }
    }
}

/// How a stream presents a logical value to its synchronous steps and processors.
/// `()` moves an owned value. A borrowing codec can instead supply a view for each
/// record lifetime. The stream source infers the mode; applications don't pass it.
pub trait ReadMode<V>: 'static {
    type Read<'a>;

    /// What survives a wait in addition to the retained record bytes.
    #[doc(hidden)]
    type Held;
    #[doc(hidden)]
    fn hold(value: Self::Read<'_>) -> Self::Held;
    #[doc(hidden)]
    fn resume(held: Self::Held, raw: Option<&[u8]>) -> Result<Self::Read<'_>>;
    #[doc(hidden)]
    fn materialize(value: Self::Read<'_>) -> Result<V>;
    #[doc(hidden)]
    fn decode<'a, C>(
        raw: &'a [u8],
        headers: HeadersRef<'_>,
        schemas: &Schemas,
        internal: bool,
    ) -> Result<Self::Read<'a>>
    where
        V: Value<C>;
}

impl<V> ReadMode<V> for () {
    type Read<'a> = V;
    type Held = V;
    fn hold(value: V) -> V {
        value
    }
    fn resume(value: V, _: Option<&[u8]>) -> Result<V> {
        Ok(value)
    }
    fn materialize(value: V) -> Result<V> {
        Ok(value)
    }
    fn decode<C>(
        raw: &[u8],
        headers: HeadersRef<'_>,
        schemas: &Schemas,
        internal: bool,
    ) -> Result<V>
    where
        V: Value<C>,
    {
        if internal {
            V::read(raw)
        } else {
            V::read_topic(raw, headers, schemas)
        }
    }
}

impl<V: buffa::HasMessageView + buffa::MessageName + 'static> ReadMode<V> for Buffa {
    type Read<'a> = V::View<'a>;
    // Kept already retains the unframed bytes. Never store a view in a job.
    type Held = ();
    fn hold(_: V::View<'_>) {}
    fn resume(_: (), raw: Option<&[u8]>) -> Result<Self::Read<'_>> {
        V::decode_view(raw.context("missing input for a borrowed message")?)
            .with_context(|| format!("this is not a {}", V::FULL_NAME))
    }
    fn materialize(value: V::View<'_>) -> Result<V> {
        Ok(buffa::MessageView::to_owned_message(&value)?)
    }
    fn decode<'a, C>(
        raw: &'a [u8],
        _: HeadersRef<'_>,
        _: &Schemas,
        internal: bool,
    ) -> Result<V::View<'a>>
    where
        V: Value<C>,
    {
        <Self as ReadMode<V>>::resume((), Some(if internal { raw } else { V::bare(raw) }))
    }
}

/// Inferred marker for messages generated by Buffa. Never stored in a record or a store.
pub enum Buffa {}

impl<T: buffa::Message + buffa::MessageName + 'static> Value<Buffa> for T {
    fn write(&self, out: &mut BytesMut) {
        self.encode(out);
    }

    fn read(bytes: &[u8]) -> Result<Self> {
        T::decode_from_slice(bytes).with_context(|| format!("this is not a {}", T::FULL_NAME))
    }

    fn bare(bytes: &[u8]) -> &[u8] {
        schema_registry::wire::bare_protobuf(bytes)
    }

    fn schema() -> ValueSchema {
        ValueSchema::Proto(T::FULL_NAME.into())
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

    #[inline]
    fn bare(bytes: &[u8]) -> &[u8] {
        match is_plain::<T>() {
            true => bytes,
            false => schema_registry::wire::bare_protobuf(bytes),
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
fn is_plain<T: 'static>() -> bool {
    let of = TypeId::of::<T>();
    macro_rules! any {
        ($($t:ty),*) => { $(of == TypeId::of::<$t>())||* };
    }
    numbers!(any) || any!(bool, String) || is_bytes::<T>()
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

    pub use schema_registry::wire::bare_json as bare;

    /// Finds out whether a type is `JsonSchema`. The compiler takes the first one of the two traits that fits.
    pub struct Probe<T>(std::marker::PhantomData<T>);

    impl<T> Probe<T> {
        #[allow(clippy::new_without_default)]
        pub fn new() -> Self {
            Probe(std::marker::PhantomData)
        }
    }

    pub trait WithSchema {
        fn json_schema(&self) -> Option<String>;
    }

    impl<T: schemars::JsonSchema> WithSchema for Probe<T> {
        fn json_schema(&self) -> Option<String> {
            Some(schema_text::<T>())
        }
    }

    pub trait WithoutSchema {
        fn json_schema(&self) -> Option<String> {
            None
        }
    }

    impl<T> WithoutSchema for &Probe<T> {}

    /// Says what can be read, so a field with `#[serde(default)]` is optional. Then a new one can be added (G-12).
    fn schema_text<T: schemars::JsonSchema>() -> String {
        let settings = schemars::generate::SchemaSettings::draft07();
        let schema = settings.into_generator().into_root_schema_for::<T>();
        let mut schema = schema.to_value();
        close(&mut schema, true);
        schema.to_string()
    }

    /// Says for each object that it has no other fields. Otherwise the registry of Confluent takes a new field for a change
    /// of the type of one that was there before.
    fn close(schema: &mut serde_json::Value, alone: bool) {
        let serde_json::Value::Object(schema) = schema else {
            return;
        };
        // The fields of an object can be in several parts that all describe the same one.
        let parts = ["allOf", "anyOf", "oneOf"];
        let has_fields = schema.contains_key("properties");
        let split = has_fields && parts.iter().any(|p| schema.contains_key(*p));
        for (key, part) in schema.iter_mut() {
            use serde_json::Value::{Array, Object};
            match (&key[..], part) {
                ("properties" | "definitions" | "patternProperties", Object(all)) => {
                    all.values_mut().for_each(|s| close(s, true));
                }
                ("allOf" | "anyOf" | "oneOf", Array(all)) => {
                    all.iter_mut().for_each(|s| close(s, alone && !split));
                }
                ("items", Array(all)) => all.iter_mut().for_each(|s| close(s, true)),
                ("items" | "additionalProperties", s) => close(s, true),
                _ => {}
            }
        }
        if has_fields && alone && !split {
            schema.entry("additionalProperties").or_insert(false.into());
        }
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

    #[derive(Json, Serialize, Deserialize, schemars::JsonSchema)]
    struct Visit {
        page: String,
        #[serde(default)]
        seconds: u32,
        by: Option<Person>,
        #[serde(flatten)]
        how: How,
        tags: std::collections::BTreeMap<String, Vec<Person>>,
    }

    #[derive(Serialize, Deserialize, schemars::JsonSchema)]
    struct Person {
        name: String,
    }

    #[derive(Serialize, Deserialize, schemars::JsonSchema)]
    #[serde(tag = "how")]
    enum How {
        Phone { model: String },
        Desktop,
    }

    #[test]
    fn a_json_schema_comes_from_the_type() {
        assert_eq!(Click::json_schema(), None);
        let schema: serde_json::Value =
            serde_json::from_str(&Visit::json_schema().unwrap()).unwrap();
        assert_eq!(schema["$schema"], "http://json-schema.org/draft-07/schema#");
        // What may be missing does not have to be there.
        assert!(!schema["required"].to_string().contains("seconds"));
        assert!(!schema["required"].to_string().contains("by"));
        // The fields of `how` are described in another place, so this must not say that there are no others.
        assert_eq!(schema.get("additionalProperties"), None, "{schema:#}");
        assert!(
            !schema["oneOf"].to_string().contains("additionalProperties"),
            "{schema:#}"
        );
        assert_eq!(
            schema["definitions"]["Person"]["additionalProperties"],
            false
        );
        let tags = &schema["properties"]["tags"]["additionalProperties"];
        assert_eq!(tags["type"], "array", "{schema:#}");
    }

    #[test]
    fn an_id_of_a_schema_before_the_value_is_not_part_of_it() {
        fn read_record<V: Value>(bytes: &[u8]) -> Result<V> {
            V::read_topic(bytes, HeadersRef::default(), &Schemas::default())
        }
        let id = schema_registry::wire::prefix(7, &[0]);
        let point: Point = read_record(&[&id[..], &[8, 5]].concat()).unwrap();
        assert_eq!(point, Point { x: 5 });
        let click: Click = read_record(b"\0\0\0\0\x07{\"page\":\"/a\"}").unwrap();
        assert_eq!(click.page, "/a");
        // Here it could be the value itself.
        assert_eq!(read_record::<Vec<u8>>(&id).unwrap(), id);
        assert_eq!(
            read_record::<u64>(&[0, 0, 0, 0, 7, 0, 0, 1]).unwrap(),
            7 << 24 | 1
        );
        assert_eq!(read_record::<String>(&id).unwrap().as_bytes(), id);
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
