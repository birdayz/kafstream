//! Avro values (G-16 to G-20 in `docs/spec`).
//!
//! In a topic, an Avro value can only be read with the schema of whoever has written it. The registry has it. State and the
//! topics between the parts of an application are written in another format, with the names of the fields: then the type can
//! change without anybody having to know what it was.

use std::any::TypeId;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, bail};
use apache_avro::reader::datum::GenericDatumReader;
use apache_avro::writer::datum::GenericDatumWriter;
use apache_avro::{AvroSchema, Schema};
use bytes::{BufMut, BytesMut};
use kafka_client::records::HeadersRef;
use parking_lot::{Mutex, RwLock};
use schema_registry::SchemaRegistry;
use schema_registry::wire::{self, Id, VALUE_HEADER};
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::time::Instant;

use crate::Result;
use crate::world::Bug;

/// So long is a schema missing before the registry is asked again.
const ASK_AGAIN: Duration = Duration::from_secs(5);
/// So long can it take until all nodes of a registry have a new schema. Its first records can be faster.
const SPREADS: Duration = Duration::from_secs(5);
const ASK_SOON: Duration = Duration::from_millis(200);

/// The schema of a type. There are only as many as types, so they stay in memory for good.
pub struct Type {
    pub text: String,
    schema: &'static Schema,
    writer: GenericDatumWriter<'static>,
}

impl Type {
    pub fn of<T: AvroSchema>() -> Self {
        let name = std::any::type_name::<T>();
        let mut schema = serde_json::to_value(T::get_schema()).expect("a schema is JSON");
        add_defaults(&mut schema);
        let text = schema.to_string();
        let schema = Schema::parse_str(&text);
        let schema = &*Box::leak(Box::new(
            schema.unwrap_or_else(|e| panic!("the schema of {name}: {e}")),
        ));
        let writer = GenericDatumWriter::builder(schema).build();
        let writer = writer.unwrap_or_else(|e| panic!("the schema of {name}: {e}"));
        Type {
            text,
            schema,
            writer,
        }
    }

    /// Whether a value of one is the same bytes as a value of the other, and has the same names.
    pub fn same(&self, other: &str) -> bool {
        Schema::parse_str(other).is_ok_and(|s| s.canonical_form() == self.schema.canonical_form())
    }
}

/// An `Option` can be missing. Avro only knows that if its default is `null`, and otherwise it could not be added to a type
/// later.
fn add_defaults(schema: &mut serde_json::Value) {
    use serde_json::Value::{Array, Null, Object};
    match schema {
        Array(all) => all.iter_mut().for_each(add_defaults),
        Object(schema) => {
            if let Some(Array(fields)) = schema.get_mut("fields") {
                for field in fields.iter_mut().filter_map(|f| f.as_object_mut()) {
                    let optional = matches!(field.get("type"), Some(Array(all)) if all.first() == Some(&"null".into()));
                    if optional {
                        field.entry("default").or_insert(Null);
                    }
                    field.get_mut("type").into_iter().for_each(add_defaults);
                }
            }
            for part in ["type", "items", "values"] {
                schema.get_mut(part).into_iter().for_each(add_defaults);
            }
        }
        _ => {}
    }
}

/// Appends a value as it is in a topic.
pub fn write<T: Serialize>(of: &Type, value: &T, out: &mut BytesMut) {
    if let Err(e) = of.writer.write_ser(&mut out.writer(), value) {
        // The type and its schema come from the same place, so this is a mistake in the program.
        panic!(
            "a {} does not fit to its own Avro schema: {e}",
            std::any::type_name::<T>()
        );
    }
}

/// Appends a value as it is in state.
pub fn save<T: Serialize>(value: &T, out: &mut BytesMut) {
    rmp_serde::encode::write_named(&mut out.writer(), value)
        .expect("only fails if `Serialize` fails");
}

pub fn load<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    rmp_serde::from_slice(bytes)
        .with_context(|| format!("this is not a saved {}", std::any::type_name::<T>()))
}

/// Reads a value from a topic.
pub fn read<T: DeserializeOwned + 'static>(
    of: &'static Type,
    bytes: &[u8],
    headers: HeadersRef<'_>,
    schemas: &Schemas,
) -> Result<T> {
    let header = headers.get(VALUE_HEADER);
    let Some((id, value)) = wire::find(header, bytes) else {
        if schemas.own && header.is_none() {
            return read_own(of, bytes);
        }
        bail!(
            "this Avro value does not say which schema it has, neither in a header nor before the value"
        );
    };
    schemas.reader::<T>(of, id)?.read(value)
}

/// Reads what `write` has written.
pub fn read_own<T: DeserializeOwned>(of: &Type, bytes: &[u8]) -> Result<T> {
    Reader::new(of.schema, Vec::new(), of.schema)?.read(bytes)
}

struct Reader {
    /// The value has all fields, in the same order.
    same: bool,
    reader: GenericDatumReader<'static>,
}

impl Reader {
    fn new(
        theirs: &'static Schema,
        more: Vec<&'static Schema>,
        ours: &'static Schema,
    ) -> Result<Self> {
        let same = theirs.canonical_form() == ours.canonical_form();
        let reader =
            GenericDatumReader::builder(theirs).maybe_reader_schema((!same).then_some(ours));
        let reader = match more.is_empty() {
            true => reader.build()?,
            false => {
                let all = more.into_iter().chain([theirs]).collect();
                reader.writer_schemata(all)?.build()?
            }
        };
        Ok(Reader { same, reader })
    }

    fn read<T: DeserializeOwned>(&self, mut bytes: &[u8]) -> Result<T> {
        let name = || format!("this is not a {} in Avro", std::any::type_name::<T>());
        let value = match self.same {
            true => self.reader.read_deser(&mut bytes).with_context(name)?,
            false => {
                let value = self.reader.read_value(&mut bytes).with_context(name)?;
                apache_avro::from_value(&value).with_context(name)?
            }
        };
        // Otherwise it was written with another schema than it says.
        anyhow::ensure!(
            bytes.is_empty(),
            "{}: there are {} more bytes",
            name(),
            bytes.len()
        );
        Ok(value)
    }
}

/// A schema and those that it needs.
type Kept = &'static (Schema, Vec<Schema>);

/// Parses a schema, which then stays in memory for good. There are not many, and each of them is kept only once.
fn keep(schema: &str, references: &[String]) -> Result<Kept> {
    static KEPT: Mutex<BTreeMap<(String, Vec<String>), Kept>> = Mutex::new(BTreeMap::new());
    let mut kept = KEPT.lock();
    let key = (schema.to_string(), references.to_vec());
    if let Some(known) = kept.get(&key) {
        return Ok(known);
    }
    let new = Box::leak(Box::new(Schema::parse_str_with_list(schema, references)?));
    kept.insert(key, new);
    Ok(new)
}

enum Known {
    Schema(Kept),
    /// Why there is none, and when the registry was asked.
    Missing(String, Instant),
}

/// The schemas of those who write the topics that are read.
#[derive(Default)]
pub struct Schemas {
    registry: Option<SchemaRegistry>,
    /// Without an ID, it is our own. For tests.
    own: bool,
    known: RwLock<HashMap<Id, Known>>,
    readers: RwLock<HashMap<(Id, TypeId), Arc<Reader>>>,
}

impl Schemas {
    pub(crate) fn new(registry: Option<SchemaRegistry>) -> Self {
        Schemas {
            registry,
            ..Default::default()
        }
    }

    pub(crate) fn own() -> Self {
        Schemas {
            own: true,
            ..Default::default()
        }
    }

    /// Gets the schemas that are not known yet. An error means that the registry does not work. One that it does not have
    /// is a problem of the record.
    pub(crate) async fn load(
        &self,
        topic: &str,
        ids: BTreeSet<Id>,
        bug: Option<Bug>,
    ) -> Result<()> {
        let Some(registry) = &self.registry else {
            return Ok(());
        };
        // For each, whether to wait for it, and when the registry has first said that it does not have it.
        let mut left: Vec<(Id, bool, Option<Instant>)> = Vec::new();
        for id in ids {
            match self.known.read().get(&id) {
                Some(Known::Schema(..)) => {}
                Some(Known::Missing(_, at)) if at.elapsed() < ASK_AGAIN => {}
                // It has been given enough time before.
                Some(Known::Missing(..)) => left.push((id, false, None)),
                None => left.push((id, bug != Some(Bug::MissingAtOnce), None)),
            }
        }
        while !left.is_empty() {
            let mut later = Vec::new();
            for (id, waits, first) in left {
                let asked = Instant::now();
                let found = registry.find(topic, id).await;
                let ignored = found.is_err() && bug == Some(Bug::AwayIsMissing);
                let found = if ignored { None } else { found? };
                // Only answers count, and not the time without any: it once gave up right after the registry was back.
                let long_enough = first.is_some_and(|first| asked >= first + SPREADS);
                if found.is_none() && waits && !long_enough && !ignored {
                    later.push((id, waits, first.or(Some(Instant::now()))));
                    continue;
                }
                let missing = |why: String| Known::Missing(why, Instant::now());
                let found = match found {
                    None => missing(format!("the schema registry does not have the schema {id}")),
                    Some(s) if s.kind != "AVRO" => {
                        missing(format!("the schema {id} is {}, not Avro", s.kind))
                    }
                    Some(s) => match keep(&s.schema, &s.references) {
                        Err(e) => missing(format!("the schema {id} is not valid: {e:#}")),
                        Ok(schema) => Known::Schema(schema),
                    },
                };
                if let Known::Missing(why, _) = &found {
                    tracing::warn!("{topic}: {why}");
                }
                self.known.write().insert(id, found);
            }
            left = later;
            if !left.is_empty() {
                tokio::time::sleep(ASK_SOON).await;
            }
        }
        Ok(())
    }

    fn reader<T: 'static>(&self, of: &'static Type, id: Id) -> Result<Arc<Reader>> {
        let this = (id, TypeId::of::<T>());
        if let Some(r) = self.readers.read().get(&this) {
            return Ok(r.clone());
        }
        let reader = match self.known.read().get(&id) {
            Some(Known::Schema((theirs, more))) => {
                Reader::new(theirs, more.iter().collect(), of.schema)?
            }
            Some(Known::Missing(why, _)) => bail!("{why}"),
            None => bail!("the schema {id} has not been loaded"),
        };
        let reader = Arc::new(reader);
        self.readers.write().insert(this, reader.clone());
        Ok(reader)
    }

    #[cfg(test)]
    fn add(&self, id: Id, schema: &str, references: &[&str]) {
        let references: Vec<_> = references.iter().map(|r| r.to_string()).collect();
        let known = Known::Schema(keep(schema, &references).unwrap());
        self.known.write().insert(id, known);
    }
}

#[cfg(test)]
mod tests {
    use serde::Deserialize;

    use super::*;
    use crate::{Avro, Headers, Value};

    #[derive(Avro, AvroSchema, Serialize, Deserialize, Clone, Debug, PartialEq)]
    #[avro(namespace = "shop")]
    struct Order {
        id: String,
        cents: i64,
        note: Option<String>,
        lines: Vec<Line>,
        tags: HashMap<String, String>,
        state: State,
        weight: f64,
    }

    #[derive(AvroSchema, Serialize, Deserialize, Clone, Debug, PartialEq)]
    struct Line {
        item: String,
        pieces: i32,
        #[serde(with = "apache_avro::serde::bytes")]
        #[avro(with)]
        raw: Vec<u8>,
        gift: Option<Gift>,
    }

    #[derive(AvroSchema, Serialize, Deserialize, Clone, Debug, PartialEq)]
    struct Gift {
        to: String,
    }

    #[derive(AvroSchema, Serialize, Deserialize, Clone, Copy, Debug, PartialEq)]
    enum State {
        Open,
        Paid,
    }

    fn order() -> Order {
        let line = |gift| Line {
            item: "tea".into(),
            pieces: -2,
            raw: vec![0, 255],
            gift,
        };
        Order {
            id: "ä1".into(),
            cents: i64::MIN,
            note: None,
            lines: vec![line(None), line(Some(Gift { to: "ann".into() }))],
            tags: HashMap::from([("a".into(), "b".into())]),
            state: State::Paid,
            weight: f64::NEG_INFINITY,
        }
    }

    fn topic<T: Value>(value: &T) -> BytesMut {
        let mut out = BytesMut::new();
        value.write_topic(&mut out);
        out
    }

    #[test]
    fn values_come_back() {
        let order = order();
        let bytes = topic(&order);
        let own = Schemas::own();
        assert_eq!(
            Order::read_topic(&bytes, HeadersRef::default(), &own).unwrap(),
            order
        );
        let mut saved = BytesMut::new();
        order.write(&mut saved);
        assert_eq!(Order::read(&saved).unwrap(), order);
        // Numbers that JSON does not have.
        let odd = Order {
            weight: f64::NAN,
            ..order
        };
        saved.clear();
        odd.write(&mut saved);
        assert!(Order::read(&saved).unwrap().weight.is_nan());
    }

    fn with(id: &[u8]) -> Headers {
        let mut headers = Headers::new();
        headers.append(VALUE_HEADER, id);
        headers
    }

    #[test]
    fn a_value_is_read_with_the_schema_of_its_writer() {
        #[derive(Avro, AvroSchema, Serialize, Deserialize, Clone, Debug, PartialEq)]
        #[avro(namespace = "shop")]
        #[serde(rename = "Order")]
        struct Newer {
            // In another order, with a new field, without an old one, and with a wider type.
            cents: f64,
            by: Option<String>,
            #[avro(default = "7")]
            level: i32,
            id: String,
        }

        let theirs = r#"{"type": "record", "name": "Order", "namespace": "shop", "fields": [
            {"name": "id", "type": {"type": "string", "avro.java.string": "String"}}, {"name": "gone", "type": "other.Money"}, {"name": "cents", "type": "int"}]}"#;
        let money = r#"{"type": "record", "name": "Money", "namespace": "other", "fields": [{"name": "c", "type": "long"}]}"#;
        let schemas = Schemas::new(None);
        schemas.add(Id::Number(7), theirs, &[money]);
        schemas.add(Id::Guid([9; 16]), theirs, &[money]);
        // "a1", 5 and 21.
        let value = [4, b'a', b'1', 10, 42];
        let want = Newer {
            cents: 21.0,
            by: None,
            level: 7,
            id: "a1".into(),
        };
        let none = Headers::new();
        for (headers, bytes) in [
            (&none, [&wire::prefix(7, &[])[..], &value].concat()),
            (&none, [&wire::header([9; 16], &[])[..], &value].concat()),
            (&with(&wire::prefix(7, &[])), value.to_vec()),
            (&with(&wire::header([9; 16], &[])), value.to_vec()),
        ] {
            assert_eq!(
                Newer::read_topic(&bytes, headers.as_ref(), &schemas).unwrap(),
                want
            );
        }
        let error = |headers: &Headers, bytes: &[u8]| {
            format!(
                "{:#}",
                Newer::read_topic(bytes, headers.as_ref(), &schemas).unwrap_err()
            )
        };
        assert!(error(&none, &value).contains("which schema"));
        assert!(error(&with(b"?"), &value).contains("which schema"));
        assert!(error(&with(&wire::prefix(8, &[])), &value).contains("8"));
        // Cut off, and too long.
        assert!(error(&with(&wire::prefix(7, &[])), &value[..4]).contains("Newer"));
        assert!(
            error(&with(&wire::prefix(7, &[])), &[4, b'a', b'1', 10, 42, 0]).contains("more bytes")
        );
    }

    #[test]
    fn a_saved_value_can_get_new_fields() {
        #[derive(Avro, AvroSchema, Serialize, Deserialize, Debug, PartialEq)]
        struct Old {
            a: i32,
            b: String,
        }

        #[derive(Avro, AvroSchema, Serialize, Deserialize, Debug, PartialEq)]
        struct New {
            b: String,
            c: Option<i64>,
            #[serde(default)]
            d: bool,
        }

        let mut out = BytesMut::new();
        Old {
            a: 1,
            b: "x".into(),
        }
        .write(&mut out);
        assert_eq!(
            New::read(&out).unwrap(),
            New {
                b: "x".into(),
                c: None,
                d: false
            }
        );
    }

    /// A registry whose nodes learn of a schema one after the other, and that is away in between.
    struct Slow(Instant);

    impl schema_registry::Transport for Slow {
        fn send(
            &self,
            _: schema_registry::Request,
        ) -> futures::future::BoxFuture<'_, Result<schema_registry::Answer, String>> {
            let no = (404, r#"{"error_code": 40403, "message": ""}"#);
            let answer = match self.0.elapsed().as_millis() {
                ..1000 => Ok(no),
                1000..12_000 => Err("away".to_string()),
                12_000..12_500 => Ok(no),
                _ => Ok((200, r#"{"schema": "\"string\""}"#)),
            };
            let answer = answer.map(|(status, body)| schema_registry::Answer {
                status,
                body: body.into(),
            });
            Box::pin(async move { answer })
        }
    }

    #[tokio::test(start_paused = true)]
    async fn only_answers_say_that_a_schema_is_missing() {
        let id = Id::Number(7);
        let load = async |started: Instant| {
            let registry = SchemaRegistry::new("http://registry");
            let schemas = Schemas::new(Some(registry.transport(Arc::new(Slow(started)))));
            schemas.load("t", BTreeSet::from([id]), None).await.unwrap();
            matches!(schemas.known.read().get(&id), Some(Known::Schema(..)))
        };
        let started = Instant::now();
        assert!(load(started).await);
        // Right after it was back, one node still did not know it.
        assert!(started.elapsed() >= Duration::from_millis(12_500));
        // This one never gets it.
        struct Empty;
        impl schema_registry::Transport for Empty {
            fn send(
                &self,
                _: schema_registry::Request,
            ) -> futures::future::BoxFuture<'_, Result<schema_registry::Answer, String>>
            {
                let body = r#"{"error_code": 40403, "message": ""}"#.to_string();
                Box::pin(async { Ok(schema_registry::Answer { status: 404, body }) })
            }
        }
        let registry = SchemaRegistry::new("http://registry").transport(Arc::new(Empty));
        let schemas = Schemas::new(Some(registry));
        let started = Instant::now();
        schemas.load("t", BTreeSet::from([id]), None).await.unwrap();
        assert!(
            (5..7).contains(&started.elapsed().as_secs()),
            "{:?}",
            started.elapsed()
        );
        assert!(matches!(
            schemas.known.read().get(&id),
            Some(Known::Missing(..))
        ));
        // From then on, nobody waits for it any more.
        tokio::time::sleep(ASK_AGAIN).await;
        let started = Instant::now();
        schemas.load("t", BTreeSet::from([id]), None).await.unwrap();
        assert!(started.elapsed() < Duration::from_secs(1));
    }

    #[test]
    fn an_option_has_a_default() {
        let of = Order::avro_type().unwrap();
        let schema: serde_json::Value = serde_json::from_str(&of.text).unwrap();
        let field = |schema: &serde_json::Value, name: &str| {
            let all = schema["fields"].as_array().unwrap();
            all.iter().find(|f| f["name"] == name).unwrap().clone()
        };
        assert_eq!(
            field(&schema, "note").get("default"),
            Some(&serde_json::Value::Null)
        );
        assert_eq!(field(&schema, "id").get("default"), None);
        // Also deep inside.
        let line = &field(&schema, "lines")["type"]["items"];
        assert_eq!(
            field(line, "gift").get("default"),
            Some(&serde_json::Value::Null)
        );
        assert!(of.same(&of.text) && !of.same(r#""string""#) && !of.same("nonsense"));
        let mut described = schema.clone();
        described["doc"] = "What somebody buys".into();
        assert!(of.same(&described.to_string()));
    }
}
