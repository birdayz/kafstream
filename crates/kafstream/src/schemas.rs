//! Registers the schemas of the topics that are written, and marks records with them (G-4 to G-7 in `docs/spec`).

use std::collections::BTreeMap;
use std::sync::Arc;

use anyhow::{Context, bail, ensure};
use bytes::BytesMut;
use kafka_client::records::HeadersRef;
use schema_registry::wire::VALUE_HEADER;
use schema_registry::{ProtoSchemas, Schema, SchemaId, SchemaRegistry};

use crate::avro::Type;
use crate::{Headers, Result, ValueSchema};

/// The type of a topic, as the topology knows it.
#[derive(Clone)]
pub(crate) struct TopicSchema {
    pub topic: String,
    pub value: ValueSchema,
    pub json: Option<String>,
    pub avro: Option<&'static Type>,
    /// Where the ID goes, if somebody has said it.
    pub place: Option<SchemaId>,
}

/// What the records of a topic get, so that others find out which schema they have.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Mark {
    /// The value of the header, and all headers of a record that has no others.
    Header(Vec<u8>, Headers),
    Prefix(Vec<u8>),
}

impl Mark {
    pub fn new(place: SchemaId, bytes: Vec<u8>) -> Self {
        match place {
            SchemaId::Prefix => Mark::Prefix(bytes),
            _ => {
                let mut headers = Headers::new();
                headers.append(VALUE_HEADER, &bytes);
                Mark::Header(bytes, headers)
            }
        }
    }

    /// Calls `push` with the value and headers of a record as they have to be in the topic.
    pub fn apply(
        &self,
        value: &[u8],
        headers: HeadersRef<'_>,
        scratch: &mut BytesMut,
        push: impl FnOnce(&[u8], HeadersRef<'_>),
    ) {
        match self {
            Mark::Header(_, alone) if headers.is_empty() => push(value, alone.as_ref()),
            Mark::Header(id, _) => {
                let mut headers = Headers::from(headers);
                headers.insert(VALUE_HEADER, id);
                push(value, headers.as_ref());
            }
            Mark::Prefix(id) => {
                scratch.clear();
                scratch.extend_from_slice(id);
                scratch.extend_from_slice(value);
                // Readers look at the header first.
                let clean = headers.get(VALUE_HEADER).map(|_| {
                    let mut headers = Headers::from(headers);
                    headers.remove(VALUE_HEADER);
                    headers
                });
                push(scratch, clean.as_ref().map_or(headers, Headers::as_ref));
            }
        }
    }
}

pub(crate) type Marks = BTreeMap<String, Arc<Mark>>;

/// Makes sure that the registry has all schemas. Before anything is written, so that an application whose schema does not
/// fit does not even start.
pub(crate) async fn register(
    registry: Option<&SchemaRegistry>,
    descriptors: &[u8],
    topics: Vec<TopicSchema>,
) -> Result<Marks> {
    let mut wanted: BTreeMap<String, TopicSchema> = BTreeMap::new();
    for t in topics {
        let Some(first) = wanted.get_mut(&t.topic) else {
            wanted.insert(t.topic.clone(), t);
            continue;
        };
        ensure!(
            first.place.is_none() || t.place.is_none() || first.place == t.place,
            "the topic {} has two different places for its schema ID",
            t.topic
        );
        first.place = first.place.or(t.place);
        ensure!(
            first.value == t.value || registry.is_none() || first.place == Some(SchemaId::None),
            "{} is written with values of {} and {}, and can only have one schema. Use one type for both, or \
             `.schema_id(SchemaId::None)`",
            t.topic,
            first.value,
            t.value
        );
    }
    let mut protos = None;
    let mut marks = Marks::new();
    for (topic, t) in wanted {
        let Some(registry) = registry else {
            ensure!(
                t.place.is_none_or(|p| p == SchemaId::None),
                "the topic {topic} has a schema ID, but there is no `Config::schema_registry`"
            );
            ensure!(
                t.avro.is_none() || t.place.is_some(),
                "{} in the topic {topic} can only be read with its schema, and there is no `Config::schema_registry`. If all \
                 readers have it from somewhere else, say `.schema_id(SchemaId::None)`",
                t.value
            );
            continue;
        };
        let place = t.place.unwrap_or(registry.default_schema_id());
        if place == SchemaId::None {
            continue;
        }
        let registered = match (&t.value, &t.json) {
            (ValueSchema::Proto(message), _) => {
                let protos = match &protos {
                    Some(p) => p,
                    None => &*protos.insert(ProtoSchemas::new(descriptors)?),
                };
                let schema = Schema::Protobuf(protos, message);
                registry.register(&topic, schema).await.map_err(|e| match e {
                    schema_registry::Error::Proto(e) => anyhow::anyhow!(
                        "{e}. The schema registry needs them: let `prost_build` write a `file_descriptor_set_path`, and \
                         give that to `Topology::descriptors`"
                    ),
                    e => e.into(),
                })
            }
            (ValueSchema::Avro(_), _) => {
                let of = t.avro.expect("that is what makes it Avro");
                let same = |stored: &str| of.same(stored);
                let schema = Schema::Avro(&of.text, &same);
                registry.register(&topic, schema).await.map_err(Into::into)
            }
            (ValueSchema::Json(_), Some(schema)) => registry
                .register(&topic, Schema::Json(schema))
                .await
                .map_err(Into::into),
            (ValueSchema::Json(name), None) => bail!(
                "{name}, in the topic {topic}, has no JSON schema for the schema registry. Add `#[derive(schemars::JsonSchema)]`, \
                 or say `.schema_id(SchemaId::None)` where the topic is written"
            ),
            // Text and numbers are not more than that.
            (_, _) => {
                ensure!(
                    t.place.is_none(),
                    "the values of {topic} are {}, and have no schema that could have an ID",
                    t.value
                );
                continue;
            }
        };
        let registered = registered.with_context(|| format!("the schema of the topic {topic}"))?;
        let mark = Mark::new(place, registered.mark(place)?);
        tracing::info!(
            "{topic}: its schema is version {} of {}",
            registered.version,
            registered.subject
        );
        marks.insert(topic, Arc::new(mark));
    }
    Ok(marks)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn apply(mark: &Mark, headers: &Headers) -> (Vec<u8>, Vec<(String, Vec<u8>)>) {
        let mut out = None;
        mark.apply(b"value", headers.as_ref(), &mut BytesMut::new(), |v, h| {
            out = Some((
                v.to_vec(),
                h.iter().map(|(n, v)| (n.to_string(), v.to_vec())).collect(),
            ));
        });
        out.unwrap()
    }

    #[test]
    fn a_record_has_one_id_and_keeps_its_other_headers() {
        let mut old = Headers::new();
        old.append("trace", "x");
        old.append(VALUE_HEADER, "wrong");
        old.append(VALUE_HEADER, "also wrong");
        let trace = ("trace".to_string(), b"x".to_vec());
        let header = Mark::new(SchemaId::Header, b"id".to_vec());
        let id = (VALUE_HEADER.to_string(), b"id".to_vec());
        assert_eq!(
            apply(&header, &Headers::new()),
            (b"value".to_vec(), vec![id.clone()])
        );
        assert_eq!(
            apply(&header, &old),
            (b"value".to_vec(), vec![trace.clone(), id])
        );
        let prefix = Mark::new(SchemaId::Prefix, b"id".to_vec());
        assert_eq!(
            apply(&prefix, &Headers::new()),
            (b"idvalue".to_vec(), vec![])
        );
        assert_eq!(apply(&prefix, &old), (b"idvalue".to_vec(), vec![trace]));
    }
}
