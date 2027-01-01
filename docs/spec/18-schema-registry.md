# 18 Schema registry

Other tools, such as [kaf](https://github.com/birdayz/kaf), can only show a protobuf message if they know its
schema. A schema registry has the schemas of all topics, and each record says which one it has. This is for the
registries of Confluent and Redpanda, which have the same interface.

```rust
let config = Config {
    schema_registry: Some(SchemaRegistry::new("http://localhost:8081").context("staging")),
    ..Config::new("localhost:9092", "s3://bucket/state")
};
```

`Config::from_env` takes it from `SCHEMA_REGISTRY_URL`. Protobuf needs `Topology::descriptors`, JSON
`#[derive(JsonSchema)]` of the crate `schemars`, and Avro `#[derive(AvroSchema)]` of `apache-avro`. Nothing else
has to be done.

## How a record says which schema it has

| | Where | What |
|---|---|---|
| Header | `__value_schema_id` | `1`, a GUID of 16 bytes |
| Prefix | before the value | `0`, a number of 4 bytes |

For protobuf, the position of the message in its file follows. The header is new (Confluent Platform 8, Redpanda
26). Its value stays as it is, so whoever knows nothing about registries can read it. And a GUID is the same in
all contexts, while a number means something else in each of them: `kaf` finds the schema of a header in any
context, but not that of a prefix.

## Reading

**G-1** (done) **A value can be read with a header, with a prefix, or without anything**, also without a
registry. This is certain for protobuf and JSON: no message begins with the byte 0 or 1, because no field has
the number 0, and neither does JSON. For text, bytes and numbers these bytes can be part of the value, so
nothing is taken away.
Checked by `wire.rs::ids_before_a_value_are_found`, `wire.rs::anything_else_stays_as_it_is`,
`value.rs::an_id_of_a_schema_before_the_value_is_not_part_of_it`,
`schemas.rs::an_id_before_the_value_is_read_over`.

**G-2** (done) **An ID stays with the value that it is about.** Headers of the input go to the output (A-11),
but this one only if nobody has changed the value. After `repartition_by`, a record has no `__key_schema_id` any more.
Whoever writes `Vec<u8>` or `Bytes` says what they are, so there it stays.
Checked by `schemas.rs::an_id_stays_with_the_value_that_it_is_about`,
`sim.rs::an_id_that_stays_with_another_value_is_found`.

*Why it is a rule:* before that, all headers were copied. So the output had the schema of the input, and tools
showed wrong values.

**G-3** (done) Dead letters keep the value and headers as they were, with the prefix.
Checked by `schemas.rs::dead_letters_stay_as_they_were`.

## Writing

**G-4** (done) **When the application starts, all schemas are registered**, before it creates topics or
processes anything. The subject is `<topic>-value`. If a schema does not fit to the ones before, the application
ends with the reason. While it runs, it does not need the registry. If the registry cannot be reached at the
start, it is asked again for 30 seconds.
Checked by `client.rs::a_schema_is_registered_once`, `client.rs::a_registry_that_restarts_is_asked_again`,
`client.rs::problems_say_what_to_do`, `registries.rs::types_can_change`.

**G-5** (done) **Who has the same schema gets the same version.** First the registry is asked for ours, so
nothing is written if it is there: this also works with a login that can only read. Then we compare with the
versions that are there, because others write the same in another way: a `.proto` file has comments and short
names, and ours comes from the descriptor. What counts is the names, numbers and types. So instances can start
at the same time, and old ones go on during an update.
Checked by `registries.rs::a_protobuf_schema_gets_one_version`,
`registries.rs::many_can_start_at_the_same_time`, `registries.rs::a_schema_of_ci_is_found`,
`client.rs::an_older_application_finds_its_own_version`,
`proto.rs::the_schema_of_somebody_else_can_be_the_same`.

**G-6** (done) `lookup_only()` never registers. A schema that is missing ends the application, and the error has
its text. `Topology::register_schemas` registers all of them, for CI.
Checked by `client.rs::an_application_that_may_only_look_never_writes`.

**G-7** (done) **Where the ID goes** is `SchemaId::Header` by default, for all topics with
`SchemaRegistry::schema_id` and for one with `.to(topic).schema_id(..)`. `Prefix` is for old consumers and
registries, `None` registers nothing. With a prefix, a header of the input is removed, because readers look at
it first. A deletion has no ID. Topics that are only for the application itself, such as those of `repartition_by`, have
none either.
Checked by `schemas.rs::a_record_has_one_id_and_keeps_its_other_headers`,
`schemas.rs::what_cannot_be_registered_says_why`, `client.rs::an_old_registry_only_knows_numbers`.

*Why no other place on its own:* if a registry has no GUIDs, we could silently use the prefix. But then the
bytes of a topic would depend on the version of the registry. It is an error that says what to do.

**G-8** (done) **Contexts.** `context("staging")` keeps all subjects in `:.staging:`, also those of imports. So
environments can share a registry.
Checked by `client.rs::contexts`, `client.rs::imports_are_schemas_of_their_own`,
`registries.rs::a_protobuf_schema_gets_one_version`.

**G-9** (done) **Logins** are a user and password, also in the URL, or a token. None of that gets into a log or
error. The client does not follow redirects, which would give them to somebody else.
Checked by `client.rs::settings_from_the_environment`, `client.rs::passwords_do_not_get_into_logs`.

## Protobuf

**G-10** (done) **We send the text of a `.proto` file**, written from the descriptor. Each import is a schema of
its own under its name, as with the client for Java. Imports that are only for options are left out, as are
options that do not change the bytes, and services. What we cannot write (`group`, editions) is sent as a
descriptor.
Checked by `proto.rs::a_file_survives_as_text`, `proto.rs::also_an_old_one`,
`proto.rs::what_we_cannot_write_is_sent_as_it_is`, `proto.rs::imports_that_are_only_for_options_are_not_needed`,
`proto.rs::missing_descriptors_are_named`.

*Why not the descriptor itself:* both registries take it. But they store something else than for the text, so
the same message would have two versions, and somebody who may only look would not find the one of CI. Confluent
also takes maps apart.

**G-11** (done) **Nested messages are written before the fields.** The ID contains the position of the message
in its file. Some readers count the entries of maps, which are messages too, and others do not. In this order,
the entries come last, and all of them agree.
Checked by `proto.rs::messages_are_found_by_name`, `registries.rs::a_protobuf_schema_gets_one_version`.

## JSON

**G-12** (done) **The JSON schema comes from the type**, with `#[derive(schemars::JsonSchema)]`. A field with
`Option` or `#[serde(default)]` can be missing, so it can be added later. Objects have no other fields.
Checked by `value.rs::a_json_schema_comes_from_the_type`, `registries.rs::json_gets_new_fields`.

*Why no other fields:* otherwise the registry of Confluent does not accept a new field later. It says that
somebody could have written another type there before. Its client for Java does the same.

## Avro

```rust
#[derive(kafstream::Avro, apache_avro::AvroSchema, Serialize, Deserialize)]
struct Sale { shop: String, cents: i64, note: Option<String> }
```

**G-16** (done) **An Avro value is read with the schema of its writer**, which the registry has, and then
becomes the type of the application. So a writer can have fields that we do not know, others in another order,
and numbers that are smaller. Fields that it does not have get their default. The ID can be in the header or
before the value. Schemas can refer to others.
Checked by `avro.rs::a_value_is_read_with_the_schema_of_its_writer`,
`registry_app.rs::writers_can_have_other_schemas`, `wire.rs::the_schema_of_a_record_is_found`,
`client.rs::a_schema_is_found_with_what_it_needs`, `registries.rs::avro_can_be_registered_and_found`,
`registries.rs::a_schema_comes_with_its_references`.

**G-17** (done) **State and internal topics have another format**: MessagePack with the names of the fields. A
type can get a new field with `Option` or `#[serde(default)]`, as with JSON, and what was saved before can still
be read.
Checked by `avro.rs::a_saved_value_can_get_new_fields`, `avro.rs::values_come_back`,
`schemas.rs::avro_goes_through_all_kinds_of_steps`.

*Why not Avro:* a value would need the schema that it was saved with, and we would have to keep all of them for
as long as there is a value with it. *Why not JSON:* it has no way to write bytes, `NaN` and infinity.

**G-18** (done) **The schemas of a chunk are there before its first record is processed**, and are asked for
only once. A schema that the registry does not have, a value without an ID and one that does not fit are errors
of the record (A-20), so they can go to the dead letters. If the registry is away and a new ID comes, the task
tries again until it is back. IDs that are known need no registry.
Checked by `registry_app.rs::writers_can_have_other_schemas`,
`client.rs::a_registry_that_restarts_is_asked_again`,
`sim.rs::a_registry_that_is_away_and_counts_as_empty_is_found`, `sim.rs::output_is_correct_after_any_faults`.

**G-22** (done) **A schema only counts as missing after 5 seconds.** A registry can have several nodes. A writer
registers a schema on one of them, and its first record can be faster than the way of the schema to the others.
So we ask again until one of them has it. The same is true for the schemas that it refers to. The 5 seconds are
between two answers that it is not there. Time without an answer does not count.
Checked by `sim.rs::a_schema_that_is_not_everywhere_yet_and_counts_as_missing_is_found`,
`avro.rs::only_answers_say_that_a_schema_is_missing`.

*Why it is a rule:* these records were dead letters at first, although nothing was wrong with them. The
simulation has found this. *What it costs:* the partition of a record with an ID that nobody has registered
waits 5 seconds, once for each ID.

**G-19** (done) **Avro without a registry is an error at the start**, for topics that are read and for those
that are written. `SchemaId::None` allows to write without, if the readers have the schema from somewhere else.
Checked by `schemas.rs::avro_needs_a_registry`.

**G-20** (done) An `Option` has the default `null` in the schema. The crate `apache-avro` does not say that by
itself, and then the field could not be added to a type later.
Checked by `avro.rs::an_option_has_a_default`.

A number as an ID (instead of a GUID) means something in one context only. If writers use another one than we
do, their number can belong to another schema in ours. Nobody can notice that, so both have to use the same one.

What a type does not have is lost when a record is only passed on: it is written again with our schema. Avro has
no unsigned numbers, so `u64` becomes 8 bytes that other languages do not take for a number. Better use `i64`.

## What is not there

**G-13** (planned) Schemas for keys. Keys are text, numbers or our own encoding (A-6), which no registry knows.
A key that has a schema, such as Avro, can be read as `Vec<u8>`.

**G-14** (planned) Several types in one topic, with a subject for each. Today a topic has one type, and one
schema.

**G-15** (planned) Checking the ID of protobuf that is read. A message of another type can often be read without
an error, and gives wrong values. The schemas are loaded for Avro already, so this is only a comparison.

**G-21** (planned) Avro types from `.avsc` files instead of the other way around.

## Tried with

`dev/schema-registry.sh` runs `registries.rs` and `registry_app.rs` with Redpanda 26.3.2 and Confluent 8.1.0. On
2026-12-27, an application has also read 3,000 orders of the client for Python, a third of them with a prefix, a
third with a header and a third without. The same client and `kaf` 1.1.0-rc.2 have read the output, in the
default context and in another one. The header costs no CPU time that can be measured.
