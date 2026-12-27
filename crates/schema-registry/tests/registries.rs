//! Against real registries: `dev/schema-registry.sh` starts those of Redpanda and Confluent and runs this with each.

use std::path::{Path, PathBuf};

use prost::Message;
use schema_registry::wire::Id;
use schema_registry::{Error, ProtoSchemas, Registered, Schema, SchemaId, SchemaRegistry};
use serde_json::{Value, json};

const SHOP: &str = r#"
    syntax = "proto3";
    package shop;
    import "common/money.proto";
    import "google/protobuf/timestamp.proto";
    // The one who buys.
    message Zebra {
        map<string, int32> counts = 2;
        message Inner { string x = 1; }
        string first_name = 1;
        reserved 5, 7 to 9;
    }
    message Alpha {
        optional int64 b = 1;
        oneof kind { string s = 2; Zebra z = 3; }
        common.Money total = 4 [deprecated = true];
        repeated google.protobuf.Timestamp at = 6;
        Color color = 7;
    }
    enum Color { RED = 0; BLUE = 1; }
"#;
const MONEY: &str = r#"syntax = "proto3"; package common; message Money { int64 cents = 1; }"#;

struct Test {
    url: String,
    /// Makes names different from those of other tests and runs.
    run: String,
    http: reqwest::Client,
}

impl Test {
    fn new(name: &str) -> Self {
        let url = std::env::var("SCHEMA_REGISTRY_URL").expect("SCHEMA_REGISTRY_URL is not set");
        let nanos = std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos();
        let run = format!("{name}-{nanos}");
        Test {
            url,
            run,
            http: reqwest::Client::new(),
        }
    }

    /// In a context of its own, because imports have the same subject for everybody.
    fn registry(&self) -> SchemaRegistry {
        SchemaRegistry::new(&self.url).context(&self.run)
    }

    fn protos(&self, files: &[(&str, &str)]) -> ProtoSchemas {
        let dir: PathBuf = std::env::temp_dir().join(&self.run);
        for (name, text) in files {
            let path = dir.join(name);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, text).unwrap();
        }
        let files = protox::compile([Path::new(files[0].0)], [&dir]).unwrap();
        ProtoSchemas::new(&files.encode_to_vec()).unwrap()
    }

    async fn answer(&self, request: reqwest::RequestBuilder) -> Value {
        let r = request.send().await.unwrap();
        let (status, text) = (r.status(), r.text().await.unwrap());
        assert!(status.is_success(), "{status}: {text}");
        serde_json::from_str(&text).unwrap()
    }

    async fn post(&self, subject: &str, body: Value) -> Value {
        let subject = format!(":.{}:{subject}", self.run)
            .replace(':', "%3A")
            .replace('/', "%2F");
        let url = format!("{}/subjects/{subject}/versions", self.url);
        let r = self.http.post(url).body(body.to_string());
        self.answer(r.header("Content-Type", "application/vnd.schemaregistry.v1+json"))
            .await
    }

    /// What a reader finds with the ID in the header.
    async fn by_guid(&self, r: &Registered) -> String {
        let hex: String = r.guid.unwrap().iter().map(|b| format!("{b:02x}")).collect();
        let guid = [
            &hex[..8],
            &hex[8..12],
            &hex[12..16],
            &hex[16..20],
            &hex[20..],
        ]
        .join("-");
        let found = self
            .answer(self.http.get(format!("{}/schemas/guids/{guid}", self.url)))
            .await;
        found["schema"].as_str().unwrap().to_string()
    }
}

#[tokio::test]
#[ignore = "needs a registry"]
async fn a_protobuf_schema_gets_one_version() {
    let test = Test::new("proto");
    let protos = test.protos(&[("shop.proto", SHOP), ("common/money.proto", MONEY)]);
    let schema = |message| Schema::Protobuf(&protos, message);
    let (registry, only) = (test.registry(), test.registry().lookup_only());
    let first = registry
        .register("orders", schema("shop.Alpha"))
        .await
        .unwrap();
    assert_eq!((first.version, &first.message[..]), (1, &[1][..]));
    assert_eq!(first.mark(SchemaId::Header).unwrap().len(), 19);
    let text = test.by_guid(&first).await;
    assert!(
        text.contains("message Alpha") && text.contains("map<string, int32> counts"),
        "{text}"
    );
    // Everybody else only finds it, also at the same time.
    let all = tokio::join!(
        registry.register("orders", schema("shop.Alpha")),
        registry.register("orders", schema("shop.Alpha")),
        only.register("orders", schema("shop.Alpha"))
    );
    for r in [all.0, all.1, all.2] {
        assert_eq!(r.unwrap(), first);
    }
    // Other messages of the same file have the same schema.
    for (message, path) in [("shop.Zebra", &[0][..]), ("shop.Zebra.Inner", &[0, 0])] {
        let other = registry.register("orders", schema(message)).await.unwrap();
        assert_eq!(
            (other.id, other.version, &other.message[..]),
            (first.id, 1, path)
        );
    }
}

#[tokio::test]
#[ignore = "needs a registry"]
async fn many_can_start_at_the_same_time() {
    let test = Test::new("race");
    let protos = test.protos(&[("shop.proto", SHOP), ("common/money.proto", MONEY)]);
    let registry = test.registry();
    let one = || registry.register("orders", Schema::Protobuf(&protos, "shop.Alpha"));
    let all = futures::future::join_all((0..10).map(|_| one())).await;
    let all: Vec<_> = all.into_iter().map(Result::unwrap).collect();
    assert!(
        all.iter().all(|r| *r == all[0] && r.version == 1),
        "{all:?}"
    );
}

#[tokio::test]
#[ignore = "needs a registry"]
async fn a_schema_of_ci_is_found() {
    let test = Test::new("ci");
    // With comments, short names, and as the file is.
    test.post(
        "common/money.proto",
        json!({"schemaType": "PROTOBUF", "schema": MONEY}),
    )
    .await;
    let subject = format!(":.{}:common/money.proto", test.run);
    let import = json!([{"name": "common/money.proto", "subject": subject, "version": 1}]);
    let body = |text| json!({"schemaType": "PROTOBUF", "schema": text, "references": import});
    let theirs = test.post("orders-value", body(SHOP)).await;
    let protos = test.protos(&[("shop.proto", SHOP), ("common/money.proto", MONEY)]);
    let schema = Schema::Protobuf(&protos, "shop.Alpha");
    let only = test.registry().lookup_only();
    let ours = only.register("orders", schema).await.unwrap();
    assert_eq!(
        (json!(ours.id), ours.version, &ours.message[..]),
        (theirs["id"].clone(), 1, &[1][..])
    );
    assert!(ours.guid.is_some());
    // Also if there is a newer one by now.
    test.post(
        "orders-value",
        body(&SHOP.replace("BLUE = 1;", "BLUE = 1; GREEN = 2;")),
    )
    .await;
    assert_eq!(only.register("orders", schema).await.unwrap(), ours);
    let error = only.register("other", schema).await.unwrap_err();
    assert!(matches!(error, Error::NotRegistered { .. }), "{error}");
}

#[tokio::test]
#[ignore = "needs a registry"]
async fn types_can_change() {
    let test = Test::new("change");
    let registry = test.registry();
    let old = test.protos(&[("shop.proto", SHOP), ("common/money.proto", MONEY)]);
    let first = registry
        .register("orders", Schema::Protobuf(&old, "shop.Alpha"))
        .await
        .unwrap();
    let text = SHOP.replace("Color color = 7;", "Color color = 7; string note = 8;");
    let money = MONEY.replace("cents = 1;", "cents = 1; string currency = 2;");
    let new = test.protos(&[("shop.proto", &text), ("common/money.proto", &money)]);
    let second = registry
        .register("orders", Schema::Protobuf(&new, "shop.Alpha"))
        .await
        .unwrap();
    assert_eq!(second.version, 2);
    assert_ne!(second.guid, first.guid);
    // An instance that is not updated yet goes on with its own.
    assert_eq!(
        registry
            .register("orders", Schema::Protobuf(&old, "shop.Alpha"))
            .await
            .unwrap(),
        first
    );
    let text = SHOP.replace("optional int64 b", "optional string b");
    let wrong = test.protos(&[("shop.proto", &text), ("common/money.proto", MONEY)]);
    let error = registry
        .register("orders", Schema::Protobuf(&wrong, "shop.Alpha"))
        .await
        .unwrap_err();
    assert!(matches!(error, Error::Incompatible { .. }), "{error}");
}

#[tokio::test]
#[ignore = "needs a registry"]
async fn json_gets_new_fields() {
    let test = Test::new("json");
    let registry = test.registry();
    let of = |more: Option<Value>| {
        let mut schema = json!({"$schema": "http://json-schema.org/draft-07/schema#", "title": "T", "type": "object",
            "properties": {"a": {"type": "string"}}, "required": ["a"], "additionalProperties": false});
        if let Some(more) = more {
            schema["properties"]["b"] = more;
        }
        schema.to_string()
    };
    let (old, new) = (of(None), of(Some(json!({"type": ["string", "null"]}))));
    let first = registry
        .register("clicks", Schema::Json(&old))
        .await
        .unwrap();
    assert_eq!(first.version, 1);
    assert_eq!(
        registry
            .register("clicks", Schema::Json(&new))
            .await
            .unwrap()
            .version,
        2
    );
    assert_eq!(
        registry
            .register("clicks", Schema::Json(&old))
            .await
            .unwrap(),
        first
    );
    let stored: Value = serde_json::from_str(&test.by_guid(&first).await).unwrap();
    assert_eq!(stored, serde_json::from_str::<Value>(&old).unwrap());
    assert_eq!(first.mark(SchemaId::Header).unwrap().len(), 17);
}

#[tokio::test]
#[ignore = "needs a registry"]
async fn avro_can_be_registered_and_found() {
    let test = Test::new("avro");
    let registry = test.registry();
    let avro = |more: &str| {
        format!(
            r#"{{"type":"record","name":"T","namespace":"n","fields":[{{"name":"a","type":"string"}}{more}]}}"#
        )
    };
    let (old, new) = (
        avro(""),
        avro(r#",{"name":"b","type":["null","long"],"default":null}"#),
    );
    let different = |_: &str| false;
    let first = registry
        .register("sales", Schema::Avro(&old, &different))
        .await
        .unwrap();
    assert_eq!((first.version, first.message.len()), (1, 0));
    assert_eq!(
        registry
            .register("sales", Schema::Avro(&new, &different))
            .await
            .unwrap()
            .version,
        2
    );
    let error = registry
        .register(
            "sales",
            Schema::Avro(&avro(r#",{"name":"c","type":"long"}"#), &different),
        )
        .await;
    assert!(
        matches!(error, Err(Error::Incompatible { .. })),
        "{error:?}"
    );
    // With both kinds of IDs. The number alone means something else in every context.
    for id in [Id::Number(first.id), Id::Guid(first.guid.unwrap())] {
        let found = registry.find("sales", id).await.unwrap().unwrap();
        assert_eq!((&found.kind[..], found.references.len()), ("AVRO", 0));
        let same = |a: &str, b: &str| {
            serde_json::from_str::<Value>(a).unwrap() == serde_json::from_str::<Value>(b).unwrap()
        };
        assert!(same(&found.schema, &old), "{}", found.schema);
    }
    assert_eq!(
        registry.find("sales", Id::Number(1_000_000)).await.unwrap(),
        None
    );
    assert_eq!(
        registry.find("sales", Id::Guid([7; 16])).await.unwrap(),
        None
    );
}

#[tokio::test]
#[ignore = "needs a registry"]
async fn a_schema_comes_with_its_references() {
    let test = Test::new("references");
    let to = |name: &str| json!({"name": name, "subject": format!(":.{}:{name}", test.run), "version": 1});
    let record = |name: &str, of: &str| {
        json!({"type": "record", "name": name, "fields": [{"name": "x", "type": of}]}).to_string()
    };
    test.post("Leaf", json!({"schema": record("Leaf", "long")}))
        .await;
    test.post(
        "Middle",
        json!({"schema": record("Middle", "Leaf"), "references": [to("Leaf")]}),
    )
    .await;
    let top = test
        .post(
            "t-value",
            json!({"schema": record("Top", "Middle"), "references": [to("Middle")]}),
        )
        .await;
    let id = Id::Number(top["id"].as_i64().unwrap() as i32);
    let found = test.registry().find("t", id).await.unwrap().unwrap();
    assert!(found.schema.contains("Top"));
    assert_eq!(found.references.len(), 2);
    assert!(
        found.references[0].contains("long") && found.references[1].contains("Middle"),
        "{found:?}"
    );
}
