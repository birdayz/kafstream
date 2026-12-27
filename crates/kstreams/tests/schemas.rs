//! IDs of schemas in records (G-1 to G-7 in `docs/spec`).

use kstreams::testing::TestDriver;
use kstreams::{Headers, Json, OnError, Record, SchemaRegistry, Topic, Topology};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Json, JsonSchema, Serialize, Deserialize, Clone, Debug, PartialEq)]
struct Click {
    page: String,
}

const ID: &str = "__value_schema_id";
const KEY_ID: &str = "__key_schema_id";

const IN: Topic<String, Click> = Topic::new("in");
const OUT: Topic<String, Click> = Topic::new("out");
const BYTES: Topic<String, Vec<u8>> = Topic::new("bytes");
const RAW: Topic<String, Vec<u8>> = Topic::new("in");

fn record(headers: &[(&str, &str)], value: &str) -> Record<String, Vec<u8>> {
    let mut r = Record::new("k".to_string(), value.as_bytes());
    for (name, value) in headers {
        r.headers.append(name, value);
    }
    r
}

fn names(headers: &Headers) -> Vec<String> {
    headers.iter().map(|h| h.0.to_string()).collect()
}

#[test]
fn an_id_stays_with_the_value_that_it_is_about() {
    let t = Topology::new("app");
    let clicks = t.stream(IN);
    clicks
        .clone()
        .filter(|_| true)
        .to(Topic::<String, Click>::new("same"));
    clicks
        .clone()
        .map(|c| Click { page: c.page + "!" })
        .to(Topic::<String, Click>::new("changed"));
    clicks.clone().map(|c| c.page.into_bytes()).to(BYTES);
    clicks.key_by("page", |c| c.page.clone()).to(OUT);
    let mut app = TestDriver::new(t);
    app.send_record(
        RAW,
        record(&[("a", "1"), (ID, "x"), (KEY_ID, "y")], r#"{"page":"/"}"#),
    );
    let mut headers =
        |topic| names(&app.received_records(Topic::<String, Vec<u8>>::new(topic))[0].headers);
    assert_eq!(headers("same"), ["a", ID, KEY_ID]);
    assert_eq!(headers("changed"), ["a", KEY_ID]);
    // Whoever writes bytes says what they are.
    assert_eq!(headers("bytes"), ["a", ID, KEY_ID]);
    // The key is another one, and the value is not.
    assert_eq!(headers("out"), ["a", ID]);
}

#[test]
fn an_id_before_the_value_is_read_over() {
    let t = Topology::new("app");
    t.stream(IN).filter(|c| !c.page.is_empty()).to(OUT);
    t.table("last", IN).to(Topic::<String, Click>::new("table"));
    let mut app = TestDriver::new(t);
    for id in ["", "\0\0\0\0\x07", "\x01abcdefghijklmnop"] {
        app.send_record(RAW, record(&[], &format!("{id}{{\"page\":\"/\"}}")));
        // Without it, also where nobody has changed the value: here is no registry that it could be from.
        let out = app.received(Topic::<String, Vec<u8>>::new("out"));
        assert_eq!(out, [("k".to_string(), br#"{"page":"/"}"#.to_vec())]);
        assert_eq!(
            app.state(kstreams::Store::<String, Click>::new("last"), "k")
                .unwrap()
                .page,
            "/"
        );
    }
}

/// Whoever looks at them needs what was really there.
#[test]
fn dead_letters_stay_as_they_were() {
    let t = Topology::new("app");
    t.on_error(OnError::DeadLetters("dead".into()));
    t.stream(IN).map(|c| c).to(OUT);
    let mut app = TestDriver::new(t);
    app.send_record(RAW, record(&[(ID, "x")], "\0\0\0\0\x07not json"));
    let dead = app.received_records(Topic::<String, Vec<u8>>::new("dead"));
    assert_eq!(dead[0].value, b"\0\0\0\0\x07not json");
    assert_eq!(dead[0].headers.get(ID), Some(&b"x"[..]));
}

#[tokio::test]
async fn what_cannot_be_registered_says_why() {
    use kstreams::SchemaId;

    #[derive(Json, Serialize, Deserialize)]
    struct Plain {
        a: u32,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    struct Order {}

    impl prost::Name for Order {
        const NAME: &'static str = "Order";
        const PACKAGE: &'static str = "shop";
    }

    // Nobody gets as far as the network.
    let registry = SchemaRegistry::new("");
    let error = async |t: Topology| match t.register_schemas(&registry).await {
        Ok(()) => String::new(),
        Err(e) => format!("{e:#}"),
    };
    let t = Topology::new("app");
    t.stream(IN)
        .map(|_| Plain { a: 1 })
        .to(Topic::<String, Plain>::new("plain"));
    let e = error(t).await;
    assert!(e.contains("Plain") && e.contains("JsonSchema"), "{e}");

    let t = Topology::new("app");
    t.stream(IN)
        .map(|_| Plain { a: 1 })
        .to(Topic::<String, Plain>::new("plain"))
        .schema_id(SchemaId::None);
    assert_eq!(error(t).await, "");

    let t = Topology::new("app");
    t.stream(IN).to(OUT);
    t.stream(IN)
        .map(|_| Plain { a: 1 })
        .to(Topic::<String, Plain>::new("out"));
    let e = error(t).await;
    assert!(
        e.contains("Click") && e.contains("Plain") && e.contains("out"),
        "{e}"
    );

    let t = Topology::new("app");
    t.stream(IN)
        .map(|_| 1u64)
        .to(Topic::<String, u64>::new("numbers"))
        .schema_id(SchemaId::Prefix);
    let e = error(t).await;
    assert!(e.contains("numbers") && e.contains("u64"), "{e}");

    let t = Topology::new("app");
    t.stream(IN)
        .map(|_| Order {})
        .to(Topic::<String, Order>::new("orders"));
    let e = error(t).await;
    assert!(e.contains("Topology::descriptors"), "{e}");
}
