//! A whole application with a real registry: `dev/schema-registry.sh` runs it with those of Redpanda and Confluent.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use kafka_client::client::Client;
use kafka_client::compression::KafkaCompression;
use kafka_client::producer::Producer;
use kafka_client::records::BatchBuilder;
use kafstream::{App, Config, Headers, OnError, Record, SchemaId, SchemaRegistry, Topic, Topology};
use schema_registry::{Schema, wire};
use serde::{Deserialize, Serialize};
use slatedb::object_store::memory::InMemory;
use tokio::sync::mpsc;

/// What this application knows. The writers know other versions.
#[derive(
    kafstream::Avro, apache_avro::AvroSchema, Serialize, Deserialize, Clone, Debug, PartialEq,
)]
struct Sale {
    cents: i64,
    shop: String,
    note: Option<String>,
}

#[derive(
    kafstream::Avro,
    apache_avro::AvroSchema,
    Serialize,
    Deserialize,
    Clone,
    Debug,
    Default,
    PartialEq,
)]
struct Sum {
    cents: i64,
    sales: i64,
    shop: String,
}

const OLD: &str = r#"{"type":"record","name":"Sale","fields":[{"name":"shop","type":"string"},{"name":"cents","type":"int"}]}"#;
const NEW: &str = r#"{"type":"record","name":"Sale","fields":[{"name":"shop","type":"string"},{"name":"cents","type":"int"},
    {"name":"more","type":["null",{"type":"array","items":"double"}],"default":null},{"name":"note","type":["null","string"],"default":null}]}"#;

/// `OLD` and `NEW` by hand.
fn encode(new: bool, shop: &str, cents: u8) -> Vec<u8> {
    let mut out = vec![2 * shop.len() as u8];
    out.extend(shop.bytes());
    out.push(2 * cents);
    if new {
        // One array of 1.5, and the text "hi".
        out.extend([2, 2]);
        out.extend(1.5f64.to_le_bytes());
        out.extend([0, 2, 4, b'h', b'i']);
    }
    out
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Kafka and a registry"]
async fn writers_can_have_other_schemas() {
    let brokers = std::env::var("KAFKA_BROKERS").expect("KAFKA_BROKERS is not set");
    let run = format!(
        "app-{}",
        std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
    );
    let name = |what: &str| format!("{run}-{what}");
    let registry = SchemaRegistry::from_env()
        .unwrap()
        .expect("SCHEMA_REGISTRY_URL is not set");
    // The writers use the default context, and we do not.
    let ours = registry.clone().context(&run);
    let different = |_: &str| false;
    let old = registry
        .register(&name("in"), Schema::Avro(OLD, &different))
        .await
        .unwrap();
    let new = registry
        .register(&name("in"), Schema::Avro(NEW, &different))
        .await
        .unwrap();

    let client = Client::connect(&brokers, "test").await.unwrap();
    client.create_topic(&name("in"), 2, 1, &[]).await.unwrap();
    let mut producer = Producer::idempotent(client, KafkaCompression::Lz4)
        .await
        .unwrap();
    let topic: Arc<str> = name("in").into();
    let mut batches = [BatchBuilder::default(), BatchBuilder::default()];
    for i in 0..400 {
        let of = if i % 2 == 0 { &old } else { &new };
        let value = encode(i % 2 == 1, "tea", 10);
        let mut headers = Headers::new();
        headers.append("trace", "1");
        let value = match i / 2 % 2 {
            0 => {
                headers.append(wire::VALUE_HEADER, of.mark(SchemaId::Header).unwrap());
                value
            }
            _ => [of.mark(SchemaId::Prefix).unwrap(), value].concat(),
        };
        let key = format!("k{}", i % 7);
        let p = kafstream::runtime::partition_for(key.as_bytes(), 2);
        batches[p].push_with(
            1_700_000_000_000 + i,
            Some(key.as_bytes()),
            Some(&value),
            headers.as_ref(),
        );
    }
    // Nobody can read these: no schema, one that is not there, and one that does not fit.
    let unknown = Headers::new();
    batches[0].push_with(
        1_700_000_000_500,
        Some(b"bad"),
        Some(b"what"),
        unknown.as_ref(),
    );
    batches[0].push_with(
        1_700_000_000_500,
        Some(b"bad"),
        Some(&[0, 0x7f, 0, 0, 1, 1]),
        unknown.as_ref(),
    );
    let cut = [
        &old.mark(SchemaId::Prefix).unwrap()[..],
        &encode(false, "tea", 1)[..2],
    ]
    .concat();
    batches[0].push_with(
        1_700_000_000_500,
        Some(b"bad"),
        Some(&cut),
        unknown.as_ref(),
    );
    producer
        .send(
            batches
                .iter_mut()
                .enumerate()
                .map(|(p, b)| (&topic, p as i32, b)),
        )
        .await
        .unwrap();
    producer.flush().await.unwrap();

    let topology = |seen: mpsc::UnboundedSender<Record<String, Sum>>,
                    bad: mpsc::UnboundedSender<String>| {
        let t = Topology::new(&run);
        t.on_error(OnError::DeadLetters(name("dead")));
        let sales = t.stream(Topic::<String, Sale>::named(name("in")));
        sales
            .repartition_by("shop", |s| s.shop.clone())
            .aggregate("sums", |sum: &mut Sum, s| {
                sum.shop = s.shop;
                sum.cents += s.cents;
                sum.sales += i64::from(s.note.as_deref() == Some("hi"));
            })
            .to(Topic::named(name("out")));
        // Another application, which reads what this one writes.
        let t2 = Topology::new(name("reader"));
        t2.stream(Topic::<String, Sum>::named(name("out")))
            .records()
            .for_each(move |r| drop(seen.send(r)));
        let t3 = Topology::new(name("dead-reader"));
        t3.stream(Topic::<String, Vec<u8>>::named(name("dead")))
            .records()
            .for_each(move |r| {
                drop(
                    bad.send(
                        r.headers
                            .text("kstreams.error")
                            .unwrap_or_default()
                            .to_string(),
                    ),
                )
            });
        [t, t2, t3]
    };
    let (seen, mut sums) = mpsc::unbounded_channel();
    let (bad, mut errors) = mpsc::unbounded_channel();
    for t in topology(seen, bad) {
        let config = Config {
            schema_registry: Some(ours.clone()),
            checkpoint_interval: Duration::from_millis(200),
            threads: 2,
            ..Config::new(&brokers, "unused")
        };
        let app = App::new(t, config).object_store(Arc::new(InMemory::new()));
        tokio::spawn(async move { app.run_until(std::future::pending()).await.unwrap() });
        // The next one reads a topic that this one creates.
        tokio::time::sleep(Duration::from_secs(4)).await;
    }
    let mut last = BTreeMap::new();
    let limit = Duration::from_secs(30);
    while last.get("tea")
        != Some(&Sum {
            cents: 4000,
            sales: 200,
            shop: "tea".into(),
        })
    {
        let r = tokio::time::timeout(limit, sums.recv()).await;
        let r = r.unwrap_or_else(|_| panic!("only {last:?}")).unwrap();
        // It has our schema, and not that of the input.
        assert_eq!(r.headers.get(wire::VALUE_HEADER).unwrap().len(), 17);
        last.insert(r.key().clone(), r.value);
    }
    let mut all = Vec::new();
    for _ in 0..3 {
        all.push(
            tokio::time::timeout(limit, errors.recv())
                .await
                .unwrap()
                .unwrap(),
        );
    }
    all.sort();
    assert!(
        all.iter().any(|e| e.contains("does not say which schema")),
        "{all:?}"
    );
    assert!(
        all.iter().any(|e| e.contains("does not have the schema")),
        "{all:?}"
    );
}
