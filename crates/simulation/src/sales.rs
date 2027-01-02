//! Avro and a schema registry. The records come from writers that know other versions of the type than the application, and
//! register a schema right before they use it.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use anyhow::{Context as _, Result, ensure};
use apache_avro::reader::datum::GenericDatumReader;
use apache_avro::types::Value as Avro;
use apache_avro::writer::datum::GenericDatumWriter;
use apache_avro::{AvroSchema, Schema, from_value};
use fastrand::Rng;
use kafstream::runtime::partition_for;
use kafstream::{Headers, SchemaId, Topic, Topology, Value as _};
use schema_registry::wire::{self, VALUE_HEADER};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::registry::Registry;
use crate::{Cluster, Sim};

pub const TOPIC: &str = "sales";
pub(crate) const MOVED: &str = "app-by-shop-repartition";
const COPY: Topic<String, Sale> = Topic::new("sales-copy");
const CENTS: Topic<String, u64> = Topic::new("sales-cents");
const TOTALS: Topic<String, Total> = Topic::new("sales-totals");
const SHOPS: Topic<String, Total> = Topic::new("sales-shops");

/// Topics with a schema, if they are there.
const WITH_SCHEMA: [&str; 12] = [
    "sales-copy",
    "sales-totals",
    "sales-shops",
    "windows",
    "windows-table",
    "windows-large",
    "looked-up",
    "matches",
    "profiles",
    "profiles-again",
    "groups",
    "pairs",
];

#[derive(kafstream::Avro, AvroSchema, Serialize, Deserialize, Debug, Clone, PartialEq)]
struct Sale {
    cents: i64,
    shop: String,
    note: Option<String>,
    #[avro(default = "7")]
    level: i32,
}

#[derive(kafstream::Avro, AvroSchema, Serialize, Deserialize, Debug, Clone, Default, PartialEq)]
struct Total {
    sales: i64,
    cents: i64,
    last: Option<String>,
}

/// How an application uses the registry.
#[derive(Debug, Clone)]
pub(crate) struct Sales {
    /// It has GUIDs only if it is not old, and then the ID can be in the header.
    pub old: bool,
    pub header: bool,
    pub context: bool,
}

impl Sales {
    pub fn random(random: &mut Rng) -> Self {
        let old = random.u8(..4) == 0;
        Sales {
            old,
            header: !old && random.u8(..3) > 0,
            context: random.bool(),
        }
    }

    pub fn place(&self) -> SchemaId {
        match self.header {
            true => SchemaId::Header,
            false => SchemaId::Prefix,
        }
    }

    fn subject(&self, name: &str) -> String {
        match self.context {
            true => format!(":.staging:{name}"),
            false => name.to_string(),
        }
    }

    pub fn branch(&self, t: &Topology) {
        let sales = t.stream(Topic::<String, Sale>::new(TOPIC));
        let add = |t: &mut Total, s: Sale| {
            t.sales += 1;
            t.cents += s.cents;
            t.last = s.note;
        };
        sales.clone().filter(|s| s.cents % 3 != 0).to(COPY);
        // Its values have no schema, so nothing may say that they have one.
        sales.clone().map(|s| s.cents as u64).to(CENTS);
        sales.clone().aggregate("sales-totals", add).to(TOTALS);
        sales
            .repartition("by-shop", |s| s.shop.clone())
            .aggregate("sales-shops", add)
            .to(SHOPS);
    }
}

/// What has been written, and what the application has to see in it.
struct Written {
    key: String,
    /// `None` if nobody can read it.
    sale: Option<Sale>,
}

/// The others, who write the input.
pub(crate) struct Writers {
    pub registry: Arc<Registry>,
    sales: Sales,
    /// For each partition.
    written: Mutex<BTreeMap<i32, Vec<Written>>>,
}

/// The schemas of the writers. The last one uses another one.
fn schema(version: usize) -> Value {
    let field = |name: &str, of: Value| json!({"name": name, "type": of});
    let optional =
        |name: &str, of: Value| json!({"name": name, "type": ["null", of], "default": null});
    let fields = match version {
        0 => vec![field("shop", json!("string")), field("cents", json!("int"))],
        1 => vec![
            field(
                "shop",
                json!({"type": "string", "avro.java.string": "String"}),
            ),
            optional("more", json!({"type": "array", "items": "double"})),
            field("cents", json!("long")),
            optional("note", json!("string")),
        ],
        _ => vec![
            field("stamp", json!("Stamp")),
            field("cents", json!("int")),
            field("shop", json!("string")),
            field("level", json!("int")),
        ],
    };
    json!({"type": "record", "name": "Sale", "fields": fields})
}

fn stamp() -> Value {
    json!({"type": "record", "name": "Stamp", "fields": [{"name": "by", "type": "string"}]})
}

fn body(schema: &Value) -> Value {
    json!({"schemaType": "AVRO", "schema": schema.to_string()})
}

/// The bytes of a sale, and what an application makes of it.
fn encode(version: usize, cents: i64, shop: String, note: Option<String>) -> (Vec<u8>, Sale) {
    let text = |s: &str| Avro::String(s.into());
    let (of, more) =
        Schema::parse_str_with_list(&schema(version).to_string(), [stamp().to_string()])
            .expect("valid");
    let mut sale = Sale {
        cents,
        shop,
        note: None,
        level: 7,
    };
    let shop = ("shop".to_string(), text(&sale.shop));
    let value = match version {
        0 => vec![shop, ("cents".into(), Avro::Int(cents as i32))],
        1 => {
            sale.note = note.clone();
            let null = || Box::new(Avro::Null);
            let more = Avro::Array(vec![Avro::Double(1.5), Avro::Double(f64::NAN)]);
            let note = note.map_or(Avro::Union(0, null()), |n| {
                Avro::Union(1, Box::new(text(&n)))
            });
            vec![
                shop,
                ("more".into(), Avro::Union(1, Box::new(more))),
                ("cents".into(), Avro::Long(cents)),
                ("note".into(), note),
            ]
        }
        _ => {
            sale.level = 3;
            let stamp = Avro::Record(vec![("by".into(), text("me"))]);
            vec![
                ("stamp".into(), stamp),
                ("cents".into(), Avro::Int(cents as i32)),
                shop,
                ("level".into(), Avro::Int(3)),
            ]
        }
    };
    let all = more.iter().chain([&of]).collect();
    let bytes = GenericDatumWriter::builder(&of)
        .schemata(all)
        .and_then(|w| w.build()?.write_value_to_vec(Avro::Record(value)))
        .expect("fits");
    (bytes, sale)
}

impl Writers {
    pub fn new(registry: Arc<Registry>, sales: Sales) -> Self {
        Writers {
            registry,
            sales,
            written: Mutex::default(),
        }
    }

    pub fn write(&self, sim: &Sim, cluster: &Cluster, now: i64) {
        let (version, kind, cents, key, shop, note, place, number) = {
            let mut dice = sim.dice();
            (
                dice.usize(..3),
                dice.u8(..16),
                dice.i64(0..10_000),
                format!("k{}", dice.u8(..12)),
                format!("s{}", dice.u8(..5)),
                dice.bool().then(|| format!("n{}", dice.u8(..9))),
                dice.bool(),
                self.registry.old || dice.bool(),
            )
        };
        let (mut value, sale) = encode(version, cents, shop, note);
        let subject = self.sales.subject("sales-value");
        let mut of = body(&schema(version));
        if version == 2 {
            let stamps = self.sales.subject("stamp");
            self.registry.register(&stamps, body(&stamp()));
            of["references"] = json!([{"name": "Stamp", "subject": stamps, "version": 1}]);
        }
        let (mut id, mut guid) = self.registry.register(&subject, of);
        let mut sale = Some(sale);
        match kind {
            0 => (id, guid, sale) = (999_999, [9; 16], None),
            1 => {
                let other = json!({"schemaType": "JSON", "schema": "{}"});
                (id, guid) = self.registry.register(&self.sales.subject("other"), other);
                sale = None;
            }
            2 => {
                value.pop();
                sale = None;
            }
            _ => {}
        }
        let mark = match number {
            true => wire::prefix(id, &[]),
            false => wire::header(guid, &[]),
        };
        let mut headers = Headers::new();
        headers.append("trace", "1");
        match (kind, place) {
            (3, _) => (value, sale) = (b"what".to_vec(), None),
            (_, true) => headers.append(VALUE_HEADER, mark),
            (_, false) => value = [mark, value].concat(),
        }
        let p = partition_for(key.as_bytes(), cluster.partitions(TOPIC) as usize) as i32;
        cluster.append_with(
            TOPIC,
            p,
            now,
            Some(key.as_bytes()),
            Some(&value),
            headers.as_ref(),
        );
        self.written
            .lock()
            .unwrap()
            .entry(p)
            .or_default()
            .push(Written { key, sale });
    }

    /// Everything that is written has the right schema.
    fn check_ids(&self, cluster: &Cluster) -> Result<()> {
        for topic in cluster.topics() {
            let has = WITH_SCHEMA.contains(&&topic[..]);
            if [TOPIC, "dead"].contains(&&topic[..]) || topic.ends_with("-repartition") {
                continue;
            }
            let subject = self.sales.subject(&format!("{topic}-value"));
            for p in 0..cluster.partitions(&topic) {
                let all = cluster.records(&topic, p, |r| {
                    let header = r.headers.get(VALUE_HEADER).map(<[u8]>::to_vec);
                    (r.offset, header, r.value.map(<[u8]>::to_vec))
                })?;
                for (offset, header, value) in all {
                    let at = || format!("{topic}/{p} at {offset}");
                    let Some(value) = value.filter(|_| has) else {
                        ensure!(header.is_none(), "{} has a schema, and should not", at());
                        continue;
                    };
                    ensure!(
                        header.is_some() == self.sales.header,
                        "{}: the ID is in the wrong place",
                        at()
                    );
                    let (id, _) = wire::find(header.as_deref(), &value).with_context(at)?;
                    let found = self.registry.schema(&subject, id);
                    ensure!(
                        found.is_some(),
                        "{}: {subject} does not have the schema {id}",
                        at()
                    );
                }
            }
        }
        // However many instances have started at the same time.
        for (subject, n) in self.registry.versions() {
            let most = if subject.ends_with("sales-value") {
                3
            } else {
                1
            };
            ensure!(n <= most, "{subject} has {n} versions");
        }
        Ok(())
    }

    fn read<T: DeserializeOwned + kafstream::Value>(
        &self,
        topic: Topic<String, T>,
        header: Option<&[u8]>,
        value: &[u8],
    ) -> Result<T> {
        let (id, value) = wire::find(header, value).context("no ID")?;
        let subject = self.sales.subject(&format!("{}-value", topic.name()));
        let schema = self.registry.schema(&subject, id).context("no schema")?;
        let schema = Schema::parse_str(schema["schema"].as_str().context("no text")?)?;
        let value = GenericDatumReader::builder(&schema)
            .build()?
            .read_value(&mut &value[..])?;
        Ok(from_value(&value)?)
    }

    fn table(
        &self,
        cluster: &Cluster,
        topic: Topic<String, Total>,
    ) -> Result<BTreeMap<String, Total>> {
        let mut table = BTreeMap::new();
        for p in 0..cluster.partitions(topic.name()) {
            let all = cluster.records(topic.name(), p, |r| -> Result<_> {
                let key = String::from_utf8(r.key.context("no key")?.to_vec())?;
                Ok((
                    key,
                    self.read(
                        topic,
                        r.headers.get(VALUE_HEADER),
                        r.value.context("no value")?,
                    )?,
                ))
            })?;
            table.extend(all.into_iter().collect::<Result<Vec<_>>>()?);
        }
        Ok(table)
    }

    pub fn check(&self, cluster: &Cluster) -> Result<()> {
        self.check_ids(cluster)?;
        let written = self.written.lock().unwrap();
        let mut dead = Vec::new();
        let (mut keys, mut shops) = (BTreeMap::<_, Total>::new(), BTreeMap::<_, Total>::new());
        for (p, all) in written.iter() {
            let input = cluster.records(TOPIC, *p, |r| {
                (
                    r.headers.get(VALUE_HEADER).map(<[u8]>::to_vec),
                    r.value.map(<[u8]>::to_vec),
                )
            })?;
            let bad = all.iter().zip(input).filter(|(w, _)| w.sale.is_none());
            dead.extend(bad.map(|(w, raw)| (w.key.clone(), raw)));
            let good: Vec<_> = all
                .iter()
                .filter_map(|w| Some((w.key.clone(), w.sale.clone()?)))
                .collect();
            for (key, sale) in &good {
                for total in [
                    keys.entry(key.clone()).or_default(),
                    shops.entry(sale.shop.clone()).or_default(),
                ] {
                    total.sales += 1;
                    total.cents += sale.cents;
                }
            }
            let got = cluster.records(COPY.name(), *p, |r| {
                ensure!(
                    r.headers.get("trace") == Some(b"1"),
                    "the other header is gone"
                );
                let key = String::from_utf8(r.key.context("no key")?.to_vec())?;
                Ok((
                    key,
                    self.read(
                        COPY,
                        r.headers.get(VALUE_HEADER),
                        r.value.context("no value")?,
                    )?,
                ))
            })?;
            let got = got.into_iter().collect::<Result<Vec<_>>>()?;
            let want: Vec<_> = good
                .iter()
                .filter(|(_, s)| s.cents % 3 != 0)
                .cloned()
                .collect();
            ensure!(got == want, "sales-copy/{p} has {got:?}, not {want:?}");
            let got =
                cluster.records(CENTS.name(), *p, |r| u64::read(r.value.unwrap_or_default()))?;
            let got = got.into_iter().collect::<Result<Vec<_>>>()?;
            let want: Vec<_> = good.iter().map(|(_, s)| s.cents as u64).collect();
            ensure!(got == want, "sales-cents/{p} has {got:?}, not {want:?}");
        }
        for (topic, want) in [(TOTALS, keys), (SHOPS, shops)] {
            let mut got = self.table(cluster, topic)?;
            // Which one is the last depends on the order.
            got.values_mut().for_each(|t| t.last = None);
            ensure!(got == want, "{topic:?} is {got:?}, not {want:?}");
        }
        let mut got = Vec::new();
        for p in 0..cluster.partitions("dead") {
            got.extend(cluster.records("dead", p, |r| {
                let of = r.headers.get("kstreams.topic") == Some(TOPIC.as_bytes());
                of.then(|| {
                    let raw = (
                        r.headers.get(VALUE_HEADER).map(<[u8]>::to_vec),
                        r.value.map(<[u8]>::to_vec),
                    );
                    let why = r
                        .headers
                        .get("kstreams.error")
                        .map(|e| String::from_utf8_lossy(e).into_owned());
                    (
                        (
                            String::from_utf8_lossy(r.key.unwrap_or_default()).into_owned(),
                            raw,
                        ),
                        why,
                    )
                })
            })?);
        }
        let mut got: Vec<_> = got.into_iter().flatten().collect();
        got.sort();
        dead.sort();
        let wrong = got.iter().find(|g| !dead.contains(&g.0));
        ensure!(
            wrong.is_none(),
            "this is a dead letter, and should not be: {wrong:?}"
        );
        ensure!(
            got.iter().map(|g| &g.0).eq(&dead),
            "{} dead letters, not {}",
            got.len(),
            dead.len()
        );
        Ok(())
    }
}
