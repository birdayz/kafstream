//! Records that one client writes and the others read.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use kafka_client::consumer::{Consumer, ConsumerConfig, IsolationLevel};
use kafka_client::records::Headers;
use kafka_client::send::{Producer, ProducerConfig, Record};
use serde_json::{Value, json};

use crate::harness::{ALL, Broker, Who, run};

#[derive(Debug, Clone, Default)]
pub struct Rec {
    pub topic: String,
    pub partition: Option<i32>,
    pub key: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
    pub headers: Vec<(String, Option<Vec<u8>>)>,
    pub timestamp: Option<i64>,
}

#[derive(Debug, Clone)]
pub enum Step {
    Send(Rec),
    Begin,
    Commit,
    Abort,
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn unhex(value: &Value) -> Option<Vec<u8>> {
    let text = value.as_str()?;
    let byte = |i| u8::from_str_radix(&text[i..i + 2], 16).unwrap();
    Some((0..text.len()).step_by(2).map(byte).collect())
}

fn optional(bytes: &Option<Vec<u8>>) -> Value {
    bytes.as_deref().map_or(Value::Null, |b| hex(b).into())
}

/// Writes the steps, and says where each record is.
pub async fn produce(
    who: Who,
    broker: &Broker,
    settings: &[(&str, &str)],
    steps: &[Step],
) -> Vec<(i32, i64)> {
    let at = if who == Who::Ours {
        produce_ours(broker, settings, steps).await
    } else {
        produce_other(who, broker, settings, steps).await
    };
    let mut previous = BTreeMap::new();
    let records = steps.iter().filter_map(|s| match s {
        Step::Send(r) => Some(r),
        _ => None,
    });
    for (record, &(partition, offset)) in records.zip(&at) {
        assert!(
            offset >= 0,
            "{who:?} has no offset for {}-{partition}",
            record.topic
        );
        if let Some(last) = previous.insert((&record.topic, partition), offset) {
            assert!(
                offset > last,
                "{who:?} wrote {}-{partition} out of order: {last}, {offset}",
                record.topic
            );
        }
    }
    at
}

async fn produce_other(
    who: Who,
    broker: &Broker,
    settings: &[(&str, &str)],
    steps: &[Step],
) -> Vec<(i32, i64)> {
    let args: Vec<String> = settings.iter().map(|(k, v)| format!("{k}={v}")).collect();
    let input: Vec<Value> = steps
        .iter()
        .map(|step| match step {
            Step::Begin => json!({"txn": "begin"}),
            Step::Commit => json!({"txn": "commit"}),
            Step::Abort => json!({"txn": "abort"}),
            Step::Send(r) => json!({
                "topic": r.topic,
                "partition": r.partition,
                "key": optional(&r.key),
                "value": optional(&r.value),
                "headers": r.headers.iter().map(|(n, v)| json!([n, optional(v)])).collect::<Vec<_>>(),
                "timestamp": r.timestamp,
            }),
        })
        .collect();
    let out = run(who, "produce", broker, &args, &input).await;
    let sends = steps.iter().filter(|s| matches!(s, Step::Send(_))).count();
    assert_eq!(out.len(), sends, "{who:?}");
    out.iter()
        .map(|line| {
            assert!(line.get("error").is_none(), "{who:?} delivery: {line}");
            let p = line["p"].as_i64().unwrap() as i32;
            (p, line["o"].as_i64().unwrap())
        })
        .collect()
}

async fn produce_ours(
    broker: &Broker,
    settings: &[(&str, &str)],
    steps: &[Step],
) -> Vec<(i32, i64)> {
    let mut settings = settings.iter().copied().collect();
    let config = ProducerConfig::from_settings(&mut settings).unwrap();
    settings.finish().unwrap();
    let transactional = config.transactional_id.is_some();
    let producer = Producer::new(broker.client("ours-producer").await, config).unwrap();
    if transactional {
        producer.init_transactions().await.unwrap();
    }
    let mut sent = Vec::new();
    for step in steps {
        match step {
            Step::Begin => producer.begin().await.unwrap(),
            Step::Commit => producer.commit().await.unwrap(),
            Step::Abort => {
                producer.flush().await;
                producer.abort().await.unwrap();
            }
            Step::Send(r) => {
                let mut headers = Headers::new();
                for (name, value) in &r.headers {
                    headers.append_nullable(name, value.as_deref());
                }
                let mut record = Record::new(&r.topic).headers(&headers);
                if let Some(partition) = r.partition {
                    record = record.partition(partition);
                }
                if let Some(key) = &r.key {
                    record = record.key(key);
                }
                if let Some(value) = &r.value {
                    record = record.value(value);
                }
                if let Some(timestamp) = r.timestamp {
                    record = record.timestamp(timestamp);
                }
                sent.push(producer.send(record).await.unwrap());
            }
        }
    }
    producer.flush().await;
    let mut at = Vec::new();
    for sent in sent {
        let done = sent.await.unwrap();
        at.push((done.partition, done.offset.expect("an offset")));
    }
    producer.close(Duration::from_secs(30)).await;
    at
}

/// A record as a consumer has read it.
#[derive(Clone, PartialEq, Eq)]
pub struct Got {
    pub key: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
    pub headers: Vec<(String, Option<Vec<u8>>)>,
    pub timestamp: i64,
}

impl std::fmt::Debug for Got {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let short = |b: &Option<Vec<u8>>| match b {
            Some(b) if b.len() > 40 => format!("{} bytes {}..", b.len(), hex(&b[..20])),
            Some(b) => hex(b),
            None => "null".into(),
        };
        let headers: Vec<_> = self.headers.iter().map(|(n, v)| (n, short(v))).collect();
        write!(
            f,
            "key {} value {} headers {headers:?} at {}",
            short(&self.key),
            short(&self.value),
            self.timestamp
        )
    }
}

/// By topic, partition and offset.
pub type Read = BTreeMap<(String, i32, i64), Got>;

/// Reads all of these partitions from the start up to their ends.
pub async fn consume(
    who: Who,
    broker: &Broker,
    read_committed: bool,
    partitions: &[(String, i32)],
) -> Read {
    let ends = broker.ends(partitions, read_committed).await;
    let isolation = if read_committed {
        "read_committed"
    } else {
        "read_uncommitted"
    };
    if who == Who::Ours {
        return consume_ours(broker, read_committed, &ends).await;
    }
    let what: Vec<String> = ends
        .iter()
        .map(|((topic, p), end)| format!("{topic}:{p}:{end}"))
        .collect();
    let args = [what.join(","), format!("isolation.level={isolation}")];
    let out = run(who, "consume", broker, &args, &[]).await;
    let mut read = Read::new();
    for line in out {
        let topic = line["t"].as_str().unwrap().to_owned();
        let at = (
            topic,
            line["p"].as_i64().unwrap() as i32,
            line["o"].as_i64().unwrap(),
        );
        let headers = line["headers"].as_array().unwrap().iter();
        let got = Got {
            key: unhex(&line["key"]),
            value: unhex(&line["value"]),
            headers: headers
                .map(|h| (h[0].as_str().unwrap().to_owned(), unhex(&h[1])))
                .collect(),
            timestamp: line["timestamp"].as_i64().unwrap(),
        };
        assert!(read.insert(at, got).is_none(), "{who:?} reads twice");
    }
    read
}

async fn consume_ours(
    broker: &Broker,
    read_committed: bool,
    ends: &BTreeMap<(String, i32), i64>,
) -> Read {
    let mut config = ConsumerConfig::default();
    if read_committed {
        config.isolation_level = IsolationLevel::ReadCommitted;
    }
    let mut consumer = Consumer::new(broker.client("ours-reader").await, config).unwrap();
    let partitions = ends.keys().cloned().collect::<Vec<_>>();
    let starts = consumer.beginning_offsets(&partitions).await.unwrap();
    for (tp, offset) in starts {
        assert_eq!(offset, 0, "{tp:?}: the broker discarded test records");
    }
    consumer.assign(partitions).unwrap();
    consumer.seek_to_beginning(&[]).unwrap();
    let mut read = Read::new();
    let all = async {
        loop {
            let records = tokio::time::timeout(Duration::from_millis(200), consumer.poll()).await;
            if let Ok(records) = records {
                for r in records.unwrap().iter() {
                    let r = r.unwrap();
                    let got = Got {
                        key: r.key.map(<[u8]>::to_vec),
                        value: r.value.map(<[u8]>::to_vec),
                        headers: r
                            .headers
                            .iter_nullable()
                            .map(|(n, v)| (n.to_owned(), v.map(<[u8]>::to_vec)))
                            .collect(),
                        timestamp: r.timestamp,
                    };
                    let at = (r.topic.to_owned(), r.partition, r.offset);
                    assert!(read.insert(at, got).is_none(), "ours reads twice");
                }
            }
            // The position also has to get past markers and aborted records.
            let mut done = true;
            for ((topic, p), end) in ends {
                done &= consumer.position(topic, *p).await.unwrap() >= *end;
            }
            if done {
                break;
            }
        }
    };
    let all = tokio::time::timeout(Duration::from_secs(60), all).await;
    all.expect("no end in sight");
    consumer.close().await;
    read
}

fn same(what: &str, got: &Read, expected: &Read) {
    let keys: BTreeSet<_> = got.keys().chain(expected.keys()).collect();
    let differ: Vec<_> = keys
        .into_iter()
        .filter(|k| got.get(k) != expected.get(k))
        .collect();
    let shown: Vec<String> = differ
        .iter()
        .take(3)
        .map(|k| {
            format!(
                "{k:?}\n  got {:?}\n  expected {:?}",
                got.get(k),
                expected.get(k)
            )
        })
        .collect();
    assert!(
        differ.is_empty(),
        "{what}: {} of {} differ\n{}",
        differ.len(),
        expected.len(),
        shown.join("\n")
    );
}

/// Bytes that no codec can shrink much.
fn noise(n: usize, seed: u64) -> Vec<u8> {
    let mut x = seed | 1;
    (0..n)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x as u8
        })
        .collect()
}

const THEN: i64 = 1_600_000_000_000;

/// Records with everything that a record can have.
fn all_kinds(topic: &str) -> Vec<Rec> {
    let rec = |partition: i32, key: Option<&[u8]>, value: Option<&[u8]>| Rec {
        topic: topic.to_owned(),
        partition: Some(partition),
        key: key.map(<[u8]>::to_vec),
        value: value.map(<[u8]>::to_vec),
        timestamp: Some(THEN + i64::from(partition)),
        ..Rec::default()
    };
    let header = |name: &str, value: Option<&[u8]>| (name.to_owned(), value.map(<[u8]>::to_vec));
    let mut all = vec![
        rec(0, None, None),
        rec(0, Some(b""), Some(b"")),
        rec(0, Some(b"key"), None),
        rec(0, None, Some(b"value")),
        rec(1, Some(&[0, 255, 1, 128]), Some(&noise(100, 7))),
    ];
    let mut headers = rec(1, Some(b"h"), Some(b"v"));
    headers.headers = vec![
        header("twice", Some(b"1")),
        header("null", None),
        header("empty", Some(b"")),
        header("twice", Some(b"2")),
        header("\u{e9}\u{4e2d}\u{1f600}", Some(&[0, 255])),
        header("", Some(b"without a name")),
        header("long", Some(&noise(70_000, 9))),
    ];
    all.push(headers.clone());
    // Only headers.
    headers.key = None;
    headers.value = None;
    all.push(headers);
    // Now, and far from the others.
    let mut now = rec(1, Some(b"now"), Some(b"now"));
    now.timestamp = None;
    all.push(now);
    let mut old = rec(1, Some(b"old"), Some(b"old"));
    old.timestamp = Some(0);
    all.push(old);
    all.push(rec(2, Some(b"large"), Some(&noise(1_500_000, 3))));
    all.push(rec(
        2,
        Some(b"large and even"),
        Some(&vec![b'a'; 2_000_000]),
    ));
    // Enough for batches of many records, whose offsets and timestamps go apart.
    for i in 0..300 {
        let mut r = rec(2, Some(format!("k{i}").as_bytes()), Some(&noise(i % 50, 5)));
        r.timestamp = Some(THEN + (i as i64 % 7) * 1000 - 3000);
        all.push(r);
    }
    all
}

fn expected(records: &[Rec], at: &[(i32, i64)], from: i64, to: i64, read: &Read) -> Read {
    records
        .iter()
        .zip(at)
        .map(|(r, &(partition, offset))| {
            if let Some(wanted) = r.partition {
                assert_eq!(partition, wanted);
            }
            let at = (r.topic.clone(), partition, offset);
            let timestamp = r.timestamp.unwrap_or_else(|| {
                let seen = read.get(&at).map_or(0, |g| g.timestamp);
                assert!((from..=to).contains(&seen), "{seen} is not now");
                seen
            });
            let got = Got {
                key: r.key.clone(),
                value: r.value.clone(),
                headers: r.headers.clone(),
                timestamp,
            };
            (at, got)
        })
        .collect()
}

#[expect(
    clippy::disallowed_methods,
    reason = "the time of records of real clients"
)]
fn now() -> i64 {
    let since = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    since.unwrap().as_millis() as i64
}

fn all_partitions(topic: &str, n: i32) -> Vec<(String, i32)> {
    (0..n).map(|p| (topic.to_owned(), p)).collect()
}

// The timestamps are deliberately old. A retention scan must not delete them between clients.
const KEEP: (&str, &str) = ("retention.ms", "-1");
const LARGE: &[(&str, &str)] = &[("max.message.bytes", "4000000"), KEEP];

/// What a producer needs for the large records, under its own name.
fn large_setting(who: Who) -> (&'static str, &'static str) {
    match who {
        Who::Ours | Who::Java => ("max.request.size", "4000000"),
        Who::Librdkafka => ("message.max.bytes", "4000000"),
    }
}

async fn every_codec(broker: &Broker) {
    let mut wanted = Vec::new();
    let mut partitions = Vec::new();
    for codec in ["none", "gzip", "snappy", "lz4", "zstd"] {
        for writer in ALL {
            let topic = format!("records-{codec}-{writer:?}").to_lowercase();
            broker.create_topic(&topic, 3, LARGE).await;
            let records = all_kinds(&topic);
            let steps: Vec<Step> = records.iter().cloned().map(Step::Send).collect();
            let mut settings = vec![
                ("compression.type", codec),
                ("linger.ms", "20"),
                large_setting(writer),
            ];
            if writer == Who::Librdkafka {
                settings.push(("enable.idempotence", "true"));
            }
            let from = now();
            let at = produce(writer, broker, &settings, &steps).await;
            let mut records = records;
            if writer == Who::Librdkafka {
                // The librdkafka produce API interprets zero as "use the current time".
                for record in &mut records {
                    if record.timestamp == Some(0) {
                        record.timestamp = None;
                    }
                }
            }
            wanted.push((records, at, from - 1000, now() + 1000));
            partitions.extend(all_partitions(&topic, 3));
        }
    }
    for reader in ALL {
        let read = consume(reader, broker, false, &partitions).await;
        let mut all = Read::new();
        for (records, at, from, to) in &wanted {
            all.extend(expected(records, at, *from, *to, &read));
        }
        same(&format!("read by {reader:?}"), &read, &all);
    }
}

/// Transactions that commit and abort, and one that stays open, read with both isolation levels.
async fn transactions(broker: &Broker) {
    let record = |topic: &str, i: usize, what: &str| Rec {
        topic: topic.to_owned(),
        partition: Some(i as i32 % 2),
        key: Some(format!("{what}-{i}").into_bytes()),
        value: Some(noise(200, i as u64)),
        timestamp: Some(THEN + i as i64),
        ..Rec::default()
    };
    let mut partitions = Vec::new();
    let mut committed = Read::new();
    let mut all = Read::new();
    for writer in ALL {
        let topic = format!("transactions-{writer:?}").to_lowercase();
        broker.create_topic(&topic, 2, &[KEEP]).await;
        partitions.extend(all_partitions(&topic, 2));
        let id = format!("interop-{writer:?}");
        let mut steps = Vec::new();
        let mut kept = Vec::new();
        for (n, keep) in [true, false, true, false, true].into_iter().enumerate() {
            steps.push(Step::Begin);
            for i in 0..7 {
                steps.push(Step::Send(record(&topic, i, &n.to_string())));
                kept.push(keep);
            }
            steps.push(if keep { Step::Commit } else { Step::Abort });
        }
        let settings = [
            ("transactional.id", id.as_str()),
            ("compression.type", "lz4"),
        ];
        let at = produce(writer, broker, &settings, &steps).await;
        let records: Vec<Rec> = steps
            .iter()
            .filter_map(|s| match s {
                Step::Send(r) => Some(r.clone()),
                _ => None,
            })
            .collect();
        // We flush before abort, so even the aborted records must have been appended.
        for ((r, at), keep) in records.iter().zip(&at).zip(&kept) {
            let one = expected(std::slice::from_ref(r), &[*at], 0, 0, &Read::new());
            all.extend(one.clone());
            if *keep {
                committed.extend(one);
            }
        }
    }
    for reader in ALL {
        let read = consume(reader, broker, true, &partitions).await;
        same(&format!("read_committed by {reader:?}"), &read, &committed);
        let read = consume(reader, broker, false, &partitions).await;
        same(&format!("read_uncommitted by {reader:?}"), &read, &all);
    }

    // An open transaction holds back what comes after it.
    let topic = "transactions-open";
    broker.create_topic(topic, 1, &[KEEP]).await;
    let mut config = ProducerConfig::transactional("interop-open");
    config.linger = Duration::ZERO;
    let open = Producer::new(broker.client("ours-open").await, config).unwrap();
    open.init_transactions().await.unwrap();
    let plain = |value: &str| Rec {
        topic: topic.to_owned(),
        partition: Some(0),
        value: Some(value.into()),
        timestamp: Some(THEN),
        ..Rec::default()
    };
    let send = async |value: &str| {
        let record = Record::new(topic).partition(0).value(value).timestamp(THEN);
        let sent = open.send(record).await.unwrap();
        open.flush().await;
        (0, sent.await.unwrap().offset.unwrap())
    };
    open.begin().await.unwrap();
    let first = send("committed").await;
    open.commit().await.unwrap();
    open.begin().await.unwrap();
    let second = send("open").await;
    // Another producer writes after it.
    let third = produce(Who::Java, broker, &[], &[Step::Send(plain("behind"))]).await[0];
    let one = |r: &str, at| expected(&[plain(r)], &[at], 0, 0, &Read::new());
    let decided = one("committed", first);
    let mut everything = decided.clone();
    everything.extend(one("open", second));
    everything.extend(one("behind", third));
    for reader in ALL {
        let read = consume(reader, broker, true, &all_partitions(topic, 1)).await;
        same(
            &format!("before the open transaction, {reader:?}"),
            &read,
            &decided,
        );
        let read = consume(reader, broker, false, &all_partitions(topic, 1)).await;
        same(
            &format!("with the open transaction, {reader:?}"),
            &read,
            &everything,
        );
    }
    open.abort().await.unwrap();
    everything.remove(&(topic.to_owned(), 0, second.1));
    for reader in ALL {
        let read = consume(reader, broker, true, &all_partitions(topic, 1)).await;
        same(&format!("after the abort, {reader:?}"), &read, &everything);
    }
}

/// The same key goes to the same partition with all of them.
async fn partitioners(broker: &Broker) {
    const PARTITIONS: i32 = 17;
    let keys: Vec<Vec<u8>> = (0..400)
        .map(|i| noise(i % 23, i as u64 * 31 + 1))
        .chain([b"".to_vec(), b"order-1".to_vec(), vec![0xff; 100]])
        .collect();
    let mut chosen = BTreeMap::new();
    let writers: [(Who, &[(&str, &str)]); 4] = [
        (Who::Ours, &[]),
        (Who::Java, &[]),
        (Who::Librdkafka, &[("partitioner", "murmur2_random")]),
        (Who::Librdkafka, &[("partitioner", "murmur2")]),
    ];
    for (i, (writer, settings)) in writers.into_iter().enumerate() {
        let topic = format!("partitioner-{i}");
        broker.create_topic(&topic, PARTITIONS, &[]).await;
        let steps: Vec<Step> = keys
            .iter()
            .map(|key| {
                Step::Send(Rec {
                    topic: topic.clone(),
                    key: Some(key.clone()),
                    ..Rec::default()
                })
            })
            .collect();
        let at = produce(writer, broker, settings, &steps).await;
        let partitions: Vec<i32> = at.iter().map(|at| at.0).collect();
        chosen.insert((i, writer), partitions);
    }
    let ours = &chosen[&(0, Who::Ours)];
    for ((i, writer), partitions) in &chosen {
        let differ: Vec<_> = (0..keys.len())
            .filter(|&k| ours[k] != partitions[k])
            .map(|k| (hex(&keys[k]), ours[k], partitions[k]))
            .collect();
        assert!(differ.is_empty(), "{writer:?} {i}: {differ:?}");
    }
}

/// With `LogAppendTime` the broker says when a record was written, and everybody sees that.
async fn log_append_time(broker: &Broker) {
    let topic = "append-time";
    let config = [("message.timestamp.type", "LogAppendTime")];
    broker.create_topic(topic, 1, &config).await;
    let from = now();
    for writer in ALL {
        let record = Rec {
            topic: topic.to_owned(),
            partition: Some(0),
            value: Some(b"v".to_vec()),
            timestamp: Some(THEN),
            ..Rec::default()
        };
        let steps = [Step::Send(record.clone()), Step::Send(record)];
        produce(writer, broker, &[("compression.type", "gzip")], &steps).await;
    }
    let to = now();
    let ours = consume(Who::Ours, broker, false, &all_partitions(topic, 1)).await;
    assert_eq!(ours.len(), 6);
    for got in ours.values() {
        // The clock of the broker is that of this machine.
        assert!(
            (from - 1000..=to + 1000).contains(&got.timestamp),
            "{got:?}"
        );
    }
    for reader in [Who::Java, Who::Librdkafka] {
        let read = consume(reader, broker, false, &all_partitions(topic, 1)).await;
        same(&format!("append time, {reader:?}"), &read, &ours);
    }
}

#[tokio::test]
async fn records_on_apache_kafka() {
    every_codec(&Broker::apache().await).await;
}

#[tokio::test]
async fn records_on_redpanda() {
    every_codec(&Broker::redpanda().await).await;
}

#[tokio::test]
async fn transactions_on_apache_kafka() {
    transactions(&Broker::apache().await).await;
}

#[tokio::test]
async fn transactions_on_redpanda() {
    transactions(&Broker::redpanda().await).await;
}

#[tokio::test]
async fn producer_settings_on_apache_kafka() {
    let broker = Broker::apache().await;
    partitioners(&broker).await;
    log_append_time(&broker).await;
}

#[tokio::test]
async fn producer_settings_on_redpanda() {
    let broker = Broker::redpanda().await;
    partitioners(&broker).await;
    log_append_time(&broker).await;
}
