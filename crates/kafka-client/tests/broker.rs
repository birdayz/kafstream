//! Tests against a real broker. Start the stack in `dev/` and run with `--ignored`.

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use bytes::Bytes;
use kafka_client::client::{Coordinator, EARLIEST, LATEST};
use kafka_client::compression::KafkaCompression;
use kafka_client::fetcher::{FetchConfig, Fetcher, PartitionStream};
use kafka_client::group::{self, Assignor, GroupConfig};
use kafka_client::producer::{OffsetCommit, Producer};
use kafka_client::records::BatchBuilder;
use kafka_client::{Client, Result};
use tokio::sync::{mpsc, watch};

async fn client() -> Client {
    let brokers = std::env::var("KAFKA_BROKERS").unwrap_or("127.0.0.1:19092".into());
    Client::connect(&brokers, "test").await.unwrap()
}

fn unique(name: &str) -> String {
    static N: AtomicU32 = AtomicU32::new(0);
    let now = std::time::UNIX_EPOCH.elapsed().unwrap().as_millis();
    format!("{name}-{now}-{}", N.fetch_add(1, Ordering::Relaxed))
}

async fn send(p: &mut Producer, topic: &Arc<str>, partition: i32, values: &[&str]) -> Result<()> {
    let mut b = BatchBuilder::default();
    for v in values {
        b.push(1_700_000_000_000, Some(b"key"), Some(v.as_bytes()));
    }
    p.send([(topic, partition, &mut b)]).await
}

async fn transactional(client: &Client, id: &str) -> Result<Producer> {
    let timeout = Duration::from_secs(30);
    Producer::transactional(client.clone(), id, timeout, KafkaCompression::Lz4).await
}

/// Reads until the stream has been quiet for a moment.
async fn drain(stream: &mut PartitionStream) -> Vec<String> {
    let mut out = Vec::new();
    let mut buf = Vec::new();
    while let Ok(f) = tokio::time::timeout(Duration::from_secs(1), stream.recv()).await {
        for b in f.unwrap().batches().unwrap() {
            for r in b.records(&mut buf).unwrap() {
                out.push(String::from_utf8(r.unwrap().value.unwrap().to_vec()).unwrap());
            }
        }
    }
    out
}

#[tokio::test]
#[ignore = "needs a broker"]
async fn transactions() {
    let c = client().await;
    let topic: Arc<str> = unique("txn").into();
    let id = unique("producer");
    let group = unique("group");
    c.create_topic(&topic, 2, 1, &[]).await.unwrap();

    let mut p = transactional(&c, &id).await.unwrap();
    let offset = |offset, metadata| OffsetCommit {
        topic: &topic,
        partition: 0,
        offset,
        metadata,
    };
    send(&mut p, &topic, 0, &["a", "b"]).await.unwrap();
    send(&mut p, &topic, 0, &["c"]).await.unwrap();
    p.commit(&group, &[offset(10, "first")]).await.unwrap();
    send(&mut p, &topic, 0, &["aborted"]).await.unwrap();
    p.abort().await.unwrap();
    send(&mut p, &topic, 0, &["d"]).await.unwrap();
    p.commit(&group, &[offset(20, "second")]).await.unwrap();

    // This one never gets committed: the next producer with the same ID takes over.
    send(&mut p, &topic, 0, &["zombie"]).await.unwrap();
    p.flush().await.unwrap();
    let mut p2 = transactional(&c, &id).await.unwrap();
    let err = p.commit(&group, &[offset(30, "zombie")]).await.unwrap_err();
    assert!(err.is_fenced(), "{err}");
    send(&mut p2, &topic, 0, &["e"]).await.unwrap();
    p2.commit(&group, &[]).await.unwrap();

    let committed = c
        .committed_offsets(&group, &[(&topic, 0), (&topic, 1)])
        .await
        .unwrap();
    assert_eq!(committed.len(), 1);
    let got = &committed[&(topic.to_string(), 0)];
    assert_eq!((got.offset, got.metadata.as_str()), (20, "second"));

    let fetcher = Fetcher::new(c.clone(), FetchConfig::default());
    let mut stream = fetcher.subscribe(&topic, 0, 0);
    assert_eq!(drain(&mut stream).await, ["a", "b", "c", "d", "e"]);
    let config = FetchConfig {
        read_committed: false,
        ..Default::default()
    };
    let mut stream = Fetcher::new(c.clone(), config).subscribe(&topic, 0, 0);
    assert_eq!(
        drain(&mut stream).await,
        ["a", "b", "c", "aborted", "d", "zombie", "e"]
    );

    assert_eq!(c.list_offset(&topic, 0, EARLIEST, true).await.unwrap(), 0);
    assert!(c.list_offset(&topic, 0, LATEST, true).await.unwrap() >= 7);
    c.delete_topic(&topic).await.unwrap();
}

/// Gives each member one letter and reports what it got.
struct Letters(
    &'static str,
    mpsc::UnboundedSender<(&'static str, Option<Bytes>)>,
);

impl Assignor for Letters {
    fn metadata(&mut self) -> Bytes {
        self.0.into()
    }
    fn assign(&mut self, members: &[(String, Bytes)]) -> Vec<(String, Bytes)> {
        let n = members.len();
        let give = |m: &Bytes| Bytes::from(format!("{} of {n}", str::from_utf8(m).unwrap()));
        members
            .iter()
            .map(|(id, m)| (id.clone(), give(m)))
            .collect()
    }
    fn assigned(&mut self, assignment: Option<Bytes>) {
        self.1.send((self.0, assignment)).unwrap();
    }
}

#[tokio::test]
#[ignore = "needs a broker"]
async fn group_membership() {
    let c = client().await;
    let config = GroupConfig {
        group: unique("group"),
        protocol: "letters".into(),
        instance_id: None,
        session_timeout: Duration::from_secs(6),
        rebalance_timeout: Duration::from_secs(10),
    };
    let (tx, mut rx) = mpsc::unbounded_channel();
    let start = |name| {
        let (stop, stopped) = watch::channel(false);
        let member = Letters(name, tx.clone());
        (
            stop,
            tokio::spawn(group::run(c.clone(), config.clone(), member, stopped)),
        )
    };
    let mut wait_for = async |want: &[&str]| {
        let mut want: Vec<String> = want.iter().map(|s| s.to_string()).collect();
        while !want.is_empty() {
            let next = tokio::time::timeout(Duration::from_secs(20), rx.recv());
            let (_, got) = next
                .await
                .unwrap_or_else(|_| panic!("missing {want:?}"))
                .unwrap();
            want.retain(|w| Some(w.as_bytes()) != got.as_deref());
        }
    };
    let _a = start("a");
    wait_for(&["a of 1"]).await;
    let (stop_b, b) = start("b");
    wait_for(&["a of 2", "b of 2"]).await;
    stop_b.send(true).unwrap();
    b.await.unwrap();
    wait_for(&["a of 1"]).await;
    let id = c
        .coordinator(Coordinator::Group, &config.group)
        .await
        .unwrap();
    assert!(id >= 0);
}

/// Not a check, but tells which group protocols the broker supports.
#[tokio::test]
#[ignore = "needs a broker"]
async fn print_group_protocols() {
    let conn = client().await.any_conn().await.unwrap();
    for (name, key) in [("classic", 11), ("KIP-848", 68), ("KIP-1071", 88)] {
        println!("{name}: {:?}", conn.broker_versions(key));
    }
}
