use std::time::Duration;

use kstreams::testing::{TestTask, check_sink};
use kstreams::{
    ExactlyOnceSink, Result, SinkRecord, SinkWriter, TaskId, Timestamp, Value, Written,
};
use kstreams_postgres::Postgres;
use testcontainers_modules::postgres::Postgres as Image;
use testcontainers_modules::testcontainers::ImageExt;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use tokio_postgres::NoTls;

fn item(key: &str, value: Option<u64>, at: i64) -> SinkRecord<String, u64> {
    SinkRecord {
        key: key.into(),
        value,
        timestamp: Timestamp::from_millis(at),
    }
}

#[tokio::test]
async fn append_upsert_and_progress_are_atomic() -> Result<()> {
    let pg = Image::default().with_tag("17-alpine").start().await?;
    let port = pg.get_host_port_ipv4(5432).await?;
    let url = format!("postgres://postgres:postgres@127.0.0.1:{port}/postgres");
    let db = Postgres::new(&url, "test")?;
    let stream = db.stream("history").await?;
    let table = db.table("totals").await?;
    let task = |sink, partition| {
        let sub = "input".into();
        TestTask::new("test", sink, TaskId { sub, partition })
    };
    let first = task("history", 1);
    let (mut client, connection) = tokio_postgres::connect(&url, NoTls).await?;
    let driver = tokio::spawn(connection);
    let read = || async {
        let rows = client
            .query(
                "SELECT key, value, event_time FROM history ORDER BY checkpoint, ordinal",
                &[],
            )
            .await?;
        rows.iter()
            .map(|r| {
                let key = String::read(r.get::<_, &[u8]>(0))?;
                let value = u64::read(r.get::<_, &[u8]>(1))?;
                Ok(item(&key, Some(value), r.get(2)))
            })
            .collect()
    };
    let a = [item("a", Some(10), 123), item("b", Some(20), 125)];
    let b = [item("a", Some(11), 131)];
    check_sink(&stream, &first, &a, &b, read).await?;
    let mut writer = stream.open(first.owner().await?).await?;
    // The failed append has taken the progress lock but may not leave its number behind.
    assert!(writer.write(10, 11, &[item("b", None, 132)]).await.is_err());
    assert_eq!(writer.position().await?, 10);

    let mut before = db.stream_end("history").await?;
    let mut second = stream.open(task("history", 2).owner().await?).await?;
    assert_eq!(second.write(0, 7, &b).await?, Written::Applied);
    assert_eq!(db.visible_times("history", &mut before).await?, [131]);
    assert!(db.visible_times("history", &mut before).await?.is_empty());
    assert_eq!(writer.write(10, 14, &a).await?, Written::Applied);
    let mut times = db.visible_times("history", &mut before).await?;
    times.sort_unstable();
    assert_eq!(times, [123, 125]);

    let mut second_owner = stream.open(first.owner().await?).await?;
    // Cancel a request after it has moved progress inside a transaction, but before the rows can
    // appear. The separate connection still sees the previous committed state.
    let lock = client.transaction().await?;
    lock.batch_execute("LOCK TABLE history IN ACCESS EXCLUSIVE MODE")
        .await?;
    let cancelled = async {
        let write = writer.write(14, 17, &b);
        tokio::pin!(write);
        let (monitor, connection) = tokio_postgres::connect(&url, NoTls).await?;
        let monitor_driver = tokio::spawn(connection);
        let waiting = async {
            loop {
                let blocked: bool = monitor.query_one("SELECT EXISTS (SELECT FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE 'INSERT INTO %history%')", &[]).await?.get(0);
                if blocked {
                    break;
                }
                tokio::task::yield_now().await;
            }
            Ok::<_, anyhow::Error>(())
        };
        tokio::select! {
            biased;
            r = &mut write => panic!("the locked write finished: {r:?}"),
            r = tokio::time::timeout(Duration::from_secs(10), waiting) => r??,
        }
        assert_eq!(second_owner.position().await?, 14);
        monitor_driver.abort();
        Ok::<_, anyhow::Error>(())
    };
    cancelled.await?;
    lock.rollback().await?;
    // Once the cancelled transaction resolves, a retry catches up once.
    let _ = writer.write(14, 17, &b).await?;
    assert_eq!(writer.position().await?, 17);
    assert_eq!(db.visible_times("history", &mut before).await?, [131]);

    let mut totals = table.open(task("totals", 1).owner().await?).await?;
    assert_eq!(totals.write(0, 4, &a).await?, Written::Applied);
    let next = [
        item("a", Some(11), 131),
        item("a", Some(12), 132),
        item("b", None, 133),
    ];
    assert_eq!(totals.write(4, 9, &next).await?, Written::Applied);
    assert_eq!(totals.write(0, 4, &a).await?, Written::Stale);
    assert_eq!(totals.position().await?, 9);
    let rows = client
        .query("SELECT key, value, event_time FROM totals", &[])
        .await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<_, &[u8]>(0), b"a");
    assert_eq!(u64::read(rows[0].get(1))?, 12);
    assert_eq!(rows[0].get::<_, i64>(2), 132);
    driver.abort();
    pg.rm().await?;
    Ok(())
}
