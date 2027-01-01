use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use anyhow::{Result, bail, ensure};
use tokio_postgres::{Client, NoTls, Statement};

use crate::now_ms;

struct Reader<'a> {
    client: Client,
    query: Statement,
    app: &'a str,
    table: &'a str,
    cursor: BTreeMap<i32, i64>,
}

impl<'a> Reader<'a> {
    async fn new(client: Client, app: &'a str, table: &'a str) -> Result<Self> {
        ensure!(
            !table.is_empty()
                && table.len() <= 63
                && table != "kstreams_progress"
                && table.bytes().enumerate().all(|(i, b)| {
                    b.is_ascii_lowercase() || b == b'_' || i != 0 && b.is_ascii_digit()
                }),
            "invalid Postgres destination name {table:?}: use a lowercase identifier up to 63 bytes"
        );
        // The planner overestimates the recursive probe count and would compile every poll.
        client.batch_execute("SET jit = off").await?;
        let progress = client.query(
            "SELECT writer, checkpoint FROM kstreams_progress WHERE application=$1 AND destination=$2",
            &[&app, &table],
        ).await?;
        let cursor = progress.iter().map(|r| (r.get(0), r.get(1))).collect();
        // Seek directly to each next batch, its last ordinal, and the sampled ordinals.
        let query = client.prepare(&format!(
            "WITH RECURSIVE batches(writer, latest, checkpoint, n) AS (
                SELECT p.writer, p.checkpoint, COALESCE(c.checkpoint, 0), 0::bigint
                FROM kstreams_progress p
                LEFT JOIN UNNEST($3::int[], $4::bigint[]) AS c(writer, checkpoint) USING (writer)
                WHERE p.application = $1 AND p.destination = $2 AND p.checkpoint > COALESCE(c.checkpoint, 0)
                UNION ALL
                SELECT b.writer, b.latest, next.checkpoint, last.ordinal
                FROM batches b
                CROSS JOIN LATERAL (
                    SELECT r.checkpoint FROM \"{table}\" r
                    WHERE r.writer = b.writer
                      AND r.checkpoint > b.checkpoint AND r.checkpoint <= b.latest
                    ORDER BY r.checkpoint LIMIT 1
                ) next
                CROSS JOIN LATERAL (
                    SELECT r.ordinal FROM \"{table}\" r
                    WHERE (r.writer, r.checkpoint) = (b.writer, next.checkpoint)
                    ORDER BY r.ordinal DESC LIMIT 1
                ) last
            )
            SELECT b.writer, b.checkpoint, (extract(epoch FROM sample.event_time) * 1000)::bigint, bounds.hi - bounds.lo
            FROM batches b
            CROSS JOIN LATERAL generate_series(0::bigint, LEAST(b.n, 16) - 1) AS g(i)
            CROSS JOIN LATERAL (
                SELECT g.i * b.n / LEAST(b.n, 16) AS lo, (g.i + 1) * b.n / LEAST(b.n, 16) AS hi
            ) bounds
            CROSS JOIN LATERAL (
                SELECT r.event_time FROM \"{table}\" r
                WHERE (r.writer, r.checkpoint) = (b.writer, b.checkpoint)
                  AND r.ordinal = CASE WHEN g.i = 0 THEN 1 WHEN bounds.hi = b.n THEN b.n
                                      ELSE (bounds.lo + bounds.hi + 1) / 2 END
                LIMIT 1
            ) sample"
        )).await?;
        Ok(Self {
            client,
            query,
            app,
            table,
            cursor,
        })
    }

    async fn poll(&mut self) -> Result<Vec<(i64, u64)>> {
        let (writers, positions): (Vec<_>, Vec<_>) =
            self.cursor.iter().map(|(&w, &n)| (w, n)).unzip();
        let rows = self
            .client
            .query(&self.query, &[&self.app, &self.table, &writers, &positions])
            .await?;
        let mut times = Vec::with_capacity(rows.len());
        for row in rows {
            let epoch = row.get(1);
            let seen = self.cursor.entry(row.get(0)).or_default();
            *seen = (*seen).max(epoch);
            times.push((row.get(2), row.get::<_, i64>(3).try_into()?));
        }
        Ok(times)
    }
}

pub async fn measure(url: &str, app: &str, table: &str, seconds: u64) -> Result<()> {
    let (client, connection) = tokio_postgres::connect(url, NoTls).await?;
    tokio::select! {
        result = connection => {
            result?;
            bail!("Postgres connection closed");
        }
        result = async {
            let reader = Reader::new(client, app, table).await?;
            measure_rows(reader, seconds).await
        } => result,
    }
}

async fn measure_rows(mut reader: Reader<'_>, seconds: u64) -> Result<()> {
    let queries = kafstream::Histogram::default();
    let mut samples = Vec::new();
    let poll = async {
        let mut timer = tokio::time::interval(Duration::from_millis(20));
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            timer.tick().await;
            let started = Instant::now();
            let visible = reader.poll().await?;
            queries.record(started.elapsed());
            let now = now_ms();
            samples.extend(
                visible
                    .into_iter()
                    .map(|(at, n)| (now.saturating_sub(at).max(0), n)),
            );
        }
        #[allow(unreachable_code)]
        anyhow::Ok(())
    };
    if let Ok(result) = tokio::time::timeout(Duration::from_secs(seconds), poll).await {
        result?;
    }
    let rows = samples.iter().map(|&(_, n)| n).sum::<u64>();
    ensure!(rows > 0, "no new rows observed");
    samples.sort_unstable();
    let q = |pct| quantile(&samples, rows, pct);
    println!(
        "input to visible Postgres row (20 ms poll, {} samples of {rows} rows): p50 {} ms, p99 {} ms, max {} ms",
        samples.len(),
        q(50),
        q(99),
        q(100),
    );
    println!(
        "Postgres poll query: p50 {:.2} ms, p99 {:.2} ms, max {:.2} ms",
        queries.quantile(0.5),
        queries.quantile(0.99),
        queries.quantile(1.0),
    );
    Ok(())
}

fn quantile(samples: &[(i64, u64)], rows: u64, pct: u64) -> i64 {
    let rank = (rows * pct).div_ceil(100);
    let mut seen = 0;
    for &(ms, weight) in samples {
        seen += weight;
        if seen >= rank {
            return ms;
        }
    }
    unreachable!("sample weights add up to the number of rows")
}

#[cfg(test)]
mod tests {
    use super::*;
    use kafstream::testing::TestTask;
    use kafstream::{ExactlyOnceSink, SinkRecord, SinkWriter, TaskId, Timestamp, Written};
    use kafstream_postgres::Postgres;
    use testcontainers_modules::postgres::Postgres as Image;
    use testcontainers_modules::testcontainers::ImageExt;
    use testcontainers_modules::testcontainers::runners::AsyncRunner;

    #[test]
    fn quantiles_count_the_rows_each_sample_represents() {
        let samples = [(100, 1), (250, 98), (500, 1)];
        assert_eq!(quantile(&samples, 100, 50), 250);
        assert_eq!(quantile(&samples, 100, 99), 250);
        assert_eq!(quantile(&samples, 100, 100), 500);
    }

    #[tokio::test]
    async fn samples_only_new_committed_batches() -> Result<()> {
        let pg = Image::default().with_tag("17-alpine").start().await?;
        let port = pg.get_host_port_ipv4(5432).await?;
        let url = format!("postgres://postgres:postgres@127.0.0.1:{port}/postgres");
        let db = Postgres::new(&url, "test")?;
        let stream = db.stream("history").await?;
        let other = db.stream("other").await?;
        let other_app = Postgres::new(&url, "other")?.stream("history").await?;
        let task = |app, sink, sub: &str, partition| {
            TestTask::new(
                app,
                sink,
                TaskId {
                    sub: sub.into(),
                    partition,
                },
            )
        };
        let row = |at| SinkRecord {
            key: String::from("key"),
            value: Some(1i64),
            timestamp: Timestamp::from_millis(at),
        };
        let mut first = stream
            .open(task("test", "history", "input", 1).owner().await?)
            .await?;
        let mut second = stream
            .open(task("test", "history", "input", 2).owner().await?)
            .await?;
        let mut third = stream
            .open(task("test", "history", "other", 1).owner().await?)
            .await?;
        assert_eq!(first.write(0, 10, &[row(99)]).await?, Written::Applied);
        let (client, connection) = tokio_postgres::connect(&url, NoTls).await?;
        let driver = tokio::spawn(connection);
        let mut reader = Reader::new(client, "test", "history").await?;
        let jit: String = reader.client.query_one("SHOW jit", &[]).await?.get(0);
        assert_eq!(jit, "off");
        assert!(reader.poll().await?.is_empty());

        let mut sibling = other
            .open(task("test", "other", "input", 1).owner().await?)
            .await?;
        assert_eq!(sibling.write(0, 50, &[row(50)]).await?, Written::Applied);
        let mut sibling = other_app
            .open(task("other", "history", "input", 1).owner().await?)
            .await?;
        assert_eq!(sibling.write(0, 50, &[row(50)]).await?, Written::Applied);
        assert!(reader.poll().await?.is_empty());

        assert_eq!(second.write(0, 7, &[row(131)]).await?, Written::Applied);
        assert_eq!(reader.poll().await?, [(131, 1)]);
        assert!(reader.poll().await?.is_empty());
        assert_eq!(
            first.write(10, 14, &[row(123), row(125)]).await?,
            Written::Applied
        );
        assert_eq!(third.write(0, 8, &[row(122)]).await?, Written::Applied);
        let large: Vec<_> = (1001..=1035).map(row).collect();
        assert_eq!(first.write(14, 17, &large).await?, Written::Applied);
        let mut visible = reader.poll().await?;
        visible.sort_unstable();
        assert_eq!(
            visible,
            [
                (122, 1),
                (123, 1),
                (125, 1),
                (1001, 2),
                (1003, 2),
                (1005, 2),
                (1007, 2),
                (1009, 2),
                (1012, 3),
                (1014, 2),
                (1016, 2),
                (1018, 2),
                (1020, 2),
                (1023, 3),
                (1025, 2),
                (1027, 2),
                (1029, 2),
                (1031, 2),
                (1035, 3),
            ]
        );
        assert!(reader.poll().await?.is_empty());
        driver.abort();
        pg.rm().await?;
        Ok(())
    }
}
