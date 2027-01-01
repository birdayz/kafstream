//! Compare the two batched upserts through the same local Postgres connection.

use std::time::{Duration, Instant};

use kafstream::Result;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::ImageExt;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use tokio_postgres::binary_copy::BinaryCopyInWriter;
use tokio_postgres::types::{ToSql, Type};
use tokio_postgres::{NoTls, Transaction};

#[tokio::test]
#[ignore = "short local comparison; requires Docker"]
async fn unnest_and_copy() -> Result<()> {
    let pg = Postgres::default().with_tag("17-alpine").start().await?;
    let port = pg.get_host_port_ipv4(5432).await?;
    let url = format!("postgres://postgres:postgres@127.0.0.1:{port}/postgres");
    let (mut client, connection) = tokio_postgres::connect(&url, NoTls).await?;
    let driver = tokio::spawn(connection);
    client
        .batch_execute(
            "CREATE TABLE dest(key bytea PRIMARY KEY, value bytea, event_time bigint);
         CREATE TEMP TABLE tmp (LIKE dest) ON COMMIT DELETE ROWS",
        )
        .await?;
    for size in [128, 1024, 8192] {
        let keys: Vec<_> = (0i64..size).map(i64::to_be_bytes).collect();
        let keys: Vec<&[u8]> = keys.iter().map(|b| &b[..]).collect();
        let values = vec![&[1u8; 128][..]; size as usize];
        let times = vec![123i64; size as usize];
        let unnest = client
            .prepare(
                "INSERT INTO dest SELECT * FROM UNNEST($1::bytea[], $2::bytea[], $3::bigint[])
             ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value, event_time=EXCLUDED.event_time",
            )
            .await?;
        let merge = client
            .prepare(
                "INSERT INTO dest SELECT * FROM tmp
             ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value, event_time=EXCLUDED.event_time",
            )
            .await?;
        let mut elapsed = [Vec::new(), Vec::new()];
        for trial in 0..10 {
            for method in [trial % 2, 1 - trial % 2] {
                let begin = Instant::now();
                let tx = client.transaction().await?;
                if method == 0 {
                    tx.execute(&unnest, &[&keys, &values, &times]).await?;
                } else {
                    copy(&tx, &keys, &values, &times).await?;
                    tx.execute(&merge, &[]).await?;
                }
                tx.commit().await?;
                if trial > 1 {
                    elapsed[method].push(begin.elapsed());
                }
            }
        }
        let median = |times: &mut Vec<Duration>| {
            times.sort_unstable();
            (times[3] + times[4]).as_secs_f64() * 500.0
        };
        println!(
            "{size:5} rows, median of 8 transactions: UNNEST {:7.2} ms, COPY + merge {:7.2} ms",
            median(&mut elapsed[0]),
            median(&mut elapsed[1])
        );
    }
    driver.abort();
    pg.rm().await?;
    Ok(())
}

async fn copy(tx: &Transaction<'_>, keys: &[&[u8]], values: &[&[u8]], times: &[i64]) -> Result<()> {
    let input = tx.copy_in("COPY tmp FROM STDIN BINARY").await?;
    let writer = BinaryCopyInWriter::new(input, &[Type::BYTEA, Type::BYTEA, Type::INT8]);
    tokio::pin!(writer);
    for ((key, value), at) in keys.iter().zip(values).zip(times) {
        writer
            .as_mut()
            .write(&[key as &(dyn ToSql + Sync), value, at])
            .await?;
    }
    writer.as_mut().finish().await?;
    Ok(())
}
