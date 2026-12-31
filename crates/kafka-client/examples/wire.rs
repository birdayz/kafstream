//! How much a connection costs, without a broker that does anything.
//!
//! `cargo run --release -p kafka-client --example wire -- serve <port>` answers each request at once.
//! `... --example wire -- <port> <requests at a time> <bytes> [seconds] [threads]` sends `Produce` requests to it on one
//! connection. Compare the time of the processor, for example with `/usr/bin/time`: the rest depends on the machine.

use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use kafka_client::client::{Client, Lane};
use kafka_client::{Error, Result};
use kafka_protocol::messages::api_versions_response::ApiVersion;
use kafka_protocol::messages::metadata_response::MetadataResponseBroker;
use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
use kafka_protocol::messages::{
    ApiKey, ApiVersionsResponse, MetadataResponse, ProduceRequest, ProduceResponse, ResponseHeader,
};
use kafka_protocol::protocol::{Encodable, StrBytes};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::Instant;

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let number = |i: usize, default: usize| {
        args.get(i)
            .map_or(default, |a| a.parse().expect("a number"))
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(number(4, 4))
        .enable_all()
        .build()?;
    if args[0] == "serve" {
        return runtime.block_on(serve(number(1, 9092) as i32));
    }
    runtime.block_on(send(
        number(0, 9092),
        number(1, 1),
        number(2, 100),
        Duration::from_secs(number(3, 5) as u64),
    ))
}

async fn send(port: usize, at_a_time: usize, bytes: usize, time: Duration) -> Result<()> {
    let client = Client::connect(&format!("127.0.0.1:{port}"), "bench").await?;
    let conn = client.conn(0, Lane::Control).await?;
    let batch = Bytes::from(vec![b'x'; bytes]);
    let end = Instant::now() + time;
    let mut running = Vec::new();
    for _ in 0..at_a_time {
        let (conn, batch) = (conn.clone(), batch.clone());
        running.push(tokio::spawn(async move {
            let mut n = 0u64;
            while Instant::now() < end {
                send_one(&conn, &batch).await?;
                n += 1;
            }
            Ok::<_, Error>(n)
        }));
    }
    let mut n = 0;
    for r in running {
        n += r.await.map_err(Error::protocol)??;
    }
    println!(
        "{at_a_time} at a time, {bytes} bytes: {:.0} requests/s, {:.0} MB/s",
        n as f64 / time.as_secs_f64(),
        n as f64 * bytes as f64 / time.as_secs_f64() / 1e6
    );
    Ok(())
}

/// As one piece if it is small, and otherwise without a copy.
async fn send_one(conn: &kafka_client::conn::Conn, batch: &Bytes) -> Result<()> {
    let request = |batch: Bytes| {
        let partition = PartitionProduceData::default().with_records(Some(batch));
        let topic = TopicProduceData::default()
            .with_name(StrBytes::from_static_str("topic").into())
            .with_partition_data(vec![partition]);
        ProduceRequest::default()
            .with_acks(-1)
            .with_timeout_ms(30_000)
            .with_topic_data(vec![topic])
    };
    if batch.len() >= 10_000 {
        // Everything up to the length of the batch, and nothing behind it in this version.
        let mut head = BytesMut::new();
        request(Bytes::new())
            .encode(&mut head, 8)
            .map_err(Error::protocol)?;
        head.truncate(head.len() - 4);
        head.put_i32(batch.len() as i32);
        let parts = vec![head.freeze(), batch.clone()];
        let reply = conn.start_parts::<ProduceRequest>(8, parts, Duration::from_secs(30))?;
        return reply.recv().await.map(drop);
    }
    conn.send(&request(batch.clone()), 9)?
        .recv()
        .await
        .map(drop)
}

async fn serve(port: i32) -> Result<()> {
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", port as u16)).await?;
    loop {
        let (stream, _) = listener.accept().await?;
        tokio::spawn(async move {
            if let Err(e) = answer(stream, port).await {
                eprintln!("connection ends: {e}");
            }
        });
    }
}

async fn answer(mut stream: TcpStream, port: i32) -> std::io::Result<()> {
    stream.set_nodelay(true)?;
    let mut buf = vec![0; 1 << 20];
    let (mut have, mut out) = (0, BytesMut::new());
    loop {
        let n = stream.read(&mut buf[have..]).await?;
        if n == 0 {
            return Ok(());
        }
        have += n;
        let mut at = 0;
        while have - at >= 12 {
            let number = |i: usize| i32::from_be_bytes(buf[i..i + 4].try_into().expect("4"));
            let (len, api, id) = (number(at) as usize, number(at + 4), number(at + 8));
            let (api, version) = ((api >> 16) as i16, api as i16);
            put_answer(&mut out, api, version, id, port);
            let there = have - at - 4;
            if there < len {
                // The rest of it does not matter.
                let rest = (len - there) as u64;
                let mut rest = (&mut stream).take(rest);
                while rest.read(&mut buf).await? > 0 {}
                at = have;
                break;
            }
            at += 4 + len;
        }
        buf.copy_within(at..have, 0);
        have -= at;
        stream.write_all(&out).await?;
        out.clear();
    }
}

fn put_answer(out: &mut BytesMut, api: i16, version: i16, id: i32, port: i32) {
    let begin = out.len();
    out.put_i32(0);
    let api = ApiKey::try_from(api).expect("a known request");
    ResponseHeader::default()
        .with_correlation_id(id)
        .encode(out, api.response_header_version(version))
        .expect("a header");
    let result = match api {
        ApiKey::ApiVersions => {
            let known = [ApiKey::Produce, ApiKey::Metadata, ApiKey::ApiVersions].map(|api| {
                ApiVersion::default()
                    .with_api_key(api as i16)
                    .with_min_version(api.valid_versions().min)
                    .with_max_version(api.valid_versions().max)
            });
            ApiVersionsResponse::default()
                .with_api_keys(known.into())
                .encode(out, version)
        }
        ApiKey::Metadata => MetadataResponse::default()
            .with_brokers(vec![
                MetadataResponseBroker::default()
                    .with_host(StrBytes::from_static_str("127.0.0.1"))
                    .with_port(port),
            ])
            .encode(out, version),
        _ => ProduceResponse::default().encode(out, version),
    };
    result.expect("an answer");
    let len = (out.len() - begin - 4) as i32;
    out[begin..begin + 4].copy_from_slice(&len.to_be_bytes());
}
