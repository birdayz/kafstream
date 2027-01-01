//! Logs, metrics and traces get to a collector (X-6 in `docs/spec`).

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::mpsc::{Receiver, channel};
use std::thread;

use kafstream::testing::TestDriver;
use kafstream::{Record, Topic, Topology};
use opentelemetry::global;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::any_value::Value;
use opentelemetry_proto::tonic::resource::v1::Resource;
use prost::Message;

const IN: Topic<String, u64> = Topic::new("in");
const OUT: Topic<String, u64> = Topic::new("out");

/// The body of each request, with its path.
fn collector() -> (String, Receiver<(String, Vec<u8>)>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let (to, requests) = channel();
    thread::spawn(move || {
        for stream in listener.incoming() {
            let to = to.clone();
            thread::spawn(move || {
                let mut stream = BufReader::new(stream.unwrap());
                loop {
                    let mut head = Vec::new();
                    loop {
                        let mut line = String::new();
                        if stream.read_line(&mut line).unwrap_or(0) == 0 {
                            return;
                        }
                        if line == "\r\n" {
                            break;
                        }
                        head.push(line.to_lowercase());
                    }
                    let length = head.iter().find_map(|l| l.strip_prefix("content-length:"));
                    let mut body = vec![0; length.unwrap().trim().parse().unwrap()];
                    stream.read_exact(&mut body).unwrap();
                    let path = head[0].split(' ').nth(1).unwrap().to_owned();
                    to.send((path, body)).unwrap();
                    let answer = "HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n";
                    stream.get_mut().write_all(answer.as_bytes()).unwrap();
                }
            });
        }
    });
    (address, requests)
}

fn service(resource: Option<Resource>) -> String {
    let all: BTreeMap<_, _> = (resource.unwrap().attributes.into_iter())
        .map(|a| (a.key, a.value.unwrap().value.unwrap()))
        .collect();
    assert!(all.contains_key("service.instance.id"));
    match &all["service.name"] {
        Value::StringValue(name) => name.clone(),
        other => panic!("{other:?}"),
    }
}

/// As users write it.
#[tracing::instrument]
fn seen(n: u64) -> u64 {
    tracing::warn!("this is {n}");
    n
}

#[test]
fn everything_gets_to_the_collector() {
    let (address, requests) = collector();
    // SAFETY: there are no other threads that use the environment.
    unsafe { std::env::set_var("OTEL_EXPORTER_OTLP_ENDPOINT", address) };
    let telemetry = kafstream_otel::init("orders").unwrap();

    let t = Topology::new("app");
    t.stream(IN).map(seen).to(OUT);
    let mut app = TestDriver::new(t);
    let trace = "0af7651916cd43dd8448eb211c80319c";
    let mut record = Record::new("a", 1u64);
    let parent = format!("00-{trace}-b7ad6b7169203331-01");
    record.headers.insert("traceparent", parent);
    record.headers.insert("baggage", "tenant=blue");
    app.send_record(IN, record);
    let out = app.received_records(OUT);
    let sent = |name: &str| str::from_utf8(out[0].headers.get(name).unwrap()).unwrap();
    assert!(sent("traceparent").starts_with(&format!("00-{trace}-")));
    assert_eq!(sent("baggage"), "tenant=blue");
    global::meter("test")
        .u64_counter("seen")
        .build()
        .add(1, &[]);
    drop(telemetry);

    let trace = u128::from_str_radix(trace, 16).unwrap().to_be_bytes();
    let mut seen = Vec::new();
    let mut ids = BTreeMap::new();
    let mut logged_in = Vec::new();
    for (path, body) in requests.try_iter() {
        match path.as_str() {
            "/v1/traces" => {
                let all = ExportTraceServiceRequest::decode(&body[..]).unwrap();
                for of in all.resource_spans {
                    assert_eq!(service(of.resource), "orders");
                    let spans = of.scope_spans.into_iter().flat_map(|s| s.spans);
                    seen.extend(spans.map(|s| {
                        assert_eq!(s.trace_id, trace);
                        ids.insert(s.name.clone(), (s.span_id, s.parent_span_id));
                        format!("span {}", s.name)
                    }));
                }
            }
            "/v1/metrics" => {
                let all = ExportMetricsServiceRequest::decode(&body[..]).unwrap();
                for of in all.resource_metrics {
                    assert_eq!(service(of.resource), "orders");
                    let metrics = of.scope_metrics.into_iter().flat_map(|s| s.metrics);
                    seen.extend(metrics.map(|m| format!("metric {}", m.name)));
                }
            }
            "/v1/logs" => {
                let all = ExportLogsServiceRequest::decode(&body[..]).unwrap();
                for of in all.resource_logs {
                    assert_eq!(service(of.resource), "orders");
                    let logs = of.scope_logs.into_iter().flat_map(|s| s.log_records);
                    seen.extend(logs.map(|l| {
                        assert_eq!(l.trace_id, trace);
                        logged_in = l.span_id;
                        format!("log {:?}", l.body.unwrap().value.unwrap())
                    }));
                }
            }
            other => panic!("{other}"),
        }
    }
    seen.sort();
    let log = "log StringValue(\"this is 1\")";
    let all = [
        log,
        "metric seen",
        "span process in",
        "span seen",
        "span send out",
    ];
    assert_eq!(seen, all);
    // The span of the function is in that of the record, and the log is in that of the function.
    assert_eq!(ids["seen"].1, ids["process in"].0);
    assert_eq!(logged_in, ids["seen"].0);
}
