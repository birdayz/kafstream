//! A trace goes on through an application (X-2 in `docs/spec`).

use std::sync::OnceLock;
use std::time::Duration;

use kstreams::opentelemetry::global;
use kstreams::opentelemetry::trace::{Status, Tracer};
use kstreams::testing::TestDriver;
use kstreams::{OnError, Record, Store, Topic, Topology};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider, SpanData};

const IN: Topic<String, u64> = Topic::new("in");
const OUT: Topic<String, u64> = Topic::new("out");
const DEAD: Topic<String, u64> = Topic::new("dead");
const SUMS: Store<String, u64> = Store::new("sums");

const CALLER: &str = "b7ad6b7169203331";

/// The spans of a trace, in the order in which they ended. All tests of this file share the exporter.
fn spans(trace: &str) -> Vec<SpanData> {
    let all = exporter().get_finished_spans().unwrap();
    let of = |s: &SpanData| s.span_context.trace_id().to_string() == trace;
    all.into_iter().filter(of).collect()
}

fn exporter() -> &'static InMemorySpanExporter {
    static EXPORTER: OnceLock<InMemorySpanExporter> = OnceLock::new();
    EXPORTER.get_or_init(|| {
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder().with_simple_exporter(exporter.clone());
        global::set_tracer_provider(provider.build());
        exporter
    })
}

fn parent(trace: &str, span: &str) -> String {
    format!("00-{trace}-{span}-01")
}

fn traced(n: u64, parent: &str) -> Record<String, u64> {
    let mut record = Record::new("a", n);
    record.headers.insert("traceparent", parent);
    record.headers.insert("other", "stays");
    record
}

fn header<K, V>(record: &Record<K, V>, name: &str) -> Option<String> {
    let value = record.headers.get(name)?;
    Some(String::from_utf8(value.to_vec()).unwrap())
}

#[test]
fn each_step_is_the_child_of_the_one_before() {
    exporter();
    let trace = "00000000000000000000000000000001";
    let t = Topology::new("app");
    t.stream(IN)
        .key_by("by-number", |n| n.to_string())
        .map_async(4, (), async |(), n| {
            tokio::time::sleep(Duration::from_millis(2)).await;
            global::tracer("test").in_span("lookup", |_| Ok(n + 1))
        })
        .map(|n| global::tracer("test").in_span("after", |_| n * 2))
        .to(OUT);
    let mut app = TestDriver::new(t);
    app.send(IN, "a", 5u64);
    app.send_record(IN, traced(1, &parent(trace, CALLER)));
    app.send_record(IN, traced(7, "00-nonsense"));

    let out = app.received_records(OUT);
    let values: Vec<_> = out.iter().map(|r| (r.key().as_str(), r.value)).collect();
    let expected = [("5", 12), ("1", 4), ("7", 16)];
    assert_eq!(values, expected);
    let spans = spans(trace);
    let named = |name: &str| {
        let found = spans.iter().find(|s| s.name == name);
        let found = found.unwrap_or_else(|| panic!("no {name} in {spans:?}"));
        let id = found.span_context.span_id().to_string();
        (id, found.parent_span_id.to_string())
    };
    assert_eq!(spans.len(), 4);
    let (first, of) = named("process in");
    assert_eq!(of, CALLER);
    let (second, of) = named("process app-by-number-repartition");
    assert_eq!(of, first);
    assert_eq!(named("lookup").1, second);
    assert_eq!(named("after").1, second);
    assert_eq!(header(&out[0], "traceparent"), None);
    assert_eq!(header(&out[1], "traceparent"), Some(parent(trace, &second)));
    assert_eq!(header(&out[1], "other").as_deref(), Some("stays"));
    assert_eq!(
        header(&out[2], "traceparent").as_deref(),
        Some("00-nonsense")
    );
}

#[test]
fn an_error_is_in_the_trace_and_the_record_stays_as_it_was() {
    exporter();
    let trace = "00000000000000000000000000000002";
    let t = Topology::new("app");
    t.on_error(OnError::dead_letters("dead"));
    t.stream(IN)
        .try_map(|n| {
            kstreams::Result::Ok(match n {
                13 => Err(std::io::Error::other("unlucky"))?,
                n => n,
            })
        })
        .to(OUT);
    let mut app = TestDriver::new(t);
    app.send_record(IN, traced(13, &parent(trace, CALLER)));
    app.send(IN, "a", 1u64);
    let spans = spans(trace);
    let [span] = &spans[..] else {
        panic!("{spans:?}")
    };
    let Status::Error { description } = &span.status else {
        panic!("{span:?}")
    };
    assert_eq!(description, "unlucky");
    let dead = app.received_records(DEAD);
    assert_eq!(header(&dead[0], "traceparent"), Some(parent(trace, CALLER)));
    // The next one has nothing to do with it.
    assert_eq!(header(&app.received_records(OUT)[0], "traceparent"), None);
}

#[test]
fn a_record_ends_after_its_last_call() {
    exporter();
    let trace = "00000000000000000000000000000004";
    let t = Topology::new("app");
    t.on_error(OnError::Skip);
    t.stream(IN)
        .map_async(4, (), async |(), n| {
            tokio::time::sleep(Duration::from_millis(20)).await;
            kstreams::Result::<u64>::Err(std::io::Error::other(format!("no {n}")).into())
        })
        .to(OUT);
    let mut app = TestDriver::new(t);
    app.send_record(IN, traced(1, &parent(trace, CALLER)));
    let spans = spans(trace);
    let [span] = &spans[..] else {
        panic!("{spans:?}")
    };
    let Status::Error { description } = &span.status else {
        panic!("{span:?}")
    };
    assert_eq!(description, "map_async: no 1");
    let took = span.end_time.duration_since(span.start_time).unwrap();
    assert!(took >= Duration::from_millis(20), "{took:?}");
}

#[test]
fn results_with_state_belong_to_the_record_that_changed_them() {
    exporter();
    let trace = "00000000000000000000000000000003";
    let t = Topology::new("app");
    t.stream(IN).reduce(SUMS, |a, b| a + b).changes().to(OUT);
    let mut app = TestDriver::new(t);
    app.send(IN, "a", 1u64);
    app.send_record(IN, traced(2, &parent(trace, CALLER)));
    app.send(IN, "a", 3u64);
    let out = app.received_records(OUT);
    assert_eq!(out.iter().map(|r| r.value).collect::<Vec<_>>(), [1, 3, 6]);
    let span = spans(trace)[0].span_context.span_id().to_string();
    let parents: Vec<_> = out.iter().map(|r| header(r, "traceparent")).collect();
    assert_eq!(parents, [None, Some(parent(trace, &span)), None]);
}
