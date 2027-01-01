//! A trace goes on through an application, as the semantic conventions of OpenTelemetry want it (X-2 in `docs/spec`).

use std::collections::HashMap;
use std::sync::OnceLock;
use std::time::Duration;

use kafstream::opentelemetry::trace::{SpanKind, Status, Tracer};
use kafstream::opentelemetry::{Value, global};
use kafstream::testing::TestDriver;
use kafstream::{OnError, Record, Store, Topic, Topology};
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider, SpanData};

const IN: Topic<String, u64> = Topic::new("in");
const OUT: Topic<String, u64> = Topic::new("out");
const DEAD: Topic<String, u64> = Topic::new("dead");
const SUMS: Store<String, u64> = Store::new("sums");

const CALLER: &str = "b7ad6b7169203331";

/// The spans of a trace by their name. All tests of this file share the exporter.
struct Spans(HashMap<String, SpanData>);

impl Spans {
    fn of(trace: u64) -> Self {
        let all = exporter().get_finished_spans().unwrap().into_iter();
        let mine = all.filter(|s| s.span_context.trace_id().to_string() == id(trace));
        let mut spans = HashMap::new();
        for s in mine {
            let twice = spans.insert(s.name.to_string(), s);
            assert!(twice.is_none(), "{twice:?}");
        }
        Spans(spans)
    }

    fn names(&self) -> Vec<&str> {
        let mut names: Vec<_> = self.0.keys().map(String::as_str).collect();
        names.sort();
        names
    }

    #[track_caller]
    fn get(&self, name: &str) -> &SpanData {
        let found = self.0.get(name);
        found.unwrap_or_else(|| panic!("{name} is not in {:?}", self.names()))
    }

    fn id(&self, name: &str) -> String {
        self.get(name).span_context.span_id().to_string()
    }

    fn parent(&self, name: &str) -> String {
        self.get(name).parent_span_id.to_string()
    }

    fn links(&self, name: &str) -> Vec<String> {
        let links = self.get(name).links.iter();
        links
            .map(|l| l.span_context.span_id().to_string())
            .collect()
    }

    fn error(&self, name: &str) -> String {
        match &self.get(name).status {
            Status::Error { description } => description.to_string(),
            other => panic!("{other:?}"),
        }
    }

    fn attribute(&self, name: &str, key: &str) -> Option<Value> {
        let mut all = self.get(name).attributes.iter();
        Some(all.find(|a| a.key.as_str() == key)?.value.clone())
    }
}

fn exporter() -> &'static InMemorySpanExporter {
    static EXPORTER: OnceLock<InMemorySpanExporter> = OnceLock::new();
    EXPORTER.get_or_init(|| {
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder().with_simple_exporter(exporter.clone());
        global::set_tracer_provider(provider.build());
        global::set_text_map_propagator(TraceContextPropagator::new());
        exporter
    })
}

fn id(trace: u64) -> String {
    format!("{trace:032x}")
}

/// The header of a trace that somebody wants to see.
fn parent(trace: u64, span: &str) -> String {
    format!("00-{}-{span}-01", id(trace))
}

fn with(n: u64, parent: &str) -> Record<String, u64> {
    let mut record = Record::new("a", n);
    record.headers.insert("traceparent", parent);
    record.headers.insert("other", "stays");
    record
}

fn traced(n: u64, trace: u64) -> Record<String, u64> {
    with(n, &parent(trace, CALLER))
}

fn header<K, V>(record: &Record<K, V>, name: &str) -> Option<String> {
    let value = record.headers.get(name)?;
    Some(String::from_utf8(value.to_vec()).unwrap())
}

fn topology() -> Topology {
    exporter();
    Topology::new("app")
}

#[test]
fn each_step_is_the_child_of_the_one_before() {
    let t = topology();
    t.stream(IN)
        .repartition_by("by-number", |n| n.to_string())
        .map_async(4, (), async |(), n| {
            tokio::time::sleep(Duration::from_millis(2)).await;
            global::tracer("test").in_span("lookup", |_| Ok(n + 1))
        })
        .map(|n| global::tracer("test").in_span("after", |_| n * 2))
        .to(OUT);
    let mut app = TestDriver::new(t);
    app.send_record(IN, traced(1, 1));
    app.send_record(IN, with(7, "00-nonsense"));

    let out = app.received_records(OUT);
    let values: Vec<_> = out.iter().map(|r| (r.key().as_str(), r.value)).collect();
    assert_eq!(values, [("1", 4), ("7", 16)]);
    let spans = Spans::of(1);
    assert_eq!(spans.0.len(), 6);
    let repartition = "app-by-number-repartition";
    let steps = [
        "process in".to_string(),
        format!("send {repartition}"),
        format!("process {repartition}"),
        "send out".to_string(),
    ];
    let mut before = CALLER.to_string();
    for (i, step) in steps.iter().enumerate() {
        assert_eq!(spans.parent(step), before, "{step}");
        let is_process = i % 2 == 0;
        let (kind, links) = match is_process {
            // The conventions want both.
            true => (SpanKind::Consumer, vec![before]),
            false => (SpanKind::Producer, vec![]),
        };
        assert_eq!(spans.get(step).span_kind, kind, "{step}");
        assert_eq!(spans.links(step), links, "{step}");
        before = spans.id(step);
    }
    for own in ["lookup", "after"] {
        assert_eq!(spans.parent(own), spans.id(&steps[2]));
    }
    // Whoever reads it goes on from there.
    assert_eq!(header(&out[0], "traceparent"), Some(parent(1, &before)));
    assert_eq!(header(&out[0], "other").as_deref(), Some("stays"));
    let said = |name: &str, key: &str| spans.attribute(name, key).map(|v| v.to_string());
    for (key, value) in [
        ("messaging.system", "kafka"),
        ("messaging.operation.name", "process"),
        ("messaging.operation.type", "process"),
        ("messaging.destination.name", "in"),
        ("messaging.destination.partition.id", "0"),
        ("messaging.kafka.offset", "0"),
        ("messaging.kafka.message.key", "a"),
    ] {
        assert_eq!(said("process in", key).as_deref(), Some(value), "{key}");
    }
    // Those without a trace stay as they are.
    assert_eq!(
        header(&out[1], "traceparent").as_deref(),
        Some("00-nonsense")
    );
}

/// The writer of the record decides, for everything that comes after it.
#[test]
fn a_trace_that_nobody_wants_to_see_has_no_spans() {
    let t = topology();
    let numbers = t.stream(IN).map(|n| {
        global::tracer("test").in_span("own", |_| ());
        n
    });
    numbers.clone().to(OUT);
    numbers.reduce(SUMS, |a, b| a + b).changes().to(DEAD);
    let mut app = TestDriver::new(t);
    let not_sampled = format!("00-{}-{CALLER}-00", id(2));
    app.send_record(IN, with(1, &not_sampled));
    assert!(Spans::of(2).0.is_empty());
    let out = [app.received_records(OUT), app.received_records(DEAD)];
    for r in out.iter().flatten() {
        assert_eq!(header(r, "traceparent").as_ref(), Some(&not_sampled));
    }
    assert_eq!(out.map(|o| o.len()), [1, 1]);
}

/// Whoever sets the header has a reason. The conventions say that it stays, and that the span is linked to it.
#[test]
fn a_context_of_somebody_else_stays() {
    let t = topology();
    let other = parent(6, "00000000000000aa");
    let set = other.clone();
    t.stream(IN)
        .records()
        .map(move |mut r| {
            r.headers.insert("traceparent", &set);
            r
        })
        .values()
        .to(OUT);
    let mut app = TestDriver::new(t);
    app.send_record(IN, traced(1, 6));
    let out = app.received_records(OUT);
    assert_eq!(header(&out[0], "traceparent"), Some(other));
    let spans = Spans::of(6);
    assert_eq!(spans.parent("send out"), spans.id("process in"));
    assert_eq!(spans.links("send out"), ["00000000000000aa"]);
    assert_eq!(spans.get("send out").span_kind, SpanKind::Client);
}

#[test]
fn an_error_is_in_the_trace_and_the_dead_letter_too() {
    let t = topology();
    t.on_error(OnError::dead_letters("dead"));
    t.stream(IN)
        .try_map(|n| {
            kafstream::Result::Ok(match n {
                13 => Err(std::io::Error::other("unlucky"))?,
                n => n,
            })
        })
        .to(OUT);
    let mut app = TestDriver::new(t);
    app.send_record(IN, traced(13, 3));
    app.send(IN, "a", 1u64);
    let dead = app.received_records(DEAD);
    let spans = Spans::of(3);
    let sent = parent(3, &spans.id("send dead"));
    assert_eq!(header(&dead[0], "traceparent"), Some(sent));
    assert_eq!(spans.names(), ["process in", "send dead"]);
    assert_eq!(spans.error("process in"), "unlucky");
    let kind = spans.attribute("process in", "error.type");
    assert_eq!(kind, Some("_OTHER".into()));
    assert_eq!(spans.parent("send dead"), spans.id("process in"));
    // The next one has nothing to do with it.
    let out = app.received_records(OUT);
    assert_eq!(header(&out[0], "traceparent"), None);
}

#[test]
fn a_record_ends_after_its_last_call() {
    let t = topology();
    t.on_error(OnError::Skip);
    t.stream(IN)
        .map_async(4, (), async |(), n| {
            tokio::time::sleep(Duration::from_millis(20)).await;
            kafstream::Result::<u64>::Err(std::io::Error::other(format!("no {n}")).into())
        })
        .to(OUT);
    let mut app = TestDriver::new(t);
    app.send_record(IN, traced(1, 4));
    let spans = Spans::of(4);
    assert_eq!(spans.names(), ["process in"]);
    assert_eq!(spans.error("process in"), "map_async: no 1");
    let span = spans.get("process in");
    let took = span.end_time.duration_since(span.start_time).unwrap();
    assert!(took >= Duration::from_millis(20), "{took:?}");
}

#[test]
fn results_with_state_belong_to_the_record_that_changed_them() {
    let t = topology();
    t.stream(IN).reduce(SUMS, |a, b| a + b).changes().to(OUT);
    let mut app = TestDriver::new(t);
    app.send(IN, "a", 1u64);
    app.send_record(IN, traced(2, 5));
    app.send(IN, "a", 3u64);
    let out = app.received_records(OUT);
    assert_eq!(out.iter().map(|r| r.value).collect::<Vec<_>>(), [1, 3, 6]);
    let spans = Spans::of(5);
    assert_eq!(spans.parent("send out"), spans.id("process in"));
    let sent = parent(5, &spans.id("send out"));
    let parents: Vec<_> = out.iter().map(|r| header(r, "traceparent")).collect();
    assert_eq!(parents, [None, Some(sent), None]);
}

/// A table is written once per checkpoint. A span has one parent, and links to everything else that it comes from.
#[test]
fn a_result_of_several_records_is_linked_to_all_of_them() {
    for has_store in [true, false] {
        let base = if has_store { 10 } else { 20 };
        let t = topology();
        let sums = t.stream(IN).reduce(SUMS, |a, b| a + b);
        match has_store {
            true => sums.to(OUT),
            // It has no state of its own, so it finds out in another way what has changed.
            false => {
                let none = t.table("none", Topic::<String, u64>::new("none"));
                sums.left_join(&none, |n, _| *n).to(OUT)
            }
        };
        let mut app = TestDriver::new(t);
        for i in 1..=3 {
            app.send_record(IN, traced(1, base + i));
            app.send(IN, "b", 1u64);
        }
        // That is not its trace, but it is in the sum.
        app.send(IN, "a", 1u64);
        let out = app.received_records(OUT);
        let mut values: Vec<_> = out.iter().map(|r| (r.key().as_str(), r.value)).collect();
        values.sort();
        assert_eq!(values, [("a", 4), ("b", 3)]);
        let [first, second, last] = [1, 2, 3].map(|i| Spans::of(base + i));
        for s in [&first, &second] {
            assert_eq!(s.names(), ["process in"]);
        }
        assert_eq!(last.parent("send out"), last.id("process in"));
        let linked = [&first, &second].map(|s| s.id("process in"));
        assert_eq!(last.links("send out"), linked);
        let of = |key: &str| out.iter().find(|r| r.key() == key).unwrap();
        let sent = parent(base + 3, &last.id("send out"));
        assert_eq!(header(of("a"), "traceparent"), Some(sent));
        assert_eq!(header(of("b"), "traceparent"), None);
        // The next checkpoint has nothing to do with them.
        app.send(IN, "a", 1u64);
        assert_eq!(header(&app.received_records(OUT)[0], "traceparent"), None);
    }
}
