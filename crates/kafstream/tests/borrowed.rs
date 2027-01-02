//! Read a Prost writer's messages as Buffa views, including after a wait.
use std::future::poll_fn;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::task::Poll;

use buffa_types::Any;
use kafstream::testing::TestDriver;
use kafstream::{Context, OnError, Processor, Record, Result, State, Stores, Topic, Topology};
use prost_types::Any as ProstAny;

const EVENTS: Topic<String, Any> = Topic::new("events");
const WRITER: Topic<String, ProstAny> = Topic::new("events");
const WIRE: Topic<String, Vec<u8>> = Topic::new("events");
const NAMES: Topic<String, String> = Topic::new("names");
const SIZES: Topic<String, u64> = Topic::new("sizes");

fn event(name: &str, bytes: &[u8]) -> ProstAny {
    ProstAny {
        type_url: name.into(),
        value: bytes.to_vec(),
    }
}

#[test]
fn project_and_aggregate_views() {
    let t = Topology::new("sizes");
    let events = t.stream(EVENTS).filter(|e| e.type_url.starts_with("shop/"));
    events
        .clone()
        .map(|e| {
            let name: &str = e.type_url;
            let payload: &[u8] = e.value;
            event(name, payload)
        })
        .to(Topic::<String, ProstAny>::new("selected"));
    events
        .aggregate("bytes", |sum: &mut u64, e| {
            let payload: &[u8] = e.value;
            *sum += payload.len() as u64;
        })
        .to(SIZES);

    let mut app = TestDriver::new(t);
    let order = event("shop/Order", &[0, 255]);
    let item = event("shop/Item", &[8]);
    app.send(WRITER, "a", order.clone());
    app.send(WRITER, "a", event("other/Item", &[7]));
    app.send(WRITER, "a", item.clone());
    assert_eq!(app.received(SIZES), [("a".into(), 3)]);
    assert_eq!(
        app.received(Topic::<String, ProstAny>::new("selected")),
        [("a".into(), order), ("a".into(), item)]
    );
}

#[test]
fn owned_reader_moves_the_string() {
    let t = Topology::new("owned");
    t.stream(EVENTS.owned()).map(|e: Any| e.type_url).to(NAMES);
    let mut app = TestDriver::new(t);
    app.send(WRITER, "a", event("shop/Item", &[8]));
    assert_eq!(app.received(NAMES), [("a".into(), "shop/Item".into())]);
}

#[test]
fn synchronous_process_keeps_only_the_total() {
    let t = Topology::new("running");
    t.stream(EVENTS)
        .process("bytes", |sum: &mut State<u64>, r, cx| {
            let bytes: &[u8] = r.value.value;
            let total = sum.get_or_insert_default();
            *total += bytes.len() as u64;
            cx.send(*total);
            Ok(())
        })
        .to(SIZES);
    let mut app = TestDriver::new(t);
    app.send(WRITER, "a", event("shop/Item", &[8]));
    app.send(WRITER, "a", event("shop/Order", &[0, 255]));
    assert_eq!(app.received(SIZES), [("a".into(), 1), ("a".into(), 3)]);
}

#[derive(Stores)]
struct Counts {
    seen: State<u64>,
}

struct Describe;

impl Processor for Describe {
    type Key = String;
    type In<'a> = <Any as buffa::HasMessageView>::View<'a>;
    type Out = String;
    type State = Counts;

    async fn process(
        &self,
        counts: &mut Counts,
        r: Record<String, Self::In<'_>>,
        cx: &mut Context<'_, String>,
    ) -> Result<()> {
        let name: &str = r.value.type_url;
        let bytes: &[u8] = r.value.value;
        let trace = r.headers.text("trace").unwrap_or("no-trace");
        let n = counts.seen.get_or_insert_default();
        *n += 1;
        let mut first = true;
        poll_fn(|cx| {
            if first {
                first = false;
                cx.waker().wake_by_ref();
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        })
        .await;
        cx.send(format!("{trace}:{n}:{name}:{bytes:?}")).await;
        Ok(())
    }
}

#[test]
fn suspended_processor_then_deferred_branch() {
    use prost::Message;
    let t = Topology::new("fanout");
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let events = t.stream(EVENTS).inspect(move |_| {
        counter.fetch_add(1, Relaxed);
    });
    events.clone().process_with(Describe).to(NAMES);
    events.map(|e| e.type_url.to_owned()).to(NAMES);
    let mut app = TestDriver::new(t);
    let mut framed = vec![0, 0, 0, 0, 7, 0];
    event("shop/Order", &[0, 255]).encode(&mut framed).unwrap();
    app.send_record(WIRE, Record::new("a", framed).header("trace", "xyz"));
    let out = app.received_records(NAMES);
    assert_eq!(calls.load(Relaxed), 1);
    assert_eq!(out.len(), 2);
    assert_eq!(out[0].value, "xyz:1:shop/Order:[0, 255]");
    assert_eq!(out[1].value, "shop/Order");
    for r in out {
        assert_eq!(r.key(), "a");
        assert_eq!(r.headers.text("trace"), Some("xyz"));
    }
}

#[test]
fn borrowed_repartition_resumes_over_original_bytes() {
    use kafstream::Timestamp;
    use prost::Message;
    let t = Topology::new("reroute");
    let orders = t
        .stream(EVENTS)
        .timestamp_by(|e| Timestamp::from_millis(e.value.len() as i64))
        .repartition("type", |e| e.type_url.to_owned());
    orders.clone().process_with(Describe).to(NAMES);
    orders.to(Topic::new("forwarded"));
    let mut app = TestDriver::new(t);
    let mut bytes = event("shop/Order", &[8, 1]).encode_to_vec();
    // Unknown field before the generated fields, so re-encoding would be observable.
    bytes.splice(..0, [0x18, 7]);
    app.send(WIRE, "original", bytes.clone());
    let records = app.received_records(NAMES);
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].timestamp, Timestamp::from_millis(2));
    assert_eq!(records[0].key(), "shop/Order");
    assert_eq!(records[0].value, "no-trace:1:shop/Order:[8, 1]");
    assert_eq!(
        app.received(Topic::<String, Vec<u8>>::new("forwarded")),
        [("shop/Order".into(), bytes)]
    );
}

#[test]
fn dedupe_materializes_the_first_value() {
    let t = Topology::new("unique");
    t.stream(EVENTS)
        .dedupe_by("seen", std::time::Duration::from_secs(60), |e: &Any| {
            e.type_url.clone()
        })
        .map(|e: Any| e.value.len() as u64)
        .to(SIZES);
    let mut app = TestDriver::new(t);
    app.send(WRITER, "a", event("order", &[1]));
    app.send(WRITER, "a", event("order", &[1, 2]));
    app.send(WRITER, "a", event("item", &[1, 2, 3]));
    assert_eq!(app.received(SIZES), [("a".into(), 1), ("a".into(), 3)]);
}

#[test]
fn a_projection_can_wait_for_a_label() {
    const LABELS: Topic<String, String> = Topic::new("labels");
    let t = Topology::new("projected");
    let labels = t.table("labels", LABELS);
    t.stream(EVENTS)
        .map(|e| e.type_url.to_owned())
        .join(labels.wait_on_miss("pending"), |name, label| {
            format!("{label}:{name}")
        })
        .to(NAMES);
    let mut app = TestDriver::new(t);
    app.send(WRITER, "a", event("order", &[1]));
    assert!(app.received(NAMES).is_empty());
    app.send(LABELS, "a", "paid".to_owned());
    assert_eq!(app.received(NAMES), [("a".into(), "paid:order".into())]);
}

#[test]
fn borrowed_join_and_owning_boundaries() {
    use kafstream::{Tumbling, Windowed};
    use std::time::Duration;
    const LABELS: Topic<String, String> = Topic::new("labels");
    const REKEYED: Topic<String, Any> = Topic::new("rekeyed");
    const COUNTS: Topic<Windowed<String>, u64> = Topic::new("counts");
    let t = Topology::new("boundaries");
    let labels = t.table("labels", LABELS);
    let events = t.stream(EVENTS);
    events.clone().process_with(Describe).to(NAMES);
    events
        .clone()
        .to(REKEYED.with_key(|e: &Any| e.type_url.clone()));
    events
        .clone()
        .join(&labels, |e, label| {
            let name: &str = e.type_url;
            format!("{label}:{name}")
        })
        .to(NAMES);
    events.clone().records().map(|r| r.value.type_url).to(NAMES);
    events
        .clone()
        .into_owned()
        .map(|e: Any| e.type_url)
        .to(NAMES);
    events
        .clone()
        .window(Tumbling::new(Duration::from_secs(60)))
        .aggregate("per-minute", |sum: &mut u64, e: Any| {
            *sum += e.value.len() as u64
        })
        .to(COUNTS);
    events
        .map_async(1, (), async |(), e: Any| Ok(e.value.len() as u64))
        .to(SIZES);
    let mut app = TestDriver::new(t);
    app.send(LABELS, "a", "label");
    let input = event("shop/Order", &[1, 2]);
    app.send(WRITER, "a", input.clone());
    let names: Vec<_> = app
        .received(NAMES)
        .into_iter()
        .map(|(_, name)| name)
        .collect();
    assert_eq!(
        names,
        [
            "no-trace:1:shop/Order:[1, 2]",
            "label:shop/Order",
            "shop/Order",
            "shop/Order"
        ]
    );
    assert_eq!(
        app.received(Topic::<String, ProstAny>::new(REKEYED.name())),
        [("shop/Order".into(), input)]
    );
    assert_eq!(app.received(SIZES), [("a".into(), 2)]);
    assert_eq!(
        app.received(COUNTS)
            .into_iter()
            .map(|(_, n)| n)
            .collect::<Vec<_>>(),
        [2]
    );
}

#[test]
fn invalid_utf8_in_an_unused_field_goes_to_dead_letters() {
    let t = Topology::new("errors");
    t.on_error(OnError::dead_letters("bad"));
    t.stream(EVENTS).map(|e| e.value.len() as u64).to(SIZES);
    let mut app = TestDriver::new(t);
    let invalid = vec![0x0a_u8, 1, 0xff];
    app.send(WIRE, "a", invalid.clone());
    app.send(WRITER, "a", event("shop/Item", &[8]));
    assert_eq!(app.received(SIZES), [("a".into(), 1)]);
    assert_eq!(
        app.received(Topic::<String, Vec<u8>>::new("bad")),
        [("a".into(), invalid)]
    );
}
