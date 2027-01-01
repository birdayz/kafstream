//! A trace goes on until a row is written, also if that takes some time (X-2 in `docs/spec`).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::ensure;
use kafka_client::records::Headers;
use kafstream::opentelemetry::trace::{SpanKind, Status};
use kafstream::opentelemetry::{KeyValue, global};
use kafstream::runtime::{World, partition_for};
use kafstream::{
    App, Config, ExactlyOnceSink, Result, SinkRecord, SinkTask, SinkWriter, TaskId, Topic,
    Topology, Written,
};
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider, SpanData};
use simulation::network::Wire;
use simulation::{Clocks, Cluster, Host, Sim};
use slatedb::object_store::memory::InMemory;

const IN: Topic<String, u64> = Topic::new("in");

/// Another system, which is not always there.
#[derive(Clone, Default)]
struct Rows(Arc<System>);

#[derive(Default)]
struct System {
    is_up: AtomicBool,
    rows: Mutex<BTreeMap<String, u64>>,
    positions: Mutex<BTreeMap<TaskId, u64>>,
}

impl ExactlyOnceSink for Rows {
    type Item = SinkRecord<String, u64>;
    type Writer = RowsWriter;

    async fn open(&self, task: SinkTask) -> Result<RowsWriter> {
        Ok(RowsWriter(self.0.clone(), task.id))
    }

    fn attributes(&self) -> Vec<KeyValue> {
        vec![KeyValue::new("db.system.name", "test")]
    }
}

struct RowsWriter(Arc<System>, TaskId);

impl SinkWriter for RowsWriter {
    type Item = SinkRecord<String, u64>;

    async fn position(&mut self) -> Result<u64> {
        let positions = self.0.positions.lock().unwrap();
        Ok(positions.get(&self.1).copied().unwrap_or(0))
    }

    async fn write(&mut self, _: u64, to: u64, items: &[Self::Item]) -> Result<Written> {
        ensure!(self.0.is_up.load(Relaxed), "nobody is there");
        let mut rows = self.0.rows.lock().unwrap();
        rows.extend(items.iter().map(|i| (i.key.clone(), i.value.unwrap())));
        self.0.positions.lock().unwrap().insert(self.1.clone(), to);
        Ok(Written::Applied)
    }
}

#[test]
fn a_row_belongs_to_the_records_that_it_comes_from() {
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder().with_simple_exporter(exporter.clone());
    global::set_tracer_provider(provider.build());
    global::set_text_map_propagator(TraceContextPropagator::new());
    let spans = |name: &str| -> Vec<SpanData> {
        let all = exporter.get_finished_spans().unwrap().into_iter();
        all.filter(|s| s.name == name).collect()
    };

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap();
    runtime.block_on(async {
        let sim = Sim::new(1);
        sim.calm();
        let cluster = simulation::cluster(sim.clone());
        cluster.create_topic("in", 2);
        let store = Arc::new(InMemory::new());
        let rows = Rows::default();
        let app = |name: &str| {
            let t = Topology::new("app");
            t.stream(IN).count("counts").to_sink("rows", rows.clone());
            let wire = Wire {
                sim: sim.clone(),
                host: Arc::new(Host::new(name.into())),
                cluster: cluster.clone(),
            };
            App::new(t, Config::new(Cluster::address(), "unused"))
                .world(World::simulated(Arc::new(wire), sim.clock(), 1))
                .object_store(store.clone())
        };
        // The application gets all of them at once, so there is one row for each key.
        for i in 1..=3u64 {
            for (key, is_traced) in [("a", true), ("b", false)] {
                let mut headers = Headers::default();
                if is_traced {
                    headers.insert("traceparent", format!("00-{i:032x}-00000000000000aa-01"));
                    headers.insert("tracestate", format!("n={i}"));
                }
                let p = partition_for(key.as_bytes(), 2) as i32;
                let (key, value) = (Some(key.as_bytes()), i.to_be_bytes());
                cluster.append_with("in", p, 1, key, Some(&value), headers.as_ref());
            }
        }
        let long = || tokio::time::sleep(Duration::from_secs(20));
        app("first").run_until(long()).await.unwrap();
        assert!(rows.0.rows.lock().unwrap().is_empty());
        rows.0.is_up.store(true, Relaxed);
        app("second").run_until(long()).await.unwrap();
        let all = rows.0.rows.lock().unwrap().clone();
        assert_eq!(all, BTreeMap::from([("a".into(), 3), ("b".into(), 3)]));
    });
    runtime.shutdown_background();

    let records = spans("process in");
    assert_eq!(records.len(), 3);
    let [first, second, last] = &records[..] else {
        unreachable!()
    };
    // The first application could not write it, and says why. The one after it still knows where the row comes from.
    let writes = spans("write rows");
    let [given_up, written] = &writes[..] else {
        panic!("{writes:?}")
    };
    for w in [given_up, written] {
        assert_eq!(w.span_context.trace_id(), last.span_context.trace_id());
        assert_eq!(w.span_context.trace_state().get("n"), Some("3"));
        assert_eq!(w.parent_span_id, last.span_context.span_id());
        assert_eq!(w.span_kind, SpanKind::Client);
        let links: Vec<_> = w.links.iter().map(|l| &l.span_context).collect();
        assert_eq!(links.len(), 2);
        for (link, record) in links.iter().zip([first, second]) {
            assert_eq!(link.trace_id(), record.span_context.trace_id());
            assert_eq!(link.span_id(), record.span_context.span_id());
        }
        for (key, value) in [("db.system.name", "test"), ("kstreams.sink", "rows")] {
            let mut all = w.attributes.iter();
            let found = all.find(|a| a.key.as_str() == key).unwrap();
            assert_eq!(found.value.as_str(), value);
        }
    }
    assert!(matches!(given_up.status, Status::Error { .. }));
    let tries = given_up.events.iter();
    assert!(tries.filter(|e| e.name == "exception").count() > 1);
    assert_eq!(written.status, Status::Unset);
    assert_eq!(written.events.iter().count(), 0);
}
