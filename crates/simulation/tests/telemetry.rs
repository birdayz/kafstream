//! Metrics and traces of a whole application (X-3 and X-4 in `docs/spec`).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use kafka_client::records::Headers;
use kafstream::meter::{Latency, Metered};
use kafstream::opentelemetry::trace::{SpanId, TraceContextExt};
use kafstream::opentelemetry::{Context, global};
use kafstream::runtime::{World, is_untraced, partition_for};
use kafstream::{App, Config, Map, OnError, Processor, Record, Result, State, Stores};
use kafstream::{Topic, Topology};
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
use opentelemetry_sdk::metrics::{InMemoryMetricExporter, SdkMeterProvider};
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
use simulation::network::Wire;
use simulation::{Clocks, Cluster, Host, Sim};
use slatedb::object_store::memory::InMemory;

const IN: Topic<String, u64> = Topic::new("in");
const OUT: Topic<String, u64> = Topic::new("out");
const KEYS: usize = 3000;

/// The sum of each metric, or how often something was measured.
fn read(provider: &SdkMeterProvider, exporter: &InMemoryMetricExporter) -> BTreeMap<String, f64> {
    exporter.reset();
    provider.force_flush().unwrap();
    let mut all = BTreeMap::new();
    for r in exporter.get_finished_metrics().unwrap() {
        for s in r.scope_metrics() {
            let app = s.scope().attributes().next().unwrap();
            assert_eq!(app.value.as_str(), "app");
        }
        for m in r.scope_metrics().flat_map(|s| s.metrics()) {
            let sum: f64 = match m.data() {
                AggregatedMetrics::U64(MetricData::Sum(s)) => {
                    s.data_points().map(|p| p.value() as f64).sum()
                }
                AggregatedMetrics::U64(MetricData::Gauge(g)) => {
                    g.data_points().map(|p| p.value() as f64).sum()
                }
                AggregatedMetrics::I64(MetricData::Gauge(g)) => {
                    g.data_points().map(|p| p.value() as f64).sum()
                }
                AggregatedMetrics::F64(MetricData::Sum(s)) => {
                    s.data_points().map(|p| p.value()).sum()
                }
                AggregatedMetrics::F64(MetricData::Gauge(g)) => {
                    g.data_points().map(|p| p.value()).sum()
                }
                AggregatedMetrics::F64(MetricData::Histogram(h)) => {
                    h.data_points().map(|p| p.count() as f64).sum()
                }
                other => panic!("{}: {other:?}", m.name()),
            };
            all.insert(m.name().to_owned(), sum);
        }
    }
    all
}

/// Which entry a record needs is only known when another one is there, and which one that is when the state of the key is.
struct Steps;

#[derive(Stores)]
struct Seen {
    last: State<u64>,
    entries: Map<u64, u64>,
}

impl Processor for Steps {
    type Key = String;
    type In<'a> = u64;
    type Out = u64;
    type State = Seen;

    async fn process(
        &self,
        seen: &mut Seen,
        r: Record<String, Self::In<'_>>,
        cx: &mut kafstream::Context<'_, u64>,
    ) -> Result<()> {
        let last = seen.last.unwrap_or(0);
        let next = seen.entries.get(&last).await.copied().unwrap_or(0) + 1;
        seen.entries.get(&next).await;
        seen.entries.put(&last, next);
        *seen.last = Some(last);
        cx.send(r.value).await;
        Ok(())
    }
}

/// As Prometheus calls them.
fn the_dashboard_knows(exporter: &InMemoryMetricExporter) {
    let mut names = BTreeSet::new();
    for r in exporter.get_finished_metrics().unwrap() {
        for m in r.scope_metrics().flat_map(|s| s.metrics()) {
            let unit = match m.unit() {
                "s" => "_seconds",
                "By" => "_bytes",
                _ => "",
            };
            let name = m.name().replace('.', "_") + unit;
            let counts = match m.data() {
                AggregatedMetrics::U64(MetricData::Sum(_))
                | AggregatedMetrics::F64(MetricData::Sum(_)) => true,
                AggregatedMetrics::F64(MetricData::Histogram(_)) => {
                    names.extend([format!("{name}_bucket"), format!("{name}_count")]);
                    continue;
                }
                _ => false,
            };
            names.insert(if counts { name + "_total" } else { name });
        }
    }
    let dashboard = include_str!("../../../dashboards/kstreams.json");
    let words = dashboard.split(|c: char| !c.is_ascii_alphanumeric() && c != '_');
    let used: BTreeSet<_> = words.filter(|w| w.starts_with("kstreams_")).collect();
    assert!(used.len() > 20);
    // Those that belong to a metric and not to the application.
    let labels = [
        "kstreams_activity",
        "kstreams_task",
        "kstreams_storage_operation",
        "kstreams_storage_direction",
    ];
    for name in used {
        assert!(
            names.contains(name) || labels.contains(&name),
            "{name}: {names:?}"
        );
    }
}

fn topology() -> Topology {
    let t = Topology::new("app");
    t.on_error(OnError::Skip);
    t.stream(IN)
        .try_map(|n| {
            anyhow::ensure!(n != 13, "unlucky");
            // So `#[instrument]` does not start a trace for each of the others.
            assert_eq!(is_untraced(), !Context::current().has_active_span());
            Ok(n)
        })
        .process_with(Steps)
        .map_async(1, (), async |(), n| {
            if n >= 1000 {
                tokio::time::sleep(Duration::from_millis(n)).await;
            }
            Ok(n)
        })
        .to(OUT);
    t
}

#[test]
fn an_application_can_be_watched() {
    let measured = InMemoryMetricExporter::default();
    let meters = SdkMeterProvider::builder()
        .with_periodic_exporter(measured.clone())
        .build();
    global::set_meter_provider(meters.clone());
    let traced = InMemorySpanExporter::default();
    let tracers = SdkTracerProvider::builder().with_simple_exporter(traced.clone());
    global::set_tracer_provider(tracers.build());
    global::set_text_map_propagator(TraceContextPropagator::new());
    let read = || read(&meters, &measured);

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
        let send = |key: &str, value: u64, headers: Headers| {
            let p = partition_for(key.as_bytes(), 2) as i32;
            let key = Some(key.as_bytes());
            cluster.append_with(
                "in",
                p,
                1,
                key,
                Some(&value.to_be_bytes()),
                headers.as_ref(),
            );
        };
        // Slow enough that records come before the state is loaded.
        let latency = Latency {
            read: Duration::from_millis(50),
            write: Duration::from_millis(50),
        };
        let store = Arc::new(Metered::new(Arc::new(InMemory::new()), latency).0);
        let app = |name: &str, trace_one_in| {
            let wire = Wire {
                sim: sim.clone(),
                host: Arc::new(Host::new(name.into())),
                cluster: cluster.clone(),
            };
            let config = Config {
                trace_one_in,
                ..Config::new(Cluster::address(), "unused")
            };
            App::new(topology(), config)
                .world(World::simulated(Arc::new(wire), sim.clock(), 1))
                .object_store(store.clone())
        };

        for i in 0..KEYS {
            send(&format!("k{i}"), 1, Headers::default());
        }
        send("k1", 13, Headers::default());
        let first = app("first", 0);
        let test = async {
            tokio::time::sleep(Duration::from_secs(20)).await;
            let now = read();
            let of = |name: &str| now[&format!("kstreams.{name}")];
            let all = KEYS as f64;
            the_dashboard_knows(&measured);
            assert_eq!(of("cpu.limit"), 4.0);
            assert_eq!(of("cpu.time"), 0.0);
            assert_eq!(of("cpu.throttled"), 0.0);
            assert_eq!(of("records.processed"), all + 1.0);
            assert_eq!(of("records.sent"), all);
            assert_eq!(of("records.failed"), 1.0);
            assert_eq!(of("state.changes"), 2.0 * all);
            assert_eq!(of("consumer.lag"), 0.0);
            assert_eq!(of("tasks"), 2.0);
            assert_eq!(of("task.start.duration"), 2.0);
            assert_eq!(of("task.restarts"), 0.0);
            for more in [
                "checkpoint.duration",
                "checkpoint.log.duration",
                "storage.request.duration",
                "storage.io",
                "state.memory.usage",
                "task.time.lag",
            ] {
                assert!(of(more) > 0.0, "{more}: {now:?}");
            }
            // Each of them takes a second, one after the other.
            for _ in 0..30 {
                send("k1", 1000, Headers::default());
            }
            tokio::time::sleep(Duration::from_secs(10)).await;
            let lag = read()["kstreams.consumer.lag"];
            assert!((1.0..=30.0).contains(&lag), "{lag}");
            assert!(read()["kstreams.consumer.lag.time"] > 0.0);
            tokio::time::sleep(Duration::from_secs(40)).await;
            // Two tasks for 70 seconds. Simulated time stands still while they run.
            let all = read()["kstreams.task.time"];
            assert!((135.0..=141.0).contains(&all), "{all}");
        };
        first.run_until(test).await.unwrap();
        // It has none of them anymore, but what was counted stays.
        assert!(!read().contains_key("kstreams.consumer.lag"));
        assert!(traced.get_finished_spans().unwrap().is_empty());

        // A third of those without a trace, and all others. Their state is not in memory yet, so the functions wait for it.
        let caller = SpanId::from(77);
        for i in 0..300 {
            let mut headers = Headers::default();
            if i % 10 == 0 {
                headers.insert("traceparent", format!("00-{:032x}-{caller}-01", i + 1));
            }
            send(&format!("k{}", i * 7), 1, headers);
        }
        let second = app("second", 3);
        let stats = second.stats();
        let test = tokio::time::sleep(Duration::from_secs(20));
        second.run_until(test).await.unwrap();
        assert!(stats.snapshot().loaded > 0);
        let spans = traced.get_finished_spans().unwrap();
        let (spans, sent): (Vec<_>, Vec<_>) =
            spans.into_iter().partition(|s| s.name == "process in");
        // Each of them has one result, and that is part of the same trace.
        assert!(sent.iter().all(|s| s.name == "send out"));
        assert_eq!(sent.len(), spans.len());
        let (theirs, own): (Vec<_>, Vec<_>) =
            spans.into_iter().partition(|s| s.parent_span_id == caller);
        assert_eq!(theirs.len(), 30);
        // About a third of 270.
        assert!((75..=105).contains(&own.len()), "{}", own.len());
        assert!(own.iter().all(|s| s.parent_span_id == SpanId::INVALID));
        processor_waits(&meters, &measured).await;
    });
    runtime.shutdown_background();
}
/// Cross a tick and process a record during the scan. Both wait on a timer, one after a cold read.
async fn processor_waits(meters: &SdkMeterProvider, measured: &InMemoryMetricExporter) {
    struct Pause;
    impl Processor for Pause {
        type Key = String;
        type In<'a> = u64;
        type Out = u64;
        type State = Seen;

        fn tick_every(&self) -> Option<Duration> {
            Some(Duration::from_secs(1))
        }

        async fn on_tick(
            &self,
            _: &mut kafstream::PartitionOf<Seen>,
            _: &mut kafstream::TickContext<'_, String, u64>,
        ) -> Result<()> {
            tokio::time::sleep(Duration::from_secs(1)).await;
            Ok(())
        }

        async fn process(
            &self,
            state: &mut Seen,
            r: Record<String, Self::In<'_>>,
            cx: &mut kafstream::Context<'_, u64>,
        ) -> Result<()> {
            if r.value == 4 {
                for _ in 0..200 {
                    cx.send(r.value).await;
                }
            } else if r.value == 1 {
                state.entries.put(&1, 42);
            } else {
                assert_eq!(state.entries.get(&1).await, Some(&42));
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
            cx.send(r.value).await;
            Ok(())
        }
    }
    let sim = Sim::new(1);
    sim.calm();
    let cluster = Cluster::start(sim.clone());
    cluster.create_topic("in", 1);
    let store = Arc::new(InMemory::new());
    for (time, value) in [(1, 1u64), (1001, 2), (1001, 3)] {
        let mut batch = kafka_client::records::BatchBuilder::default();
        batch.push(time, Some(b"k"), Some(&value.to_be_bytes()));
        if value == 3 {
            // While k sleeps for two seconds, a full output lane waits for its turn (F-4).
            batch.push(time, Some(b"other"), Some(&4u64.to_be_bytes()));
        }
        cluster.append_batch("in", 0, batch);
        let t = Topology::new("timers");
        t.stream(IN).process_with(Pause).to(OUT);
        let wire = Wire {
            sim: sim.clone(),
            host: Arc::new(Host::new("host".into())),
            cluster: cluster.clone(),
        };
        let world = World::simulated(Arc::new(wire), sim.clock(), 1)
            .with_scan_pause(Duration::from_secs(10))
            .with_batch_bytes(4096);
        let mut config = Config::new(Cluster::address(), "unused");
        config.idle_after = None;
        let app = App::new(t, config).world(world).object_store(store.clone());
        let stats = app.stats();
        app.run_until(tokio::time::sleep(Duration::from_secs(20)))
            .await
            .unwrap();
        assert_eq!(stats.snapshot().input, if value == 3 { 2 } else { 1 });
        if value >= 2 {
            assert!(stats.snapshot().loaded > 0);
            measured.reset();
            meters.force_flush().unwrap();
            let mut calls = 0.0;
            let mut output = 0.0;
            for r in measured.get_finished_metrics().unwrap() {
                for s in r
                    .scope_metrics()
                    .filter(|s| s.scope().attributes().any(|a| a.value.as_str() == "timers"))
                {
                    for m in s.metrics().filter(|m| m.name() == "kstreams.task.time") {
                        if let AggregatedMetrics::F64(MetricData::Sum(sum)) = m.data() {
                            for p in sum.data_points() {
                                if p.attributes().any(|a| a.value.as_str() == "calls") {
                                    calls += p.value();
                                }
                                if p.attributes().any(|a| a.value.as_str() == "output") {
                                    output += p.value();
                                }
                            }
                        }
                    }
                }
            }
            if value == 2 {
                assert!(
                    (3.0..3.1).contains(&calls),
                    "{calls} seconds waiting for the processor"
                );
            } else {
                assert!(output >= 2.0, "{output} seconds waiting for output");
            }
        }
    }
}
