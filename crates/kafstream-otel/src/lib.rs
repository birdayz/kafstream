//! Sends the logs, metrics and traces of a kafstream application to an OpenTelemetry collector.
//!
//! ```no_run
//! fn main() -> anyhow::Result<()> {
//!     let _telemetry = kafstream_otel::init("orders")?;
//!     // Run the application.
//!     Ok(())
//! }
//! ```
//!
//! Where to is set with the variables that all OpenTelemetry SDKs know:
//!
//! ```sh
//! OTEL_EXPORTER_OTLP_ENDPOINT=http://collector:4318
//! ```
//!
//! Without them nothing is sent, and the logs are only written to stderr as text. Some others:
//!
//! | Variable | |
//! |---|---|
//! | `OTEL_SERVICE_NAME` | instead of the name in the code |
//! | `OTEL_RESOURCE_ATTRIBUTES` | more about this instance, such as `deployment.environment.name=prod` |
//! | `OTEL_EXPORTER_OTLP_HEADERS` | for example a token |
//! | `OTEL_EXPORTER_OTLP_COMPRESSION` | `gzip` or `zstd` |
//! | `OTEL_TRACES_SAMPLER` | which traces that start here are sent. For others, that is in the header |
//! | `OTEL_BSP_MAX_QUEUE_SIZE` | how many spans may wait to be sent, 16384 by default. More are left out |
//! | `OTEL_PROPAGATORS` | how a trace is written in headers, `tracecontext,baggage` by default |
//! | `OTEL_METRIC_EXPORT_INTERVAL` | in milliseconds, 60000 by default |
//! | `OTEL_LOGS_EXPORTER=none` | sends no logs. The same for `METRICS` and `TRACES` |
//! | `RUST_LOG` | which logs, `info,slatedb=warn` by default |
//!
//! The protocol is always HTTP with protobuf, which collectors expect on port 4318.

use std::env;
use std::io::IsTerminal;
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use kafstream::runtime::is_untraced;
use opentelemetry::propagation::{TextMapCompositePropagator, TextMapPropagator};
use opentelemetry::trace::TracerProvider;
use opentelemetry::{KeyValue, global};
use opentelemetry_appender_tracing::layer::OpenTelemetryTracingBridge;
use opentelemetry_otlp::{LogExporter, MetricExporter, SpanExporter};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::logs::SdkLoggerProvider;
use opentelemetry_sdk::metrics::SdkMeterProvider;
use opentelemetry_sdk::propagation::{BaggagePropagator, TraceContextPropagator};
use opentelemetry_sdk::trace::{BatchConfigBuilder, BatchSpanProcessor, SdkTracerProvider};
use opentelemetry_semantic_conventions::resource::SERVICE_INSTANCE_ID;
use tracing::{Metadata, Subscriber};
use tracing_subscriber::filter::FilterExt;
use tracing_subscriber::filter::{EnvFilter, dynamic_filter_fn, filter_fn};
use tracing_subscriber::layer::{Layer, SubscriberExt};
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::util::SubscriberInitExt;

/// How long the end of the process waits for a collector that does not answer.
const LAST_WORDS: Duration = Duration::from_secs(3);

/// How many spans may wait to be sent. At a checkpoint, a task finishes many of them at once, and what does not fit is lost. The
/// default of OpenTelemetry is 2048.
const SPANS: usize = 16_384;

/// Starts to send, and writes logs to stderr. Keep the result until the end of `main`.
///
/// `service` is the name in the collector, unless `OTEL_SERVICE_NAME` is set.
pub fn init(service: &str) -> Result<Telemetry> {
    let telemetry = Telemetry::from_env(service)?;
    let text = tracing_subscriber::fmt::layer()
        .with_writer(std::io::stderr)
        .with_ansi(std::io::stderr().is_terminal());
    tracing_subscriber::registry()
        .with(text.with_filter(wanted_logs()))
        .with(telemetry.logs())
        .with(telemetry.spans())
        .try_init()
        .context("something else takes the logs already: use `Telemetry::from_env`")?;
    Ok(telemetry)
}

/// Sends what is left when it is dropped, and nothing after that.
#[must_use = "nothing is sent anymore once this is dropped"]
#[derive(Debug)]
pub struct Telemetry {
    traces: Option<SdkTracerProvider>,
    metrics: Option<SdkMeterProvider>,
    logs: Option<SdkLoggerProvider>,
}

impl Telemetry {
    /// Like [`init`], for applications that do something else with their logs. Those only get sent with
    /// [`logs`](Self::logs), and spans of `tracing` with [`spans`](Self::spans).
    pub fn from_env(service: &str) -> Result<Self> {
        let mut resource = Resource::builder().with_attribute(KeyValue::new(
            SERVICE_INSTANCE_ID,
            format!("{:032x}", fastrand::u128(..)),
        ));
        if set("OTEL_SERVICE_NAME").is_none() {
            resource = resource.with_service_name(service.to_owned());
        }
        let resource = resource.build();
        global::set_text_map_propagator(propagator()?);
        let traces = if wanted("TRACES")? {
            let exporter = SpanExporter::builder().with_http().build();
            let mut queue = BatchConfigBuilder::default();
            if set("OTEL_BSP_MAX_QUEUE_SIZE").is_none() {
                queue = queue.with_max_queue_size(SPANS);
            }
            let spans = BatchSpanProcessor::builder(exporter.context("cannot send traces")?);
            let provider = SdkTracerProvider::builder()
                .with_span_processor(spans.with_batch_config(queue.build()).build())
                .with_resource(resource.clone())
                .build();
            global::set_tracer_provider(provider.clone());
            Some(provider)
        } else {
            None
        };
        let metrics = if wanted("METRICS")? {
            let exporter = MetricExporter::builder().with_http().build();
            let provider = SdkMeterProvider::builder()
                .with_periodic_exporter(exporter.context("cannot send metrics")?)
                .with_resource(resource.clone())
                .build();
            global::set_meter_provider(provider.clone());
            Some(provider)
        } else {
            None
        };
        let logs = if wanted("LOGS")? {
            let exporter = LogExporter::builder().with_http().build();
            let provider = SdkLoggerProvider::builder()
                .with_batch_exporter(exporter.context("cannot send logs")?)
                .with_resource(resource)
                .build();
            Some(provider)
        } else {
            None
        };
        Ok(Telemetry {
            traces,
            metrics,
            logs,
        })
    }

    /// For a subscriber of your own: sends what is logged, as far as `RUST_LOG` allows it. What is logged while a record is
    /// processed has the ID of its trace.
    pub fn logs<S>(&self) -> impl Layer<S> + use<S>
    where
        S: Subscriber + for<'a> LookupSpan<'a>,
    {
        let bridge = self.logs.as_ref().map(OpenTelemetryTracingBridge::new);
        bridge.with_filter(wanted_logs().and(filter_fn(is_of_others)))
    }

    /// The same for the spans of `tracing`, such as those of `#[instrument]`. In functions that process records, they are part of
    /// the trace of the record, and there are none if it is not sampled.
    pub fn spans<S>(&self) -> impl Layer<S> + use<S>
    where
        S: Subscriber + for<'a> LookupSpan<'a> + Send + Sync,
    {
        let tracer = self.traces.as_ref().map(|t| t.tracer("tracing"));
        let bridge = tracer.map(|t| tracing_opentelemetry::layer().with_tracer(t));
        let is_wanted = dynamic_filter_fn(|m, _| m.is_event() || !is_untraced());
        bridge.with_filter(wanted_logs().and(filter_fn(is_of_others)).and(is_wanted))
    }
}

impl Drop for Telemetry {
    fn drop(&mut self) {
        // There is nobody left who could do something about an error.
        if let Some(traces) = &self.traces {
            let _ = traces.shutdown_with_timeout(LAST_WORDS);
        }
        if let Some(metrics) = &self.metrics {
            let _ = metrics.shutdown_with_timeout(LAST_WORDS);
        }
        if let Some(logs) = &self.logs {
            let _ = logs.shutdown_with_timeout(LAST_WORDS);
        }
    }
}

/// What the exporter itself logs would never end.
fn is_of_others(m: &Metadata<'_>) -> bool {
    let own = ["opentelemetry", "reqwest", "hyper", "h2", "rustls"];
    !own.iter().any(|o| m.target().starts_with(o))
}

/// How the trace of a record is written in its headers. The standard wants these two if nobody says anything.
fn propagator() -> Result<TextMapCompositePropagator> {
    let names = set("OTEL_PROPAGATORS").unwrap_or("tracecontext,baggage".into());
    let mut all: Vec<Box<dyn TextMapPropagator + Send + Sync>> = Vec::new();
    for name in names.split(',').map(str::trim) {
        match name {
            "tracecontext" => all.push(Box::new(TraceContextPropagator::new())),
            "baggage" => all.push(Box::new(BaggagePropagator::new())),
            "none" => {}
            other => bail!(
                "OTEL_PROPAGATORS has {other:?}, but only tracecontext and baggage are possible. For others, call \
                 `global::set_text_map_propagator` after this"
            ),
        }
    }
    Ok(TextMapCompositePropagator::new(all))
}

/// SlateDB says something about every file.
fn wanted_logs() -> EnvFilter {
    EnvFilter::try_from_default_env().unwrap_or("info,slatedb=warn".into())
}

fn set(name: &str) -> Option<String> {
    env::var(name).ok().filter(|v| !v.is_empty())
}

/// Whether to send this, which is `TRACES`, `METRICS` or `LOGS`.
fn wanted(what: &str) -> Result<bool> {
    let otlp = |name: &str| {
        set(&format!("OTEL_EXPORTER_OTLP_{what}_{name}"))
            .or_else(|| set(&format!("OTEL_EXPORTER_OTLP_{name}")))
    };
    let off = set("OTEL_SDK_DISABLED").is_some_and(|v| v.eq_ignore_ascii_case("true"))
        || set(&format!("OTEL_{what}_EXPORTER")).is_some_and(|v| v == "none");
    if off || otlp("ENDPOINT").is_none() {
        return Ok(false);
    }
    let protocol = otlp("PROTOCOL").unwrap_or("http/protobuf".into());
    ensure!(
        protocol == "http/protobuf",
        "OTEL_EXPORTER_OTLP_PROTOCOL is {protocol}, but only http/protobuf is possible (usually on port 4318)"
    );
    Ok(true)
}
