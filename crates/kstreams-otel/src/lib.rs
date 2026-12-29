//! Sends the logs, metrics and traces of a kstreams application to an OpenTelemetry collector.
//!
//! ```no_run
//! fn main() -> anyhow::Result<()> {
//!     let _telemetry = kstreams_otel::init("orders")?;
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
//! | `OTEL_METRIC_EXPORT_INTERVAL` | in milliseconds, 60000 by default |
//! | `OTEL_LOGS_EXPORTER=none` | sends no logs. The same for `METRICS` and `TRACES` |
//! | `RUST_LOG` | which logs, `info,slatedb=warn` by default |
//!
//! The protocol is always HTTP with protobuf, which collectors expect on port 4318.

use std::env;
use std::io::IsTerminal;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use opentelemetry::{KeyValue, global};
use opentelemetry_appender_tracing::layer::OpenTelemetryTracingBridge;
use opentelemetry_otlp::{LogExporter, MetricExporter, SpanExporter};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::logs::SdkLoggerProvider;
use opentelemetry_sdk::metrics::SdkMeterProvider;
use opentelemetry_sdk::trace::SdkTracerProvider;
use tracing::Subscriber;
use tracing_subscriber::filter::FilterExt;
use tracing_subscriber::filter::{EnvFilter, filter_fn};
use tracing_subscriber::layer::{Layer, SubscriberExt};
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::util::SubscriberInitExt;

/// How long the end of the process waits for a collector that does not answer.
const LAST_WORDS: Duration = Duration::from_secs(3);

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
    /// [`logs`](Self::logs).
    pub fn from_env(service: &str) -> Result<Self> {
        let mut resource = Resource::builder().with_attribute(KeyValue::new(
            "service.instance.id",
            format!("{:032x}", fastrand::u128(..)),
        ));
        if set("OTEL_SERVICE_NAME").is_none() {
            resource = resource.with_service_name(service.to_owned());
        }
        let resource = resource.build();
        let traces = if wanted("TRACES")? {
            let exporter = SpanExporter::builder().with_http().build();
            let provider = SdkTracerProvider::builder()
                .with_batch_exporter(exporter.context("cannot send traces")?)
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
        // What the exporter itself logs would never end.
        let own = ["opentelemetry", "reqwest", "hyper", "h2", "rustls"];
        let of_others = filter_fn(move |m| !own.iter().any(|o| m.target().starts_with(o)));
        let bridge = self.logs.as_ref().map(OpenTelemetryTracingBridge::new);
        bridge.with_filter(wanted_logs().and(of_others))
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
