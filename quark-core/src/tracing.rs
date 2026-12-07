use opentelemetry::{KeyValue, global, trace::TracerProvider as _};
use opentelemetry_otlp::WithExportConfig;
use opentelemetry_sdk::{
    Resource,
    metrics::{MeterProviderBuilder, PeriodicReader, SdkMeterProvider},
    propagation::TraceContextPropagator,
    trace::{RandomIdGenerator, Sampler, SdkTracerProvider},
};
use opentelemetry_semantic_conventions::{SCHEMA_URL, attribute::SERVICE_VERSION};

mod otel;

pub use otel::*;
use tracing_opentelemetry::{MetricsLayer, OpenTelemetryLayer};
use tracing_subscriber::{filter::EnvFilter, layer::SubscriberExt, util::SubscriberInitExt};

// Create a Resource that captures information about the entity for which telemetry is recorded.
fn resource(service_name: String) -> Resource {
    Resource::builder()
        .with_service_name(service_name)
        .with_schema_url(
            [KeyValue::new(SERVICE_VERSION, env!("CARGO_PKG_VERSION"))],
            SCHEMA_URL,
        )
        .build()
}

// Construct MeterProvider for MetricsLayer
fn init_meter_provider(service_name: &str) -> SdkMeterProvider {
    let endpoint = std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT")
        .unwrap_or_else(|_| "http://localhost:4317".to_string());

    let exporter = opentelemetry_otlp::MetricExporter::builder()
        .with_tonic()
        .with_endpoint(endpoint)
        .with_temporality(opentelemetry_sdk::metrics::Temporality::default())
        .build()
        .unwrap();

    let reader = PeriodicReader::builder(exporter)
        .with_interval(std::time::Duration::from_secs(30))
        .build();

    // For debugging in development
    let stdout_reader =
        PeriodicReader::builder(opentelemetry_stdout::MetricExporter::default()).build();

    let meter_provider = MeterProviderBuilder::default()
        .with_resource(resource(service_name.to_string()))
        .with_reader(reader)
        .with_reader(stdout_reader)
        .build();

    global::set_meter_provider(meter_provider.clone());

    meter_provider
}

/// Build a head-based sampler for the requested root sampling probability.
///
/// Values are expected in `0.0..=1.0` (callers validate config; out-of-range
/// values are defensively clamped here). `ParentBased` ensures worker spans
/// follow the coordinator's sampling decision so distributed traces stay intact.
fn sampler_for_ratio(ratio: f64) -> Sampler {
    let clamped = if ratio.is_nan() {
        0.0
    } else {
        ratio.clamp(0.0, 1.0)
    };
    let root = if clamped <= 0.0 {
        Sampler::AlwaysOff
    } else if clamped >= 1.0 {
        Sampler::AlwaysOn
    } else {
        Sampler::TraceIdRatioBased(clamped)
    };
    Sampler::ParentBased(Box::new(root))
}

// Construct TracerProvider for OpenTelemetryLayer
fn init_tracer_provider(service_name: &str, trace_sample_ratio: f64) -> SdkTracerProvider {
    let endpoint = std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT")
        .unwrap_or_else(|_| "http://localhost:4317".to_string());

    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_tonic()
        .with_endpoint(endpoint)
        .build()
        .unwrap();

    SdkTracerProvider::builder()
        // Customize sampling strategy
        .with_sampler(sampler_for_ratio(trace_sample_ratio))
        // If export trace to AWS X-Ray, you can use XrayIdGenerator
        .with_id_generator(RandomIdGenerator::default())
        .with_resource(resource(service_name.to_string()))
        .with_batch_exporter(exporter)
        .build()
}

// Initialize tracing-subscriber and return OtelGuard for opentelemetry-related termination processing
pub fn init_tracing_subscriber(service_name: &str, trace_sample_ratio: f64) -> OtelGuard {
    let tracer_provider = init_tracer_provider(service_name, trace_sample_ratio);
    let meter_provider = init_meter_provider(service_name);

    let tracer = tracer_provider.tracer("tracing-otel-subscriber");

    opentelemetry::global::set_text_map_propagator(TraceContextPropagator::new());

    tracing_subscriber::registry()
        // The global level filter prevents the exporter network stack
        // from reentering the globally installed OpenTelemetryLayer
        // its own spans while exporting, as the libraries should not use
        // tracing levels below DEBUG. If the OpenTelemetry layer needs to
        // trace spans and events with higher verbosity levels, consider using
        // per-layer filtering to target the telemetry layer specifically,
        // e.g., by target matching.
        .with(EnvFilter::from_default_env())
        .with(tracing_subscriber::fmt::layer())
        .with(MetricsLayer::new(meter_provider.clone()))
        .with(OpenTelemetryLayer::new(tracer))
        .init();

    OtelGuard {
        tracer_provider,
        meter_provider,
    }
}

#[must_use = "OtelGuard doesn't send traces and metrics if not used"]
pub struct OtelGuard {
    tracer_provider: SdkTracerProvider,
    meter_provider: SdkMeterProvider,
}

impl Drop for OtelGuard {
    fn drop(&mut self) {
        if let Err(err) = self.tracer_provider.shutdown() {
            eprintln!("{err:?}");
        }
        if let Err(err) = self.meter_provider.shutdown() {
            eprintln!("{err:?}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::sampler_for_ratio;
    use opentelemetry::Context;
    use opentelemetry::trace::{
        SpanContext, SpanId, SpanKind, TraceContextExt, TraceFlags, TraceId, TraceState,
    };
    use opentelemetry_sdk::trace::{SamplingDecision, ShouldSample};

    fn sample(ratio: f64, parent: Option<&Context>, trace_id: u128) -> SamplingDecision {
        sampler_for_ratio(ratio)
            .should_sample(
                parent,
                TraceId::from(trace_id),
                "test",
                &SpanKind::Internal,
                &[],
                &[],
            )
            .decision
    }

    #[test]
    fn sampler_for_ratio_controls_root_sampling_and_preserves_parent_decision() {
        // 0.0, negative, and NaN drop root spans.
        for ratio in [0.0, -0.5, f64::NAN] {
            assert_eq!(sample(ratio, None, 1), SamplingDecision::Drop);
            assert_eq!(sample(ratio, None, u128::MAX), SamplingDecision::Drop);
        }

        // 1.0 and >1.0 record and sample all root spans.
        for ratio in [1.0, 2.5] {
            assert_eq!(sample(ratio, None, 1), SamplingDecision::RecordAndSample);
            assert_eq!(
                sample(ratio, None, u128::MAX),
                SamplingDecision::RecordAndSample
            );
        }

        // Fractional ratio samples a subset of root traces across the TraceId space.
        let step = u128::MAX / 100;
        let sampled_count = (1_u128..=100)
            .filter(|&i| sample(0.25, None, i * step) == SamplingDecision::RecordAndSample)
            .count();
        assert!(sampled_count > 0 && sampled_count < 100);

        // ParentBased: even with ratio 0.0 on a worker, a sampled remote parent is still traced.
        let remote_sampled = SpanContext::new(
            TraceId::from(42_u128),
            SpanId::from(7_u64),
            TraceFlags::SAMPLED,
            true,
            TraceState::default(),
        );
        let parent_ctx = Context::new().with_remote_span_context(remote_sampled);
        assert_eq!(
            sample(0.0, Some(&parent_ctx), 42),
            SamplingDecision::RecordAndSample
        );
    }
}
