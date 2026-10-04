use http::Request;
use std::collections::HashMap;

use opentelemetry::{global, trace::TraceContextExt};
use opentelemetry_http::HeaderExtractor;
use tracing::Span;
use tracing_opentelemetry::OpenTelemetrySpanExt;

/// Serialize a span's context for an individual message on a shared stream.
/// Only propagation strings are retained, not a handle keeping the span alive.
pub fn inject_trace_context(span: &Span) -> HashMap<String, String> {
    let mut carrier = HashMap::new();
    global::get_text_map_propagator(|propagator| {
        propagator.inject_context(&span.context(), &mut carrier);
    });
    carrier
}

/// Parent a newly created, not-yet-entered span to a message's remote context.
/// Missing/invalid context or a disabled telemetry layer never fails execution.
pub fn accept_trace_context(span: &Span, carrier: &HashMap<String, String>) {
    // Never inherit thread-local context from the shared connection when the
    // message is missing a valid parent. An empty context makes it a root.
    let parent = global::get_text_map_propagator(|propagator| {
        propagator.extract_with_context(&opentelemetry::Context::new(), carrier)
    });
    let _ = span.set_parent(parent);
}

/// Trace context propagation: associate the current span with the `OTel` trace of the given request,
/// if any and valid.
pub fn accept_trace<B>(request: http::Request<B>) -> http::Request<B> {
    // Current context, if no or invalid data is received.
    let parent_context = global::get_text_map_propagator(|propagator| {
        propagator.extract(&HeaderExtractor(request.headers()))
    });

    #[allow(unused_must_use)]
    // do nothing when errors happen
    Span::current().set_parent(parent_context);

    request
}

/// Recorcd the `OTel` trace ID of the given request as "`trace_id`" field in the current span.
pub fn record_trace_id<B>(request: Request<B>) -> Request<B> {
    let span = Span::current();

    let trace_id = span.context().span().span_context().trace_id();
    span.record("trace_id", trace_id.to_string());

    request
}

pub mod grpc {
    use opentelemetry::{global, propagation::Injector};
    use tonic::{
        Request, Status,
        metadata::{MetadataKey, MetadataMap, MetadataValue},
    };
    use tracing::{Span, warn};
    use tracing_opentelemetry::OpenTelemetrySpanExt;

    use crate::error::StdErrorExt;

    /// Trace context propagation: send the trace context by injecting it into the metadata of the given
    /// request.
    pub fn send_trace<T>(mut request: Request<T>) -> Result<Request<T>, Status> {
        global::get_text_map_propagator(|propagator| {
            let context = Span::current().context();
            propagator.inject_context(&context, &mut MetadataInjector(request.metadata_mut()));
        });

        Ok(request)
    }

    struct MetadataInjector<'a>(&'a mut MetadataMap);

    impl Injector for MetadataInjector<'_> {
        fn set(&mut self, key: &str, value: String) {
            match MetadataKey::from_bytes(key.as_bytes()) {
                Ok(key) => match MetadataValue::try_from(&value) {
                    Ok(value) => {
                        self.0.insert(key, value);
                    }

                    Err(error) => warn!(value, error = error.as_chain(), "parse metadata value"),
                },

                Err(error) => warn!(key, error = error.as_chain(), "parse metadata key"),
            }
        }
    }
}
