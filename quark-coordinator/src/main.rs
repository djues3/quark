use opentelemetry_http::HeaderExtractor;
use quark_coordinator::{CoordinatorState, service::CoordinatorService};
use quark_core::{
    proto::coordinator_service_server::CoordinatorServiceServer,
    tracing::{accept_trace, record_trace_id},
};
use std::sync::Arc;
use std::time::Duration;
use std::{error::Error, fmt::Debug};
use tower_http::trace::TraceLayer;

use quark_coordinator::cluster::WorkerHealthMonitor;
use quark_coordinator::storage::lease::LeasePurgeLoop;
use tonic::transport::Server;
use tower::ServiceBuilder;
use tracing::info;

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let config = quark_coordinator::config::load_config();
    let _guard = quark_core::tracing::init_tracing_subscriber(
        "quark-coordinator",
        config.trace_sample_ratio,
    );

    let addr = config.listen_addr.parse()?;

    let state = Arc::new(CoordinatorState::new(config).await);

    let coordinator_service = CoordinatorService::new(state.clone());

    tokio::spawn(run_daemon_threads(state.clone()));

    info!("Quark coordinator listening on {addr}");

    Server::builder()
        .tcp_nodelay(true)
        .http2_adaptive_window(Some(true))
        .layer(
            ServiceBuilder::new()
                .layer(TraceLayer::new_for_grpc().make_span_with(make_span))
                .map_request(record_trace_id)
                .map_request(accept_trace),
        )
        .add_service(
            CoordinatorServiceServer::new(coordinator_service)
                .max_decoding_message_size(quark_core::net::MAX_GRPC_MESSAGE_SIZE)
                .max_encoding_message_size(quark_core::net::MAX_GRPC_MESSAGE_SIZE),
        )
        .serve(addr)
        .await?;

    Ok(())
}

async fn run_daemon_threads(state: Arc<CoordinatorState>) {
    // Start background monitors and loops
    let lease =
        tokio::spawn(LeasePurgeLoop::new(state.leases.clone(), Duration::from_secs(30)).run());
    let health = tokio::spawn(WorkerHealthMonitor::new(state.cluster.clone()).run());
    let replication = tokio::spawn(
        quark_coordinator::cluster::ReplicationMonitor::new(
            state.cluster.clone(),
            state.blocks.clone(),
            state.config.default_replication_factor,
            Duration::from_secs(30),
        )
        .run(),
    );

    let _ = tokio::join!(lease, health, replication);
}

fn make_span<B: Debug>(request: &http::Request<B>) -> tracing::Span {
    let parent_context = opentelemetry::global::get_text_map_propagator(|propagator| {
        propagator.extract(&HeaderExtractor(request.headers()))
    });
    let path = request.uri().path();
    let parts = path.split('/').collect::<Vec<_>>();
    let service = parts.get(1).unwrap_or(&"");
    let method = parts.get(2).unwrap_or(&"");

    let _guard = parent_context.attach();

    tracing::info_span!("incoming request",
        otel.name = %path,
        otel.kind = "server",
        rpc.system = "grpc",
        rpc.service = %service,
        rpc.method = %method,
        trace_id = tracing::field::Empty)
}
