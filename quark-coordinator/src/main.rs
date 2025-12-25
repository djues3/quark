use opentelemetry_http::HeaderExtractor;
use quark_coordinator::{CoordinatorConfig, CoordinatorState, service::CoordinatorService};
use quark_core::{
    proto::coordinator_service_server::CoordinatorServiceServer,
    tracing::{accept_trace, record_trace_id},
};
use std::{error::Error, fmt::Debug};
use tower_http::trace::TraceLayer;

use tonic::transport::Server;
use tower::ServiceBuilder;
use tracing::info;

// TODO: add config to coordinator
#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let _guard = quark_core::tracing::init_tracing_subscriber("quark-coordinator".into());

    // TODO: actually parse config from args / env-vars
    let addr = "[::1]:50000".parse()?;
    // TODO: remove this default impl and instead read from args / env-vars
    let config = CoordinatorConfig {
        //wal_path: Some("./coordinator.wal".to_string()),
        default_replication_factor: 3,
        ..Default::default()
    };

    let state = CoordinatorState::new(config).await;
    // arc clone is relatively cheap
    state.cluster.clone().start_background_thread();
    state.leases.clone().start_background_thread();
    let coordinator_service = CoordinatorService::new(state);

    info!("Quark coordinator listening on {addr}");

    Server::builder()
        .layer(
            ServiceBuilder::new()
                .layer(TraceLayer::new_for_grpc().make_span_with(make_span))
                .map_request(record_trace_id)
                .map_request(accept_trace),
        )
        .add_service(CoordinatorServiceServer::new(coordinator_service))
        .serve(addr)
        .await?;

    Ok(())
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
        rpc.system = "grpc",
        rpc.service = %service,
        rpc.method = %method,
        trace_id = tracing::field::Empty)
}
