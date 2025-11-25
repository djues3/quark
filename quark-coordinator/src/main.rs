use quark_coordinator::{CoordinatorConfig, CoordinatorState, grpc::CoordinatorService};
use quark_core::proto::coordinator_service_server::CoordinatorServiceServer;
use std::{error::Error, sync::Arc};
use tonic::transport::Server;
use tracing::info;
use tracing_subscriber::EnvFilter;

// TODO: add config to coordinator
#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .init();

    // TODO: actually parse config from args / env-vars
    let addr = "[::1]:50000".parse()?;
    // TODO: remove this default impl and instead read from args / env-vars
    let config = CoordinatorConfig {
        wal_path: Some("./coordinator.wal".to_string()),
        ..Default::default()
    };

    let state = Arc::new(CoordinatorState::new(config).await);
    let coordinator_service = CoordinatorService::new(state.clone());

    info!("Quark coordinator listening on {addr}");
    let router = Server::builder().add_service(CoordinatorServiceServer::new(coordinator_service));

    quark_core::net::serve_grpc(addr, router).await?;

    Ok(())
}
