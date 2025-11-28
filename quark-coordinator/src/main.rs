use quark_coordinator::{CoordinatorConfig, CoordinatorState, service::CoordinatorService};
use quark_core::proto::coordinator_service_server::CoordinatorServiceServer;
use std::error::Error;
use tonic::transport::Server;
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
        ..Default::default()
    };

    let state = CoordinatorState::new(config).await;
    // arc clone is relatively cheap
    state.cluster.clone().start_background_thread();
    let coordinator_service = CoordinatorService::new(state);

    info!("Quark coordinator listening on {addr}");

    Server::builder()
        .add_service(CoordinatorServiceServer::new(coordinator_service))
        .serve(addr)
        .await?;

    Ok(())
}
