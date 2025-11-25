use quark_core::proto::master_service_server::MasterServiceServer;
use quark_master::{grpc::MasterService, MasterConfig, MasterState};
use std::{error::Error, sync::Arc};
use tonic::transport::Server;
use tracing::info;
use tracing_subscriber::EnvFilter;

// TODO: add config to master
#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .init();

    // TODO: actually parse config from args / env-vars
    let addr = "[::1]:50000".parse()?;
    // TODO: remove this default impl and instead read from args / env-vars
    let config = MasterConfig {
        wal_path: Some("./master.wal".to_string()),
        ..Default::default()
    };

    let state = Arc::new(MasterState::new(config).await);
    let master_service = MasterService::new(state.clone());

    info!("Quark master listening on {addr}");
    let router = Server::builder()
        .add_service(MasterServiceServer::new(master_service));

    quark_core::net::serve_grpc(addr, router).await?;


    Ok(())
}
