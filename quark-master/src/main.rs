use quark_core::proto::master_service_server::MasterServiceServer;
use quark_master::{MasterConfig, MasterState, grpc::MasterService};
use tonic::transport::Server;

use std::{error::Error, sync::Arc};
use tracing::info;

// TODO: add config to master
#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    tracing_subscriber::fmt().init();

    let addr = "[::1]:50000".parse().unwrap();
    let config = MasterConfig::default();
    let state = Arc::new(MasterState::new(config));
    let master_service = MasterService::new(state.clone());

    info!("Quark master listening on {addr}");
    Server::builder()
        .add_service(MasterServiceServer::new(master_service))
        .serve(addr)
        .await?;

    Ok(())
}
