use std::{net::SocketAddr, time::Duration};

use clap::Parser;
use opendal::Operator;
use quark_core::net::{TcpListener, connect_grpc};
use quark_core::proto::{
    HeartbeatRequest, RegisterWorkerRequest, coordinator_service_client::CoordinatorServiceClient,
    worker_service_server::WorkerServiceServer,
};
use quark_worker::grpc::*;
use tonic::{Request, transport::Server};
use tracing::{info, warn};

/// Worker for Quark
#[derive(Parser)]
struct Args {
    #[arg(long, default_value = "127.0.0.1:0")]
    listen_addr: SocketAddr,

    #[arg(long, default_value = "/tmp/quarkfs-worker/worker1/")]
    data_dir: String,

    #[arg(long, default_value = "[::1]:50000")]
    coordinator_addr: SocketAddr,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();

    tracing_subscriber::fmt::init();

    let listener = TcpListener::bind(args.listen_addr).await?;
    let addr = listener.local_addr()?;

    let builder = opendal::services::Fs::default().root(&args.data_dir);
    let operator = Operator::new(builder)?.finish();

    let endpoint = connect_grpc(format!("http://{}", args.coordinator_addr)).await?;
    let mut coordinator_client = CoordinatorServiceClient::new(endpoint);

    let res = coordinator_client
        .register_worker(RegisterWorkerRequest {
            advertise_addr: addr.to_string(),
        })
        .await;

    if res.is_ok() {
        info!("Successfully registered with coordinator.")
    }

    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(10)).await;
            let res = coordinator_client
                .heartbeat(Request::new(HeartbeatRequest {}))
                .await;
            if let Err(err) = res {
                warn!("Error while sending heartbeat to coordinator: {err}")
            }
        }
    });

    let worker = worker::WorkerService { fs: operator };

    info!("Quark worker listening on {}", addr);

    let router = Server::builder().add_service(WorkerServiceServer::new(worker));

    quark_core::net::serve_grpc(addr, router).await?;

    Ok(())
}
