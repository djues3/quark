use std::{net::SocketAddr, time::Duration};

use clap::Parser;
use opendal::Operator;
use quark_core::net::{TcpListener, connect_grpc};
use quark_core::proto::{
    HeartbeatRequest, RegisterWorkerRequest, coordinator_service_client::CoordinatorServiceClient,
    worker_service_server::WorkerServiceServer,
};
use quark_worker::service::*;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::metadata::MetadataValue;
use tonic::{Request, transport::Server};
use tracing::{debug_span, info, warn};
use tracing_subscriber::EnvFilter;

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

    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .init();

    let listener = TcpListener::bind(args.listen_addr).await?;
    let addr = listener.local_addr()?;

    let builder = opendal::services::Fs::default().root(&args.data_dir);
    let operator = Operator::new(builder)?.finish();

    let channel = connect_grpc(format!("http://{}", args.coordinator_addr)).await?;
    let mut coordinator_client = CoordinatorServiceClient::new(channel.clone());

    let res = coordinator_client
        .register_worker(RegisterWorkerRequest {
            advertise_addr: addr.to_string(),
            id: None,
            name: None,
        })
        .await?;
    info!("Successfully registered with coordinator.");

    let inner = res.into_inner();

    let name = inner.node_name;
    let id = inner.id;

    let name_token = MetadataValue::try_from(&name).expect("Name should be ASCII");
    let id_token = MetadataValue::try_from(id).expect("numbers are valid ASCII");
    tokio::spawn(async move {
        let mut client = CoordinatorServiceClient::with_interceptor(
            channel.clone(),
            move |mut req: Request<()>| {
                let meta = req.metadata_mut();
                meta.insert("x-worker-name", name_token.clone());
                meta.insert("x-worker-id", id_token.clone());
                Ok(req)
            },
        );

        loop {
            tokio::time::sleep(Duration::from_secs(10)).await;
            let _guard = debug_span!("heartbeat-loop");
            tracing::debug!("Sending heartbeat to coordinator...");
            let res = client.heartbeat(Request::new(HeartbeatRequest {})).await;
            if let Err(err) = res {
                warn!("Error while sending heartbeat to coordinator: {err}")
            }
        }
    });

    let worker = worker::WorkerService { fs: operator };

    info!("Quark worker listening on {}", addr);

    Server::builder()
        .add_service(WorkerServiceServer::new(worker))
        .serve_with_incoming(TcpListenerStream::new(listener))
        .await?;

    // quark_core::net::serve_grpc(addr, router).await?;

    Ok(())
}
