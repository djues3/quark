use std::{net::SocketAddr, time::Duration};

use clap::Parser;
use opendal::Operator;
use quark_core::net::{TcpListener, connect_grpc};
use quark_core::proto::{
    HeartbeatRequest, RegisterSlaveRequest, master_service_client::MasterServiceClient,
    slave_service_server::SlaveServiceServer,
};
use quark_slave::grpc::*;
use tonic::{Request, transport::Server};
use tracing::{info, warn};

/// Slave for Quark
#[derive(Parser)]
struct Args {
    #[arg(long, default_value = "127.0.0.1:0")]
    listen_addr: SocketAddr,

    #[arg(long, default_value = "/tmp/quarkfs-slave/slave1/")]
    data_dir: String,

    #[arg(long, default_value = "[::1]:50000")]
    master_addr: SocketAddr,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();

    tracing_subscriber::fmt::init();

    let listener = TcpListener::bind(args.listen_addr).await?;
    let addr = listener.local_addr()?;

    let builder = opendal::services::Fs::default().root(&args.data_dir);
    let operator = Operator::new(builder)?.finish();

    let endpoint = connect_grpc(format!("http://{}", args.master_addr)).await?;
    let mut master_client = MasterServiceClient::new(endpoint);

    let res = master_client
        .register_slave(RegisterSlaveRequest {
            advertise_addr: addr.to_string(),
        })
        .await;

    if res.is_ok() {
        info!("Successfully registered with master.")
    }

    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(10)).await;
            let res = master_client
                .heartbeat(Request::new(HeartbeatRequest {}))
                .await;
            if let Err(err) = res {
                warn!("Error while sending heartbeat to master: {err}")
            }
        }
    });

    let slave = slave::SlaveService { fs: operator };

    info!("Quark slave listening on {}", addr);

    let router = Server::builder().add_service(SlaveServiceServer::new(slave));

    quark_core::net::serve_grpc(addr, router).await?;

    Ok(())
}
