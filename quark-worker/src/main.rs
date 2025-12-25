use std::{net::SocketAddr, time::Duration};
use std::fmt::Debug;
use clap::Parser;
use opendal::Operator;
use opentelemetry_http::HeaderExtractor;
use quark_core::net::connect_grpc;
use quark_core::proto::{
    HeartbeatRequest, RegisterWorkerRequest, coordinator_service_client::CoordinatorServiceClient,
    worker_service_server::WorkerServiceServer,
};
use quark_core::tracing::grpc::send_trace;
use quark_worker::service::*;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::metadata::MetadataValue;
use tonic::service::InterceptorLayer;
use tonic::{Request, transport::Server};
use tonic::codegen::http;
use tower::ServiceBuilder;
use tower_http::trace::TraceLayer;
use tracing::{Instrument, debug, info, warn};
use quark_core::tracing::{accept_trace, record_trace_id};

/// Worker for Quark
#[derive(Parser)]
struct Args {
    #[arg(long, default_value = "127.0.0.1:0")]
    listen_addr: SocketAddr,

    #[arg(long, default_value = "/tmp/quarkfs-worker/worker1/")]
    data_dir: String,

    #[arg(long, default_value = "[::1]:50000")]
    coordinator_addr: SocketAddr,

    #[arg(long, default_value = "quark_worker")]
    log_name: String,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();

    let listener = TcpListener::bind(args.listen_addr).await?;
    let addr = listener.local_addr()?;

    let _guard = quark_core::tracing::init_tracing_subscriber(args.log_name);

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
    let id_token = MetadataValue::from(id);
    tokio::spawn(async move {
        let channel = ServiceBuilder::new()
            .layer(InterceptorLayer::new(send_trace))
            .layer(InterceptorLayer::new(|mut req: Request<()>| {
                let meta = req.metadata_mut();
                meta.insert("x-worker-name", name_token.clone());
                meta.insert("x-worker-id", id_token.clone());
                Ok(req)
            }))
            .service(channel.clone());

        let mut client = CoordinatorServiceClient::new(channel);

        loop {
            tokio::time::sleep(Duration::from_secs(10)).await;
            async {
                debug!("Sending heartbeat to coordinator...");
                let res = client.heartbeat(Request::new(HeartbeatRequest {})).await;
                if let Err(err) = res {
                    warn!("Error while sending heartbeat to coordinator: {err}")
                } else {
                    debug!("Heartbeat ok")
                }
            }
            .instrument(tracing::info_span!("heartbeat"))
            .await;
        }
    });

    let worker = worker::WorkerService { fs: operator };

    info!("Quark worker listening on {}", addr);

    Server::builder()
        .layer(
            ServiceBuilder::new()
                .layer(TraceLayer::new_for_grpc().make_span_with(make_span))
                .map_request(record_trace_id)
                .map_request(accept_trace),
        )
        .add_service(WorkerServiceServer::new(worker))
        .serve_with_incoming(TcpListenerStream::new(listener))
        .await?;

    // quark_core::net::serve_grpc(addr, router).await?;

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
