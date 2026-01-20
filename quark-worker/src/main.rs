use std::time::Duration;
use std::fmt::Debug;
use opendal::Operator;
use opentelemetry_http::HeaderExtractor;
use quark_core::net::connect_grpc;
use quark_core::proto::{
    RegisterWorkerRequest, coordinator_service_client::CoordinatorServiceClient,
    worker_service_server::WorkerServiceServer,
};
use quark_worker::service::worker::WorkerService;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use tonic::codegen::http;
use tower::ServiceBuilder;
use tower_http::trace::TraceLayer;
use tracing::{info, warn};
use quark_core::tracing::{accept_trace, record_trace_id};
use quark_worker::worker::{HeartbeatDaemon, PartFileSweeper};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = quark_worker::config::load_config();

    let hostname = std::env::var("HOSTNAME").unwrap_or_else(|_| "localhost".to_string());
    let log_name = if config.log_name == "quark_worker" {
        format!("quark-worker-{}", hostname)
    } else {
        config.log_name.clone()
    };

    let listener = TcpListener::bind(&config.listen_addr).await?;
    let addr = listener.local_addr()?;

    let _guard = quark_core::tracing::init_tracing_subscriber(log_name);

    // Use a subdirectory in data_dir based on hostname to avoid conflicts between replicas
    let data_path = std::path::Path::new(&config.data_dir).join(&hostname);
    if let Err(e) = std::fs::create_dir_all(&data_path) {
        warn!("Failed to create data directory {:?}: {}", data_path, e);
    }
    
    let builder = opendal::services::Fs::default().root(data_path.to_str().unwrap());
    let operator = Operator::new(builder)?.finish();

    let channel = connect_grpc(config.coordinator_addr.clone()).await?;
    let mut coordinator_client = CoordinatorServiceClient::new(channel.clone());

    let advertise_addr = config.advertise_addr.unwrap_or_else(|| {
        if hostname != "localhost" {
            format!("{}:{}", hostname, addr.port())
        } else {
            addr.to_string()
        }
    });

    let res = coordinator_client
        .register_worker(RegisterWorkerRequest {
            advertise_addr,
            id: None,
            name: None,
        })
        .await?;
    info!("Successfully registered with coordinator.");

    let inner = res.into_inner();

    let name = inner.node_name;
    let id = inner.id;

    let (update_tx, update_rx) = tokio::sync::mpsc::channel(100);

    let heartbeat_daemon = HeartbeatDaemon::new(
        id,
        name,
        channel.clone(),
        Duration::from_secs(10),
        operator.clone(),
        update_rx,
        update_tx.clone(),
    );
    tokio::spawn(heartbeat_daemon.run());

    let sweeper = PartFileSweeper::new(
        operator.clone(),
        config.gc_threshold_secs,
        config.gc_interval_secs,
    );
    tokio::spawn(sweeper.run());

    let worker = WorkerService { 
        fs: operator,
        update_tx,
    };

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
