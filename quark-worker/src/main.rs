use anyhow::Context;
use opendal::Operator;
use opentelemetry_http::HeaderExtractor;
use quark_core::net::connect_grpc;
use quark_core::proto::{
    RegisterWorkerRequest, coordinator_service_client::CoordinatorServiceClient,
    worker_service_server::WorkerServiceServer,
};
use quark_core::tracing::{accept_trace, record_trace_id};
use quark_worker::config::WorkerConfig;
use quark_worker::service::worker::WorkerService;
use quark_worker::worker::{
    AnalysisDaemon, DaemonExit, DaemonManager, Heartbeater, PartFileSweeper,
};
use std::fmt::Debug;
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio_stream::wrappers::TcpListenerStream;
use tokio_stream::{Stream, StreamExt};
use tonic::codegen::http;
use tonic::transport::{Channel, Server};
use tower::ServiceBuilder;
use tower_http::trace::TraceLayer;
use tracing::{info, warn};

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let config = quark_worker::config::load_config();
    let hostname = std::env::var("HOSTNAME").unwrap_or_else(|_| "localhost".to_string());

    let log_name = if config.log_name == "quark_worker" {
        format!("quark-worker-{hostname}")
    } else {
        config.log_name.clone()
    };

    let _guard = quark_core::tracing::init_tracing_subscriber(&log_name, config.trace_sample_ratio);

    let operator = setup_storage(&config, &hostname).await?;

    let listener = TcpListener::bind(&config.listen_addr).await?;
    let addr = listener.local_addr()?;

    let channel = connect_grpc(config.coordinator_addr.clone()).await?;
    let mut coordinator_client = CoordinatorServiceClient::new(channel.clone());

    let (id, name) =
        register_with_coordinator(&mut coordinator_client, &config, &hostname, addr).await?;

    let (update_tx, update_rx) = tokio::sync::mpsc::channel(100);

    let mut daemons = DaemonManager::new();

    let heartbeat = Heartbeater::new(
        id,
        name,
        channel.clone(),
        Duration::from_secs(10),
        operator.clone(),
        update_rx,
        update_tx.clone(),
    );

    daemons.add(heartbeat);

    let analysis = AnalysisDaemon::new(
        id,
        channel.clone(),
        operator.clone(),
        config.coordinator_addr.clone(),
        config.compute_threads,
    );

    daemons.add(analysis);

    let sweeper = PartFileSweeper::new(
        operator.clone(),
        config.gc_threshold_secs,
        config.gc_interval_secs,
    );

    daemons.add(sweeper);

    let worker = WorkerService::new(operator, update_tx);

    info!("Quark worker listening on {}", addr);

    let (server_shutdown_tx, server_shutdown_rx) = oneshot::channel();
    let server = Server::builder()
        .tcp_nodelay(true)
        .http2_adaptive_window(Some(true))
        .layer(
            ServiceBuilder::new()
                .layer(TraceLayer::new_for_grpc().make_span_with(make_span))
                .map_request(record_trace_id)
                .map_request(accept_trace),
        )
        .add_service(WorkerServiceServer::new(worker))
        .serve_with_incoming_shutdown(grpc_incoming(listener), async move {
            let _ = server_shutdown_rx.await;
        });
    let mut server_handle = tokio::spawn(server);

    let server_result = tokio::select! {
        result = &mut server_handle => result,
        exit = daemons.join_next() => {
            match exit {
                DaemonExit::Clean => info!("a daemon stopped; shutting down worker"),
                DaemonExit::Failed(error) => {
                    warn!("a daemon failed: {error:?}; shutting down worker")
                }
                DaemonExit::Panicked => warn!("a daemon panicked; shutting down worker"),
            }
            let _ = server_shutdown_tx.send(());
            server_handle.await
        }
    };

    info!("Shutting down daemons...");
    daemons.shutdown_and_join().await;
    server_result.context("grpc server task failed")??;

    Ok(())
}

fn grpc_incoming(listener: TcpListener) -> impl Stream<Item = std::io::Result<TcpStream>> {
    // Bind before registration so port 0 advertises the actual bound port.
    // Tonic ignores its TCP settings for custom incoming streams, so configure
    // every accepted socket here to avoid Nagle/delayed-ACK latency on small RPCs.
    TcpListenerStream::new(listener).map(|accepted| {
        accepted.and_then(|socket| {
            socket.set_nodelay(true)?;
            Ok(socket)
        })
    })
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
        otel.name = %path,
        otel.kind = "server",
        rpc.system = "grpc",
        rpc.service = %service,
        rpc.method = %method,
        trace_id = tracing::field::Empty)
}

async fn setup_storage(config: &WorkerConfig, hostname: &str) -> anyhow::Result<Operator> {
    let data_path = std::path::Path::new(&config.data_dir).join(hostname);
    std::fs::create_dir_all(&data_path)
        .with_context(|| format!("Failed to create directory {:?}", data_path))?;

    let builder = opendal::services::Fs::default().root(data_path.to_str().unwrap());
    Ok(Operator::new(builder)?)
}

async fn register_with_coordinator(
    client: &mut CoordinatorServiceClient<Channel>,
    config: &WorkerConfig,
    hostname: &str,
    local_addr: std::net::SocketAddr,
) -> anyhow::Result<(u64, String)> {
    let advertise_addr = config.advertise_addr.clone().unwrap_or_else(|| {
        if hostname == "localhost" {
            local_addr.to_string()
        } else {
            format!("{}:{}", hostname, local_addr.port())
        }
    });

    let res = client
        .register_worker(RegisterWorkerRequest {
            advertise_addr: advertise_addr.clone(),
            id: None,
            name: None,
        })
        .await?
        .into_inner();
    info!("Successfully registered with coordinator.");

    Ok((res.id, res.node_name))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn grpc_incoming_enables_nodelay_on_every_connection() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut incoming = grpc_incoming(listener);

        for _ in 0..3 {
            let (client, accepted) = tokio::join!(TcpStream::connect(addr), incoming.next());
            let _client = client.unwrap();
            let socket = accepted.unwrap().unwrap();
            assert!(socket.nodelay().unwrap());
        }
    }
}
