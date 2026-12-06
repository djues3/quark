pub use tokio::net::*;

/// Maximum gRPC message size for coordinator/worker control streams (e.g.
/// `FinalAggregate` task plans carrying many inlined small shuffle payloads).
pub const MAX_GRPC_MESSAGE_SIZE: usize = 64 * 1024 * 1024;

pub async fn serve_grpc(
    addr: std::net::SocketAddr,
    router: tonic::transport::server::Router,
) -> Result<(), tonic::transport::Error>
where
{
    router.serve(addr).await
}

pub async fn connect_grpc(
    dst: String,
) -> Result<tonic::transport::Channel, tonic::transport::Error> {
    let r = tonic::transport::Endpoint::from_shared(dst)?
        .tcp_nodelay(true)
        .http2_adaptive_window(true)
        .connect()
        .await;
    tracing::debug!("Connection result: {:?}", r);

    r
}
