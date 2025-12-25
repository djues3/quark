#[cfg(not(feature = "simulation"))]
pub use tokio::net::*;
#[cfg(feature = "simulation")]
pub use turmoil::net::*;

#[cfg(not(feature = "simulation"))]
pub async fn serve_grpc(
    addr: std::net::SocketAddr,
    router: tonic::transport::server::Router,
) -> Result<(), tonic::transport::Error>
where
{
    router.serve(addr).await
}

#[cfg(not(feature = "simulation"))]
pub async fn connect_grpc(
    dst: String,
) -> Result<tonic::transport::Channel, tonic::transport::Error> {
    let r= tonic::transport::Endpoint::from_shared(dst)?
        .connect()
        .await;
    tracing::debug!("Connection result: {:?}", r);
    
    r
}

#[cfg(feature = "simulation")]
pub use sim::*;

#[cfg(feature = "simulation")]
pub mod sim {
    use hyper_util::rt::TokioIo;
    use std::net::SocketAddr;
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
    use tonic::transport::server::{Connected, Router, TcpConnectInfo};
    use tonic::transport::{Channel, Error};
    use turmoil::net::{TcpListener, TcpStream};

    pub async fn serve_grpc(addr: SocketAddr, router: Router) -> Result<(), Error>
where {
        router
            .serve_with_incoming(async_stream::stream! {
                let listener = TcpListener::bind(addr).await?;
                loop {
                    yield listener.accept().await.map(|(s, _)| TurmoilConnection(s))
                }
            })
            .await
    }

    pub async fn connect_grpc(dst: String) -> Result<Channel, Error> {
        let connector = tower::service_fn(|uri: tonic::transport::Uri| async move {
            let addr_str = format!("{}:{}", uri.host().unwrap(), uri.port().unwrap());
            let stream = TcpStream::connect(addr_str).await?;
            Ok::<_, std::io::Error>(TokioIo::new(stream))
        });

        tonic::transport::Endpoint::from_shared(dst)?
            .connect_with_connector(connector)
            .await
    }

    pub struct TurmoilConnection(pub TcpStream);

    impl Connected for TurmoilConnection {
        type ConnectInfo = TcpConnectInfo;

        fn connect_info(&self) -> Self::ConnectInfo {
            Self::ConnectInfo {
                local_addr: self.0.local_addr().ok(),
                remote_addr: self.0.peer_addr().ok(),
            }
        }
    }

    impl AsyncRead for TurmoilConnection {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.0).poll_read(cx, buf)
        }
    }

    impl AsyncWrite for TurmoilConnection {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            Pin::new(&mut self.0).poll_write(cx, buf)
        }

        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.0).poll_flush(cx)
        }

        fn poll_shutdown(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.0).poll_shutdown(cx)
        }
    }
}
