pub mod net;
#[allow(clippy::pedantic)]
pub mod proto {
    tonic::include_proto!("worker");
    tonic::include_proto!("coordinator");
}
pub mod tracing;

pub mod error;
