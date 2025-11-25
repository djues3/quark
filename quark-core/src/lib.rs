pub mod net;
#[allow(clippy::pedantic)]
pub mod proto {
    tonic::include_proto!("helloworld");
    tonic::include_proto!("slave");
    tonic::include_proto!("master");
}
