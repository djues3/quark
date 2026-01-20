use quark_core::proto::upload_block_request::Content;
use quark_core::proto::worker_service_client::WorkerServiceClient;
use quark_core::proto::{self, BlockMetadata, UploadBlockRequest, UploadBlockResponse};
use sha2::{Digest, Sha256};
use thiserror::Error;
use tokio::sync::mpsc::error::SendError;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Streaming;
use tracing::{Instrument, debug, info, info_span, instrument};
use uuid::Uuid;

#[derive(Debug, Error)]
enum UploadError {
    #[error("Error reading from client stream: {0}")]
    StreamError(#[from] tonic::Status),

    #[error("Stream was empty; metadata is required")]
    NoInitialMessage,

    #[error("Request message had no content")]
    MissingContent,

    #[error("Metadata must be the first message")]
    InvalidFirstMessage,

    #[error("block_id is not valid UTF-8")]
    InvalidBlockId(#[from] std::string::FromUtf8Error),

    #[error("Received unexpected metadata after the first message")]
    UnexpectedMetadata,

    #[error("Data chunk failed checksum verification")]
    ChecksumMismatch,

    #[error("Storage write failed")]
    StorageError(#[from] opendal::Error),

    #[error("Pipeline fail")]
    PipelineFail(#[from] PipelineError),
}
#[derive(Debug, Error)]
enum PipelineError {
    #[error("Failed to connect to downstream worker service: {0:?}")]
    ConnectionFailed(#[from] tonic::transport::Error),

    #[error("Failed to send message to downstream worker service: {0:?}")]
    SendFailed(#[from] SendError<UploadBlockRequest>),

    #[error("Downstream worker service returned an error: {0:?}")]
    DownstreamError(#[from] tonic::Status),

    #[error("Internal error: {0}")]
    Internal(String),
}

use tonic::metadata::MetadataValue;
use tonic::service::InterceptorLayer;
use tower::ServiceBuilder;
use quark_core::tracing::grpc::send_trace;
use std::time::Duration;
use quark_core::proto::coordinator_service_client::CoordinatorServiceClient;
use quark_core::proto::HeartbeatRequest;
use tonic::Request;
use tracing::warn;

pub struct HeartbeatDaemon {
    worker_id: u64,
    worker_name: String,
    channel: tonic::transport::Channel,
    interval: Duration,
}

impl HeartbeatDaemon {
    pub fn new(
        worker_id: u64,
        worker_name: String,
        channel: tonic::transport::Channel,
        interval: Duration,
    ) -> Self {
        Self {
            worker_id,
            worker_name,
            channel,
            interval,
        }
    }

    pub async fn run(self) {
        let name_token = MetadataValue::try_from(&self.worker_name).expect("Name should be ASCII");
        let id_token = MetadataValue::from(self.worker_id);

        let channel = ServiceBuilder::new()
            .layer(InterceptorLayer::new(send_trace))
            .layer(InterceptorLayer::new(move |mut req: Request<()>| {
                let meta = req.metadata_mut();
                meta.insert("x-worker-name", name_token.clone());
                meta.insert("x-worker-id", id_token.clone());
                Ok(req)
            }))
            .service(self.channel.clone());

        let mut client = CoordinatorServiceClient::new(channel);
        let mut interval = tokio::time::interval(self.interval);

        loop {
            interval.tick().await;
            async {
                debug!("Sending heartbeat to coordinator...");
                let res = client
                    .heartbeat(Request::new(HeartbeatRequest {
                        incremental_updates: vec![],
                    }))
                    .await;
                if let Err(err) = res {
                    warn!("Error while sending heartbeat to coordinator: {err}")
                } else {
                    debug!("Heartbeat ok")
                }
            }
            .instrument(tracing::info_span!("heartbeat"))
            .await;
        }
    }
}

pub struct WorkerService {
    pub fs: opendal::Operator,
}

#[tonic::async_trait]
impl proto::worker_service_server::WorkerService for WorkerService {
    #[instrument(skip(self, request))]
    async fn upload_block(
        &self,
        request: tonic::Request<Streaming<UploadBlockRequest>>,
    ) -> Result<tonic::Response<UploadBlockResponse>, tonic::Status> {
        let span = info_span!("Upload block request");
        async move {
            let mut stream = request.into_inner();

            match self.handle_upload_stream(&mut stream).await {
                Ok(response) => {
                    info!("Block upload successful");
                    Ok(tonic::Response::new(response))
                }
                Err(e) => {
                    tracing::error!("Block upload failed: {e}");
                    Err(e.into())
                }
            }
        }
        .instrument(span)
        .await
    }
}

impl WorkerService {
    #[instrument(skip(self, stream))]
    async fn handle_upload_stream(
        &self,
        stream: &mut Streaming<UploadBlockRequest>,
    ) -> Result<UploadBlockResponse, UploadError> {
        debug!("Starting block upload stream");
        let (block_id, mut pipeline) = self.handle_metadata(stream).await?;
        let mut downstream_tx = None;
        let mut downstream_handle = None;
        if !pipeline.is_empty() {
            let next = pipeline.remove(0);
            let (tx, rx) = tokio::sync::mpsc::channel(16);
            match tx
                .send(UploadBlockRequest {
                    content: Some(Content::Metadata(BlockMetadata { block_id, pipeline })),
                })
                .await
            {
                Ok(_) => {}
                Err(e) => {
                    return Err(UploadError::PipelineFail(PipelineError::SendFailed(e)));
                }
            };
            let mut client = match WorkerServiceClient::connect(next).await {
                Ok(c) => c,
                Err(e) => {
                    tracing::error!("Failed to connect to worker service: {}", e);
                    return Err(UploadError::PipelineFail(e.into()));
                }
            };
            let rx_stream = ReceiverStream::new(rx);

            downstream_handle = Some(tokio::spawn(async move {
                if let Err(e) = client.upload_block(rx_stream).await {
                    tracing::error!("Failed to send message to downstream worker service: {}", e);
                    return Err(UploadError::PipelineFail(PipelineError::DownstreamError(e)));
                }
                Ok(())
            }));
            downstream_tx = Some(tx);
        }

        // the uuid protects against races in case of client retry
        let part_file = format!("{block_id}.{}.part", Uuid::now_v7());
        info!(block_id = %block_id, "Received metadata, starting chunk processing.");
        let mut total_size: u64 = 0;
        while let Some(message) = stream.next().await {
            let message = message?;

            if let Some(tx) = &downstream_tx {
                match tx.send(message.clone()).await {
                    Ok(_) => {}
                    Err(e) => {
                        tracing::error!(
                            "Failed to send message to downstream worker service: {}",
                            e
                        );
                        return Err(UploadError::PipelineFail(PipelineError::SendFailed(e)));
                    }
                };
            }

            match message.content {
                Some(Content::Chunk(chunk)) => {
                    if !verify_checksum(&chunk.data, &chunk.checksum) {
                        self.fs.delete(&part_file).await.ok();
                        return Err(UploadError::ChecksumMismatch);
                    }
                    let chunk_size = chunk.data.len();

                    self.fs
                        .write_with(&part_file, chunk.data)
                        .append(true)
                        .await?;
                    total_size += chunk_size as u64;
                    info!(block_id = %block_id, chunk_size, "Appended chunk to partfile");
                }
                Some(Content::Metadata(_)) => {
                    return Err(UploadError::UnexpectedMetadata);
                }
                None => {
                    return Err(UploadError::MissingContent);
                }
            }
        }

        drop(downstream_tx);
        if let Some(handle) = downstream_handle.take() {
            let res = handle.await;
            if let Err(e) = res {
                tracing::error!(
                    "Failed to process downstream worker service messages: {}",
                    e
                );
                return Err(UploadError::PipelineFail(PipelineError::Internal(
                    e.to_string(),
                )));
            }
        }

        info!(block_id = %block_id, part_file = %part_file, total_size, "Block upload finished, commiting file.");
        self.fs.rename(&part_file, &format!("{block_id}")).await?;

        Ok(UploadBlockResponse {
            block_id,
            size: total_size,
        })
    }

    async fn handle_metadata(
        &self,
        stream: &mut Streaming<UploadBlockRequest>,
    ) -> Result<(u64, Vec<String>), UploadError> {
        let first = stream.next().await.ok_or(UploadError::NoInitialMessage)??;
        match first.content {
            Some(Content::Metadata(meta)) => {
                Ok((meta.block_id, meta.pipeline))
            }
            Some(_) => Err(UploadError::InvalidFirstMessage),
            None => Err(UploadError::NoInitialMessage),
        }
    }
}

#[allow(deprecated)] // as_slice is deprecated in generic_array, but sha2 doesn't use that version yet.
fn verify_checksum(data: &[u8], checksum: &[u8]) -> bool {
    let hash = Sha256::digest(data);

    hash.as_slice() == checksum
}

impl From<UploadError> for tonic::Status {
    fn from(value: UploadError) -> Self {
        match value {
            UploadError::NoInitialMessage
            | UploadError::MissingContent
            | UploadError::InvalidFirstMessage
            | UploadError::InvalidBlockId(_)
            | UploadError::UnexpectedMetadata => {
                tonic::Status::failed_precondition(value.to_string())
            }
            UploadError::ChecksumMismatch => tonic::Status::invalid_argument(value.to_string()),
            UploadError::StorageError(internal) => {
                info!("{internal}");
                tonic::Status::internal("Internal storage error occurred")
            }
            UploadError::PipelineFail(e) => {
                tonic::Status::internal(format!("Pipeline failed: {e}"))
            }
            UploadError::StreamError(status) => status,
        }
    }
}
