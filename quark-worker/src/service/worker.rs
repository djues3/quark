use async_stream::try_stream;
use opendal::ErrorKind;
use quark_core::proto::upload_block_request::Content;
use quark_core::proto::worker_service_client::WorkerServiceClient;
use quark_core::proto::{self, BlockMetadata, UploadBlockRequest, UploadBlockResponse};
use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;
use thiserror::Error;
use tokio::sync::RwLock;
use tokio::sync::mpsc::error::SendError;
use tokio_stream::Stream;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Streaming;
use tonic::transport::Channel;
use tracing::{Instrument, debug, info, info_span, instrument};
use uuid::Uuid;

const DEFAULT_CHUNK_SIZE: u64 = 1024 * 1024; // 1MB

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

    #[error("block_id is not valid UUID")]
    InvalidBlockId(#[from] uuid::Error),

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

pub struct WorkerService {
    pub fs: opendal::Operator,
    pub update_tx: tokio::sync::mpsc::Sender<proto::BlockStatusUpdate>,
    peer_channels: Arc<RwLock<HashMap<String, Channel>>>,
}

impl WorkerService {
    #[must_use]
    pub fn new(
        fs: opendal::Operator,
        update_tx: tokio::sync::mpsc::Sender<proto::BlockStatusUpdate>,
    ) -> Self {
        Self {
            fs,
            update_tx,
            peer_channels: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    async fn get_or_connect_peer(
        &self,
        addr: &str,
    ) -> Result<WorkerServiceClient<Channel>, tonic::transport::Error> {
        if let Some(channel) = self.peer_channels.read().await.get(addr).cloned() {
            return Ok(WorkerServiceClient::new(channel));
        }
        let channel = quark_core::net::connect_grpc(addr.to_string()).await?;
        let mut guard = self.peer_channels.write().await;
        let ch = guard.entry(addr.to_string()).or_insert(channel).clone();
        Ok(WorkerServiceClient::new(ch))
    }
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

    type DownloadBlockStream =
        Pin<Box<dyn Stream<Item = Result<proto::DownloadBlockResponse, tonic::Status>> + Send>>;

    #[instrument(skip(self, request))]
    async fn download_block(
        &self,
        request: tonic::Request<proto::DownloadBlockRequest>,
    ) -> Result<tonic::Response<Self::DownloadBlockStream>, tonic::Status> {
        let inner = request.into_inner();
        let block_id = inner
            .block_id
            .ok_or_else(|| tonic::Status::invalid_argument("block_id is required"))?
            .to_uuid();

        let fs = self.fs.clone();
        let path = block_id.to_string();
        let meta = fs.stat(&path).await.map_err(|e| match e.kind() {
            ErrorKind::NotFound => tonic::Status::not_found("block not found"),
            _ => tonic::Status::internal(e.to_string()),
        })?;

        let total_size = meta.content_length();
        let start_offset = inner.offset.unwrap_or(0);
        if start_offset > total_size {
            return Err(tonic::Status::out_of_range(format!(
                "start offset {start_offset} exceeds block size {total_size}"
            )));
        }

        let end_offset = match inner.limit {
            Some(limit) => start_offset
                .checked_add(limit)
                .ok_or_else(|| tonic::Status::out_of_range("offset + limit overflows u64"))?,
            None => total_size,
        };

        if end_offset > total_size {
            return Err(tonic::Status::out_of_range(format!(
                "end offset {end_offset} exceeds block size {total_size}"
            )));
        }

        info!(%block_id, "Block download request");

        let stream = try_stream! {
            let reader = fs.reader(&path).await.map_err(|e| tonic::Status::internal(e.to_string()))?;

            let mut offset = start_offset;
            while offset < end_offset {
                let to_read = std::cmp::min(DEFAULT_CHUNK_SIZE, end_offset - offset);
                let buffer = reader.read(offset..offset + to_read).await.map_err(|e| tonic::Status::internal(e.to_string()))?;

                if buffer.is_empty() {
                    Err(tonic::Status::data_loss(format!(
                        "block ended unexpectedly at offset {offset}, expected {end_offset} bytes"
                    )))?;
                }

                let bytes = buffer.to_bytes();
                let checksum = quark_core::chunk_checksum(&bytes);
                let len = bytes.len() as u64;
                yield proto::DownloadBlockResponse {
                    data: bytes,
                    checksum,
                };
                offset += len;
            }
        };

        Ok(tonic::Response::new(
            Box::pin(stream) as Self::DownloadBlockStream
        ))
    }

    #[instrument(skip(self, request))]
    async fn explain_tasks(
        &self,
        request: tonic::Request<proto::ExplainTasksRequest>,
    ) -> Result<tonic::Response<proto::ExplainTasksResponse>, tonic::Status> {
        let execution_plans = request.into_inner().execution_plans;
        let mut plans = Vec::with_capacity(execution_plans.len());
        for bytes in &execution_plans {
            let task = quark_plan::decode_physical_task_plan(bytes)
                .map_err(|err| tonic::Status::invalid_argument(err.to_string()))?;
            let formatted = quark_compute::explain::physical(&task)
                .map_err(|err| tonic::Status::invalid_argument(err.to_string()))?;
            plans.push(formatted);
        }
        Ok(tonic::Response::new(proto::ExplainTasksResponse { plans }))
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
                    content: Some(Content::Metadata(BlockMetadata {
                        block_id: Some(proto::BlockId::from_uuid(block_id)),
                        pipeline,
                    })),
                })
                .await
            {
                Ok(()) => {}
                Err(e) => {
                    return Err(UploadError::PipelineFail(PipelineError::SendFailed(e)));
                }
            }
            let mut client = match self.get_or_connect_peer(&next).await {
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
        let part_file = format!("{}.{}.part", block_id, Uuid::now_v7());
        let mut writer = self.fs.writer(&part_file).await?;
        info!(block_id = %block_id, "Received metadata, starting chunk processing.");
        let mut total_size: u64 = 0;
        while let Some(message) = stream.next().await {
            let message = message?;

            if let Some(tx) = &downstream_tx {
                let mut msg = message.clone();
                if let Some(Content::Metadata(ref mut meta)) = msg.content {
                    meta.block_id = Some(proto::BlockId::from_uuid(block_id));
                }
                match tx.send(msg).await {
                    Ok(()) => {}
                    Err(e) => {
                        tracing::error!(
                            "Failed to send message to downstream worker service: {}",
                            e
                        );
                        drop(writer);
                        self.fs.delete(&part_file).await.ok();
                        return Err(UploadError::PipelineFail(PipelineError::SendFailed(e)));
                    }
                }
            }

            match message.content {
                Some(Content::Chunk(chunk)) => {
                    if !quark_core::verify_chunk_checksum(&chunk.data, &chunk.checksum) {
                        drop(writer);
                        self.fs.delete(&part_file).await.ok();
                        return Err(UploadError::ChecksumMismatch);
                    }
                    let chunk_size = chunk.data.len();

                    writer.write(chunk.data).await?;
                    total_size += chunk_size as u64;
                    debug!(block_id = %block_id, chunk_size, "Appended chunk to partfile");
                }
                Some(Content::Metadata(_)) => {
                    drop(writer);
                    self.fs.delete(&part_file).await.ok();
                    return Err(UploadError::UnexpectedMetadata);
                }
                None => {
                    drop(writer);
                    self.fs.delete(&part_file).await.ok();
                    return Err(UploadError::MissingContent);
                }
            }
        }

        writer.close().await?;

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
        self.fs.rename(&part_file, &block_id.to_string()).await?;

        // Notify HeartbeatDaemon about the new finalized block
        let _ = self
            .update_tx
            .send(proto::BlockStatusUpdate {
                block_id: Some(proto::BlockId::from_uuid(block_id)),
                status: proto::block_status_update::Status::Finalized as i32,
                size: total_size,
            })
            .await;

        Ok(UploadBlockResponse {
            block_id: Some(proto::BlockId::from_uuid(block_id)),
            size: total_size,
        })
    }

    async fn handle_metadata(
        &self,
        stream: &mut Streaming<UploadBlockRequest>,
    ) -> Result<(Uuid, Vec<String>), UploadError> {
        let first = stream.next().await.ok_or(UploadError::NoInitialMessage)??;
        match first.content {
            Some(Content::Metadata(meta)) => {
                let block_id = meta.block_id.ok_or(UploadError::MissingContent)?;
                Ok((
                    Uuid::from_u64_pair(block_id.high, block_id.low),
                    meta.pipeline,
                ))
            }
            Some(_) => Err(UploadError::InvalidFirstMessage),
            None => Err(UploadError::NoInitialMessage),
        }
    }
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
