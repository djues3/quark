//! High-level worker client wrapper for block operations.

use crate::error::{ClientError, Result};
use bytes::Bytes;
use quark_core::proto::worker_service_client::WorkerServiceClient;
use quark_core::proto::{self, BlockMetadata, DataChunk, UploadBlockRequest, UploadBlockResponse};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;
use tokio_stream::StreamExt;
use tonic::transport::Channel;
use tracing::{debug, instrument};

/// Default chunk size for block uploads (1MB).
pub const DEFAULT_CHUNK_SIZE: usize = 1024 * 1024;

/// Shared, cheaply cloneable pool of connected [`WorkerClient`] channels.
#[derive(Debug, Clone, Default)]
pub struct WorkerPool {
    clients: Arc<RwLock<HashMap<String, WorkerClient>>>,
}

impl WorkerPool {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn get_or_connect(&self, addr: &str) -> Result<WorkerClient> {
        if let Some(client) = self.clients.read().await.get(addr).cloned() {
            return Ok(client);
        }
        let client = WorkerClient::connect(addr).await?;
        let mut guard = self.clients.write().await;
        Ok(guard.entry(addr.to_string()).or_insert(client).clone())
    }
}

/// High-level client for communicating with Quark workers.
///
/// Used for uploading and downloading data blocks.
#[derive(Debug, Clone)]
pub struct WorkerClient {
    inner: WorkerServiceClient<Channel>,
    addr: String,
}

impl WorkerClient {
    /// Connect to a worker at the given address.
    ///
    #[instrument]
    pub async fn connect(addr: impl Into<String> + std::fmt::Debug) -> Result<Self> {
        let addr = addr.into();
        debug!(addr = %addr, "Connecting to worker");
        let channel = quark_core::net::connect_grpc(addr.clone()).await?;
        Ok(Self {
            inner: WorkerServiceClient::new(channel),
            addr,
        })
    }

    /// Create a new client from an existing channel.
    #[must_use]
    pub fn from_channel(channel: Channel, addr: String) -> Self {
        Self {
            inner: WorkerServiceClient::new(channel),
            addr,
        }
    }

    /// Returns the worker address this client is connected to.
    pub fn addr(&self) -> &str {
        &self.addr
    }

    /// Upload a block to the worker.
    ///
    /// # Arguments
    /// * `block_id` - Unique identifier for the block
    /// * `data` - The block data to upload
    /// * `chunk_size` - Size of chunks to stream (defaults to 256KB)
    ///
    /// # Returns
    /// The upload response containing the block ID and total size.
    #[instrument(skip(self, data))]
    pub async fn upload_block(
        &mut self,
        block_id: quark_core::proto::BlockId,
        data: Bytes,
        chunk_size: Option<usize>,
        pipeline: Vec<String>,
    ) -> Result<UploadBlockResponse> {
        let chunk_size = chunk_size.unwrap_or(DEFAULT_CHUNK_SIZE);
        let total_size = data.len();

        debug!(?block_id, total_size, chunk_size, "Uploading block");

        let requests = self.create_upload_stream(block_id, data, chunk_size, pipeline);
        let response = self.inner.upload_block(requests).await?.into_inner();

        debug!(?block_id, size = response.size, "Block upload complete");

        Ok(response)
    }

    /// Upload a block from an async reader (e.g., file).
    ///
    /// # Arguments
    /// * `block_id` - Unique identifier for the block
    /// * `reader` - Async reader to stream data from
    /// * `chunk_size` - Size of chunks to stream (defaults to 256KB)
    /// * `pipeline` - List of worker addresses to replicate the block to
    #[instrument(skip(self, reader))]
    pub async fn upload_block_from_reader<R>(
        &mut self,
        block_id: quark_core::proto::BlockId,
        mut reader: R,
        chunk_size: Option<usize>,
        pipeline: Vec<String>,
    ) -> Result<UploadBlockResponse>
    where
        R: tokio::io::AsyncRead + Unpin + Send + 'static,
    {
        use tokio::io::AsyncReadExt;

        let chunk_size = chunk_size.unwrap_or(DEFAULT_CHUNK_SIZE);

        debug!(?block_id, chunk_size, "Uploading block from reader");

        let (tx, rx) = tokio::sync::mpsc::channel(4);

        tx.send(UploadBlockRequest {
            content: Some(quark_core::proto::upload_block_request::Content::Metadata(
                BlockMetadata {
                    block_id: Some(block_id),
                    pipeline,
                },
            )),
        })
        .await
        .map_err(|_| ClientError::Io(std::io::Error::other("channel closed")))?;

        let b_id_clone = block_id;
        tokio::spawn(async move {
            let mut buf = vec![0u8; chunk_size];
            loop {
                match reader.read(&mut buf).await {
                    Ok(0) => break, // EOF
                    Ok(n) => {
                        let chunk_data = Bytes::copy_from_slice(&buf[..n]);
                        let checksum = quark_core::chunk_checksum(&chunk_data);
                        let request = UploadBlockRequest {
                            content: Some(quark_core::proto::upload_block_request::Content::Chunk(
                                DataChunk {
                                    data: chunk_data,
                                    checksum,
                                },
                            )),
                        };
                        if tx.send(request).await.is_err() {
                            tracing::error!(
                                block_id = ?b_id_clone,
                                "Failed to send chunk"
                            );
                            break;
                        }
                    }
                    Err(e) => {
                        tracing::error!(
                            block_id = ?b_id_clone,
                            error = %e,
                            "Error reading from source"
                        );
                        break;
                    }
                }
            }
        });
        let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
        let response = self.inner.upload_block(stream).await?.into_inner();

        debug!(
            ?block_id,
            size = response.size,
            "Block upload from reader complete"
        );

        Ok(response)
    }

    /// Create a lazy, zero-copy stream of upload requests from data.
    fn create_upload_stream(
        &self,
        block_id: quark_core::proto::BlockId,
        data: Bytes,
        chunk_size: usize,
        pipeline: Vec<String>,
    ) -> impl tokio_stream::Stream<Item = UploadBlockRequest> + use<> {
        let metadata = UploadBlockRequest {
            content: Some(quark_core::proto::upload_block_request::Content::Metadata(
                BlockMetadata {
                    block_id: Some(block_id),
                    pipeline,
                },
            )),
        };

        let len = data.len();
        let chunks = (0..len).step_by(chunk_size).map(move |offset| {
            let end = (offset + chunk_size).min(len);
            let chunk = data.slice(offset..end);
            let checksum = quark_core::chunk_checksum(&chunk);
            UploadBlockRequest {
                content: Some(quark_core::proto::upload_block_request::Content::Chunk(
                    DataChunk {
                        data: chunk,
                        checksum,
                    },
                )),
            }
        });

        tokio_stream::once(metadata).chain(tokio_stream::iter(chunks))
    }

    /// Download a block from the worker.
    ///
    /// # Arguments
    /// * `block_id` - Unique identifier for the block
    ///
    /// # Returns
    /// A stream of block data chunks.
    #[instrument(skip(self))]
    pub async fn download_block(
        &mut self,
        block_id: quark_core::proto::BlockId,
    ) -> Result<tonic::Streaming<proto::DownloadBlockResponse>> {
        debug!(?block_id, "Downloading block");
        self.download_block_range(block_id, None, None).await
    }

    /// Download a block range from the worker.
    ///
    /// # Arguments
    /// * `block_id` - Unique identifier for the block
    /// * `offset` - Offset within the block to start downloading
    /// * `limit` - Number of bytes to download
    ///
    /// # Returns
    /// A stream of block data chunks.
    #[instrument(skip(self))]
    pub async fn download_block_range(
        &mut self,
        block_id: quark_core::proto::BlockId,
        offset: Option<u64>,
        limit: Option<u64>,
    ) -> Result<tonic::Streaming<proto::DownloadBlockResponse>> {
        debug!(?block_id, offset, limit, "Downloading block range");

        let response = self
            .inner
            .download_block(proto::DownloadBlockRequest {
                block_id: Some(block_id),
                limit,
                offset,
            })
            .await?
            .into_inner();
        Ok(response)
    }

    /// Lower and format representative physical task plans on this worker.
    #[instrument(skip(self, execution_plans), fields(tasks = execution_plans.len()))]
    pub async fn explain_tasks(&mut self, execution_plans: Vec<Vec<u8>>) -> Result<Vec<String>> {
        let response = self
            .inner
            .explain_tasks(proto::ExplainTasksRequest { execution_plans })
            .await?
            .into_inner();
        Ok(response.plans)
    }
}
