//! High-level block reader for file downloads.

use crate::error::{ClientError, Result};
use crate::identity::ClientIdentity;
use crate::{CoordinatorClient, WorkerClient, WorkerPool};
use quark_core::block_offset::BlockOffsetIndex;
use quark_core::proto;
use std::ops::Range;
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio_stream::StreamExt;
use tracing::{debug, info, instrument, warn};

/// High-level reader for downloading files from Quark.
#[derive(Debug, Clone)]
pub struct BlockReader {
    coordinator: CoordinatorClient,
    /// Shared pool of connected worker clients.
    worker_clients: WorkerPool,
}

impl BlockReader {
    /// Create a new block reader with the given coordinator address and identity.
    #[instrument(skip(identity))]
    pub async fn new(coordinator_addr: String, identity: ClientIdentity) -> Result<Self> {
        let coordinator = CoordinatorClient::connect(coordinator_addr, identity).await?;

        Ok(Self {
            coordinator,
            worker_clients: WorkerPool::new(),
        })
    }

    pub fn from_coordinator_client(client: CoordinatorClient) -> Self {
        Self::from_coordinator_and_pool(client, WorkerPool::new())
    }

    pub fn from_coordinator_and_pool(
        client: CoordinatorClient,
        worker_clients: WorkerPool,
    ) -> Self {
        Self {
            coordinator: client,
            worker_clients,
        }
    }

    /// Returns a reference to the coordinator client.
    pub fn coordinator(&self) -> &CoordinatorClient {
        &self.coordinator
    }

    /// Download a file to a writer (e.g., a local file).
    #[instrument(skip(self, writer))]
    pub async fn download_file<W>(&mut self, remote_path: &str, mut writer: W) -> Result<u64>
    where
        W: AsyncWrite + Unpin + Send,
    {
        info!(remote_path, "Starting file download");

        let response = self.coordinator.get_file_blocks(remote_path).await?;
        let mut total_bytes = 0;

        for block_location in response.blocks {
            let block_id = block_location.block_id.ok_or_else(|| {
                ClientError::Io(std::io::Error::other("Missing block_id in response"))
            })?;

            debug!(?block_id, "Downloading block");

            let mut success = false;
            let mut last_error = None;

            for worker in &block_location.workers {
                match self
                    .download_block_to_writer(block_id, &worker.advertise_addr, &mut writer)
                    .await
                {
                    Ok(bytes) => {
                        total_bytes += bytes;
                        success = true;
                        break;
                    }
                    Err(e) => {
                        warn!(?block_id, worker = %worker.advertise_addr, error = %e, "Failed to download block from worker, trying next");
                        last_error = Some(e);
                    }
                }
            }

            if !success {
                return Err(last_error.unwrap_or_else(|| {
                    ClientError::Io(std::io::Error::other("No workers available for block"))
                }));
            }
        }

        info!(remote_path, total_bytes, "File download complete");
        Ok(total_bytes)
    }

    /// Download a file range to a writer.
    ///
    /// The range is file-relative and end-exclusive. Empty ranges within the
    /// file are valid. Returns an error if the range is reversed or extends
    /// beyond the end of the file.
    #[instrument(skip(self, writer))]
    pub async fn download_file_range<W>(
        &mut self,
        remote_path: &str,
        range: Range<u64>,
        writer: W,
    ) -> Result<u64>
    where
        W: AsyncWrite + Unpin + Send,
    {
        if range.start > range.end {
            return Err(ClientError::InvalidArgument(format!(
                "range start {} exceeds range end {}",
                range.start, range.end
            )));
        }

        info!(remote_path, ?range, "Starting file range download");

        let response = self.coordinator.get_file_blocks(remote_path).await?;
        self.download_file_range_with_blocks(remote_path, &response, range, writer)
            .await
    }

    /// Download a file range using an already-fetched [`proto::GetFileBlocksResponse`],
    /// avoiding redundant coordinator `get_file_blocks` RPCs.
    pub async fn download_file_range_with_blocks<W>(
        &mut self,
        remote_path: &str,
        response: &proto::GetFileBlocksResponse,
        range: Range<u64>,
        mut writer: W,
    ) -> Result<u64>
    where
        W: AsyncWrite + Unpin + Send,
    {
        if range.start > range.end {
            return Err(ClientError::InvalidArgument(format!(
                "range start {} exceeds range end {}",
                range.start, range.end
            )));
        }

        let index = BlockOffsetIndex::try_new(response.blocks.iter().map(|block| block.size))
            .ok_or_else(|| {
                ClientError::Io(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "coordinator returned invalid block sizes",
                ))
            })?;

        if range.end > index.file_end() {
            return Err(ClientError::InvalidArgument(format!(
                "range end {} exceeds file size {}",
                range.end,
                index.file_end()
            )));
        }
        if range.is_empty() {
            return Ok(0);
        }

        let expected_bytes = range.end - range.start;
        let covered_blocks = index
            .cover(range)
            .ok_or_else(|| ClientError::InvalidArgument("range is not covered by the file".into()))?
            .collect::<Vec<_>>();
        let mut total_bytes = 0;

        for (block_index, block_range) in covered_blocks {
            let block_location = &response.blocks[block_index];
            let block_id = block_location.block_id.ok_or_else(|| {
                ClientError::Io(std::io::Error::other("Missing block_id in response"))
            })?;
            let mut success = false;
            let mut last_error = None;

            for worker in &block_location.workers {
                match self
                    .download_block_range(block_id, &worker.advertise_addr, block_range.clone())
                    .await
                {
                    Ok(bytes) => {
                        writer.write_all(&bytes).await?;
                        total_bytes += bytes.len() as u64;
                        success = true;
                        break;
                    }
                    Err(error) => {
                        warn!(
                            ?block_id,
                            worker = %worker.advertise_addr,
                            ?block_range,
                            error = %error,
                            "Failed to download block range from worker, trying next"
                        );
                        last_error = Some(error);
                    }
                }
            }

            if !success {
                return Err(last_error.unwrap_or_else(|| {
                    ClientError::Io(std::io::Error::other("No workers available for block"))
                }));
            }
        }

        if total_bytes != expected_bytes {
            return Err(ClientError::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                format!("downloaded {total_bytes} bytes, expected {expected_bytes}"),
            )));
        }

        info!(remote_path, total_bytes, "File range download complete");
        Ok(total_bytes)
    }

    /// Download a file into memory.
    #[instrument(skip(self))]
    pub async fn read_to_bytes(&mut self, remote_path: &str) -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        self.download_file(remote_path, &mut bytes).await?;
        Ok(bytes)
    }

    /// Download a file range into memory.
    #[instrument(skip(self))]
    pub async fn read_range_to_bytes(
        &mut self,
        remote_path: &str,
        range: Range<u64>,
    ) -> Result<Vec<u8>> {
        let mut bytes =
            Vec::with_capacity(usize::try_from(range.end.saturating_sub(range.start)).unwrap_or(0));
        self.download_file_range(remote_path, range, &mut bytes)
            .await?;
        Ok(bytes)
    }

    /// Download a file range into memory using already-fetched block metadata.
    pub async fn read_range_to_bytes_with_blocks(
        &mut self,
        remote_path: &str,
        blocks: &proto::GetFileBlocksResponse,
        range: Range<u64>,
    ) -> Result<Vec<u8>> {
        let mut bytes =
            Vec::with_capacity(usize::try_from(range.end.saturating_sub(range.start)).unwrap_or(0));
        self.download_file_range_with_blocks(remote_path, blocks, range, &mut bytes)
            .await?;
        Ok(bytes)
    }

    /// Download a single block from a worker to a writer.
    async fn download_block_to_writer<W>(
        &mut self,
        block_id: proto::BlockId,
        worker_addr: &str,
        writer: &mut W,
    ) -> Result<u64>
    where
        W: AsyncWrite + Unpin + Send,
    {
        let mut client = self.get_or_connect_worker(worker_addr).await?;
        let mut stream = client.download_block(block_id).await?;
        let mut block_bytes = 0;

        while let Some(res) = stream.next().await {
            let chunk = res?;

            // Verify checksum
            if !quark_core::verify_chunk_checksum(&chunk.data, &chunk.checksum) {
                return Err(ClientError::Io(std::io::Error::other(
                    "Checksum mismatch during download",
                )));
            }

            writer.write_all(&chunk.data).await?;
            block_bytes += chunk.data.len() as u64;
        }

        Ok(block_bytes)
    }

    /// Download a range from a single block.
    async fn download_block_range(
        &mut self,
        block_id: proto::BlockId,
        worker_addr: &str,
        range: Range<u64>,
    ) -> Result<Vec<u8>> {
        let expected_bytes = range.end - range.start;
        let mut client = self.get_or_connect_worker(worker_addr).await?;
        let mut stream = client
            .download_block_range(block_id, Some(range.start), Some(expected_bytes))
            .await?;
        let mut bytes = Vec::with_capacity(usize::try_from(expected_bytes).unwrap_or(0));

        while let Some(response) = stream.next().await {
            let chunk = response?;
            if !quark_core::verify_chunk_checksum(&chunk.data, &chunk.checksum) {
                return Err(ClientError::Io(std::io::Error::other(
                    "Checksum mismatch during download",
                )));
            }
            bytes.extend_from_slice(&chunk.data);
        }

        if bytes.len() as u64 != expected_bytes {
            return Err(ClientError::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                format!(
                    "block range returned {} bytes, expected {expected_bytes}",
                    bytes.len()
                ),
            )));
        }

        Ok(bytes)
    }

    /// Get or create a connection to a worker.
    async fn get_or_connect_worker(&self, addr: &str) -> Result<WorkerClient> {
        self.worker_clients.get_or_connect(addr).await
    }
}
