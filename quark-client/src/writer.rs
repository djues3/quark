//! High-level block writer for file uploads.
//!
//! Encapsulates the full upload workflow:
//! 1. Create file on coordinator
//! 2. Allocate blocks
//! 3. Stream data to workers
//! 4. Complete/abandon file

use crate::error::Result;
use crate::identity::ClientIdentity;
use crate::{CoordinatorClient, WorkerClient};
use bytes::Bytes;
use std::collections::hash_map::Entry;
use std::path::Path;
use tokio::io::{AsyncRead, AsyncReadExt};
use tracing::{debug, info, instrument, warn};

/// Default block size (64 MB, same as HDFS).
pub const DEFAULT_BLOCK_SIZE: usize = 64 * 1024 * 1024;

/// Configuration for the block writer.
#[derive(Debug, Clone)]
pub struct BlockWriterConfig {
    /// Size of each block in bytes (default: 64MB).
    pub block_size: usize,
    /// Size of chunks to stream to workers (default: 256KB).
    pub chunk_size: usize,
    /// Coordinator address.
    pub coordinator_addr: String,
}

impl Default for BlockWriterConfig {
    fn default() -> Self {
        Self {
            block_size: DEFAULT_BLOCK_SIZE,
            chunk_size: crate::worker::DEFAULT_CHUNK_SIZE,
            coordinator_addr: "http://[::1]:50000".to_string(),
        }
    }
}

impl BlockWriterConfig {
    /// Create a new config with the given coordinator address.
    pub fn with_coordinator(mut self, addr: impl Into<String>) -> Self {
        self.coordinator_addr = addr.into();
        self
    }

    /// Set the block size.
    #[must_use]
    pub fn with_block_size(mut self, size: usize) -> Self {
        self.block_size = size;
        self
    }

    /// Set the chunk size.
    #[must_use]
    pub fn with_chunk_size(mut self, size: usize) -> Self {
        self.chunk_size = size;
        self
    }
}

/// High-level writer for uploading files to Quark.
///
/// Handles the full upload workflow, including coordination with
/// the coordinator for block allocation and streaming to workers.
#[derive(Debug)]
pub struct BlockWriter {
    coordinator: CoordinatorClient,
    config: BlockWriterConfig,
    /// Cache of connected worker clients.
    worker_clients: std::collections::HashMap<String, WorkerClient>,
}

impl BlockWriter {
    /// Create a new block writer with the given configuration.
    #[instrument(skip(identity))]
    pub async fn new(config: BlockWriterConfig, identity: ClientIdentity) -> Result<Self> {
        let coordinator =
            CoordinatorClient::connect(config.coordinator_addr.clone(), identity).await?;

        Ok(Self {
            coordinator,
            config,
            worker_clients: std::collections::HashMap::new(),
        })
    }

    /// Create a new block writer with default configuration.
    pub async fn with_defaults(identity: ClientIdentity) -> Result<Self> {
        Self::new(BlockWriterConfig::default(), identity).await
    }

    /// Returns a reference to the coordinator client.
    pub fn coordinator(&self) -> &CoordinatorClient {
        &self.coordinator
    }

    /// Upload a local file to the given remote path.
    ///
    /// # Arguments
    /// * `local_path` - Path to the local file to upload
    /// * `remote_path` - Destination path in Quark
    ///
    /// # Returns
    /// The file's inode ID on success.
    #[instrument(skip(self))]
    pub async fn upload_file(
        &mut self,
        local_path: impl AsRef<Path> + std::fmt::Debug,
        remote_path: impl Into<String> + std::fmt::Debug,
    ) -> Result<Vec<u8>> {
        let local_path = local_path.as_ref();
        let remote_path = remote_path.into();

        info!(local = %local_path.display(), remote = %remote_path, "Starting file upload");

        let file = tokio::fs::File::open(local_path).await?;
        let metadata = file.metadata().await?;
        let file_size = metadata.len() as usize;

        debug!(file_size, "Local file opened");

        self.upload_from_reader(file, file_size, remote_path).await
    }

    /// Upload `file_size` bytes read from `reader` to the given remote path.
    ///
    /// Same workflow as [`Self::upload_file`], but lets the caller provide the
    /// data source — e.g. a byte-counting reader for progress reporting.
    ///
    /// # Arguments
    /// * `reader` - Source of the file contents; must yield exactly `file_size` bytes
    /// * `file_size` - Total number of bytes to upload
    /// * `remote_path` - Destination path in Quark
    ///
    /// # Returns
    /// The file's inode ID on success.
    #[instrument(skip(self, reader))]
    pub async fn upload_from_reader<R>(
        &mut self,
        mut reader: R,
        file_size: usize,
        remote_path: impl Into<String> + std::fmt::Debug,
    ) -> Result<Vec<u8>>
    where
        R: AsyncRead + Unpin + Send,
    {
        let remote_path = remote_path.into();

        let created_file = self.coordinator.create_file(&remote_path).await?;
        let file_id = created_file.file_id.clone();
        let mut write_lease = created_file.write_lease;
        debug!(file_id = ?file_id, "File created in coordinator");

        let num_blocks = file_size.div_ceil(self.config.block_size);
        debug!(num_blocks, "Blocks needed for file");

        let allocation = self
            .coordinator
            .allocate_blocks(write_lease.clone(), num_blocks as u32)
            .await?;
        if let Some(renewed_lease) = allocation.write_lease.clone() {
            write_lease = renewed_lease;
        }

        let mut bytes_written = 0;
        for (block_idx, allocated_block) in allocation.blocks.into_iter().enumerate() {
            let bytes_remaining = file_size.saturating_sub(bytes_written);
            let block_size = bytes_remaining.min(self.config.block_size);
            let mut block_data = vec![0u8; block_size];
            reader.read_exact(&mut block_data).await?;

            debug!(
                block_idx,
                block_id = ?allocated_block.block_id,
                block_size,
                "Uploading block"
            );

            if let (Some(worker_info), Some(block_id)) =
                (allocated_block.workers.first(), allocated_block.block_id)
            {
                let rest = allocated_block
                    .workers
                    .iter()
                    .skip(1)
                    .map(|w| w.advertise_addr.clone())
                    .collect::<Vec<_>>();
                if let Err(e) = self
                    .upload_block_to_worker(
                        block_id,
                        Bytes::from(block_data),
                        &worker_info.advertise_addr,
                        rest,
                    )
                    .await
                {
                    warn!(block_id = ?block_id, error = %e, "Failed to upload block, failing file");
                    self.coordinator.fail_file(write_lease.clone()).await?;
                    return Err(e);
                }
            } else {
                warn!(
                    block_id = ?allocated_block.block_id,
                    worker_info = allocated_block
                        .workers
                        .iter()
                        .map(|w| w.advertise_addr.clone())
                        .collect::<Vec<_>>()
                        .join(", "),
                    "No workers assigned for block",
                );
                continue;
            }

            bytes_written += block_size;
        }

        self.coordinator.complete_file(write_lease).await?;

        info!(
            remote = %remote_path,
            file_id = ?file_id,
            bytes_written,
            "File upload complete"
        );

        Ok(file_id)
    }

    /// Upload data directly (not from a file).
    ///
    /// Useful for workers writing shuffle output.
    #[instrument(skip(self, data))]
    pub async fn upload_data(
        &mut self,
        data: Bytes,
        remote_path: impl Into<String> + std::fmt::Debug,
    ) -> Result<Vec<u8>> {
        let remote_path = remote_path.into();
        let data_size = data.len();

        info!(remote = %remote_path, data_size, "Starting data upload");

        // Create file in coordinator
        let created_file = self.coordinator.create_file(&remote_path).await?;
        let file_id = created_file.file_id.clone();
        let mut write_lease = created_file.write_lease;
        debug!(file_id = ?file_id, "File created in coordinator");

        // Calculate blocks
        let num_blocks = data_size.div_ceil(self.config.block_size);

        // 1. Allocate blocks
        let allocation = self
            .coordinator
            .allocate_blocks(write_lease.clone(), num_blocks as u32)
            .await?;
        if let Some(renewed_lease) = allocation.write_lease.clone() {
            write_lease = renewed_lease;
        }

        for (block_idx, allocated_block) in allocation.blocks.into_iter().enumerate() {
            let start = block_idx * self.config.block_size;
            let end = (start + self.config.block_size).min(data_size);
            let block_data = data[start..end].to_vec();

            debug!(
                block_idx,
                block_id = ?allocated_block.block_id,
                block_size = block_data.len(),
                "Uploading block"
            );

            if let (Some(worker_info), Some(block_id)) =
                (allocated_block.workers.first(), allocated_block.block_id)
            {
                let rest = allocated_block
                    .workers
                    .iter()
                    .skip(1)
                    .map(|w| w.advertise_addr.clone())
                    .collect::<Vec<_>>();
                self.upload_block_to_worker(
                    block_id,
                    Bytes::from(block_data),
                    &worker_info.advertise_addr,
                    rest,
                )
                .await?;
            } else {
                warn!(
                    block_id = ?allocated_block.block_id,
                    "No workers assigned for block"
                );
            }
        }

        // 2. Complete file
        self.coordinator.complete_file(write_lease).await?;

        info!(remote = %remote_path, "Data upload complete");
        Ok(file_id)
    }

    /// Upload a block to a specific worker.
    ///
    /// This is a lower-level method used when you already have
    /// the block ID and target worker address.
    #[instrument(skip(self, data))]
    pub async fn upload_block_to_worker(
        &mut self,
        block_id: quark_core::proto::BlockId,
        data: Bytes,
        worker_addr: impl Into<String> + std::fmt::Debug,
        pipeline: Vec<String>,
    ) -> Result<u64> {
        let worker_addr = worker_addr.into();
        info!(?block_id, worker_addr = %worker_addr, "Uploading block to worker");

        let chunk_size = self.config.chunk_size;

        let client = self.get_or_connect_worker(&worker_addr).await?;

        let response = client
            .upload_block(block_id, data, Some(chunk_size), pipeline)
            .await?;

        Ok(response.size)
    }

    /// Get or create a connection to a worker.
    async fn get_or_connect_worker(&mut self, addr: &str) -> Result<&mut WorkerClient> {
        match self.worker_clients.entry(addr.to_string()) {
            Entry::Occupied(e) => Ok(e.into_mut()),
            Entry::Vacant(e) => {
                let client = WorkerClient::connect(addr).await?;
                Ok(e.insert(client))
            }
        }
    }
}
