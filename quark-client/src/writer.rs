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
use tokio::io::AsyncReadExt;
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
    pub fn with_block_size(mut self, size: usize) -> Self {
        self.block_size = size;
        self
    }

    /// Set the chunk size.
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

        let mut file = tokio::fs::File::open(local_path).await?;
        let metadata = file.metadata().await?;
        let file_size = metadata.len() as usize;

        debug!(file_size, "Local file opened");

        let file_id = self.coordinator.create_file(&remote_path).await?;
        debug!(file_id = ?file_id, "File created in coordinator");

        let num_blocks = file_size.div_ceil(self.config.block_size);
        debug!(num_blocks, "Blocks needed for file");

        // For now, we'll upload blocks sequentially
        // TODO: Once AllocateBlocks is implemented, we'll:
        // 1. Call allocate_blocks to get block IDs and worker targets
        // 2. Stream each block to the assigned workers
        // 3. Call complete_file when done

        let mut bytes_written = 0;
        for block_idx in 0..num_blocks.max(1) {
            let block_id = format!("{}-block-{}", uuid::Uuid::now_v7(), block_idx);

            let bytes_remaining = file_size.saturating_sub(bytes_written);
            let block_size = bytes_remaining.min(self.config.block_size);
            let mut block_data = vec![0u8; block_size];
            file.read_exact(&mut block_data).await?;

            debug!(
                block_idx,
                block_id = %block_id,
                block_size,
                "Uploading block"
            );

            // TODO: Get actual worker address from AllocateBlocks response
            warn!(
                block_id = %block_id,
                "Block allocation not yet implemented - block upload skipped"
            );

            bytes_written += block_size;
        }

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
        let file_id = self.coordinator.create_file(&remote_path).await?;
        debug!(file_id = ?file_id, "File created in coordinator");

        // Calculate blocks
        let num_blocks = data_size.div_ceil(self.config.block_size);

        for block_idx in 0..num_blocks.max(1) {
            let start = block_idx * self.config.block_size;
            let end = (start + self.config.block_size).min(data_size);
            let block_data = data[start..end].to_vec();
            let block_id = format!("{}-block-{}", uuid::Uuid::now_v7(), block_idx);

            debug!(
                block_idx,
                block_id = %block_id,
                block_size = block_data.len(),
                "Uploading block"
            );

            // TODO: Get actual worker address from AllocateBlocks
            warn!(
                block_id = %block_id,
                "Block allocation not yet implemented - block upload skipped"
            );
        }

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
        block_id: u64,
        data: Bytes,
        worker_addr: impl Into<String> + std::fmt::Debug,
    ) -> Result<u64> {
        let worker_addr = worker_addr.into();

        let chunk_size = self.config.chunk_size;
        // Get or create worker client
        let client = self.get_or_connect_worker(&worker_addr).await?;

        let response = client
            .upload_block(block_id, data, Some(chunk_size))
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
