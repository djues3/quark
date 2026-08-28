//! High-level block reader for file downloads.

use crate::error::{ClientError, Result};
use crate::identity::ClientIdentity;
use crate::{CoordinatorClient, WorkerClient};
use quark_core::proto;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::collections::hash_map::Entry;
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio_stream::StreamExt;
use tracing::{debug, info, instrument, warn};

/// High-level reader for downloading files from Quark.
#[derive(Debug)]
pub struct BlockReader {
    coordinator: CoordinatorClient,
    /// Cache of connected worker clients.
    worker_clients: HashMap<String, WorkerClient>,
}

impl BlockReader {
    /// Create a new block reader with the given coordinator address and identity.
    #[instrument(skip(identity))]
    pub async fn new(coordinator_addr: String, identity: ClientIdentity) -> Result<Self> {
        let coordinator = CoordinatorClient::connect(coordinator_addr, identity).await?;

        Ok(Self {
            coordinator,
            worker_clients: HashMap::new(),
        })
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

    /// Download a file into memory.
    #[instrument(skip(self))]
    pub async fn read_to_bytes(&mut self, remote_path: &str) -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        self.download_file(remote_path, &mut bytes).await?;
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
        let client = self.get_or_connect_worker(worker_addr).await?;
        let mut stream = client.download_block(block_id).await?;
        let mut block_bytes = 0;

        while let Some(res) = stream.next().await {
            let chunk = res?;

            // Verify checksum
            let actual_checksum = Sha256::digest(&chunk.data).to_vec();
            if actual_checksum != chunk.checksum {
                return Err(ClientError::Io(std::io::Error::other(
                    "Checksum mismatch during download",
                )));
            }

            writer.write_all(&chunk.data).await?;
            block_bytes += chunk.data.len() as u64;
        }

        Ok(block_bytes)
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
