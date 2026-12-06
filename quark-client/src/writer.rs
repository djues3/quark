//! High-level block writer for file uploads.
//!
//! Encapsulates the full upload workflow:
//! 1. Create file on coordinator
//! 2. Allocate blocks
//! 3. Stream data to workers
//! 4. Complete/abandon file

use crate::error::{ClientError, Result};
use crate::identity::ClientIdentity;
use crate::{CoordinatorClient, WorkerClient, WorkerPool};
use bytes::Bytes;
use std::future::Future;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tracing::{debug, info, instrument, warn};

/// Default block size (64 MB, same as HDFS).
pub const DEFAULT_BLOCK_SIZE: usize = 64 * 1024 * 1024;
const MAX_CONCURRENT_BLOCK_UPLOADS: usize = 4;

/// Configuration for the block writer.
#[derive(Debug, Clone)]
pub struct BlockWriterConfig {
    /// Size of each block in bytes (default: 64MB).
    pub block_size: usize,
    /// Size of chunks to stream to workers (default: 256KB).
    pub chunk_size: usize,
    /// Coordinator address.
    pub coordinator_addr: String,
    /// Keepalive period for active uploads (default: 20s, below the 60s lease).
    pub lease_renewal_interval: Duration,
    /// Maximum time allowed for renewal/failure-cleanup RPCs (default: 5s).
    pub lease_rpc_timeout: Duration,
    /// Optional per-file replication factor (`None` uses the coordinator default).
    pub replication_factor: Option<u32>,
}

impl Default for BlockWriterConfig {
    fn default() -> Self {
        Self {
            block_size: DEFAULT_BLOCK_SIZE,
            chunk_size: crate::worker::DEFAULT_CHUNK_SIZE,
            coordinator_addr: "http://[::1]:50000".to_string(),
            lease_renewal_interval: Duration::from_secs(20),
            lease_rpc_timeout: Duration::from_secs(5),
            replication_factor: None,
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

    /// Set the keepalive period; it must be shorter than the coordinator lease.
    #[must_use]
    pub fn with_lease_renewal_interval(mut self, interval: Duration) -> Self {
        self.lease_renewal_interval = interval;
        self
    }

    #[must_use]
    pub fn with_lease_rpc_timeout(mut self, timeout: Duration) -> Self {
        self.lease_rpc_timeout = timeout;
        self
    }

    /// Override the target replication factor for uploaded files.
    #[must_use]
    pub fn with_replication_factor(mut self, replication_factor: u32) -> Self {
        self.replication_factor = Some(replication_factor);
        self
    }
}

/// High-level writer for uploading files to Quark.
///
/// Handles the full upload workflow, including coordination with
/// the coordinator for block allocation and streaming to workers.
#[derive(Debug, Clone)]
pub struct BlockWriter {
    coordinator: CoordinatorClient,
    config: BlockWriterConfig,
    /// Shared pool of connected worker clients.
    worker_clients: WorkerPool,
}

impl BlockWriter {
    /// Create a new block writer with the given configuration.
    #[instrument(skip(identity))]
    pub async fn new(config: BlockWriterConfig, identity: ClientIdentity) -> Result<Self> {
        if config.block_size == 0
            || config.chunk_size == 0
            || config.lease_renewal_interval.is_zero()
            || config.lease_rpc_timeout.is_zero()
            || config.replication_factor == Some(0)
        {
            return Err(ClientError::InvalidArgument(
                "block/chunk sizes, lease renewal durations, and replication factor must be nonzero"
                    .into(),
            ));
        }
        let coordinator =
            CoordinatorClient::connect(config.coordinator_addr.clone(), identity).await?;

        Ok(Self {
            coordinator,
            config,
            worker_clients: WorkerPool::new(),
        })
    }

    pub fn from_coordinator_and_pool(
        coordinator: CoordinatorClient,
        config: BlockWriterConfig,
        worker_clients: WorkerPool,
    ) -> Result<Self> {
        if config.block_size == 0
            || config.chunk_size == 0
            || config.lease_renewal_interval.is_zero()
            || config.lease_rpc_timeout.is_zero()
            || config.replication_factor == Some(0)
        {
            return Err(ClientError::InvalidArgument(
                "block/chunk sizes, lease renewal durations, and replication factor must be nonzero"
                    .into(),
            ));
        }
        Ok(Self {
            coordinator,
            config,
            worker_clients,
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
    /// The write lease is renewed during allocation, reads, and block RPCs.
    /// Renewal failure aborts the transfer; dropping this future stops renewal.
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

        let created_file = self
            .coordinator
            .create_file_with_replication(&remote_path, self.config.replication_factor)
            .await?;
        let file_id = created_file.file_id.clone();
        let write_lease = created_file.write_lease;
        debug!(file_id = ?file_id, "File created in coordinator");

        let coordinator = self.coordinator.clone();
        let lease = write_lease.clone();
        let interval = self.config.lease_renewal_interval;
        let rpc_timeout = self.config.lease_rpc_timeout;

        let transfer = async {
            let num_blocks = u32::try_from(file_size.div_ceil(self.config.block_size))
                .map_err(|_| ClientError::InvalidArgument("too many upload blocks".into()))?;

            let allocation = self
                .coordinator
                .allocate_blocks(write_lease.clone(), num_blocks)
                .await?;

            if allocation.blocks.len() != num_blocks as usize {
                return Err(ClientError::InvalidArgument(
                    "incomplete block allocation".into(),
                ));
            }

            let mut bytes_written = 0;

            if allocation.blocks.len() <= 1 {
                for (block_idx, allocated_block) in allocation.blocks.into_iter().enumerate() {
                    let block_size = (file_size - bytes_written).min(self.config.block_size);
                    let mut block_data = vec![0u8; block_size];
                    reader.read_exact(&mut block_data).await?;
                    debug!(block_idx, block_size, "Uploading block");

                    let worker = allocated_block
                        .workers
                        .first()
                        .ok_or(ClientError::NoWorkersAvailable)?;

                    let block_id = allocated_block.block_id.ok_or_else(|| {
                        ClientError::InvalidArgument("allocated block is missing its ID".into())
                    })?;

                    let rest = allocated_block
                        .workers
                        .iter()
                        .skip(1)
                        .map(|w| w.advertise_addr.clone())
                        .collect();

                    self.upload_block_to_worker(
                        block_id,
                        Bytes::from(block_data),
                        &worker.advertise_addr,
                        rest,
                    )
                    .await?;
                    bytes_written += block_size;
                }
            } else {
                let permits = Arc::new(Semaphore::new(MAX_CONCURRENT_BLOCK_UPLOADS));
                let mut in_flight = JoinSet::new();
                for (block_idx, allocated_block) in allocation.blocks.into_iter().enumerate() {
                    let permit = permits.clone().acquire_owned().await.map_err(|_| {
                        ClientError::InvalidArgument("upload semaphore closed".into())
                    })?;
                    while let Some(res) = in_flight.try_join_next() {
                        res.map_err(|e| ClientError::Io(std::io::Error::other(e.to_string())))??;
                    }
                    let block_size = (file_size - bytes_written).min(self.config.block_size);
                    let mut block_data = vec![0u8; block_size];
                    reader.read_exact(&mut block_data).await?;
                    bytes_written += block_size;
                    debug!(block_idx, block_size, "Uploading block");

                    let worker = allocated_block
                        .workers
                        .first()
                        .ok_or(ClientError::NoWorkersAvailable)?;

                    let block_id = allocated_block.block_id.ok_or_else(|| {
                        ClientError::InvalidArgument("allocated block is missing its ID".into())
                    })?;

                    let worker_addr = worker.advertise_addr.clone();
                    let rest = allocated_block
                        .workers
                        .iter()
                        .skip(1)
                        .map(|w| w.advertise_addr.clone())
                        .collect();

                    let mut writer = self.clone();
                    in_flight.spawn(async move {
                        let _permit = permit;
                        writer
                            .upload_block_to_worker(
                                block_id,
                                Bytes::from(block_data),
                                worker_addr,
                                rest,
                            )
                            .await
                            .map(|_| ())
                    });
                }
                while let Some(res) = in_flight.join_next().await {
                    res.map_err(|e| ClientError::Io(std::io::Error::other(e.to_string())))??;
                }
            }
            Ok(())
        };

        let result = with_lease_renewal(transfer, interval, rpc_timeout, move || {
            let mut coordinator = coordinator.clone();
            let lease = lease.clone();
            async move { coordinator.renew_write_lease(lease).await }
        })
        .await;

        if let Err(error) = result {
            match tokio::time::timeout(rpc_timeout, self.coordinator.fail_file(write_lease)).await {
                Ok(Ok(())) => {}
                cleanup => warn!(
                    ?cleanup,
                    "Failed to abandon upload after transfer/renewal error"
                ),
            }
            return Err(error);
        }

        self.coordinator.complete_file(write_lease).await?;

        info!(
            remote = %remote_path,
            file_id = ?file_id,
            bytes_written = file_size,
            "File upload complete"
        );

        Ok(file_id)
    }

    /// Upload data directly (not from a file), slicing `Bytes` zero-copy across blocks.
    ///
    /// Useful for workers writing shuffle output.
    #[instrument(skip(self, data))]
    pub async fn upload_data(
        &mut self,
        data: Bytes,
        remote_path: impl Into<String> + std::fmt::Debug,
    ) -> Result<Vec<u8>> {
        let remote_path = remote_path.into();
        let file_size = data.len();

        let created_file = self
            .coordinator
            .create_file_with_replication(&remote_path, self.config.replication_factor)
            .await?;
        let file_id = created_file.file_id.clone();
        let write_lease = created_file.write_lease;

        let coordinator = self.coordinator.clone();
        let lease = write_lease.clone();
        let interval = self.config.lease_renewal_interval;
        let rpc_timeout = self.config.lease_rpc_timeout;

        let transfer = async {
            let num_blocks = u32::try_from(file_size.div_ceil(self.config.block_size))
                .map_err(|_| ClientError::InvalidArgument("too many upload blocks".into()))?;

            let allocation = self
                .coordinator
                .allocate_blocks(write_lease.clone(), num_blocks)
                .await?;

            if allocation.blocks.len() != num_blocks as usize {
                return Err(ClientError::InvalidArgument(
                    "incomplete block allocation".into(),
                ));
            }

            let mut offset = 0;
            for allocated_block in allocation.blocks {
                let block_size = (file_size - offset).min(self.config.block_size);
                let block_data = data.slice(offset..offset + block_size);
                offset += block_size;

                let worker = allocated_block
                    .workers
                    .first()
                    .ok_or(ClientError::NoWorkersAvailable)?;
                let block_id = allocated_block.block_id.ok_or_else(|| {
                    ClientError::InvalidArgument("allocated block is missing its ID".into())
                })?;
                let rest = allocated_block
                    .workers
                    .iter()
                    .skip(1)
                    .map(|w| w.advertise_addr.clone())
                    .collect();

                self.upload_block_to_worker(block_id, block_data, &worker.advertise_addr, rest)
                    .await?;
            }
            Ok(())
        };

        let result = with_lease_renewal(transfer, interval, rpc_timeout, move || {
            let mut coordinator = coordinator.clone();
            let lease = lease.clone();
            async move { coordinator.renew_write_lease(lease).await }
        })
        .await;

        if let Err(error) = result {
            match tokio::time::timeout(rpc_timeout, self.coordinator.fail_file(write_lease)).await {
                Ok(Ok(())) => {}
                cleanup => warn!(
                    ?cleanup,
                    "Failed to abandon upload after transfer/renewal error"
                ),
            }
            return Err(error);
        }

        self.coordinator.complete_file(write_lease).await?;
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

        let mut client = self.get_or_connect_worker(&worker_addr).await?;

        let response = client
            .upload_block(block_id, data, Some(chunk_size), pipeline)
            .await?;

        Ok(response.size)
    }

    /// Get or create a connection to a worker.
    async fn get_or_connect_worker(&self, addr: &str) -> Result<WorkerClient> {
        self.worker_clients.get_or_connect(addr).await
    }
}

/// Poll transfer and renewal independently; neither a stalled reader/block nor
/// a slow renewal RPC suspends the other. Cancellation drops both futures.
async fn with_lease_renewal<T, F, R>(
    operation: impl Future<Output = Result<T>>,
    interval: Duration,
    rpc_timeout: Duration,
    mut renew: R,
) -> Result<T>
where
    F: Future<Output = Result<()>>,
    R: FnMut() -> F,
{
    let renewal = async {
        let mut timer = tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);

        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            timer.tick().await;
            match tokio::time::timeout(rpc_timeout, renew()).await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => return error,
                Err(_) => {
                    return ClientError::Rpc(tonic::Status::deadline_exceeded(
                        "write lease renewal timed out",
                    ));
                }
            }
        }
    };

    tokio::pin!(operation, renewal);

    tokio::select! {
        biased;
        error = &mut renewal => Err(error),
        result = &mut operation => result,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    #[tokio::test]
    async fn keepalive_runs_during_stalled_operation_and_stops_on_success() {
        let renewals = Arc::new(AtomicUsize::new(0));
        let count = renewals.clone();
        with_lease_renewal(
            async {
                tokio::time::sleep(Duration::from_millis(100)).await;
                Ok(())
            },
            Duration::from_millis(10),
            Duration::from_secs(1),
            move || {
                count.fetch_add(1, Ordering::SeqCst);
                async { Ok(()) }
            },
        )
        .await
        .unwrap();
        let before = renewals.load(Ordering::SeqCst);
        assert!(before > 0);
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(renewals.load(Ordering::SeqCst), before);
    }

    #[tokio::test]
    async fn slow_renewal_does_not_block_operation_completion() {
        let result = with_lease_renewal(
            async {
                tokio::time::sleep(Duration::from_millis(30)).await;
                Ok(42)
            },
            Duration::from_millis(5),
            Duration::from_secs(1),
            || async {
                // Would never finish if polled serially with the operation.
                std::future::pending::<Result<()>>().await
            },
        );
        assert_eq!(
            tokio::time::timeout(Duration::from_millis(500), result)
                .await
                .unwrap()
                .unwrap(),
            42
        );
    }

    #[tokio::test]
    async fn renewal_failure_and_timeout_abort_stalled_operation() {
        let error = with_lease_renewal(
            std::future::pending::<Result<()>>(),
            Duration::from_millis(5),
            Duration::from_secs(1),
            || async {
                Err(ClientError::Rpc(tonic::Status::permission_denied(
                    "lease lost",
                )))
            },
        )
        .await
        .unwrap_err();
        assert!(
            matches!(error, ClientError::Rpc(status) if status.code() == tonic::Code::PermissionDenied)
        );
        let error = with_lease_renewal(
            std::future::pending::<Result<()>>(),
            Duration::from_millis(5),
            Duration::from_millis(10),
            std::future::pending::<Result<()>>,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(error, ClientError::Rpc(status) if status.code() == tonic::Code::DeadlineExceeded)
        );
    }

    #[tokio::test]
    async fn cancelling_upload_stops_renewal() {
        let count = Arc::new(AtomicUsize::new(0));
        let renewals = count.clone();
        let mut upload = Box::pin(with_lease_renewal(
            std::future::pending::<Result<()>>(),
            Duration::from_millis(5),
            Duration::from_secs(1),
            move || {
                renewals.fetch_add(1, Ordering::SeqCst);
                async { Ok(()) }
            },
        ));
        tokio::select! {
            _ = &mut upload => panic!("upload unexpectedly finished"),
            _ = tokio::time::sleep(Duration::from_millis(30)) => {}
        }
        drop(upload);
        let before = count.load(Ordering::SeqCst);
        assert!(before > 0);
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(count.load(Ordering::SeqCst), before);
    }
}
