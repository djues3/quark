use std::time::Duration;

use bytes::Bytes;
use opendal_core::{
    Capability, Error, ErrorKind,
    raw::{ServiceInfo, build_rooted_abs_path, normalize_root},
};
use quark_client::{
    BlockReader, BlockWriterConfig, ClientError, ClientIdentity, CoordinatorClient, WorkerPool,
};
use quark_core::proto;
use tonic::Code;

use crate::QuarkError;
use crate::block_cache::BlockMapCache;
use crate::config::QuarkConfig;
use crate::error::Result;

#[derive(Debug, Clone)]
pub struct QuarkCore {
    pub root: String,
    pub info: ServiceInfo,
    pub capability: Capability,
    pub client: CoordinatorClient,
    pub worker_pool: WorkerPool,
    pub block_cache: BlockMapCache,
    pub block_size: usize,
    pub chunk_size: usize,
    pub replication_factor: Option<u32>,
    pub lease_renewal_interval: Duration,
    pub lease_rpc_timeout: Duration,
}

impl QuarkCore {
    pub fn new(info: ServiceInfo, capability: Capability, config: &QuarkConfig) -> Result<Self> {
        Self::new_with_runtime(info, capability, config, None, None, None)
    }

    pub fn new_with_runtime(
        info: ServiceInfo,
        capability: Capability,
        config: &QuarkConfig,
        client: Option<CoordinatorClient>,
        worker_pool: Option<WorkerPool>,
        block_cache: Option<BlockMapCache>,
    ) -> Result<Self> {
        let defaults = BlockWriterConfig::default();
        let block_size = config.block_size.unwrap_or(defaults.block_size);
        let chunk_size = config.chunk_size.unwrap_or(defaults.chunk_size);
        let replication_factor = config.replication_factor;

        if block_size == 0 || chunk_size == 0 || replication_factor == Some(0) {
            return Err(QuarkError::OpendalError(Error::new(
                ErrorKind::ConfigInvalid,
                "block_size, chunk_size, and replication_factor must be nonzero",
            )));
        }

        let client = match client {
            Some(client) => client,
            None => {
                let endpoint = tonic::transport::Endpoint::new(config.coordinator_url.clone())?;
                CoordinatorClient::from_channel(
                    endpoint.connect_lazy(),
                    ClientIdentity::new_random_client(),
                )
            }
        };

        Ok(Self {
            root: normalize_root(&config.root),
            info,
            capability,
            client,
            worker_pool: worker_pool.unwrap_or_default(),
            block_cache: block_cache.unwrap_or_default(),
            block_size,
            chunk_size,
            replication_factor,
            lease_renewal_interval: defaults.lease_renewal_interval,
            lease_rpc_timeout: defaults.lease_rpc_timeout,
        })
    }

    pub fn resolve_path(&self, path: &str) -> String {
        build_rooted_abs_path(&self.root, path)
    }

    // FIXME: Return a stream instead of reading into a Vec
    pub async fn read_file(&self, path: &str, offset: u64, length: u64) -> Result<Vec<u8>> {
        let end = offset.checked_add(length).ok_or_else(|| {
            QuarkError::QuarkClientError(ClientError::InvalidArgument(
                "read range end overflows u64".to_string(),
            ))
        })?;
        let mut block_reader =
            BlockReader::from_coordinator_and_pool(self.client.clone(), self.worker_pool.clone());
        let mut buf = Vec::new();
        if let Some(cached) = self.block_cache.get_or_fetch(path, &self.client).await? {
            block_reader
                .download_file_range_with_blocks(path, &cached.response, offset..end, &mut buf)
                .await
                .map_err(QuarkError::from)?;
        } else {
            block_reader
                .download_file_range(path, offset..end, &mut buf)
                .await
                .map_err(QuarkError::from)?;
        }
        Ok(buf)
    }

    pub async fn read_file_all(&self, path: &str) -> Result<Vec<u8>> {
        let mut block_reader =
            BlockReader::from_coordinator_and_pool(self.client.clone(), self.worker_pool.clone());
        block_reader.read_to_bytes(path).await.map_err(Into::into)
    }

    pub async fn stat(&self, path: &str) -> Result<proto::INode> {
        self.stat_abs(&self.resolve_path(path)).await
    }

    pub async fn stat_abs(&self, abs_path: &str) -> Result<proto::INode> {
        self.client
            .clone()
            .stat(strip_trailing_slash(abs_path))
            .await
            .map_err(Into::into)
    }

    pub async fn file_size(&self, path: &str) -> Result<u64> {
        let inode = self.stat_abs(path).await?;
        match inode.info {
            Some(proto::i_node::Info::FileInfo(info)) => Ok(info.size_bytes),
            _ => Err(QuarkError::QuarkClientError(ClientError::InvalidArgument(
                format!("path is not a file: {path}"),
            ))),
        }
    }

    pub async fn list_directory(&self, path: &str) -> Result<Vec<proto::INode>> {
        self.list_directory_abs(&self.resolve_path(path)).await
    }

    pub async fn list_directory_abs(&self, abs_path: &str) -> Result<Vec<proto::INode>> {
        self.client
            .clone()
            .list_directory(strip_trailing_slash(abs_path))
            .await
            .map_err(Into::into)
    }

    /// Ensure that `abs_path` and all of its missing parent directories exist.
    pub async fn ensure_dir_abs(&self, abs_path: &str) -> opendal_core::Result<()> {
        let clean = strip_trailing_slash(abs_path);
        if clean.is_empty() || clean == "/" {
            return Ok(());
        }

        // Fast path: create directly when parents already exist.
        match self.client.clone().create_directory(clean).await {
            Ok(_) => return Ok(()),
            Err(ClientError::Rpc(status)) if status.code() == Code::AlreadyExists => {
                return self.assert_is_dir_abs(clean).await;
            }
            Err(ClientError::Rpc(status)) if status.code() == Code::NotFound => {}
            Err(err) => return Err(QuarkError::from(err).into()),
        }

        // Slow path: create ancestors top-down.
        let mut current = String::new();
        for segment in clean.split('/').filter(|s| !s.is_empty()) {
            current.push('/');
            current.push_str(segment);
            match self.client.clone().create_directory(&current).await {
                Ok(_) => {}
                Err(ClientError::Rpc(status)) if status.code() == Code::AlreadyExists => {
                    self.assert_is_dir_abs(&current).await?;
                }
                Err(err) => return Err(QuarkError::from(err).into()),
            }
        }
        Ok(())
    }

    /// Ensure the parent directory of `abs_path` exists.
    pub async fn ensure_parent_dir_abs(&self, abs_path: &str) -> opendal_core::Result<()> {
        let clean = strip_trailing_slash(abs_path);
        if let Some((parent, _)) = clean.rsplit_once('/')
            && !parent.is_empty()
        {
            self.ensure_dir_abs(parent).await?;
        }
        Ok(())
    }

    async fn assert_is_dir_abs(&self, clean_abs_path: &str) -> opendal_core::Result<()> {
        let inode = self.stat_abs(clean_abs_path).await?;
        if !inode.is_directory {
            return Err(Error::new(
                ErrorKind::NotADirectory,
                format!("path already exists as a file: {clean_abs_path}"),
            ));
        }
        Ok(())
    }

    /// Delete a file or directory, treating a missing path as success (idempotent).
    ///
    /// When `recursive` is `false`, an empty directory is still removed (matching
    /// OpenDAL semantics), while a non-empty directory returns an error.
    pub async fn delete_abs(&self, abs_path: &str, recursive: bool) -> opendal_core::Result<()> {
        let clean = strip_trailing_slash(abs_path);
        let result = match self.client.clone().delete(clean, recursive).await {
            Ok(()) => Ok(()),
            Err(ClientError::Rpc(status)) if status.code() == Code::NotFound => Ok(()),
            Err(ClientError::Rpc(status))
                if !recursive && status.code() == Code::InvalidArgument =>
            {
                // Coordinator rejects non-recursive delete on any directory, even empty ones.
                match self.list_directory_abs(clean).await {
                    Ok(entries) if entries.is_empty() => {
                        match self.client.clone().delete(clean, true).await {
                            Ok(()) => Ok(()),
                            Err(ClientError::Rpc(s)) if s.code() == Code::NotFound => Ok(()),
                            Err(err) => Err(QuarkError::from(err).into()),
                        }
                    }
                    Ok(_) => Err(Error::new(
                        ErrorKind::IsADirectory,
                        format!("cannot non-recursively delete non-empty directory: {clean}"),
                    )),
                    Err(_) => Err(QuarkError::from(ClientError::Rpc(status)).into()),
                }
            }
            Err(err) => Err(QuarkError::from(err).into()),
        };
        if result.is_ok() {
            if recursive {
                self.block_cache.invalidate_prefix(clean);
            } else {
                self.block_cache.invalidate(clean);
            }
        }
        result
    }

    /// Rename `from_abs` to `to_abs`.
    ///
    /// When `if_not_exists` is `true`, an existing destination returns
    /// [`ErrorKind::ConditionNotMatch`]. Otherwise an existing destination file
    /// (or empty directory when renaming a directory) is overwritten.
    pub async fn rename_abs(
        &self,
        from_abs: &str,
        to_abs: &str,
        if_not_exists: bool,
    ) -> opendal_core::Result<()> {
        let from = strip_trailing_slash(from_abs);
        let to = strip_trailing_slash(to_abs);

        let src_inode = self.stat_abs(from).await?;
        if from == to {
            return if if_not_exists {
                Err(Error::new(
                    ErrorKind::ConditionNotMatch,
                    format!("destination already exists: {to}"),
                ))
            } else {
                Ok(())
            };
        }

        self.ensure_parent_dir_abs(to).await?;

        match self.stat_abs(to).await {
            Ok(dest_inode) => {
                if if_not_exists {
                    return Err(Error::new(
                        ErrorKind::ConditionNotMatch,
                        format!("destination already exists: {to}"),
                    ));
                }
                match (src_inode.is_directory, dest_inode.is_directory) {
                    (false, true) => {
                        return Err(Error::new(
                            ErrorKind::IsADirectory,
                            format!("cannot rename file onto directory: {to}"),
                        ));
                    }
                    (true, false) => {
                        return Err(Error::new(
                            ErrorKind::NotADirectory,
                            format!("cannot rename directory onto file: {to}"),
                        ));
                    }
                    (false, false) => {
                        self.delete_abs(to, false).await?;
                    }
                    (true, true) => {
                        let entries = self.list_directory_abs(to).await?;
                        if !entries.is_empty() {
                            return Err(Error::new(
                                ErrorKind::AlreadyExists,
                                format!("destination directory is not empty: {to}"),
                            ));
                        }
                        self.delete_abs(to, true).await?;
                    }
                }
            }
            Err(QuarkError::QuarkClientError(ClientError::Rpc(status)))
                if status.code() == Code::NotFound => {}
            Err(QuarkError::QuarkClientError(ClientError::NotFound(_))) => {}
            Err(err) => return Err(err.into()),
        }

        match self.client.clone().rename(from, to).await {
            Ok(()) => {
                self.block_cache.invalidate_prefix(from);
                self.block_cache.invalidate_prefix(to);
                Ok(())
            }
            Err(ClientError::Rpc(status))
                if if_not_exists && status.code() == Code::AlreadyExists =>
            {
                Err(Error::new(
                    ErrorKind::ConditionNotMatch,
                    format!("destination already exists: {to}"),
                ))
            }
            Err(err) => Err(QuarkError::from(err).into()),
        }
    }

    /// Allocate a single block on the active write lease and stream `data` to the
    /// assigned worker replication pipeline.
    pub async fn upload_block(&self, lease: &proto::LeaseToken, data: Bytes) -> Result<()> {
        let allocation = self
            .client
            .clone()
            .allocate_blocks(lease.clone(), 1)
            .await?;

        let allocated = allocation.blocks.into_iter().next().ok_or_else(|| {
            QuarkError::QuarkClientError(ClientError::InvalidArgument(
                "coordinator returned empty block allocation".to_string(),
            ))
        })?;

        let worker = allocated
            .workers
            .first()
            .ok_or(QuarkError::QuarkClientError(
                ClientError::NoWorkersAvailable,
            ))?;
        let block_id = allocated.block_id.ok_or_else(|| {
            QuarkError::QuarkClientError(ClientError::InvalidArgument(
                "allocated block is missing its ID".to_string(),
            ))
        })?;
        let pipeline = allocated
            .workers
            .iter()
            .skip(1)
            .map(|w| w.advertise_addr.clone())
            .collect();

        let mut worker_client = self
            .worker_pool
            .get_or_connect(&worker.advertise_addr)
            .await?;
        worker_client
            .upload_block(block_id, data, Some(self.chunk_size), pipeline)
            .await?;
        Ok(())
    }
}

pub(crate) fn strip_trailing_slash(abs_path: &str) -> &str {
    if abs_path == "/" {
        "/"
    } else {
        abs_path.trim_end_matches('/')
    }
}
