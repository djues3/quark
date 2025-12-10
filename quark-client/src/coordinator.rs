//! High-level coordinator client wrapper.

use crate::error::{ClientError, Result};
use crate::identity::ClientIdentity;
use quark_core::proto::coordinator_service_client::CoordinatorServiceClient;
use quark_core::proto::{
    CreateDirectoryRequest, CreateFileRequest, DeleteRequest, INode, ListDirectoryRequest,
    RenameRequest, StatRequest,
};
use tonic::transport::Channel;
use tracing::{debug, instrument};

/// High-level client for communicating with the Quark coordinator.
///
/// Wraps the generated gRPC client with higher-level operations and
/// automatic lease management.
#[derive(Debug, Clone)]
pub struct CoordinatorClient {
    inner: CoordinatorServiceClient<Channel>,
    identity: ClientIdentity,
}

impl CoordinatorClient {
    /// Connect to a coordinator at the given address.
    ///
    /// # Arguments
    /// * `addr` - The coordinator address (e.g., "http://localhost:50000")
    /// * `identity` - The client identity for lease tracking
    #[instrument(skip(identity, addr))]
    pub async fn connect(addr: impl Into<String>, identity: ClientIdentity) -> Result<Self> {
        let addr = addr.into();
        debug!(addr = %addr, "Connecting to coordinator");
        let channel = quark_core::net::connect_grpc(addr).await?;
        Ok(Self {
            inner: CoordinatorServiceClient::new(channel),
            identity,
        })
    }

    /// Create a new client from an existing channel.
    pub fn from_channel(channel: Channel, identity: ClientIdentity) -> Self {
        Self {
            inner: CoordinatorServiceClient::new(channel),
            identity,
        }
    }

    /// Returns the client identity.
    pub fn identity(&self) -> ClientIdentity {
        self.identity
    }

    /// Create a new file at the given path.
    ///
    /// Returns the file's inode ID as bytes.
    #[instrument(skip(self))]
    pub async fn create_file(&mut self, path: impl Into<String> + std::fmt::Debug) -> Result<Vec<u8>> {
        let path = path.into();
        debug!(path = %path, "Creating file");
        let response = self
            .inner
            .create_file(CreateFileRequest { path })
            .await?
            .into_inner();
        Ok(response.id)
    }

    /// Create a new directory at the given path.
    ///
    /// Returns the directory's inode ID as bytes.
    #[instrument(skip(self))]
    pub async fn create_directory(&mut self, path: impl Into<String> + std::fmt::Debug) -> Result<Vec<u8>> {
        let path = path.into();
        debug!(path = %path, "Creating directory");
        let response = self
            .inner
            .create_directory(CreateDirectoryRequest { path })
            .await?
            .into_inner();
        Ok(response.id)
    }

    /// Delete a file or directory at the given path.
    ///
    /// # Arguments
    /// * `path` - The path to delete
    /// * `recursive` - If true, recursively delete directory contents
    #[instrument(skip(self))]
    pub async fn delete(&mut self, path: impl Into<String> + std::fmt::Debug, recursive: bool) -> Result<()> {
        let path = path.into();
        debug!(path = %path, recursive, "Deleting");
        self.inner
            .delete(DeleteRequest { path, recursive })
            .await?;
        Ok(())
    }

    /// Rename/move a file or directory.
    #[instrument(skip(self))]
    pub async fn rename(
        &mut self,
        from_path: impl Into<String> + std::fmt::Debug,
        to_path: impl Into<String> + std::fmt::Debug,
    ) -> Result<()> {
        let from_path = from_path.into();
        let to_path = to_path.into();
        debug!(from = %from_path, to = %to_path, "Renaming");
        self.inner
            .rename(RenameRequest { from_path, to_path })
            .await?;
        Ok(())
    }

    /// Get metadata for a file or directory.
    #[instrument(skip(self))]
    pub async fn stat(&mut self, path: impl Into<String> + std::fmt::Debug) -> Result<INode> {
        let path = path.into();
        debug!(path = %path, "Getting stat");
        let response = self.inner.stat(StatRequest { path }).await?.into_inner();
        response
            .inode
            .ok_or_else(|| ClientError::NotFound("stat returned no inode".to_string()))
    }

    /// List contents of a directory.
    #[instrument(skip(self))]
    pub async fn list_directory(&mut self, path: impl Into<String> + std::fmt::Debug) -> Result<Vec<INode>> {
        let path = path.into();
        debug!(path = %path, "Listing directory");
        let response = self
            .inner
            .list_directory(ListDirectoryRequest { path })
            .await?
            .into_inner();
        Ok(response.inode)
    }

    // TODO: Add these methods once the proto is extended:
    //
    // /// Allocate blocks for writing to a file.
    // /// Returns block IDs and target worker addresses.
    // pub async fn allocate_blocks(&mut self, file_id: &[u8], count: u32) -> Result<AllocateBlocksResponse>
    //
    // /// Complete a file upload, releasing the write lease.
    // pub async fn complete_file(&mut self, file_id: &[u8]) -> Result<()>
    //
    // /// Abandon a file upload, releasing the write lease without committing.
    // pub async fn abandon_file(&mut self, file_id: &[u8]) -> Result<()>
    //
    // /// Get block locations for reading a file.
    // pub async fn get_block_locations(&mut self, file_id: &[u8]) -> Result<Vec<BlockLocation>>
}

