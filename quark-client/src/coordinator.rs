//! High-level coordinator client wrapper.

use crate::error::{ClientError, Result};
use crate::identity::ClientIdentity;
use quark_core::proto::coordinator_service_client::CoordinatorServiceClient;
use quark_core::proto::{
    AllocateBlocksRequest, AllocateBlocksResponse, CompleteFileRequest, CreateDirectoryRequest,
    CreateFileRequest, DeleteRequest, ExplainAnalysisJobRequest, FailFileRequest,
    GetAnalysisJobRequest, GetAnalysisJobResponse, GetFileBlocksRequest, GetFileBlocksResponse,
    INode, LeaseToken, ListDirectoryRequest, RenameRequest, RenewWriteLeaseRequest, StatRequest,
    SubmitAnalysisJobRequest, SubmitAnalysisJobResponse,
};
use tonic::service::Interceptor;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::Channel;
use tonic::{Request, Status};
use tracing::{debug, instrument};

/// Interceptor that adds client identity headers to all requests.
#[derive(Debug, Clone)]
struct ClientIdentityInterceptor {
    identity: ClientIdentity,
}

impl Interceptor for ClientIdentityInterceptor {
    fn call(&mut self, mut request: Request<()>) -> std::result::Result<Request<()>, Status> {
        let id_str = self.identity.id().to_string();
        request.metadata_mut().insert(
            "x-client-id",
            id_str
                .parse()
                .map_err(|_| Status::internal("Invalid client ID"))?,
        );
        // If this is a worker acting as a client, also add the worker ID header
        if self.identity.is_worker() {
            request.metadata_mut().insert(
                "x-worker-id",
                id_str
                    .parse()
                    .map_err(|_| Status::internal("Invalid worker ID"))?,
            );
        }
        Ok(request)
    }
}

/// High-level client for communicating with the Quark coordinator.
///
/// Wraps the generated gRPC client with higher-level operations and
/// automatic lease management.
#[derive(Debug, Clone)]
pub struct CoordinatorClient {
    inner: CoordinatorServiceClient<InterceptedService<Channel, ClientIdentityInterceptor>>,
    identity: ClientIdentity,
}

#[derive(Debug, Clone)]
pub struct CreatedFile {
    pub file_id: Vec<u8>,
    pub write_lease: LeaseToken,
}

impl CoordinatorClient {
    /// Connect to a coordinator at the given address.
    ///
    /// # Arguments
    /// * `addr` - The coordinator address (e.g., "<http://localhost:50000>")
    /// * `identity` - The client identity for lease tracking
    #[instrument(skip(identity, addr))]
    pub async fn connect(addr: impl Into<String>, identity: ClientIdentity) -> Result<Self> {
        let addr = addr.into();
        debug!(addr = %addr, "Connecting to coordinator");
        let channel = quark_core::net::connect_grpc(addr).await?;
        let interceptor = ClientIdentityInterceptor { identity };
        Ok(Self {
            inner: CoordinatorServiceClient::with_interceptor(channel, interceptor),
            identity,
        })
    }

    /// Create a new client from an existing channel.
    #[must_use]
    pub fn from_channel(channel: Channel, identity: ClientIdentity) -> Self {
        let interceptor = ClientIdentityInterceptor { identity };
        Self {
            inner: CoordinatorServiceClient::with_interceptor(channel, interceptor),
            identity,
        }
    }

    /// Returns the client identity.
    pub fn identity(&self) -> ClientIdentity {
        self.identity
    }

    /// Create a new file at the given path using the coordinator's default
    /// replication factor.
    ///
    /// Returns the file's inode ID as bytes.
    #[instrument(skip(self))]
    pub async fn create_file(
        &mut self,
        path: impl Into<String> + std::fmt::Debug,
    ) -> Result<CreatedFile> {
        self.create_file_with_replication(path, None).await
    }

    /// Create a new file at the given path with an optional replication factor
    /// override (`None` uses the coordinator's default replication factor).
    #[instrument(skip(self))]
    pub async fn create_file_with_replication(
        &mut self,
        path: impl Into<String> + std::fmt::Debug,
        replication_factor: Option<u32>,
    ) -> Result<CreatedFile> {
        let path = path.into();
        debug!(path = %path, ?replication_factor, "Creating file");
        let response = self
            .inner
            .create_file(CreateFileRequest {
                path,
                replication_factor,
            })
            .await?
            .into_inner();
        let write_lease = response.write_lease.ok_or_else(|| {
            ClientError::InvalidArgument("create_file returned no write lease".to_string())
        })?;
        Ok(CreatedFile {
            file_id: response.id,
            write_lease,
        })
    }

    /// Create a new directory at the given path.
    ///
    /// Returns the directory's inode ID as bytes.
    #[instrument(skip(self))]
    pub async fn create_directory(
        &mut self,
        path: impl Into<String> + std::fmt::Debug,
    ) -> Result<Vec<u8>> {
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
    pub async fn delete(
        &mut self,
        path: impl Into<String> + std::fmt::Debug,
        recursive: bool,
    ) -> Result<()> {
        let path = path.into();
        debug!(path = %path, recursive, "Deleting");
        self.inner.delete(DeleteRequest { path, recursive }).await?;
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
    pub async fn list_directory(
        &mut self,
        path: impl Into<String> + std::fmt::Debug,
    ) -> Result<Vec<INode>> {
        let path = path.into();
        debug!(path = %path, "Listing directory");
        let response = self
            .inner
            .list_directory(ListDirectoryRequest { path })
            .await?
            .into_inner();
        Ok(response.inode)
    }

    /// Get the block mapping for a file.
    #[instrument(skip(self))]
    pub async fn get_file_blocks(
        &mut self,
        path: impl Into<String> + std::fmt::Debug,
    ) -> Result<GetFileBlocksResponse> {
        let path = path.into();
        debug!(path = %path, "Getting file blocks");
        let response = self
            .inner
            .get_file_blocks(GetFileBlocksRequest { path })
            .await?
            .into_inner();
        Ok(response)
    }

    /// Plan against current file metadata without registering a job.
    #[instrument(skip(self, encoded_plan))]
    pub async fn explain_analysis_job(&mut self, encoded_plan: Vec<u8>) -> Result<String> {
        Ok(self
            .inner
            .explain_analysis_job(ExplainAnalysisJobRequest { encoded_plan })
            .await?
            .into_inner()
            .plan)
    }

    /// Submit an encoded analysis job plan to the coordinator.
    #[instrument(skip(self, encoded_plan))]
    pub async fn submit_analysis_job(
        &mut self,
        encoded_plan: Vec<u8>,
    ) -> Result<SubmitAnalysisJobResponse> {
        debug!(
            plan_size_bytes = encoded_plan.len(),
            "Submitting analysis job"
        );
        let response = self
            .inner
            .submit_analysis_job(SubmitAnalysisJobRequest { encoded_plan })
            .await?
            .into_inner();
        Ok(response)
    }

    /// Get current status and task summary for an analysis job.
    #[instrument(skip(self))]
    pub async fn get_analysis_job(
        &mut self,
        job_id: impl Into<String> + std::fmt::Debug,
    ) -> Result<GetAnalysisJobResponse> {
        let job_id = job_id.into();
        debug!(job_id = %job_id, "Getting analysis job status");
        let response = self
            .inner
            .get_analysis_job(GetAnalysisJobRequest { job_id })
            .await?
            .into_inner();
        Ok(response)
    }

    /// Allocate blocks for writing to a file.
    /// Returns block IDs and target worker addresses.
    #[instrument(skip(self, write_lease))]
    pub async fn allocate_blocks(
        &mut self,
        write_lease: LeaseToken,
        count: u32,
    ) -> Result<AllocateBlocksResponse> {
        debug!(count, "Allocating blocks");
        let response = self
            .inner
            .allocate_blocks(AllocateBlocksRequest {
                write_lease: Some(write_lease),
                count,
            })
            .await?
            .into_inner();
        Ok(response)
    }

    /// Extend an unexpired write lease,
    #[instrument(skip(self, write_lease))]
    pub async fn renew_write_lease(&mut self, write_lease: LeaseToken) -> Result<()> {
        self.inner
            .renew_write_lease(RenewWriteLeaseRequest {
                write_lease: Some(write_lease),
            })
            .await?;
        Ok(())
    }

    /// Complete a file upload.
    #[instrument(skip(self, write_lease))]
    pub async fn complete_file(&mut self, write_lease: LeaseToken) -> Result<()> {
        debug!("Completing file");
        self.inner
            .complete_file(CompleteFileRequest {
                write_lease: Some(write_lease),
            })
            .await?;
        Ok(())
    }

    /// Fail a file upload.
    pub async fn fail_file(&mut self, write_lease: LeaseToken) -> Result<()> {
        debug!("Failing file");
        self.inner
            .fail_file(FailFileRequest {
                write_lease: Some(write_lease),
            })
            .await?;
        Ok(())
    }
}
