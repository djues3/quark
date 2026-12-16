use crate::{
    CoordinatorState, INodeId, WorkerId,
    cluster::worker_advertise_endpoint,
    storage::{
        DirectoryEntry, EntryType, FileError,
        lease::{CoordinatorEpoch, LeaseEpoch, LeaseError, LeaseHolder, WriteLease},
    },
};
use quark_core::proto;
use quark_core::proto::i_node::Info;
use quark_core::proto::{
    BlockReportRequest, BlockReportResponse, CoordinatorToWorker, FailFileRequest,
    FailFileResponse, GetAnalysisJobRequest, GetAnalysisJobResponse, SubmitAnalysisJobRequest,
    SubmitAnalysisJobResponse, WorkerToCoordinator,
};
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};
use tracing::{debug, info, warn};

#[derive(Debug, Clone)]
pub struct CoordinatorService {
    state: Arc<CoordinatorState>,
}

impl CoordinatorService {
    #[must_use]
    pub fn new(state: Arc<CoordinatorState>) -> Self {
        Self { state }
    }
}

#[tonic::async_trait]
impl proto::coordinator_service_server::CoordinatorService for CoordinatorService {
    async fn create_file(
        &self,
        request: Request<proto::CreateFileRequest>,
    ) -> Result<Response<proto::CreateFileResponse>, Status> {
        let holder = self.get_lease_holder(&request)?;
        let inner = request.into_inner();
        let path = inner.path;
        let replication_factor = match inner.replication_factor {
            None | Some(0) => None,
            Some(rf) => Some(u8::try_from(rf).map_err(|_| {
                Status::invalid_argument(format!(
                    "replication_factor {rf} exceeds maximum {}",
                    u8::MAX
                ))
            })?),
        };

        let id = self
            .state
            .fs
            .create_file_with_replication(&path, replication_factor)
            .await?;
        let revision = self.state.fs.bump_inode_revision(id).await?;

        debug!("Created file {:?} with id {:?}", path, id);
        // Acquire write lease for the newly created file
        let write_lease = self
            .state
            .leases
            .acquire_write(id, holder, LeaseEpoch(revision))?;
        debug!("Acquired write lease for file {:?} by {:?}", id, holder);

        Ok(Response::new(proto::CreateFileResponse {
            id: id.into(),
            write_lease: Some(write_lease.into()),
        }))
    }

    async fn create_directory(
        &self,
        request: Request<proto::CreateDirectoryRequest>,
    ) -> Result<Response<proto::CreateDirectoryResponse>, Status> {
        let id = self
            .state
            .fs
            .create_directory(request.into_inner().path)
            .await?;
        Ok(Response::new(proto::CreateDirectoryResponse {
            id: id.into(),
        }))
    }

    async fn delete(
        &self,
        request: Request<proto::DeleteRequest>,
    ) -> Result<Response<proto::DeleteResponse>, Status> {
        let inner = request.into_inner();
        let (path, recursive) = (inner.path, inner.recursive);
        let block_ids = self.state.fs.delete(path, recursive).await?;

        for block_id in block_ids {
            if let Some((_, block_info)) = self.state.blocks.blocks.remove(&block_id) {
                for worker_id in block_info.locations {
                    self.state.cluster.add_command(
                        worker_id,
                        proto::WorkerCommand {
                            command: Some(proto::worker_command::Command::Delete(
                                proto::DeleteBlockCommand {
                                    block_id: Some(block_id.into()),
                                },
                            )),
                        },
                    );
                }
            }
        }

        Ok(Response::new(proto::DeleteResponse {}))
    }

    async fn rename(
        &self,
        request: Request<proto::RenameRequest>,
    ) -> Result<Response<proto::RenameResponse>, Status> {
        let inner = request.into_inner();
        let (from_path, to_path) = (inner.from_path, inner.to_path);
        let _result = self.state.fs.rename(from_path, to_path).await?;
        Ok(Response::new(proto::RenameResponse {}))
    }

    async fn stat(
        &self,
        request: Request<proto::StatRequest>,
    ) -> Result<Response<proto::StatResponse>, Status> {
        let entry = self.state.fs.stat(request.into_inner().path).await?;
        let node = self.entry_to_proto(entry);
        Ok(Response::new(proto::StatResponse { inode: Some(node) }))
    }

    async fn list_directory(
        &self,
        request: Request<proto::ListDirectoryRequest>,
    ) -> Result<Response<proto::ListDirectoryResponse>, Status> {
        let entries = self
            .state
            .fs
            .list_directory(request.into_inner().path)
            .await?;
        let proto_entries = entries
            .into_iter()
            .map(|entry| self.entry_to_proto(entry))
            .collect();
        let res = Response::new(proto::ListDirectoryResponse {
            inode: proto_entries,
        });
        Ok(res)
    }

    async fn allocate_blocks(
        &self,
        request: Request<proto::AllocateBlocksRequest>,
    ) -> Result<Response<proto::AllocateBlocksResponse>, Status> {
        let holder = self.get_lease_holder(&request)?;
        let inner = request.into_inner();
        let write_lease = self.parse_write_lease(inner.write_lease, holder)?;
        self.validate_write_lease_revision(&write_lease).await?;

        let write_lease = self.state.leases.renew_write(&write_lease)?;
        debug!(
            "Validated/renewed write lease for file {:?} by {:?}",
            write_lease.inode_id, holder
        );

        let count = inner.count as usize;
        let mut allocated_blocks = Vec::with_capacity(count);

        // Get live workers
        let live_workers: Vec<_> = self
            .state
            .cluster
            .workers
            .iter()
            .filter(|r| r.value().status == crate::cluster::WorkerStatus::Live)
            .map(|r| (*r.key(), r.value().advertise_addr.clone()))
            .collect();

        info!("Live workers: {:?}", live_workers);

        if live_workers.is_empty() {
            return Err(Status::unavailable("No live workers available"));
        }

        let inode = self.state.fs.get_inode_by_id(write_lease.inode_id).await?;
        let file_replication_factor = match inode.kind {
            crate::storage::inode::INodeKind::File {
                replication_factor, ..
            } => replication_factor,
            crate::storage::inode::INodeKind::Directory { .. } => {
                return Err(Status::invalid_argument(
                    "Cannot allocate blocks for a directory",
                ));
            }
        };
        let num_replicas = file_replication_factor
            .unwrap_or(self.state.config.default_replication_factor)
            as usize;

        let mut block_ids = Vec::with_capacity(count);

        for _ in 0..count {
            let workers_to_use = if live_workers.len() <= num_replicas {
                live_workers.clone()
            } else {
                use rand::seq::IndexedRandom;
                live_workers
                    .sample(&mut rand::rng(), num_replicas)
                    .cloned()
                    .collect()
            };

            info!("Choose {} workers for replicas", workers_to_use.len());

            let block_id = self
                .state
                .blocks
                .allocate_block(crate::storage::blocks::BlockInfo {
                    locations: workers_to_use.iter().map(|(id, _)| *id).collect(),
                    size: 0,
                    replication_factor: file_replication_factor,
                });

            block_ids.push(block_id);

            allocated_blocks.push(proto::AllocatedBlock {
                block_id: Some(block_id.into()),
                workers: workers_to_use
                    .into_iter()
                    .map(|(id, addr)| proto::WorkerInfo {
                        id: id.0,
                        advertise_addr: worker_advertise_endpoint(&addr),
                    })
                    .collect(),
            });
        }

        self.state
            .fs
            .allocate_blocks(write_lease.inode_id, block_ids)
            .await?;

        Ok(Response::new(proto::AllocateBlocksResponse {
            blocks: allocated_blocks,
            write_lease: Some(write_lease.into()),
        }))
    }

    async fn renew_write_lease(
        &self,
        request: Request<proto::RenewWriteLeaseRequest>,
    ) -> Result<Response<proto::RenewWriteLeaseResponse>, Status> {
        let holder = self.get_lease_holder(&request)?;
        let lease = self.parse_write_lease(request.into_inner().write_lease, holder)?;

        self.validate_write_lease_revision(&lease).await?;
        self.state.leases.renew_write(&lease)?;

        Ok(Response::new(proto::RenewWriteLeaseResponse {}))
    }

    async fn get_file_blocks(
        &self,
        request: Request<proto::GetFileBlocksRequest>,
    ) -> Result<Response<proto::GetFileBlocksResponse>, Status> {
        let path = request.into_inner().path;
        let entry = self.state.fs.stat(&path).await?;

        let block_ids = match entry.entry_type {
            EntryType::File { blocks } => blocks,
            EntryType::Directory { .. } => {
                return Err(Status::invalid_argument("Cannot get blocks of a directory"));
            }
        };

        let mut blocks = Vec::with_capacity(block_ids.len());
        for block_id in block_ids {
            if let Some(info) = self.state.blocks.blocks.get(&block_id) {
                let workers = info
                    .locations
                    .iter()
                    .filter_map(|&worker_id| {
                        self.state
                            .cluster
                            .workers
                            .get(&worker_id)
                            .map(|w| proto::WorkerInfo {
                                id: w.id.0,
                                advertise_addr: worker_advertise_endpoint(&w.advertise_addr),
                            })
                    })
                    .filter(|w| {
                        // Only include live workers in the block location
                        if let Some(worker) = self.state.cluster.workers.get(&WorkerId(w.id)) {
                            worker.status == crate::cluster::WorkerStatus::Live
                        } else {
                            false
                        }
                    })
                    .collect();

                blocks.push(proto::BlockLocation {
                    block_id: Some(block_id.into()),
                    size: info.size,
                    workers,
                });
            } else {
                warn!("Block {block_id} not found in blocks manager for file {path}");
                // We should probably still return it but with empty locations?
                // Or maybe it's a fatal error?
                blocks.push(proto::BlockLocation {
                    block_id: Some(block_id.into()),
                    size: 0,
                    workers: vec![],
                });
            }
        }

        Ok(Response::new(proto::GetFileBlocksResponse { blocks }))
    }

    async fn complete_file(
        &self,
        request: Request<proto::CompleteFileRequest>,
    ) -> Result<Response<proto::CompleteFileResponse>, Status> {
        let holder = self.get_lease_holder(&request)?;
        let inner = request.into_inner();
        let write_lease = self.parse_write_lease(inner.write_lease, holder)?;
        self.validate_write_lease_revision(&write_lease).await?;
        self.state.leases.validate_write(&write_lease)?;

        self.state.fs.complete_file(write_lease.inode_id).await?;

        self.state.leases.release_write(write_lease)?;
        debug!(
            "Released write lease for file {:?} by {:?}",
            write_lease.inode_id, holder
        );

        Ok(Response::new(proto::CompleteFileResponse { success: true }))
    }

    async fn fail_file(
        &self,
        request: Request<FailFileRequest>,
    ) -> Result<Response<FailFileResponse>, Status> {
        let holder = self.get_lease_holder(&request)?;
        let inner = request.into_inner();
        let write_lease = self.parse_write_lease(inner.write_lease, holder)?;
        self.validate_write_lease_revision(&write_lease).await?;
        self.state.leases.validate_write(&write_lease)?;

        self.state.fs.fail_file(write_lease.inode_id).await?;

        self.state.leases.release_write(write_lease)?;
        Ok(Response::new(FailFileResponse { success: true }))
    }

    async fn explain_analysis_job(
        &self,
        request: Request<proto::ExplainAnalysisJobRequest>,
    ) -> Result<Response<proto::ExplainAnalysisJobResponse>, Status> {
        use crate::analysis::AnalysisError;
        let plan = quark_plan::decode_logical_plan(&request.into_inner().encoded_plan)
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        let plan = self
            .state
            .analysis
            .explain_job(
                &plan,
                &self.state.fs,
                &self.state.blocks,
                &self.state.cluster,
            )
            .await
            .map_err(|error| match error {
                AnalysisError::SourceNotFound(_) => Status::not_found(error.to_string()),
                AnalysisError::NoAvailableWorker(_)
                | AnalysisError::NoAvailableStageWorker
                | AnalysisError::WorkerRpc(_) => Status::unavailable(error.to_string()),
                AnalysisError::FileSystem(err) => Status::from(err),
                _ => Status::invalid_argument(error.to_string()),
            })?;
        Ok(Response::new(proto::ExplainAnalysisJobResponse { plan }))
    }

    async fn submit_analysis_job(
        &self,
        request: Request<SubmitAnalysisJobRequest>,
    ) -> Result<Response<SubmitAnalysisJobResponse>, Status> {
        let inner = request.into_inner();
        let plan = quark_plan::decode_plan(&inner.encoded_plan)
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        let job = self
            .state
            .analysis
            .submit_job(
                inner.encoded_plan,
                plan,
                &self.state.fs,
                &self.state.blocks,
                &self.state.cluster,
            )
            .await;

        Ok(Response::new(SubmitAnalysisJobResponse {
            job_id: job.job_id,
            status: job.status as i32,
            error: job.error,
        }))
    }

    async fn get_analysis_job(
        &self,
        request: Request<GetAnalysisJobRequest>,
    ) -> Result<Response<GetAnalysisJobResponse>, Status> {
        let job_id = request.into_inner().job_id;
        let job = self
            .state
            .analysis
            .get_job(&job_id)
            .ok_or_else(|| Status::not_found(format!("analysis job not found: {job_id}")))?;
        let tasks = self.state.analysis.task_summaries(&job);
        let completed_tasks = tasks
            .iter()
            .filter(|task| task.status == proto::AnalysisTaskStatus::Succeeded as i32)
            .count() as u32;
        let failed_tasks = tasks
            .iter()
            .filter(|task| task.status == proto::AnalysisTaskStatus::Failed as i32)
            .count() as u32;

        Ok(Response::new(GetAnalysisJobResponse {
            metrics: Some(job.query_metrics(&tasks)),
            job_id: job.job_id,
            status: job.status as i32,
            total_tasks: job.task_ids.len() as u32,
            completed_tasks,
            failed_tasks,
            tasks,
            error: job.error,
        }))
    }

    #[tracing::instrument(skip(self, request))]
    async fn register_worker(
        &self,
        request: Request<proto::RegisterWorkerRequest>,
    ) -> Result<Response<proto::RegisterWorkerResponse>, Status> {
        let inner = request.into_inner();

        match (inner.id, inner.name) {
            // Do nothing - worker will be put into alive state when sending the next heartbeat
            (Some(id), Some(name)) => {
                info!("Worker ({id}, {name}) is re-registering");
                Ok(Response::new(proto::RegisterWorkerResponse {
                    id,
                    node_name: name,
                }))
            }
            // Add new worker to cluster
            (None, None) => {
                let (id, node_name) = self
                    .state
                    .cluster
                    .insert_worker(inner.advertise_addr.clone());
                info!(
                    "Registered worker: ({id},{node_name}) on address: {}",
                    inner.advertise_addr
                );
                Ok(Response::new(proto::RegisterWorkerResponse {
                    id,
                    node_name,
                }))
            }
            _ => {
                warn!("Worker sent invalid register worker request");
                Err(Status::invalid_argument(
                    "Must send both id and name to re-register",
                ))
            }
        }
    }

    #[tracing::instrument(skip(self, request))]
    async fn heartbeat(
        &self,
        request: Request<proto::HeartbeatRequest>,
    ) -> Result<Response<proto::HeartbeatResponse>, Status> {
        let (id, name) = self.get_worker_data(&request)?;
        let name = name.to_string();
        let inner = request.into_inner();

        debug!(
            "Received heartbeat from ({id}, {name}) with {} incremental updates",
            inner.incremental_updates.len()
        );

        if !inner.incremental_updates.is_empty()
            && let Err(unknown) = self
                .state
                .blocks
                .handle_incremental_updates(WorkerId(id), &inner.incremental_updates)
        {
            warn!(
                "Received incremental updates for {} unknown blocks from worker {id}",
                unknown.len()
            );
        }

        match self.state.cluster.handle_heartbeat(id) {
            Ok(()) => {
                let commands = self.state.cluster.pop_commands(WorkerId(id));
                Ok(Response::new(proto::HeartbeatResponse {
                    commands,
                    request_full_report: false,
                }))
            }
            Err(e) => Err(Status::unauthenticated(e.to_string())),
        }
    }

    async fn block_report(
        &self,
        request: Request<BlockReportRequest>,
    ) -> Result<Response<BlockReportResponse>, Status> {
        let (id, _) = self.get_worker_data(&request)?;
        let inner = request.into_inner();

        if let Err(unknown) = self
            .state
            .blocks
            .handle_block_report(WorkerId(id), &inner.blocks)
        {
            Ok(Response::new(BlockReportResponse {
                unrecognized_blocks: unknown.into_iter().map(Into::into).collect(),
            }))
        } else {
            Ok(Response::new(BlockReportResponse {
                unrecognized_blocks: Vec::new(),
            }))
        }
    }

    type JobExecutionStreamStream = ReceiverStream<Result<CoordinatorToWorker, Status>>;

    async fn job_execution_stream(
        &self,
        request: Request<Streaming<WorkerToCoordinator>>,
    ) -> Result<Response<Self::JobExecutionStreamStream>, Status> {
        let mut inbound = request.into_inner();
        let init = inbound
            .message()
            .await?
            .ok_or_else(|| Status::invalid_argument("missing worker stream init"))?;
        let Some(proto::worker_to_coordinator::Message::Init(init)) = init.message else {
            return Err(Status::invalid_argument(
                "first worker stream message must be WorkerStreamInit",
            ));
        };
        let worker_id = WorkerId(init.worker_id);
        if !self.state.cluster.workers.contains_key(&worker_id) {
            return Err(Status::unauthenticated(format!(
                "unknown worker id {}",
                worker_id.0
            )));
        }

        let (sender, receiver) = mpsc::channel(32);
        self.state
            .analysis
            .register_worker_stream(worker_id, sender.clone())
            .await;

        let analysis = self.state.analysis.clone();
        let blocks = self.state.blocks.clone();
        tokio::spawn(async move {
            loop {
                match inbound.message().await {
                    Ok(Some(message)) => match message.message {
                        Some(proto::worker_to_coordinator::Message::TaskUpdate(update)) => {
                            analysis.handle_task_status(update).await;
                        }
                        Some(proto::worker_to_coordinator::Message::TaskResult(result)) => {
                            analysis.handle_task_result(result).await;
                        }
                        Some(proto::worker_to_coordinator::Message::BlockUpdate(update)) => {
                            if let Err(unknown) =
                                blocks.handle_incremental_updates(worker_id, &[update])
                            {
                                warn!(
                                    worker_id = worker_id.0,
                                    unknown_blocks = unknown.len(),
                                    "Received analysis stream block update for unknown blocks"
                                );
                            }
                        }
                        Some(proto::worker_to_coordinator::Message::Init(_)) => {
                            warn!(
                                worker_id = worker_id.0,
                                "Ignoring duplicate worker stream init"
                            );
                        }
                        None => {}
                    },
                    Ok(None) => break,
                    Err(error) => {
                        warn!(
                            worker_id = worker_id.0,
                            error = %error,
                            "Analysis job execution stream closed with error"
                        );
                        break;
                    }
                }
            }
            analysis.unregister_worker_stream(worker_id, &sender);
        });

        Ok(Response::new(ReceiverStream::new(receiver)))
    }
}

impl CoordinatorService {
    fn parse_write_lease(
        &self,
        lease: Option<proto::LeaseToken>,
        expected_holder: LeaseHolder,
    ) -> Result<WriteLease, Status> {
        let lease = lease.ok_or_else(|| Status::invalid_argument("Missing write lease"))?;
        let holder = if lease.holder_is_worker {
            LeaseHolder::Worker(lease.holder_id)
        } else {
            LeaseHolder::Client(lease.holder_id)
        };
        if holder != expected_holder {
            return Err(Status::permission_denied(
                "Write lease holder does not match caller",
            ));
        }

        let coordinator_epoch = uuid::Uuid::from_slice(&lease.coordinator_epoch)
            .map_err(|_| Status::invalid_argument("Invalid coordinator epoch"))?;
        let inode_id = INodeId(
            uuid::Uuid::from_slice(&lease.inode_id)
                .map_err(|_| Status::invalid_argument("Invalid lease inode id"))?,
        );

        Ok(WriteLease {
            coordinator_epoch: CoordinatorEpoch(coordinator_epoch),
            inode_id,
            holder,
            lease_epoch: LeaseEpoch(lease.lease_epoch),
        })
    }

    async fn validate_write_lease_revision(&self, lease: &WriteLease) -> Result<(), Status> {
        let current_revision = self.state.fs.get_inode_revision(lease.inode_id).await?;
        if current_revision != lease.lease_epoch.0 {
            return Err(Status::permission_denied(
                "Write lease is stale for this inode",
            ));
        }
        Ok(())
    }

    fn get_worker_data<'a, T>(&self, req: &'a Request<T>) -> Result<(u64, &'a str), Status> {
        let meta = req.metadata();
        let name = meta
            .get("x-worker-name")
            .ok_or_else(|| Status::unauthenticated("Missing name"))?
            .to_str()
            .map_err(|_| Status::invalid_argument("Invalid name encoding, UTF-8 required"))?;
        let id_str = meta
            .get("x-worker-id")
            .ok_or_else(|| Status::unauthenticated("Missing id"))?
            .to_str()
            .map_err(|_| Status::invalid_argument("Invalid name encoding, UTF-8 required"))?;
        let id: u64 = id_str
            .parse()
            .map_err(|e| Status::failed_precondition(format!("id must be an integer, was: {e}")))?;

        Ok((id, name))
    }

    /// Extracts the client identity from the request headers.
    /// Looks for the `x-client-id` header containing the client's unique ID.
    fn get_lease_holder<T>(&self, req: &Request<T>) -> Result<LeaseHolder, Status> {
        let meta = req.metadata();
        let id_str = meta
            .get("x-client-id")
            .ok_or_else(|| Status::unauthenticated("Missing x-client-id header"))?
            .to_str()
            .map_err(|_| {
                Status::invalid_argument("Invalid x-client-id encoding, UTF-8 required")
            })?;
        let id: u64 = id_str.parse().map_err(|e| {
            Status::failed_precondition(format!("x-client-id must be an integer, was: {e}"))
        })?;

        // Check if this is a worker acting as a client
        if meta.get("x-worker-id").is_some() {
            Ok(LeaseHolder::Worker(id))
        } else {
            Ok(LeaseHolder::Client(id))
        }
    }
}

impl CoordinatorService {
    /// Converts a `DirectoryEntry` into its proto representation, filling the
    /// file size in as the sum of the registered block sizes. The size reads 0
    /// until the workers holding the blocks have reported/finalized them.
    fn entry_to_proto(&self, entry: DirectoryEntry) -> proto::INode {
        let (high, low) = entry.id.0.as_u64_pair();
        let created_at_ms = system_time_ms(entry.created_at);
        let modified_at_ms = system_time_ms(entry.modified_at);
        let info = match entry.entry_type {
            EntryType::File { blocks } => {
                let size_bytes = blocks
                    .iter()
                    .filter_map(|block_id| {
                        self.state.blocks.blocks.get(block_id).map(|info| info.size)
                    })
                    .sum();
                Info::FileInfo(proto::FileInfo {
                    block_count: blocks.len() as u64,
                    size_bytes,
                    created_at_ms,
                    modified_at_ms,
                })
            }
            EntryType::Directory { child_count } => Info::DirectoryInfo(proto::DirectoryInfo {
                child_count: child_count as u64,
                created_at_ms,
                modified_at_ms,
            }),
        };
        proto::INode {
            name: entry.name,
            id_high: high,
            id_low: low,
            is_directory: matches!(info, Info::DirectoryInfo(_)),
            info: Some(info),
        }
    }
}

fn system_time_ms(time: std::time::SystemTime) -> u64 {
    time.duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

impl From<INodeId> for Vec<u8> {
    fn from(value: INodeId) -> Self {
        value.0.as_bytes().to_vec()
    }
}

impl From<WriteLease> for proto::LeaseToken {
    fn from(value: WriteLease) -> Self {
        Self {
            coordinator_epoch: value.coordinator_epoch.0.as_bytes().to_vec(),
            inode_id: value.inode_id.into(),
            holder_id: value.holder.id(),
            holder_is_worker: matches!(value.holder, LeaseHolder::Worker(_)),
            lease_epoch: value.lease_epoch.0,
        }
    }
}

impl From<FileError> for Status {
    fn from(value: FileError) -> Self {
        match value {
            FileError::DirectoryError
            | FileError::FileError
            | FileError::FileAsParent
            | FileError::NonRecursiveDelete
            | FileError::CannotDeleteRoot
            | FileError::AppendBlocksToDirectory
            | FileError::CannotMoveToChild
            | FileError::InvalidPath => Status::invalid_argument(value.to_string()),
            FileError::RootForbidden => Status::permission_denied(value.to_string()),
            FileError::NotFound => Status::not_found(value.to_string()),
            FileError::PossibleCorruption | FileError::WalError(_) | FileError::Corrupted(_) => {
                Status::internal(value.to_string())
            }
            FileError::TraversalError(e) => Status::internal(e.to_string()),
            FileError::AlreadyExists => Status::already_exists(value.to_string()),
            FileError::PathError(e) => Status::invalid_argument(e.to_string()),
        }
    }
}

impl From<LeaseError> for Status {
    fn from(value: LeaseError) -> Self {
        match value {
            LeaseError::ReadLocked => {
                Status::failed_precondition("File is currently being read by another client")
            }
            LeaseError::WriteLocked => {
                Status::failed_precondition("File is currently being written by another client")
            }
            LeaseError::NotOwner => {
                Status::permission_denied("You do not hold the lease for this file")
            }
            LeaseError::NotFound => Status::not_found("No lease found for this file"),
            LeaseError::Expired => Status::deadline_exceeded("Lease has expired"),
        }
    }
}
