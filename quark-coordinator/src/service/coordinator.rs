use crate::{
    CoordinatorState, INodeId,
    storage::{DirectoryEntry, EntryType, FileError},
};
use quark_core::proto;
use quark_core::proto::i_node::Info;
use tonic::{Request, Response, Status};
use tracing::{debug, info, warn};

#[derive(Debug, Clone)]
pub struct CoordinatorService {
    state: CoordinatorState,
}

impl CoordinatorService {
    pub fn new(state: CoordinatorState) -> Self {
        Self { state }
    }
}

#[tonic::async_trait]
impl proto::coordinator_service_server::CoordinatorService for CoordinatorService {
    async fn create_file(
        &self,
        request: Request<proto::CreateFileRequest>,
    ) -> Result<Response<proto::CreateFileResponse>, Status> {
        let path = request.into_inner().path;
        let id = self.state.fs.create_file(&path).await?;
        Ok(Response::new(proto::CreateFileResponse { id: id.into() }))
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
        let result = self.state.fs.delete(path, recursive).await;
        match result {
            Ok(_) => Ok(Response::new(proto::DeleteResponse {})),
            Err(e) => Err(e.into()),
        }
    }

    async fn rename(
        &self,
        request: Request<proto::RenameRequest>,
    ) -> Result<Response<proto::RenameResponse>, Status> {
        let inner = request.into_inner();
        let (from_path, to_path) = (inner.from_path, inner.to_path);
        let result = self.state.fs.rename(from_path, to_path).await;
        match result {
            Ok(_) => Ok(Response::new(proto::RenameResponse {})),
            Err(e) => Err(e.into()),
        }
    }

    async fn stat(
        &self,
        request: Request<proto::StatRequest>,
    ) -> Result<Response<proto::StatResponse>, Status> {
        let entry = self.state.fs.stat(request.into_inner().path).await?;
        let node = entry.into();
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
        let proto_entries = entries.into_iter().map(Into::into).collect();
        let res = Response::new(proto::ListDirectoryResponse {
            inode: proto_entries,
        });
        Ok(res)
    }

    async fn allocate_blocks(
        &self,
        _request: Request<proto::AllocateBlocksRequest>,
    ) -> Result<Response<proto::AllocateBlocksResponse>, Status> {
        todo!()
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

        debug!("Received heartbeat from ({id}, {name})");

        match self.state.cluster.handle_heartbeat(id) {
            Ok(_) => Ok(Response::new(proto::HeartbeatResponse {})),
            Err(e) => Err(Status::unauthenticated(e.to_string())),
        }
    }
}

impl CoordinatorService {
    fn get_worker_data<'a, T>(&self, req: &'a Request<T>) -> Result<(u64, &'a str), Status> {
        let meta = req.metadata();
        let name = meta
            .get("x-worker-name")
            .ok_or_else(|| Status::unauthenticated("Missing name"))?
            .to_str()
            .map_err(|_| {
                Status::invalid_argument("Invalid name encoding, UTF-8 isn't supported")
            })?;
        let id_str = meta
            .get("x-worker-id")
            .ok_or_else(|| Status::unauthenticated("Missing id"))?
            .to_str()
            .map_err(|_| {
                Status::invalid_argument("Invalid name encoding, UTF-8 isn't supported")
            })?;
        let id: u64 = id_str
            .parse()
            .map_err(|e| Status::failed_precondition(format!("id must be an integer, was: {e}")))?;

        Ok((id, name))
    }
}

impl From<DirectoryEntry> for proto::INode {
    fn from(value: DirectoryEntry) -> Self {
        let (low, high) = value.id.0.as_u64_pair();
        Self {
            name: value.name,
            id_high: high,
            id_low: low,
            is_directory: matches!(&value.entry_type, EntryType::Directory { .. }),
            info: Some(value.entry_type.into()),
        }
    }
}

impl From<EntryType> for Info {
    fn from(value: EntryType) -> Self {
        match value {
            EntryType::File { block_count } => Self::FileInfo(proto::FileInfo {
                block_count: block_count.try_into().unwrap(),
            }),
            EntryType::Directory { child_count } => Self::DirectoryInfo(proto::DirectoryInfo {
                child_count: child_count.try_into().unwrap(),
            }),
        }
    }
}

impl From<INodeId> for Vec<u8> {
    fn from(value: INodeId) -> Self {
        value.0.as_bytes().to_vec()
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
