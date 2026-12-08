use std::sync::Arc;

use opendal_core::{
    Capability, Error, ErrorKind,
    raw::{
        RpCreateDir, RpRename, ServiceInfo, normalize_root,
        oio::{self, FlatLister, OneShotDeleter, StreamReader},
    },
};
use quark_client::{CoordinatorClient, WorkerPool};

use crate::{
    BlockMapCache, QUARK_SCHEME, QuarkDeleter, QuarkLister, QuarkReader, QuarkWriter,
    config::QuarkConfig, core::QuarkCore, lister::inode_to_metadata,
};

#[derive(Debug, Default)]
pub struct QuarkBuilder {
    pub(super) config: QuarkConfig,
    pub(super) coordinator_client: Option<CoordinatorClient>,
    pub(super) worker_pool: Option<WorkerPool>,
    pub(super) block_cache: Option<BlockMapCache>,
}

impl QuarkBuilder {
    pub fn coordinator_url(mut self, uri: &str) -> Self {
        self.config.coordinator_url = uri.to_string();
        self
    }

    pub fn root(mut self, root: &str) -> Self {
        self.config.root = root.to_string();
        self
    }

    pub fn block_size(mut self, block_size: usize) -> Self {
        self.config.block_size = Some(block_size);
        self
    }

    pub fn chunk_size(mut self, chunk_size: usize) -> Self {
        self.config.chunk_size = Some(chunk_size);
        self
    }

    pub fn replication_factor(mut self, replication_factor: u32) -> Self {
        self.config.replication_factor = Some(replication_factor);
        self
    }

    pub fn coordinator_client(mut self, client: CoordinatorClient) -> Self {
        self.coordinator_client = Some(client);
        self
    }

    pub fn worker_pool(mut self, worker_pool: WorkerPool) -> Self {
        self.worker_pool = Some(worker_pool);
        self
    }

    pub fn block_cache(mut self, block_cache: BlockMapCache) -> Self {
        self.block_cache = Some(block_cache);
        self
    }
}

impl opendal_core::Builder for QuarkBuilder {
    type Config = QuarkConfig;

    fn build(self) -> opendal_core::Result<impl opendal_core::raw::Service> {
        let root = normalize_root(&self.config.root);
        Ok(QuarkBackend {
            core: Arc::new(QuarkCore::new_with_runtime(
                ServiceInfo::new(QUARK_SCHEME, &root, ""),
                Capability {
                    stat: true,
                    read: true,
                    read_with_suffix: true,
                    write: true,
                    write_can_multi: true,
                    write_can_empty: true,
                    write_with_if_not_exists: true,
                    create_dir: true,
                    delete: true,
                    delete_with_recursive: true,
                    rename: true,
                    rename_with_if_not_exists: true,
                    list: true,
                    list_with_recursive: true,
                    ..Default::default()
                },
                &self.config,
                self.coordinator_client,
                self.worker_pool,
                self.block_cache,
            )?),
        })
    }
}

#[derive(Debug, Clone)]
pub struct QuarkBackend {
    pub core: Arc<QuarkCore>,
}

impl opendal_core::raw::Service for QuarkBackend {
    type Reader = StreamReader<QuarkReader>;

    type Writer = QuarkWriter;

    type Lister = oio::Lister;

    type Deleter = OneShotDeleter<QuarkDeleter>;

    type Copier = ();

    type Composer = ();

    fn info(&self) -> opendal_core::raw::ServiceInfo {
        self.core.info.clone()
    }

    fn capability(&self) -> Capability {
        self.core.capability
    }

    async fn create_dir(
        &self,
        _ctx: &opendal_core::OperationContext,
        path: &str,
        _args: opendal_core::raw::OpCreateDir,
    ) -> opendal_core::Result<RpCreateDir> {
        let abs_path = self.core.resolve_path(path);
        self.core.ensure_dir_abs(&abs_path).await?;
        Ok(RpCreateDir::default())
    }

    async fn stat(
        &self,
        _ctx: &opendal_core::OperationContext,
        path: &str,
        _args: opendal_core::raw::OpStat,
    ) -> opendal_core::Result<opendal_core::raw::RpStat> {
        let inode = self.core.stat(path).await?;
        Ok(opendal_core::raw::RpStat::new(inode_to_metadata(&inode)))
    }

    fn read(
        &self,
        _ctx: &opendal_core::OperationContext,
        path: &str,
        _args: opendal_core::raw::OpRead,
    ) -> opendal_core::Result<Self::Reader> {
        Ok(StreamReader::new(QuarkReader::new(self.core.clone(), path)))
    }

    fn write(
        &self,
        _ctx: &opendal_core::OperationContext,
        path: &str,
        args: opendal_core::raw::OpWrite,
    ) -> opendal_core::Result<Self::Writer> {
        Ok(QuarkWriter::new(self.core.clone(), path, args))
    }

    fn delete(&self, _ctx: &opendal_core::OperationContext) -> opendal_core::Result<Self::Deleter> {
        Ok(OneShotDeleter::new(QuarkDeleter::new(self.core.clone())))
    }

    fn list(
        &self,
        ctx: &opendal_core::OperationContext,
        path: &str,
        args: opendal_core::raw::OpList,
    ) -> opendal_core::Result<Self::Lister> {
        if args.recursive() {
            Ok(Box::new(FlatLister::new(
                Arc::new(self.clone()),
                ctx.clone(),
                path,
            )))
        } else {
            Ok(Box::new(QuarkLister {
                core: self.core.clone(),
                path: path.to_string(),
                state: None,
            }))
        }
    }

    fn copy(
        &self,
        _ctx: &opendal_core::OperationContext,
        _from: &str,
        _to: &str,
        _args: opendal_core::raw::OpCopy,
    ) -> opendal_core::Result<Self::Copier> {
        Err(Error::new(ErrorKind::Unsupported, "copy is unsupported"))
    }

    async fn rename(
        &self,
        _ctx: &opendal_core::OperationContext,
        from: &str,
        to: &str,
        args: opendal_core::raw::OpRename,
    ) -> opendal_core::Result<RpRename> {
        let from_abs = self.core.resolve_path(from);
        let to_abs = self.core.resolve_path(to);
        self.core
            .rename_abs(&from_abs, &to_abs, args.if_not_exists())
            .await?;
        Ok(RpRename::default())
    }

    async fn presign(
        &self,
        _ctx: &opendal_core::OperationContext,
        _path: &str,
        _args: opendal_core::raw::OpPresign,
    ) -> opendal_core::Result<opendal_core::raw::RpPresign> {
        Err(Error::new(ErrorKind::Unsupported, "presign is unsupported"))
    }
}
