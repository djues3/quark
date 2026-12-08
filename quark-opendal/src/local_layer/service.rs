use std::sync::Arc;

use opendal_core::{
    Capability, OperationContext, Operator, Result,
    raw::{
        OpCompose, OpCopy, OpCreateDir, OpList, OpPresign, OpRead, OpRename, OpRestore, OpStat,
        OpWrite, RpCreateDir, RpPresign, RpRename, RpRestore, RpStat, Service, ServiceInfo,
        Servicer, build_rooted_abs_path, oio,
    },
};
use quark_client::CoordinatorClient;

use crate::BlockMapCache;

use super::{deleter::LocalBlockDeleter, reader::LocalBlockReader, writer::LocalBlockWriter};

#[derive(Debug)]
pub(super) struct LocalBlockService {
    inner: Servicer,
    root: String,
    local_fs: Operator,
    coordinator: CoordinatorClient,
    worker_id: Option<u64>,
    block_cache: BlockMapCache,
}

impl LocalBlockService {
    pub(super) fn new(
        inner: Servicer,
        root: String,
        local_fs: Operator,
        coordinator: CoordinatorClient,
        worker_id: Option<u64>,
        block_cache: BlockMapCache,
    ) -> Self {
        Self {
            inner,
            root,
            local_fs,
            coordinator,
            worker_id,
            block_cache,
        }
    }
}

impl Service for LocalBlockService {
    type Reader = LocalBlockReader;
    type Writer = LocalBlockWriter;
    type Lister = oio::Lister;
    type Deleter = LocalBlockDeleter;
    type Copier = oio::Copier;
    type Composer = oio::Composer;

    fn info(&self) -> ServiceInfo {
        self.inner.info()
    }

    fn capability(&self) -> Capability {
        self.inner.capability()
    }

    async fn create_dir(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpCreateDir,
    ) -> Result<RpCreateDir> {
        self.inner.create_dir(ctx, path, args).await
    }

    async fn stat(&self, ctx: &OperationContext, path: &str, args: OpStat) -> Result<RpStat> {
        self.inner.stat(ctx, path, args).await
    }

    fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
        let inner = self.inner.read(ctx, path, args)?;
        let abs_path = build_rooted_abs_path(&self.root, path);
        Ok(LocalBlockReader::new(
            Arc::new(inner),
            abs_path,
            self.local_fs.clone(),
            self.coordinator.clone(),
            self.worker_id,
            self.block_cache.clone(),
        ))
    }

    fn write(&self, ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
        let inner = self.inner.write(ctx, path, args)?;
        let abs_path = build_rooted_abs_path(&self.root, path);
        Ok(LocalBlockWriter::new(
            inner,
            abs_path,
            self.block_cache.clone(),
        ))
    }

    fn delete(&self, ctx: &OperationContext) -> Result<Self::Deleter> {
        let inner = self.inner.delete(ctx)?;
        Ok(LocalBlockDeleter::new(
            inner,
            self.root.clone(),
            self.block_cache.clone(),
        ))
    }

    fn list(&self, ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        self.inner.list(ctx, path, args)
    }

    fn copy(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpCopy,
    ) -> Result<Self::Copier> {
        self.inner.copy(ctx, from, to, args)
    }

    fn compose(&self, ctx: &OperationContext, to: &str, args: OpCompose) -> Result<Self::Composer> {
        self.inner.compose(ctx, to, args)
    }

    async fn rename(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpRename,
    ) -> Result<RpRename> {
        let res = self.inner.rename(ctx, from, to, args).await?;
        let from_abs = build_rooted_abs_path(&self.root, from);
        let to_abs = build_rooted_abs_path(&self.root, to);
        self.block_cache.invalidate_prefix(&from_abs);
        self.block_cache.invalidate_prefix(&to_abs);
        Ok(res)
    }

    async fn restore(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpRestore,
    ) -> Result<RpRestore> {
        self.inner.restore(ctx, path, args).await
    }

    async fn presign(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpPresign,
    ) -> Result<RpPresign> {
        self.inner.presign(ctx, path, args).await
    }
}
