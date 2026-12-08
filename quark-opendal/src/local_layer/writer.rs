use opendal_core::{
    Buffer, BytesRange, Metadata, Result,
    raw::{OpRead, oio},
};

use crate::BlockMapCache;

pub(super) struct LocalBlockWriter {
    inner: oio::Writer,
    abs_path: String,
    block_cache: BlockMapCache,
}

impl LocalBlockWriter {
    pub(super) fn new(inner: oio::Writer, abs_path: String, block_cache: BlockMapCache) -> Self {
        Self {
            inner,
            abs_path,
            block_cache,
        }
    }
}

impl oio::Write for LocalBlockWriter {
    async fn write(&mut self, bs: Buffer) -> Result<()> {
        self.inner.write(bs).await
    }

    async fn copy_from(&mut self, path: &str, args: OpRead, range: BytesRange) -> Result<()> {
        self.inner.copy_from(path, args, range).await
    }

    async fn close(&mut self) -> Result<Metadata> {
        let meta = self.inner.close().await?;
        self.block_cache.invalidate(&self.abs_path);
        Ok(meta)
    }

    async fn abort(&mut self) -> Result<()> {
        self.inner.abort().await
    }
}
