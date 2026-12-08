use opendal_core::{
    Result,
    raw::{OpDelete, build_rooted_abs_path, oio},
};

use crate::BlockMapCache;

pub(super) struct LocalBlockDeleter {
    inner: oio::Deleter,
    root: String,
    block_cache: BlockMapCache,
    pending: Vec<(String, bool)>,
}

impl LocalBlockDeleter {
    pub(super) fn new(inner: oio::Deleter, root: String, block_cache: BlockMapCache) -> Self {
        Self {
            inner,
            root,
            block_cache,
            pending: Vec::new(),
        }
    }
}

impl oio::Delete for LocalBlockDeleter {
    async fn delete(&mut self, path: &str, args: OpDelete) -> Result<()> {
        let recursive = args.recursive();
        let abs_path = build_rooted_abs_path(&self.root, path);
        self.inner.delete(path, args).await?;
        invalidate_deleted(&self.block_cache, &abs_path, recursive);
        self.pending.push((abs_path, recursive));
        Ok(())
    }

    async fn close(&mut self) -> Result<()> {
        self.inner.close().await?;
        for (abs_path, recursive) in self.pending.drain(..) {
            invalidate_deleted(&self.block_cache, &abs_path, recursive);
        }
        Ok(())
    }
}

fn invalidate_deleted(cache: &BlockMapCache, abs_path: &str, recursive: bool) {
    if recursive {
        cache.invalidate_prefix(abs_path);
    } else {
        cache.invalidate(abs_path);
    }
}
