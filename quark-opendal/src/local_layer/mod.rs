mod deleter;
mod reader;
mod service;
mod stream;
mod writer;

use std::ops::Range;
use std::sync::Arc;

use opendal_core::{
    Error, ErrorKind, Operator,
    raw::{Layer, Service as _, Servicer, normalize_root},
};
use quark_client::CoordinatorClient;
use tracing::{debug, warn};

use crate::{BlockMapCache, QUARK_SCHEME};
use service::LocalBlockService;

/// OpenDAL [`Layer`] that accelerates reads against a [`crate::QuarkBackend`] by
/// reading block replicas directly from a local worker block store (`local_fs`)
/// and transparently falling back to the wrapped remote service for non-local,
/// missing, corrupt, or provisional blocks.
#[derive(Debug, Clone)]
pub struct LocalBlockLayer {
    local_fs: Operator,
    coordinator: CoordinatorClient,
    worker_id: Option<u64>,
    block_cache: BlockMapCache,
}

impl LocalBlockLayer {
    /// Create a layer bound to a known worker ID.
    ///
    /// Only blocks whose coordinator metadata lists `worker_id` are read from
    /// `local_fs`; all other blocks go straight to the wrapped remote service
    /// without touching local disk.
    pub fn new(local_fs: Operator, coordinator: CoordinatorClient, worker_id: u64) -> Self {
        Self {
            local_fs,
            coordinator,
            worker_id: Some(worker_id),
            block_cache: BlockMapCache::default(),
        }
    }

    /// Create a layer without a worker ID.
    ///
    /// Every finalized block is probed in `local_fs` by its block UUID, falling
    /// back to the wrapped remote service on `NotFound` or any local read error.
    pub fn without_worker_id(local_fs: Operator, coordinator: CoordinatorClient) -> Self {
        Self {
            local_fs,
            coordinator,
            worker_id: None,
            block_cache: BlockMapCache::default(),
        }
    }

    /// Share an existing [`BlockMapCache`] (for example with [`crate::QuarkBuilder::block_cache`]).
    pub fn with_block_cache(mut self, block_cache: BlockMapCache) -> Self {
        self.block_cache = block_cache;
        self
    }
}

impl Layer for LocalBlockLayer {
    fn apply_service(&self, inner: Servicer) -> Servicer {
        let info = inner.info();
        if info.scheme() != QUARK_SCHEME {
            warn!(
                scheme = info.scheme(),
                expected = QUARK_SCHEME,
                "LocalBlockLayer applied to non-Quark service; passing through unchanged"
            );
            return inner;
        }

        let root = normalize_root(&info.root());
        Arc::new(LocalBlockService::new(
            inner,
            root,
            self.local_fs.clone(),
            self.coordinator.clone(),
            self.worker_id,
            self.block_cache.clone(),
        ))
    }
}

pub(super) fn log_local_fallback(
    probing_without_worker_id: bool,
    block_uuid: &str,
    file_range: &Range<u64>,
    err: &Error,
) {
    if probing_without_worker_id && err.kind() == ErrorKind::NotFound {
        debug!(
            block_id = %block_uuid,
            range_start = file_range.start,
            range_end = file_range.end,
            "Block not present in local store; falling back to remote read"
        );
    } else {
        warn!(
            block_id = %block_uuid,
            range_start = file_range.start,
            range_end = file_range.end,
            %err,
            "Local block read failed; falling back to remote read"
        );
    }
}
