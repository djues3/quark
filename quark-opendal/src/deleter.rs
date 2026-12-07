use std::sync::Arc;

use opendal_core::raw::{OpDelete, oio};

use crate::QuarkCore;

#[derive(Debug, Clone)]
pub struct QuarkDeleter {
    core: Arc<QuarkCore>,
}

impl QuarkDeleter {
    pub fn new(core: Arc<QuarkCore>) -> Self {
        Self { core }
    }
}

impl oio::OneShotDelete for QuarkDeleter {
    async fn delete_once(&self, path: String, args: OpDelete) -> opendal_core::Result<()> {
        let abs_path = self.core.resolve_path(&path);
        self.core.delete_abs(&abs_path, args.recursive()).await
    }
}
