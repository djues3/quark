use dashmap::DashMap;

use crate::{BlockId, WorkerId};

/// Metadata about a single data block, tracking its location and state.
#[derive(Debug, Clone)]
pub struct BlockInfo {
    /// The list of `WorkerId`s that currently hold a replica of this block.
    pub locations: Vec<WorkerId>,
    /// The size of the block in bytes. The last block may not be full.
    pub size: u64,
}

#[derive(Debug)]
pub struct Manager {
    pub blocks: DashMap<BlockId, BlockInfo>,
    next_block_id: std::sync::atomic::AtomicU64,
}

impl Manager {
    pub fn new() -> Self {
        Self {
            blocks: DashMap::new(),
            next_block_id: std::sync::atomic::AtomicU64::new(0),
        }
    }

    pub fn allocate_block(&self, block_info: BlockInfo) -> BlockId {
        let id = self
            .next_block_id
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let block_id = BlockId(id);
        self.blocks.insert(block_id, block_info);
        block_id
    }
}

impl Default for Manager {
    fn default() -> Self {
        Self::new()
    }
}
