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

    pub async fn handle_block_report(
        &self,
        worker_id: WorkerId,
        block_ids: &[u64],
    ) -> Result<(), Vec<BlockId>> {
        let mut unknown = Vec::new();
        block_ids.iter().map(|id| BlockId(*id)).for_each(|id| {
            if let Some(mut block_info) = self.blocks.get_mut(&id) {
                // Blocks will have few (<10) replicas, so a linear scan is fine.
                if !block_info.locations.contains(&worker_id) {
                    block_info.locations.push(worker_id);
                }
            } else {
                unknown.push(id);
            }
        });
        if unknown.is_empty() {
            Ok(())
        } else {
            Err(unknown)
        }
    }
}

impl Default for Manager {
    fn default() -> Self {
        Self::new()
    }
}
