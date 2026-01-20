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
}

impl Manager {
    pub fn new() -> Self {
        Self {
            blocks: DashMap::new(),
        }
    }

    pub fn allocate_block(&self, block_info: BlockInfo) -> BlockId {
        let block_id = BlockId(uuid::Uuid::now_v7());
        self.blocks.insert(block_id, block_info);
        block_id
    }

    pub async fn handle_block_report(
        &self,
        worker_id: WorkerId,
        block_ids: &[quark_core::proto::BlockId],
    ) -> Result<(), Vec<BlockId>> {
        let mut unknown = Vec::new();
        block_ids.iter().map(|&id| BlockId::from(id)).for_each(|id| {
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

    pub async fn handle_incremental_updates(
        &self,
        worker_id: WorkerId,
        updates: &[quark_core::proto::BlockStatusUpdate],
    ) -> Result<(), Vec<BlockId>> {
        let mut unknown = Vec::new();
        for update in updates {
            if let Some(block_id_proto) = &update.block_id {
                let id = BlockId::from(*block_id_proto);
                if let Some(mut block_info) = self.blocks.get_mut(&id) {
                    let status = quark_core::proto::block_status_update::Status::try_from(update.status)
                        .unwrap_or(quark_core::proto::block_status_update::Status::Finalized);
                    
                    match status {
                        quark_core::proto::block_status_update::Status::Finalized => {
                            if !block_info.locations.contains(&worker_id) {
                                block_info.locations.push(worker_id);
                            }
                        }
                        quark_core::proto::block_status_update::Status::Deleted
                        | quark_core::proto::block_status_update::Status::Corrupted => {
                            block_info.locations.retain(|&w| w != worker_id);
                        }
                    }
                } else {
                    unknown.push(id);
                }
            }
        }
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
