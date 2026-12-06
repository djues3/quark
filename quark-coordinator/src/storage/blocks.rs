use dashmap::DashMap;

use crate::{BlockId, WorkerId};

/// Metadata about a single data block, tracking its location and state.
#[derive(Debug, Clone)]
pub struct BlockInfo {
    /// The list of `WorkerId`s that currently hold a replica of this block.
    pub locations: Vec<WorkerId>,
    /// The size of the block in bytes. The last block may not be full.
    pub size: u64,
    /// Optional per-block target replication factor. `None` uses the cluster default.
    pub replication_factor: Option<u8>,
}

#[derive(Debug)]
pub struct Manager {
    pub blocks: DashMap<BlockId, BlockInfo>,
}

impl Manager {
    #[must_use]
    pub fn new() -> Self {
        Self {
            blocks: DashMap::new(),
        }
    }

    #[must_use]
    pub fn allocate_block(&self, block_info: BlockInfo) -> BlockId {
        let block_id = BlockId(uuid::Uuid::now_v7());
        self.blocks.insert(block_id, block_info);
        block_id
    }

    /// Seeds block metadata for blocks recovered from the namespace WAL so
    /// reconnecting workers' block reports populate locations and sizes instead
    /// of treating them as unrecognized orphans.
    pub fn register_recovered_blocks(
        &self,
        blocks: impl IntoIterator<Item = (BlockId, Option<u8>)>,
    ) {
        for (block_id, replication_factor) in blocks {
            self.blocks.entry(block_id).or_insert_with(|| BlockInfo {
                locations: Vec::new(),
                size: 0,
                replication_factor,
            });
        }
    }

    pub fn handle_block_report(
        &self,
        worker_id: WorkerId,
        blocks: &[quark_core::proto::ReportedBlock],
    ) -> Result<(), Vec<BlockId>> {
        let mut unknown = Vec::new();
        for reported in blocks {
            if let Some(block_id_proto) = &reported.block_id {
                let id = BlockId::from(*block_id_proto);
                if let Some(mut block_info) = self.blocks.get_mut(&id) {
                    if !block_info.locations.contains(&worker_id) {
                        block_info.locations.push(worker_id);
                    }
                    if block_info.size == 0 {
                        block_info.size = reported.size;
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

    pub fn handle_incremental_updates(
        &self,
        worker_id: WorkerId,
        updates: &[quark_core::proto::BlockStatusUpdate],
    ) -> Result<(), Vec<BlockId>> {
        let mut unknown = Vec::new();
        for update in updates {
            if let Some(block_id_proto) = &update.block_id {
                let id = BlockId::from(*block_id_proto);
                if let Some(mut block_info) = self.blocks.get_mut(&id) {
                    let status =
                        quark_core::proto::block_status_update::Status::try_from(update.status)
                            .unwrap_or(quark_core::proto::block_status_update::Status::Finalized);

                    match status {
                        quark_core::proto::block_status_update::Status::Finalized => {
                            if !block_info.locations.contains(&worker_id) {
                                block_info.locations.push(worker_id);
                            }
                            if block_info.size == 0 {
                                block_info.size = update.size;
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
