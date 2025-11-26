use crate::storage::FileSystem;
use crate::storage::manager::FsManager;
use dashmap::{DashMap, DashSet};
use petname::{Generator, Petnames};
use std::{
    hash::Hash,
    time::{Duration, Instant},
};
use thiserror::Error;
use uuid::Uuid;

pub mod cluster;
pub mod service;
pub mod storage;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct INodeId(pub Uuid);

/// A unique identifier for a data block (e.g., a 64MB chunk of a file).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BlockId(pub u64);

/// A unique identifier for a registered worker/chunkserver node.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WorkerId(pub u64);

/// Metadata about a single data block, tracking its location and state.
#[derive(Debug, Clone)]
pub struct BlockInfo {
    /// The list of `WorkerId`s that currently hold a replica of this block.
    pub locations: Vec<WorkerId>,
    /// The size of the block in bytes. The last block may not be full.
    pub size: u64,
}

/// The health status of a worker node, as determined by the master.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkerStatus {
    Live,
    Stale,
    Dead,
}

/// Metadata about a registered worker node in the cluster.
#[derive(Debug, Clone)]
pub struct WorkerInfo {
    /// The unique ID assigned to this worker by the master upon registration.
    pub id: WorkerId,
    pub name: String,
    pub advertise_addr: String,
    /// The last time the master received a heartbeat from this worker.
    pub last_heartbeat: Option<Instant>,
    pub status: WorkerStatus,

    pub capacity_bytes: Option<u64>,
    pub used_bytes: Option<u64>,
    pub blocks: DashSet<BlockId>,
}

#[derive(Debug, Clone, Default)]
pub struct CoordinatorConfig {
    pub default_replication_factor: u8,
    pub block_size: u64,
    pub heartbeat_interval: Duration,
    pub stale_timeout: Duration,
    pub dead_timeout: Duration,
    pub safe_mode_threshold: f32,
    pub wal_path: Option<String>,
}

// This struct aggregates all the state required for the master to run.
// It is designed to be wrapped in an `Arc` and shared across threads.
#[derive(Debug)]
pub struct CoordinatorState {
    pub fs: FsManager,

    /// Maps every `BlockId` to its metadata, including its locations.
    pub block_map: DashMap<BlockId, BlockInfo>,

    /// Maps every `WorkerId` to its metadata, tracking liveness and capacity.
    pub workers: DashMap<WorkerId, WorkerInfo>,

    pub config: CoordinatorConfig,

    pub next_block_id: std::sync::atomic::AtomicU64,
    pub next_worker_id: std::sync::atomic::AtomicU64,
}

impl CoordinatorState {
    /// Creates a new `CoordinatorState`.
    pub async fn new(config: CoordinatorConfig) -> Self {
        Self {
            fs: FsManager::new(FileSystem::default(), config.wal_path.clone()).await,
            block_map: DashMap::new(),
            workers: DashMap::new(),
            config,
            next_block_id: std::sync::atomic::AtomicU64::new(0),
            next_worker_id: std::sync::atomic::AtomicU64::new(0),
        }
    }

    pub fn insert_block(&self, block_info: BlockInfo) {
        let id = self
            .next_block_id
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.block_map.insert(BlockId(id), block_info);
    }

    pub fn insert_worker(&self, advertise_addr: String) -> (u64, String) {
        let id = WorkerId(
            self.next_worker_id
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed),
        );

        let petnames = Petnames::default();
        let name = petnames.generate_one(3, "-").expect("bug in petnames");

        let info = WorkerInfo {
            id,
            name: name.clone(),
            advertise_addr,
            last_heartbeat: None,
            status: WorkerStatus::Stale,
            capacity_bytes: None,
            used_bytes: None,
            blocks: DashSet::new(),
        };

        self.workers.insert(id, info);

        (id.0, name)
    }

    #[tracing::instrument(skip(self))]
    pub fn handle_heartbeat(&self, id: u64) -> Result<(), HeartbeatError> {
        if let Some(mut info) = self.workers.get_mut(&WorkerId(id)) {
            info.last_heartbeat = Some(Instant::now());
            info.status = WorkerStatus::Live;
            tracing::debug!("Updated entry for id: {id}");
            Ok(())
        } else {
            tracing::warn!("Rejecting heartbeat from unknown worker: {id}");
            Err(HeartbeatError::UnknownWorker(id))
        }
    }
}

#[derive(Debug, Error)]
pub enum HeartbeatError {
    #[error("Worker ID {0} not found in registry")]
    UnknownWorker(u64),
}
