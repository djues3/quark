use crate::fs::FileSystem;
use crate::fs::manager::FsManager;
use dashmap::{DashMap, DashSet};
use petname::{Generator, Petnames};
use std::{
    hash::Hash,
    time::{Duration, Instant},
};
use uuid::Uuid;

pub mod fs;
pub mod grpc;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct INodeId(pub Uuid);

/// A unique identifier for a data block (e.g., a 64MB chunk of a file).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BlockId(pub u64);

/// A unique identifier for a registered slave/chunkserver node.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SlaveId(pub u64);

/// Metadata about a single data block, tracking its location and state.
#[derive(Debug, Clone)]
pub struct BlockInfo {
    /// The list of `SlaveId`s that currently hold a replica of this block.
    pub locations: Vec<SlaveId>,
    /// The size of the block in bytes. The last block may not be full.
    pub size: u64,
}

/// The health status of a slave node, as determined by the master.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SlaveStatus {
    Live,
    Stale,
    Dead,
}

/// Metadata about a registered slave node in the cluster.
#[derive(Debug, Clone)]
pub struct SlaveInfo {
    /// The unique ID assigned to this slave by the master upon registration.
    pub id: SlaveId,
    pub name: String,
    pub advertise_addr: String,
    /// The last time the master received a heartbeat from this slave.
    pub last_heartbeat: Option<Instant>,
    pub status: SlaveStatus,

    pub capacity_bytes: Option<u64>,
    pub used_bytes: Option<u64>,
    pub blocks: DashSet<BlockId>,
}

#[derive(Debug, Clone, Default)]
pub struct MasterConfig {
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
pub struct MasterState {
    pub fs: FsManager,

    /// Maps every `BlockId` to its metadata, including its locations.
    pub block_map: DashMap<BlockId, BlockInfo>,

    /// Maps every `SlaveId` to its metadata, tracking liveness and capacity.
    pub slaves: DashMap<SlaveId, SlaveInfo>,

    pub config: MasterConfig,

    pub next_block_id: std::sync::atomic::AtomicU64,
    pub next_slave_id: std::sync::atomic::AtomicU64,
}

impl MasterState {
    /// Creates a new `MasterState`.
    pub async fn new(config: MasterConfig) -> Self {
        Self {
            fs: FsManager::new(FileSystem::default(), config.wal_path.clone()).await,
            block_map: DashMap::new(),
            slaves: DashMap::new(),
            config,
            next_block_id: std::sync::atomic::AtomicU64::new(0),
            next_slave_id: std::sync::atomic::AtomicU64::new(0),
        }
    }

    pub fn insert_block(&self, block_info: BlockInfo) {
        let id = self
            .next_block_id
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.block_map.insert(BlockId(id), block_info);
    }

    pub fn insert_slave(&self, advertise_addr: String) -> (u64, String) {
        let id = SlaveId(
            self.next_slave_id
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed),
        );

        let petnames = Petnames::default();
        let name = petnames.generate_one(3, "-").expect("bug in petnames");

        let info = SlaveInfo {
            id,
            name: name.clone(),
            advertise_addr,
            last_heartbeat: None,
            status: SlaveStatus::Stale,
            capacity_bytes: None,
            used_bytes: None,
            blocks: DashSet::new(),
        };

        self.slaves.insert(id, info);

        (id.0, name)
    }
}
