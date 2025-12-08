use crate::storage::manager::FsManager;
use crate::storage::{FileSystem, blocks, lease};
use std::{hash::Hash, sync::Arc, time::Duration};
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

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ClientId(pub Uuid);

#[derive(Debug, Clone, Default)]
pub struct CoordinatorConfig {
    pub default_replication_factor: u8,
    pub heartbeat_interval: Duration,
    pub stale_timeout: Duration,
    pub dead_timeout: Duration,
    pub safe_mode_threshold: f32,
    pub wal_path: Option<String>,
}

// This struct aggregates all the state required for the coordinator to run.
// It is designed to be wrapped in an `Arc` and shared across threads.
#[derive(Debug, Clone)]
pub struct CoordinatorState {
    pub fs: Arc<FsManager>,
    pub leases: Arc<lease::LeaseManager>,
    pub cluster: Arc<cluster::Registry>,
    pub blocks: Arc<blocks::Manager>,
    pub config: CoordinatorConfig,
}

impl CoordinatorState {
    /// Creates a new `CoordinatorState`.
    pub async fn new(config: CoordinatorConfig) -> Self {
        Self {
            fs: Arc::new(FsManager::new(FileSystem::default(), config.wal_path.clone()).await),
            leases: Arc::new(lease::LeaseManager::new(None)),
            cluster: Arc::new(cluster::Registry::new()),
            blocks: Arc::new(blocks::Manager::new()),
            config,
        }
    }
}

impl std::fmt::Display for WorkerId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl std::fmt::Display for BlockId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}
