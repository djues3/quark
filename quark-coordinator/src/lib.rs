use crate::storage::manager::FsManager;
use crate::storage::{FileSystem, blocks, lease};
use std::{hash::Hash, sync::Arc};
use uuid::Uuid;

pub mod analysis;
pub mod cluster;
pub mod config;
pub mod service;
pub mod storage;

pub use config::CoordinatorConfig;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct INodeId(pub Uuid);

/// A unique identifier for a data block (e.g., a 64MB chunk of a file).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BlockId(pub Uuid);

impl From<BlockId> for quark_core::proto::BlockId {
    fn from(value: BlockId) -> Self {
        let (high, low) = value.0.as_u64_pair();
        Self { high, low }
    }
}

impl From<quark_core::proto::BlockId> for BlockId {
    fn from(value: quark_core::proto::BlockId) -> Self {
        Self(Uuid::from_u64_pair(value.high, value.low))
    }
}

/// A unique identifier for a registered worker/chunkserver node.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WorkerId(pub u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ClientId(pub Uuid);

// This struct aggregates all the state required for the coordinator to run.
// It is designed to be wrapped in an `Arc` and shared across threads.
#[derive(Debug, Clone)]
pub struct CoordinatorState {
    pub fs: Arc<FsManager>,
    pub leases: Arc<lease::LeaseManager>,
    pub cluster: Arc<cluster::Registry>,
    pub blocks: Arc<blocks::Manager>,
    pub analysis: Arc<analysis::AnalysisJobManager>,
    pub config: CoordinatorConfig,
}

impl CoordinatorState {
    /// Creates a new `CoordinatorState`.
    pub async fn new(config: CoordinatorConfig) -> Self {
        let analysis = Arc::new(analysis::AnalysisJobManager::new());
        analysis.spawn_watchdog(std::time::Duration::from_secs(
            config.analysis_task_timeout_secs,
        ));
        let fs = Arc::new(FsManager::new(FileSystem::default(), config.wal_path.clone()).await);
        let blocks = Arc::new(blocks::Manager::new());
        blocks.register_recovered_blocks(fs.all_blocks_with_replication().await);
        Self {
            fs,
            leases: Arc::new(lease::LeaseManager::new(None)),
            cluster: Arc::new(cluster::Registry::new()),
            blocks,
            analysis,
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
