use std::{
    collections::VecDeque,
    sync::Arc,
    time::{Duration, Instant},
};

use dashmap::{DashMap, DashSet};
use thiserror::Error;
use tracing::{debug, info};

use crate::{BlockId, WorkerId};

#[must_use]
pub(crate) fn worker_advertise_endpoint(advertise_addr: &str) -> String {
    if advertise_addr.contains("://") {
        advertise_addr.to_owned()
    } else {
        format!("http://{advertise_addr}")
    }
}

/// The health status of a worker node, as determined by the coordinator.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkerStatus {
    Live,
    Stale,
    Dead,
}

/// Metadata about a registered worker node in the cluster.
#[derive(Debug, Clone)]
pub struct WorkerInfo {
    /// The unique ID assigned to this worker by the coordinator upon registration.
    pub id: WorkerId,
    pub name: String,
    pub advertise_addr: String,
    /// The last time the coordinator received a heartbeat from this worker.
    pub last_heartbeat: Option<Instant>,
    pub status: WorkerStatus,

    pub capacity_bytes: Option<u64>,
    pub used_bytes: Option<u64>,
    pub blocks: DashSet<BlockId>,
}

/// Keeps a reference to all known workers.
#[derive(Debug)]
pub struct Registry {
    pub workers: DashMap<WorkerId, WorkerInfo>,
    pub command_queue: DashMap<WorkerId, VecDeque<quark_core::proto::WorkerCommand>>,
    pub next_worker_id: std::sync::atomic::AtomicU64,
    pub stale_threshold: Duration,
    pub dead_threshold: Duration,
}

impl Registry {
    /// Returns a new worker registry
    #[must_use]
    pub fn new() -> Self {
        Registry {
            workers: DashMap::new(),
            command_queue: DashMap::new(),
            next_worker_id: std::sync::atomic::AtomicU64::new(0),
            stale_threshold: Duration::from_secs(10),
            dead_threshold: Duration::from_mins(2),
        }
    }
    /// Inserts a new worker into the registry.
    /// Returns the `id` and `name` of the worker.
    pub fn insert_worker(&self, advertise_addr: String) -> (u64, String) {
        let id = WorkerId(
            self.next_worker_id
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed),
        );

        let name = petname::petname(3, "-").unwrap_or_else(|| "petname-not-working".into());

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

    pub fn add_command(&self, worker_id: WorkerId, command: quark_core::proto::WorkerCommand) {
        self.command_queue
            .entry(worker_id)
            .or_default()
            .push_back(command);
    }

    pub fn pop_commands(&self, worker_id: WorkerId) -> Vec<quark_core::proto::WorkerCommand> {
        if let Some(mut queue) = self.command_queue.get_mut(&worker_id) {
            queue.drain(..).collect()
        } else {
            vec![]
        }
    }
}

pub struct WorkerHealthMonitor {
    registry: Arc<Registry>,
}

impl WorkerHealthMonitor {
    pub fn new(registry: Arc<Registry>) -> Self {
        Self { registry }
    }

    pub async fn run(self) {
        let mut interval = tokio::time::interval(Duration::from_secs(10));
        loop {
            interval.tick().await;
            let now = Instant::now();
            for mut entry in self.registry.workers.iter_mut() {
                if entry.status == WorkerStatus::Dead {
                    continue;
                }
                if let Some(heartbeat) = entry.last_heartbeat {
                    let elapsed = now.duration_since(heartbeat);
                    if elapsed > self.registry.dead_threshold {
                        assert_eq!(entry.status, WorkerStatus::Stale);
                        info!("Worker ({}, {}) is dead.", entry.id, entry.name);
                        entry.status = WorkerStatus::Dead;
                    } else if elapsed > self.registry.stale_threshold {
                        if entry.status == WorkerStatus::Stale {
                            continue;
                        }
                        info!("Worker ({}, {}) is stale.", entry.id, entry.name);
                        entry.status = WorkerStatus::Stale;
                    }
                }
            }
        }
    }
}

impl Registry {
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

impl Default for Registry {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug, Error)]
pub enum HeartbeatError {
    #[error("Worker ID {0} not found in registry")]
    UnknownWorker(u64),
}

pub struct ReplicationMonitor {
    registry: Arc<Registry>,
    blocks: Arc<crate::storage::blocks::Manager>,
    replication_factor: u8,
    interval: Duration,
}

impl ReplicationMonitor {
    pub fn new(
        registry: Arc<Registry>,
        blocks: Arc<crate::storage::blocks::Manager>,
        replication_factor: u8,
        interval: Duration,
    ) -> Self {
        Self {
            registry,
            blocks,
            replication_factor,
            interval,
        }
    }

    pub async fn run(self) {
        let mut interval = tokio::time::interval(self.interval);
        loop {
            interval.tick().await;
            self.check_replication();
        }
    }

    fn check_replication(&self) {
        debug!("Checking for under-replicated blocks...");
        let live_workers: Vec<_> = self
            .registry
            .workers
            .iter()
            .filter(|r| r.value().status == WorkerStatus::Live)
            .map(|r| (*r.key(), r.value().advertise_addr.clone()))
            .collect();

        if live_workers.len() < 2 {
            return;
        }

        for entry in &self.blocks.blocks {
            let block_id = *entry.key();
            let info = entry.value();
            let target_replication = info.replication_factor.unwrap_or(self.replication_factor);

            if !info.locations.is_empty() && info.locations.len() < target_replication as usize {
                // Find target workers that don't have this block
                let targets: Vec<_> = live_workers
                    .iter()
                    .filter(|(id, _)| !info.locations.contains(id))
                    .collect();

                if let Some(&(target_id, _)) = targets.first() {
                    // Find source workers
                    let sources: Vec<_> = info
                        .locations
                        .iter()
                        .filter_map(|&src_id| {
                            self.registry.workers.get(&src_id).map(|w| {
                                quark_core::proto::WorkerInfo {
                                    id: w.id.0,
                                    advertise_addr: worker_advertise_endpoint(&w.advertise_addr),
                                }
                            })
                        })
                        .collect();

                    if !sources.is_empty() {
                        info!(
                            "Block {} is under-replicated ({}/{}), triggering replication to worker {}",
                            block_id,
                            info.locations.len(),
                            target_replication,
                            target_id
                        );

                        self.registry.add_command(
                            *target_id,
                            quark_core::proto::WorkerCommand {
                                command: Some(
                                    quark_core::proto::worker_command::Command::Replicate(
                                        quark_core::proto::ReplicateBlockCommand {
                                            block_id: Some(block_id.into()),
                                            source_workers: sources,
                                        },
                                    ),
                                ),
                            },
                        );
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::worker_advertise_endpoint;

    #[test]
    fn worker_endpoint_preserves_existing_scheme() {
        assert_eq!(
            worker_advertise_endpoint("https://worker.example:50051"),
            "https://worker.example:50051"
        );
    }

    #[test]
    fn worker_endpoint_adds_default_scheme_when_missing() {
        assert_eq!(
            worker_advertise_endpoint("127.0.0.1:50051"),
            "http://127.0.0.1:50051"
        );
    }

    #[test]
    fn replication_monitor_respects_per_block_replication_factor() {
        use super::{Registry, ReplicationMonitor, WorkerStatus};
        use crate::WorkerId;
        use crate::storage::blocks::{BlockInfo, Manager as BlockManager};
        use std::sync::Arc;
        use std::time::Duration;

        let registry = Arc::new(Registry::new());
        let (w0, _) = registry.insert_worker("127.0.0.1:50051".into());
        let (w1, _) = registry.insert_worker("127.0.0.1:50052".into());
        let (w2, _) = registry.insert_worker("127.0.0.1:50053".into());
        for id in [w0, w1, w2] {
            registry.workers.get_mut(&WorkerId(id)).unwrap().status = WorkerStatus::Live;
        }

        let blocks = Arc::new(BlockManager::new());
        let rf1_block = blocks.allocate_block(BlockInfo {
            locations: vec![WorkerId(w0)],
            size: 128,
            replication_factor: Some(1),
        });
        let default_block = blocks.allocate_block(BlockInfo {
            locations: vec![WorkerId(w0)],
            size: 128,
            replication_factor: None,
        });

        let monitor =
            ReplicationMonitor::new(registry.clone(), blocks.clone(), 3, Duration::from_secs(1));
        monitor.check_replication();

        let mut replicated_blocks = Vec::new();
        for id in [w0, w1, w2] {
            for cmd in registry.pop_commands(WorkerId(id)) {
                if let Some(quark_core::proto::worker_command::Command::Replicate(rep)) =
                    cmd.command
                {
                    replicated_blocks.push(crate::BlockId::from(rep.block_id.unwrap()));
                }
            }
        }

        assert!(
            !replicated_blocks.contains(&rf1_block),
            "replication_factor=1 block must not be re-replicated"
        );
        assert!(
            replicated_blocks.contains(&default_block),
            "default replication block must be scheduled for replication"
        );
    }
}
