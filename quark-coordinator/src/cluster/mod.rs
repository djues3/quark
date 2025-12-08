use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use dashmap::{DashMap, DashSet};
use petname::{Generator, Petnames};
use thiserror::Error;
use tracing::info;

use crate::{BlockId, WorkerId};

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
    pub next_worker_id: std::sync::atomic::AtomicU64,
    pub stale_threshold: Duration,
    pub dead_threshold: Duration,
}

impl Registry {
    /// Returns a new worker registry
    pub fn new() -> Self {
        Registry {
            workers: DashMap::new(),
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

    /// Starts a background thread that will monitor worker health.
    pub fn start_background_thread(self: Arc<Self>) {
        tokio::spawn(async move {
            let this = self.clone();
            loop {
                tokio::time::sleep(Duration::from_secs(10)).await;
                let now = Instant::now();
                for mut entry in this.workers.iter_mut() {
                    if entry.status == WorkerStatus::Dead {
                        continue;
                    }
                    if let Some(heartbeat) = entry.last_heartbeat {
                        let elapsed = now.duration_since(heartbeat);
                        if elapsed > self.dead_threshold {
                            assert_eq!(entry.status, WorkerStatus::Stale);
                            info!("Worker ({}, {}) is dead.", entry.id, entry.name);
                            entry.status = WorkerStatus::Dead
                        } else if elapsed > self.stale_threshold {
                            if entry.status == WorkerStatus::Stale {
                                continue;
                            }
                            info!("Worker ({}, {}) is stale.", entry.id, entry.name);
                            entry.status = WorkerStatus::Stale
                        }
                    }
                }
            }
        });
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
