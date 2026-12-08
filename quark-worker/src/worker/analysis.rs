//! Analysis stream orchestration. CPU execution and storage are separate modules.
use crate::worker::WorkerDaemon;
use opendal::Operator;
use quark_core::proto;
use std::{collections::HashMap, sync::Arc};
use tokio::sync::{Semaphore, mpsc};
use tokio_util::sync::CancellationToken;
use tonic::{async_trait, transport::Channel};
use tracing::{debug, info};

mod artifacts;
mod execution;
mod input;
mod reporting;
mod storage;
mod stream;

#[cfg(test)]
mod reconnect_tests;

pub struct AnalysisDaemon {
    worker_id: u64,
    channel: Channel,
    fs: Operator,
    coordinator_addr: String,
    compute_permits: Arc<Semaphore>,
}

impl AnalysisDaemon {
    #[must_use]
    pub fn new(
        worker_id: u64,
        channel: Channel,
        fs: Operator,
        coordinator_addr: impl Into<String>,
        compute_threads: usize,
    ) -> Self {
        Self {
            worker_id,
            channel,
            fs,
            coordinator_addr: coordinator_addr.into(),
            compute_permits: Arc::new(Semaphore::new(compute_threads)),
        }
    }
}

#[async_trait]
impl WorkerDaemon for AnalysisDaemon {
    fn name(&self) -> &'static str {
        "analysis_daemon"
    }
    async fn run(self, shutdown: CancellationToken) -> anyhow::Result<()> {
        let outbound = stream::SharedOutbound::new();
        let (inbound_tx, mut inbound_rx) = mpsc::channel(64);
        let shared_storage = storage::SharedStorage::new(
            self.worker_id,
            self.fs.clone(),
            self.coordinator_addr.clone(),
        );
        let io_permits = Arc::new(Semaphore::new(
            self.compute_permits.available_permits().saturating_add(2),
        ));
        let writer = tokio::spawn(stream::run(
            self.worker_id,
            self.channel,
            outbound.clone(),
            inbound_tx,
            shutdown.clone(),
        ));
        // A token also prevents duplicate dispatch while a task is running or
        // after completion. Cancelled-before-dispatch tasks remain suppressed.
        let mut tasks: HashMap<String, CancellationToken> = HashMap::new();
        info!(
            worker_id = self.worker_id,
            compute_threads = self.compute_permits.available_permits(),
            "Analysis daemon started"
        );
        loop {
            tokio::select! {
                _ = shutdown.cancelled() => break,
                message = inbound_rx.recv() => {
                    let Some(message) = message else { break; };
                    match message.message {
                        Some(proto::coordinator_to_worker::Message::ExecuteTask(command)) => {
                            if tasks.contains_key(&command.task_id) {
                                debug!(worker_id = self.worker_id, job_id = %command.job_id,
                                    task_id = %command.task_id, "Ignoring duplicate or cancelled analysis task");
                                continue;
                            }
                            let cancel = shutdown.child_token();
                            tasks.insert(command.task_id.clone(), cancel.clone());
                            tokio::spawn(execution::execute(
                                self.worker_id,
                                shared_storage.clone(),
                                command,
                                outbound.clone(),
                                self.compute_permits.clone(),
                                io_permits.clone(),
                                cancel,
                            ));
                        }
                        Some(proto::coordinator_to_worker::Message::TaskCancelled(command)) => {
                            info!(worker_id = self.worker_id, task_id = %command.task_id,
                                "Analysis task cancellation received");
                            tasks.entry(command.task_id).or_insert_with(|| shutdown.child_token()).cancel();
                        }
                        _ => debug!("Ignoring non-analysis command on analysis stream"),
                    }
                }
            }
        }
        for cancel in tasks.values() {
            cancel.cancel();
        }
        writer.abort();
        info!(worker_id = self.worker_id, "Analysis daemon stopped");
        Ok(())
    }
}
