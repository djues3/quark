use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tonic::async_trait;

pub mod analysis;
pub mod heartbeat;
pub mod part_file_sweeper;

pub use analysis::*;
pub use heartbeat::*;
pub use part_file_sweeper::*;

#[async_trait]
pub trait WorkerDaemon {
    fn name(&self) -> &'static str;
    async fn run(self, shutdown: CancellationToken) -> anyhow::Result<()>;
}

/// Outcome of a daemon once it has exited its `run` loop.
#[derive(Debug)]
pub enum DaemonExit {
    Clean,
    Failed(anyhow::Error),
    Panicked,
}

pub struct DaemonManager {
    handles: JoinSet<(&'static str, anyhow::Result<()>)>,
    shutdown: CancellationToken,
}

impl Default for DaemonManager {
    fn default() -> Self {
        Self::new()
    }
}

impl DaemonManager {
    pub fn new() -> Self {
        Self {
            handles: JoinSet::new(),
            shutdown: CancellationToken::new(),
        }
    }

    pub fn add<T>(&mut self, daemon: T)
    where
        T: WorkerDaemon + Send + 'static,
    {
        let name = daemon.name();
        let shutdown = self.shutdown.clone();
        self.handles
            .spawn(async move { (name, daemon.run(shutdown).await) });
    }

    /// Cancel all daemons and wait for them to stop.
    pub async fn shutdown_and_join(&mut self) {
        self.shutdown.cancel();
        while self.handles.join_next().await.is_some() {}
    }

    /// Wait for the next daemon to exit, logging its outcome.
    pub async fn join_next(&mut self) -> DaemonExit {
        match self.handles.join_next().await {
            Some(Ok((name, Ok(())))) => {
                tracing::info!("Subsystem [{name}] stopped");
                DaemonExit::Clean
            }
            Some(Ok((name, Err(error)))) => {
                tracing::error!("Subsystem [{name}] failed: {error:?}");
                DaemonExit::Failed(error)
            }
            Some(Err(join_error)) => {
                tracing::error!("daemon panicked: {join_error}");
                DaemonExit::Panicked
            }
            None => DaemonExit::Clean,
        }
    }
}
