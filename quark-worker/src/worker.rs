use tokio::task::JoinHandle;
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
    async fn run(self) -> anyhow::Result<()>;
}

pub struct DaemonManager {
    handles: Vec<JoinHandle<()>>,
}

impl Default for DaemonManager {
    fn default() -> Self {
        Self::new()
    }
}
impl DaemonManager {
    pub fn new() -> Self {
        Self {
            handles: Vec::new(),
        }
    }

    fn add_daemon<F>(&mut self, name: &'static str, fut: F)
    where
        F: Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        let handle = tokio::spawn(async move {
            if let Err(e) = fut.await {
                tracing::error!("Subsystem [{name}] failed {:?}", e);
            }
        });

        self.handles.push(handle);
    }

    pub fn add<T>(&mut self, daemon: T)
    where
        T: WorkerDaemon + 'static + Send,
    {
        self.add_daemon(daemon.name(), async move { daemon.run().await });
    }
}
