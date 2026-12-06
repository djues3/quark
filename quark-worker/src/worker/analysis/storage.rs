//! Shared connections used for analysis range reads and artifact uploads.
use quark_client::{
    BlockReader, BlockWriter, BlockWriterConfig, ClientIdentity, CoordinatorClient, WorkerPool,
};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::OnceCell;
use tracing::warn;

const CONNECT_RETRIES: u32 = 20;
const CONNECT_RETRY_DELAY: Duration = Duration::from_millis(200);

#[derive(Clone)]
pub(super) struct SharedStorage {
    worker_id: u64,
    coordinator_addr: String,
    coordinator: Arc<OnceCell<CoordinatorClient>>,
    worker_pool: WorkerPool,
}

impl SharedStorage {
    pub(super) fn new(worker_id: u64, coordinator_addr: String) -> Self {
        Self {
            worker_id,
            coordinator_addr,
            coordinator: Arc::new(OnceCell::new()),
            worker_pool: WorkerPool::new(),
        }
    }

    pub(super) async fn coordinator(&self) -> anyhow::Result<CoordinatorClient> {
        let client = self
            .coordinator
            .get_or_try_init(|| async {
                let identity = ClientIdentity::new_worker(self.worker_id);
                for attempt in 1..=CONNECT_RETRIES {
                    match CoordinatorClient::connect(self.coordinator_addr.clone(), identity).await
                    {
                        Ok(client) => return Ok(client),
                        Err(error) if attempt == CONNECT_RETRIES => {
                            return Err(anyhow::Error::from(error));
                        }
                        Err(error) => {
                            warn!(%error, attempt, "Retrying analysis coordinator connection");
                        }
                    }
                    tokio::time::sleep(CONNECT_RETRY_DELAY).await;
                }
                unreachable!()
            })
            .await?;
        Ok(client.clone())
    }

    pub(super) async fn reader(&self) -> anyhow::Result<BlockReader> {
        Ok(BlockReader::from_coordinator_and_pool(
            self.coordinator().await?,
            self.worker_pool.clone(),
        ))
    }

    pub(super) async fn writer(&self) -> anyhow::Result<BlockWriter> {
        Ok(BlockWriter::from_coordinator_and_pool(
            self.coordinator().await?,
            BlockWriterConfig::default().with_coordinator(self.coordinator_addr.clone()),
            self.worker_pool.clone(),
        )?)
    }
}
