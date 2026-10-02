//! Connections used for analysis range reads and artifact uploads.
use quark_client::{BlockReader, BlockWriter, BlockWriterConfig, ClientIdentity};
use std::time::Duration;
use tracing::warn;

const CONNECT_RETRIES: u32 = 20;
const CONNECT_RETRY_DELAY: Duration = Duration::from_millis(200);

pub(super) async fn reader(addr: &str, worker: u64) -> anyhow::Result<BlockReader> {
    for attempt in 1..=CONNECT_RETRIES {
        match BlockReader::new(addr.to_owned(), ClientIdentity::new_worker(worker)).await {
            Ok(reader) => return Ok(reader),
            Err(error) if attempt == CONNECT_RETRIES => return Err(error.into()),
            Err(error) => warn!(%error, attempt, "Retrying analysis reader connection"),
        }
        tokio::time::sleep(CONNECT_RETRY_DELAY).await;
    }
    unreachable!()
}
pub(super) async fn writer(addr: &str, worker: u64) -> anyhow::Result<BlockWriter> {
    for attempt in 1..=CONNECT_RETRIES {
        match BlockWriter::new(
            BlockWriterConfig::default().with_coordinator(addr.to_owned()),
            ClientIdentity::new_worker(worker),
        )
        .await
        {
            Ok(writer) => return Ok(writer),
            Err(error) if attempt == CONNECT_RETRIES => return Err(error.into()),
            Err(error) => warn!(%error, attempt, "Retrying analysis writer connection"),
        }
        tokio::time::sleep(CONNECT_RETRY_DELAY).await;
    }
    unreachable!()
}
