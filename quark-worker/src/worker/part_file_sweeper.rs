use std::time::Duration;

use async_stream::stream;
use tokio_stream::{Stream, StreamExt};
use tokio_util::sync::CancellationToken;
use tonic::async_trait;
use tracing::{info, warn};

use crate::worker::WorkerDaemon;

pub struct PartFileSweeper {
    fs: opendal::Operator,
    threshold: Duration,
    interval: Duration,
}

impl PartFileSweeper {
    #[must_use]
    pub fn new(fs: opendal::Operator, threshold: Duration, interval: Duration) -> Self {
        Self {
            fs,
            threshold,
            interval,
        }
    }

    /// Infinite stream of sweep ticks, terminating when `shutdown` is cancelled.
    fn sweep_ticks(&self, shutdown: CancellationToken) -> impl Stream<Item = ()> + '_ {
        stream! {
            let mut interval = tokio::time::interval(self.interval);
            loop {
                tokio::select! {
                    _ = shutdown.cancelled() => break,
                    _ = interval.tick() => yield (),
                }
            }
        }
    }

    async fn sweep(&self) -> Result<(), Box<dyn std::error::Error>> {
        let entries = self.fs.list("").await?;
        let now = std::time::SystemTime::now();

        for entry in entries {
            let name = entry.name();

            if std::path::Path::new(name)
                .extension()
                .is_some_and(|ext| ext.eq_ignore_ascii_case("part"))
            {
                let meta = self.fs.stat(name).await?;
                if let Some(last_modified) = meta.last_modified() {
                    let last_modified: std::time::SystemTime = last_modified.into();
                    if let Ok(elapsed) = now.duration_since(last_modified)
                        && elapsed > self.threshold
                    {
                        info!("Deleting abandoned part file: {}", name);
                        self.fs.delete(name).await?;
                    }
                }
            }
        }
        Ok(())
    }
}

#[async_trait]
impl WorkerDaemon for PartFileSweeper {
    fn name(&self) -> &'static str {
        "part_file_sweeper_daemon"
    }

    async fn run(self, shutdown: CancellationToken) -> anyhow::Result<()> {
        let mut ticks = Box::pin(self.sweep_ticks(shutdown));
        while let Some(()) = ticks.next().await {
            if let Err(e) = self.sweep().await {
                warn!("Failed to sweep part files: {e}");
            }
        }
        Ok(())
    }
}
