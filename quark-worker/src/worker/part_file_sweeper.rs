use std::time::Duration;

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

    async fn run(self) -> anyhow::Result<()> {
        let mut interval = tokio::time::interval(self.interval);
        loop {
            interval.tick().await;
            if let Err(e) = self.sweep().await {
                warn!("Failed to sweep part files: {e}");
            }
        }
    }
}
