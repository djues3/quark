//! Upload complete task artifacts; roll back earlier uploads on failure.
use super::storage;
use anyhow::ensure;
use quark_client::{ClientIdentity, CoordinatorClient};
use quark_compute_v2::task::TaskArtifact;
use quark_core::proto;
use tokio_util::sync::CancellationToken;
use tracing::warn;

pub(super) struct UploadedArtifacts {
    pub size_bytes: u64,
    pub shuffle_artifacts: Vec<proto::ShuffleArtifact>,
}

pub(super) async fn upload(
    addr: &str,
    worker: u64,
    stage_id: u32,
    outputs: Vec<TaskArtifact>,
    cancel: &CancellationToken,
) -> anyhow::Result<UploadedArtifacts> {
    let mut writer = storage::writer(addr, worker).await?;
    let mut uploaded = Vec::new();
    let result = async {
        let mut result = UploadedArtifacts {
            size_bytes: 0,
            shuffle_artifacts: Vec::new(),
        };
        for output in outputs {
            ensure!(
                !cancel.is_cancelled(),
                "Task cancelled during artifact upload"
            );
            let meta = output.metadata;
            ensure!(
                meta.byte_size == output.bytes.len() as u64,
                "Artifact byte size mismatch"
            );
            writer.upload_data(output.bytes, &meta.path).await?;
            uploaded.push(meta.path.clone());
            result.size_bytes = result
                .size_bytes
                .checked_add(meta.byte_size)
                .ok_or_else(|| anyhow::anyhow!("Artifact size overflow"))?;
            if let Some(partition_index) = meta.shuffle_partition {
                ensure!(
                    meta.format == quark_compute_v2::task::ArtifactFormat::ArrowIpc,
                    "Batch shuffle requires Arrow IPC"
                );
                result.shuffle_artifacts.push(proto::ShuffleArtifact {
                    stage_id,
                    partition_index,
                    path: meta.path,
                    size_bytes: meta.byte_size,
                    format: quark_plan::BATCH_SHUFFLE_FORMAT.into(),
                    row_count: meta.row_count as u64,
                });
            }
        }
        ensure!(
            !cancel.is_cancelled(),
            "Task cancelled after artifact upload"
        );
        Ok(result)
    }
    .await;
    if result.is_err() {
        cleanup(addr, worker, &uploaded).await;
    }
    result
}

async fn cleanup(addr: &str, worker: u64, paths: &[String]) {
    if paths.is_empty() {
        return;
    }
    let Ok(mut client) =
        CoordinatorClient::connect(addr.to_owned(), ClientIdentity::new_worker(worker)).await
    else {
        return;
    };
    for path in paths {
        if let Err(error) = client.delete(path, false).await {
            warn!(%path, %error, "Failed to clean up analysis artifact");
        }
    }
}
