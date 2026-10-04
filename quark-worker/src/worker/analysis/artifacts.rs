//! Upload complete task artifacts; roll back earlier uploads on failure.
use super::storage;
use anyhow::ensure;
use quark_client::{ClientIdentity, CoordinatorClient};
use quark_compute_v2::task::TaskArtifact;
use quark_core::proto;
use std::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, instrument, warn};

pub(super) struct UploadedArtifacts {
    pub size_bytes: u64,
    pub shuffle_artifacts: Vec<proto::ShuffleArtifact>,
}

#[instrument(name = "analysis_artifact_upload", skip_all, fields(stage_id, artifacts = outputs.len()))]
pub(super) async fn upload(
    addr: &str,
    worker: u64,
    stage_id: u32,
    outputs: Vec<TaskArtifact>,
    cancel: &CancellationToken,
) -> anyhow::Result<UploadedArtifacts> {
    let started = Instant::now();
    let mut writer = storage::writer(addr, worker).await?;
    let mut uploaded = Vec::new();
    let result = async {
        let mut result = UploadedArtifacts {
            size_bytes: 0,
            shuffle_artifacts: Vec::new(),
        };
        for output in outputs {
            let upload_started = Instant::now();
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
            debug!(path = %meta.path, bytes = meta.byte_size, rows = meta.row_count,
                elapsed_ms = upload_started.elapsed().as_secs_f64() * 1000.0,
                "Analysis artifact uploaded");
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
        warn!(
            uploaded_artifacts = uploaded.len(),
            "Analysis upload failed; rolling back artifacts"
        );
        cleanup(addr, worker, &uploaded).await;
    } else if let Ok(output) = &result {
        info!(
            output_bytes = output.size_bytes,
            elapsed_ms = started.elapsed().as_secs_f64() * 1000.0,
            "Analysis artifacts uploaded"
        );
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
