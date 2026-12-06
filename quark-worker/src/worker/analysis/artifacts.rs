//! Upload complete task artifacts; roll back earlier uploads on failure.
use super::storage::SharedStorage;
use anyhow::{Context, ensure};
use quark_compute::task::TaskArtifact;
use quark_core::proto;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, instrument, warn};

const MAX_CONCURRENT_ARTIFACT_UPLOADS: usize = 8;

pub(super) struct UploadedArtifacts {
    pub size_bytes: u64,
    pub shuffle_artifacts: Vec<proto::ShuffleArtifact>,
}

#[instrument(name = "analysis_artifact_upload", skip_all, fields(stage_id, artifacts = outputs.len()))]
pub(super) async fn upload(
    storage: &SharedStorage,
    stage_id: u32,
    outputs: Vec<TaskArtifact>,
    cancel: &CancellationToken,
) -> anyhow::Result<UploadedArtifacts> {
    let started = Instant::now();
    for output in &outputs {
        let meta = &output.metadata;
        ensure!(
            meta.byte_size == output.bytes.len() as u64,
            "Artifact byte size mismatch"
        );
        if meta.shuffle_partition.is_some() {
            ensure!(
                meta.format == quark_compute::task::ArtifactFormat::ArrowIpc,
                "Batch shuffle requires Arrow IPC"
            );
        }
    }

    let mut uploaded = Vec::with_capacity(outputs.len());
    let result = async {
        let mut result = UploadedArtifacts {
            size_bytes: 0,
            shuffle_artifacts: Vec::new(),
        };
        if outputs.len() <= 1 {
            let mut writer = storage.writer().await?;
            for output in outputs {
                let upload_started = Instant::now();
                ensure!(
                    !cancel.is_cancelled(),
                    "Task cancelled during artifact upload"
                );
                let meta = output.metadata;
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
        } else {
            let base_writer = storage.writer().await?;
            let concurrency = Arc::new(Semaphore::new(MAX_CONCURRENT_ARTIFACT_UPLOADS));
            let mut join_set = JoinSet::new();
            for output in outputs {
                let mut writer = base_writer.clone();
                let concurrency = concurrency.clone();
                let cancel = cancel.clone();
                join_set.spawn(async move {
                    let _permit = tokio::select! {
                        _ = cancel.cancelled() => anyhow::bail!("Task cancelled during artifact upload"),
                        permit = concurrency.acquire_owned() => permit.context("artifact upload semaphore closed")?,
                    };
                    ensure!(
                        !cancel.is_cancelled(),
                        "Task cancelled during artifact upload"
                    );
                    let upload_started = Instant::now();
                    let meta = output.metadata;
                    writer.upload_data(output.bytes, &meta.path).await?;
                    debug!(path = %meta.path, bytes = meta.byte_size, rows = meta.row_count,
                        elapsed_ms = upload_started.elapsed().as_secs_f64() * 1000.0,
                        "Analysis artifact uploaded");
                    Ok::<_, anyhow::Error>(meta)
                });
            }
            let mut first_error = None;
            while let Some(res) = join_set.join_next().await {
                match res.context("artifact upload task panicked") {
                    Ok(Ok(meta)) => {
                        uploaded.push(meta.path.clone());
                        result.size_bytes = result
                            .size_bytes
                            .checked_add(meta.byte_size)
                            .ok_or_else(|| anyhow::anyhow!("Artifact size overflow"))?;
                        if let Some(partition_index) = meta.shuffle_partition {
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
                    Ok(Err(err)) | Err(err) => {
                        if first_error.is_none() {
                            first_error = Some(err);
                        }
                    }
                }
            }
            if let Some(err) = first_error {
                return Err(err);
            }
            result
                .shuffle_artifacts
                .sort_by_key(|artifact| artifact.partition_index);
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
        cleanup(storage, &uploaded).await;
    } else if let Ok(output) = &result {
        info!(
            output_bytes = output.size_bytes,
            elapsed_ms = started.elapsed().as_secs_f64() * 1000.0,
            "Analysis artifacts uploaded"
        );
    }
    result
}

async fn cleanup(storage: &SharedStorage, paths: &[String]) {
    if paths.is_empty() {
        return;
    }
    let Ok(mut client) = storage.coordinator().await else {
        return;
    };
    for path in paths {
        if let Err(error) = client.delete(path, false).await {
            warn!(%path, %error, "Failed to clean up analysis artifact");
        }
    }
}
