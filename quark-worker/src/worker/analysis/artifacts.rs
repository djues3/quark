//! Upload complete task artifacts; roll back earlier uploads on failure.
use super::storage::{SharedStorage, opendal_path};
use anyhow::{Context, ensure};
use quark_compute::task::TaskArtifact;
use quark_core::proto;
use std::time::Instant;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, instrument, warn};

pub(super) const INLINE_SHUFFLE_MAX_BYTES: usize = 64 * 1024;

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

    let mut inlined = Vec::new();
    let mut to_upload = Vec::new();
    for output in outputs {
        if output.metadata.shuffle_partition.is_some()
            && output.bytes.len() <= INLINE_SHUFFLE_MAX_BYTES
        {
            inlined.push(output);
        } else {
            to_upload.push(output);
        }
    }

    let inlined_count = inlined.len();
    let mut uploaded = Vec::with_capacity(to_upload.len());
    let result = async {
        let mut result = UploadedArtifacts {
            size_bytes: 0,
            shuffle_artifacts: Vec::with_capacity(inlined_count + to_upload.len()),
        };

        for output in inlined {
            ensure!(
                !cancel.is_cancelled(),
                "Task cancelled during artifact upload"
            );
            let meta = output.metadata;
            let partition_index = meta
                .shuffle_partition
                .expect("inlined artifact must be a shuffle partition");
            debug!(
                path = %meta.path,
                bytes = meta.byte_size,
                rows = meta.row_count,
                partition_index,
                "Analysis shuffle artifact inlined"
            );
            result.size_bytes = result
                .size_bytes
                .checked_add(meta.byte_size)
                .ok_or_else(|| anyhow::anyhow!("Artifact size overflow"))?;
            result.shuffle_artifacts.push(proto::ShuffleArtifact {
                stage_id,
                partition_index,
                path: meta.path,
                size_bytes: meta.byte_size,
                format: quark_plan::BATCH_SHUFFLE_FORMAT.into(),
                row_count: meta.row_count as u64,
                inline_data: Vec::from(output.bytes),
            });
        }

        if to_upload.len() == 1 {
            let output = to_upload.pop().expect("single artifact to upload");
            let concurrency = storage.upload_permits();
            let _permit = tokio::select! {
                _ = cancel.cancelled() => anyhow::bail!("Task cancelled during artifact upload"),
                permit = concurrency.acquire_owned() => permit.context("artifact upload semaphore closed")?,
            };
            let op = if output.metadata.shuffle_partition.is_some() {
                storage.shuffle_qfs().await?
            } else {
                storage.qfs().await?
            };
            let upload_started = Instant::now();
            ensure!(
                !cancel.is_cancelled(),
                "Task cancelled during artifact upload"
            );
            let meta = output.metadata;
            op.write_with(opendal_path(&meta.path), output.bytes)
                .if_not_exists(true)
                .await?;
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
                    inline_data: Vec::new(),
                });
            }
        } else if to_upload.len() > 1 {
            let shuffle_op = if to_upload
                .iter()
                .any(|output| output.metadata.shuffle_partition.is_some())
            {
                Some(storage.shuffle_qfs().await?)
            } else {
                None
            };
            let sink_op = if to_upload
                .iter()
                .any(|output| output.metadata.shuffle_partition.is_none())
            {
                Some(storage.qfs().await?)
            } else {
                None
            };
            let concurrency = storage.upload_permits();
            let mut join_set = JoinSet::new();
            for output in to_upload {
                let op = if output.metadata.shuffle_partition.is_some() {
                    shuffle_op
                        .as_ref()
                        .expect("shuffle operator initialized")
                        .clone()
                } else {
                    sink_op
                        .as_ref()
                        .expect("sink operator initialized")
                        .clone()
                };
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
                    op.write_with(opendal_path(&meta.path), output.bytes)
                        .if_not_exists(true)
                        .await?;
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
                                inline_data: Vec::new(),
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
        }
        result
            .shuffle_artifacts
            .sort_by_key(|artifact| artifact.partition_index);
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
            inlined_artifacts = inlined_count,
            uploaded_artifacts = uploaded.len(),
            elapsed_ms = started.elapsed().as_secs_f64() * 1000.0,
            "Analysis artifacts finalized"
        );
    }
    result
}

async fn cleanup(storage: &SharedStorage, paths: &[String]) {
    if paths.is_empty() {
        return;
    }
    let Ok(qfs) = storage.qfs().await else {
        return;
    };
    for path in paths {
        if let Err(error) = qfs.delete(opendal_path(path)).await {
            warn!(%path, %error, "Failed to clean up analysis artifact");
        }
    }
}
