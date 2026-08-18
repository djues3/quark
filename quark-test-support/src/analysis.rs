//! Helpers for running analysis jobs against a [`Cluster`]: submit, poll to
//! completion, print the per-task execution summary, and read the result
//! files back out of the coordinator filesystem.

use std::time::Duration;

use anyhow::Context;
use quark_client::{BlockReader, ClientIdentity, CoordinatorClient};
use quark_core::proto;

use crate::Cluster;

/// How long to wait between `GetAnalysisJob` polls.
pub const POLL_INTERVAL: Duration = Duration::from_millis(100);
/// How many polls before giving up on a job.
pub const POLL_LIMIT: usize = 100;

/// Poll `GetAnalysisJob` until the job reaches a terminal state (Succeeded or
/// Failed), returning the final status. Errors only on timeout.
pub async fn wait_for_terminal_job(
    cluster: &Cluster,
    job_id: &str,
) -> anyhow::Result<proto::GetAnalysisJobResponse> {
    wait_for_terminal_job_resilient(cluster, job_id).await
}

/// Like [`wait_for_terminal_job`], but reconnects on transient connection
/// errors (e.g. while the coordinator server is being restarted).
pub async fn wait_for_terminal_job_resilient(
    cluster: &Cluster,
    job_id: &str,
) -> anyhow::Result<proto::GetAnalysisJobResponse> {
    for _ in 0..POLL_LIMIT {
        let mut coordinator = match CoordinatorClient::connect(
            cluster.coordinator_uri.clone(),
            ClientIdentity::new_client(1),
        )
        .await
        {
            Ok(coordinator) => coordinator,
            Err(_) => {
                // Coordinator still starting / restarting; retry.
                tokio::time::sleep(POLL_INTERVAL).await;
                continue;
            }
        };
        match coordinator.get_analysis_job(job_id).await {
            Ok(status) => {
                let job_status =
                    proto::AnalysisJobStatus::try_from(status.status).unwrap_or_default();
                if job_status == proto::AnalysisJobStatus::Succeeded
                    || job_status == proto::AnalysisJobStatus::Failed
                {
                    return Ok(status);
                }
            }
            Err(_) => {
                // Coordinator restarting mid-poll; retry.
            }
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    }

    CoordinatorClient::connect(
        cluster.coordinator_uri.clone(),
        ClientIdentity::new_client(1),
    )
    .await?
    .get_analysis_job(job_id)
    .await
    .context("job did not reach a terminal state within the poll limit")
}

/// Poll `GetAnalysisJob` until the job succeeds, printing status transitions
/// as they happen; errors if the job fails or does not finish in time.
/// Intended for the runnable example programs.
pub async fn wait_for_job(
    cluster: &Cluster,
    job_id: &str,
) -> anyhow::Result<proto::GetAnalysisJobResponse> {
    let mut coordinator = CoordinatorClient::connect(
        cluster.coordinator_uri.clone(),
        ClientIdentity::new_client(1),
    )
    .await?;

    let mut previous_status = String::new();
    for _ in 0..POLL_LIMIT {
        let status = coordinator.get_analysis_job(job_id).await?;
        let label = job_status_name(status.status).to_string();
        if label != previous_status {
            println!(
                "  status: {label} ({}/{} tasks completed)",
                status.completed_tasks, status.total_tasks
            );
            previous_status = label;
        }

        match proto::AnalysisJobStatus::try_from(status.status).unwrap_or_default() {
            proto::AnalysisJobStatus::Succeeded => return Ok(status),
            proto::AnalysisJobStatus::Failed => {
                anyhow::bail!("job {job_id} failed: {:?}", status.error.as_deref());
            }
            _ => {}
        }

        tokio::time::sleep(POLL_INTERVAL).await;
    }

    anyhow::bail!(
        "job {job_id} did not reach a terminal state within {}s",
        POLL_LIMIT * POLL_INTERVAL.as_millis() as usize / 1000
    );
}

/// Print one line per task: stage, partition, status, executing worker and
/// result size, plus any task error.
pub fn print_tasks(cluster: &Cluster, status: &proto::GetAnalysisJobResponse) {
    for task in &status.tasks {
        let (stage, partition) = task_position(&task.task_id);
        println!(
            "    stage {stage} partition {partition}: {} on {} ({} bytes)",
            task_status_name(task.status),
            cluster.worker_label(task.assigned_worker_id),
            task.result_size_bytes,
        );
        if let Some(error) = &task.error {
            println!("      error: {error}");
        }
    }
}

/// List the result files written into the coordinator filesystem under `sink`
/// and print their contents.
pub async fn read_sink(cluster: &Cluster, sink: &str) -> anyhow::Result<()> {
    println!("  results:");
    let mut admin = cluster.connect(ClientIdentity::new_client(2)).await?;
    let entries = admin.list_directory(sink).await?;
    let mut reader = BlockReader::new(
        cluster.coordinator_uri().to_string(),
        ClientIdentity::new_client(3),
    )
    .await?;

    for entry in entries {
        if entry.is_directory {
            continue;
        }
        let path = format!("{sink}/{}", entry.name);
        let data = reader.read_to_bytes(&path).await?;
        if data.is_empty() {
            println!("    {path}: <empty output>");
            continue;
        }
        println!("    {path}:");
        for line in String::from_utf8_lossy(&data).lines() {
            println!("      {line}");
        }
    }
    Ok(())
}

/// Read every file directly under `root`, returning those containing `needle`
/// as lossy UTF-8 strings.
pub fn worker_files_containing(root: &std::path::Path, needle: &[u8]) -> Vec<String> {
    std::fs::read_dir(root)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.is_file())
        .filter_map(|path| std::fs::read(path).ok())
        .filter(|data| data.windows(needle.len()).any(|window| window == needle))
        .map(|data| String::from_utf8(data).unwrap())
        .collect()
}

/// Read the first file under `root` containing `needle`, if any.
pub fn read_worker_file_containing(root: &std::path::Path, needle: &[u8]) -> Option<String> {
    worker_files_containing(root, needle).into_iter().next()
}

/// Human-readable label for a job status code.
pub fn job_status_name(code: i32) -> &'static str {
    match proto::AnalysisJobStatus::try_from(code).unwrap_or_default() {
        proto::AnalysisJobStatus::Pending => "PENDING",
        proto::AnalysisJobStatus::Running => "RUNNING",
        proto::AnalysisJobStatus::Succeeded => "SUCCEEDED",
        proto::AnalysisJobStatus::Failed => "FAILED",
        proto::AnalysisJobStatus::Unspecified => "UNSPECIFIED",
    }
}

/// Human-readable label for a task status code.
pub fn task_status_name(code: i32) -> &'static str {
    match proto::AnalysisTaskStatus::try_from(code).unwrap_or_default() {
        proto::AnalysisTaskStatus::Pending => "PENDING",
        proto::AnalysisTaskStatus::Running => "RUNNING",
        proto::AnalysisTaskStatus::Succeeded => "SUCCEEDED",
        proto::AnalysisTaskStatus::Failed => "FAILED",
        proto::AnalysisTaskStatus::Unspecified => "UNSPECIFIED",
    }
}

/// Split a task id of the form `{job_id}-stage-{stage}-task-{partition}` into
/// its `(stage, partition)` components.
fn task_position(task_id: &str) -> (&str, &str) {
    task_id
        .split_once("-stage-")
        .and_then(|(_, rest)| rest.split_once("-task-"))
        .map_or(("?", "?"), |(stage, partition)| (stage, partition))
}
