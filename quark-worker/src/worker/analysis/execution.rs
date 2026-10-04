//! Task lifecycle; only CPU work holds a compute permit.
use super::{artifacts, input, reporting, stream::SharedOutbound};
use anyhow::{Context, ensure};
use opendal::Operator;
use quark_compute_v2::task::{run_final, run_partial, run_scan};
use quark_core::proto;
use quark_plan::{PhysicalTaskKind, decode_physical_task_plan};
use std::sync::Arc;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

const BATCH_SIZE: usize = 2048;

pub(super) async fn execute(
    worker: u64,
    fs: Operator,
    addr: String,
    command: proto::ExecuteTaskCommand,
    outbound: SharedOutbound,
    permits: Arc<Semaphore>,
    cancel: CancellationToken,
) {
    reporting::started(&outbound, &command.task_id);
    let result = execute_inner(worker, &fs, &addr, &command, &permits, &cancel).await;
    match result {
        Ok(output) if !cancel.is_cancelled() => {
            reporting::succeeded(&outbound, command.task_id, output)
        }
        Ok(_) => reporting::failed(
            &outbound,
            &command.task_id,
            anyhow::anyhow!("Task cancelled"),
        ),
        Err(error) => reporting::failed(&outbound, &command.task_id, error),
    }
}

async fn execute_inner(
    worker: u64,
    fs: &Operator,
    addr: &str,
    command: &proto::ExecuteTaskCommand,
    permits: &Arc<Semaphore>,
    cancel: &CancellationToken,
) -> anyhow::Result<artifacts::UploadedArtifacts> {
    let plan = decode_physical_task_plan(&command.execution_plan)?;
    ensure!(
        plan.task_id == command.task_id && plan.job_id == command.job_id,
        "Task command and plan identities differ"
    );
    let stage = plan.stage_id;
    let outputs = match &plan.kind {
        PhysicalTaskKind::FinalAggregate { inputs, .. } => {
            let bytes = input::shuffle(addr, worker, inputs).await?;
            run_blocking(permits, cancel, move || {
                Ok(vec![run_final(&plan, bytes, BATCH_SIZE)?])
            })
            .await?
        }
        PhysicalTaskKind::ScanWrite {
            input: logical,
            source,
            ..
        }
        | PhysicalTaskKind::PartialAggregate {
            input: logical,
            source,
            ..
        } => {
            let source = input::scan(fs, addr, worker, logical, source, permits, cancel).await?;
            run_blocking(permits, cancel, move || match &plan.kind {
                PhysicalTaskKind::ScanWrite { .. } => {
                    Ok(vec![run_scan(&plan, source, BATCH_SIZE)?])
                }
                PhysicalTaskKind::PartialAggregate { .. } => {
                    Ok(run_partial(&plan, source, BATCH_SIZE)?)
                }
                _ => unreachable!(),
            })
            .await?
        }
    };
    ensure!(!cancel.is_cancelled(), "Task cancelled before upload");
    artifacts::upload(addr, worker, stage, outputs, cancel).await
}

pub(super) async fn run_blocking<T: Send + 'static>(
    permits: &Arc<Semaphore>,
    cancel: &CancellationToken,
    compute: impl FnOnce() -> anyhow::Result<T> + Send + 'static,
) -> anyhow::Result<T> {
    let permit = tokio::select! {
        _ = cancel.cancelled() => anyhow::bail!("Task cancelled while waiting for compute"),
        permit = permits.clone().acquire_owned() => permit.context("compute semaphore closed")?,
    };
    ensure!(!cancel.is_cancelled(), "Task cancelled before compute");
    // The closure owns the permit: cancelling the async caller cannot release
    // capacity while its non-abortable blocking work is still running.
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        compute()
    })
    .await
    .context("blocking compute task panicked or was cancelled")?
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn panicking_compute_releases_permit_and_surfaces_error() {
        let permits = Arc::new(Semaphore::new(1));
        let error = run_blocking(
            &permits,
            &CancellationToken::new(),
            || -> anyhow::Result<()> { panic!("boom") },
        )
        .await
        .unwrap_err();
        assert!(format!("{error:#}").contains("boom"));
        assert_eq!(permits.available_permits(), 1);
    }
    #[tokio::test]
    async fn cancelled_compute_wait_does_not_run() {
        let cancel = CancellationToken::new();
        cancel.cancel();
        assert!(
            run_blocking(
                &Arc::new(Semaphore::new(0)),
                &cancel,
                || -> anyhow::Result<()> { panic!("must not run") }
            )
            .await
            .is_err()
        );
    }

    #[tokio::test]
    async fn invalid_or_missing_shuffle_artifacts_fail_before_sink_upload() {
        use quark_client::{BlockWriter, BlockWriterConfig, ClientIdentity};
        use quark_plan::{LogicalPlan, OutputFormat, PhysicalTaskPlan, ShuffleInput, Sink};
        quark_test_support::init_tracing();
        let temp = tempfile::TempDir::new().unwrap();
        let cluster = quark_test_support::Cluster::boot(temp.path(), 1)
            .await
            .unwrap();
        let mut client = cluster
            .connect(ClientIdentity::new_client(122))
            .await
            .unwrap();
        for dir in ["/artifacts", "/out"] {
            client.create_directory(dir).await.unwrap();
        }
        let mut writer = BlockWriter::new(
            BlockWriterConfig::default().with_coordinator(cluster.coordinator_uri.clone()),
            ClientIdentity::new_client(123),
        )
        .await
        .unwrap();
        let data = bytes::Bytes::from_static(b"not an IPC stream");
        writer
            .upload_data(data.clone(), "/artifacts/invalid.arrow")
            .await
            .unwrap();
        let schema = quark_plan::scan_schema(&LogicalPlan::Lines {
            input: Box::new(LogicalPlan::TextFile {
                path: "/unused".into(),
            }),
        })
        .unwrap();
        for (path, size, format) in [
            ("/artifacts/invalid.arrow", data.len() as u64, "arrow-ipc"),
            ("/artifacts/invalid.arrow", 99, "arrow-ipc"),
            ("/artifacts/missing.arrow", 0, "arrow-ipc"),
            ("/artifacts/missing.arrow", 0, "rkyv"),
        ] {
            let plan = PhysicalTaskPlan {
                job_id: "job".into(),
                stage_id: 1,
                task_id: "final".into(),
                kind: PhysicalTaskKind::FinalAggregate {
                    aggregate_input_schema: schema.clone(),
                    group_exprs: vec![],
                    aggr_exprs: vec![quark_plan::count().alias("count")],
                    inputs: vec![ShuffleInput {
                        format: format.into(),
                        row_count: 1,
                        stage_id: 0,
                        partition_index: 0,
                        path: path.into(),
                        size_bytes: size,
                    }],
                    sink: Sink::Save {
                        path: "/out".into(),
                        format: OutputFormat::JsonLines,
                    },
                },
            };
            let command = proto::ExecuteTaskCommand {
                task_id: plan.task_id.clone(),
                job_id: plan.job_id.clone(),
                execution_plan: quark_plan::encode_physical_task_plan(&plan).unwrap(),
                partition_index: 0,
                partition_path: "/unused".into(),
            };
            assert!(
                execute_inner(
                    cluster.nodes[0].id,
                    &cluster.nodes[0].operator,
                    &cluster.coordinator_uri,
                    &command,
                    &Arc::new(Semaphore::new(1)),
                    &CancellationToken::new()
                )
                .await
                .is_err()
            );
            assert!(client.list_directory("/out").await.unwrap().is_empty());
        }
    }
}
