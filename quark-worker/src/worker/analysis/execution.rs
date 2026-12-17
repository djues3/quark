//! Task lifecycle; only CPU work holds a compute permit.
use super::{artifacts, input, reporting, storage::SharedStorage, stream::SharedOutbound};
use anyhow::{Context, ensure};
use quark_compute::task::{
    DEFAULT_BATCH_SIZE as BATCH_SIZE, run_final, run_final_aggregate_limit, run_merge_limit,
    run_partial, run_partial_limit, run_scan,
};
use quark_core::proto;
use quark_plan::{PhysicalTaskKind, decode_physical_task_plan};
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, Span, debug, info, info_span, instrument, warn};

#[allow(clippy::too_many_arguments)]
pub(super) async fn execute(
    worker: u64,
    storage: SharedStorage,
    command: proto::ExecuteTaskCommand,
    outbound: SharedOutbound,
    permits: Arc<Semaphore>,
    io_permits: Arc<Semaphore>,
    cancel: CancellationToken,
) {
    let task_span = task_span(worker, &command);
    async move {
        let started = Instant::now();
        reporting::started(&outbound, &command.task_id);
        let result = execute_inner(&storage, &command, &permits, &io_permits, &cancel).await;
        match result {
            Ok((output, mut metrics)) if !cancel.is_cancelled() => {
                let total_us = started.elapsed().as_micros() as u64;
                metrics.execution_time_us = total_us
                    .saturating_sub(metrics.queue_time_us)
                    .max(metrics.compute_time_us);
                info!(
                    elapsed_ms = started.elapsed().as_secs_f64() * 1000.0,
                    execution_ms = metrics.execution_time_us as f64 / 1000.0,
                    compute_ms = metrics.compute_time_us as f64 / 1000.0,
                    queue_ms = metrics.queue_time_us as f64 / 1000.0,
                    output_bytes = output.size_bytes,
                    shuffle_artifacts = output.shuffle_artifacts.len(),
                    "Analysis task completed"
                );
                reporting::succeeded(&outbound, command.task_id, output, metrics)
            }
            Ok(_) => {
                info!(
                    elapsed_ms = started.elapsed().as_secs_f64() * 1000.0,
                    "Analysis task cancelled"
                );
                reporting::failed(
                    &outbound,
                    &command.task_id,
                    anyhow::anyhow!("Task cancelled"),
                );
            }
            Err(error) => {
                if cancel.is_cancelled() {
                    info!(elapsed_ms = started.elapsed().as_secs_f64() * 1000.0,
                    error = %format!("{error:#}"), "Analysis task cancelled");
                } else {
                    warn!(elapsed_ms = started.elapsed().as_secs_f64() * 1000.0,
                    error = %format!("{error:#}"), "Analysis task failed");
                }
                reporting::failed(&outbound, &command.task_id, error);
            }
        }
    }
    .instrument(task_span)
    .await;
}

fn task_span(worker: u64, command: &proto::ExecuteTaskCommand) -> Span {
    // Task commands, not the connection's long-lived gRPC span, identify the
    // parent job. Set the remote parent before entering/starting the task span.
    let span = info_span!(parent: None, "analysis_task",
        otel.name = "analysis task", worker_id = worker,
        job_id = %command.job_id, task_id = %command.task_id,
        partition_index = command.partition_index,
        stage_id = tracing::field::Empty, task_kind = tracing::field::Empty,
    );
    quark_core::tracing::accept_trace_context(&span, &command.trace_context);
    span
}

async fn execute_inner(
    storage: &SharedStorage,
    command: &proto::ExecuteTaskCommand,
    permits: &Arc<Semaphore>,
    io_permits: &Arc<Semaphore>,
    cancel: &CancellationToken,
) -> anyhow::Result<(artifacts::UploadedArtifacts, proto::TaskMetrics)> {
    let mut metrics = proto::TaskMetrics::default();
    let mut plan = decode_physical_task_plan(&command.execution_plan)?;
    ensure!(
        plan.task_id == command.task_id && plan.job_id == command.job_id,
        "Task command and plan identities differ"
    );
    let stage = plan.stage_id;
    let projection = quark_compute::physical::prepare_scan(&mut plan)?;
    let kind = match &plan.kind {
        PhysicalTaskKind::ScanWrite { .. } => "scan_write",
        PhysicalTaskKind::PartialAggregate { .. } => "partial_aggregate",
        PhysicalTaskKind::FinalAggregate { .. } => "final_aggregate",
        PhysicalTaskKind::PartialLimit { .. } => "partial_limit",
        PhysicalTaskKind::FinalAggregateLimit { .. } => "final_aggregate_limit",
        PhysicalTaskKind::MergeLimit { .. } => "merge_limit",
    };
    Span::current().record("stage_id", stage);
    Span::current().record("task_kind", kind);
    info!("Analysis task started");
    // Hold scan I/O permit across scan -> compute -> artifact upload so high-cardinality
    // partial tasks backpressure instead of buffering every partition's IPC output in RAM
    // while waiting on the worker-wide upload semaphore.
    let (_io_permit, output_rows, outputs) = match &plan.kind {
        PhysicalTaskKind::FinalAggregate { inputs, .. }
        | PhysicalTaskKind::FinalAggregateLimit { inputs, .. }
        | PhysicalTaskKind::MergeLimit { inputs, .. } => {
            let bytes = input::shuffle(storage, inputs, cancel).await?;
            for input in inputs {
                metrics.shuffle_bytes_read += input.size_bytes;
                metrics.shuffle_rows_read += input.row_count;
            }
            let started = Instant::now();
            let ((output_rows, outputs), timing) =
                run_blocking(permits, cancel, move || match &plan.kind {
                    PhysicalTaskKind::FinalAggregate { .. } => {
                        let output = run_final(&plan, bytes, BATCH_SIZE)?;
                        Ok((
                            output.row_count() as u64,
                            output.into_artifact().into_iter().collect(),
                        ))
                    }
                    PhysicalTaskKind::FinalAggregateLimit { .. } => {
                        let outputs = run_final_aggregate_limit(&plan, bytes, BATCH_SIZE)?;
                        let rows = outputs.iter().map(|o| o.metadata.row_count as u64).sum();
                        Ok((rows, outputs))
                    }
                    PhysicalTaskKind::MergeLimit { .. } => {
                        let output = run_merge_limit(&plan, bytes, BATCH_SIZE)?;
                        Ok((
                            output.row_count() as u64,
                            output.into_artifact().into_iter().collect(),
                        ))
                    }
                    _ => unreachable!(),
                })
                .instrument(info_span!("analysis_compute"))
                .await?;
            metrics.queue_time_us = metrics.queue_time_us.saturating_add(timing.queue_time_us);
            metrics.compute_time_us = metrics
                .compute_time_us
                .saturating_add(timing.compute_time_us);
            info!(
                elapsed_ms = started.elapsed().as_secs_f64() * 1000.0,
                artifacts = outputs.len(),
                output_rows,
                "Analysis compute completed (including permit wait)"
            );
            (None, output_rows, outputs)
        }
        PhysicalTaskKind::ScanWrite { .. }
        | PhysicalTaskKind::PartialAggregate { .. }
        | PhysicalTaskKind::PartialLimit { .. } => {
            let io_wait = Instant::now();
            let io_permit = tokio::select! {
                _ = cancel.cancelled() => anyhow::bail!("Task cancelled while waiting for scan I/O slot"),
                permit = io_permits.clone().acquire_owned() => permit.context("scan I/O semaphore closed")?,
            };
            metrics.queue_time_us = metrics
                .queue_time_us
                .saturating_add(io_wait.elapsed().as_micros() as u64);
            let mut stats = input::ScanStats::default();
            let (source, reads) = quark_opendal::metrics::measure_reads(input::scan(
                &mut stats,
                storage,
                &plan,
                projection.as_ref(),
                cancel,
            ))
            .await;
            let source = source?;
            metrics.local_bytes_read = reads.local_bytes + stats.direct_local_bytes;
            metrics.remote_bytes_read = reads.remote_bytes;
            metrics.compute_time_us = metrics
                .compute_time_us
                .saturating_add(stats.filter_compute_time_us);
            let started = Instant::now();
            let ((output_rows, outputs), timing) =
                run_blocking(permits, cancel, move || match &plan.kind {
                    PhysicalTaskKind::ScanWrite { .. } => {
                        let output = run_scan(&plan, source, BATCH_SIZE)?;
                        Ok((
                            output.row_count() as u64,
                            output.into_artifact().into_iter().collect(),
                        ))
                    }
                    PhysicalTaskKind::PartialAggregate { .. } => {
                        let outputs = run_partial(&plan, source, BATCH_SIZE)?;
                        let rows = outputs.iter().map(|o| o.metadata.row_count as u64).sum();
                        Ok((rows, outputs))
                    }
                    PhysicalTaskKind::PartialLimit { .. } => {
                        let outputs = run_partial_limit(&plan, source, BATCH_SIZE)?;
                        let rows = outputs.iter().map(|o| o.metadata.row_count as u64).sum();
                        Ok((rows, outputs))
                    }
                    _ => unreachable!(),
                })
                .instrument(info_span!("analysis_compute"))
                .await?;
            metrics.queue_time_us = metrics.queue_time_us.saturating_add(timing.queue_time_us);
            metrics.compute_time_us = metrics
                .compute_time_us
                .saturating_add(timing.compute_time_us);
            info!(
                elapsed_ms = started.elapsed().as_secs_f64() * 1000.0,
                artifacts = outputs.len(),
                output_rows,
                "Analysis compute completed (including permit wait)"
            );
            metrics.scan_rows = stats.rows.load(std::sync::atomic::Ordering::Relaxed);
            (Some(io_permit), output_rows, outputs)
        }
    };
    ensure!(!cancel.is_cancelled(), "Task cancelled before upload");
    metrics.output_rows = output_rows;
    let uploaded = artifacts::upload(storage, stage, outputs, cancel).await?;
    for artifact in &uploaded.shuffle_artifacts {
        metrics.shuffle_bytes_written += artifact.size_bytes;
        metrics.shuffle_rows_written += artifact.row_count;
    }
    Ok((uploaded, metrics))
}

#[derive(Clone, Copy, Debug, Default)]
pub(super) struct BlockingTiming {
    pub queue_time_us: u64,
    pub compute_time_us: u64,
}

#[instrument(name = "analysis_blocking", level = "debug", skip_all)]
pub(super) async fn run_blocking<T: Send + 'static>(
    permits: &Arc<Semaphore>,
    cancel: &CancellationToken,
    compute: impl FnOnce() -> anyhow::Result<T> + Send + 'static,
) -> anyhow::Result<(T, BlockingTiming)> {
    let waiting = Instant::now();
    let permit = tokio::select! {
        _ = cancel.cancelled() => anyhow::bail!("Task cancelled while waiting for compute"),
        permit = permits.clone().acquire_owned() => permit.context("compute semaphore closed")?,
    };
    let queue_time_us = waiting.elapsed().as_micros() as u64;
    debug!(
        permit_wait_ms = queue_time_us as f64 / 1000.0,
        "Acquired analysis compute permit"
    );
    ensure!(!cancel.is_cancelled(), "Task cancelled before compute");
    // The closure owns the permit: cancelling the async caller cannot release
    // capacity while its non-abortable blocking work is still running.
    let span = Span::current();
    let dispatch = tracing::dispatcher::get_default(Clone::clone);
    let (value, compute_time_us) = tokio::task::spawn_blocking(move || {
        tracing::dispatcher::with_default(&dispatch, || {
            span.in_scope(|| {
                let _permit = permit;
                let started = Instant::now();
                let result = compute();
                let compute_time_us = started.elapsed().as_micros() as u64;
                debug!(
                    compute_ms = compute_time_us as f64 / 1000.0,
                    success = result.is_ok(),
                    "Analysis blocking compute finished"
                );
                result.map(|value| (value, compute_time_us))
            })
        })
    })
    .await
    .context("blocking compute task panicked or was cancelled")??;
    Ok((
        value,
        BlockingTiming {
            queue_time_us,
            compute_time_us,
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn task_span_uses_message_parent_not_connection_parent() {
        use opentelemetry::trace::{TraceContextExt, TracerProvider as _};
        use opentelemetry_sdk::{
            propagation::TraceContextPropagator,
            trace::{InMemorySpanExporter, SdkTracerProvider},
        };
        use tracing_subscriber::prelude::*;

        opentelemetry::global::set_text_map_propagator(TraceContextPropagator::new());
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let subscriber = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("worker-trace-test")));
        tracing::subscriber::with_default(subscriber, || {
            let job = info_span!(parent: None, "coordinator_job");
            let carrier = quark_core::tracing::inject_trace_context(&job);
            let context = opentelemetry::global::get_text_map_propagator(|p| p.extract(&carrier));
            let parent = context.span().span_context().clone();
            let stream = info_span!(parent: None, "unrelated_connection");
            stream.in_scope(|| {
                let command = proto::ExecuteTaskCommand {
                    job_id: "job".into(),
                    task_id: "task".into(),
                    trace_context: carrier,
                    ..Default::default()
                };
                let task = task_span(7, &command);
                task.in_scope(|| {
                    let _compute = info_span!("worker_compute");
                });
            });
            let finished = exporter.get_finished_spans().unwrap();
            let task = finished
                .iter()
                .find(|span| span.name == "analysis task")
                .unwrap();
            assert_eq!(task.parent_span_id, parent.span_id());
            assert_eq!(task.span_context.trace_id(), parent.trace_id());
            let compute = finished
                .iter()
                .find(|span| span.name == "worker_compute")
                .unwrap();
            assert_eq!(compute.parent_span_id, task.span_context.span_id());
            assert_eq!(compute.span_context.trace_id(), parent.trace_id());

            // Missing/malformed contexts must be harmless and must not silently
            // attach tasks to the unrelated, long-lived connection trace.
            for trace_context in [
                Default::default(),
                std::collections::HashMap::from([("traceparent".into(), "invalid".into())]),
            ] {
                stream.in_scope(|| {
                    let command = proto::ExecuteTaskCommand {
                        trace_context,
                        ..Default::default()
                    };
                    drop(task_span(7, &command));
                });
            }
            let finished = exporter.get_finished_spans().unwrap();
            assert_eq!(
                finished
                    .iter()
                    .filter(|span| span.name == "analysis task"
                        && span.parent_span_id == opentelemetry::trace::SpanId::INVALID)
                    .count(),
                2
            );
        });
    }

    #[tokio::test]
    async fn blocking_compute_retains_task_span_and_subscriber() {
        use std::sync::Mutex;
        use tracing::instrument::WithSubscriber;
        use tracing_subscriber::{Layer, layer::Context, prelude::*};

        struct Capture(Arc<Mutex<Vec<String>>>);
        impl<S> Layer<S> for Capture
        where
            S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
        {
            fn on_event(&self, event: &tracing::Event<'_>, ctx: Context<'_, S>) {
                if event.metadata().target() == "analysis_scope_probe" {
                    let names = ctx
                        .event_scope(event)
                        .unwrap()
                        .from_root()
                        .map(|span| span.name().to_owned())
                        .collect();
                    *self.0.lock().unwrap() = names;
                }
            }
        }

        let names = Arc::new(Mutex::new(Vec::new()));
        let dispatch =
            tracing::Dispatch::new(tracing_subscriber::registry().with(Capture(names.clone())));
        let task_span = tracing::dispatcher::with_default(&dispatch, || {
            info_span!("analysis_task", job_id = "test-job", task_id = "test-task")
        });
        async {
            run_blocking(
                &Arc::new(Semaphore::new(1)),
                &CancellationToken::new(),
                || {
                    info!(target: "analysis_scope_probe", "blocking scope probe");
                    Ok(())
                },
            )
            .await
            .unwrap();
        }
        .instrument(task_span)
        .with_subscriber(dispatch)
        .await;
        assert_eq!(
            *names.lock().unwrap(),
            ["analysis_task", "analysis_blocking"]
        );
    }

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
    async fn run_blocking_separates_permit_queue_wait_from_compute_time() {
        let permits = Arc::new(Semaphore::new(1));
        let held = permits.clone().acquire_owned().await.unwrap();
        let releaser = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            drop(held);
        });
        let ((), timing) = run_blocking(&permits, &CancellationToken::new(), || {
            std::thread::sleep(std::time::Duration::from_millis(10));
            Ok(())
        })
        .await
        .unwrap();
        releaser.await.unwrap();
        assert!(timing.queue_time_us >= 15_000, "{timing:?}");
        assert!(timing.compute_time_us >= 5_000, "{timing:?}");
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
        for (path, size, format, inline_data) in [
            (
                "/artifacts/invalid.arrow",
                data.len() as u64,
                "arrow-ipc",
                None,
            ),
            ("/artifacts/invalid.arrow", 99, "arrow-ipc", None),
            ("/artifacts/missing.arrow", 0, "arrow-ipc", None),
            ("/artifacts/missing.arrow", 0, "rkyv", None),
            (
                "/artifacts/inline-invalid.arrow",
                data.len() as u64,
                "arrow-ipc",
                Some(data.to_vec()),
            ),
            (
                "/artifacts/inline-bad-size.arrow",
                99,
                "arrow-ipc",
                Some(data.to_vec()),
            ),
        ] {
            let plan = PhysicalTaskPlan {
                job_id: "job".into(),
                stage_id: 1,
                task_id: "final".into(),
                kind: PhysicalTaskKind::FinalAggregate {
                    aggregate_input_schema: schema.clone(),
                    group_exprs: vec![],
                    aggr_exprs: vec![quark_plan::count().alias("count")],
                    having: None,
                    inputs: vec![ShuffleInput {
                        format: format.into(),
                        row_count: 1,
                        stage_id: 0,
                        partition_index: 0,
                        path: path.into(),
                        size_bytes: size,
                        inline_data,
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
                trace_context: Default::default(),
            };
            let shared_storage = SharedStorage::new(
                cluster.nodes[0].id,
                cluster.nodes[0].operator.clone(),
                cluster.coordinator_uri.clone(),
            );
            assert!(
                execute_inner(
                    &shared_storage,
                    &command,
                    &Arc::new(Semaphore::new(1)),
                    &Arc::new(Semaphore::new(2)),
                    &CancellationToken::new()
                )
                .await
                .is_err()
            );
            assert!(client.list_directory("/out").await.unwrap().is_empty());
        }
    }
}
