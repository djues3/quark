use super::tests::{empty_task_result, fixture_with_file, job_plan};
use super::*;
use opentelemetry::trace::{TraceContextExt, TracerProvider as _};
use opentelemetry_sdk::{
    propagation::TraceContextPropagator,
    trace::{InMemorySpanExporter, SdkTracerProvider},
};
use quark_plan::LogicalPlan;
use tracing::instrument::WithSubscriber;
use tracing_subscriber::prelude::*;

fn telemetry() -> (SdkTracerProvider, InMemorySpanExporter, tracing::Dispatch) {
    opentelemetry::global::set_text_map_propagator(TraceContextPropagator::new());
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let subscriber = tracing_subscriber::registry()
        .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("analysis-test")));
    (provider, exporter, tracing::Dispatch::new(subscriber))
}

fn scan_plan(path: String) -> JobPlan {
    job_plan(LogicalPlan::Lines {
        input: Box::new(LogicalPlan::TextFile { path }),
    })
}

#[tokio::test]
async fn job_span_outlives_submission_and_closes_without_discarding_history() {
    let (_provider, exporter, dispatch) = telemetry();
    let (fs, blocks, cluster, path) = fixture_with_file(1).await;
    let manager = AnalysisJobManager::new();
    let request = tracing::dispatcher::with_default(&dispatch, || info_span!("submission_rpc"));
    let state = manager
        .submit_job(vec![], scan_plan(path), &fs, &blocks, &cluster)
        .instrument(request.clone())
        .with_subscriber(dispatch.clone())
        .await;
    drop(request);
    assert!(manager.active_job_spans.contains_key(&state.job_id));
    let before = exporter.get_finished_spans().unwrap();
    // Keeping the job open must not artificially extend the submission RPC.
    assert!(before.iter().any(|span| span.name == "submission_rpc"));
    assert!(!before.iter().any(|span| span.name == "analysis job"));

    let command = manager
        .tasks
        .get(&state.task_ids[0])
        .unwrap()
        .command
        .clone();
    assert!(command.trace_context.contains_key("traceparent"));
    let parent =
        opentelemetry::global::get_text_map_propagator(|p| p.extract(&command.trace_context));
    let context = parent.span().span_context().clone();
    assert!(context.is_valid());
    // The message codec and reconnect buffer must preserve per-task context.
    use prost::Message;
    let decoded = proto::ExecuteTaskCommand::decode(command.encode_to_vec().as_slice()).unwrap();
    assert_eq!(decoded.trace_context, command.trace_context);
    let (sender, receiver) = mpsc::channel(1);
    drop(receiver);
    manager
        .register_worker_stream(WorkerId(0), sender)
        .with_subscriber(dispatch.clone())
        .await;
    let buffered = manager.pending_messages(WorkerId(0));
    let Some(proto::coordinator_to_worker::Message::ExecuteTask(buffered)) = &buffered[0].message
    else {
        panic!("expected execute command")
    };
    assert_eq!(buffered.trace_context, command.trace_context);

    manager
        .handle_task_result(empty_task_result(command.task_id.clone()))
        .with_subscriber(dispatch.clone())
        .await;
    assert!(manager.active_job_spans.is_empty());
    // Retaining job/task state and replaying results must not retain/reopen spans.
    let retained = manager.get_job(&state.job_id).unwrap();
    assert_eq!(retained.status, proto::AnalysisJobStatus::Succeeded);
    manager
        .handle_task_result(empty_task_result(command.task_id))
        .with_subscriber(dispatch)
        .await;
    let finished = exporter.get_finished_spans().unwrap();
    let jobs: Vec<_> = finished
        .iter()
        .filter(|span| span.name == "analysis job")
        .collect();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].span_context.trace_id(), context.trace_id());
    assert_eq!(jobs[0].span_context.span_id(), context.span_id());
    assert_eq!(jobs[0].status, opentelemetry::trace::Status::Ok);
    let request = finished
        .iter()
        .find(|span| span.name == "submission_rpc")
        .unwrap();
    assert_eq!(request.span_context.trace_id(), context.trace_id());
    assert!(request.end_time <= jobs[0].end_time);
    let result = finished
        .iter()
        .find(|span| span.name == "analysis_task_result")
        .unwrap();
    assert_eq!(result.parent_span_id, context.span_id());
}

#[tokio::test]
async fn failed_empty_and_watchdog_jobs_release_span_owners() {
    let (_provider, exporter, dispatch) = telemetry();
    async {
        for case in 0..4 {
            let (fs, blocks, cluster, path) = fixture_with_file(usize::from(case != 1)).await;
            let manager = AnalysisJobManager::new();
            let path = if case == 0 {
                "/missing".to_owned()
            } else {
                path
            };
            let state = manager
                .submit_job(vec![], scan_plan(path), &fs, &blocks, &cluster)
                .await;
            match case {
                2 => {
                    manager
                        .handle_task_status(proto::TaskStatusUpdate {
                            task_id: state.task_ids[0].clone(),
                            status: proto::task_status_update::Status::Failed as i32,
                            error: Some("compute failed".into()),
                        })
                        .await
                }
                3 => {
                    manager
                        .tasks
                        .get_mut(&state.task_ids[0])
                        .unwrap()
                        .started_at = Some(Instant::now() - Duration::from_secs(10));
                    manager.sweep_stale_tasks(Duration::from_secs(1)).await;
                }
                _ => {}
            }
            assert!(manager.active_job_spans.is_empty(), "case {case}");
            assert_eq!(
                manager.get_job(&state.job_id).unwrap().status,
                if case == 1 {
                    proto::AnalysisJobStatus::Succeeded
                } else {
                    proto::AnalysisJobStatus::Failed
                }
            );
        }
    }
    .with_subscriber(dispatch)
    .await;
    let finished = exporter.get_finished_spans().unwrap();
    let jobs: Vec<_> = finished
        .iter()
        .filter(|span| span.name == "analysis job")
        .collect();
    assert_eq!(jobs.len(), 4);
    assert_eq!(
        jobs.iter()
            .filter(|span| span.status == opentelemetry::trace::Status::Ok)
            .count(),
        1
    );
    assert_eq!(
        jobs.iter()
            .filter(|span| matches!(span.status, opentelemetry::trace::Status::Error { .. }))
            .count(),
        3
    );
}
