mod explain;
#[cfg(test)]
mod load_balancing_tests;
mod planner;
mod scheduler;
mod summary;
mod validation;
mod zone_map;

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use dashmap::DashMap;
use quark_client::WorkerPool;
use quark_core::proto;
use quark_plan::{JobPlan, ShuffleInput};
use thiserror::Error;
use tokio::sync::mpsc;
use tonic::Status;
use tracing::{Instrument, Span, info, info_span, instrument, warn};
use uuid::Uuid;

use crate::cluster::Registry;
use crate::storage::blocks::Manager as BlockManager;
use crate::storage::manager::FsManager;
use crate::{BlockId, WorkerId};

use summary::task_summary;

pub(in crate::analysis) const DEFAULT_SHUFFLE_PARTITIONS: u32 = 4;

pub(in crate::analysis) fn stage_task_id(
    job_id: &str,
    stage_id: u32,
    partition_index: u32,
) -> String {
    format!("{job_id}-stage-{stage_id}-task-{partition_index}")
}

/// How often the stuck-task watchdog sweeps the task map.
const WATCHDOG_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Debug, Error)]
pub enum AnalysisError {
    #[error("invalid analysis plan: {0}")]
    InvalidPlan(String),
    #[error("source file not found: {0}")]
    SourceNotFound(String),
    #[error("source is not a text file: {0}")]
    UnsupportedSource(String),
    #[error("unsupported sink: {0}")]
    UnsupportedSink(String),
    #[error("no live worker available for block {0}")]
    NoAvailableWorker(BlockId),
    #[error("no live worker available for analysis stage")]
    NoAvailableStageWorker,
    #[error("worker RPC failed: {0}")]
    WorkerRpc(String),
    #[error("filesystem error: {0}")]
    FileSystem(#[from] crate::storage::FileError),
}

#[derive(Clone, Debug)]
pub struct JobState {
    pub job_id: String,
    pub plan: JobPlan,
    pub encoded_plan: Vec<u8>,
    pub status: proto::AnalysisJobStatus,
    pub task_ids: Vec<String>,
    pub stages: Vec<StageState>,
    pub error: Option<String>,
    /// Submission time for coordinator-side end-to-end job timing.
    pub submitted_at: Instant,
    pub elapsed: Option<Duration>,
    pub total_row_groups: u64,
    pub pruned_row_groups: u64,
}

#[derive(Clone, Debug)]
pub struct StageState {
    pub stage_id: u32,
    pub task_ids: Vec<String>,
    pub depends_on: Vec<u32>,
    pub queued: bool,
}

#[derive(Clone, Debug)]
pub struct TaskState {
    pub job_id: String,
    pub task_id: String,
    pub stage_id: u32,
    pub kind: TaskKind,
    pub partition_index: u32,
    pub partition_path: String,
    pub status: proto::AnalysisTaskStatus,
    pub assigned_worker: Option<WorkerId>,
    pub queued: bool,
    pub command: proto::ExecuteTaskCommand,
    pub shuffle_artifacts: Vec<ShuffleInput>,
    /// When the task was queued for dispatch, for the stuck-task watchdog.
    pub started_at: Option<Instant>,
    pub error: Option<String>,
    pub result_size_bytes: u64,
    pub metrics: Option<proto::TaskMetrics>,
    pub attempts: u32,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TaskKind {
    ScanWrite,
    PartialAggregate,
    FinalAggregate,
    PartialLimit,
    FinalAggregateLimit,
    MergeLimit,
}

#[derive(Clone, Debug)]
pub(super) struct PreparedJob {
    pub(super) tasks: Vec<TaskState>,
    pub(super) total_row_groups: u64,
    pub(super) pruned_row_groups: u64,
    pub(super) stages: Vec<StageState>,
}

#[derive(Debug)]
pub struct AnalysisJobManager {
    pub(super) jobs: DashMap<String, JobState>,
    pub(super) tasks: DashMap<String, TaskState>,
    /// Own job spans only while jobs are active. Retained job/task history must
    /// never keep a finished job's span open.
    pub(super) active_job_spans: DashMap<String, Span>,
    /// Reserved, nonterminal tasks across all jobs, including waiting reducers
    /// and commands buffered for disconnected workers. This is a task count,
    /// not a measure of execution cost or worker compute capacity.
    /// Selection and reservation share this lock; never hold it across an await
    /// or acquire a task/job guard while holding it.
    pub(super) worker_loads: Mutex<HashMap<WorkerId, usize>>,
    /// Task commands and cancellations queued per worker, awaiting a connected
    /// stream. Queues survive worker reconnects, not coordinator restarts.
    pub(super) pending_messages: DashMap<WorkerId, VecDeque<proto::CoordinatorToWorker>>,
    pub(super) command_senders:
        DashMap<WorkerId, mpsc::Sender<Result<proto::CoordinatorToWorker, Status>>>,
    /// Reusable gRPC worker channel pool for reading Parquet footers during planning.
    pub(super) worker_pool: WorkerPool,
}

impl AnalysisJobManager {
    #[must_use]
    pub fn new() -> Self {
        Self {
            jobs: DashMap::new(),
            tasks: DashMap::new(),
            active_job_spans: DashMap::new(),
            worker_loads: Mutex::new(HashMap::new()),
            pending_messages: DashMap::new(),
            command_senders: DashMap::new(),
            worker_pool: WorkerPool::new(),
        }
    }

    /// Spawns a background sweep that fails jobs/tasks whose tasks have been
    /// queued or running for too long while their assigned worker has no live
    /// stream, so a worker that vanishes without reporting still yields a
    /// terminal job status instead of hanging forever.
    pub fn spawn_watchdog(self: &Arc<Self>, timeout: Duration) {
        let this = self.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(WATCHDOG_INTERVAL);
            interval.tick().await;
            loop {
                interval.tick().await;
                this.sweep_stale_tasks(timeout).await;
            }
        });
    }

    async fn sweep_stale_tasks(&self, timeout: Duration) {
        let mut stale = Vec::new();
        let now = Instant::now();
        for task in self.tasks.iter() {
            if task.status == proto::AnalysisTaskStatus::Succeeded
                || task.status == proto::AnalysisTaskStatus::Failed
            {
                continue;
            }
            let Some(started_at) = task.started_at else {
                continue;
            };
            if now.duration_since(started_at) < timeout {
                continue;
            }
            let Some(worker_id) = task.assigned_worker else {
                continue;
            };
            // A worker with a live stream may legitimately be slow; only fail tasks
            // whose worker has no connected stream at all.
            if self.command_senders.contains_key(&worker_id) {
                continue;
            }
            stale.push((
                task.task_id.clone(),
                task.job_id.clone(),
                format!(
                    "task timed out after {}s without a worker stream",
                    timeout.as_secs()
                ),
            ));
        }

        for (task_id, job_id, error) in stale {
            let job_span = self.job_span(&job_id);
            async {
                if let Some(mut task) = self.tasks.get_mut(&task_id) {
                    if matches!(
                        task.status,
                        proto::AnalysisTaskStatus::Succeeded | proto::AnalysisTaskStatus::Failed
                    ) {
                        return;
                    }
                    task.status = proto::AnalysisTaskStatus::Failed;
                    task.error = Some(error.clone());
                    self.release_assignment(task.assigned_worker);
                    warn!(job_id = %task.job_id, task_id = %task.task_id,
                    worker_id = ?task.assigned_worker.map(|id| id.0), stage_id = task.stage_id,
                    error = %error, "Analysis task watchdog timeout");
                }
                // Fail pending reducers and cancel other incomplete tasks too.
                self.fail_dependent_tasks(&job_id, &task_id).await;
                self.refresh_job_status(&job_id);
            }
            .instrument(job_span)
            .await;
        }
    }

    #[instrument(name = "analysis_job_submission", skip_all, fields(job_id = tracing::field::Empty))]
    pub async fn submit_job(
        &self,
        encoded_plan: Vec<u8>,
        plan: JobPlan,
        fs: &FsManager,
        blocks: &BlockManager,
        cluster: &Registry,
    ) -> JobState {
        let job_id = Uuid::now_v7().to_string();
        Span::current().record("job_id", &job_id);
        // Use an OTel parent, not a tracing registry parent: retaining this span
        // must not keep the short submission RPC span open until job completion.
        let parent = quark_core::tracing::inject_trace_context(&Span::current());
        let job_span = info_span!(parent: None, "analysis_job",
            otel.name = "analysis job", job_id = %job_id,
            status = tracing::field::Empty,
            otel.status_code = tracing::field::Empty,
            otel.status_description = tracing::field::Empty,
            elapsed_ms = tracing::field::Empty,
        );
        quark_core::tracing::accept_trace_context(&job_span, &parent);
        let lifetime = job_span.clone();
        async move {
            let submitted_at = Instant::now();
            info!("Analysis job submitted");
            let result = self
                .prepare_physical_job(&job_id, &plan, fs, blocks, cluster)
                .await;

            let state = match &result {
                Ok(prepared_job) => JobState {
                    job_id: job_id.clone(),
                    plan: plan.clone(),
                    encoded_plan: encoded_plan.clone(),
                    status: if prepared_job.tasks.is_empty() {
                        proto::AnalysisJobStatus::Succeeded
                    } else {
                        proto::AnalysisJobStatus::Pending
                    },
                    task_ids: prepared_job
                        .tasks
                        .iter()
                        .map(|task| task.task_id.clone())
                        .collect(),
                    stages: prepared_job.stages.clone(),
                    elapsed: prepared_job
                        .tasks
                        .is_empty()
                        .then(|| submitted_at.elapsed()),
                    total_row_groups: prepared_job.total_row_groups,
                    pruned_row_groups: prepared_job.pruned_row_groups,
                    error: None,
                    submitted_at,
                },
                Err(error) => JobState {
                    job_id: job_id.clone(),
                    plan,
                    encoded_plan,
                    status: proto::AnalysisJobStatus::Failed,
                    task_ids: Vec::new(),
                    stages: Vec::new(),
                    elapsed: Some(submitted_at.elapsed()),
                    total_row_groups: 0,
                    pruned_row_groups: 0,
                    error: Some(error.to_string()),
                    submitted_at,
                },
            };

            if let Err(error) = &result {
                warn!(%error, elapsed_ms = submitted_at.elapsed().as_secs_f64() * 1000.0,
                "Analysis job planning failed");
            } else {
                info!(
                    tasks = state.task_ids.len(),
                    stages = state.stages.len(),
                    elapsed_ms = submitted_at.elapsed().as_secs_f64() * 1000.0,
                    "Analysis job planned"
                );
            }

            // Do not register the lifetime handle until planning is finished. If
            // submission is dropped while awaiting filesystem preparation, the
            // local span closes without leaking an entry in the active-job map.
            self.active_job_spans.insert(job_id.clone(), lifetime);
            self.jobs.insert(job_id, state.clone());

            if let Ok(prepared_job) = result {
                let trace_context = quark_core::tracing::inject_trace_context(&Span::current());
                for mut task in prepared_job.tasks {
                    task.command.trace_context = trace_context.clone();
                    self.tasks.insert(task.task_id.clone(), task.clone());
                }
                self.enqueue_ready_stages(&state.job_id).await;
                self.refresh_job_status(&state.job_id);
            } else {
                self.finish_job_span(&state.job_id, state.status, state.error.as_deref());
            }

            state
        }
        .instrument(job_span)
        .await
    }

    fn job_span(&self, job_id: &str) -> Span {
        self.active_job_spans
            .get(job_id)
            .map(|span| span.clone())
            .unwrap_or_else(Span::none)
    }

    fn finish_job_span(&self, job_id: &str, status: proto::AnalysisJobStatus, error: Option<&str>) {
        if let Some((_, span)) = self.active_job_spans.remove(job_id) {
            if let Some(job) = self.jobs.get(job_id) {
                span.record(
                    "elapsed_ms",
                    job.submitted_at.elapsed().as_secs_f64() * 1000.0,
                );
            }
            match status {
                proto::AnalysisJobStatus::Succeeded => {
                    span.record("status", "succeeded");
                    span.record("otel.status_code", "OK");
                }
                _ => {
                    span.record("status", "failed");
                    span.record("otel.status_code", "ERROR");
                    if let Some(error) = error {
                        span.record("otel.status_description", error);
                    }
                }
            }
            // The owner is dropped here; any in-flight callback's short-lived
            // clone closes on return. No retained JobState/TaskState owns it.
        }
    }

    /// Called only when transitioning a task to terminal status, under its task
    /// guard, so replayed/concurrent reports cannot release an assignment twice.
    fn release_assignment(&self, worker_id: Option<WorkerId>) {
        let Some(worker_id) = worker_id else { return };
        let mut loads = self.worker_loads.lock().expect("worker load lock poisoned");
        if let Some(count) = loads.get_mut(&worker_id) {
            *count -= 1;
            if *count == 0 {
                loads.remove(&worker_id);
            }
        }
    }

    #[must_use]
    pub fn get_job(&self, job_id: &str) -> Option<JobState> {
        self.jobs.get(job_id).map(|entry| entry.clone())
    }

    #[must_use]
    pub fn task_summaries(&self, job: &JobState) -> Vec<proto::AnalysisTaskSummary> {
        job.task_ids
            .iter()
            .filter_map(|task_id| self.tasks.get(task_id).map(|entry| task_summary(&entry)))
            .collect()
    }

    #[must_use]
    pub fn pending_messages(&self, worker_id: WorkerId) -> Vec<proto::CoordinatorToWorker> {
        self.pending_messages
            .get(&worker_id)
            .map(|messages| messages.iter().cloned().collect())
            .unwrap_or_default()
    }
}

impl Default for AnalysisJobManager {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::validation::{source_path, validate_supported_plan};
    use super::*;
    use crate::cluster::WorkerStatus;
    use crate::storage::{FileSystem, blocks::BlockInfo};
    use quark_plan::{
        AggregateExpr, AggregateFunction, CsvOptions, DataType, Field, JobPlan, LogicalPlan,
        OutputFormat, PhysicalTaskKind, Schema, Sink, col, decode_physical_task_plan, lit,
    };

    fn schema() -> Schema {
        Schema::new([
            Field::new("path", DataType::Utf8, false),
            Field::new("status", DataType::Int64, false),
        ])
        .unwrap()
    }

    pub(super) fn job_plan(input: LogicalPlan) -> JobPlan {
        JobPlan {
            input,
            input_schema: schema(),
            sink: Sink::Save {
                path: "/out".to_string(),
                format: OutputFormat::JsonLines,
            },
        }
    }

    fn command(task_id: &str) -> proto::ExecuteTaskCommand {
        proto::ExecuteTaskCommand {
            task_id: task_id.to_string(),
            job_id: "job".to_string(),
            execution_plan: Vec::new(),
            partition_index: 0,
            partition_path: "block".to_string(),
            trace_context: HashMap::new(),
        }
    }

    pub(super) async fn fixture_with_file(
        block_count: usize,
    ) -> (FsManager, BlockManager, Registry, String) {
        let fs = FsManager::new(FileSystem::default(), Option::<&str>::None).await;
        fs.create_directory("/events").await.unwrap();
        let file_id = fs.create_file("/events/requests.csv").await.unwrap();

        let cluster = Registry::new();
        let (worker_id, _) = cluster.insert_worker("127.0.0.1:50051".to_string());
        let worker_id = WorkerId(worker_id);
        cluster.workers.get_mut(&worker_id).unwrap().status = WorkerStatus::Live;

        let blocks = BlockManager::new();
        let block_ids = (0..block_count)
            .map(|_| {
                blocks.allocate_block(BlockInfo {
                    locations: vec![worker_id],
                    size: 16,
                    replication_factor: None,
                })
            })
            .collect();
        fs.allocate_blocks(file_id, block_ids).await.unwrap();

        (fs, blocks, cluster, "/events/requests.csv".to_string())
    }

    pub(super) fn empty_task_result(task_id: String) -> proto::TaskResult {
        proto::TaskResult {
            metrics: None,
            task_id,
            result_data: Vec::new(),
            result_size_bytes: 0,
            shuffle_artifacts: Vec::new(),
        }
    }

    async fn aggregate_fixture(
        block_count: usize,
        global: bool,
    ) -> (AnalysisJobManager, JobState, Vec<proto::ExecuteTaskCommand>) {
        let (fs, blocks, cluster, source_path) = fixture_with_file(block_count).await;
        let manager = AnalysisJobManager::new();
        let state = manager
            .submit_job(
                Vec::new(),
                job_plan(LogicalPlan::Aggregate {
                    input: Box::new(LogicalPlan::Lines {
                        input: Box::new(LogicalPlan::TextFile { path: source_path }),
                    }),
                    group_exprs: if global { vec![] } else { vec![col("line")] },
                    aggr_exprs: vec![quark_plan::count().alias("count")],
                }),
                &fs,
                &blocks,
                &cluster,
            )
            .await;
        assert_ne!(state.status, proto::AnalysisJobStatus::Failed);
        let commands = execute_commands(&manager.pending_messages(WorkerId(0)));
        (manager, state, commands)
    }

    pub(super) fn partial_result(
        command: &proto::ExecuteTaskCommand,
        partitions: &[u32],
    ) -> proto::TaskResult {
        let plan = decode_physical_task_plan(&command.execution_plan).unwrap();
        let PhysicalTaskKind::PartialAggregate { shuffle, .. } = plan.kind else {
            panic!("expected partial")
        };
        proto::TaskResult {
            metrics: None,
            task_id: command.task_id.clone(),
            result_data: vec![],
            result_size_bytes: 16 * partitions.len() as u64,
            shuffle_artifacts: partitions
                .iter()
                .map(|partition_index| proto::ShuffleArtifact {
                    stage_id: 0,
                    partition_index: *partition_index,
                    path: format!(
                        "{}/partition-{partition_index}/part-{}.arrow",
                        shuffle.base_path, command.task_id
                    ),
                    size_bytes: 16,
                    format: quark_plan::BATCH_SHUFFLE_FORMAT.into(),
                    row_count: 1,
                    inline_data: Vec::new(),
                })
                .collect(),
        }
    }

    #[tokio::test]
    async fn reducers_wait_for_all_producers_and_receive_exact_sparse_inputs() {
        let (manager, state, commands) = aggregate_fixture(2, false).await;
        manager
            .handle_task_result(partial_result(&commands[0], &[0, 2]))
            .await;
        assert_eq!(
            execute_commands(&manager.pending_messages(WorkerId(0))).len(),
            2
        );
        manager
            .handle_task_result(partial_result(&commands[1], &[0, 1]))
            .await;
        let final_commands = execute_commands(&manager.pending_messages(WorkerId(0)));
        assert_eq!(final_commands.len(), 6);
        for command in &final_commands[2..] {
            let plan = decode_physical_task_plan(&command.execution_plan).unwrap();
            let PhysicalTaskKind::FinalAggregate { inputs, .. } = plan.kind else {
                panic!("expected final")
            };
            let expected = match command.partition_index {
                0 => 2,
                1 | 2 => 1,
                _ => 0,
            };
            assert_eq!(inputs.len(), expected);
            let expected_paths: std::collections::BTreeSet<_> = commands
                .iter()
                .enumerate()
                .filter(|(index, _)| match command.partition_index {
                    0 => true,
                    1 => *index == 1,
                    2 => *index == 0,
                    _ => false,
                })
                .map(|(_, producer)| {
                    partial_result(producer, &[command.partition_index]).shuffle_artifacts[0]
                        .path
                        .clone()
                })
                .collect();
            assert_eq!(
                inputs
                    .iter()
                    .map(|input| input.path.clone())
                    .collect::<std::collections::BTreeSet<_>>(),
                expected_paths
            );
            assert!(
                inputs
                    .iter()
                    .all(|input| input.partition_index == command.partition_index
                        && input.format == "arrow-ipc"
                        && input.row_count == 1)
            );
        }
        // Duplicate reports must not replace accepted artifacts or redispatch finals.
        manager
            .handle_task_result(empty_task_result(commands[0].task_id.clone()))
            .await;
        assert_eq!(
            manager
                .tasks
                .get(&commands[0].task_id)
                .unwrap()
                .shuffle_artifacts
                .len(),
            2
        );
        assert_eq!(
            manager.get_job(&state.job_id).unwrap().status,
            proto::AnalysisJobStatus::Running
        );
    }

    #[tokio::test]
    async fn task_metrics_ignore_replays_and_count_only_redispatches() {
        let (manager, state, commands) = aggregate_fixture(1, true).await;
        let mut result = partial_result(&commands[0], &[0]);
        result.metrics = Some(proto::TaskMetrics {
            scan_rows: 15,
            execution_time_us: 100,
            ..Default::default()
        });
        manager.handle_task_result(result.clone()).await;
        result.metrics.as_mut().unwrap().scan_rows = 999;
        manager.handle_task_result(result).await;

        let mut summaries = manager.task_summaries(&state);
        let metrics = state.query_metrics(&summaries);
        assert_eq!(metrics.retries, 0);
        assert_eq!(metrics.totals.unwrap().scan_rows, 15);
        assert_eq!(metrics.workers.len(), 1);
        assert_eq!(metrics.workers[0].completed_tasks, 1);
        assert_eq!(metrics.workers[0].totals, metrics.totals);

        // Model a future scheduler redispatching one logical task twice.
        summaries[0].attempts = 3;
        let retried = state.query_metrics(&summaries);
        assert_eq!(retried.retries, 2);
        assert_eq!(retried.totals, metrics.totals);
    }

    #[tokio::test]
    async fn terminal_aggregate_reports_cannot_reopen_tasks_or_jobs() {
        let (manager, state, commands) = aggregate_fixture(1, true).await;
        manager
            .handle_task_result(partial_result(&commands[0], &[0]))
            .await;
        let all = execute_commands(&manager.pending_messages(WorkerId(0)));
        manager
            .handle_task_result(empty_task_result(all[1].task_id.clone()))
            .await;
        for command in &all {
            for status in [
                proto::task_status_update::Status::Started,
                proto::task_status_update::Status::Running,
                proto::task_status_update::Status::Failed,
            ] {
                manager
                    .handle_task_status(proto::TaskStatusUpdate {
                        task_id: command.task_id.clone(),
                        status: status as i32,
                        error: Some("late report".into()),
                    })
                    .await;
            }
            manager
                .handle_task_result(empty_task_result(command.task_id.clone()))
                .await;
            assert_eq!(
                manager.tasks.get(&command.task_id).unwrap().status,
                proto::AnalysisTaskStatus::Succeeded
            );
        }
        assert_eq!(
            manager.get_job(&state.job_id).unwrap().status,
            proto::AnalysisJobStatus::Succeeded
        );
        assert!(manager.worker_loads.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn aggregate_metadata_and_engine_mismatches_fail_even_without_artifacts() {
        for case in 0..6 {
            let (manager, state, commands) = aggregate_fixture(1, false).await;
            {
                let mut task = manager.tasks.get_mut(&commands[0].task_id).unwrap();
                match case {
                    0 => task.command.job_id = "foreign".into(),
                    1 => task.command.partition_index += 1,
                    2 => task.command.partition_path = "foreign".into(),
                    _ => {
                        let json = String::from_utf8(task.command.execution_plan.clone()).unwrap();
                        task.command.execution_plan = match case {
                            3 => json
                                .replace("\"engine\":\"batch\"", "\"engine\":\"row\"")
                                .into_bytes(),
                            4 => {
                                let mut plan =
                                    decode_physical_task_plan(&task.command.execution_plan)
                                        .unwrap();
                                plan.stage_id = 9;
                                quark_plan::encode_physical_task_plan(&plan).unwrap()
                            }
                            _ => json.replace("\"version\":3", "\"version\":2").into_bytes(),
                        };
                    }
                }
            }
            manager
                .handle_task_result(empty_task_result(commands[0].task_id.clone()))
                .await;
            assert_eq!(
                manager.get_job(&state.job_id).unwrap().status,
                proto::AnalysisJobStatus::Failed
            );
            assert_eq!(
                execute_commands(&manager.pending_messages(WorkerId(0))).len(),
                1
            );
            assert!(manager.worker_loads.lock().unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn aggregate_watchdog_failure_cancels_pending_reducers() {
        let (manager, state, commands) = aggregate_fixture(2, false).await;
        manager
            .tasks
            .get_mut(&commands[0].task_id)
            .unwrap()
            .started_at = Some(Instant::now() - Duration::from_secs(10));
        manager.sweep_stale_tasks(Duration::from_secs(1)).await;
        for command in commands {
            manager
                .handle_task_result(partial_result(&command, &[0]))
                .await;
        }
        assert_eq!(
            manager.get_job(&state.job_id).unwrap().status,
            proto::AnalysisJobStatus::Failed
        );
        assert!(
            state.stages[1].task_ids.iter().all(
                |id| manager.tasks.get(id).unwrap().status == proto::AnalysisTaskStatus::Failed
            )
        );
        assert_eq!(
            execute_commands(&manager.pending_messages(WorkerId(0))).len(),
            2
        );
        assert!(manager.worker_loads.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn invalid_artifact_reports_fail_job_and_never_dispatch_finals() {
        for case in 0..8 {
            let (manager, state, commands) = aggregate_fixture(2, false).await;
            let mut result = partial_result(&commands[0], &[0]);
            match case {
                0 => result.shuffle_artifacts[0].format = "rkyv".into(),
                1 => result.shuffle_artifacts[0].stage_id = 1,
                2 => result.shuffle_artifacts[0].partition_index = DEFAULT_SHUFFLE_PARTITIONS,
                3 => result.shuffle_artifacts[0].path = "/foreign/artifact.arrow".into(),
                4 => result.shuffle_artifacts[0].row_count = 0,
                5 => result.shuffle_artifacts[0].size_bytes = 0,
                6 => result.shuffle_artifacts[0].inline_data = vec![1, 2, 3],
                _ => result
                    .shuffle_artifacts
                    .push(result.shuffle_artifacts[0].clone()),
            }
            manager.handle_task_result(result).await;
            manager
                .handle_task_result(partial_result(&commands[1], &[0]))
                .await;
            let job = manager.get_job(&state.job_id).unwrap();
            assert_eq!(job.status, proto::AnalysisJobStatus::Failed);
            assert!(job.error.is_some());
            assert_eq!(
                execute_commands(&manager.pending_messages(WorkerId(0))).len(),
                2
            );
            assert!(manager.worker_loads.lock().unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn inline_shuffle_payloads_propagate_to_final_aggregate_inputs() {
        let (manager, _state, commands) = aggregate_fixture(2, true).await;
        let payload0 = vec![1u8, 2, 3, 4, 5];
        let payload1 = vec![9u8, 8, 7];

        let mut res0 = partial_result(&commands[0], &[0]);
        res0.shuffle_artifacts[0].size_bytes = payload0.len() as u64;
        res0.shuffle_artifacts[0].inline_data = payload0.clone();
        manager.handle_task_result(res0).await;

        let mut res1 = partial_result(&commands[1], &[0]);
        res1.shuffle_artifacts[0].size_bytes = payload1.len() as u64;
        res1.shuffle_artifacts[0].inline_data = payload1.clone();
        manager.handle_task_result(res1).await;

        let all = execute_commands(&manager.pending_messages(WorkerId(0)));
        assert_eq!(all.len(), 3);
        let final_plan = decode_physical_task_plan(&all[2].execution_plan).unwrap();
        let PhysicalTaskKind::FinalAggregate { inputs, .. } = final_plan.kind else {
            panic!("expected final")
        };
        assert_eq!(inputs.len(), 2);
        let mut inline_payloads: Vec<_> = inputs
            .into_iter()
            .map(|input| input.inline_data.expect("inline data must be preserved"))
            .collect();
        inline_payloads.sort();
        let mut expected = vec![payload0, payload1];
        expected.sort();
        assert_eq!(inline_payloads, expected);
    }

    #[tokio::test]
    async fn invalid_final_plans_and_topology_fail_before_dispatch() {
        for case in 0..7 {
            let (manager, state, commands) = aggregate_fixture(1, false).await;
            let final_id = &state.stages[1].task_ids[0];
            {
                let mut task = manager.tasks.get_mut(final_id).unwrap();
                match case {
                    0 => task.command.execution_plan = b"invalid".to_vec(),
                    1 | 2 => {
                        task.partition_index = if case == 1 { 1 } else { 9 };
                        task.command.partition_index = task.partition_index;
                    }
                    3 => {
                        let mut plan =
                            decode_physical_task_plan(&task.command.execution_plan).unwrap();
                        let PhysicalTaskKind::FinalAggregate { aggr_exprs, .. } = &mut plan.kind
                        else {
                            panic!("expected final")
                        };
                        aggr_exprs[0].alias = Some("different".into());
                        task.command.execution_plan =
                            quark_plan::encode_physical_task_plan(&plan).unwrap();
                    }
                    4 => task.command.job_id = "foreign".into(),
                    5 => {
                        let json = String::from_utf8(task.command.execution_plan.clone()).unwrap();
                        task.command.execution_plan = json
                            .replace("\"engine\":\"batch\"", "\"engine\":\"row\"")
                            .into_bytes();
                    }
                    _ => {
                        let mut plan =
                            decode_physical_task_plan(&task.command.execution_plan).unwrap();
                        plan.task_id = "foreign".into();
                        task.command.execution_plan =
                            quark_plan::encode_physical_task_plan(&plan).unwrap();
                    }
                }
            }
            manager
                .handle_task_result(partial_result(&commands[0], &[0]))
                .await;
            assert_eq!(
                manager.get_job(&state.job_id).unwrap().status,
                proto::AnalysisJobStatus::Failed
            );
            assert_eq!(
                execute_commands(&manager.pending_messages(WorkerId(0))).len(),
                1
            );
            assert!(manager.worker_loads.lock().unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn shuffle_directories_match_global_and_grouped_topology() {
        for global in [true, false] {
            let (fs, blocks, cluster, source_path) = fixture_with_file(0).await;
            let manager = AnalysisJobManager::new();
            let state = manager
                .submit_job(
                    Vec::new(),
                    job_plan(LogicalPlan::Aggregate {
                        input: Box::new(LogicalPlan::Lines {
                            input: Box::new(LogicalPlan::TextFile { path: source_path }),
                        }),
                        group_exprs: if global { vec![] } else { vec![col("line")] },
                        aggr_exprs: vec![quark_plan::count().alias("count")],
                    }),
                    &fs,
                    &blocks,
                    &cluster,
                )
                .await;
            assert_ne!(state.status, proto::AnalysisJobStatus::Failed);
            let directories = fs
                .list_directory(&format!(
                    "/_quark/analysis/{}/shuffle/stage-0",
                    state.job_id
                ))
                .await
                .unwrap();
            assert_eq!(directories.len(), state.stages[1].task_ids.len());
        }
    }

    #[tokio::test]
    async fn global_topology_has_one_destination_even_without_source_blocks() {
        for block_count in [0, 2] {
            let (manager, state, commands) = aggregate_fixture(block_count, true).await;
            assert_eq!(state.stages[1].task_ids.len(), 1);
            for command in commands.iter().take(block_count) {
                let plan = decode_physical_task_plan(&command.execution_plan).unwrap();
                let PhysicalTaskKind::PartialAggregate { shuffle, .. } = plan.kind else {
                    panic!("expected partial")
                };
                assert_eq!(shuffle.partition_count, 1);
                manager
                    .handle_task_result(partial_result(command, &[0]))
                    .await;
            }
            let all = execute_commands(&manager.pending_messages(WorkerId(0)));
            assert_eq!(all.len(), block_count + 1);
            assert_eq!(all.last().unwrap().partition_index, 0);
        }
    }

    #[tokio::test]
    async fn failed_partial_cancels_aggregate_job_and_stale_success_is_ignored() {
        let (manager, state, commands) = aggregate_fixture(2, false).await;
        manager
            .handle_task_status(proto::TaskStatusUpdate {
                task_id: commands[0].task_id.clone(),
                status: proto::task_status_update::Status::Failed as i32,
                error: Some("compute failed".into()),
            })
            .await;
        for command in &commands {
            manager
                .handle_task_result(partial_result(command, &[0]))
                .await;
        }
        let job = manager.get_job(&state.job_id).unwrap();
        assert_eq!(job.status, proto::AnalysisJobStatus::Failed);
        assert!(
            state.task_ids.iter().all(
                |id| manager.tasks.get(id).unwrap().status == proto::AnalysisTaskStatus::Failed
            )
        );
        assert_eq!(
            execute_commands(&manager.pending_messages(WorkerId(0))).len(),
            2
        );
        assert!(
            manager
                .pending_messages(WorkerId(0))
                .iter()
                .any(|message| matches!(
                    message.message,
                    Some(proto::coordinator_to_worker::Message::TaskCancelled(_))
                ))
        );
    }

    #[tokio::test]
    async fn mismatched_producer_partition_count_fails_final_preparation() {
        let (manager, state, commands) = aggregate_fixture(1, false).await;
        let mut plan = decode_physical_task_plan(&commands[0].execution_plan).unwrap();
        let PhysicalTaskKind::PartialAggregate { shuffle, .. } = &mut plan.kind else {
            panic!("expected partial")
        };
        shuffle.partition_count += 1;
        manager
            .tasks
            .get_mut(&commands[0].task_id)
            .unwrap()
            .command
            .execution_plan = quark_plan::encode_physical_task_plan(&plan).unwrap();
        manager
            .handle_task_result(empty_task_result(commands[0].task_id.clone()))
            .await;
        let job = manager.get_job(&state.job_id).unwrap();
        assert_eq!(job.status, proto::AnalysisJobStatus::Failed);
        assert!(job.error.unwrap().contains("partition counts differ"));
        assert_eq!(
            execute_commands(&manager.pending_messages(WorkerId(0))).len(),
            1
        );
    }

    #[tokio::test]
    async fn submit_job_registers_job_before_flushing_task_commands() {
        let (fs, blocks, cluster, source_path) = fixture_with_file(1).await;
        let manager = AnalysisJobManager::new();
        let worker_id = WorkerId(0);
        let (sender, mut receiver) = mpsc::channel(1);
        manager.register_worker_stream(worker_id, sender).await;

        let state = manager
            .submit_job(
                vec![1, 2, 3],
                job_plan(LogicalPlan::Lines {
                    input: Box::new(LogicalPlan::TextFile { path: source_path }),
                }),
                &fs,
                &blocks,
                &cluster,
            )
            .await;

        let message = receiver.recv().await.unwrap().unwrap();
        let Some(proto::coordinator_to_worker::Message::ExecuteTask(command)) = message.message
        else {
            panic!("expected execute task command");
        };
        manager
            .handle_task_result(empty_task_result(command.task_id))
            .await;

        assert_eq!(
            manager.get_job(&state.job_id).unwrap().status,
            proto::AnalysisJobStatus::Succeeded
        );
    }

    #[tokio::test]
    async fn non_aggregate_job_queues_scan_write_physical_task() {
        let (fs, blocks, cluster, source_path) = fixture_with_file(1).await;
        let manager = AnalysisJobManager::new();
        let worker_id = WorkerId(0);

        let state = manager
            .submit_job(
                vec![1, 2, 3],
                job_plan(LogicalPlan::Lines {
                    input: Box::new(LogicalPlan::TextFile { path: source_path }),
                }),
                &fs,
                &blocks,
                &cluster,
            )
            .await;

        let commands = execute_commands(&manager.pending_messages(worker_id));
        assert_eq!(commands.len(), 1);
        let physical_plan = decode_physical_task_plan(&commands[0].execution_plan).unwrap();
        assert_eq!(physical_plan.stage_id, 0);
        assert!(matches!(
            physical_plan.kind,
            PhysicalTaskKind::ScanWrite { .. }
        ));
        let stored_state = manager.get_job(&state.job_id).unwrap();
        assert_eq!(stored_state.stages.len(), 1);
        assert!(stored_state.stages[0].queued);
    }

    #[tokio::test]
    async fn aggregate_job_queues_final_stage_after_partial_success() {
        let (fs, blocks, cluster, source_path) = fixture_with_file(1).await;
        let manager = AnalysisJobManager::new();
        let worker_id = WorkerId(0);

        let state = manager
            .submit_job(
                Vec::new(),
                job_plan(LogicalPlan::Aggregate {
                    input: Box::new(LogicalPlan::Project {
                        input: Box::new(LogicalPlan::Lines {
                            input: Box::new(LogicalPlan::TextFile { path: source_path }),
                        }),
                        exprs: vec![col("line").alias("renamed_path")],
                    }),
                    group_exprs: vec![col("renamed_path")],
                    aggr_exprs: vec![quark_plan::count().alias("requests")],
                }),
                &fs,
                &blocks,
                &cluster,
            )
            .await;

        assert_eq!(state.stages.len(), 2);
        assert_eq!(state.stages[1].depends_on, vec![0]);

        let initial_commands = execute_commands(&manager.pending_messages(worker_id));
        assert_eq!(initial_commands.len(), 1);
        let partial_plan = decode_physical_task_plan(&initial_commands[0].execution_plan).unwrap();
        assert!(matches!(
            partial_plan.kind,
            PhysicalTaskKind::PartialAggregate { .. }
        ));

        manager
            .handle_task_result(proto::TaskResult {
                metrics: None,
                task_id: initial_commands[0].task_id.clone(),
                result_data: Vec::new(),
                result_size_bytes: 16,
                shuffle_artifacts: vec![proto::ShuffleArtifact {
                    stage_id: 0,
                    partition_index: 0,
                    path: format!(
                        "/_quark/analysis/{}/shuffle/stage-0/partition-0/part-{}.arrow",
                        state.job_id, initial_commands[0].task_id
                    ),
                    size_bytes: 16,
                    format: "arrow-ipc".into(),
                    row_count: 1,
                    inline_data: Vec::new(),
                }],
            })
            .await;
        let pending_commands = execute_commands(&manager.pending_messages(worker_id));
        // 1 initial command + DEFAULT_SHUFFLE_PARTITIONS * 1 shuffle commands
        assert_eq!(
            pending_commands.len(),
            1 + DEFAULT_SHUFFLE_PARTITIONS as usize
        );
        let final_plan = decode_physical_task_plan(&pending_commands[1].execution_plan).unwrap();
        assert_eq!(final_plan.stage_id, 1);
        let PhysicalTaskKind::FinalAggregate {
            aggregate_input_schema,
            ..
        } = final_plan.kind
        else {
            panic!("expected Final task");
        };
        assert_eq!(
            aggregate_input_schema,
            quark_plan::Schema::new([quark_plan::Field::new(
                "renamed_path",
                quark_plan::DataType::Utf8,
                true
            ),])
            .unwrap()
        );
    }

    #[tokio::test]
    async fn multi_block_job_plans_a_chained_task_per_block() {
        let (fs, blocks, cluster, source_path) = fixture_with_file(3).await;
        let manager = AnalysisJobManager::new();
        let worker_id = WorkerId(0);

        let state = manager
            .submit_job(
                Vec::new(),
                job_plan(LogicalPlan::Lines {
                    input: Box::new(LogicalPlan::TextFile { path: source_path }),
                }),
                &fs,
                &blocks,
                &cluster,
            )
            .await;

        assert_eq!(state.status, proto::AnalysisJobStatus::Pending);
        let commands = execute_commands(&manager.pending_messages(worker_id));
        assert_eq!(commands.len(), 3);
        for command in &commands {
            let physical_plan = decode_physical_task_plan(&command.execution_plan).unwrap();
            let PhysicalTaskKind::ScanWrite { source, .. } = &physical_plan.kind else {
                panic!("expected scan write task");
            };
            assert_eq!(source.partition_index, command.partition_index);
            assert_eq!(source.is_last_block, command.partition_index == 2);
        }
    }

    #[tokio::test]
    async fn succeeded_partition_does_not_send_head_context() {
        let (fs, blocks, cluster, source_path) = fixture_with_file(2).await;
        let manager = AnalysisJobManager::new();
        let worker_id = WorkerId(0);
        let (sender, mut receiver) = mpsc::channel(4);
        manager.register_worker_stream(worker_id, sender).await;

        let state = manager
            .submit_job(
                Vec::new(),
                job_plan(LogicalPlan::Lines {
                    input: Box::new(LogicalPlan::TextFile { path: source_path }),
                }),
                &fs,
                &blocks,
                &cluster,
            )
            .await;

        assert_eq!(state.stages[0].task_ids.len(), 2);
        let predecessor_id = state.stages[0].task_ids[0].clone();

        // Drain the two execute-task commands from the stream.
        for _ in 0..2 {
            let message = receiver.recv().await.unwrap().unwrap();
            assert!(matches!(
                message.message,
                Some(proto::coordinator_to_worker::Message::ExecuteTask(_))
            ));
        }

        manager
            .handle_task_result(proto::TaskResult {
                metrics: None,
                task_id: predecessor_id,
                result_data: Vec::new(),
                result_size_bytes: 9,
                shuffle_artifacts: Vec::new(),
            })
            .await;

        assert!(
            receiver.try_recv().is_err(),
            "partition completion must not send a head context"
        );
    }

    #[tokio::test]
    async fn independent_partition_commands_survive_disconnected_worker() {
        let (fs, blocks, cluster, source_path) = fixture_with_file(2).await;
        let manager = AnalysisJobManager::new();
        let worker_id = WorkerId(0);

        // No stream registered: independent commands must be
        // buffered durably, not silently dropped.
        let state = manager
            .submit_job(
                Vec::new(),
                job_plan(LogicalPlan::Lines {
                    input: Box::new(LogicalPlan::TextFile { path: source_path }),
                }),
                &fs,
                &blocks,
                &cluster,
            )
            .await;

        let predecessor_id = state.stages[0].task_ids[0].clone();
        assert_eq!(manager.pending_messages(worker_id).len(), 2);

        manager
            .handle_task_result(proto::TaskResult {
                metrics: None,
                task_id: predecessor_id,
                result_data: Vec::new(),
                result_size_bytes: 9,
                shuffle_artifacts: Vec::new(),
            })
            .await;

        // Completion creates no additional predecessor protocol messages.
        let pending = manager.pending_messages(worker_id);
        assert_eq!(pending.len(), 2);

        // When the worker connects, both partition commands flush.
        let (sender, mut receiver) = mpsc::channel(4);
        manager.register_worker_stream(worker_id, sender).await;
        let mut saw_execute = false;
        for _ in 0..2 {
            let message = receiver.recv().await.unwrap().unwrap();
            match message.message {
                Some(proto::coordinator_to_worker::Message::ExecuteTask(_)) => saw_execute = true,
                other => panic!("unexpected message: {other:?}"),
            }
        }
        assert!(saw_execute, "successor ExecuteTask must be delivered");
        assert_eq!(manager.pending_messages(worker_id).len(), 0);
    }

    #[tokio::test]
    async fn failed_stage_zero_task_cancels_chained_successors() {
        let (fs, blocks, cluster, source_path) = fixture_with_file(3).await;
        let manager = AnalysisJobManager::new();
        let worker_id = WorkerId(0);
        let (sender, mut receiver) = mpsc::channel(8);
        manager.register_worker_stream(worker_id, sender).await;

        let state = manager
            .submit_job(
                Vec::new(),
                job_plan(LogicalPlan::Lines {
                    input: Box::new(LogicalPlan::TextFile { path: source_path }),
                }),
                &fs,
                &blocks,
                &cluster,
            )
            .await;

        for _ in 0..3 {
            let _ = receiver.recv().await.unwrap().unwrap();
        }
        let failed_task = state.stages[0].task_ids[0].clone();
        let successors = &state.stages[0].task_ids[1..];

        manager
            .handle_task_status(proto::TaskStatusUpdate {
                task_id: failed_task,
                status: proto::task_status_update::Status::Failed as i32,
                error: Some("boom".to_string()),
            })
            .await;

        let mut cancellations = Vec::new();
        while let Ok(message) = receiver.try_recv() {
            if let Some(proto::coordinator_to_worker::Message::TaskCancelled(command)) =
                message.unwrap().message
            {
                cancellations.push(command.task_id);
            }
        }
        // Cancellations target distinct tasks; their order on the wire is
        // arbitrary, so compare as a set.
        cancellations.sort();
        let mut expected = successors.to_vec();
        expected.sort();
        assert_eq!(cancellations, expected);

        let job = manager.get_job(&state.job_id).unwrap();
        assert_eq!(job.status, proto::AnalysisJobStatus::Failed);
        for task_id in successors {
            let task = manager.tasks.get(task_id).unwrap();
            assert_eq!(task.status, proto::AnalysisTaskStatus::Failed);
        }
    }

    #[tokio::test]
    async fn last_block_task_does_not_push_head_context() {
        let (fs, blocks, cluster, source_path) = fixture_with_file(1).await;
        let manager = AnalysisJobManager::new();
        let worker_id = WorkerId(0);
        let (sender, mut receiver) = mpsc::channel(1);
        manager.register_worker_stream(worker_id, sender).await;

        let state = manager
            .submit_job(
                Vec::new(),
                job_plan(LogicalPlan::Lines {
                    input: Box::new(LogicalPlan::TextFile { path: source_path }),
                }),
                &fs,
                &blocks,
                &cluster,
            )
            .await;

        let message = receiver.recv().await.unwrap().unwrap();
        let Some(proto::coordinator_to_worker::Message::ExecuteTask(command)) = message.message
        else {
            panic!("expected execute task command");
        };
        manager
            .handle_task_result(empty_task_result(command.task_id))
            .await;

        assert!(receiver.try_recv().is_err(), "no head context expected");
        assert_eq!(
            manager.get_job(&state.job_id).unwrap().status,
            proto::AnalysisJobStatus::Succeeded
        );
    }

    #[tokio::test]
    async fn failed_worker_send_requeues_failed_and_remaining_commands() {
        let manager = AnalysisJobManager::new();
        let worker_id = WorkerId(7);
        for task_id in ["task-0", "task-1", "task-2"] {
            manager.queue_command(worker_id, command(task_id)).await;
        }

        let (sender, receiver) = mpsc::channel(1);
        drop(receiver);
        manager.register_worker_stream(worker_id, sender).await;

        let pending_task_ids: Vec<_> = execute_commands(&manager.pending_messages(worker_id))
            .into_iter()
            .map(|command| command.task_id)
            .collect();
        assert_eq!(pending_task_ids, ["task-0", "task-1", "task-2"]);
    }

    /// Extracts `ExecuteTaskCommand`s from the unified pending-message queue.
    fn execute_commands(messages: &[proto::CoordinatorToWorker]) -> Vec<proto::ExecuteTaskCommand> {
        messages
            .iter()
            .filter_map(|message| match &message.message {
                Some(proto::coordinator_to_worker::Message::ExecuteTask(command)) => {
                    Some(command.clone())
                }
                _ => None,
            })
            .collect()
    }

    fn task_state(
        task_id: &str,
        job_id: &str,
        worker_id: WorkerId,
        status: proto::AnalysisTaskStatus,
        queued: bool,
        started_at: Option<Instant>,
    ) -> TaskState {
        TaskState {
            job_id: job_id.to_string(),
            task_id: task_id.to_string(),
            stage_id: 0,
            kind: TaskKind::ScanWrite,
            partition_index: 0,
            partition_path: "block".to_string(),
            status,
            assigned_worker: Some(worker_id),
            queued,
            command: command(task_id),
            shuffle_artifacts: Vec::new(),
            started_at,
            error: None,
            result_size_bytes: 0,
            metrics: None,
            attempts: 0,
        }
    }

    #[tokio::test]
    async fn watchdog_fails_task_whose_worker_has_no_stream() {
        let manager = AnalysisJobManager::new();
        let worker_id = WorkerId(0);
        let timeout = Duration::from_secs(1);
        let stale = Instant::now() - timeout - Duration::from_secs(1);
        manager.tasks.insert(
            "stale-task".to_string(),
            task_state(
                "stale-task",
                "job",
                worker_id,
                proto::AnalysisTaskStatus::Pending,
                true,
                Some(stale),
            ),
        );
        manager.tasks.insert(
            "fresh-task".to_string(),
            task_state(
                "fresh-task",
                "other-job",
                worker_id,
                proto::AnalysisTaskStatus::Running,
                true,
                Some(Instant::now()),
            ),
        );

        // No command stream registered for the worker: the stale task must be
        // failed so its terminal report gap cannot strand the job forever.
        manager.sweep_stale_tasks(timeout).await;

        let stale_task = manager.tasks.get("stale-task").unwrap();
        assert_eq!(stale_task.status, proto::AnalysisTaskStatus::Failed);
        assert!(
            stale_task
                .error
                .as_deref()
                .unwrap_or_default()
                .contains("timed out")
        );
        let fresh_task = manager.tasks.get("fresh-task").unwrap();
        assert_eq!(fresh_task.status, proto::AnalysisTaskStatus::Running);
    }

    #[tokio::test]
    async fn watchdog_skips_task_with_live_worker_stream() {
        let manager = AnalysisJobManager::new();
        let worker_id = WorkerId(0);
        let (sender, _receiver) = mpsc::channel(1);
        manager.command_senders.insert(worker_id, sender);

        let timeout = Duration::from_secs(1);
        let stale = Instant::now() - timeout - Duration::from_secs(1);
        manager.tasks.insert(
            "old-task".to_string(),
            task_state(
                "old-task",
                "job",
                worker_id,
                proto::AnalysisTaskStatus::Running,
                true,
                Some(stale),
            ),
        );

        // A live stream means the worker may legitimately be slow (e.g. a
        // chained successor waiting on its predecessor); do not fail it.
        manager.sweep_stale_tasks(timeout).await;

        let task = manager.tasks.get("old-task").unwrap();
        assert_eq!(task.status, proto::AnalysisTaskStatus::Running);
    }

    #[test]
    fn validation_accepts_csv_source_without_embedded_newlines() {
        let plan = job_plan(LogicalPlan::Csv {
            path: "/events/requests.csv".to_string(),
            schema: schema(),
            options: CsvOptions::default(),
        });

        validate_supported_plan(&plan).unwrap();
        assert_eq!(source_path(&plan.input).unwrap(), "/events/requests.csv");
    }

    #[test]
    fn validation_accepts_json_lines_source() {
        let plan = job_plan(LogicalPlan::JsonLines {
            path: "/events/requests.jsonl".to_string(),
            schema: schema(),
        });

        validate_supported_plan(&plan).unwrap();
        assert_eq!(source_path(&plan.input).unwrap(), "/events/requests.jsonl");
    }

    #[test]
    fn validation_accepts_structured_source_under_relational_nodes() {
        let plan = job_plan(LogicalPlan::Project {
            input: Box::new(LogicalPlan::Filter {
                input: Box::new(LogicalPlan::Csv {
                    path: "/events/requests.csv".to_string(),
                    schema: schema(),
                    options: CsvOptions::default(),
                }),
                predicate: col("status").gt_eq(lit(500_i64)),
            }),
            exprs: vec![col("path")],
        });

        validate_supported_plan(&plan).unwrap();
        assert_eq!(source_path(&plan.input).unwrap(), "/events/requests.csv");
    }

    #[test]
    fn validation_rejects_unsupported_csv_options() {
        for options in [
            CsvOptions {
                has_embedded_newlines: true,
                ..Default::default()
            },
            CsvOptions {
                delimiter: b'\n',
                ..Default::default()
            },
            CsvOptions {
                delimiter: b'\r',
                ..Default::default()
            },
            CsvOptions {
                delimiter: b'"',
                ..Default::default()
            },
        ] {
            let plan = job_plan(LogicalPlan::Csv {
                path: "/input.csv".into(),
                schema: schema(),
                options,
            });
            assert!(validate_supported_plan(&plan).is_err());
        }
    }

    #[test]
    fn validation_accepts_supported_aggregate() {
        let plan = job_plan(LogicalPlan::Aggregate {
            input: Box::new(LogicalPlan::Lines {
                input: Box::new(LogicalPlan::TextFile {
                    path: "/events/lines".into(),
                }),
            }),
            group_exprs: vec![col("line")],
            aggr_exprs: Vec::new(),
        });

        validate_supported_plan(&plan).unwrap();
    }

    #[test]
    fn validation_rejects_median_aggregate() {
        let plan = job_plan(LogicalPlan::Aggregate {
            input: Box::new(LogicalPlan::Csv {
                path: "/events/requests.csv".to_string(),
                schema: schema(),
                options: CsvOptions::default(),
            }),
            group_exprs: vec![col("path")],
            aggr_exprs: vec![AggregateExpr {
                function: AggregateFunction::Median,
                args: vec![col("status")],
                alias: None,
            }],
        });

        let error = validate_supported_plan(&plan).unwrap_err().to_string();
        assert!(error.contains("Median aggregation is not supported"));
    }

    #[test]
    fn validation_rejects_lines_over_non_text_file() {
        let plan = job_plan(LogicalPlan::Lines {
            input: Box::new(LogicalPlan::Csv {
                path: "/events/requests.csv".to_string(),
                schema: schema(),
                options: CsvOptions::default(),
            }),
        });

        let error = validate_supported_plan(&plan).unwrap_err().to_string();
        assert!(error.contains("Lines must read directly from a TextFile source"));
    }

    #[test]
    fn validation_accepts_csv_output() {
        let plan = JobPlan {
            input: LogicalPlan::Lines {
                input: Box::new(LogicalPlan::TextFile {
                    path: "/events/lines".into(),
                }),
            },
            input_schema: schema(),
            sink: Sink::Save {
                path: "/out".to_string(),
                format: OutputFormat::Csv,
            },
        };

        validate_supported_plan(&plan).unwrap();
    }

    #[test]
    fn batch_aggregate_validation_checks_count_arguments_and_boolean_min_max() {
        let input = LogicalPlan::Lines {
            input: Box::new(LogicalPlan::TextFile {
                path: "/events/lines".into(),
            }),
        };
        for args in [vec![col("missing")], vec![col("line"), col("line")]] {
            let plan = job_plan(LogicalPlan::Aggregate {
                input: Box::new(input.clone()),
                group_exprs: vec![],
                aggr_exprs: vec![AggregateExpr {
                    function: AggregateFunction::Count,
                    args,
                    alias: Some("count".into()),
                }],
            });
            assert!(validate_supported_plan(&plan).is_err());
        }
        for function in [AggregateFunction::Min, AggregateFunction::Max] {
            let plan = job_plan(LogicalPlan::Aggregate {
                input: Box::new(input.clone()),
                group_exprs: vec![],
                aggr_exprs: vec![AggregateExpr {
                    function,
                    args: vec![col("line").eq(lit("a"))],
                    alias: Some("value".into()),
                }],
            });
            assert!(
                validate_supported_plan(&plan)
                    .unwrap_err()
                    .to_string()
                    .contains("Boolean MIN/MAX")
            );
        }
        for aggregate in [
            quark_plan::count().alias("count"),
            AggregateExpr {
                function: AggregateFunction::Count,
                args: vec![col("line")],
                alias: Some("count".into()),
            },
        ] {
            let plan = job_plan(LogicalPlan::Aggregate {
                input: Box::new(input.clone()),
                group_exprs: vec![],
                aggr_exprs: vec![aggregate],
            });
            validate_supported_plan(&plan).unwrap();
        }
    }

    #[test]
    fn sort_and_limit_validation_accepts_top_level_shapes_and_rejects_invalid_ones() {
        let scan = LogicalPlan::Lines {
            input: Box::new(LogicalPlan::TextFile {
                path: "/events/lines".into(),
            }),
        };
        let agg = LogicalPlan::Aggregate {
            input: Box::new(scan.clone()),
            group_exprs: vec![col("line")],
            aggr_exprs: vec![quark_plan::count().alias("count")],
        };

        // Valid shapes
        for logical in [
            LogicalPlan::Limit {
                input: Box::new(scan.clone()),
                limit: 5,
                offset: 2,
            },
            LogicalPlan::Limit {
                input: Box::new(LogicalPlan::Sort {
                    input: Box::new(scan.clone()),
                    exprs: vec![quark_plan::asc(col("line"))],
                }),
                limit: 5,
                offset: 2,
            },
            LogicalPlan::Limit {
                input: Box::new(agg.clone()),
                limit: 10,
                offset: 0,
            },
            LogicalPlan::Limit {
                input: Box::new(LogicalPlan::Sort {
                    input: Box::new(agg.clone()),
                    exprs: vec![quark_plan::desc(col("count"))],
                }),
                limit: 10,
                offset: 1,
            },
        ] {
            assert_eq!(source_path(&logical).unwrap(), "/events/lines");
            validate_supported_plan(&job_plan(logical)).unwrap();
        }

        // Bare Sort rejected with exact message
        let bare_sort_err = validate_supported_plan(&job_plan(LogicalPlan::Sort {
            input: Box::new(scan.clone()),
            exprs: vec![quark_plan::asc(col("line"))],
        }))
        .unwrap_err();
        assert!(
            bare_sort_err
                .to_string()
                .contains("Unbounded sort is not yet supported; follow sort() with limit()"),
            "unexpected error: {bare_sort_err}"
        );

        // Nested Limit, nested Sort, empty Sort, unknown sort column, overflow all rejected
        for invalid in [
            LogicalPlan::Limit {
                input: Box::new(LogicalPlan::Limit {
                    input: Box::new(scan.clone()),
                    limit: 5,
                    offset: 0,
                }),
                limit: 2,
                offset: 0,
            },
            LogicalPlan::Filter {
                input: Box::new(LogicalPlan::Limit {
                    input: Box::new(scan.clone()),
                    limit: 5,
                    offset: 0,
                }),
                predicate: col("line").is_not_null(),
            },
            LogicalPlan::Limit {
                input: Box::new(LogicalPlan::Sort {
                    input: Box::new(LogicalPlan::Sort {
                        input: Box::new(scan.clone()),
                        exprs: vec![quark_plan::asc(col("line"))],
                    }),
                    exprs: vec![quark_plan::desc(col("line"))],
                }),
                limit: 5,
                offset: 0,
            },
            LogicalPlan::Limit {
                input: Box::new(LogicalPlan::Sort {
                    input: Box::new(scan.clone()),
                    exprs: vec![],
                }),
                limit: 5,
                offset: 0,
            },
            LogicalPlan::Limit {
                input: Box::new(LogicalPlan::Sort {
                    input: Box::new(scan.clone()),
                    exprs: vec![quark_plan::asc(col("nonexistent"))],
                }),
                limit: 5,
                offset: 0,
            },
            LogicalPlan::Limit {
                input: Box::new(scan),
                limit: usize::MAX,
                offset: 1,
            },
        ] {
            assert!(validate_supported_plan(&job_plan(invalid)).is_err());
        }
    }

    #[tokio::test]
    async fn plans_and_schedules_two_stage_scan_top_k_job() {
        let (fs, blocks, cluster, source_path) = fixture_with_file(2).await;
        let manager = AnalysisJobManager::new();
        let state = manager
            .submit_job(
                Vec::new(),
                job_plan(LogicalPlan::Limit {
                    input: Box::new(LogicalPlan::Sort {
                        input: Box::new(LogicalPlan::Lines {
                            input: Box::new(LogicalPlan::TextFile { path: source_path }),
                        }),
                        exprs: vec![quark_plan::desc(col("line"))],
                    }),
                    limit: 5,
                    offset: 2,
                }),
                &fs,
                &blocks,
                &cluster,
            )
            .await;
        assert_ne!(state.status, proto::AnalysisJobStatus::Failed);
        assert_eq!(state.stages.len(), 2);
        assert_eq!(state.stages[0].task_ids.len(), 2);
        assert_eq!(state.stages[1].task_ids.len(), 1);
        assert_eq!(state.stages[1].depends_on, vec![0]);

        // Shuffle dir for stage-0/partition-0 exists
        fs.stat(&format!(
            "/_quark/analysis/{}/shuffle/stage-0/partition-0",
            state.job_id
        ))
        .await
        .unwrap();

        let commands = execute_commands(&manager.pending_messages(WorkerId(0)));
        assert_eq!(commands.len(), 2);
        for cmd in &commands {
            let plan = decode_physical_task_plan(&cmd.execution_plan).unwrap();
            let PhysicalTaskKind::PartialLimit {
                order_by,
                limit,
                shuffle,
                ..
            } = plan.kind
            else {
                panic!("expected PartialLimit");
            };
            assert_eq!(limit, 7); // 5 + 2
            assert_eq!(order_by, vec![quark_plan::desc(col("line"))]);
            assert_eq!(shuffle.partition_count, 1);

            manager
                .handle_task_result(proto::TaskResult {
                    metrics: None,
                    task_id: cmd.task_id.clone(),
                    result_data: vec![],
                    result_size_bytes: 16,
                    shuffle_artifacts: vec![proto::ShuffleArtifact {
                        stage_id: 0,
                        partition_index: 0,
                        path: format!(
                            "{}/partition-0/part-{}.arrow",
                            shuffle.base_path, cmd.task_id
                        ),
                        size_bytes: 16,
                        format: quark_plan::BATCH_SHUFFLE_FORMAT.into(),
                        row_count: 3,
                        inline_data: vec![],
                    }],
                })
                .await;
        }

        let all = execute_commands(&manager.pending_messages(WorkerId(0)));
        assert_eq!(all.len(), 3);
        let merge_plan = decode_physical_task_plan(&all[2].execution_plan).unwrap();
        let PhysicalTaskKind::MergeLimit {
            order_by,
            limit,
            offset,
            inputs,
            ..
        } = merge_plan.kind
        else {
            panic!("expected MergeLimit");
        };
        assert_eq!(limit, 5);
        assert_eq!(offset, 2);
        assert_eq!(order_by, vec![quark_plan::desc(col("line"))]);
        assert_eq!(inputs.len(), 2);

        manager
            .handle_task_result(empty_task_result(all[2].task_id.clone()))
            .await;
        assert_eq!(
            manager.get_job(&state.job_id).unwrap().status,
            proto::AnalysisJobStatus::Succeeded
        );
    }

    #[tokio::test]
    async fn plans_and_schedules_three_stage_aggregate_top_k_job() {
        let (fs, blocks, cluster, source_path) = fixture_with_file(2).await;
        let manager = AnalysisJobManager::new();
        let state = manager
            .submit_job(
                Vec::new(),
                job_plan(LogicalPlan::Limit {
                    input: Box::new(LogicalPlan::Sort {
                        input: Box::new(LogicalPlan::Aggregate {
                            input: Box::new(LogicalPlan::Lines {
                                input: Box::new(LogicalPlan::TextFile { path: source_path }),
                            }),
                            group_exprs: vec![col("line")],
                            aggr_exprs: vec![quark_plan::count().alias("count")],
                        }),
                        exprs: vec![quark_plan::desc(col("count"))],
                    }),
                    limit: 10,
                    offset: 3,
                }),
                &fs,
                &blocks,
                &cluster,
            )
            .await;
        assert_ne!(state.status, proto::AnalysisJobStatus::Failed);
        assert_eq!(state.stages.len(), 3);
        assert_eq!(state.stages[0].task_ids.len(), 2);
        assert_eq!(
            state.stages[1].task_ids.len(),
            DEFAULT_SHUFFLE_PARTITIONS as usize
        );
        assert_eq!(state.stages[1].depends_on, vec![0]);
        assert_eq!(state.stages[2].task_ids.len(), 1);
        assert_eq!(state.stages[2].depends_on, vec![1]);

        // Both stage-0 and stage-1 shuffle dirs exist
        fs.stat(&format!(
            "/_quark/analysis/{}/shuffle/stage-0/partition-0",
            state.job_id
        ))
        .await
        .unwrap();
        fs.stat(&format!(
            "/_quark/analysis/{}/shuffle/stage-1/partition-0",
            state.job_id
        ))
        .await
        .unwrap();

        // Complete Stage 0 (PartialAggregate)
        let stage0_cmds = execute_commands(&manager.pending_messages(WorkerId(0)));
        assert_eq!(stage0_cmds.len(), 2);
        for cmd in &stage0_cmds {
            manager
                .handle_task_result(partial_result(cmd, &[0, 1]))
                .await;
        }

        // Stage 1 (FinalAggregateLimit) should now be dispatched
        let all = execute_commands(&manager.pending_messages(WorkerId(0)));
        assert_eq!(all.len(), 2 + DEFAULT_SHUFFLE_PARTITIONS as usize);
        for cmd in &all[2..] {
            let plan = decode_physical_task_plan(&cmd.execution_plan).unwrap();
            let PhysicalTaskKind::FinalAggregateLimit {
                limit,
                order_by,
                shuffle,
                ..
            } = plan.kind
            else {
                panic!("expected FinalAggregateLimit");
            };
            assert_eq!(limit, 13); // 10 + 3
            assert_eq!(order_by, vec![quark_plan::desc(col("count"))]);
            assert_eq!(shuffle.partition_count, 1);

            let shuffle_artifacts = if cmd.partition_index < 2 {
                vec![proto::ShuffleArtifact {
                    stage_id: 1,
                    partition_index: 0,
                    path: format!(
                        "{}/partition-0/part-{}.arrow",
                        shuffle.base_path, cmd.task_id
                    ),
                    size_bytes: 24,
                    format: quark_plan::BATCH_SHUFFLE_FORMAT.into(),
                    row_count: 2,
                    inline_data: vec![],
                }]
            } else {
                vec![]
            };
            manager
                .handle_task_result(proto::TaskResult {
                    metrics: None,
                    task_id: cmd.task_id.clone(),
                    result_data: vec![],
                    result_size_bytes: if shuffle_artifacts.is_empty() { 0 } else { 24 },
                    shuffle_artifacts,
                })
                .await;
        }

        // Stage 2 (MergeLimit) should now be dispatched with the 2 non-empty stage-1 artifacts
        let all = execute_commands(&manager.pending_messages(WorkerId(0)));
        assert_eq!(all.len(), 2 + DEFAULT_SHUFFLE_PARTITIONS as usize + 1);
        let merge_cmd = all.last().unwrap();
        let merge_plan = decode_physical_task_plan(&merge_cmd.execution_plan).unwrap();
        let PhysicalTaskKind::MergeLimit {
            limit,
            offset,
            inputs,
            ..
        } = merge_plan.kind
        else {
            panic!("expected MergeLimit");
        };
        assert_eq!(limit, 10);
        assert_eq!(offset, 3);
        assert_eq!(inputs.len(), 2);

        manager
            .handle_task_result(empty_task_result(merge_cmd.task_id.clone()))
            .await;
        assert_eq!(
            manager.get_job(&state.job_id).unwrap().status,
            proto::AnalysisJobStatus::Succeeded
        );
    }

    #[tokio::test]
    async fn having_and_post_topk_project_plan_and_validate() {
        let (fs, blocks, cluster, source_path) = fixture_with_file(2).await;
        let manager = AnalysisJobManager::new();

        // 1. Project(Limit(Sort(Filter(Filter(Aggregate)))))
        let agg = LogicalPlan::Aggregate {
            input: Box::new(LogicalPlan::Lines {
                input: Box::new(LogicalPlan::TextFile {
                    path: source_path.clone(),
                }),
            }),
            group_exprs: vec![col("line")],
            aggr_exprs: vec![quark_plan::count().alias("cnt")],
        };
        let plan = job_plan(LogicalPlan::Project {
            input: Box::new(LogicalPlan::Limit {
                input: Box::new(LogicalPlan::Sort {
                    input: Box::new(LogicalPlan::Filter {
                        input: Box::new(LogicalPlan::Filter {
                            input: Box::new(agg),
                            predicate: col("cnt").gt(quark_plan::lit(10_i64)),
                        }),
                        predicate: col("cnt").lt(quark_plan::lit(100_i64)),
                    }),
                    exprs: vec![quark_plan::desc(col("cnt"))],
                }),
                limit: 5,
                offset: 0,
            }),
            exprs: vec![col("line")],
        });
        let state = manager
            .submit_job(Vec::new(), plan, &fs, &blocks, &cluster)
            .await;
        assert_ne!(state.status, proto::AnalysisJobStatus::Failed);
        assert_eq!(state.stages.len(), 3);

        // Check FinalAggregateLimit received combined HAVING predicate.
        let stage1_task = manager.tasks.get(&state.stages[1].task_ids[0]).unwrap();
        let stage1_plan = decode_physical_task_plan(&stage1_task.command.execution_plan).unwrap();
        let PhysicalTaskKind::FinalAggregateLimit { having, .. } = stage1_plan.kind else {
            panic!("expected FinalAggregateLimit");
        };
        assert_eq!(
            having,
            Some(
                col("cnt")
                    .gt(quark_plan::lit(10_i64))
                    .and(col("cnt").lt(quark_plan::lit(100_i64)))
            )
        );

        // Check MergeLimit received post-TopK project.
        let stage2_task = manager.tasks.get(&state.stages[2].task_ids[0]).unwrap();
        let stage2_plan = decode_physical_task_plan(&stage2_task.command.execution_plan).unwrap();
        let PhysicalTaskKind::MergeLimit { project, .. } = stage2_plan.kind else {
            panic!("expected MergeLimit");
        };
        assert_eq!(project, Some(vec![col("line")]));

        // 2. Invalid HAVING column and invalid post-TopK Project column are rejected.
        let bad_having = job_plan(LogicalPlan::Filter {
            input: Box::new(LogicalPlan::Aggregate {
                input: Box::new(LogicalPlan::Lines {
                    input: Box::new(LogicalPlan::TextFile {
                        path: source_path.clone(),
                    }),
                }),
                group_exprs: vec![col("line")],
                aggr_exprs: vec![quark_plan::count().alias("cnt")],
            }),
            predicate: col("missing").gt(quark_plan::lit(1_i64)),
        });
        assert_eq!(
            manager
                .submit_job(Vec::new(), bad_having, &fs, &blocks, &cluster)
                .await
                .status,
            proto::AnalysisJobStatus::Failed
        );

        let bad_project = job_plan(LogicalPlan::Project {
            input: Box::new(LogicalPlan::Limit {
                input: Box::new(LogicalPlan::Sort {
                    input: Box::new(LogicalPlan::Lines {
                        input: Box::new(LogicalPlan::TextFile { path: source_path }),
                    }),
                    exprs: vec![quark_plan::asc(col("line"))],
                }),
                limit: 5,
                offset: 0,
            }),
            exprs: vec![col("missing")],
        });
        assert_eq!(
            manager
                .submit_job(Vec::new(), bad_project, &fs, &blocks, &cluster)
                .await
                .status,
            proto::AnalysisJobStatus::Failed
        );
    }
}
