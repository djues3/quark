mod planner;
mod scheduler;
mod summary;
mod validation;

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::{Duration, Instant};

use dashmap::DashMap;
use quark_core::proto;
use quark_plan::{JobPlan, ShuffleInput};
use thiserror::Error;
use tokio::sync::mpsc;
use tonic::Status;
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
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TaskKind {
    ScanWrite,
    PartialAggregate,
    FinalAggregate,
}

#[derive(Clone, Debug)]
pub(super) struct PreparedJob {
    pub(super) tasks: Vec<TaskState>,
    pub(super) stages: Vec<StageState>,
}

#[derive(Debug)]
pub struct AnalysisJobManager {
    pub(super) jobs: DashMap<String, JobState>,
    pub(super) tasks: DashMap<String, TaskState>,
    /// Commands and head contexts queued per worker, awaiting a connected
    /// stream. Draining a worker's queue and sending in order is what makes
    /// delivery durable across worker (re)connects.
    pub(super) pending_messages: DashMap<WorkerId, VecDeque<proto::CoordinatorToWorker>>,
    pub(super) command_senders:
        DashMap<WorkerId, mpsc::Sender<Result<proto::CoordinatorToWorker, Status>>>,
}

impl AnalysisJobManager {
    #[must_use]
    pub fn new() -> Self {
        Self {
            jobs: DashMap::new(),
            tasks: DashMap::new(),
            pending_messages: DashMap::new(),
            command_senders: DashMap::new(),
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
            // A worker with a live stream may legitimately be slow (e.g. a
            // chained successor waiting on its predecessor); only fail tasks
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
            if let Some(mut task) = self.tasks.get_mut(&task_id) {
                task.status = proto::AnalysisTaskStatus::Failed;
                task.error = Some(error.clone());
            }
            // Propagate to dependents too: a successor on a *live* worker may
            // be waiting on this task's head context, which will never arrive.
            self.fail_dependent_tasks(&job_id, &task_id).await;
            self.refresh_job_status(&job_id);
        }
    }

    pub async fn submit_job(
        &self,
        encoded_plan: Vec<u8>,
        plan: JobPlan,
        fs: &FsManager,
        blocks: &BlockManager,
        cluster: &Registry,
    ) -> JobState {
        let job_id = Uuid::now_v7().to_string();
        let result = Self::prepare_physical_job(&job_id, &plan, fs, blocks, cluster).await;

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
                error: None,
            },
            Err(error) => JobState {
                job_id: job_id.clone(),
                plan,
                encoded_plan,
                status: proto::AnalysisJobStatus::Failed,
                task_ids: Vec::new(),
                stages: Vec::new(),
                error: Some(error.to_string()),
            },
        };

        self.jobs.insert(job_id, state.clone());

        if let Ok(prepared_job) = result {
            for task in prepared_job.tasks {
                self.tasks.insert(task.task_id.clone(), task.clone());
            }
            self.enqueue_ready_stages(&state.job_id).await;
            self.refresh_job_status(&state.job_id);
        }

        state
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

    fn job_plan(input: LogicalPlan) -> JobPlan {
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
        }
    }

    async fn fixture_with_file(block_count: usize) -> (FsManager, BlockManager, Registry, String) {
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
                })
            })
            .collect();
        fs.allocate_blocks(file_id, block_ids).await.unwrap();

        (fs, blocks, cluster, "/events/requests.csv".to_string())
    }

    fn empty_task_result(task_id: String) -> proto::TaskResult {
        proto::TaskResult {
            task_id,
            result_data: Vec::new(),
            result_size_bytes: 0,
            shuffle_artifacts: Vec::new(),
        }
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
                task_id: initial_commands[0].task_id.clone(),
                result_data: Vec::new(),
                result_size_bytes: 16,
                shuffle_artifacts: vec![proto::ShuffleArtifact {
                    stage_id: 0,
                    partition_index: 0,
                    path: "/_quark/analysis/job/shuffle/stage-0/partition-0/part-0.arrow"
                        .to_string(),
                    size_bytes: 16,
                    format: "arrow-ipc".into(),
                    row_count: 1,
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
    fn validation_rejects_unimplemented_csv_source() {
        let plan = job_plan(LogicalPlan::Csv {
            path: "/events/requests.csv".to_string(),
            schema: schema(),
            options: CsvOptions::default(),
        });

        assert!(
            validate_supported_plan(&plan)
                .unwrap_err()
                .to_string()
                .contains("text inputs only")
        );
        assert_eq!(source_path(&plan.input).unwrap(), "/events/requests.csv");
    }

    #[test]
    fn validation_rejects_unimplemented_json_lines_source() {
        let plan = job_plan(LogicalPlan::JsonLines {
            path: "/events/requests.jsonl".to_string(),
            schema: schema(),
        });

        assert!(
            validate_supported_plan(&plan)
                .unwrap_err()
                .to_string()
                .contains("text inputs only")
        );
        assert_eq!(source_path(&plan.input).unwrap(), "/events/requests.jsonl");
    }

    #[test]
    fn validation_rejects_structured_source_under_relational_nodes() {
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

        assert!(validate_supported_plan(&plan).is_err());
        assert_eq!(source_path(&plan.input).unwrap(), "/events/requests.csv");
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
}
