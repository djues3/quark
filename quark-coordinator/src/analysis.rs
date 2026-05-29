use std::collections::VecDeque;

use dashmap::DashMap;
use quark_core::proto;
use quark_plan::{JobPlan, LogicalPlan, OutputFormat, Sink};
use thiserror::Error;
use tokio::sync::mpsc;
use tonic::Status;
use uuid::Uuid;

use crate::cluster::{Registry, WorkerStatus};
use crate::storage::blocks::Manager as BlockManager;
use crate::storage::inode::INodeKind;
use crate::storage::manager::FsManager;
use crate::{BlockId, WorkerId};

type PreparedTask = (TaskState, WorkerId, proto::ExecuteTaskCommand);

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
    pub error: Option<String>,
}

#[derive(Clone, Debug)]
pub struct TaskState {
    pub job_id: String,
    pub task_id: String,
    pub partition_index: u32,
    pub partition_path: String,
    pub status: proto::AnalysisTaskStatus,
    pub assigned_worker: Option<WorkerId>,
    pub error: Option<String>,
    pub result_size_bytes: u64,
}

#[derive(Debug)]
pub struct AnalysisJobManager {
    jobs: DashMap<String, JobState>,
    tasks: DashMap<String, TaskState>,
    pending_commands: DashMap<WorkerId, VecDeque<proto::ExecuteTaskCommand>>,
    command_senders: DashMap<WorkerId, mpsc::Sender<Result<proto::CoordinatorToWorker, Status>>>,
}

impl AnalysisJobManager {
    #[must_use]
    pub fn new() -> Self {
        Self {
            jobs: DashMap::new(),
            tasks: DashMap::new(),
            pending_commands: DashMap::new(),
            command_senders: DashMap::new(),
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
        let result = Self::prepare_tasks(&job_id, &encoded_plan, &plan, fs, blocks, cluster).await;

        let state = match &result {
            Ok(prepared_tasks) => JobState {
                job_id: job_id.clone(),
                plan: plan.clone(),
                encoded_plan: encoded_plan.clone(),
                status: if prepared_tasks.is_empty() {
                    proto::AnalysisJobStatus::Succeeded
                } else {
                    proto::AnalysisJobStatus::Pending
                },
                task_ids: prepared_tasks
                    .iter()
                    .map(|(task, _, _)| task.task_id.clone())
                    .collect(),
                error: None,
            },
            Err(error) => JobState {
                job_id: job_id.clone(),
                plan,
                encoded_plan,
                status: proto::AnalysisJobStatus::Failed,
                task_ids: Vec::new(),
                error: Some(error.to_string()),
            },
        };

        self.jobs.insert(job_id, state.clone());

        if let Ok(prepared_tasks) = result {
            for (task, _, _) in &prepared_tasks {
                self.tasks.insert(task.task_id.clone(), task.clone());
            }
            for (_, worker_id, command) in prepared_tasks {
                self.queue_command(worker_id, command).await;
            }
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
    pub fn pending_commands(&self, worker_id: WorkerId) -> Vec<proto::ExecuteTaskCommand> {
        self.pending_commands
            .get(&worker_id)
            .map(|commands| commands.iter().cloned().collect())
            .unwrap_or_default()
    }

    async fn prepare_tasks(
        job_id: &str,
        encoded_plan: &[u8],
        plan: &JobPlan,
        fs: &FsManager,
        blocks: &BlockManager,
        cluster: &Registry,
    ) -> Result<Vec<PreparedTask>, AnalysisError> {
        validate_supported_plan(plan)?;
        let source_path = source_path(&plan.input)?;
        let entry = fs
            .stat(source_path)
            .await
            .map_err(|_| AnalysisError::SourceNotFound(source_path.to_string()))?;
        let inode = fs.get_inode_by_id(entry.id).await?;
        let INodeKind::File {
            blocks: source_blocks,
        } = inode.kind
        else {
            return Err(AnalysisError::UnsupportedSource(format!(
                "{source_path} is a directory"
            )));
        };

        if source_blocks.len() > 1 {
            return Err(AnalysisError::UnsupportedSource(format!(
                "{source_path} spans multiple blocks; line-oriented sources require record-boundary partitioning"
            )));
        }

        let mut prepared_tasks = Vec::with_capacity(source_blocks.len());
        for (partition_index, block_id) in source_blocks.into_iter().enumerate() {
            let worker_id = select_worker(block_id, blocks, cluster)?;
            let task_id = format!("{job_id}-{partition_index}");
            let partition_path = block_id.to_string();
            let command = proto::ExecuteTaskCommand {
                task_id: task_id.clone(),
                job_id: job_id.to_string(),
                execution_plan: encoded_plan.to_vec(),
                partition_index: partition_index as u32,
                partition_path: partition_path.clone(),
            };

            prepared_tasks.push((
                TaskState {
                    job_id: job_id.to_string(),
                    task_id: task_id.clone(),
                    partition_index: partition_index as u32,
                    partition_path,
                    status: proto::AnalysisTaskStatus::Pending,
                    assigned_worker: Some(worker_id),
                    error: None,
                    result_size_bytes: 0,
                },
                worker_id,
                command,
            ));
        }

        Ok(prepared_tasks)
    }

    pub async fn register_worker_stream(
        &self,
        worker_id: WorkerId,
        sender: mpsc::Sender<Result<proto::CoordinatorToWorker, Status>>,
    ) {
        self.command_senders.insert(worker_id, sender);
        self.flush_worker_commands(worker_id).await;
    }

    pub fn unregister_worker_stream(&self, worker_id: WorkerId) {
        self.command_senders.remove(&worker_id);
    }

    pub fn handle_task_status(&self, update: proto::TaskStatusUpdate) {
        let Ok(status) = proto::task_status_update::Status::try_from(update.status) else {
            return;
        };
        let task_status = match status {
            proto::task_status_update::Status::Started
            | proto::task_status_update::Status::Running => proto::AnalysisTaskStatus::Running,
            proto::task_status_update::Status::Failed => proto::AnalysisTaskStatus::Failed,
        };
        let job_id = if let Some(mut task) = self.tasks.get_mut(&update.task_id) {
            task.status = task_status;
            task.error = update.error;
            task.job_id.clone()
        } else {
            return;
        };

        self.refresh_job_status(&job_id);
    }

    pub fn handle_task_result(&self, result: proto::TaskResult) {
        let job_id = if let Some(mut task) = self.tasks.get_mut(&result.task_id) {
            task.status = proto::AnalysisTaskStatus::Succeeded;
            task.error = None;
            task.result_size_bytes = result.result_size_bytes;
            task.job_id.clone()
        } else {
            return;
        };

        self.refresh_job_status(&job_id);
    }

    async fn queue_command(&self, worker_id: WorkerId, command: proto::ExecuteTaskCommand) {
        self.pending_commands
            .entry(worker_id)
            .or_default()
            .push_back(command);
        self.flush_worker_commands(worker_id).await;
    }

    async fn flush_worker_commands(&self, worker_id: WorkerId) {
        let Some(sender) = self
            .command_senders
            .get(&worker_id)
            .map(|sender| sender.clone())
        else {
            return;
        };

        let mut commands: VecDeque<_> = self.drain_pending_commands(worker_id).into();
        let mut unsent = VecDeque::new();
        while let Some(command) = commands.pop_front() {
            let original_command = command.clone();
            let message = proto::CoordinatorToWorker {
                message: Some(proto::coordinator_to_worker::Message::ExecuteTask(command)),
            };
            if sender.send(Ok(message)).await.is_err() {
                unsent.push_back(original_command);
                unsent.extend(commands);
                self.unregister_worker_stream(worker_id);
                break;
            }
        }

        if !unsent.is_empty() {
            let mut queue = self.pending_commands.entry(worker_id).or_default();
            while let Some(command) = unsent.pop_back() {
                queue.push_front(command);
            }
        }
    }

    fn drain_pending_commands(&self, worker_id: WorkerId) -> Vec<proto::ExecuteTaskCommand> {
        self.pending_commands
            .get_mut(&worker_id)
            .map(|mut commands| commands.drain(..).collect())
            .unwrap_or_default()
    }

    fn refresh_job_status(&self, job_id: &str) {
        let Some(mut job) = self.jobs.get_mut(job_id) else {
            return;
        };
        let mut has_failed = false;
        let mut all_succeeded = !job.task_ids.is_empty();
        let mut first_error = None;

        for task_id in &job.task_ids {
            let Some(task) = self.tasks.get(task_id) else {
                all_succeeded = false;
                continue;
            };

            match task.status {
                proto::AnalysisTaskStatus::Failed => {
                    has_failed = true;
                    first_error.get_or_insert_with(|| {
                        task.error
                            .clone()
                            .unwrap_or_else(|| format!("task {task_id} failed"))
                    });
                }
                proto::AnalysisTaskStatus::Succeeded => {}
                _ => all_succeeded = false,
            }
        }

        if has_failed {
            job.status = proto::AnalysisJobStatus::Failed;
            job.error = first_error;
        } else if all_succeeded {
            job.status = proto::AnalysisJobStatus::Succeeded;
            job.error = None;
        } else {
            job.status = proto::AnalysisJobStatus::Running;
            job.error = None;
        }
    }
}

impl Default for AnalysisJobManager {
    fn default() -> Self {
        Self::new()
    }
}

fn validate_supported_plan(plan: &JobPlan) -> Result<(), AnalysisError> {
    match &plan.sink {
        Sink::Save { format, .. } => match format {
            OutputFormat::JsonLines | OutputFormat::Csv | OutputFormat::Text => {}
        },
    }

    validate_supported_logical_plan(&plan.input)
}

fn validate_supported_logical_plan(plan: &LogicalPlan) -> Result<(), AnalysisError> {
    match plan {
        LogicalPlan::TextFile { .. } | LogicalPlan::Csv { .. } | LogicalPlan::JsonLines { .. } => {
            Ok(())
        }
        LogicalPlan::Lines { input } => match input.as_ref() {
            LogicalPlan::TextFile { .. } => Ok(()),
            _ => Err(AnalysisError::InvalidPlan(
                "Lines must read directly from a TextFile source".to_string(),
            )),
        },
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::WithColumn { input, .. } => validate_supported_logical_plan(input),
        LogicalPlan::Aggregate { .. } => Err(AnalysisError::InvalidPlan(
            "Aggregate is not supported until Plan 4 multi-stage execution".to_string(),
        )),
    }
}

fn source_path(plan: &LogicalPlan) -> Result<&str, AnalysisError> {
    match plan {
        LogicalPlan::TextFile { path }
        | LogicalPlan::Csv { path, .. }
        | LogicalPlan::JsonLines { path, .. } => Ok(path),
        LogicalPlan::Lines { input }
        | LogicalPlan::Filter { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::WithColumn { input, .. }
        | LogicalPlan::Aggregate { input, .. } => source_path(input),
    }
}

fn select_worker(
    block_id: BlockId,
    blocks: &BlockManager,
    cluster: &Registry,
) -> Result<WorkerId, AnalysisError> {
    let info = blocks
        .blocks
        .get(&block_id)
        .ok_or(AnalysisError::NoAvailableWorker(block_id))?;

    info.locations
        .iter()
        .copied()
        .find(|worker_id| {
            cluster
                .workers
                .get(worker_id)
                .map(|worker| worker.status == WorkerStatus::Live)
                .unwrap_or(false)
        })
        .ok_or(AnalysisError::NoAvailableWorker(block_id))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::{FileSystem, blocks::BlockInfo};
    use quark_plan::{CsvOptions, DataType, Field, Schema, col, lit};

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
                job_plan(LogicalPlan::Csv {
                    path: source_path,
                    schema: schema(),
                    options: CsvOptions::default(),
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
        manager.handle_task_result(proto::TaskResult {
            task_id: command.task_id,
            result_data: Vec::new(),
            result_size_bytes: 0,
        });

        assert_eq!(
            manager.get_job(&state.job_id).unwrap().status,
            proto::AnalysisJobStatus::Succeeded
        );
    }

    #[tokio::test]
    async fn submit_job_rejects_multi_block_record_sources() {
        let (fs, blocks, cluster, source_path) = fixture_with_file(2).await;
        let manager = AnalysisJobManager::new();

        let state = manager
            .submit_job(
                Vec::new(),
                job_plan(LogicalPlan::Csv {
                    path: source_path,
                    schema: schema(),
                    options: CsvOptions::default(),
                }),
                &fs,
                &blocks,
                &cluster,
            )
            .await;

        assert_eq!(state.status, proto::AnalysisJobStatus::Failed);
        assert!(state.error.unwrap().contains("spans multiple blocks"));
        assert!(manager.pending_commands(WorkerId(0)).is_empty());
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

        let pending_task_ids: Vec<_> = manager
            .pending_commands(worker_id)
            .into_iter()
            .map(|command| command.task_id)
            .collect();
        assert_eq!(pending_task_ids, ["task-0", "task-1", "task-2"]);
    }

    #[test]
    fn validation_accepts_csv_source() {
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
    fn validation_rejects_aggregate_until_plan_4() {
        let plan = job_plan(LogicalPlan::Aggregate {
            input: Box::new(LogicalPlan::Csv {
                path: "/events/requests.csv".to_string(),
                schema: schema(),
                options: CsvOptions::default(),
            }),
            group_exprs: vec![col("path")],
            aggr_exprs: Vec::new(),
        });

        let error = validate_supported_plan(&plan).unwrap_err().to_string();
        assert!(error.contains("Plan 4"));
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
            input: LogicalPlan::Csv {
                path: "/events/requests.csv".to_string(),
                schema: schema(),
                options: CsvOptions::default(),
            },
            input_schema: schema(),
            sink: Sink::Save {
                path: "/out".to_string(),
                format: OutputFormat::Csv,
            },
        };

        validate_supported_plan(&plan).unwrap();
    }
}

fn task_summary(task: &TaskState) -> proto::AnalysisTaskSummary {
    proto::AnalysisTaskSummary {
        task_id: task.task_id.clone(),
        status: task.status as i32,
        assigned_worker_id: task.assigned_worker.map(|worker_id| worker_id.0),
        error: task.error.clone(),
        result_size_bytes: task.result_size_bytes,
    }
}
