use std::collections::VecDeque;

use quark_core::proto;
use quark_plan::{
    PhysicalTaskKind, ShuffleInput, decode_physical_task_plan, encode_physical_task_plan,
};
use tokio::sync::mpsc;
use tonic::Status;

use crate::WorkerId;

use super::{AnalysisJobManager, StageState, TaskKind};

impl AnalysisJobManager {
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

    pub async fn handle_task_result(&self, result: proto::TaskResult) {
        let job_id = if let Some(mut task) = self.tasks.get_mut(&result.task_id) {
            task.status = proto::AnalysisTaskStatus::Succeeded;
            task.error = None;
            task.result_size_bytes = result.result_size_bytes;
            task.shuffle_artifacts = result
                .shuffle_artifacts
                .into_iter()
                .map(|artifact| ShuffleInput {
                    stage_id: artifact.stage_id,
                    partition_index: artifact.partition_index,
                    path: artifact.path,
                    size_bytes: artifact.size_bytes,
                })
                .collect();
            task.tail_artifact = result
                .tail_artifact
                .map(|artifact| (artifact.path, artifact.size_bytes));
            task.csv_column_map = result.csv_column_map;
            task.job_id.clone()
        } else {
            return;
        };

        self.enqueue_ready_stages(&job_id).await;
        self.push_successor_head_context(&job_id, &result.task_id)
            .await;
        self.refresh_job_status(&job_id);
    }

    /// Pushes the head context of a succeeded stage-0 task to its successor in
    /// the same file's block chain: the predecessor's tail artifact plus the
    /// CSV column map, so the successor can decode its held head record.
    pub(super) async fn push_successor_head_context(&self, job_id: &str, predecessor_id: &str) {
        let Some(predecessor) = self.tasks.get(predecessor_id) else {
            return;
        };
        if predecessor.stage_id != 0
            || !matches!(
                predecessor.kind,
                TaskKind::ScanWrite | TaskKind::PartialAggregate
            )
        {
            return;
        }
        let successor_id = format!("{job_id}-stage-0-task-{}", predecessor.partition_index + 1);
        let Some(successor) = self.tasks.get(&successor_id) else {
            return;
        };

        let (tail_path, tail_size_bytes) = match &predecessor.tail_artifact {
            Some((path, size)) => (path.clone(), *size),
            None => (String::new(), 0),
        };
        let message = proto::CoordinatorToWorker {
            message: Some(proto::coordinator_to_worker::Message::HeadContext(
                proto::HeadContext {
                    task_id: successor_id,
                    tail_path,
                    tail_size_bytes,
                    csv_column_map: predecessor.csv_column_map.clone(),
                },
            )),
        };

        let Some(worker_id) = successor.assigned_worker else {
            return;
        };
        let Some(sender) = self
            .command_senders
            .get(&worker_id)
            .map(|sender| sender.clone())
        else {
            return;
        };
        if sender.send(Ok(message)).await.is_err() {
            self.unregister_worker_stream(worker_id);
        }
    }

    pub(super) async fn enqueue_ready_stages(&self, job_id: &str) {
        let mut ready_stages = Vec::new();
        if let Some(mut job) = self.jobs.get_mut(job_id) {
            if job.status == proto::AnalysisJobStatus::Failed {
                return;
            }

            let completed_stages = job
                .stages
                .iter()
                .filter(|stage| self.stage_succeeded(stage))
                .map(|stage| stage.stage_id)
                .collect::<Vec<_>>();

            for stage in &mut job.stages {
                if stage.queued
                    || !stage
                        .depends_on
                        .iter()
                        .all(|dependency| completed_stages.contains(dependency))
                {
                    continue;
                }

                stage.queued = true;
                ready_stages.push((stage.depends_on.clone(), stage.task_ids.clone()));
            }
        }

        for (depends_on, task_ids) in ready_stages {
            if !depends_on.is_empty() {
                self.populate_final_stage_inputs(job_id, &depends_on, &task_ids);
            }

            for task_id in task_ids {
                let Some((worker_id, command)) = self.mark_task_queued(&task_id) else {
                    continue;
                };
                self.queue_command(worker_id, command).await;
            }
        }
    }

    fn populate_final_stage_inputs(&self, job_id: &str, depends_on: &[u32], task_ids: &[String]) {
        let artifacts = self.shuffle_artifacts_for(job_id, depends_on);
        for task_id in task_ids {
            let Some(mut task) = self.tasks.get_mut(task_id) else {
                continue;
            };
            let Ok(mut physical_plan) = decode_physical_task_plan(&task.command.execution_plan)
            else {
                continue;
            };
            let PhysicalTaskKind::FinalAggregate { inputs, .. } = &mut physical_plan.kind else {
                continue;
            };
            *inputs = artifacts
                .iter()
                .filter(|artifact| artifact.partition_index == task.partition_index)
                .cloned()
                .collect();
            if let Ok(execution_plan) = encode_physical_task_plan(&physical_plan) {
                task.command.execution_plan = execution_plan;
            }
        }
    }

    fn shuffle_artifacts_for(&self, job_id: &str, stage_ids: &[u32]) -> Vec<ShuffleInput> {
        self.tasks
            .iter()
            .filter(|task| task.job_id == job_id && stage_ids.contains(&task.stage_id))
            .flat_map(|task| task.shuffle_artifacts.clone())
            .collect()
    }

    fn stage_succeeded(&self, stage: &StageState) -> bool {
        !stage.task_ids.is_empty()
            && stage.task_ids.iter().all(|task_id| {
                self.tasks
                    .get(task_id)
                    .map(|task| task.status == proto::AnalysisTaskStatus::Succeeded)
                    .unwrap_or(false)
            })
    }

    fn mark_task_queued(&self, task_id: &str) -> Option<(WorkerId, proto::ExecuteTaskCommand)> {
        let mut task = self.tasks.get_mut(task_id)?;
        if task.queued || task.status != proto::AnalysisTaskStatus::Pending {
            return None;
        }
        task.queued = true;
        Some((task.assigned_worker?, task.command.clone()))
    }

    pub(super) async fn queue_command(
        &self,
        worker_id: WorkerId,
        command: proto::ExecuteTaskCommand,
    ) {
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

    pub(super) fn refresh_job_status(&self, job_id: &str) {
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
