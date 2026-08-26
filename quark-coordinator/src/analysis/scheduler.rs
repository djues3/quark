use std::collections::VecDeque;
use std::time::Instant;

use quark_core::proto;
use quark_plan::{
    PhysicalTaskKind, ShuffleInput, decode_physical_task_plan, encode_physical_task_plan,
};
use tokio::sync::mpsc;
use tonic::Status;

use crate::WorkerId;

use super::{AnalysisJobManager, StageState, TaskKind, stage_task_id};

impl AnalysisJobManager {
    pub async fn register_worker_stream(
        &self,
        worker_id: WorkerId,
        sender: mpsc::Sender<Result<proto::CoordinatorToWorker, Status>>,
    ) {
        self.command_senders.insert(worker_id, sender);
        // Flush any commands and head contexts queued while the worker was
        // disconnected, so nothing is lost across reconnects.
        self.flush_worker_messages(worker_id).await;
    }

    /// Removes the worker's command stream only if it is still the given
    /// sender, so a stale stream teardown cannot unregister a newer,
    /// reconnected stream.
    pub fn unregister_worker_stream(
        &self,
        worker_id: WorkerId,
        sender: &mpsc::Sender<Result<proto::CoordinatorToWorker, Status>>,
    ) {
        let matches = self
            .command_senders
            .get(&worker_id)
            .map(|registered| registered.same_channel(sender))
            .unwrap_or(false);
        if matches {
            self.command_senders.remove(&worker_id);
        }
    }

    pub async fn handle_task_status(&self, update: proto::TaskStatusUpdate) {
        let Ok(status) = proto::task_status_update::Status::try_from(update.status) else {
            return;
        };
        let task_status = match status {
            proto::task_status_update::Status::Started
            | proto::task_status_update::Status::Running => proto::AnalysisTaskStatus::Running,
            proto::task_status_update::Status::Failed => proto::AnalysisTaskStatus::Failed,
        };
        let (job_id, failed) = if let Some(mut task) = self.tasks.get_mut(&update.task_id) {
            // A Started/Running report racing with (or repeating after) a
            // cancellation-triggered failure must not resurrect the task.
            if task.status == proto::AnalysisTaskStatus::Failed
                && task_status != proto::AnalysisTaskStatus::Failed
            {
                return;
            }
            let failed = task_status == proto::AnalysisTaskStatus::Failed;
            task.status = task_status;
            if update.error.is_some() {
                task.error = update.error;
            }
            (task.job_id.clone(), failed)
        } else {
            return;
        };

        if failed {
            self.fail_dependent_tasks(&job_id, &update.task_id).await;
        }
        self.refresh_job_status(&job_id);
    }

    pub async fn handle_task_result(&self, result: proto::TaskResult) {
        let job_id = if let Some(mut task) = self.tasks.get_mut(&result.task_id) {
            if task.status == proto::AnalysisTaskStatus::Failed {
                // A stale success report must not resurrect a task that was
                // already failed (e.g. after cancellation propagation).
                return;
            }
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
            task.csv_header_width = result.csv_header_width;
            task.job_id.clone()
        } else {
            return;
        };

        self.enqueue_ready_stages(&job_id).await;
        self.push_successor_head_context(&job_id, &result.task_id)
            .await;
        self.refresh_job_status(&job_id);
    }

    /// Marks every still-incomplete task of a failed task's job as failed and
    /// cancels on their workers the tasks that were already dispatched, so a
    /// chain successor waiting on a head context is released instead of
    /// hanging forever.
    pub(super) async fn fail_dependent_tasks(&self, job_id: &str, failed_task_id: &str) {
        let dependents: Vec<(String, Option<WorkerId>, bool)> = self
            .tasks
            .iter()
            .filter(|task| {
                task.job_id == job_id
                    && task.task_id != failed_task_id
                    && task.status != proto::AnalysisTaskStatus::Succeeded
                    && task.status != proto::AnalysisTaskStatus::Failed
            })
            .map(|task| (task.task_id.clone(), task.assigned_worker, task.queued))
            .collect();
        if dependents.is_empty() {
            return;
        }
        let error = format!("predecessor task {failed_task_id} failed");
        for (task_id, worker_id, queued) in dependents {
            if let Some(mut task) = self.tasks.get_mut(&task_id) {
                task.status = proto::AnalysisTaskStatus::Failed;
                task.error.get_or_insert_with(|| error.clone());
            }
            if queued && let Some(worker_id) = worker_id {
                self.queue_cancellation(worker_id, &task_id).await;
            }
        }
    }

    /// Queues a TaskCancelled command for a dispatched task and flushes it.
    async fn queue_cancellation(&self, worker_id: WorkerId, task_id: &str) {
        self.pending_messages
            .entry(worker_id)
            .or_default()
            .push_back(proto::CoordinatorToWorker {
                message: Some(proto::coordinator_to_worker::Message::TaskCancelled(
                    proto::TaskCancelledCommand {
                        task_id: task_id.to_string(),
                    },
                )),
            });
        self.flush_worker_messages(worker_id).await;
    }

    /// Delivers the head context of a succeeded stage-0 task to its successor.
    ///
    /// The context is stored on the successor task (durable in-memory) and
    /// queued against the successor's worker, so it survives the worker being
    /// disconnected and is delivered (exactly once) as soon as the worker's
    /// stream is available -- never silently dropped.
    pub(super) async fn push_successor_head_context(&self, job_id: &str, predecessor_id: &str) {
        // Compute the context and successor assignment into owned data,
        // dropping every task-map guard before awaiting any send.
        let (successor_id, context, worker_id) = {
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
            let successor_id = stage_task_id(
                job_id,
                predecessor.stage_id,
                predecessor.partition_index + 1,
            );
            let (tail_path, tail_size_bytes) = match &predecessor.tail_artifact {
                Some((path, size)) => (path.clone(), *size),
                None => (String::new(), 0),
            };
            let context = proto::HeadContext {
                task_id: successor_id.clone(),
                tail_path,
                tail_size_bytes,
                csv_column_map: predecessor.csv_column_map.clone(),
                csv_header_width: predecessor.csv_header_width,
            };
            let worker_id = self
                .tasks
                .get(&successor_id)
                .and_then(|successor| successor.assigned_worker);
            (successor_id, context, worker_id)
        };

        // Store the context on the successor before attempting delivery. If it
        // was already delivered (a duplicate result report), do not re-queue.
        let already_delivered = {
            let Some(mut successor) = self.tasks.get_mut(&successor_id) else {
                return;
            };
            let already_delivered = successor.head_context_delivered;
            successor.head_context = Some(context.clone());
            successor.head_context_delivered = false;
            already_delivered
        };
        if already_delivered {
            return;
        }

        let Some(worker_id) = worker_id else {
            return;
        };
        self.pending_messages
            .entry(worker_id)
            .or_default()
            .push_back(proto::CoordinatorToWorker {
                message: Some(proto::coordinator_to_worker::Message::HeadContext(context)),
            });
        self.flush_worker_messages(worker_id).await;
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
        task.started_at = Some(Instant::now());
        Some((task.assigned_worker?, task.command.clone()))
    }

    pub(super) async fn queue_command(
        &self,
        worker_id: WorkerId,
        command: proto::ExecuteTaskCommand,
    ) {
        self.pending_messages
            .entry(worker_id)
            .or_default()
            .push_back(proto::CoordinatorToWorker {
                message: Some(proto::coordinator_to_worker::Message::ExecuteTask(command)),
            });
        self.flush_worker_messages(worker_id).await;
    }

    /// Drains the worker's pending messages and sends them over its stream,
    /// requeueing anything that could not be sent so it is retried after a
    /// reconnect. Never holds a DashMap guard across an await.
    async fn flush_worker_messages(&self, worker_id: WorkerId) {
        let Some(sender) = self
            .command_senders
            .get(&worker_id)
            .map(|sender| sender.clone())
        else {
            return;
        };

        let mut messages: VecDeque<_> = self.drain_pending_messages(worker_id).into();
        let mut unsent = VecDeque::new();
        while let Some(message) = messages.pop_front() {
            let original = message.clone();
            if sender.send(Ok(message)).await.is_err() {
                unsent.push_back(original);
                unsent.extend(messages);
                self.unregister_worker_stream(worker_id, &sender);
                break;
            }
            self.note_message_sent(&original);
        }

        if !unsent.is_empty() {
            let mut queue = self.pending_messages.entry(worker_id).or_default();
            while let Some(message) = unsent.pop_back() {
                queue.push_front(message);
            }
        }
    }

    /// Records delivery side effects after a message is sent successfully.
    fn note_message_sent(&self, message: &proto::CoordinatorToWorker) {
        if let Some(proto::coordinator_to_worker::Message::HeadContext(context)) = &message.message
            && let Some(mut task) = self.tasks.get_mut(&context.task_id)
        {
            task.head_context_delivered = true;
        }
    }

    fn drain_pending_messages(&self, worker_id: WorkerId) -> Vec<proto::CoordinatorToWorker> {
        self.pending_messages
            .get_mut(&worker_id)
            .map(|mut messages| messages.drain(..).collect())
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
