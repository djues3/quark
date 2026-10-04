use std::collections::VecDeque;
use std::time::Instant;

use quark_core::proto;
use quark_plan::{
    PhysicalTaskKind, ShuffleInput, decode_physical_task_plan, encode_physical_task_plan,
};
use tokio::sync::mpsc;
use tonic::Status;

use crate::WorkerId;

use super::{AnalysisJobManager, StageState};

impl AnalysisJobManager {
    pub async fn register_worker_stream(
        &self,
        worker_id: WorkerId,
        sender: mpsc::Sender<Result<proto::CoordinatorToWorker, Status>>,
    ) {
        self.command_senders.insert(worker_id, sender);
        // Flush any commands queued while the worker was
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
            // Replayed or delayed reports cannot change an accepted terminal result.
            if matches!(
                task.status,
                proto::AnalysisTaskStatus::Failed | proto::AnalysisTaskStatus::Succeeded
            ) {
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
        let Some(task) = self.tasks.get(&result.task_id).map(|task| task.clone()) else {
            return;
        };
        if matches!(
            task.status,
            proto::AnalysisTaskStatus::Failed | proto::AnalysisTaskStatus::Succeeded
        ) {
            return;
        }
        if let Err(error) = validate_artifacts(&task, &result.shuffle_artifacts) {
            self.handle_task_status(proto::TaskStatusUpdate {
                task_id: result.task_id,
                status: proto::task_status_update::Status::Failed as i32,
                error: Some(format!("Task {} artifact report: {error}", task.task_id)),
            })
            .await;
            return;
        }
        let job_id = if let Some(mut task) = self.tasks.get_mut(&result.task_id) {
            if matches!(
                task.status,
                proto::AnalysisTaskStatus::Failed | proto::AnalysisTaskStatus::Succeeded
            ) {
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
                    format: artifact.format,
                    row_count: artifact.row_count,
                })
                .collect();
            task.job_id.clone()
        } else {
            return;
        };

        self.enqueue_ready_stages(&job_id).await;
        self.refresh_job_status(&job_id);
    }

    /// Marks every still-incomplete task of a failed task's job as failed and
    /// cancels on their workers the tasks that were already dispatched.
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
        let error = format!("task {failed_task_id} failed");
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
            let is_final = task_ids
                .first()
                .and_then(|id| self.tasks.get(id))
                .is_some_and(|task| task.kind == super::TaskKind::FinalAggregate);
            if (is_final || !depends_on.is_empty())
                && let Err(error) = self.populate_final_stage_inputs(job_id, &depends_on, &task_ids)
            {
                if let Some(task_id) = task_ids.first() {
                    self.handle_task_status(proto::TaskStatusUpdate {
                        task_id: task_id.clone(),
                        status: proto::task_status_update::Status::Failed as i32,
                        error: Some(format!("Final stage preparation for {task_id}: {error}")),
                    })
                    .await;
                }
                return;
            }

            for task_id in task_ids {
                let Some((worker_id, command)) = self.mark_task_queued(&task_id) else {
                    continue;
                };
                self.queue_command(worker_id, command).await;
            }
        }
    }

    fn populate_final_stage_inputs(
        &self,
        job_id: &str,
        depends_on: &[u32],
        task_ids: &[String],
    ) -> Result<(), String> {
        let artifacts = self.shuffle_artifacts_for(job_id, depends_on);
        let mut destinations = std::collections::BTreeSet::new();
        let mut prepared = Vec::new();
        let mut aggregate_contract = None;
        for task_id in task_ids {
            let task = self.tasks.get(task_id).ok_or("Missing final task")?;
            let mut physical_plan = decode_physical_task_plan(&task.command.execution_plan)
                .map_err(|error| error.to_string())?;
            validate_task_identity(&task, &physical_plan)?;
            if task.job_id != job_id || task.kind != super::TaskKind::FinalAggregate {
                return Err(format!("Invalid final task {task_id}"));
            }
            let PhysicalTaskKind::FinalAggregate {
                inputs,
                group_exprs,
                aggr_exprs,
                aggregate_input_schema,
                ..
            } = &mut physical_plan.kind
            else {
                return Err("Expected FinalAggregate task".into());
            };
            let contract = (
                aggregate_input_schema.clone(),
                group_exprs.clone(),
                aggr_exprs.clone(),
            );
            if aggregate_contract
                .as_ref()
                .is_some_and(|expected| expected != &contract)
            {
                return Err("Final aggregate contracts differ".into());
            }
            aggregate_contract = Some(contract);
            if !destinations.insert(task.partition_index)
                || (group_exprs.is_empty() && (task_ids.len() != 1 || task.partition_index != 0))
            {
                return Err("Invalid final partition topology".into());
            }
            *inputs = artifacts
                .iter()
                .filter(|artifact| artifact.partition_index == task.partition_index)
                .cloned()
                .collect();
            prepared.push((
                task_id.clone(),
                encode_physical_task_plan(&physical_plan).map_err(|error| error.to_string())?,
            ));
        }
        if destinations.is_empty() || destinations.iter().copied().ne(0..task_ids.len() as u32) {
            return Err("Invalid final partition topology".into());
        }
        for producer in self
            .tasks
            .iter()
            .filter(|task| task.job_id == job_id && depends_on.contains(&task.stage_id))
        {
            let plan = decode_physical_task_plan(&producer.command.execution_plan)
                .map_err(|error| error.to_string())?;
            validate_task_identity(&producer, &plan)?;
            if producer.kind != super::TaskKind::PartialAggregate
                || producer.status != proto::AnalysisTaskStatus::Succeeded
            {
                return Err(format!(
                    "Dependency {} is not a successful partial task",
                    producer.task_id
                ));
            }
            let PhysicalTaskKind::PartialAggregate {
                shuffle,
                input,
                group_exprs,
                aggr_exprs,
                ..
            } = plan.kind
            else {
                return Err("Expected PartialAggregate dependency".into());
            };
            if shuffle.partition_count as usize != destinations.len() {
                return Err("Producer/reducer partition counts differ".into());
            }
            let schema = quark_plan::scan_schema(&input).map_err(|error| error.to_string())?;
            if aggregate_contract.as_ref() != Some(&(schema, group_exprs, aggr_exprs)) {
                return Err("Producer/reducer aggregate contracts differ".into());
            }
        }
        if artifacts
            .iter()
            .any(|artifact| !destinations.contains(&artifact.partition_index))
        {
            return Err("Shuffle artifact has no final destination".into());
        }
        for (task_id, execution_plan) in prepared {
            self.tasks
                .get_mut(&task_id)
                .ok_or("Missing final task")?
                .command
                .execution_plan = execution_plan;
        }
        Ok(())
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
        }

        if !unsent.is_empty() {
            let mut queue = self.pending_messages.entry(worker_id).or_default();
            while let Some(message) = unsent.pop_back() {
                queue.push_front(message);
            }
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

fn validate_artifacts(
    task: &super::TaskState,
    artifacts: &[proto::ShuffleArtifact],
) -> Result<(), String> {
    if artifacts.is_empty() && task.kind == super::TaskKind::ScanWrite {
        return Ok(());
    }
    let plan = decode_physical_task_plan(&task.command.execution_plan)
        .map_err(|error| error.to_string())?;
    validate_task_identity(task, &plan)?;
    if artifacts.is_empty() && matches!(plan.kind, PhysicalTaskKind::FinalAggregate { .. }) {
        return Ok(());
    }
    let PhysicalTaskKind::PartialAggregate {
        shuffle,
        group_exprs,
        ..
    } = plan.kind
    else {
        return Err("Only partial tasks may report shuffle artifacts".into());
    };
    let mut partitions = std::collections::BTreeSet::new();
    for artifact in artifacts {
        if artifact.format != quark_plan::BATCH_SHUFFLE_FORMAT {
            return Err(format!(
                "Unsupported shuffle format {} for batch execution",
                artifact.format
            ));
        }
        if artifact.stage_id != task.stage_id
            || artifact.partition_index >= shuffle.partition_count
            || (group_exprs.is_empty() && artifact.partition_index != 0)
            || !partitions.insert(artifact.partition_index)
        {
            return Err("Invalid shuffle artifact partition topology".into());
        }
        let expected = format!(
            "{}/partition-{}/part-{}.arrow",
            shuffle.base_path.trim_end_matches('/'),
            artifact.partition_index,
            task.task_id
        );
        if artifact.path != expected || artifact.size_bytes == 0 || artifact.row_count == 0 {
            return Err("Invalid shuffle artifact path, size, or row count".into());
        }
    }
    Ok(())
}

fn validate_task_identity(
    task: &super::TaskState,
    plan: &quark_plan::PhysicalTaskPlan,
) -> Result<(), String> {
    let kind = match plan.kind {
        PhysicalTaskKind::ScanWrite { .. } => super::TaskKind::ScanWrite,
        PhysicalTaskKind::PartialAggregate { .. } => super::TaskKind::PartialAggregate,
        PhysicalTaskKind::FinalAggregate { .. } => super::TaskKind::FinalAggregate,
    };
    if plan.job_id != task.job_id
        || plan.task_id != task.task_id
        || plan.stage_id != task.stage_id
        || task.command.job_id != task.job_id
        || task.command.task_id != task.task_id
        || task.command.partition_index != task.partition_index
        || task.command.partition_path != task.partition_path
        || kind != task.kind
    {
        return Err(format!(
            "Task {} command, state, and plan metadata differ",
            task.task_id
        ));
    }
    if let PhysicalTaskKind::ScanWrite { source, .. }
    | PhysicalTaskKind::PartialAggregate { source, .. } = &plan.kind
        && (source.partition_index != task.partition_index
            || source.block_id != task.partition_path)
    {
        return Err(format!(
            "Task {} source partition metadata differ",
            task.task_id
        ));
    }
    Ok(())
}
