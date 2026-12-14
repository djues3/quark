use std::collections::VecDeque;
use std::time::Instant;

use quark_core::proto;
use quark_plan::{
    PhysicalTaskKind, ShuffleInput, decode_physical_task_plan, encode_physical_task_plan,
};
use tokio::sync::mpsc;
use tonic::Status;
use tracing::{Instrument, Span, debug, info, instrument, warn};

use crate::WorkerId;

use super::{AnalysisJobManager, StageState};

impl AnalysisJobManager {
    #[instrument(name = "analysis_worker_stream", skip_all, fields(worker_id = worker_id.0))]
    pub async fn register_worker_stream(
        &self,
        worker_id: WorkerId,
        sender: mpsc::Sender<Result<proto::CoordinatorToWorker, Status>>,
    ) {
        self.command_senders.insert(worker_id, sender);
        info!("Analysis worker stream registered");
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
            info!(
                worker_id = worker_id.0,
                "Analysis worker stream disconnected"
            );
        }
    }

    pub async fn handle_task_status(&self, update: proto::TaskStatusUpdate) {
        let span = self
            .tasks
            .get(&update.task_id)
            .map(|task| self.job_span(&task.job_id))
            .unwrap_or_else(Span::none);
        self.handle_task_status_inner(update).instrument(span).await;
    }

    #[instrument(name = "analysis_task_status", skip_all, fields(
        task_id = %update.task_id, job_id = tracing::field::Empty,
        stage_id = tracing::field::Empty, worker_id = tracing::field::Empty,
        task_kind = tracing::field::Empty,
    ))]
    async fn handle_task_status_inner(&self, update: proto::TaskStatusUpdate) {
        let Ok(status) = proto::task_status_update::Status::try_from(update.status) else {
            warn!(
                status = update.status,
                "Ignoring invalid analysis task status"
            );
            return;
        };
        let task_status = match status {
            proto::task_status_update::Status::Started
            | proto::task_status_update::Status::Running => proto::AnalysisTaskStatus::Running,
            proto::task_status_update::Status::Failed => proto::AnalysisTaskStatus::Failed,
        };
        let (job_id, failed) = if let Some(mut task) = self.tasks.get_mut(&update.task_id) {
            record_task_span(&task);
            // Replayed or delayed reports cannot change an accepted terminal result.
            if matches!(
                task.status,
                proto::AnalysisTaskStatus::Failed | proto::AnalysisTaskStatus::Succeeded
            ) {
                debug!("Ignoring late status for terminal analysis task");
                return;
            }
            let failed = task_status == proto::AnalysisTaskStatus::Failed;
            let previous_status = task.status;
            task.status = task_status;
            if failed {
                self.release_assignment(task.assigned_worker);
            }
            if update.error.is_some() {
                task.error = update.error;
            }
            if failed {
                warn!(error = ?task.error, dispatch_elapsed_ms = ?task.started_at.map(|at| at.elapsed().as_secs_f64() * 1000.0),
                    "Analysis task failure accepted");
            } else if previous_status != task_status {
                debug!("Analysis task running");
            }
            (task.job_id.clone(), failed)
        } else {
            debug!("Ignoring status for unknown analysis task");
            return;
        };

        if failed {
            self.fail_dependent_tasks(&job_id, &update.task_id).await;
        }
        self.refresh_job_status(&job_id);
    }

    pub async fn handle_task_result(&self, result: proto::TaskResult) {
        let span = self
            .tasks
            .get(&result.task_id)
            .map(|task| self.job_span(&task.job_id))
            .unwrap_or_else(Span::none);
        self.handle_task_result_inner(result).instrument(span).await;
    }

    #[instrument(name = "analysis_task_result", skip_all, fields(
        task_id = %result.task_id, job_id = tracing::field::Empty,
        stage_id = tracing::field::Empty, worker_id = tracing::field::Empty,
        task_kind = tracing::field::Empty,
    ))]
    async fn handle_task_result_inner(&self, result: proto::TaskResult) {
        let Some(task) = self.tasks.get(&result.task_id).map(|task| task.clone()) else {
            debug!("Ignoring result for unknown analysis task");
            return;
        };
        record_task_span(&task);
        if matches!(
            task.status,
            proto::AnalysisTaskStatus::Failed | proto::AnalysisTaskStatus::Succeeded
        ) {
            debug!("Ignoring late result for terminal analysis task");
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
            self.release_assignment(task.assigned_worker);
            task.error = None;
            task.result_size_bytes = result.result_size_bytes;
            task.metrics = result.metrics;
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
                    inline_data: (!artifact.inline_data.is_empty()).then_some(artifact.inline_data),
                })
                .collect();
            info!(output_bytes = task.result_size_bytes, shuffle_artifacts = task.shuffle_artifacts.len(),
                dispatch_elapsed_ms = ?task.started_at.map(|at| at.elapsed().as_secs_f64() * 1000.0),
                "Analysis task result accepted");
            task.job_id.clone()
        } else {
            return;
        };

        self.enqueue_ready_stages(&job_id).await;
        self.refresh_job_status(&job_id);
    }

    /// Marks every still-incomplete task of a failed task's job as failed and
    /// cancels on their workers the tasks that were already dispatched.
    #[instrument(
        name = "analysis_job_cancellation",
        skip_all,
        fields(job_id, failed_task_id)
    )]
    pub(super) async fn fail_dependent_tasks(&self, job_id: &str, failed_task_id: &str) {
        let dependents: Vec<String> = self
            .tasks
            .iter()
            .filter(|task| {
                task.job_id == job_id
                    && task.task_id != failed_task_id
                    && task.status != proto::AnalysisTaskStatus::Succeeded
                    && task.status != proto::AnalysisTaskStatus::Failed
            })
            .map(|task| task.task_id.clone())
            .collect();
        if dependents.is_empty() {
            return;
        }
        let error = format!("task {failed_task_id} failed");
        warn!(
            incomplete_tasks = dependents.len(),
            "Cancelling incomplete analysis tasks after failure"
        );
        for task_id in dependents {
            let (worker_id, queued) = if let Some(mut task) = self.tasks.get_mut(&task_id) {
                // Another report/cancellation may have completed this task
                // since the snapshot. Do not overwrite it or release twice.
                if matches!(
                    task.status,
                    proto::AnalysisTaskStatus::Succeeded | proto::AnalysisTaskStatus::Failed
                ) {
                    continue;
                }
                task.status = proto::AnalysisTaskStatus::Failed;
                task.error.get_or_insert_with(|| error.clone());
                self.release_assignment(task.assigned_worker);
                (task.assigned_worker, task.queued)
            } else {
                continue;
            };
            debug!(%task_id, worker_id = ?worker_id.map(|id| id.0), queued,
                "Analysis task cancelled by coordinator");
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

    #[instrument(name = "analysis_stage_dispatch", skip_all, fields(job_id))]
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
                ready_stages.push((
                    stage.stage_id,
                    stage.depends_on.clone(),
                    stage.task_ids.clone(),
                ));
            }
        }

        for (stage_id, depends_on, task_ids) in ready_stages {
            info!(stage_id, tasks = task_ids.len(), depends_on = ?depends_on,
                "Analysis stage ready for dispatch");
            let is_consumer = task_ids
                .first()
                .and_then(|id| self.tasks.get(id))
                .is_some_and(|task| {
                    matches!(
                        task.kind,
                        super::TaskKind::FinalAggregate
                            | super::TaskKind::FinalAggregateLimit
                            | super::TaskKind::MergeLimit
                    )
                });
            if (is_consumer || !depends_on.is_empty())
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
        let first_kind = task_ids
            .first()
            .and_then(|id| self.tasks.get(id))
            .map(|task| task.kind)
            .ok_or("Missing consumer task")?;
        match first_kind {
            super::TaskKind::FinalAggregate | super::TaskKind::FinalAggregateLimit => {
                self.populate_aggregate_stage_inputs(job_id, depends_on, task_ids, first_kind)
            }
            super::TaskKind::MergeLimit => {
                self.populate_merge_limit_inputs(job_id, depends_on, task_ids)
            }
            _ => Err("Unexpected consumer stage task kind".into()),
        }
    }

    fn populate_aggregate_stage_inputs(
        &self,
        job_id: &str,
        depends_on: &[u32],
        task_ids: &[String],
        expected_kind: super::TaskKind,
    ) -> Result<(), String> {
        let artifacts = self.shuffle_artifacts_for(job_id, depends_on);
        debug!(%job_id, artifacts = artifacts.len(), reducers = task_ids.len(),
            "Preparing analysis aggregate consumer stage inputs");
        let mut destinations = std::collections::BTreeSet::new();
        let mut prepared = Vec::new();
        let mut aggregate_contract = None;
        let mut having_contract = None;
        for task_id in task_ids {
            let task = self.tasks.get(task_id).ok_or("Missing final task")?;
            let mut physical_plan = decode_physical_task_plan(&task.command.execution_plan)
                .map_err(|error| error.to_string())?;
            validate_task_identity(&task, &physical_plan)?;
            if task.job_id != job_id || task.kind != expected_kind {
                return Err(format!("Invalid final task {task_id}"));
            }
            let (inputs, group_exprs, aggr_exprs, aggregate_input_schema, having) =
                match &mut physical_plan.kind {
                    PhysicalTaskKind::FinalAggregate {
                        inputs,
                        group_exprs,
                        aggr_exprs,
                        aggregate_input_schema,
                        having,
                        ..
                    } => (
                        inputs,
                        group_exprs,
                        aggr_exprs,
                        aggregate_input_schema,
                        having,
                    ),
                    PhysicalTaskKind::FinalAggregateLimit {
                        inputs,
                        group_exprs,
                        aggr_exprs,
                        aggregate_input_schema,
                        having,
                        shuffle,
                        ..
                    } => {
                        if shuffle.partition_count != 1 {
                            return Err(
                                "FinalAggregateLimit must target 1 shuffle partition".into()
                            );
                        }
                        (
                            inputs,
                            group_exprs,
                            aggr_exprs,
                            aggregate_input_schema,
                            having,
                        )
                    }
                    _ => return Err("Expected FinalAggregate or FinalAggregateLimit task".into()),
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
            if having_contract
                .as_ref()
                .is_some_and(|expected| expected != having)
            {
                return Err("Final aggregate HAVING contracts differ".into());
            }
            aggregate_contract = Some(contract);
            having_contract = Some(having.clone());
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

    fn populate_merge_limit_inputs(
        &self,
        job_id: &str,
        depends_on: &[u32],
        task_ids: &[String],
    ) -> Result<(), String> {
        if task_ids.len() != 1 {
            return Err("MergeLimit stage must have exactly one task".into());
        }
        let task_id = &task_ids[0];
        let artifacts = self.shuffle_artifacts_for(job_id, depends_on);
        debug!(%job_id, artifacts = artifacts.len(), "Preparing MergeLimit stage inputs");

        let task = self.tasks.get(task_id).ok_or("Missing MergeLimit task")?;
        let mut physical_plan = decode_physical_task_plan(&task.command.execution_plan)
            .map_err(|error| error.to_string())?;
        validate_task_identity(&task, &physical_plan)?;
        if task.job_id != job_id
            || task.kind != super::TaskKind::MergeLimit
            || task.partition_index != 0
        {
            return Err(format!("Invalid MergeLimit task {task_id}"));
        }
        let PhysicalTaskKind::MergeLimit {
            input_schema,
            order_by,
            limit,
            offset,
            inputs,
            ..
        } = &mut physical_plan.kind
        else {
            return Err("Expected MergeLimit task".into());
        };
        let expected_producer_limit = limit
            .checked_add(*offset)
            .ok_or("MergeLimit limit + offset overflow")?;
        let expected_producer_limit = if *limit == 0 {
            0
        } else {
            expected_producer_limit
        };
        if artifacts
            .iter()
            .any(|artifact| artifact.partition_index != 0)
        {
            return Err("MergeLimit shuffle artifact has invalid partition index".into());
        }
        let expected_schema = input_schema.clone();
        let expected_order_by = order_by.clone();
        *inputs = artifacts;
        let encoded =
            encode_physical_task_plan(&physical_plan).map_err(|error| error.to_string())?;
        drop(task);

        for producer in self
            .tasks
            .iter()
            .filter(|task| task.job_id == job_id && depends_on.contains(&task.stage_id))
        {
            let plan = decode_physical_task_plan(&producer.command.execution_plan)
                .map_err(|error| error.to_string())?;
            validate_task_identity(&producer, &plan)?;
            if producer.status != proto::AnalysisTaskStatus::Succeeded {
                return Err(format!(
                    "Dependency {} is not a successful limit producer task",
                    producer.task_id
                ));
            }
            match plan.kind {
                PhysicalTaskKind::PartialLimit {
                    input,
                    order_by,
                    limit,
                    shuffle,
                    ..
                } => {
                    if shuffle.partition_count != 1 {
                        return Err("PartialLimit producer must have 1 shuffle partition".into());
                    }
                    let schema =
                        quark_plan::scan_schema(&input).map_err(|error| error.to_string())?;
                    if schema != expected_schema
                        || order_by != expected_order_by
                        || limit != expected_producer_limit
                    {
                        return Err("PartialLimit/MergeLimit contracts differ".into());
                    }
                }
                PhysicalTaskKind::FinalAggregateLimit {
                    aggregate_input_schema,
                    group_exprs,
                    aggr_exprs,
                    order_by,
                    limit,
                    shuffle,
                    ..
                } => {
                    if shuffle.partition_count != 1 {
                        return Err(
                            "FinalAggregateLimit producer must have 1 shuffle partition".into()
                        );
                    }
                    let schema = quark_plan::aggregate_schema(
                        &aggregate_input_schema,
                        &group_exprs,
                        &aggr_exprs,
                    )
                    .map_err(|error| error.to_string())?;
                    if schema != expected_schema
                        || order_by != expected_order_by
                        || limit != expected_producer_limit
                    {
                        return Err("FinalAggregateLimit/MergeLimit contracts differ".into());
                    }
                }
                _ => {
                    return Err(
                        "Expected PartialLimit or FinalAggregateLimit dependency for MergeLimit"
                            .into(),
                    );
                }
            }
        }

        self.tasks
            .get_mut(task_id)
            .ok_or("Missing MergeLimit task")?
            .command
            .execution_plan = encoded;
        Ok(())
    }

    fn shuffle_artifacts_for(&self, job_id: &str, stage_ids: &[u32]) -> Vec<ShuffleInput> {
        let mut artifacts: Vec<ShuffleInput> = self
            .tasks
            .iter()
            .filter(|task| task.job_id == job_id && stage_ids.contains(&task.stage_id))
            .flat_map(|task| task.shuffle_artifacts.clone())
            .collect();
        artifacts.sort_by(|a, b| {
            (a.stage_id, a.partition_index, a.path.as_str()).cmp(&(
                b.stage_id,
                b.partition_index,
                b.path.as_str(),
            ))
        });
        artifacts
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
        task.attempts += 1;
        task.started_at = Some(Instant::now());
        debug!(job_id = %task.job_id, %task_id, stage_id = task.stage_id,
            worker_id = ?task.assigned_worker.map(|id| id.0), task_kind = ?task.kind,
            partition_index = task.partition_index, "Analysis task queued for dispatch");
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
                warn!(
                    worker_id = worker_id.0,
                    buffered_messages = messages.len() + 1,
                    "Analysis worker send failed; retaining messages for reconnect"
                );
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
        let mut all_succeeded = true;
        let mut first_error = None;
        let previous_status = job.status;
        let mut completed_tasks = 0;
        let mut failed_tasks = 0;

        for task_id in &job.task_ids {
            let Some(task) = self.tasks.get(task_id) else {
                all_succeeded = false;
                continue;
            };

            match task.status {
                proto::AnalysisTaskStatus::Failed => {
                    failed_tasks += 1;
                    has_failed = true;
                    first_error.get_or_insert_with(|| {
                        task.error
                            .clone()
                            .unwrap_or_else(|| format!("task {task_id} failed"))
                    });
                }
                proto::AnalysisTaskStatus::Succeeded => completed_tasks += 1,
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
        if matches!(
            job.status,
            proto::AnalysisJobStatus::Succeeded | proto::AnalysisJobStatus::Failed
        ) && job.elapsed.is_none()
        {
            job.elapsed = Some(job.submitted_at.elapsed());
        }
        if job.status != previous_status {
            let elapsed_ms = job.submitted_at.elapsed().as_secs_f64() * 1000.0;
            match job.status {
                proto::AnalysisJobStatus::Succeeded => info!(%job_id, elapsed_ms, completed_tasks,
                    total_tasks = job.task_ids.len(), "Analysis job succeeded"),
                proto::AnalysisJobStatus::Failed => {
                    warn!(%job_id, elapsed_ms, completed_tasks, failed_tasks,
                    total_tasks = job.task_ids.len(), error = ?job.error, "Analysis job failed")
                }
                _ => debug!(%job_id, status = ?job.status, "Analysis job status changed"),
            }
        }
        let status = job.status;
        let error = job.error.clone();
        // finish_job_span may read job metadata; release its DashMap guard first.
        drop(job);
        if matches!(
            status,
            proto::AnalysisJobStatus::Succeeded | proto::AnalysisJobStatus::Failed
        ) {
            self.finish_job_span(job_id, status, error.as_deref());
        }
    }
}

fn record_task_span(task: &super::TaskState) {
    let span = Span::current();
    span.record("job_id", &task.job_id);
    span.record("stage_id", task.stage_id);
    if let Some(worker_id) = task.assigned_worker {
        span.record("worker_id", worker_id.0);
    }
    span.record("task_kind", tracing::field::debug(task.kind));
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
    if artifacts.is_empty()
        && matches!(
            plan.kind,
            PhysicalTaskKind::FinalAggregate { .. } | PhysicalTaskKind::MergeLimit { .. }
        )
    {
        return Ok(());
    }
    let (shuffle, single_partition) = match &plan.kind {
        PhysicalTaskKind::PartialAggregate {
            shuffle,
            group_exprs,
            ..
        } => (shuffle, group_exprs.is_empty()),
        PhysicalTaskKind::PartialLimit { shuffle, .. }
        | PhysicalTaskKind::FinalAggregateLimit { shuffle, .. } => {
            if shuffle.partition_count != 1 {
                return Err("Limit shuffle producer must have partition_count == 1".into());
            }
            (shuffle, true)
        }
        _ => return Err("Only shuffle producer tasks may report shuffle artifacts".into()),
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
            || (single_partition && artifact.partition_index != 0)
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
        if !artifact.inline_data.is_empty()
            && artifact.inline_data.len() as u64 != artifact.size_bytes
        {
            return Err("Invalid inline shuffle artifact size".into());
        }
    }
    Ok(())
}

fn task_kind_for_plan(kind: &PhysicalTaskKind) -> super::TaskKind {
    match kind {
        PhysicalTaskKind::ScanWrite { .. } => super::TaskKind::ScanWrite,
        PhysicalTaskKind::PartialAggregate { .. } => super::TaskKind::PartialAggregate,
        PhysicalTaskKind::FinalAggregate { .. } => super::TaskKind::FinalAggregate,
        PhysicalTaskKind::PartialLimit { .. } => super::TaskKind::PartialLimit,
        PhysicalTaskKind::FinalAggregateLimit { .. } => super::TaskKind::FinalAggregateLimit,
        PhysicalTaskKind::MergeLimit { .. } => super::TaskKind::MergeLimit,
    }
}

fn validate_task_identity(
    task: &super::TaskState,
    plan: &quark_plan::PhysicalTaskPlan,
) -> Result<(), String> {
    let kind = task_kind_for_plan(&plan.kind);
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
    | PhysicalTaskKind::PartialAggregate { source, .. }
    | PhysicalTaskKind::PartialLimit { source, .. } = &plan.kind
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
