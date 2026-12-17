use quark_core::proto;

use super::TaskState;

pub(super) fn task_summary(task: &TaskState) -> proto::AnalysisTaskSummary {
    proto::AnalysisTaskSummary {
        task_id: task.task_id.clone(),
        stage_id: task.stage_id,
        attempts: task.attempts,
        metrics: task.metrics,
        status: task.status as i32,
        assigned_worker_id: task.assigned_worker.map(|worker_id| worker_id.0),
        error: task.error.clone(),
        result_size_bytes: task.result_size_bytes,
    }
}

impl super::JobState {
    /// Aggregate the accepted result of each task exactly once, even after
    /// worker reconnects. Never sum elapsed wall time across workers.
    pub(crate) fn query_metrics(
        &self,
        tasks: &[proto::AnalysisTaskSummary],
    ) -> proto::QueryMetrics {
        let mut workers = std::collections::BTreeMap::new();
        let mut totals = proto::TaskMetrics::default();
        let mut retries = 0u32;
        for task in tasks {
            retries = retries.saturating_add(task.attempts.saturating_sub(1));
            let Some(metrics) = task.metrics else {
                continue;
            };
            accumulate(&mut totals, metrics);
            if let Some(worker_id) = task.assigned_worker_id {
                let worker = workers
                    .entry(worker_id)
                    .or_insert_with(|| proto::WorkerMetrics {
                        worker_id,
                        ..Default::default()
                    });
                worker.completed_tasks += 1;
                accumulate(worker.totals.get_or_insert_default(), metrics);
            }
        }
        proto::QueryMetrics {
            elapsed_us: self
                .elapsed
                .unwrap_or_else(|| self.submitted_at.elapsed())
                .as_micros() as u64,
            total_row_groups: self.total_row_groups,
            pruned_row_groups: self.pruned_row_groups,
            retries,
            totals: Some(totals),
            workers: workers.into_values().collect(),
        }
    }
}

fn accumulate(sum: &mut proto::TaskMetrics, task: proto::TaskMetrics) {
    sum.execution_time_us = sum.execution_time_us.saturating_add(task.execution_time_us);
    sum.compute_time_us = sum.compute_time_us.saturating_add(task.compute_time_us);
    sum.queue_time_us = sum.queue_time_us.saturating_add(task.queue_time_us);
    sum.scan_rows = sum.scan_rows.saturating_add(task.scan_rows);
    sum.output_rows = sum.output_rows.saturating_add(task.output_rows);
    sum.local_bytes_read = sum.local_bytes_read.saturating_add(task.local_bytes_read);
    sum.remote_bytes_read = sum.remote_bytes_read.saturating_add(task.remote_bytes_read);
    sum.shuffle_bytes_read = sum
        .shuffle_bytes_read
        .saturating_add(task.shuffle_bytes_read);
    sum.shuffle_bytes_written = sum
        .shuffle_bytes_written
        .saturating_add(task.shuffle_bytes_written);
    sum.shuffle_rows_read = sum.shuffle_rows_read.saturating_add(task.shuffle_rows_read);
    sum.shuffle_rows_written = sum
        .shuffle_rows_written
        .saturating_add(task.shuffle_rows_written);
}
