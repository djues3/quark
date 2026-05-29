use quark_core::proto;

use super::TaskState;

pub(super) fn task_summary(task: &TaskState) -> proto::AnalysisTaskSummary {
    proto::AnalysisTaskSummary {
        task_id: task.task_id.clone(),
        status: task.status as i32,
        assigned_worker_id: task.assigned_worker.map(|worker_id| worker_id.0),
        error: task.error.clone(),
        result_size_bytes: task.result_size_bytes,
    }
}
