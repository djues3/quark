use super::{artifacts::UploadedArtifacts, stream::SharedOutbound};
use quark_core::proto;

pub(super) fn started(outbound: &SharedOutbound, task_id: &str) {
    status(
        outbound,
        task_id,
        proto::task_status_update::Status::Started,
        None,
    );
}
pub(super) fn failed(outbound: &SharedOutbound, task_id: &str, error: anyhow::Error) {
    status(
        outbound,
        task_id,
        proto::task_status_update::Status::Failed,
        Some(format!("{error:#}")),
    );
}
pub(super) fn succeeded(
    outbound: &SharedOutbound,
    task_id: String,
    output: UploadedArtifacts,
    metrics: proto::TaskMetrics,
) {
    outbound.push(worker_message(
        proto::worker_to_coordinator::Message::TaskResult(proto::TaskResult {
            task_id,
            metrics: Some(metrics),
            result_data: Vec::new(),
            result_size_bytes: output.size_bytes,
            shuffle_artifacts: output.shuffle_artifacts,
        }),
    ));
}
fn status(
    outbound: &SharedOutbound,
    task_id: &str,
    status: proto::task_status_update::Status,
    error: Option<String>,
) {
    outbound.push(worker_message(
        proto::worker_to_coordinator::Message::TaskUpdate(proto::TaskStatusUpdate {
            task_id: task_id.to_owned(),
            status: status as i32,
            error,
        }),
    ));
}
pub(super) fn worker_message(
    message: proto::worker_to_coordinator::Message,
) -> proto::WorkerToCoordinator {
    proto::WorkerToCoordinator {
        message: Some(message),
    }
}
