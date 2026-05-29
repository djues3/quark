use bytes::Bytes;
use quark_client::{BlockWriter, BlockWriterConfig, ClientIdentity, WorkerClient};
use quark_compute::ExecutionTask;
use quark_core::proto;
use quark_core::proto::coordinator_service_client::CoordinatorServiceClient;
use tokio::sync::mpsc;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReceiverStream;
use tonic::async_trait;
use tonic::transport::Channel;
use tracing::{debug, info, warn};
use uuid::Uuid;

use crate::worker::WorkerDaemon;

pub struct AnalysisDaemon {
    worker_id: u64,
    channel: Channel,
    worker_addr: String,
    coordinator_addr: String,
}

#[async_trait]
impl WorkerDaemon for AnalysisDaemon {
    fn name(&self) -> &'static str {
        "analysis_daemon"
    }

    async fn run(self) -> anyhow::Result<()> {
        let (sender, receiver) = mpsc::channel(32);
        sender
            .send(worker_message(proto::worker_to_coordinator::Message::Init(
                proto::WorkerStreamInit {
                    worker_id: self.worker_id,
                },
            )))
            .await?;

        let mut client = CoordinatorServiceClient::new(self.channel.clone());
        let mut stream = client
            .job_execution_stream(ReceiverStream::new(receiver))
            .await?
            .into_inner();

        info!(worker_id = self.worker_id, "Analysis daemon connected");

        while let Some(message) = stream.next().await {
            let message = message?;
            match message.message {
                Some(proto::coordinator_to_worker::Message::ExecuteTask(command)) => {
                    let sender = sender.clone();
                    let worker_addr = self.worker_addr.clone();
                    let coordinator_addr = self.coordinator_addr.clone();
                    let worker_id = self.worker_id;
                    tokio::spawn(async move {
                        if let Err(error) = execute_command(
                            worker_id,
                            worker_addr,
                            coordinator_addr,
                            command,
                            sender.clone(),
                        )
                        .await
                        {
                            warn!(error = %error, "Analysis task failed before reporting result");
                        }
                    });
                }
                Some(proto::coordinator_to_worker::Message::ReplicateBlock(_))
                | Some(proto::coordinator_to_worker::Message::DeleteBlock(_))
                | Some(proto::coordinator_to_worker::Message::RequestFullReport(_)) => {
                    debug!("Ignoring non-analysis command on analysis stream");
                }
                None => {}
            }
        }

        Ok(())
    }
}

impl AnalysisDaemon {
    #[must_use]
    pub fn new(
        worker_id: u64,
        channel: Channel,
        worker_addr: impl Into<String>,
        coordinator_addr: impl Into<String>,
    ) -> Self {
        Self {
            worker_id,
            channel,
            worker_addr: worker_addr.into(),
            coordinator_addr: coordinator_addr.into(),
        }
    }
}

async fn execute_command(
    worker_id: u64,
    worker_addr: String,
    coordinator_addr: String,
    command: proto::ExecuteTaskCommand,
    sender: mpsc::Sender<proto::WorkerToCoordinator>,
) -> anyhow::Result<()> {
    send_task_status(
        &sender,
        &command.task_id,
        proto::task_status_update::Status::Started,
        None,
    )
    .await?;

    let result = execute_command_inner(worker_id, worker_addr, coordinator_addr, &command).await;
    match result {
        Ok(size) => {
            sender
                .send(worker_message(
                    proto::worker_to_coordinator::Message::TaskResult(proto::TaskResult {
                        task_id: command.task_id,
                        result_data: Vec::new(),
                        result_size_bytes: size,
                    }),
                ))
                .await?;
        }
        Err(error) => {
            send_task_status(
                &sender,
                &command.task_id,
                proto::task_status_update::Status::Failed,
                Some(error.to_string()),
            )
            .await?;
        }
    }

    Ok(())
}

async fn execute_command_inner(
    worker_id: u64,
    worker_addr: String,
    coordinator_addr: String,
    command: &proto::ExecuteTaskCommand,
) -> anyhow::Result<u64> {
    let plan = quark_plan::decode_plan(&command.execution_plan)?;
    let input = download_partition(&worker_addr, &command.partition_path).await?;

    let output = quark_compute::execute_task(
        ExecutionTask {
            job_id: command.job_id.clone(),
            task_id: command.task_id.clone(),
            partition_index: command.partition_index,
            partition_path: command.partition_path.clone(),
            plan,
        },
        &input,
    )
    .await?;

    let mut writer = BlockWriter::new(
        BlockWriterConfig::default().with_coordinator(coordinator_addr),
        ClientIdentity::new_worker(worker_id),
    )
    .await?;
    let size = output.bytes.len() as u64;
    writer
        .upload_data(Bytes::from(output.bytes), output.path)
        .await?;

    Ok(size)
}

async fn download_partition(worker_addr: &str, partition_path: &str) -> anyhow::Result<Vec<u8>> {
    let block_uuid = Uuid::parse_str(partition_path)?;
    let mut client = WorkerClient::connect(grpc_endpoint(worker_addr)).await?;
    let mut stream = client
        .download_block(proto::BlockId::from_uuid(block_uuid))
        .await?;
    let mut data = Vec::new();

    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        data.extend_from_slice(&chunk.data);
    }

    Ok(data)
}

async fn send_task_status(
    sender: &mpsc::Sender<proto::WorkerToCoordinator>,
    task_id: &str,
    status: proto::task_status_update::Status,
    error: Option<String>,
) -> anyhow::Result<()> {
    sender
        .send(worker_message(
            proto::worker_to_coordinator::Message::TaskUpdate(proto::TaskStatusUpdate {
                task_id: task_id.to_string(),
                status: status as i32,
                error,
            }),
        ))
        .await?;
    Ok(())
}

fn worker_message(message: proto::worker_to_coordinator::Message) -> proto::WorkerToCoordinator {
    proto::WorkerToCoordinator {
        message: Some(message),
    }
}

fn grpc_endpoint(addr: &str) -> String {
    if addr.contains("://") {
        addr.to_string()
    } else {
        format!("http://{addr}")
    }
}
