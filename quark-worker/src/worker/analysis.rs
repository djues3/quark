use anyhow::Context;
use bytes::Bytes;
use opendal::Operator;
use quark_client::{BlockReader, BlockWriter, BlockWriterConfig, ClientIdentity};
use quark_compute::PhysicalTaskInput;
use quark_core::proto;
use quark_core::proto::coordinator_service_client::CoordinatorServiceClient;
use quark_plan::{PhysicalTaskKind, decode_physical_task_plan};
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
    fs: Operator,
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
                    let fs = self.fs.clone();
                    let coordinator_addr = self.coordinator_addr.clone();
                    let worker_id = self.worker_id;
                    tokio::spawn(async move {
                        if let Err(error) = execute_command(
                            worker_id,
                            fs,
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
        fs: Operator,
        coordinator_addr: impl Into<String>,
    ) -> Self {
        Self {
            worker_id,
            channel,
            fs,
            coordinator_addr: coordinator_addr.into(),
        }
    }
}

async fn execute_command(
    worker_id: u64,
    fs: Operator,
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

    let result = execute_command_inner(worker_id, fs, coordinator_addr, &command).await;
    match result {
        Ok(output) => {
            sender
                .send(worker_message(
                    proto::worker_to_coordinator::Message::TaskResult(proto::TaskResult {
                        task_id: command.task_id,
                        result_data: Vec::new(),
                        result_size_bytes: output.size_bytes,
                        shuffle_artifacts: output.shuffle_artifacts,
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
    fs: Operator,
    coordinator_addr: String,
    command: &proto::ExecuteTaskCommand,
) -> anyhow::Result<ExecutedCommand> {
    let physical_plan = decode_physical_task_plan(&command.execution_plan)?;
    let input = physical_input(
        &fs,
        &coordinator_addr,
        worker_id,
        &physical_plan.kind,
        command,
    )
    .await?;
    let stage_id = physical_plan.stage_id;
    let outputs = quark_compute::execute_physical_task(physical_plan, input).await?;

    let mut writer = BlockWriter::new(
        BlockWriterConfig::default().with_coordinator(coordinator_addr),
        ClientIdentity::new_worker(worker_id),
    )
    .await?;
    let mut size_bytes = 0;
    let mut shuffle_artifacts = Vec::new();
    for output in outputs {
        let output_size = output.bytes.len() as u64;
        let path = output.path.clone();
        writer.upload_data(Bytes::from(output.bytes), &path).await?;
        size_bytes += output_size;

        if matches!(output.format, quark_compute::TaskOutputFormat::JsonLines)
            && path.contains("/shuffle/")
        {
            shuffle_artifacts.push(proto::ShuffleArtifact {
                stage_id,
                partition_index: command.partition_index,
                path,
                size_bytes: output_size,
            });
        }
    }

    Ok(ExecutedCommand {
        size_bytes,
        shuffle_artifacts,
    })
}

#[derive(Debug)]
struct ExecutedCommand {
    size_bytes: u64,
    shuffle_artifacts: Vec<proto::ShuffleArtifact>,
}

async fn physical_input(
    fs: &Operator,
    coordinator_addr: &str,
    worker_id: u64,
    kind: &PhysicalTaskKind,
    command: &proto::ExecuteTaskCommand,
) -> anyhow::Result<PhysicalTaskInput> {
    match kind {
        PhysicalTaskKind::ScanWrite { .. } | PhysicalTaskKind::PartialAggregate { .. } => {
            Ok(PhysicalTaskInput {
                source: read_local_partition(fs, &command.partition_path).await?,
                shuffle_inputs: Vec::new(),
            })
        }
        PhysicalTaskKind::FinalAggregate { inputs, .. } => {
            let mut reader = BlockReader::new(
                coordinator_addr.to_string(),
                ClientIdentity::new_worker(worker_id),
            )
            .await?;
            let mut shuffle_inputs = Vec::with_capacity(inputs.len());
            for input in inputs {
                shuffle_inputs.push(reader.read_to_bytes(&input.path).await?);
            }
            Ok(PhysicalTaskInput {
                source: Vec::new(),
                shuffle_inputs,
            })
        }
    }
}

async fn read_local_partition(fs: &Operator, partition_path: &str) -> anyhow::Result<Vec<u8>> {
    let block_uuid = Uuid::parse_str(partition_path)
        .with_context(|| format!("partition path `{partition_path}` is not a valid block UUID"))?;
    let path = block_uuid.to_string();
    let data = fs
        .read(&path)
        .await
        .with_context(|| format!("failed to read local analysis block `{block_uuid}`"))?;

    Ok(data.to_vec())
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
