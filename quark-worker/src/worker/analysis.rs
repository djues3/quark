use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use anyhow::Context;
use bytes::Bytes;
use opendal::Operator;
use quark_client::{BlockReader, BlockWriter, BlockWriterConfig, ClientIdentity};
use quark_compute::PhysicalTaskInput;
use quark_core::proto;
use quark_core::proto::coordinator_service_client::CoordinatorServiceClient;
use quark_plan::{
    LogicalPlan, PhysicalTaskKind, ShuffleInput, SourcePartition, decode_physical_task_plan,
};
use tokio::sync::{mpsc, oneshot};
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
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

    async fn run(self, shutdown: CancellationToken) -> anyhow::Result<()> {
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

        // Pending head contexts for multi-block chains, keyed by target task.
        // The daemon registers a channel when a task is dispatched; the
        // coordinator pushes the predecessor's head context over the same
        // stream, so ordering guarantees registration happens first.
        let head_contexts: Arc<Mutex<HashMap<String, oneshot::Sender<proto::HeadContext>>>> =
            Arc::new(Mutex::new(HashMap::new()));

        loop {
            tokio::select! {
                _ = shutdown.cancelled() => {
                    info!("Analysis daemon shutting down");
                    return Ok(());
                }
                message = stream.next() => {
                    let Some(message) = message else {
                        info!("Coordinator closed the analysis stream; stopping");
                        return Ok(());
                    };
                    let message = message?;
                    match message.message {
                        Some(proto::coordinator_to_worker::Message::ExecuteTask(command)) => {
                            let (head_tx, head_rx) = oneshot::channel();
                            head_contexts
                                .lock()
                                .expect("head context map poisoned")
                                .insert(command.task_id.clone(), head_tx);
                            let sender = sender.clone();
                            let fs = self.fs.clone();
                            let coordinator_addr = self.coordinator_addr.clone();
                            let worker_id = self.worker_id;
                            let head_contexts = head_contexts.clone();
                            tokio::spawn(async move {
                                // TODO handle analysis failure
                                if let Err(error) = execute_command(
                                    worker_id,
                                    fs,
                                    coordinator_addr,
                                    command,
                                    sender,
                                    head_rx,
                                    head_contexts,
                                )
                                .await
                                {
                                    warn!(error = %error, "Analysis task failed before reporting result");
                                }
                            });
                        }
                        Some(proto::coordinator_to_worker::Message::HeadContext(context)) => {
                            let task_id = context.task_id.clone();
                            if let Some(sender) = head_contexts
                                .lock()
                                .expect("head context map poisoned")
                                .remove(&task_id)
                            {
                                if sender.send(context).is_err() {
                                    debug!(task_id = %task_id, "head context receiver already closed");
                                }
                            } else {
                                warn!(task_id = %task_id, "head context for unknown or finished task");
                            }
                        }
                        Some(proto::coordinator_to_worker::Message::ReplicateBlock(_))
                        | Some(proto::coordinator_to_worker::Message::DeleteBlock(_))
                        | Some(proto::coordinator_to_worker::Message::RequestFullReport(_)) => {
                            debug!("Ignoring non-analysis command on analysis stream");
                        }
                        None => {}
                    }
                }
            }
        }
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
    head_context: oneshot::Receiver<proto::HeadContext>,
    head_contexts: Arc<Mutex<HashMap<String, oneshot::Sender<proto::HeadContext>>>>,
) -> anyhow::Result<()> {
    send_task_status(
        &sender,
        &command.task_id,
        proto::task_status_update::Status::Started,
        None,
    )
    .await?;

    let result =
        execute_command_inner(worker_id, &fs, &coordinator_addr, &command, head_context).await;
    head_contexts
        .lock()
        .expect("head context map poisoned")
        .remove(&command.task_id);
    match result {
        Ok(output) => {
            sender
                .send(worker_message(
                    proto::worker_to_coordinator::Message::TaskResult(proto::TaskResult {
                        task_id: command.task_id,
                        result_data: Vec::new(),
                        result_size_bytes: output.size_bytes,
                        shuffle_artifacts: output.shuffle_artifacts,
                        tail_artifact: output.tail_artifact,
                        csv_column_map: output.csv_column_map,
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
    fs: &Operator,
    coordinator_addr: &str,
    command: &proto::ExecuteTaskCommand,
    head_context: oneshot::Receiver<proto::HeadContext>,
) -> anyhow::Result<ExecutedCommand> {
    let physical_plan = decode_physical_task_plan(&command.execution_plan)?;
    let stage_id = physical_plan.stage_id;
    let task_id = physical_plan.task_id.clone();

    if let PhysicalTaskKind::FinalAggregate { inputs, .. } = &physical_plan.kind {
        let shuffle_inputs = read_shuffle_inputs(coordinator_addr, worker_id, inputs).await?;
        let outputs = quark_compute::execute_physical_task(
            physical_plan,
            PhysicalTaskInput {
                source: Vec::new(),
                shuffle_inputs,
            },
        )
        .await?;
        return finish_execution(
            worker_id,
            coordinator_addr,
            command,
            stage_id,
            outputs,
            Vec::new(),
            None,
        )
        .await;
    }

    match &physical_plan.kind {
        PhysicalTaskKind::ScanWrite {
            input: plan,
            sink,
            source,
        } => {
            let merged = scan_and_merge(
                plan,
                source,
                fs,
                coordinator_addr,
                worker_id,
                command,
                head_context,
            )
            .await?;
            let outputs = quark_compute::scan_write_output(sink, stage_id, task_id, merged.rows)?;
            finish_execution(
                worker_id,
                coordinator_addr,
                command,
                stage_id,
                outputs,
                merged.tail,
                merged.csv_column_map,
            )
            .await
        }
        PhysicalTaskKind::PartialAggregate {
            input: plan,
            group_exprs,
            aggr_exprs,
            source,
            shuffle,
        } => {
            let merged = scan_and_merge(
                plan,
                source,
                fs,
                coordinator_addr,
                worker_id,
                command,
                head_context,
            )
            .await?;
            let outputs = quark_compute::partial_aggregate_outputs(
                group_exprs,
                aggr_exprs,
                shuffle,
                task_id,
                merged.rows,
            )?;
            finish_execution(
                worker_id,
                coordinator_addr,
                command,
                stage_id,
                outputs,
                merged.tail,
                merged.csv_column_map,
            )
            .await
        }
        PhysicalTaskKind::FinalAggregate { .. } => unreachable!("handled above"),
    }
}

/// Scans the block and, when the block has a predecessor, merges the head
/// context pushed by the coordinator before producing the task's rows.
async fn scan_and_merge(
    plan: &LogicalPlan,
    source: &SourcePartition,
    fs: &Operator,
    coordinator_addr: &str,
    worker_id: u64,
    command: &proto::ExecuteTaskCommand,
    head_context: oneshot::Receiver<proto::HeadContext>,
) -> anyhow::Result<quark_compute::MergedBlock> {
    let block = read_local_partition(fs, &command.partition_path).await?;
    let has_predecessor = source.partition_index > 0;
    let scan = quark_compute::scan_block(plan, &block, source.is_last_block, has_predecessor)?;
    if !has_predecessor {
        return Ok(quark_compute::MergedBlock {
            rows: scan.rows,
            tail: scan.tail,
            csv_column_map: scan.csv_column_map,
        });
    }

    let context = head_context
        .await
        .context("head context channel closed before merge")?;
    let pred_tail = if context.tail_path.is_empty() {
        Vec::new()
    } else {
        let mut reader = BlockReader::new(
            coordinator_addr.to_string(),
            ClientIdentity::new_worker(worker_id),
        )
        .await?;
        reader.read_to_bytes(&context.tail_path).await?
    };
    let context_map = if context.csv_column_map.is_empty() {
        None
    } else {
        Some(context.csv_column_map.into_iter().collect())
    };
    quark_compute::merge_scan_block(plan, scan, &pred_tail, context_map, source.is_last_block)
        .map_err(anyhow::Error::from)
}

async fn finish_execution(
    worker_id: u64,
    coordinator_addr: &str,
    command: &proto::ExecuteTaskCommand,
    stage_id: u32,
    outputs: Vec<quark_compute::TaskOutput>,
    tail: Vec<u8>,
    csv_column_map: Option<Vec<(String, u32)>>,
) -> anyhow::Result<ExecutedCommand> {
    let mut writer = BlockWriter::new(
        BlockWriterConfig::default().with_coordinator(coordinator_addr.to_string()),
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

        if let Some(partition_index) = output.shuffle_partition {
            shuffle_artifacts.push(proto::ShuffleArtifact {
                stage_id,
                partition_index,
                path,
                size_bytes: output_size,
            });
        }
    }

    let tail_artifact = if tail.is_empty() {
        None
    } else {
        let path = format!(
            "/_quark/analysis/{}/tails/part-{}",
            command.job_id, command.partition_index
        );
        let tail_size = tail.len() as u64;
        writer.upload_data(Bytes::from(tail), &path).await?;
        Some(proto::TailArtifact {
            path,
            size_bytes: tail_size,
        })
    };

    Ok(ExecutedCommand {
        size_bytes,
        shuffle_artifacts,
        tail_artifact,
        csv_column_map: csv_column_map.unwrap_or_default().into_iter().collect(),
    })
}

#[derive(Debug)]
struct ExecutedCommand {
    size_bytes: u64,
    shuffle_artifacts: Vec<proto::ShuffleArtifact>,
    tail_artifact: Option<proto::TailArtifact>,
    csv_column_map: HashMap<String, u32>,
}

async fn read_shuffle_inputs(
    coordinator_addr: &str,
    worker_id: u64,
    inputs: &[ShuffleInput],
) -> anyhow::Result<Vec<Vec<u8>>> {
    let mut reader = BlockReader::new(
        coordinator_addr.to_string(),
        ClientIdentity::new_worker(worker_id),
    )
    .await?;
    let mut shuffle_inputs = Vec::with_capacity(inputs.len());
    for input in inputs {
        shuffle_inputs.push(reader.read_to_bytes(&input.path).await?);
    }
    Ok(shuffle_inputs)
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
