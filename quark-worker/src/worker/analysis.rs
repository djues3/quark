use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Context;
use bytes::Bytes;
use opendal::Operator;
use quark_client::{
    BlockReader, BlockWriter, BlockWriterConfig, ClientIdentity, CoordinatorClient,
};
use quark_compute::PhysicalTaskInput;
use quark_core::proto;
use quark_core::proto::coordinator_service_client::CoordinatorServiceClient;
use quark_plan::{
    LogicalPlan, PhysicalTaskKind, ShuffleInput, SourcePartition, decode_physical_task_plan,
};
use tokio::sync::{Notify, Semaphore, mpsc, oneshot};
use tokio_stream::StreamExt;
use tokio_util::sync::CancellationToken;
use tonic::transport::Channel;
use tonic::{Request, async_trait};
use tracing::{debug, info, warn};
use uuid::Uuid;

use crate::worker::WorkerDaemon;

pub struct AnalysisDaemon {
    worker_id: u64,
    channel: Channel,
    fs: Operator,
    coordinator_addr: String,
    compute_permits: Arc<Semaphore>,
}

/// Bounded retry for connecting to the coordinator, so a transient outage (for
/// example while the coordinator is restarting) does not fail a task that has
/// already read and processed its input.
const CONNECT_RETRIES: u32 = 20;
const CONNECT_RETRY_DELAY: Duration = Duration::from_millis(200);

async fn connect_block_writer(
    coordinator_addr: &str,
    worker_id: u64,
) -> anyhow::Result<BlockWriter> {
    let mut attempt = 0;
    loop {
        match BlockWriter::new(
            BlockWriterConfig::default().with_coordinator(coordinator_addr.to_string()),
            ClientIdentity::new_worker(worker_id),
        )
        .await
        {
            Ok(writer) => return Ok(writer),
            Err(error) => {
                attempt += 1;
                if attempt >= CONNECT_RETRIES {
                    return Err(error.into());
                }
                warn!(
                    error = %error,
                    attempt,
                    "Retrying coordinator connection for block writer"
                );
                tokio::time::sleep(CONNECT_RETRY_DELAY).await;
            }
        }
    }
}

async fn connect_block_reader(
    coordinator_addr: &str,
    worker_id: u64,
) -> anyhow::Result<BlockReader> {
    let mut attempt = 0;
    loop {
        match BlockReader::new(
            coordinator_addr.to_string(),
            ClientIdentity::new_worker(worker_id),
        )
        .await
        {
            Ok(reader) => return Ok(reader),
            Err(error) => {
                attempt += 1;
                if attempt >= CONNECT_RETRIES {
                    return Err(error.into());
                }
                warn!(
                    error = %error,
                    attempt,
                    "Retrying coordinator connection for block reader"
                );
                tokio::time::sleep(CONNECT_RETRY_DELAY).await;
            }
        }
    }
}

/// A persistent, clonable outbound queue shared across stream reconnects.
/// Tasks push reports here; the writer task drives it over the wire and
/// replays anything still buffered after the stream is re-established, so a
/// report is never dropped just because the connection was down.
#[derive(Clone)]
struct SharedOutbound {
    inner: Arc<SharedOutboundInner>,
}

struct SharedOutboundInner {
    queue: Mutex<VecDeque<proto::WorkerToCoordinator>>,
    notify: Notify,
}

impl SharedOutbound {
    fn new() -> Self {
        Self {
            inner: Arc::new(SharedOutboundInner {
                queue: Mutex::new(VecDeque::new()),
                notify: Notify::new(),
            }),
        }
    }

    fn push(&self, message: proto::WorkerToCoordinator) {
        self.inner.queue.lock().unwrap().push_back(message);
        self.inner.notify.notify_one();
    }

    /// Prepends a message (used for the per-connection Init handshake so it is
    /// always the first message the coordinator sees on a fresh stream).
    fn push_front(&self, message: proto::WorkerToCoordinator) {
        self.inner.queue.lock().unwrap().push_front(message);
        self.inner.notify.notify_one();
    }

    /// A stream that drains this queue until the stream is dropped. Recreating
    /// the stream over the same queue is what lets buffered reports survive a
    /// reconnect.
    fn into_stream(self) -> impl tokio_stream::Stream<Item = proto::WorkerToCoordinator> {
        let inner = self.inner.clone();
        async_stream::stream! {
            loop {
                let message = inner.queue.lock().unwrap().pop_front();
                match message {
                    Some(message) => yield message,
                    None => inner.notify.notified().await,
                }
            }
        }
    }
}

enum PumpResult {
    Shutdown,
    Reconnect,
}

/// Owns the bidi job-execution stream. Reconnects (with backoff) whenever the
/// stream is interrupted, re-sends Init, and keeps pumping outbound reports
/// and inbound commands. Without this, a dropped stream would silently strand
/// both task reports and head contexts.
struct StreamWriter {
    worker_id: u64,
    channel: Channel,
    outbound: SharedOutbound,
    inbound: mpsc::Sender<proto::CoordinatorToWorker>,
    shutdown: CancellationToken,
}

impl StreamWriter {
    async fn run(self) {
        let mut retry_delay = Duration::from_millis(200);
        loop {
            if self.shutdown.is_cancelled() {
                return;
            }
            match self.pump().await {
                PumpResult::Shutdown => return,
                PumpResult::Reconnect => {
                    tokio::select! {
                        _ = tokio::time::sleep(retry_delay) => {}
                        _ = self.shutdown.cancelled() => return,
                    }
                    retry_delay = (retry_delay * 2).min(Duration::from_secs(5));
                }
            }
        }
    }

    async fn pump(&self) -> PumpResult {
        let mut client = CoordinatorServiceClient::new(self.channel.clone());
        let outbound = self.outbound.clone();
        self.outbound
            .push_front(worker_message(proto::worker_to_coordinator::Message::Init(
                proto::WorkerStreamInit {
                    worker_id: self.worker_id,
                },
            )));
        let stream = client
            .job_execution_stream(Request::new(outbound.into_stream()))
            .await;
        let mut stream = match stream {
            Ok(stream) => stream.into_inner(),
            Err(error) => {
                warn!(error = %error, "Failed to open analysis stream; reconnecting");
                return PumpResult::Reconnect;
            }
        };

        while !self.shutdown.is_cancelled() {
            tokio::select! {
                incoming = stream.next() => match incoming {
                    Some(Ok(message)) => {
                        if self.inbound.send(message).await.is_err() {
                            return PumpResult::Shutdown;
                        }
                    }
                    Some(Err(error)) => {
                        warn!(error = %error, "Analysis stream error; reconnecting");
                        return PumpResult::Reconnect;
                    }
                    None => {
                        info!("Coordinator closed the analysis stream; reconnecting");
                        return PumpResult::Reconnect;
                    }
                },
            }
        }
        PumpResult::Shutdown
    }
}

#[async_trait]
impl WorkerDaemon for AnalysisDaemon {
    fn name(&self) -> &'static str {
        "analysis_daemon"
    }

    async fn run(self, shutdown: CancellationToken) -> anyhow::Result<()> {
        let outbound = SharedOutbound::new();
        let (inbound_tx, mut inbound_rx) = mpsc::channel::<proto::CoordinatorToWorker>(64);
        let writer = StreamWriter {
            worker_id: self.worker_id,
            channel: self.channel.clone(),
            outbound: outbound.clone(),
            inbound: inbound_tx,
            shutdown: shutdown.clone(),
        };
        tokio::spawn(writer.run());

        // Pending head contexts for multi-block chains, keyed by target task.
        // The daemon registers a channel when a task is dispatched; the
        // coordinator pushes the predecessor's head context over the same
        // stream. Because a head context may arrive before the ExecuteTask
        // that registers the wait (e.g. after a reconnect), contexts that find
        // no registered task are buffered and consumed on dispatch.
        let head_contexts: Arc<Mutex<HashMap<String, oneshot::Sender<proto::HeadContext>>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let buffered_contexts: Arc<Mutex<HashMap<String, proto::HeadContext>>> =
            Arc::new(Mutex::new(HashMap::new()));
        // Tasks the coordinator cancelled; their ExecuteTask is skipped and any
        // registered head-context wait is dropped so blocked tasks release.
        let cancelled: Arc<Mutex<HashSet<String>>> = Arc::new(Mutex::new(HashSet::new()));

        info!(worker_id = self.worker_id, "Analysis daemon connected");

        loop {
            tokio::select! {
                _ = shutdown.cancelled() => {
                    info!("Analysis daemon shutting down");
                    return Ok(());
                }
                message = inbound_rx.recv() => {
                    let Some(message) = message else {
                        info!("Analysis stream writer exited; stopping daemon");
                        return Ok(());
                    };
                    match message.message {
                        Some(proto::coordinator_to_worker::Message::ExecuteTask(command)) => {
                            if cancelled.lock().unwrap().contains(&command.task_id) {
                                debug!(task_id = %command.task_id, "Skipping cancelled task");
                                continue;
                            }
                            let buffered = buffered_contexts
                                .lock()
                                .unwrap()
                                .remove(&command.task_id);
                            let (head_tx, head_rx) = oneshot::channel();
                            if let Some(context) = buffered {
                                // The context arrived before the task was
                                // dispatched; resolve the wait immediately.
                                if head_tx.send(context).is_err() {
                                    debug!(task_id = %command.task_id, "head context receiver already closed");
                                }
                            } else {
                                head_contexts
                                    .lock()
                                    .expect("head context map poisoned")
                                    .insert(command.task_id.clone(), head_tx);
                            }
                            let outbound = outbound.clone();
                            let fs = self.fs.clone();
                            let coordinator_addr = self.coordinator_addr.clone();
                            let worker_id = self.worker_id;
                            let head_contexts = head_contexts.clone();
                            let compute_permits = self.compute_permits.clone();
                            tokio::spawn(async move {
                                if let Err(error) = execute_command(
                                    worker_id,
                                    fs,
                                    coordinator_addr,
                                    command,
                                    outbound,
                                    head_rx,
                                    head_contexts,
                                    compute_permits,
                                )
                                .await
                                {
                                    warn!(error = %error, "Analysis task failed before reporting result");
                                }
                            });
                        }
                        Some(proto::coordinator_to_worker::Message::HeadContext(context)) => {
                            let task_id = context.task_id.clone();
                            let mut contexts = head_contexts.lock().unwrap();
                            if let Some(sender) = contexts.remove(&task_id) {
                                if sender.send(context).is_err() {
                                    debug!(task_id = %task_id, "head context receiver already closed");
                                }
                            } else {
                                drop(contexts);
                                buffered_contexts
                                    .lock()
                                    .unwrap()
                                    .insert(task_id, context);
                            }
                        }
                        Some(proto::coordinator_to_worker::Message::TaskCancelled(command)) => {
                            let task_id = command.task_id.clone();
                            cancelled.lock().unwrap().insert(task_id.clone());
                            head_contexts.lock().unwrap().remove(&task_id);
                            buffered_contexts.lock().unwrap().remove(&task_id);
                            debug!(task_id = %task_id, "Task cancelled by coordinator");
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
        compute_threads: usize,
    ) -> Self {
        Self {
            worker_id,
            channel,
            fs,
            coordinator_addr: coordinator_addr.into(),
            compute_permits: Arc::new(Semaphore::new(compute_threads)),
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn execute_command(
    worker_id: u64,
    fs: Operator,
    coordinator_addr: String,
    command: proto::ExecuteTaskCommand,
    outbound: SharedOutbound,
    head_context: oneshot::Receiver<proto::HeadContext>,
    head_contexts: Arc<Mutex<HashMap<String, oneshot::Sender<proto::HeadContext>>>>,
    compute_permits: Arc<Semaphore>,
) -> anyhow::Result<()> {
    send_task_status(
        &outbound,
        &command.task_id,
        proto::task_status_update::Status::Started,
        None,
    );

    let result = execute_command_inner(
        worker_id,
        &fs,
        &coordinator_addr,
        &command,
        head_context,
        &compute_permits,
    )
    .await;
    head_contexts
        .lock()
        .expect("head context map poisoned")
        .remove(&command.task_id);
    match result {
        Ok(output) => {
            outbound.push(worker_message(
                proto::worker_to_coordinator::Message::TaskResult(proto::TaskResult {
                    task_id: command.task_id,
                    result_data: Vec::new(),
                    result_size_bytes: output.size_bytes,
                    shuffle_artifacts: output.shuffle_artifacts,
                    tail_artifact: output.tail_artifact,
                    csv_column_map: output
                        .csv_column_map
                        .iter()
                        .map(|(name, index)| (name.clone(), *index))
                        .collect(),
                    csv_header_width: output.csv_header_width as u32,
                }),
            ));
        }
        Err(error) => {
            send_task_status(
                &outbound,
                &command.task_id,
                proto::task_status_update::Status::Failed,
                Some(error.to_string()),
            );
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
    permits: &Arc<Semaphore>,
) -> anyhow::Result<ExecutedCommand> {
    let physical_plan = decode_physical_task_plan(&command.execution_plan)?;
    let stage_id = physical_plan.stage_id;
    let task_id = physical_plan.task_id.clone();

    if let PhysicalTaskKind::FinalAggregate { inputs, .. } = &physical_plan.kind {
        let shuffle_inputs = read_shuffle_inputs(coordinator_addr, worker_id, inputs).await?;
        let outputs = run_blocking(permits, move || {
            Ok(quark_compute::execute_physical_task(
                physical_plan,
                PhysicalTaskInput {
                    source: Vec::new(),
                    shuffle_inputs,
                },
            )?)
        })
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

    // Both closures of a two-hop arm need an owned handle on the plan.
    let physical_plan = Arc::new(physical_plan);

    match &physical_plan.kind {
        PhysicalTaskKind::ScanWrite { source, .. } => {
            let block = read_local_partition(fs, &command.partition_path).await?;
            if source.partition_index == 0 {
                // First block has no predecessor; the whole block is the head
                // chunk and serializes with the sink header directly.
                let plan = Arc::clone(&physical_plan);
                let (outputs, tail, csv_column_map) = run_blocking(permits, move || {
                    let PhysicalTaskKind::ScanWrite {
                        input,
                        sink,
                        source,
                    } = &plan.kind
                    else {
                        unreachable!("kind checked before dispatch")
                    };
                    let scan = scan_block_local(input, source, &block)?;
                    let outputs =
                        quark_compute::scan_write_output(sink, stage_id, task_id, scan.rows)?;
                    Ok((outputs, scan.tail.to_vec(), scan.csv_column_map))
                })
                .await?;
                return finish_execution(
                    worker_id,
                    coordinator_addr,
                    command,
                    stage_id,
                    outputs,
                    tail,
                    csv_column_map,
                )
                .await;
            }
            // Hop 1: serialize the eagerly scanned records before waiting on
            // the predecessor, retaining a fallback header if the head is
            // filtered. The scan skeleton takes ownership of the block so it
            // can cross the blocking-pool boundary without copying.
            let plan = Arc::clone(&physical_plan);
            let (owned_scan, records) = run_blocking(permits, move || {
                let PhysicalTaskKind::ScanWrite {
                    input,
                    sink,
                    source,
                } = &plan.kind
                else {
                    unreachable!("kind checked before dispatch")
                };
                let mut scan = scan_block_local(input, source, &block)?;
                let records = quark_compute::serialize_records_chunk(sink, &scan.rows)?;
                // The eager rows are fully consumed; only the scan skeleton
                // survives the head wait.
                scan.rows.clear();
                let parts = scan.into_parts(&block);
                Ok((quark_compute::OwnedBlockScan::new(parts, block), records))
            })
            .await?;
            // Async gap: pure I/O; no blocking-pool thread is held while the
            // predecessor chain resolves.
            let (pred_tail, context_map) =
                await_head_context(head_context, coordinator_addr, worker_id).await?;
            // Hop 2: merge the predecessor's tail into the held head and
            // combine it with the eagerly serialized records.
            let plan = Arc::clone(&physical_plan);
            let (outputs, tail, csv_column_map) = run_blocking(permits, move || {
                let PhysicalTaskKind::ScanWrite {
                    input,
                    sink,
                    source,
                } = &plan.kind
                else {
                    unreachable!("kind checked before dispatch")
                };
                let merged = quark_compute::merge_scan_block(
                    input,
                    owned_scan.as_scan(),
                    &pred_tail,
                    context_map,
                    source.is_last_block,
                )?;
                let outputs = quark_compute::scan_write_output_chunks(
                    sink,
                    stage_id,
                    task_id,
                    merged.rows,
                    records,
                )?;
                Ok((outputs, merged.tail, merged.csv_column_map))
            })
            .await?;
            finish_execution(
                worker_id,
                coordinator_addr,
                command,
                stage_id,
                outputs,
                tail,
                csv_column_map,
            )
            .await
        }
        PhysicalTaskKind::PartialAggregate { source, .. } => {
            let block = read_local_partition(fs, &command.partition_path).await?;
            if source.partition_index == 0 {
                let plan = Arc::clone(&physical_plan);
                let (outputs, tail, csv_column_map) = run_blocking(permits, move || {
                    let PhysicalTaskKind::PartialAggregate {
                        input,
                        group_exprs,
                        aggr_exprs,
                        source,
                        shuffle,
                    } = &plan.kind
                    else {
                        unreachable!("kind checked before dispatch")
                    };
                    let scan = scan_block_local(input, source, &block)?;
                    let records =
                        quark_compute::partial_aggregate(&scan.rows, group_exprs, aggr_exprs)?;
                    let records = quark_compute::merge_shuffle_records(vec![records])?;
                    let records = quark_compute::apply_empty_input_fallback(
                        records,
                        group_exprs,
                        aggr_exprs,
                    )?;
                    let outputs =
                        quark_compute::finish_partial_aggregate(records, shuffle, task_id)?;
                    Ok((outputs, scan.tail.to_vec(), scan.csv_column_map))
                })
                .await?;
                return finish_execution(
                    worker_id,
                    coordinator_addr,
                    command,
                    stage_id,
                    outputs,
                    tail,
                    csv_column_map,
                )
                .await;
            }
            // Hop 1: aggregate the eagerly scanned records before the head
            // wait. The scan skeleton takes ownership of the block so it can
            // cross the blocking-pool boundary without copying.
            let plan = Arc::clone(&physical_plan);
            let (owned_scan, eager_records) = run_blocking(permits, move || {
                let PhysicalTaskKind::PartialAggregate {
                    input,
                    group_exprs,
                    aggr_exprs,
                    source,
                    ..
                } = &plan.kind
                else {
                    unreachable!("kind checked before dispatch")
                };
                let mut scan = scan_block_local(input, source, &block)?;
                let eager = quark_compute::partial_aggregate(&scan.rows, group_exprs, aggr_exprs)?;
                // The eager rows are fully consumed; only the scan skeleton
                // survives the head wait.
                scan.rows.clear();
                let parts = scan.into_parts(&block);
                Ok((quark_compute::OwnedBlockScan::new(parts, block), eager))
            })
            .await?;
            // Async gap: pure I/O; no blocking-pool thread is held while the
            // predecessor chain resolves.
            let (pred_tail, context_map) =
                await_head_context(head_context, coordinator_addr, worker_id).await?;
            // Hop 2: merge the predecessor's tail into the held head and
            // combine the merged rows with the eager aggregation states.
            let plan = Arc::clone(&physical_plan);
            let (outputs, tail, csv_column_map) = run_blocking(permits, move || {
                let PhysicalTaskKind::PartialAggregate {
                    input,
                    group_exprs,
                    aggr_exprs,
                    source,
                    shuffle,
                } = &plan.kind
                else {
                    unreachable!("kind checked before dispatch")
                };
                let merged = quark_compute::merge_scan_block(
                    input,
                    owned_scan.as_scan(),
                    &pred_tail,
                    context_map,
                    source.is_last_block,
                )?;
                let merged_records =
                    quark_compute::partial_aggregate(&merged.rows, group_exprs, aggr_exprs)?;
                // State merging is order-independent; the empty-input fallback
                // is applied exactly once across the split chunks.
                let records =
                    quark_compute::merge_shuffle_records(vec![merged_records, eager_records])?;
                let records =
                    quark_compute::apply_empty_input_fallback(records, group_exprs, aggr_exprs)?;
                let outputs = quark_compute::finish_partial_aggregate(records, shuffle, task_id)?;
                Ok((outputs, merged.tail, merged.csv_column_map))
            })
            .await?;
            finish_execution(
                worker_id,
                coordinator_addr,
                command,
                stage_id,
                outputs,
                tail,
                csv_column_map,
            )
            .await
        }
        PhysicalTaskKind::FinalAggregate { .. } => unreachable!("handled above"),
    }
}

/// Runs a CPU-bound closure on tokio's blocking pool so multi-second scans do
/// not occupy runtime worker threads. A panic inside the closure surfaces as
/// an error (via `JoinError`) and flows through the regular task-failure path
/// instead of silently skipping the Failed report.
///
/// Permits are hop-scoped by design: one is held only while the closure runs
/// and is released during head-context waits. Holding a permit across that
/// wait would deadlock co-located multi-block chains -- successor tasks would
/// pin every permit while waiting on head contexts that only their starved
/// predecessor can produce. Acquisition also happens after the Started status
/// is reported, so the coordinator's watchdog sees queued tasks as running,
/// not stuck.
async fn run_blocking<T: Send + 'static>(
    permits: &Arc<Semaphore>,
    compute: impl FnOnce() -> anyhow::Result<T> + Send + 'static,
) -> anyhow::Result<T> {
    let _permit = Arc::clone(permits)
        .acquire_owned()
        .await
        .context("compute semaphore closed")?;
    tokio::task::spawn_blocking(compute)
        .await
        .context("blocking compute task panicked or was cancelled")?
}

/// Eagerly scans the local block (decode + relational ops) before any
/// head-context wait. The returned scan borrows both the plan and the block.
fn scan_block_local<'a>(
    plan: &'a LogicalPlan,
    source: &SourcePartition,
    block: &'a [u8],
) -> anyhow::Result<quark_compute::BlockScan<'a>> {
    let has_predecessor = source.partition_index > 0;
    Ok(quark_compute::scan_block(
        plan,
        block,
        source.is_last_block,
        has_predecessor,
    )?)
}

/// Awaits the head context pushed by the coordinator and downloads the
/// predecessor's tail artifact. Pure I/O: the CPU-bound head merge runs on
/// the blocking pool afterwards.
async fn await_head_context(
    head_context: oneshot::Receiver<proto::HeadContext>,
    coordinator_addr: &str,
    worker_id: u64,
) -> anyhow::Result<(Vec<u8>, Option<quark_compute::CsvColumnMap>)> {
    let context = head_context
        .await
        .context("head context channel closed before merge (task cancelled or stream lost)")?;
    let pred_tail = if context.tail_path.is_empty() {
        Vec::new()
    } else {
        let mut reader = connect_block_reader(coordinator_addr, worker_id).await?;
        let bytes = reader.read_to_bytes(&context.tail_path).await?;
        // The predecessor reported the tail size with its result; a mismatch
        // means the artifact was truncated or replaced, and merging it would
        // silently corrupt the boundary record.
        if bytes.len() as u64 != context.tail_size_bytes {
            return Err(anyhow::anyhow!(
                "tail artifact {} is {} bytes, expected {}",
                context.tail_path,
                bytes.len(),
                context.tail_size_bytes
            ));
        }
        bytes
    };
    let context_map = if context.csv_column_map.is_empty() {
        None
    } else {
        Some(quark_compute::CsvColumnMap {
            width: context.csv_header_width as usize,
            columns: context.csv_column_map.into_iter().collect(),
        })
    };
    Ok((pred_tail, context_map))
}

async fn finish_execution(
    worker_id: u64,
    coordinator_addr: &str,
    command: &proto::ExecuteTaskCommand,
    stage_id: u32,
    outputs: Vec<quark_compute::TaskOutput>,
    tail: Vec<u8>,
    csv_column_map: Option<quark_compute::CsvColumnMap>,
) -> anyhow::Result<ExecutedCommand> {
    let mut writer = connect_block_writer(coordinator_addr, worker_id).await?;
    let mut size_bytes = 0;
    let mut shuffle_artifacts = Vec::new();
    let mut uploaded_paths: Vec<String> = Vec::new();

    let result = async {
        for output in outputs {
            let output_size = output.bytes.len() as u64;
            let path = output.path.clone();
            writer.upload_data(Bytes::from(output.bytes), &path).await?;
            uploaded_paths.push(path.clone());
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
            uploaded_paths.push(path.clone());
            Some(proto::TailArtifact {
                path,
                size_bytes: tail_size,
            })
        };

        let csv_header_width = csv_column_map.as_ref().map_or(0, |map| map.width);
        Ok(ExecutedCommand {
            size_bytes,
            shuffle_artifacts,
            tail_artifact,
            csv_column_map: csv_column_map.map(|map| map.columns).unwrap_or_default(),
            csv_header_width,
        }) as Result<ExecutedCommand, anyhow::Error>
    }
    .await;

    if let Err(error) = &result {
        // Remove artifacts uploaded before the failure so a retried attempt
        // cannot collide with leftovers and successors never read a partial
        // file.
        cleanup_uploaded_artifacts(coordinator_addr, worker_id, &uploaded_paths).await;
        return Err(anyhow::anyhow!("{error}"));
    }

    result
}

/// Best-effort deletion of analysis artifacts uploaded during a failed
/// execution attempt.
async fn cleanup_uploaded_artifacts(coordinator_addr: &str, worker_id: u64, paths: &[String]) {
    if paths.is_empty() {
        return;
    }
    let Ok(mut client) = CoordinatorClient::connect(
        coordinator_addr.to_string(),
        ClientIdentity::new_worker(worker_id),
    )
    .await
    else {
        return;
    };
    for path in paths {
        if let Err(error) = client.delete(path, false).await {
            warn!(path = %path, error = %error, "Failed to clean up partial analysis artifact");
        }
    }
}

#[derive(Debug)]
struct ExecutedCommand {
    size_bytes: u64,
    shuffle_artifacts: Vec<proto::ShuffleArtifact>,
    tail_artifact: Option<proto::TailArtifact>,
    csv_column_map: Vec<(String, u32)>,
    csv_header_width: usize,
}

async fn read_shuffle_inputs(
    coordinator_addr: &str,
    worker_id: u64,
    inputs: &[ShuffleInput],
) -> anyhow::Result<Vec<Vec<u8>>> {
    let mut reader = connect_block_reader(coordinator_addr, worker_id).await?;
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

fn send_task_status(
    outbound: &SharedOutbound,
    task_id: &str,
    status: proto::task_status_update::Status,
    error: Option<String>,
) {
    outbound.push(worker_message(
        proto::worker_to_coordinator::Message::TaskUpdate(proto::TaskStatusUpdate {
            task_id: task_id.to_string(),
            status: status as i32,
            error,
        }),
    ));
}

fn worker_message(message: proto::worker_to_coordinator::Message) -> proto::WorkerToCoordinator {
    proto::WorkerToCoordinator {
        message: Some(message),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tokio::sync::Semaphore;

    use super::run_blocking;

    /// A panic inside a compute hop must surface as an error so the task
    /// reports Failed instead of leaving the coordinator to the watchdog.
    #[tokio::test]
    async fn panicking_compute_hop_surfaces_as_error() {
        let permits = Arc::new(Semaphore::new(1));
        let error = run_blocking(&permits, || -> anyhow::Result<()> { panic!("boom") })
            .await
            .unwrap_err();
        let message = format!("{error:#}");
        assert!(message.contains("boom"), "unexpected error: {message}");
        // The permit is released after the panicking hop resolves.
        assert_eq!(permits.available_permits(), 1);
    }
}
