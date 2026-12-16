//! Synchronous local task driver over decoded batches and in-memory artifacts.
//! Acquisition, byte framing, and source ordering stay with callers. Each Partial
//! task executes one tree over its supplied source, giving aggregation one
//! accumulation lifecycle and applying global empty-input behavior only once.
//! No artifacts are returned until execution and encoding have fully succeeded.

use crate::{
    Result,
    error::ComputeError,
    exec::{ExecutionPlan, source::BatchSource},
    input::concat::ConcatSource,
    ipc::{IpcBatchSource, encode_stream},
    output::{discard_batches, encode_batches},
    physical::{
        TaskInput, TaskOutput, lower_final_aggregate_limit_task, lower_final_task, lower_task,
    },
    shuffle::{ShufflePartitioner, partition_path},
};
use arrow::array::RecordBatch;
use bytes::Bytes;
use quark_plan::{PhysicalTaskKind, PhysicalTaskPlan, Sink};
use std::collections::BTreeMap;

/// Default batch size used for worker task execution and plan display.
pub const DEFAULT_BATCH_SIZE: usize = 8192;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ArtifactFormat {
    ArrowIpc,
    JsonLines,
    Csv,
    Text,
}

/// Engine-neutral metadata: no Arrow arrays or operator internals cross this seam.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArtifactMetadata {
    pub path: String,
    pub format: ArtifactFormat,
    pub byte_size: u64,
    pub row_count: usize,
    pub shuffle_partition: Option<u32>,
}

#[derive(Clone, Debug)]
pub struct TaskArtifact {
    pub metadata: ArtifactMetadata,
    pub bytes: Bytes,
}

/// Result of executing a terminal sink task (`ScanWrite`, `FinalAggregate`, `MergeLimit`).
#[derive(Clone, Debug)]
pub enum SinkOutput {
    Saved(TaskArtifact),
    Discarded { row_count: usize },
}

impl SinkOutput {
    #[must_use]
    pub fn row_count(&self) -> usize {
        match self {
            Self::Saved(artifact) => artifact.metadata.row_count,
            Self::Discarded { row_count } => *row_count,
        }
    }

    #[must_use]
    pub fn into_artifact(self) -> Option<TaskArtifact> {
        match self {
            Self::Saved(artifact) => Some(artifact),
            Self::Discarded { .. } => None,
        }
    }
}

impl TaskArtifact {
    fn new(
        path: String,
        format: ArtifactFormat,
        bytes: Bytes,
        row_count: usize,
        shuffle_partition: Option<u32>,
    ) -> Self {
        Self {
            metadata: ArtifactMetadata {
                path,
                format,
                byte_size: bytes.len() as u64,
                row_count,
                shuffle_partition,
            },
            bytes,
        }
    }
}

/// Executes one Partial task over decoded source rows. The caller supplies the
/// input order, optionally composing sources with `input::concat::ConcatSource`.
/// A zero-column batch can contain rows and is not an absent input. Emits at most one
/// complete IPC artifact per nonempty destination, in partition-index order.
pub fn run_partial(
    task: &PhysicalTaskPlan,
    source: Box<dyn BatchSource>,
    batch_size: usize,
) -> Result<Vec<TaskArtifact>> {
    if !matches!(task.kind, PhysicalTaskKind::PartialAggregate { .. }) {
        return Err(ComputeError::PlanError(
            "Expected a PartialAggregate task".into(),
        ));
    }
    let compiled = lower_task(task, TaskInput::Scan(source), batch_size)?;
    let TaskOutput::Shuffle(shuffle) = &compiled.output else {
        unreachable!("Partial tasks route to shuffle");
    };
    let layout = compiled
        .state_layout()
        .expect("Partial tasks have aggregate layouts");
    let partitioner = ShufflePartitioner::try_new(layout.clone(), shuffle.partition_count)?;
    // Validate path metadata before opening sources, even for empty tasks.
    partition_path(shuffle, 0, &task.task_id)?;
    let mut destinations: BTreeMap<u32, Vec<RecordBatch>> = BTreeMap::new();
    for batch in compiled.root.execute()? {
        for partition in partitioner.partition(&batch?)? {
            destinations
                .entry(partition.partition_index)
                .or_default()
                .push(partition.batch);
        }
    }
    destinations
        .into_iter()
        .map(|(partition, batches)| {
            let row_count = batches.iter().try_fold(0usize, |count, batch| {
                count
                    .checked_add(batch.num_rows())
                    .ok_or_else(|| ComputeError::PlanError("Shuffle row count overflow".into()))
            })?;
            let bytes = encode_stream(layout.schema(), batches.into_iter().map(Ok))?;
            Ok(TaskArtifact::new(
                partition_path(shuffle, partition, &task.task_id)?,
                ArtifactFormat::ArrowIpc,
                bytes,
                row_count,
                Some(partition),
            ))
        })
        .collect()
}

/// Decodes all producer artifacts into one positional state stream and executes
/// Final exactly once. Empty input is supported without inventing input artifacts.
/// Callers execute global aggregation only at its owning destination (partition
/// zero); invoking empty global reducers elsewhere would emit extra identities.
pub fn run_final(
    task: &PhysicalTaskPlan,
    artifacts: Vec<Bytes>,
    batch_size: usize,
) -> Result<SinkOutput> {
    let compiled = lower_final_task(
        task,
        |schema| {
            let sources = artifacts
                .into_iter()
                .map(|bytes| Ok(Box::new(IpcBatchSource::try_new(bytes)?) as Box<dyn BatchSource>))
                .collect::<Result<Vec<_>>>()?;
            Ok(Box::new(ConcatSource::try_new(schema, sources)?) as Box<dyn BatchSource>)
        },
        batch_size,
    )?;
    execute_task_sink(task, compiled)
}

/// Runs a scan/write task with the same batch sink used by Final tasks.
pub fn run_scan(
    task: &PhysicalTaskPlan,
    source: Box<dyn BatchSource>,
    batch_size: usize,
) -> Result<SinkOutput> {
    if !matches!(task.kind, PhysicalTaskKind::ScanWrite { .. }) {
        return Err(ComputeError::PlanError("Expected a ScanWrite task".into()));
    }
    execute_task_sink(task, lower_task(task, TaskInput::Scan(source), batch_size)?)
}

/// Runs a Stage 0 PartialLimit task (scan + local TopK or Limit), emitting 0 or 1
/// Arrow IPC shuffle artifact on partition 0.
pub fn run_partial_limit(
    task: &PhysicalTaskPlan,
    source: Box<dyn BatchSource>,
    batch_size: usize,
) -> Result<Vec<TaskArtifact>> {
    if !matches!(task.kind, PhysicalTaskKind::PartialLimit { .. }) {
        return Err(ComputeError::PlanError(
            "Expected a PartialLimit task".into(),
        ));
    }
    let compiled = lower_task(task, TaskInput::Scan(source), batch_size)?;
    encode_single_partition_shuffle(task, compiled)
}

/// Runs a Stage 1 FinalAggregateLimit task (final hash aggregate + local TopK or Limit),
/// emitting 0 or 1 Arrow IPC shuffle artifact on partition 0.
pub fn run_final_aggregate_limit(
    task: &PhysicalTaskPlan,
    artifacts: Vec<Bytes>,
    batch_size: usize,
) -> Result<Vec<TaskArtifact>> {
    let compiled = lower_final_aggregate_limit_task(
        task,
        |schema| {
            let sources = artifacts
                .into_iter()
                .map(|bytes| Ok(Box::new(IpcBatchSource::try_new(bytes)?) as Box<dyn BatchSource>))
                .collect::<Result<Vec<_>>>()?;
            Ok(Box::new(ConcatSource::try_new(schema, sources)?) as Box<dyn BatchSource>)
        },
        batch_size,
    )?;
    encode_single_partition_shuffle(task, compiled)
}

/// Runs a final single-partition MergeLimit task consuming Arrow IPC shuffle artifacts
/// and writing the final sink.
pub fn run_merge_limit(
    task: &PhysicalTaskPlan,
    artifacts: Vec<Bytes>,
    batch_size: usize,
) -> Result<SinkOutput> {
    let PhysicalTaskKind::MergeLimit { input_schema, .. } = &task.kind else {
        return Err(ComputeError::PlanError("Expected a MergeLimit task".into()));
    };
    let schema = crate::schema::to_arrow_schema(input_schema);
    let sources = artifacts
        .into_iter()
        .map(|bytes| Ok(Box::new(IpcBatchSource::try_new(bytes)?) as Box<dyn BatchSource>))
        .collect::<Result<Vec<_>>>()?;
    let concat = ConcatSource::try_new(schema, sources)?;
    let compiled = lower_task(task, TaskInput::PartialStates(Box::new(concat)), batch_size)?;
    execute_task_sink(task, compiled)
}

fn encode_single_partition_shuffle(
    task: &PhysicalTaskPlan,
    compiled: crate::physical::ExecutionTask,
) -> Result<Vec<TaskArtifact>> {
    let TaskOutput::Shuffle(shuffle) = &compiled.output else {
        return Err(ComputeError::PlanError("Expected a shuffle task".into()));
    };
    if shuffle.partition_count != 1 {
        return Err(ComputeError::PlanError(
            "Single-partition shuffle requires partition_count == 1".into(),
        ));
    }
    let path = partition_path(shuffle, 0, &task.task_id)?;
    let schema = compiled.root.schema();
    let mut batches = Vec::new();
    let mut row_count = 0usize;
    for batch in compiled.root.execute()? {
        let batch = batch?;
        if batch.num_rows() == 0 {
            continue;
        }
        row_count = row_count
            .checked_add(batch.num_rows())
            .ok_or_else(|| ComputeError::PlanError("Shuffle row count overflow".into()))?;
        batches.push(batch);
    }
    if row_count == 0 {
        return Ok(Vec::new());
    }
    let bytes = encode_stream(schema, batches.into_iter().map(Ok))?;
    Ok(vec![TaskArtifact::new(
        path,
        ArtifactFormat::ArrowIpc,
        bytes,
        row_count,
        Some(0),
    )])
}

fn execute_task_sink(
    task: &PhysicalTaskPlan,
    compiled: crate::physical::ExecutionTask,
) -> Result<SinkOutput> {
    let TaskOutput::Sink(sink) = &compiled.output else {
        return Err(ComputeError::PlanError("Expected a sink task".into()));
    };
    match sink {
        Sink::Save { path, format } => {
            let encoded =
                encode_batches(compiled.root.schema(), compiled.root.execute()?, *format)?;
            let (artifact_format, extension) = match format {
                quark_plan::OutputFormat::JsonLines => (ArtifactFormat::JsonLines, "jsonl"),
                quark_plan::OutputFormat::Csv => (ArtifactFormat::Csv, "csv"),
                quark_plan::OutputFormat::Text => (ArtifactFormat::Text, "txt"),
            };
            Ok(SinkOutput::Saved(TaskArtifact::new(
                format!(
                    "{}/stage-{}-{}.{}",
                    path.trim_end_matches('/'),
                    task.stage_id,
                    task.task_id,
                    extension
                ),
                artifact_format,
                encoded.bytes,
                encoded.row_count,
                None,
            )))
        }
        Sink::Discard => {
            let row_count = discard_batches(compiled.root.schema(), compiled.root.execute()?)?;
            Ok(SinkOutput::Discarded { row_count })
        }
    }
}
