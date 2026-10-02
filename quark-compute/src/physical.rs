use quark_plan::{
    AggregateExpr, Expr, OutputFormat, PhysicalTaskKind, PhysicalTaskPlan, ShuffleSpec, Sink,
};

use crate::aggregate::{
    ShuffleRecord, apply_empty_input_fallback, final_aggregate, merge_shuffle_records,
    partial_aggregate, partition_shuffle_records, serialize_shuffle_records,
};
use crate::error::Result;
use crate::logical::execute_logical_plan;
use crate::output::{serialize_rows, serialize_rows_header, serialize_rows_without_header};
use crate::row::Row;
use crate::types::{PhysicalTaskInput, TaskOutput, TaskOutputFormat};

pub fn execute_physical_task(
    task: PhysicalTaskPlan,
    input: PhysicalTaskInput,
) -> Result<Vec<TaskOutput>> {
    match task.kind {
        PhysicalTaskKind::ScanWrite {
            input: plan, sink, ..
        } => {
            let rows = execute_logical_plan(&plan, &input.source)?;
            scan_write_output(&sink, task.stage_id, task.task_id, rows)
        }
        PhysicalTaskKind::PartialAggregate {
            input: plan,
            group_exprs,
            aggr_exprs,
            shuffle,
            ..
        } => {
            let rows = execute_logical_plan(&plan, &input.source)?;
            partial_aggregate_outputs(&group_exprs, &aggr_exprs, &shuffle, task.task_id, rows)
        }
        PhysicalTaskKind::FinalAggregate {
            group_exprs,
            aggr_exprs,
            inputs: _,
            sink,
            ..
        } => {
            let rows = final_aggregate(&input.shuffle_inputs, &group_exprs, &aggr_exprs)?;
            scan_write_output(&sink, task.stage_id, task.task_id, rows)
        }
    }
}

/// Serializes pre-evaluated rows into the sink output.
pub fn scan_write_output(
    sink: &Sink,
    stage_id: u32,
    task_id: String,
    rows: Vec<Row<'_>>,
) -> Result<Vec<TaskOutput>> {
    let Sink::Save { path, format } = sink;
    let bytes = serialize_rows(&rows, *format)?;
    Ok(vec![sink_output(
        path,
        *format,
        stage_id,
        task_id,
        bytes,
        rows.len(),
    )])
}

/// Hashes pre-evaluated rows into shuffle partition outputs.
pub fn partial_aggregate_outputs(
    group_exprs: &[Expr],
    aggr_exprs: &[AggregateExpr],
    shuffle: &ShuffleSpec,
    task_id: String,
    rows: Vec<Row<'_>>,
) -> Result<Vec<TaskOutput>> {
    let records = partial_aggregate(&rows, group_exprs, aggr_exprs)?;
    let records = merge_shuffle_records(vec![records])?;
    let records = apply_empty_input_fallback(records, group_exprs, aggr_exprs)?;
    finish_partial_aggregate(records, shuffle, task_id)
}

/// Serializes already-merged partial-aggregate records into shuffle partition
/// outputs.
pub fn finish_partial_aggregate(
    records: Vec<ShuffleRecord>,
    shuffle: &ShuffleSpec,
    task_id: String,
) -> Result<Vec<TaskOutput>> {
    let partitions = partition_shuffle_records(records, shuffle.partition_count)?;
    let mut outputs = Vec::with_capacity(partitions.len());

    for (partition_index, records) in partitions.into_iter().enumerate() {
        let bytes = serialize_shuffle_records(&records)?;
        outputs.push(TaskOutput {
            path: format!(
                "{}/partition-{}/part-{}.jsonl",
                shuffle.base_path.trim_end_matches('/'),
                partition_index,
                task_id
            ),
            format: TaskOutputFormat::JsonLines,
            bytes,
            row_count: records.len(),
            shuffle_partition: Some(partition_index as u32),
        });
    }

    Ok(outputs)
}

/// Eagerly serialized records plus the metadata needed to combine them with a
/// head chunk after predecessor resolution.
pub struct SerializedRecordsChunk {
    bytes: Vec<u8>,
    csv_header: Vec<u8>,
    row_count: usize,
}

/// Serializes a chunk of rows into a sink's line format, retaining a fallback
/// CSV header in case predecessor resolution produces no head rows.
pub fn serialize_records_chunk(sink: &Sink, rows: &[Row<'_>]) -> Result<SerializedRecordsChunk> {
    let Sink::Save { format, .. } = sink;
    let bytes = serialize_rows_without_header(rows, *format)?;
    let csv_header = serialize_rows_header(rows, *format)?;
    Ok(SerializedRecordsChunk {
        bytes,
        csv_header,
        row_count: rows.len(),
    })
}

/// Serializes the head chunk and appends the eagerly serialized records. CSV
/// output takes its single header from the head when present, or from the first
/// eager record when predecessor resolution produces no rows.
pub fn scan_write_output_chunks(
    sink: &Sink,
    stage_id: u32,
    task_id: String,
    head_rows: Vec<Row<'_>>,
    records: SerializedRecordsChunk,
) -> Result<Vec<TaskOutput>> {
    let Sink::Save { path, format } = sink;
    let mut bytes = serialize_rows(&head_rows, *format)?;
    if head_rows.is_empty() {
        bytes.extend_from_slice(&records.csv_header);
    }
    bytes.extend_from_slice(&records.bytes);

    Ok(vec![sink_output(
        path,
        *format,
        stage_id,
        task_id,
        bytes,
        head_rows.len() + records.row_count,
    )])
}

fn sink_output(
    path: &str,
    format: OutputFormat,
    stage_id: u32,
    task_id: String,
    bytes: Vec<u8>,
    row_count: usize,
) -> TaskOutput {
    let extension = match format {
        OutputFormat::JsonLines => "jsonl",
        OutputFormat::Csv => "csv",
        OutputFormat::Text => "txt",
    };

    TaskOutput {
        path: format!(
            "{}/stage-{}-{}.{}",
            path.trim_end_matches('/'),
            stage_id,
            task_id,
            extension
        ),
        format: match format {
            OutputFormat::JsonLines => TaskOutputFormat::JsonLines,
            OutputFormat::Csv => TaskOutputFormat::Csv,
            OutputFormat::Text => TaskOutputFormat::Text,
        },
        bytes,
        row_count,
        shuffle_partition: None,
    }
}
