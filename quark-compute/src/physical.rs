use quark_plan::{
    AggregateExpr, Expr, OutputFormat, PhysicalTaskKind, PhysicalTaskPlan, ShuffleSpec, Sink,
};

use crate::aggregate::{
    final_aggregate, partial_aggregate, partition_shuffle_records, serialize_shuffle_records,
};
use crate::error::Result;
use crate::logical::execute_logical_plan;
use crate::output::serialize_rows;
use crate::row::Row;
use crate::types::{PhysicalTaskInput, TaskOutput, TaskOutputFormat};

pub async fn execute_physical_task(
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
    rows: Vec<Row>,
) -> Result<Vec<TaskOutput>> {
    Ok(vec![sink_output(sink, stage_id, task_id, rows)?])
}

/// Hashes pre-evaluated rows into shuffle partition outputs.
pub fn partial_aggregate_outputs(
    group_exprs: &[Expr],
    aggr_exprs: &[AggregateExpr],
    shuffle: &ShuffleSpec,
    task_id: String,
    rows: Vec<Row>,
) -> Result<Vec<TaskOutput>> {
    let records = partial_aggregate(&rows, group_exprs, aggr_exprs)?;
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

fn sink_output(sink: &Sink, stage_id: u32, task_id: String, rows: Vec<Row>) -> Result<TaskOutput> {
    let Sink::Save { path, format } = sink;
    let bytes = serialize_rows(&rows, *format)?;
    let extension = match format {
        OutputFormat::JsonLines => "jsonl",
        OutputFormat::Csv => "csv",
        OutputFormat::Text => "txt",
    };

    Ok(TaskOutput {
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
        row_count: rows.len(),
        shuffle_partition: None,
    })
}
