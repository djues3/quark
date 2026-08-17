use quark_plan::{LogicalPlan, OutputFormat, Sink};

use crate::error::{ComputeError, Result};
use crate::expr::{eval_expr, expr_output_name};
use crate::input::scan_source;
use crate::output::serialize_rows;
use crate::row::Row;
use crate::types::{ExecutionTask, TaskOutput, TaskOutputFormat, Value};

pub async fn execute_task(task: ExecutionTask, input: &[u8]) -> Result<TaskOutput> {
    let rows = execute_logical_plan(&task.plan.input, input)?;
    let Sink::Save { path, format } = &task.plan.sink;
    let bytes = serialize_rows(&rows, *format)?;
    let extension = match format {
        OutputFormat::JsonLines => "jsonl",
        OutputFormat::Csv => "csv",
        OutputFormat::Text => "txt",
    };

    Ok(TaskOutput {
        path: format!(
            "{}/part-{}.{}",
            path.trim_end_matches('/'),
            task.partition_index,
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

pub(crate) fn execute_logical_plan(plan: &LogicalPlan, input: &[u8]) -> Result<Vec<Row>> {
    let rows = decode_source(plan, input)?;
    apply_relational(plan, rows)
}

fn decode_source(plan: &LogicalPlan, input: &[u8]) -> Result<Vec<Row>> {
    match plan {
        LogicalPlan::TextFile { .. } => Err(ComputeError::UnsupportedPlan(
            "TextFile must be followed by Lines".to_string(),
        )),
        LogicalPlan::Lines { .. } | LogicalPlan::Csv { .. } | LogicalPlan::JsonLines { .. } => {
            scan_source(plan, input)
        }
        LogicalPlan::Filter { input: child, .. }
        | LogicalPlan::Project { input: child, .. }
        | LogicalPlan::WithColumn { input: child, .. } => decode_source(child, input),
        LogicalPlan::Aggregate { .. } => Err(ComputeError::UnsupportedPlan(
            "Aggregate is not supported by the execution MVP".to_string(),
        )),
    }
}

/// Applies the relational operators of a plan over already-decoded source
/// rows. Source nodes pass their rows through.
pub(crate) fn apply_relational(plan: &LogicalPlan, rows: Vec<Row>) -> Result<Vec<Row>> {
    match plan {
        LogicalPlan::TextFile { .. }
        | LogicalPlan::Lines { .. }
        | LogicalPlan::Csv { .. }
        | LogicalPlan::JsonLines { .. } => Ok(rows),
        LogicalPlan::Filter {
            input: child,
            predicate,
        } => apply_relational(child, rows)?
            .into_iter()
            .filter_map(|row| match eval_expr(predicate, &row) {
                Ok(Value::Boolean(true)) => Some(Ok(row)),
                Ok(Value::Boolean(false) | Value::Null) => None,
                Ok(value) => Some(Err(ComputeError::InvalidExpression(format!(
                    "filter predicate returned {value:?}, expected boolean"
                )))),
                Err(error) => Some(Err(error)),
            })
            .collect(),
        LogicalPlan::Project {
            input: child,
            exprs,
        } => apply_relational(child, rows)?
            .into_iter()
            .map(|row| {
                let mut projected = Row::new();
                for expr in exprs {
                    projected.insert(expr_output_name(expr)?, eval_expr(expr, &row)?);
                }
                Ok(projected)
            })
            .collect(),
        LogicalPlan::WithColumn {
            input: child,
            name,
            expr,
        } => apply_relational(child, rows)?
            .into_iter()
            .map(|mut row| {
                row.insert(name.clone(), eval_expr(expr, &row)?);
                Ok(row)
            })
            .collect(),
        LogicalPlan::Aggregate { .. } => Err(ComputeError::UnsupportedPlan(
            "Aggregate is not supported by the execution MVP".to_string(),
        )),
    }
}
