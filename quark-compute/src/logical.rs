use quark_plan::{Expr, LogicalPlan, OutputFormat, Sink};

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

pub(crate) fn execute_logical_plan<'a>(
    plan: &'a LogicalPlan,
    input: &'a [u8],
) -> Result<Vec<Row<'a>>> {
    let rows = decode_source(plan, input)?;
    apply_relational(plan, rows)
}

fn decode_source<'a>(plan: &'a LogicalPlan, input: &'a [u8]) -> Result<Vec<Row<'a>>> {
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

/// A relational operator extracted from the plan, in execution order
/// (source-side first). Projection output names are resolved once here
/// instead of per row.
enum RelOp<'a> {
    Filter(&'a Expr),
    Project(Vec<(&'a str, &'a Expr)>),
    WithColumn { name: &'a str, expr: &'a Expr },
}

/// Walks from the plan root down to its source, collecting relational
/// operators. Plan-shape validation happens once here, not per batch/row.
fn relational_ops(plan: &LogicalPlan) -> Result<Vec<RelOp<'_>>> {
    let mut ops = Vec::new();
    let mut node = plan;
    loop {
        match node {
            LogicalPlan::TextFile { .. }
            | LogicalPlan::Lines { .. }
            | LogicalPlan::Csv { .. }
            | LogicalPlan::JsonLines { .. } => break,
            LogicalPlan::Filter { input, predicate } => {
                ops.push(RelOp::Filter(predicate));
                node = input;
            }
            LogicalPlan::Project { input, exprs } => {
                ops.push(RelOp::Project(
                    exprs
                        .iter()
                        .map(|expr| Ok((expr_output_name(expr)?, expr)))
                        .collect::<Result<_>>()?,
                ));
                node = input;
            }
            LogicalPlan::WithColumn { input, name, expr } => {
                ops.push(RelOp::WithColumn { name, expr });
                node = input;
            }
            LogicalPlan::Aggregate { .. } => {
                return Err(ComputeError::UnsupportedPlan(
                    "Aggregate is not supported by the execution MVP".to_string(),
                ));
            }
        }
    }
    ops.reverse(); // plan root is the *last* operator to run
    Ok(ops)
}

/// Applies the relational operators of a plan over already-decoded source
/// rows. Source nodes pass their rows through. The plan is compiled into an
/// operator list once, then every row flows through all operators in a single
/// loop, so the batch is materialized exactly once regardless of plan depth.
pub(crate) fn apply_relational<'a>(
    plan: &'a LogicalPlan,
    rows: Vec<Row<'a>>,
) -> Result<Vec<Row<'a>>> {
    let ops = relational_ops(plan)?;
    if ops.is_empty() {
        return Ok(rows);
    }
    let mut output = Vec::with_capacity(rows.len());
    'outer: for mut row in rows {
        for op in &ops {
            match op {
                RelOp::Filter(predicate) => match eval_expr(predicate, &row)? {
                    Value::Boolean(true) => {}
                    Value::Boolean(false) | Value::Null => continue 'outer,
                    value => {
                        return Err(ComputeError::InvalidExpression(format!(
                            "filter predicate returned {value:?}, expected boolean or null"
                        )));
                    }
                },
                RelOp::Project(columns) => {
                    let mut projected = Row::with_capacity(columns.len());
                    for (name, expr) in columns {
                        projected.insert(name, eval_expr(expr, &row)?);
                    }
                    row = projected;
                }
                RelOp::WithColumn { name, expr } => {
                    row.insert(name, eval_expr(expr, &row)?);
                }
            }
        }
        output.push(row);
    }
    Ok(output)
}
