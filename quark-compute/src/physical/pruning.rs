//! Conservative task-local CSV column pruning, before reader construction.
use std::collections::HashSet;

use quark_plan::{Expr, LogicalPlan, PhysicalTaskKind, PhysicalTaskPlan, Schema};

use crate::Result;

/// Original CSV layout and the positions to decode. The prepared task declares
/// only the projected fields; this layout preserves headerless CSV positions.
#[derive(Clone, Debug, PartialEq)]
pub struct CsvScanProjection {
    pub schema: Schema,
    pub columns: Vec<usize>,
}

/// Prune a scan task's CSV source declaration and return its physical layout.
/// All intermediate expressions are retained and evaluated. Only source
/// decoding is pruned; this is not filter pushdown or dead-expression removal.
pub fn prepare_scan(task: &mut PhysicalTaskPlan) -> Result<Option<CsvScanProjection>> {
    let (input, required) = match &mut task.kind {
        PhysicalTaskKind::ScanWrite { input, .. }
        | PhysicalTaskKind::PartialLimit { input, .. } => (input, None),
        PhysicalTaskKind::PartialAggregate {
            input,
            group_exprs,
            aggr_exprs,
            ..
        } => {
            let mut columns = HashSet::new();
            for expr in group_exprs
                .iter()
                .chain(aggr_exprs.iter().flat_map(|a| &a.args))
            {
                references(expr, &mut columns);
            }
            (input, Some(columns))
        }
        PhysicalTaskKind::FinalAggregate { .. }
        | PhysicalTaskKind::FinalAggregateLimit { .. }
        | PhysicalTaskKind::MergeLimit { .. } => return Ok(None),
    };
    prune_source(input, required)
}

fn references(expr: &Expr, columns: &mut HashSet<String>) {
    match expr {
        Expr::Column(name) => {
            columns.insert(name.clone());
        }
        Expr::Literal(_) => {}
        Expr::Alias { expr, .. } | Expr::Cast { expr, .. } | Expr::Unary { expr, .. } => {
            references(expr, columns)
        }
        Expr::Binary { left, right, .. } => {
            references(left, columns);
            references(right, columns);
        }
        Expr::ScalarFunction { args, .. } => {
            for arg in args {
                references(arg, columns);
            }
        }
        Expr::Case {
            condition,
            then_expr,
            else_expr,
        } => {
            references(condition, columns);
            references(then_expr, columns);
            references(else_expr, columns);
        }
    }
}

// None means every output column is required (e.g. an unprojected scan-write).
fn prune_source(
    plan: &mut LogicalPlan,
    mut required: Option<HashSet<String>>,
) -> Result<Option<CsvScanProjection>> {
    match plan {
        LogicalPlan::Csv { schema, .. } => {
            super::expr::validate_schema(&crate::schema::to_arrow_schema(schema))?;
            let columns: Vec<_> = schema
                .fields
                .iter()
                .enumerate()
                .filter(|(_, field)| {
                    required
                        .as_ref()
                        .is_none_or(|names| names.contains(&field.name))
                })
                .map(|(index, _)| index)
                .collect();
            let layout = CsvScanProjection {
                schema: schema.clone(),
                columns,
            };
            schema.fields = layout
                .columns
                .iter()
                .map(|&index| layout.schema.fields[index].clone())
                .collect();
            Ok(Some(layout))
        }
        LogicalPlan::Project { input, exprs } => {
            // Every project expression still executes, even if its output is
            // unused. Resolve aliases by walking back through each projection.
            let mut columns = HashSet::new();
            for expr in exprs {
                references(expr, &mut columns);
            }
            prune_source(input, Some(columns))
        }
        LogicalPlan::Filter { input, predicate } => {
            if let Some(columns) = &mut required {
                references(predicate, columns);
            }
            prune_source(input, required)
        }
        LogicalPlan::WithColumn { input, name, expr } => {
            if let Some(columns) = &mut required {
                columns.remove(name);
                references(expr, columns);
            }
            prune_source(input, required)
        }
        LogicalPlan::Sort { input, exprs } => {
            if let Some(columns) = &mut required {
                for sort in exprs {
                    references(&sort.expr, columns);
                }
            }
            prune_source(input, required)
        }
        LogicalPlan::Limit { input, .. } => prune_source(input, required),
        // Text and JSON sources are intentionally unchanged for now.
        _ => Ok(None),
    }
}
