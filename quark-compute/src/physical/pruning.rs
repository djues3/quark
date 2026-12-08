//! Conservative task-local CSV and Parquet column pruning, before reader construction.
use std::collections::HashSet;

use quark_plan::{Expr, LogicalPlan, PhysicalTaskKind, PhysicalTaskPlan, Schema};

use crate::Result;

/// Original source layout and the column positions to decode. The prepared task
/// declares only the projected fields; this layout preserves headerless CSV
/// positions and original schema metadata.
#[derive(Clone, Debug, PartialEq)]
pub struct ScanProjection {
    pub schema: Schema,
    pub columns: Vec<usize>,
}

/// Backwards-compatible alias for [`ScanProjection`].
pub type CsvScanProjection = ScanProjection;

/// Prune a scan task's CSV or Parquet source declaration and return its
/// physical layout. All intermediate expressions are retained and evaluated.
/// Only source decoding is pruned; this is not filter pushdown or
/// dead-expression removal.
pub fn prepare_scan(task: &mut PhysicalTaskPlan) -> Result<Option<ScanProjection>> {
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
) -> Result<Option<ScanProjection>> {
    match plan {
        LogicalPlan::Csv { schema, .. } | LogicalPlan::Parquet { schema, .. } => {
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
            let layout = ScanProjection {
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

#[cfg(test)]
mod tests {
    use quark_plan::{
        DataType, Field, OutputFormat, PhysicalTaskKind, PhysicalTaskPlan, Schema, ShuffleSpec,
        Sink, SourcePartition, col, count, lit, sum,
    };

    use super::*;

    fn test_schema() -> Schema {
        Schema::new([
            Field::new("unused", DataType::Int64, false),
            Field::new("x", DataType::Int64, false),
            Field::new("keep", DataType::Utf8, true),
        ])
        .unwrap()
    }

    fn parquet_source() -> LogicalPlan {
        LogicalPlan::Parquet {
            path: "/data/hits.parquet".into(),
            schema: test_schema(),
        }
    }

    fn partition() -> SourcePartition {
        SourcePartition {
            partition_index: 0,
            source_path: "/data/hits.parquet".into(),
            block_id: "block-0".into(),
            is_last_block: true,
            row_group_index: Some(0),
        }
    }

    #[test]
    fn parquet_scan_write_keeps_all_columns_unless_projected() {
        let mut full = PhysicalTaskPlan {
            job_id: "job".into(),
            stage_id: 0,
            task_id: "t0".into(),
            kind: PhysicalTaskKind::ScanWrite {
                input: parquet_source(),
                sink: Sink::Save {
                    path: "/out".into(),
                    format: OutputFormat::JsonLines,
                },
                source: partition(),
            },
        };
        let projection = prepare_scan(&mut full).unwrap().unwrap();
        assert_eq!(projection.columns, vec![0, 1, 2]);
        let PhysicalTaskKind::ScanWrite {
            input: LogicalPlan::Parquet { schema, .. },
            ..
        } = &full.kind
        else {
            panic!("expected parquet scan");
        };
        assert_eq!(schema.fields.len(), 3);

        let mut projected = PhysicalTaskPlan {
            job_id: "job".into(),
            stage_id: 0,
            task_id: "t1".into(),
            kind: PhysicalTaskKind::ScanWrite {
                input: LogicalPlan::Project {
                    input: Box::new(parquet_source()),
                    exprs: vec![col("keep")],
                },
                sink: Sink::Save {
                    path: "/out".into(),
                    format: OutputFormat::JsonLines,
                },
                source: partition(),
            },
        };
        let projection = prepare_scan(&mut projected).unwrap().unwrap();
        assert_eq!(projection.columns, vec![2]);
        let PhysicalTaskKind::ScanWrite {
            input: LogicalPlan::Project { input, .. },
            ..
        } = &projected.kind
        else {
            panic!("expected projected parquet scan");
        };
        let LogicalPlan::Parquet { schema, .. } = input.as_ref() else {
            panic!("expected parquet leaf");
        };
        assert_eq!(schema.fields.len(), 1);
        assert_eq!(schema.fields[0].name, "keep");
    }

    #[test]
    fn parquet_partial_aggregate_prunes_to_filter_group_and_agg_columns() {
        let mut task = PhysicalTaskPlan {
            job_id: "job".into(),
            stage_id: 0,
            task_id: "t0".into(),
            kind: PhysicalTaskKind::PartialAggregate {
                input: LogicalPlan::Filter {
                    input: Box::new(parquet_source()),
                    predicate: col("keep").eq(lit("yes")),
                },
                group_exprs: vec![],
                aggr_exprs: vec![sum(col("x")).alias("total")],
                source: partition(),
                shuffle: ShuffleSpec {
                    partition_count: 1,
                    base_path: "/shuffle".into(),
                },
            },
        };
        let projection = prepare_scan(&mut task).unwrap().unwrap();
        assert_eq!(projection.columns, vec![1, 2]);
        let PhysicalTaskKind::PartialAggregate {
            input: LogicalPlan::Filter { input, .. },
            ..
        } = &task.kind
        else {
            panic!("expected filtered partial aggregate");
        };
        let LogicalPlan::Parquet { schema, .. } = input.as_ref() else {
            panic!("expected parquet leaf");
        };
        let names: Vec<_> = schema.fields.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(names, vec!["x", "keep"]);
    }

    #[test]
    fn parquet_count_star_prunes_to_zero_columns() {
        let mut task = PhysicalTaskPlan {
            job_id: "job".into(),
            stage_id: 0,
            task_id: "t0".into(),
            kind: PhysicalTaskKind::PartialAggregate {
                input: parquet_source(),
                group_exprs: vec![],
                aggr_exprs: vec![count().alias("n")],
                source: partition(),
                shuffle: ShuffleSpec {
                    partition_count: 1,
                    base_path: "/shuffle".into(),
                },
            },
        };
        let projection = prepare_scan(&mut task).unwrap().unwrap();
        assert!(projection.columns.is_empty());
        assert_eq!(projection.schema.fields.len(), 3);
        let PhysicalTaskKind::PartialAggregate {
            input: LogicalPlan::Parquet { schema, .. },
            ..
        } = &task.kind
        else {
            panic!("expected parquet partial aggregate");
        };
        assert!(schema.fields.is_empty());
    }
}
