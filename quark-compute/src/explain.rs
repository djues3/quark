//! Read-only physical plan display. Physical trees use the worker's own
//! lowering path with schema-only inputs, so no file, shuffle artifact or sink
//! is opened.
use std::fmt;

use quark_plan::{Ident, LogicalPlan, PhysicalTaskKind, PhysicalTaskPlan, explain::keys};

use crate::{
    Result,
    error::ComputeError,
    exec::source::{BatchSource, empty::EmptyBatchSource},
    physical::{
        TaskInput, lower_final_aggregate_limit_task, lower_final_task, lower_task, prepare_scan,
    },
    schema::{Schema, to_arrow_schema},
    task::DEFAULT_BATCH_SIZE,
};

fn scan_leaf(mut plan: &LogicalPlan) -> Result<(&LogicalPlan, Schema)> {
    loop {
        match plan {
            LogicalPlan::TextFile { .. } => {
                return Ok((plan, to_arrow_schema(&quark_plan::line_schema())));
            }
            LogicalPlan::Csv { schema, .. }
            | LogicalPlan::JsonLines { schema, .. }
            | LogicalPlan::Parquet { schema, .. } => return Ok((plan, to_arrow_schema(schema))),
            LogicalPlan::Lines { input }
            | LogicalPlan::Filter { input, .. }
            | LogicalPlan::Project { input, .. }
            | LogicalPlan::WithColumn { input, .. }
            | LogicalPlan::Sort { input, .. }
            | LogicalPlan::Limit { input, .. } => plan = input,
            LogicalPlan::Aggregate { .. } => {
                return Err(ComputeError::PlanError("expected scan input".into()));
            }
        }
    }
}

fn empty(schema: Schema) -> Result<Box<dyn BatchSource>> {
    Ok(Box::new(EmptyBatchSource::new(schema)))
}

/// Render one representative worker task. Describe the prepared scan
/// separately because pushed predicates are no longer in the execution tree.
pub fn physical(task: &PhysicalTaskPlan) -> Result<String> {
    let mut task = task.clone();
    let projection = prepare_scan(&mut task)?;
    let mut text = String::new();
    let execution = match &task.kind {
        PhysicalTaskKind::ScanWrite { input, .. }
        | PhysicalTaskKind::PartialAggregate { input, .. }
        | PhysicalTaskKind::PartialLimit { input, .. } => {
            let (leaf, schema) = scan_leaf(input)?;
            text = fmt::from_fn(|f| {
                write!(f, "{leaf}, projection=[")?;
                for (index, field) in schema.fields().iter().enumerate() {
                    if index != 0 {
                        f.write_str(", ")?;
                    }
                    write!(f, "{}", Ident(field.name()))?;
                }
                f.write_str("]")?;
                if let Some(projection) =
                    projection.as_ref().filter(|p| !p.pushed_filters.is_empty())
                {
                    write!(f, ", pushed_filters=[{}]", keys(&projection.pushed_filters))?;
                }
                f.write_str("\n")
            })
            .to_string();
            lower_task(&task, TaskInput::Scan(empty(schema)?), DEFAULT_BATCH_SIZE)?
        }
        PhysicalTaskKind::FinalAggregate { .. } => {
            lower_final_task(&task, empty, DEFAULT_BATCH_SIZE)?
        }
        PhysicalTaskKind::FinalAggregateLimit { .. } => {
            lower_final_aggregate_limit_task(&task, empty, DEFAULT_BATCH_SIZE)?
        }
        PhysicalTaskKind::MergeLimit { input_schema, .. } => lower_task(
            &task,
            TaskInput::PartialStates(empty(to_arrow_schema(input_schema))?),
            DEFAULT_BATCH_SIZE,
        )?,
    };
    text.push_str(&execution.root.to_string());
    Ok(text)
}

#[cfg(test)]
mod tests {
    use super::*;
    use quark_plan::{
        DataType, Field, OutputFormat, ShuffleSpec, Sink, SourcePartition, col, count, desc,
    };

    fn task(kind: PhysicalTaskKind) -> PhysicalTaskPlan {
        PhysicalTaskPlan {
            job_id: "job".into(),
            stage_id: 0,
            task_id: "task".into(),
            kind,
        }
    }

    fn schema() -> quark_plan::Schema {
        quark_plan::Schema::new([
            Field::new("x", DataType::Int64, false),
            Field::new("unused", DataType::Utf8, true),
        ])
        .unwrap()
    }

    #[test]
    fn prepared_scan_shows_pushed_predicate_and_zero_payload_columns() {
        let task = task(PhysicalTaskKind::PartialAggregate {
            input: LogicalPlan::Filter {
                input: Box::new(LogicalPlan::Parquet {
                    path: "/events.parquet".into(),
                    schema: schema(),
                }),
                predicate: col("x").gt(10),
            },
            group_exprs: vec![],
            aggr_exprs: vec![count().alias("n")],
            source: SourcePartition {
                partition_index: 0,
                source_path: "/events.parquet".into(),
                block_id: "unavailable".into(),
                is_last_block: true,
                row_group_index: Some(0),
            },
            shuffle: ShuffleSpec {
                partition_count: 1,
                base_path: "/shuffle".into(),
            },
        });
        let tree = physical(&task).unwrap();
        assert!(
            tree.contains("projection=[], pushed_filters=[(x > 10)]"),
            "{tree}"
        );
        assert!(tree.contains("HashAggregateExec: mode=Partial"));
        assert!(!tree.contains("FilterExec"));
        assert!(!tree.contains("unused"));
    }

    #[test]
    fn final_aggregate_lowers_with_empty_state_source() {
        let task = task(PhysicalTaskKind::FinalAggregateLimit {
            aggregate_input_schema: schema(),
            group_exprs: vec![col("x")],
            aggr_exprs: vec![count().alias("n")],
            having: Some(col("n").gt(1)),
            order_by: vec![desc(col("n"))],
            limit: 3,
            inputs: vec![],
            shuffle: ShuffleSpec {
                partition_count: 1,
                base_path: "/shuffle".into(),
            },
        });
        let tree = physical(&task).unwrap();
        assert!(
            tree.starts_with("TopKExec: order_by=[n@1 DESC NULLS LAST], limit=3\n  FilterExec"),
            "{tree}"
        );
        assert!(
            tree.contains("\n    HashAggregateExec: mode=Final"),
            "{tree}"
        );
    }

    #[test]
    fn merge_shows_offset_and_final_projection() {
        let task = task(PhysicalTaskKind::MergeLimit {
            input_schema: schema(),
            order_by: vec![],
            limit: 10,
            offset: 2,
            project: Some(vec![col("x")]),
            inputs: vec![],
            sink: Sink::Save {
                path: "/unused".into(),
                format: OutputFormat::JsonLines,
            },
        });
        let tree = physical(&task).unwrap();
        assert!(
            tree.starts_with("ProjectionExec: expr=[x@0 AS x]\n  LimitExec: limit=10, offset=2"),
            "{tree}"
        );
    }
}
