use std::sync::Arc;

use arrow::datatypes::Field;
use quark_plan::{AggregateExpr, Expr, LogicalPlan, PhysicalTaskKind, PhysicalTaskPlan};

use super::expr::{lower_expr, named_expr, plan_error, validate_schema};
use crate::aggregate::physical::{AggregateStateLayout, PhysicalAggregateExpr};
use crate::exec::{
    ExecNode, ExecutionPlan,
    aggregate::{AggregateMode, HashAggregateExec},
    filter::FilterExec,
    projection::ProjectionExec,
    source::{BatchSource, SourceExec},
};
use crate::{
    Result,
    physical_expr::{PhysicalExpr, PhysicalExpression, column::Column},
    schema::Schema,
};

/// Inputs are decoded rows or one combined stream of intermediate states.
/// Acquisition and decoding remain the caller's responsibility.
pub enum TaskInput {
    Scan(Box<dyn BatchSource>),
    PartialStates(Box<dyn BatchSource>),
}

#[derive(Clone, Debug, PartialEq)]
pub enum TaskOutput {
    Sink(quark_plan::Sink),
    Shuffle(quark_plan::ShuffleSpec),
}

pub struct ExecutionTask {
    pub root: ExecNode,
    pub output: TaskOutput,
}

impl ExecutionTask {
    pub fn state_layout(&self) -> Option<Arc<AggregateStateLayout>> {
        match &self.root {
            ExecNode::Aggregate(exec) => Some(exec.state_layout()),
            _ => None,
        }
    }
}

/// Compiles a description without opening sources. Routing stays outside the tree.
pub fn lower_task(
    task: &PhysicalTaskPlan,
    input: TaskInput,
    batch_size: usize,
) -> Result<ExecutionTask> {
    if batch_size == 0 {
        return Err(plan_error("Batch size must be nonzero"));
    }
    let (root, output) = match (&task.kind, input) {
        (PhysicalTaskKind::ScanWrite { input, sink, .. }, TaskInput::Scan(source)) => {
            (lower_scan(input, source)?, TaskOutput::Sink(sink.clone()))
        }
        (
            PhysicalTaskKind::PartialAggregate {
                input,
                group_exprs,
                aggr_exprs,
                shuffle,
                ..
            },
            TaskInput::Scan(source),
        ) => {
            let input: Arc<dyn ExecutionPlan> = Arc::new(lower_scan(input, source)?);
            let (groups, aggregates) =
                resolve_aggregates(group_exprs, aggr_exprs, &input.schema())?;
            let exec = HashAggregateExec::try_new(
                AggregateMode::Partial,
                groups,
                aggregates,
                input,
                batch_size,
            )?;
            (
                ExecNode::Aggregate(exec),
                TaskOutput::Shuffle(shuffle.clone()),
            )
        }
        (PhysicalTaskKind::FinalAggregate { .. }, TaskInput::PartialStates(source)) => {
            return lower_final_task(task, |_| Ok(source), batch_size);
        }
        _ => {
            return Err(plan_error(
                "Task input kind does not match task description",
            ));
        }
    };
    Ok(ExecutionTask { root, output })
}

/// Resolves the layout once, then supplies its schema to the local input driver.
pub(crate) fn lower_final_task(
    task: &PhysicalTaskPlan,
    input: impl FnOnce(Schema) -> Result<Box<dyn BatchSource>>,
    batch_size: usize,
) -> Result<ExecutionTask> {
    if batch_size == 0 {
        return Err(plan_error("Batch size must be nonzero"));
    }
    let PhysicalTaskKind::FinalAggregate {
        aggregate_input_schema,
        group_exprs,
        aggr_exprs,
        sink,
        ..
    } = &task.kind
    else {
        return Err(plan_error("Expected a FinalAggregate task"));
    };
    let schema = crate::schema::to_arrow_schema(aggregate_input_schema);
    let (groups, aggregates) = resolve_aggregates(group_exprs, aggr_exprs, &schema)?;
    let fields = groups
        .iter()
        .map(|(expr, name)| Ok(Field::new(name, expr.data_type(&schema)?, true)))
        .collect::<Result<Vec<_>>>()?;
    let layout = Arc::new(AggregateStateLayout::new(fields, aggregates));
    let source = input(layout.schema())?;
    let exec =
        HashAggregateExec::try_new_final(layout, Arc::new(SourceExec::new(source)), batch_size)?;
    Ok(ExecutionTask {
        root: ExecNode::Aggregate(exec),
        output: TaskOutput::Sink(sink.clone()),
    })
}

type NamedExpr = (Arc<PhysicalExpr>, String);
type ResolvedAggregates = (Vec<NamedExpr>, Vec<Arc<PhysicalAggregateExpr>>);

fn resolve_aggregates(
    groups: &[Expr],
    aggregates: &[AggregateExpr],
    schema: &Schema,
) -> Result<ResolvedAggregates> {
    validate_schema(schema)?;
    let groups = groups
        .iter()
        .map(|expr| named_expr(expr, schema))
        .collect::<Result<Vec<_>>>()?;
    let aggregates = aggregates
        .iter()
        .map(|expr| {
            let alias = expr
                .alias
                .clone()
                .ok_or_else(|| plan_error("Aggregate outputs require an alias"))?;
            let args = expr
                .args
                .iter()
                .map(|arg| Ok(Arc::new(lower_expr(arg, schema)?)))
                .collect::<Result<Vec<_>>>()?;
            Ok(Arc::new(PhysicalAggregateExpr::try_new(
                expr.function,
                args,
                Some(alias),
                schema,
            )?))
        })
        .collect::<Result<Vec<_>>>()?;
    let mut names = std::collections::HashSet::new();
    for name in groups
        .iter()
        .map(|(_, name)| name)
        .chain(aggregates.iter().map(|expr| expr.output_fields()[0].name()))
    {
        if !names.insert(name) {
            return Err(plan_error(format!("Duplicate output {name}")));
        }
    }
    Ok((groups, aggregates))
}

fn lower_scan(plan: &LogicalPlan, source: Box<dyn BatchSource>) -> Result<ExecNode> {
    validate_schema(&source.schema())?;
    lower_scan_node(plan, source)
}

fn lower_scan_node(plan: &LogicalPlan, source: Box<dyn BatchSource>) -> Result<ExecNode> {
    Ok(match plan {
        LogicalPlan::Lines { input } if matches!(input.as_ref(), LogicalPlan::TextFile { .. }) => {
            source_node(source, &quark_plan::line_schema())?
        }
        LogicalPlan::Csv { schema, .. } | LogicalPlan::JsonLines { schema, .. } => {
            source_node(source, schema)?
        }
        LogicalPlan::Filter { input, predicate } => {
            let input: Arc<dyn ExecutionPlan> = Arc::new(lower_scan_node(input, source)?);
            let schema = input.schema();
            ExecNode::Filter(FilterExec::try_new(
                Arc::new(lower_expr(predicate, &schema)?),
                &schema,
                input,
            )?)
        }
        LogicalPlan::Project { input, exprs } => {
            let input: Arc<dyn ExecutionPlan> = Arc::new(lower_scan_node(input, source)?);
            let schema = input.schema();
            let exprs = exprs
                .iter()
                .map(|expr| named_expr(expr, &schema))
                .collect::<Result<Vec<_>>>()?;
            projection(exprs, input)?
        }
        LogicalPlan::WithColumn { input, name, expr } => {
            let input: Arc<dyn ExecutionPlan> = Arc::new(lower_scan_node(input, source)?);
            let schema = input.schema();
            let new_expr = Arc::new(lower_expr(expr, &schema)?);
            let mut exprs = schema
                .fields()
                .iter()
                .enumerate()
                .map(|(index, field)| {
                    let expr = if field.name() == name {
                        Arc::clone(&new_expr)
                    } else {
                        Arc::new(PhysicalExpr::Column(Column::new(field.name(), index)))
                    };
                    (expr, field.name().clone())
                })
                .collect::<Vec<_>>();
            if !schema.fields().iter().any(|field| field.name() == name) {
                exprs.push((new_expr, name.clone()));
            }
            projection(exprs, input)?
        }
        _ => {
            return Err(plan_error(
                "Unsupported scan shape; aggregates belong at the task boundary",
            ));
        }
    })
}

fn source_node(source: Box<dyn BatchSource>, declared: &quark_plan::Schema) -> Result<ExecNode> {
    let expected = crate::schema::to_arrow_schema(declared);
    validate_schema(&expected)?;
    if source.schema().fields() != expected.fields() {
        return Err(plan_error(
            "Decoded source schema does not match declared source schema",
        ));
    }
    Ok(ExecNode::Source(SourceExec::new(source)))
}

fn projection(exprs: Vec<NamedExpr>, input: Arc<dyn ExecutionPlan>) -> Result<ExecNode> {
    let mut names = std::collections::HashSet::new();
    for (_, name) in &exprs {
        if !names.insert(name) {
            return Err(plan_error(format!("Duplicate output {name}")));
        }
    }
    Ok(ExecNode::Project(ProjectionExec::try_new(
        exprs,
        &input.schema(),
        input,
    )?))
}
