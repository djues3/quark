//! Blocking, in-memory hash aggregation over one input stream.

use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use arrow::array::{ArrayRef, RecordBatch, RecordBatchOptions};
use arrow::datatypes::Field;

use crate::Result;
use crate::aggregate::Accumulator;
use crate::aggregate::group_table::GroupTable;
use crate::aggregate::physical::{
    AggregateInput, AggregateStateLayout, BoundAggregate, PhysicalAggregateExpr,
};
use crate::error::ComputeError;
use crate::exec::{BatchIter, ExecutionPlan, RecordBatchIterator};
use crate::physical_expr::{PhysicalExpr, PhysicalExpression};
use crate::schema::Schema;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AggregateMode {
    Single,
    Partial,
    Final,
}

pub struct HashAggregateExec {
    input: Arc<dyn ExecutionPlan>,
    input_schema: Schema,
    mode: AggregateMode,
    group_exprs: Vec<Arc<PhysicalExpr>>,
    aggregates: Vec<BoundAggregate>,
    layout: Arc<AggregateStateLayout>,
    schema: Schema,
    batch_size: usize,
}

impl HashAggregateExec {
    /// Constructs Single or Partial execution against raw input. Group output
    /// fields are nullable because physical expressions do not expose nullability.
    pub fn try_new(
        mode: AggregateMode,
        group_exprs: Vec<(Arc<PhysicalExpr>, String)>,
        aggregates: Vec<Arc<PhysicalAggregateExpr>>,
        input: Arc<dyn ExecutionPlan>,
        batch_size: usize,
    ) -> Result<Self> {
        if mode == AggregateMode::Final {
            return Err(ComputeError::PlanError(
                "Final aggregation requires try_new_final and a resolved state layout".into(),
            ));
        }
        let input_schema = input.schema();
        let fields = group_exprs
            .iter()
            .map(|(expr, name)| Ok(Field::new(name, expr.data_type(&input_schema)?, true)))
            .collect::<Result<Vec<_>>>()?;
        // Resolve arguments against this input, including COUNT(expr).
        for expr in &aggregates {
            expr.validate_arguments(&input_schema)?;
        }
        let bindings = aggregates
            .iter()
            .map(|expr| expr.bind_arguments())
            .collect();
        let layout = Arc::new(AggregateStateLayout::new(fields, aggregates));
        Self::build(
            mode,
            group_exprs.into_iter().map(|(expr, _)| expr).collect(),
            bindings,
            layout,
            input,
            batch_size,
        )
    }

    /// Binds keys and states by position without resolving raw argument
    /// expressions against the intermediate input schema.
    pub fn try_new_final(
        layout: Arc<AggregateStateLayout>,
        input: Arc<dyn ExecutionPlan>,
        batch_size: usize,
    ) -> Result<Self> {
        let input_schema = input.schema();
        let groups = layout.final_group_exprs(&input_schema)?;
        let bindings = layout.bind_final(&input_schema)?;
        Self::build(
            AggregateMode::Final,
            groups,
            bindings,
            layout,
            input,
            batch_size,
        )
    }

    fn build(
        mode: AggregateMode,
        group_exprs: Vec<Arc<PhysicalExpr>>,
        aggregates: Vec<BoundAggregate>,
        layout: Arc<AggregateStateLayout>,
        input: Arc<dyn ExecutionPlan>,
        batch_size: usize,
    ) -> Result<Self> {
        if batch_size == 0 {
            return Err(ComputeError::PlanError(
                "Aggregate batch size must be nonzero".into(),
            ));
        }
        // Fail unsupported grouping types at construction rather than execution.
        GroupTable::try_new(
            layout.schema().fields()[..layout.group_count()]
                .iter()
                .map(|field| field.data_type().clone())
                .collect(),
        )?;
        let schema = if mode == AggregateMode::Partial {
            layout.schema()
        } else {
            layout.output_schema()
        };
        Ok(Self {
            input_schema: input.schema(),
            input,
            mode,
            group_exprs,
            aggregates,
            layout,
            schema,
            batch_size,
        })
    }

    pub fn state_layout(&self) -> Arc<AggregateStateLayout> {
        Arc::clone(&self.layout)
    }
}

impl ExecutionPlan for HashAggregateExec {
    fn children(&self) -> &[Arc<dyn ExecutionPlan>] {
        std::slice::from_ref(&self.input)
    }

    fn fmt_node(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "HashAggregateExec: mode={:?}, group=[", self.mode)?;
        for (index, expr) in self.group_exprs.iter().enumerate() {
            if index != 0 {
                f.write_str(", ")?;
            }
            write!(f, "{expr}")?;
        }
        f.write_str("], aggregates=[")?;
        for (index, aggregate) in self.aggregates.iter().enumerate() {
            if index != 0 {
                f.write_str(", ")?;
            }
            write!(
                f,
                "{}",
                quark_plan::Ident(aggregate.expr.output_fields()[0].name())
            )?;
        }
        write!(f, "], batch_size={}", self.batch_size)
    }

    fn schema(&self) -> Schema {
        Arc::clone(&self.schema)
    }

    fn execute(&self) -> Result<BatchIter> {
        let input = self.input.execute()?;
        validate_schema(&self.input_schema, &input.schema())?;
        let group_schema = self.layout.schema();
        let groups = GroupTable::try_new(
            group_schema.fields()[..self.layout.group_count()]
                .iter()
                .map(|field| field.data_type().clone())
                .collect(),
        )?;
        Ok(Box::new(HashAggregateIter {
            input,
            input_schema: Arc::clone(&self.input_schema),
            mode: self.mode,
            schema: Arc::clone(&self.schema),
            batch_size: self.batch_size,
            group_exprs: self.group_exprs.clone(),
            groups,
            aggregates: self
                .aggregates
                .iter()
                .map(|binding| AggregateRuntime {
                    input: binding.input.clone(),
                    accumulator: binding.expr.create_accumulator(),
                })
                .collect(),
            phase: Phase::Consuming,
        }))
    }
}

struct AggregateRuntime {
    input: AggregateInput,
    accumulator: Box<dyn Accumulator>,
}

enum Phase {
    Consuming,
    Emitting { next_group: usize },
    Done,
}

struct HashAggregateIter {
    input: BatchIter,
    input_schema: Schema,
    mode: AggregateMode,
    schema: Schema,
    batch_size: usize,
    group_exprs: Vec<Arc<PhysicalExpr>>,
    groups: GroupTable,
    aggregates: Vec<AggregateRuntime>,
    phase: Phase,
}

fn validate_schema(expected: &Schema, actual: &Schema) -> Result<()> {
    if expected.fields().len() != actual.fields().len()
        || expected
            .fields()
            .iter()
            .zip(actual.fields())
            .any(|(a, b)| a.data_type() != b.data_type() || a.is_nullable() != b.is_nullable())
    {
        return Err(ComputeError::InternalError(
            "Aggregate input schema changed during execution".into(),
        ));
    }
    Ok(())
}

fn evaluate(expr: &PhysicalExpr, batch: &RecordBatch) -> Result<ArrayRef> {
    let array = expr.evaluate(batch)?.try_into_array(batch.num_rows())?;
    if array.len() != batch.num_rows() {
        return Err(ComputeError::InternalError(
            "Aggregate expression returned the wrong row count".into(),
        ));
    }
    Ok(array)
}

impl HashAggregateIter {
    fn consume(&mut self, batch: &RecordBatch) -> Result<()> {
        validate_schema(&self.input_schema, &batch.schema())?;
        let columns = self
            .group_exprs
            .iter()
            .map(|expr| evaluate(expr, batch))
            .collect::<Result<Vec<_>>>()?;
        let indices = self.groups.intern(&columns, batch.num_rows())?;
        let total_groups = self.groups.len();
        for aggregate in &mut self.aggregates {
            match &aggregate.input {
                AggregateInput::Arguments(args) => {
                    let values = args
                        .iter()
                        .map(|expr| evaluate(expr, batch))
                        .collect::<Result<Vec<_>>>()?;
                    aggregate
                        .accumulator
                        .update_batch(&values, &indices, total_groups)?;
                }
                AggregateInput::StateColumns(columns) => {
                    aggregate.accumulator.merge_batch(
                        &batch.columns()[columns.clone()],
                        &indices,
                        total_groups,
                    )?;
                }
            }
        }
        Ok(())
    }

    fn consume_all(&mut self) -> Result<()> {
        if self.group_exprs.is_empty() {
            // Grow global state even when upstream yields no batches. Doing this
            // on first next() keeps expression failures in the iterator error path.
            self.consume(&RecordBatch::new_empty(Arc::clone(&self.input_schema)))?;
        }
        while let Some(batch) = self.input.next() {
            self.consume(&batch?)?;
        }
        Ok(())
    }

    fn emit(&self, groups: Range<usize>) -> Result<RecordBatch> {
        let row_count = groups.len();
        let mut columns = self.groups.columns(groups.clone())?;
        for aggregate in &self.aggregates {
            columns.extend(if self.mode == AggregateMode::Partial {
                aggregate.accumulator.state(groups.clone().into())?
            } else {
                aggregate.accumulator.evaluate(groups.clone().into())?
            });
        }
        Ok(RecordBatch::try_new_with_options(
            Arc::clone(&self.schema),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(row_count)),
        )?)
    }
}

impl Iterator for HashAggregateIter {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        if matches!(self.phase, Phase::Consuming) {
            if let Err(error) = self.consume_all() {
                self.phase = Phase::Done;
                return Some(Err(error));
            }
            self.phase = Phase::Emitting { next_group: 0 };
        }
        let Phase::Emitting { next_group } = self.phase else {
            return None;
        };
        if next_group == self.groups.len() {
            self.phase = Phase::Done;
            return None;
        }
        let end = next_group + self.batch_size.min(self.groups.len() - next_group);
        let output = self.emit(next_group..end);
        self.phase = if output.is_ok() {
            Phase::Emitting { next_group: end }
        } else {
            Phase::Done
        };
        Some(output)
    }
}

impl RecordBatchIterator for HashAggregateIter {
    fn schema(&self) -> Schema {
        Arc::clone(&self.schema)
    }
}

#[cfg(test)]
mod tests {
    use arrow::datatypes::Schema as ArrowSchema;

    use super::*;
    use crate::exec::source::{BatchSource, empty::EmptyBatchSource};

    struct FailingOutput;

    impl Accumulator for FailingOutput {
        fn update_batch(&mut self, _: &[ArrayRef], _: &[usize], _: usize) -> Result<()> {
            Ok(())
        }
        fn merge_batch(&mut self, _: &[ArrayRef], _: &[usize], _: usize) -> Result<()> {
            Ok(())
        }
        fn state(&self, _: std::range::Range<usize>) -> Result<Vec<ArrayRef>> {
            Err(ComputeError::Placeholder)
        }
        fn evaluate(&self, _: std::range::Range<usize>) -> Result<Vec<ArrayRef>> {
            Err(ComputeError::Placeholder)
        }
    }

    #[test]
    fn output_errors_terminate_once() -> Result<()> {
        let schema = Arc::new(ArrowSchema::empty());
        for mode in [
            AggregateMode::Single,
            AggregateMode::Partial,
            AggregateMode::Final,
        ] {
            let mut iter = HashAggregateIter {
                input: EmptyBatchSource::new(Arc::clone(&schema)).open()?,
                input_schema: Arc::clone(&schema),
                mode,
                schema: Arc::clone(&schema),
                batch_size: 1,
                group_exprs: vec![],
                groups: GroupTable::try_new(vec![])?,
                aggregates: vec![AggregateRuntime {
                    input: AggregateInput::Arguments(vec![]),
                    accumulator: Box::new(FailingOutput),
                }],
                phase: Phase::Consuming,
            };
            assert!(matches!(iter.next(), Some(Err(ComputeError::Placeholder))));
            assert!(iter.next().is_none());
            assert!(iter.next().is_none());
        }
        Ok(())
    }
}
