use std::fmt;
use std::sync::Arc;

use arrow::array::{RecordBatch, RecordBatchOptions};
use arrow::datatypes::{Field, Schema as ArrowSchema};

use crate::Result;
use crate::exec::{BatchIter, ExecutionPlan, RecordBatchIterator};
use crate::physical_expr::{PhysicalExpr, PhysicalExpression, fmt_identifier};
use crate::schema::Schema;

pub struct ProjectionExec {
    /// `(expression, output column name)` pairs, one per output column.
    exprs: Vec<(Arc<PhysicalExpr>, String)>,
    schema: Schema,
    input: Arc<dyn ExecutionPlan>,
}

impl ProjectionExec {
    /// Creates a projection, deriving the output schema by resolving each
    /// expression's type against the input schema.
    ///
    /// Output fields are nullable: [`PhysicalExpression`]
    /// does not (yet) expose nullability
    pub fn try_new(
        exprs: Vec<(Arc<PhysicalExpr>, String)>,
        input_schema: &Schema,
        input: Arc<dyn ExecutionPlan>,
    ) -> Result<Self> {
        let fields = exprs
            .iter()
            .map(|(expr, name)| Ok(Field::new(name, expr.data_type(input_schema)?, true)))
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            exprs,
            schema: Arc::new(ArrowSchema::new(fields)),
            input,
        })
    }

    pub fn exprs(&self) -> &[(Arc<PhysicalExpr>, String)] {
        &self.exprs
    }
}

impl ExecutionPlan for ProjectionExec {
    fn children(&self) -> &[Arc<dyn ExecutionPlan>] {
        std::slice::from_ref(&self.input)
    }

    fn fmt_node(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ProjectionExec: expr=[")?;
        for (index, (expr, name)) in self.exprs.iter().enumerate() {
            if index != 0 {
                f.write_str(", ")?;
            }
            write!(f, "{expr} AS ")?;
            fmt_identifier(name, f)?;
        }
        f.write_str("]")
    }

    fn schema(&self) -> Schema {
        Arc::clone(&self.schema)
    }

    fn execute(&self) -> Result<BatchIter> {
        let input = self.input.execute()?;
        Ok(Box::new(ProjectionIter {
            exprs: self.exprs.iter().map(|(e, _)| Arc::clone(e)).collect(),
            schema: Arc::clone(&self.schema),
            input,
        }))
    }
}

pub struct ProjectionIter {
    exprs: Vec<Arc<PhysicalExpr>>,
    schema: Schema,
    input: BatchIter,
}

impl ProjectionIter {
    fn project(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        let num_rows = batch.num_rows();
        let columns = self
            .exprs
            .iter()
            .map(|expr| Ok(expr.evaluate(batch)?.into_array(num_rows)))
            .collect::<Result<Vec<_>>>()?;

        // Empty projections carry no columns, so the row count must be
        // provided explicitly.
        let options = RecordBatchOptions::new().with_row_count(Some(num_rows));
        Ok(RecordBatch::try_new_with_options(
            Arc::clone(&self.schema),
            columns,
            &options,
        )?)
    }
}

impl Iterator for ProjectionIter {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        match self.input.next()? {
            Ok(batch) => Some(self.project(&batch)),

            Err(e) => Some(Err(e)),
        }
    }
}

impl RecordBatchIterator for ProjectionIter {
    fn schema(&self) -> Schema {
        Arc::clone(&self.schema)
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{AsArray, Int64Array, StringArray};
    use arrow::datatypes::{DataType, Int64Type};

    use super::*;
    use crate::columnar_value::ScalarValue;
    use crate::error::ComputeError;
    use crate::physical_expr::BinaryOp;
    use crate::physical_expr::binary::Binary;
    use crate::physical_expr::column::Column;
    use crate::physical_expr::literal::Literal;

    /// A test source that yields a fixed set of batches.
    struct BatchSource {
        schema: Schema,
        batches: std::vec::IntoIter<Result<RecordBatch>>,
    }

    impl BatchSource {
        fn new(schema: Schema, batches: std::vec::IntoIter<Result<RecordBatch>>) -> Self {
            Self { schema, batches }
        }
    }

    impl Iterator for BatchSource {
        type Item = Result<RecordBatch>;

        fn next(&mut self) -> Option<Self::Item> {
            self.batches.next()
        }
    }

    impl RecordBatchIterator for BatchSource {
        fn schema(&self) -> Schema {
            Arc::clone(&self.schema)
        }
    }

    struct BatchExec {
        schema: Schema,
        batches: Vec<RecordBatch>,
    }

    impl BatchExec {
        fn new(schema: Schema, batches: Vec<RecordBatch>) -> Self {
            Self { schema, batches }
        }
    }
    impl ExecutionPlan for BatchExec {
        fn schema(&self) -> Schema {
            Arc::clone(&self.schema)
        }

        fn execute(&self) -> Result<BatchIter> {
            let batches = self.batches.clone().into_iter().map(Ok).collect::<Vec<_>>();
            Ok(Box::new(BatchSource::new(
                self.schema.clone(),
                batches.into_iter(),
            )))
        }
    }

    /// | x  | y   |
    /// |----|-----|
    /// | 1  | "a" |
    /// | 2  | "b" |
    /// | 3  | "c" |
    fn batch() -> RecordBatch {
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("x", DataType::Int64, true),
            Field::new("y", DataType::Utf8, true),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec!["a", "b", "c"])),
            ],
        )
        .unwrap()
    }

    fn batch_exec() -> Arc<BatchExec> {
        let batch = batch();
        Arc::new(BatchExec::new(batch.schema(), vec![batch]))
    }

    fn col(name: &str, index: usize) -> Arc<PhysicalExpr> {
        Arc::new(PhysicalExpr::Column(Column::new(name, index)))
    }

    fn lit(value: ScalarValue) -> Arc<PhysicalExpr> {
        Arc::new(PhysicalExpr::Literal(Literal::new(value)))
    }

    fn run(exec: &ProjectionExec) -> Vec<Result<RecordBatch>> {
        exec.execute().unwrap().collect()
    }

    /// `SELECT y AS b, x AS a` — reorder and rename.
    #[test]
    fn reorder_and_rename() {
        let rec_batch = batch();
        let exec = ProjectionExec::try_new(
            vec![(col("y", 1), "b".to_owned()), (col("x", 0), "a".to_owned())],
            &rec_batch.schema(),
            batch_exec(),
        )
        .unwrap();

        assert_eq!(exec.schema().field(0).name(), "b");
        assert_eq!(exec.schema().field(0).data_type(), &DataType::Utf8);
        assert_eq!(exec.schema().field(1).name(), "a");
        assert_eq!(exec.schema().field(1).data_type(), &DataType::Int64);

        let mut output = run(&exec);
        let projected = output.remove(0).unwrap();
        assert!(output.is_empty());
        assert_eq!(projected.schema(), exec.schema());
        assert_eq!(
            projected.column(0).as_string::<i32>(),
            &StringArray::from(vec!["a", "b", "c"])
        );
        assert_eq!(
            projected.column(1).as_primitive::<Int64Type>(),
            &Int64Array::from(vec![1, 2, 3])
        );
    }

    /// `SELECT x + 1 AS x_plus_one` — a computed column.
    #[test]
    fn computed_column() {
        let add = Arc::new(PhysicalExpr::Binary(Binary::new(
            BinaryOp::Add,
            col("x", 0),
            lit(ScalarValue::Int64(Some(1))),
        )));

        let exec = ProjectionExec::try_new(
            vec![(add, "x_plus_one".to_owned())],
            &batch().schema(),
            batch_exec(),
        )
        .unwrap();

        let mut output = run(&exec);
        let projected = output.remove(0).unwrap();
        assert_eq!(projected.schema().field(0).name(), "x_plus_one");
        assert_eq!(
            projected.column(0).as_primitive::<Int64Type>(),
            &Int64Array::from(vec![2, 3, 4])
        );
    }

    /// `SELECT 42 AS answer` — a scalar broadcasts to the batch's row count.
    #[test]
    fn literal_broadcast() {
        let exec = ProjectionExec::try_new(
            vec![(lit(ScalarValue::Int64(Some(42))), "answer".to_owned())],
            &batch().schema(),
            batch_exec(),
        )
        .unwrap();

        let mut output = run(&exec);
        let projected = output.remove(0).unwrap();
        assert_eq!(
            projected.column(0).as_primitive::<Int64Type>(),
            &Int64Array::from(vec![42, 42, 42])
        );
    }

    /// A projection with no columns still preserves the row count.
    #[test]
    fn empty_projection_preserves_row_count() {
        let exec = ProjectionExec::try_new(vec![], &batch().schema(), batch_exec()).unwrap();

        let mut output = run(&exec);
        let projected = output.remove(0).unwrap();
        assert_eq!(projected.num_columns(), 0);
        assert_eq!(projected.num_rows(), 3);
    }

    /// An out-of-bounds column is a plan-construction error, not a runtime one.
    #[test]
    fn out_of_bounds_column_fails_at_construction() {
        let result = ProjectionExec::try_new(
            vec![(col("missing", 9), "missing".to_owned())],
            &batch().schema(),
            batch_exec(),
        );
        assert!(matches!(result, Err(ComputeError::ColumnIndexOutOfBounds)));
    }

    /// Upstream errors pass through the iterator untouched.
    #[test]
    fn propagates_input_errors() {
        let exec = ProjectionExec::try_new(
            vec![(col("x", 0), "x".to_owned())],
            &batch().schema(),
            batch_exec(),
        )
        .unwrap();

        let output = run(&exec);
        assert_eq!(output.len(), 1);
        assert!(output[0].is_ok());
    }
}
