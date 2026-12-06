use std::fmt;
use std::sync::Arc;

use arrow::array::{Array, AsArray, RecordBatch};
use arrow::datatypes::DataType;

use crate::Result;
use crate::exec::{BatchIter, ExecutionPlan, RecordBatchIterator};
use crate::physical_expr::{PhysicalExpr, PhysicalExpression};
use crate::schema::Schema;

pub struct FilterExec {
    predicate: Arc<PhysicalExpr>,
    input_schema: Schema,
    input: Arc<dyn ExecutionPlan>,
}

impl FilterExec {
    pub fn try_new(
        predicate: Arc<PhysicalExpr>,
        input_schema: &Schema,
        input: Arc<dyn ExecutionPlan>,
    ) -> Result<Self> {
        match predicate.data_type(input_schema)? {
            DataType::Boolean => Ok(Self {
                predicate,
                input_schema: input_schema.clone(),
                input,
            }),
            other => Err(crate::error::ComputeError::PlanError(format!(
                "Expected to get datatype boolean, got: {other:?}"
            ))),
        }
    }

    pub fn predicate(&self) -> &Arc<PhysicalExpr> {
        &self.predicate
    }
}

impl ExecutionPlan for FilterExec {
    fn children(&self) -> &[Arc<dyn ExecutionPlan>] {
        std::slice::from_ref(&self.input)
    }

    fn fmt_node(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "FilterExec: {}", self.predicate)
    }

    fn schema(&self) -> Schema {
        Arc::clone(&self.input_schema)
    }

    fn execute(&self) -> Result<super::BatchIter> {
        let input = self.input.execute()?;
        Ok(Box::new(FilterIter {
            predicate: self.predicate.clone(),
            schema: self.input_schema.clone(),
            input,
        }))
    }
}

pub struct FilterIter {
    predicate: Arc<PhysicalExpr>,
    schema: Schema,
    input: BatchIter,
}

impl FilterIter {
    fn filter_batch(&self, batch: RecordBatch) -> Result<Option<RecordBatch>> {
        if batch.num_rows() == 0 {
            return Ok(None);
        }
        let array = self
            .predicate
            .evaluate(&batch)?
            .try_into_array(batch.num_rows())?;

        if array.len() != batch.num_rows() {
            return Err(crate::error::ComputeError::PlanError(format!(
                "Filter predicate produced {} values for a batch containing {} rows",
                array.len(),
                batch.num_rows()
            )));
        }

        let bool_array = array.as_boolean_opt().ok_or_else(|| {
            crate::error::ComputeError::PlanError(format!(
                "Filter predicate must be Boolean, got {:?}",
                array.data_type()
            ))
        })?;

        let matched = bool_array.true_count();
        if matched == 0 {
            return Ok(None);
        }
        if matched == batch.num_rows() && bool_array.null_count() == 0 {
            return Ok(Some(batch));
        }

        Ok(Some(arrow_select::filter::filter_record_batch(
            &batch, bool_array,
        )?))
    }
}

impl Iterator for FilterIter {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            match self.input.next()? {
                Ok(batch) => match self.filter_batch(batch) {
                    Ok(Some(filtered)) => return Some(Ok(filtered)),
                    Ok(None) => continue,
                    Err(err) => return Some(Err(err)),
                },
                Err(err) => return Some(Err(err)),
            }
        }
    }
}

impl RecordBatchIterator for FilterIter {
    fn schema(&self) -> Schema {
        self.schema.clone()
    }
}
