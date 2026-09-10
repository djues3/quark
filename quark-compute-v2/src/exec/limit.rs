use std::fmt;
use std::sync::Arc;

use arrow::array::RecordBatch;

use crate::Result;
use crate::exec::{BatchIter, ExecutionPlan, RecordBatchIterator};
use crate::schema::Schema;

pub struct LimitExec {
    target: usize,
    input_schema: Schema,
    input: Arc<dyn ExecutionPlan>,
}

impl LimitExec {
    pub fn new(target: usize, input_schema: &Schema, input: Arc<dyn ExecutionPlan>) -> Self {
        Self {
            target,
            input_schema: input_schema.clone(),
            input,
        }
    }
}

impl ExecutionPlan for LimitExec {
    fn children(&self) -> &[Arc<dyn ExecutionPlan>] {
        std::slice::from_ref(&self.input)
    }

    fn fmt_node(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "LimitExec: limit={}", self.target)
    }

    fn schema(&self) -> Schema {
        Arc::clone(&self.input_schema)
    }

    fn execute(&self) -> Result<super::BatchIter> {
        let input = self.input.execute()?;
        Ok(Box::new(LimitIter {
            remaining: self.target,
            schema: self.input_schema.clone(),
            input,
        }))
    }
}

pub struct LimitIter {
    remaining: usize,
    schema: Schema,
    input: BatchIter,
}

impl Iterator for LimitIter {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }

        match self.input.next()? {
            Err(err) => Some(Err(err)),
            Ok(batch) => {
                let take = self.remaining.min(batch.num_rows());
                self.remaining -= take;
                if take == batch.num_rows() {
                    Some(Ok(batch))
                } else {
                    Some(Ok(batch.slice(0, take)))
                }
            }
        }
    }
}

impl RecordBatchIterator for LimitIter {
    fn schema(&self) -> Schema {
        self.schema.clone()
    }
}
