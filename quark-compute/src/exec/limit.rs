use std::fmt;
use std::sync::Arc;

use arrow::array::RecordBatch;

use crate::Result;
use crate::exec::{BatchIter, ExecutionPlan, RecordBatchIterator};
use crate::schema::Schema;

pub struct LimitExec {
    target: usize,
    offset: usize,
    input_schema: Schema,
    input: Arc<dyn ExecutionPlan>,
}

impl LimitExec {
    pub fn new(target: usize, input_schema: &Schema, input: Arc<dyn ExecutionPlan>) -> Self {
        Self::new_with_offset(target, 0, input_schema, input)
    }

    pub fn new_with_offset(
        target: usize,
        offset: usize,
        input_schema: &Schema,
        input: Arc<dyn ExecutionPlan>,
    ) -> Self {
        Self {
            target,
            offset,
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
        if self.offset == 0 {
            write!(f, "LimitExec: limit={}", self.target)
        } else {
            write!(
                f,
                "LimitExec: limit={}, offset={}",
                self.target, self.offset
            )
        }
    }

    fn schema(&self) -> Schema {
        Arc::clone(&self.input_schema)
    }

    fn execute(&self) -> Result<super::BatchIter> {
        let input = self.input.execute()?;
        Ok(Box::new(LimitIter {
            remaining: self.target,
            skip: self.offset,
            schema: self.input_schema.clone(),
            input,
        }))
    }
}

pub struct LimitIter {
    remaining: usize,
    skip: usize,
    schema: Schema,
    input: BatchIter,
}

impl Iterator for LimitIter {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }

        loop {
            return match self.input.next()? {
                Err(err) => Some(Err(err)),
                Ok(batch) => {
                    let num_rows = batch.num_rows();
                    if num_rows == 0 {
                        continue;
                    }
                    if self.skip >= num_rows {
                        self.skip -= num_rows;
                        continue;
                    }
                    let start = self.skip;
                    self.skip = 0;
                    let available = num_rows - start;
                    let take = self.remaining.min(available);
                    self.remaining -= take;
                    if start == 0 && take == num_rows {
                        Some(Ok(batch))
                    } else {
                        Some(Ok(batch.slice(start, take)))
                    }
                }
            };
        }
    }
}

impl RecordBatchIterator for LimitIter {
    fn schema(&self) -> Schema {
        self.schema.clone()
    }
}
