//! A lazy, positional stream of sources. Incoming field names are normalized to
//! the declared schema; column count, types, and nullability must match exactly.
//! Sources are consumed in the order supplied by the caller.

use crate::exec::{BatchIter, RecordBatchIterator, source::BatchSource};
use crate::{Result, error::ComputeError, schema::Schema};
use arrow::array::{RecordBatch, RecordBatchOptions};
use std::{collections::VecDeque, sync::Arc};

pub struct ConcatSource {
    schema: Schema,
    sources: Vec<Arc<dyn BatchSource>>,
}

impl ConcatSource {
    pub fn try_new(schema: Schema, sources: Vec<Box<dyn BatchSource>>) -> Result<Self> {
        for source in &sources {
            validate_schema(&schema, &source.schema())?;
        }
        Ok(Self {
            schema,
            sources: sources.into_iter().map(Arc::from).collect(),
        })
    }
}

impl BatchSource for ConcatSource {
    fn schema(&self) -> Schema {
        self.schema.clone()
    }
    fn open(&self) -> Result<BatchIter> {
        Ok(Box::new(ConcatIter {
            schema: self.schema.clone(),
            sources: self.sources.clone().into(),
            active: None,
            done: false,
        }))
    }
}

struct ConcatIter {
    schema: Schema,
    sources: VecDeque<Arc<dyn BatchSource>>,
    active: Option<BatchIter>,
    done: bool,
}

impl ConcatIter {
    fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
        loop {
            if let Some(active) = &mut self.active {
                if let Some(batch) = active.next() {
                    let batch = batch?;
                    if active.schema().fields() != batch.schema().fields() {
                        return Err(ComputeError::PlanError(
                            "A concatenated source changed its batch schema".into(),
                        ));
                    }
                    validate_schema(&self.schema, &batch.schema())?;
                    return Ok(Some(RecordBatch::try_new_with_options(
                        self.schema.clone(),
                        batch.columns().to_vec(),
                        &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
                    )?));
                }
                self.active = None;
            }
            let Some(source) = self.sources.pop_front() else {
                return Ok(None);
            };
            let active = source.open()?;
            validate_schema(&self.schema, &active.schema())?;
            self.active = Some(active);
        }
    }
}

impl Iterator for ConcatIter {
    type Item = Result<RecordBatch>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        match self.next_batch() {
            Ok(Some(batch)) => Some(Ok(batch)),
            Ok(None) => {
                self.done = true;
                None
            }
            Err(error) => {
                self.done = true;
                self.active = None;
                self.sources.clear();
                Some(Err(error))
            }
        }
    }
}
impl RecordBatchIterator for ConcatIter {
    fn schema(&self) -> Schema {
        self.schema.clone()
    }
}

fn validate_schema(expected: &Schema, actual: &Schema) -> Result<()> {
    if expected.fields().len() != actual.fields().len()
        || expected
            .fields()
            .iter()
            .zip(actual.fields())
            .any(|(a, b)| a.data_type() != b.data_type() || a.is_nullable() != b.is_nullable())
    {
        return Err(ComputeError::PlanError(
            "Concatenated source schema has incompatible column count, types, or nullability"
                .into(),
        ));
    }
    Ok(())
}
