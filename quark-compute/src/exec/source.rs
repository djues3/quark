use std::fmt;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

use crate::physical_expr::fmt_identifier;
use crate::{
    Result,
    exec::{BatchIter, ExecutionPlan},
    schema::Schema,
};

/// A source of Arrow record batches.
pub trait BatchSource: Send + Sync + 'static {
    /// Schema of every batch produced by this source.
    fn schema(&self) -> Schema;

    /// Opens the source and returns an iterator over the batches it produces.
    fn open(&self) -> Result<BatchIter>;
}

pub struct SourceExec {
    source: Box<dyn BatchSource>,
}

impl SourceExec {
    pub fn new(source: Box<dyn BatchSource>) -> Self {
        Self { source }
    }
}

impl ExecutionPlan for SourceExec {
    fn fmt_node(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SourceExec: schema=[")?;
        for (index, field) in self.source.schema().fields().iter().enumerate() {
            if index != 0 {
                f.write_str(", ")?;
            }
            fmt_identifier(field.name(), f)?;
            write!(f, ": {}", field.data_type())?;
            if field.is_nullable() {
                f.write_str("?")?;
            }
        }
        f.write_str("]")
    }

    fn schema(&self) -> Schema {
        self.source.schema()
    }

    fn execute(&self) -> Result<BatchIter> {
        self.source.open()
    }
}

pub mod empty {
    use super::*;
    use crate::exec::RecordBatchIterator;
    use arrow::array::RecordBatch;

    /// A [`BatchSource`] that returns produces no batches.
    pub struct EmptyBatchSource {
        schema: Schema,
    }

    impl EmptyBatchSource {
        pub const fn new(schema: Schema) -> Self {
            Self { schema }
        }
    }

    impl BatchSource for EmptyBatchSource {
        fn schema(&self) -> Schema {
            self.schema.clone()
        }

        fn open(&self) -> Result<BatchIter> {
            Ok(Box::new(EmptyBatchIter {
                schema: self.schema.clone(),
            }))
        }
    }

    pub struct EmptyBatchIter {
        schema: Schema,
    }

    impl Iterator for EmptyBatchIter {
        type Item = Result<RecordBatch>;

        fn next(&mut self) -> Option<Self::Item> {
            None
        }
    }

    impl RecordBatchIterator for EmptyBatchIter {
        fn schema(&self) -> Schema {
            self.schema.clone()
        }
    }
}

/// Count rows as the driver consumes batches, including rows later filtered
/// out. Keep the counter outside the execution tree so it survives the sink.
pub struct CountingSource {
    pub inner: Box<dyn BatchSource>,
    pub rows: Arc<AtomicU64>,
}

impl BatchSource for CountingSource {
    fn schema(&self) -> Schema {
        self.inner.schema()
    }

    fn open(&self) -> Result<BatchIter> {
        Ok(Box::new(CountingIter {
            inner: self.inner.open()?,
            rows: self.rows.clone(),
        }))
    }
}

struct CountingIter {
    inner: BatchIter,
    rows: Arc<AtomicU64>,
}

impl Iterator for CountingIter {
    type Item = Result<arrow::array::RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        let batch = self.inner.next()?;
        if let Ok(batch) = &batch {
            self.rows
                .fetch_add(batch.num_rows() as u64, Ordering::Relaxed);
        }
        Some(batch)
    }
}

impl super::RecordBatchIterator for CountingIter {
    fn schema(&self) -> Schema {
        self.inner.schema()
    }
}
