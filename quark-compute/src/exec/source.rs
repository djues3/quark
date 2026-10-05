use std::fmt;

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
