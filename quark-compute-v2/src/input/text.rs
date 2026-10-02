use std::num::NonZero;
use std::range::Range;
use std::sync::{Arc, LazyLock};

use arrow::array::{RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field};
use bytes::{Buf, Bytes};

use crate::exec::source::BatchSource;
use crate::exec::source::empty::EmptyBatchSource;
use crate::exec::{BatchIter, RecordBatchIterator};
use crate::input::ExtensionDirection;
use crate::{
    Result,
    input::{FormatFramer, Framing, Partition},
    schema::Schema,
};

const DEFAULT_BATCH_SIZE: NonZero<usize> = NonZero::new(256).unwrap(); // Real systems use 2048-8192 (DuckDB, Datafusion, ...)

static LINES_SCHEMA: LazyLock<Schema> = LazyLock::new(|| {
    Arc::new(arrow::datatypes::Schema::new(vec![Field::new(
        "line",
        DataType::Utf8,
        false,
    )]))
});

/// Newline-delimited plain-text records.
///
/// Each input record produces one non-null UTF-8 value.
/// CRLF terminators are removed from the resulting value.
///
/// Non UTF-8 characters are replaced with the Unicode replacement character (U+FFFD).
#[derive(Clone, Debug)]
pub struct TextFormat {
    /// The size used per [`RecordBatch`] the default is 256.
    batch_size: NonZero<usize>,
}

impl TextFormat {
    pub fn new(batch_size: NonZero<usize>) -> Self {
        Self { batch_size }
    }

    pub fn batch_size(&self) -> usize {
        self.batch_size.get()
    }
}

impl Default for TextFormat {
    fn default() -> Self {
        Self::new(DEFAULT_BATCH_SIZE)
    }
}

impl FormatFramer for TextFormat {
    fn schema(&self) -> Schema {
        LINES_SCHEMA.clone()
    }

    fn frame(&self, input: &Partition) -> Result<Framing> {
        let nominal_range = input.nominal_range;

        // When available, one prefix byte disambiguates a record starting exactly
        // at the partition boundary from a leading fragment. Legacy callers
        // without that byte retain newline-boundary ownership.
        let records_start = if input.is_first()
            || (nominal_range.start > 0 && input.data[nominal_range.start - 1] == b'\n')
        {
            nominal_range.start
        } else {
            match input.data[nominal_range]
                .iter()
                .position(|&byte| byte == b'\n')
            {
                Some(relative) => nominal_range.start + relative + 1,
                // if there are no newlines we don't own any record, so return an empty source
                None => {
                    return Ok(Framing::Complete(Box::new(EmptyBatchSource::new(
                        self.schema(),
                    ))));
                }
            }
        };

        if records_start >= nominal_range.end {
            return Ok(Framing::Complete(Box::new(EmptyBatchSource::new(
                self.schema(),
            ))));
        }
        let terminator = input.data[nominal_range.end..]
            .iter()
            .position(|&byte| byte == b'\n');

        let records_end = if input.data[nominal_range.end - 1] == b'\n' {
            nominal_range.end
        } else {
            match terminator {
                Some(relative) => nominal_range.end + relative + 1,
                None if input.start + input.data.len() as u64 == input.file_size => {
                    input.data.len()
                }
                None => return Ok(Framing::NeedsMoreData(ExtensionDirection::Suffix)),
            }
        };

        Ok(Framing::Complete(Box::new(TextBatchSource::new(
            self.schema(),
            input.clone(),
            Range {
                start: records_start,
                end: records_end,
            },
            self.batch_size,
        ))))
    }
}

struct TextBatchSource {
    schema: Schema,
    input: Partition,
    record_range: Range<usize>,
    batch_size: NonZero<usize>,
}

impl TextBatchSource {
    fn new(
        schema: Schema,
        input: Partition,
        record_range: Range<usize>,
        batch_size: NonZero<usize>,
    ) -> Self {
        Self {
            schema,
            input,
            record_range,
            batch_size,
        }
    }
}

impl BatchSource for TextBatchSource {
    fn schema(&self) -> Schema {
        self.schema.clone()
    }

    fn open(&self) -> Result<BatchIter> {
        Ok(Box::new(TextBatchIter {
            schema: self.schema.clone(),
            data: self.input.data.slice(self.record_range),
            batch_size: self.batch_size,
        }))
    }
}

struct TextBatchIter {
    schema: Schema,
    data: Bytes,
    batch_size: NonZero<usize>,
}

impl Iterator for TextBatchIter {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.data.is_empty() {
            return None;
        }

        let mut consumed = 0;

        let lines = self
            .data
            // ensures that we correctly count the number of bytes consumed, since it includes the newline character.
            // also doesn't emit an empty record if the data ends in a newline character.
            .split_inclusive(|&byte| byte == b'\n')
            .take(self.batch_size.get())
            .map(|line| {
                consumed += line.len();

                let line = match line.strip_suffix(b"\n") {
                    Some(line) => line.strip_suffix(b"\r").unwrap_or(line),
                    None => line,
                };

                String::from_utf8_lossy(line)
            });

        let column = Arc::new(StringArray::from_iter_values(lines));

        self.data.advance(consumed);

        Some(RecordBatch::try_new(self.schema.clone(), vec![column]).map_err(Into::into))
    }
}

impl RecordBatchIterator for TextBatchIter {
    fn schema(&self) -> Schema {
        self.schema.clone()
    }
}
