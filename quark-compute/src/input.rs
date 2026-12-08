use std::range::Range;

use crate::Result;
use crate::exec::source::BatchSource;
use crate::exec::{BatchIter, RecordBatchIterator};
use crate::schema::Schema;
use arrow::array::RecordBatch;
use bytes::Bytes;

pub mod concat;
pub mod parquet;
pub mod structured;
pub mod text;

/// The complete newline-delimited records whose first byte belongs to this partition.
/// All record formats without embedded physical newlines share this ownership rule.
fn newline_records(input: &Partition) -> std::result::Result<Range<usize>, ExtensionDirection> {
    let nominal = input.nominal_range;
    let start = if input.is_first() || (nominal.start > 0 && input.data[nominal.start - 1] == b'\n')
    {
        nominal.start
    } else {
        match memchr::memchr(b'\n', &input.data[nominal]) {
            Some(relative) => nominal.start + relative + 1,
            None => {
                return Ok(Range {
                    start: nominal.end,
                    end: nominal.end,
                });
            }
        }
    };
    if start >= nominal.end {
        return Ok(Range { start, end: start });
    }
    let end = if input.data[nominal.end - 1] == b'\n' {
        nominal.end
    } else {
        match memchr::memchr(b'\n', &input.data[nominal.end..]) {
            Some(relative) => nominal.end + relative + 1,
            None if input.start + input.data.len() as u64 == input.file_size => input.data.len(),
            None => return Err(ExtensionDirection::Suffix),
        }
    };
    Ok(Range { start, end })
}

/// Prepares byte partitions of a record-oriented format for decoding.
///
/// A [`FormatFramer`] identifies the records owned by a [`Partition`].
/// It excludes any leading fragment owned by another partition, and determines where
/// the final record ends. This may require additional bytes beyond the partition's initial
/// boundary.
///
/// Framing performs no I/O. If available bytes are not sufficient, the framer returns the partition
/// to the caller. The caller should then extend the partition and retry.
///
pub trait FormatFramer: Send + Sync + 'static {
    /// The schema returned by this format.
    fn schema(&self) -> Schema;

    /// Attempts to frame a [`Partition`]. If successful, returns a range of bytes that can be decoded into [`RecordBatch`]es.
    ///
    ///
    /// `input.nominal_range` is the range of `input.data` known to be owned by the partition.
    /// `input.start` is the offset of the first byte of `input.data` in the file.
    ///
    /// # Returns
    ///
    /// On success, a non-empty record range satisfies (`records`):
    /// - `nominal_range.start` <= `records.start` <= `nominal_range.end`
    /// - `nominal_range.end` <= `records.end` <= `data.len()`
    ///
    /// All offsets are relative to `input.data`.
    ///
    /// ```text
    /// data:          [--------------------]
    /// nominal_range: [-------------]
    /// framed range:      [--------------]
    /// ```
    ///
    /// If the partition owns no records, returns `Framing::Complete` with an empty range.
    ///
    /// If an owned record extends beyond `input.data`, returns `Framing::NeedsMoreData`. The caller must
    /// extend `input.data` and retry.
    fn frame(&self, input: &Partition) -> Result<Framing>;
}

/// A partition of a file.
///
/// A partition is a range of bytes that is owned by this partition and can be decoded into
/// [`RecordBatch`]es.
///
#[derive(Debug, Clone)]
pub struct Partition {
    /// The bytes of the partition.
    data: Bytes,
    /// The offset of the first byte of `data` in the file.
    start: u64,
    /// The range of the partition that is owned.
    nominal_range: Range<usize>,
    /// The size of the file in bytes.
    file_size: u64,
}

impl Partition {
    pub fn new(data: Bytes, start: u64, nominal_range: Range<usize>, file_size: u64) -> Self {
        Self {
            data,
            start,
            nominal_range,
            file_size,
        }
    }

    pub fn data(&self) -> &Bytes {
        &self.data
    }

    pub fn into_data(self) -> Bytes {
        self.data
    }

    pub fn start(&self) -> u64 {
        self.start
    }

    pub fn nominal_range(&self) -> &Range<usize> {
        &self.nominal_range
    }

    pub fn file_size(&self) -> u64 {
        self.file_size
    }

    /// Returns true if this partition is the first in the file
    pub const fn is_first(&self) -> bool {
        self.start as usize + self.nominal_range.start == 0
    }

    /// Returns true if this partition is the last in the file (i.e. if it owns the rest of the records)
    pub const fn is_last(&self) -> bool {
        self.start as usize + self.nominal_range.end == self.file_size as usize
    }
}

/// Direction in which to extend a partition if decoding needs more data.
/// Right now, only [`ExtensionDirection::Suffix`] is supported, but more variants
/// may be added in the future.
pub enum ExtensionDirection {
    Suffix,
}

/// Result of framing a partition.
/// Indicates whether the framing succeeds or needs more data.
pub enum Framing {
    Complete(Box<dyn BatchSource>),
    NeedsMoreData(ExtensionDirection),
}

/// A [`BatchSource`] that reads from a in-memory [`Vec<RecordBatch>`].
///
/// This is mostly meant to be used for testing and prototyping.
pub struct VecSource {
    schema: Schema,
    data: Vec<RecordBatch>,
}

impl VecSource {
    pub fn new(schema: Schema, data: Vec<RecordBatch>) -> Self {
        Self { schema, data }
    }
}

impl BatchSource for VecSource {
    fn schema(&self) -> Schema {
        self.schema.clone()
    }

    fn open(&self) -> Result<BatchIter> {
        Ok(Box::new(VecSourceIterator {
            schema: self.schema.clone(),
            data: self.data.clone().into_iter(),
        }))
    }
}

struct VecSourceIterator {
    schema: Schema,
    data: std::vec::IntoIter<RecordBatch>,
}

impl Iterator for VecSourceIterator {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        self.data.next().map(Ok)
    }
}

impl RecordBatchIterator for VecSourceIterator {
    fn schema(&self) -> Schema {
        self.schema.clone()
    }
}
