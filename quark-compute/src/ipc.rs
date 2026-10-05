//! In-memory Arrow IPC streams, independent of artifact storage and partitioning.
//!
//! Quark artifacts must have an explicit end-of-stream marker and no trailing
//! bytes. Unlike Arrow's general stream reader, physical EOF is not completion.
//! Header validation is eager; batch decoding and completion checks are lazy.

use std::io::{self, Read, Write};

use arrow::array::RecordBatch;
use arrow::error::ArrowError;
use arrow::ipc::{reader::StreamReader, writer::StreamWriter};
use bytes::Bytes;

use crate::Result;
use crate::exec::{BatchIter, RecordBatchIterator, source::BatchSource};
use crate::schema::Schema;

/// Encodes a schema and batches into a complete IPC stream, including for zero
/// batches. No bytes are returned unless every batch and the final marker write
/// succeed. Batch schemas must exactly match the declared schema.
pub fn encode_stream(
    schema: Schema,
    batches: impl IntoIterator<Item = Result<RecordBatch>>,
) -> Result<Bytes> {
    let mut bytes = Vec::new();
    write_stream(&mut bytes, &schema, batches)?;
    Ok(bytes.into())
}

fn write_stream(
    writer: impl Write,
    schema: &Schema,
    batches: impl IntoIterator<Item = Result<RecordBatch>>,
) -> Result<()> {
    let mut writer = StreamWriter::try_new(writer, schema)?;
    for batch in batches {
        let batch = batch?;
        if batch.schema().as_ref() != schema.as_ref() {
            return Err(ArrowError::IpcError(
                "IPC batch schema does not match declared stream schema".into(),
            )
            .into());
        }
        writer.write(&batch)?;
    }
    writer.finish()?;
    Ok(())
}

/// A reopenable source backed by shared artifact bytes. Construction reads only
/// the schema header; malformed later messages are reported during iteration.
#[derive(Clone)]
pub struct IpcBatchSource {
    bytes: Bytes,
    schema: Schema,
}

impl IpcBatchSource {
    pub fn try_new(bytes: Bytes) -> Result<Self> {
        let reader = StreamReader::try_new(ArtifactReader::new(bytes.clone()), None)?;
        Ok(Self {
            bytes,
            schema: reader.schema(),
        })
    }
}

impl BatchSource for IpcBatchSource {
    fn schema(&self) -> Schema {
        self.schema.clone()
    }

    fn open(&self) -> Result<BatchIter> {
        Ok(Box::new(IpcBatchIter {
            reader: StreamReader::try_new(ArtifactReader::new(self.bytes.clone()), None)?,
            done: false,
        }))
    }
}

struct IpcBatchIter {
    reader: StreamReader<ArtifactReader>,
    done: bool,
}

impl Iterator for IpcBatchIter {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        match self.reader.next() {
            Some(Ok(batch)) => Some(Ok(batch)),
            Some(Err(error)) => {
                self.done = true;
                Some(Err(error.into()))
            }
            None => {
                self.done = true;
                let reader = self.reader.get_ref();
                if reader.position != reader.bytes.len() {
                    Some(Err(ArrowError::IpcError(
                        "Trailing bytes after IPC end-of-stream marker".into(),
                    )
                    .into()))
                } else {
                    None
                }
            }
        }
    }
}

impl RecordBatchIterator for IpcBatchIter {
    fn schema(&self) -> Schema {
        self.reader.schema()
    }
}

// Arrow accepts UnexpectedEof while reading a message length as implicit EOS,
// even for an incomplete length prefix. Use InvalidData at physical EOF so only
// an explicit IPC end marker can successfully complete a Quark artifact. Arrow
// bounds body/metadata reads with Take, so valid messages need no EOF probe.
struct ArtifactReader {
    bytes: Bytes,
    position: usize,
}

impl ArtifactReader {
    fn new(bytes: Bytes) -> Self {
        Self { bytes, position: 0 }
    }
}

impl Read for ArtifactReader {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if buffer.is_empty() {
            return Ok(0);
        }
        if self.position == self.bytes.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Truncated IPC artifact: physical EOF before end-of-stream marker",
            ));
        }
        let count = buffer.len().min(self.bytes.len() - self.position);
        buffer[..count].copy_from_slice(&self.bytes[self.position..self.position + count]);
        self.position += count;
        Ok(count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct FailingWriter {
        remaining: usize,
        fail_flush: bool,
    }

    impl Write for FailingWriter {
        fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
            if self.remaining == 0 {
                return Err(io::Error::other("injected write failure"));
            }
            let count = self.remaining.min(buffer.len());
            self.remaining -= count;
            Ok(count)
        }
        fn flush(&mut self) -> io::Result<()> {
            if self.fail_flush {
                Err(io::Error::other("injected flush failure"))
            } else {
                Ok(())
            }
        }
    }

    #[test]
    fn write_and_finish_errors_propagate() {
        let schema = std::sync::Arc::new(arrow::datatypes::Schema::empty());
        let bytes = encode_stream(schema.clone(), []).unwrap();
        // Failure in schema write, final marker write, and final flush.
        for writer in [
            FailingWriter {
                remaining: 0,
                fail_flush: false,
            },
            FailingWriter {
                remaining: bytes.len() - 8,
                fail_flush: false,
            },
            FailingWriter {
                remaining: usize::MAX,
                fail_flush: true,
            },
        ] {
            assert!(write_stream(writer, &schema, []).is_err());
        }
        let batch = RecordBatch::try_new_with_options(
            schema.clone(),
            vec![],
            &arrow::array::RecordBatchOptions::new().with_row_count(Some(3)),
        )
        .unwrap();
        let writer = FailingWriter {
            remaining: bytes.len() - 8 + 10,
            fail_flush: false,
        };
        assert!(write_stream(writer, &schema, [Ok(batch)]).is_err());
    }
}
