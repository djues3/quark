//! Typed JSONL and CSV readers over independently framed file partitions.
use std::{collections::HashSet, io::Cursor, num::NonZeroUsize, sync::Arc};

use arrow::{
    array::RecordBatch,
    datatypes::{DataType, Field},
};
use bytes::Bytes;
use quark_plan::CsvOptions;

use super::{FormatFramer, Framing, Partition, newline_records};
use crate::{
    Result,
    error::ComputeError,
    exec::{BatchIter, RecordBatchIterator, source::BatchSource},
    schema::Schema,
};

fn invalid(message: impl Into<String>) -> ComputeError {
    ComputeError::InvalidStructuredInput(message.into())
}

#[derive(Clone)]
enum Decoder {
    JsonLines,
    Csv {
        read_schema: Schema,
        projection: Vec<usize>,
        delimiter: u8,
        header_end: u64,
    },
}

/// CSV headers are resolved from a file prefix, independently of partition order.
#[derive(Clone)]
pub struct StructuredFormat {
    schema: Schema,
    batch_size: NonZeroUsize,
    decoder: Decoder,
}

impl StructuredFormat {
    pub fn json_lines(schema: Schema, batch_size: NonZeroUsize) -> Self {
        Self {
            schema,
            batch_size,
            decoder: Decoder::JsonLines,
        }
    }

    /// `header` is the file prefix through the first nonempty physical line.
    /// Supply an empty slice for headerless CSV or an empty file.
    pub fn csv(
        schema: Schema,
        options: &CsvOptions,
        header: &[u8],
        batch_size: NonZeroUsize,
    ) -> Result<Self> {
        let projection = (0..schema.fields().len()).collect();
        Self::csv_projected(schema, projection, options, header, batch_size)
    }

    /// Decode only selected positions from the full declared CSV layout.
    /// Header lookup maps those positions by name; headerless files retain the
    /// original positions. An empty projection preserves record counts.
    pub fn csv_projected(
        full_schema: Schema,
        columns: Vec<usize>,
        options: &CsvOptions,
        header: &[u8],
        batch_size: NonZeroUsize,
    ) -> Result<Self> {
        let schema = Arc::new(full_schema.project(&columns)?);
        if options.has_embedded_newlines {
            return Err(invalid("CSV embedded newlines are not supported"));
        }
        if matches!(options.delimiter, b'\n' | b'\r' | b'"') {
            return Err(invalid("CSV delimiter cannot be a newline or quote"));
        }
        let mut read_schema = full_schema.clone();
        let mut projection = columns;
        let header_end = if options.has_header {
            validate_csv(header, options.delimiter)?;
            let mut reader = csv::ReaderBuilder::new()
                .has_headers(false)
                .delimiter(options.delimiter)
                .from_reader(header);
            if let Some(record) = reader.records().next() {
                let record =
                    record.map_err(|error| invalid(format!("Invalid CSV header: {error}")))?;
                let mut names = HashSet::new();
                if record.iter().any(|name| !names.insert(name)) {
                    return Err(invalid("Duplicate CSV header column"));
                }
                projection = schema
                    .fields()
                    .iter()
                    .map(|field| {
                        record
                            .iter()
                            .position(|name| name == field.name())
                            .ok_or_else(|| {
                                invalid(format!("CSV header is missing field {}", field.name()))
                            })
                    })
                    .collect::<Result<_>>()?;
                // Width validation includes unselected columns; decode only the
                // selected fields, in the declared schema's order.
                let fields: Vec<_> = record
                    .iter()
                    .map(|name| {
                        full_schema
                            .field_with_name(name)
                            .cloned()
                            .unwrap_or_else(|_| Field::new(name, DataType::Utf8, true))
                    })
                    .collect();
                read_schema = Arc::new(arrow::datatypes::Schema::new(fields));
            }
            header.len() as u64
        } else {
            0
        };
        Ok(Self {
            schema,
            batch_size,
            decoder: Decoder::Csv {
                read_schema,
                projection,
                delimiter: options.delimiter,
                header_end,
            },
        })
    }

    /// Returns the length of the prefix needed to resolve a CSV header. Blank
    /// physical lines are ignored, consistently with the CSV reader.
    pub fn csv_header_end(bytes: &[u8], eof: bool) -> Option<usize> {
        let mut offset = 0;
        while offset < bytes.len() {
            let Some(relative) = bytes[offset..]
                .iter()
                .position(|byte| matches!(byte, b'\r' | b'\n'))
            else {
                return eof.then_some(bytes.len());
            };
            let terminator = offset + relative;
            let mut end = terminator + 1;
            if bytes[terminator] == b'\r' {
                if end == bytes.len() && !eof {
                    return None;
                }
                if bytes.get(end) == Some(&b'\n') {
                    end += 1;
                }
            }
            if terminator > offset {
                return Some(end);
            }
            offset = end;
        }
        eof.then_some(bytes.len())
    }
}

impl FormatFramer for StructuredFormat {
    fn schema(&self) -> Schema {
        self.schema.clone()
    }

    fn frame(&self, input: &Partition) -> Result<Framing> {
        let mut records = match newline_records(input) {
            Ok(records) => records,
            Err(direction) => return Ok(Framing::NeedsMoreData(direction)),
        };
        if let Decoder::Csv { header_end, .. } = &self.decoder {
            let skip = header_end
                .saturating_sub(input.start())
                .min(records.end as u64) as usize;
            records.start = records.start.max(skip);
        }
        Ok(Framing::Complete(Box::new(StructuredSource {
            format: self.clone(),
            data: input.data().slice(records),
        })))
    }
}

struct StructuredSource {
    format: StructuredFormat,
    data: Bytes,
}

impl BatchSource for StructuredSource {
    fn schema(&self) -> Schema {
        self.format.schema.clone()
    }

    fn open(&self) -> Result<BatchIter> {
        let inner: Box<dyn Iterator<Item = Result<RecordBatch>> + Send + Sync> =
            match &self.format.decoder {
                Decoder::JsonLines => Box::new(JsonIter {
                    data: self.data.clone(),
                    schema: self.schema(),
                    batch_size: self.format.batch_size,
                }),
                Decoder::Csv {
                    read_schema,
                    projection,
                    delimiter,
                    ..
                } => {
                    validate_csv(&self.data, *delimiter)?;
                    let reader = arrow::csv::ReaderBuilder::new(read_schema.clone())
                        .with_header(false)
                        .with_delimiter(*delimiter)
                        .with_batch_size(self.format.batch_size.get())
                        .with_projection(projection.clone())
                        .build(Cursor::new(self.data.clone()))?;
                    Box::new(reader.map(|batch| batch.map_err(Into::into)))
                }
            };
        Ok(Box::new(StructuredIter {
            schema: self.schema(),
            inner,
            failed: false,
        }))
    }
}

struct StructuredIter {
    schema: Schema,
    inner: Box<dyn Iterator<Item = Result<RecordBatch>> + Send + Sync>,
    failed: bool,
}
impl Iterator for StructuredIter {
    type Item = Result<RecordBatch>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        let next = self.inner.next()?;
        self.failed = next.is_err();
        Some(next)
    }
}
impl RecordBatchIterator for StructuredIter {
    fn schema(&self) -> Schema {
        self.schema.clone()
    }
}

struct JsonIter {
    data: Bytes,
    schema: Schema,
    batch_size: NonZeroUsize,
}
impl Iterator for JsonIter {
    type Item = Result<RecordBatch>;
    fn next(&mut self) -> Option<Self::Item> {
        let mut rows = Vec::with_capacity(self.batch_size.get());
        while !self.data.is_empty() && rows.len() < self.batch_size.get() {
            let end = self
                .data
                .iter()
                .position(|&byte| byte == b'\n')
                .map_or(self.data.len(), |i| i + 1);
            let line = self.data.split_to(end);
            if line.iter().all(u8::is_ascii_whitespace) {
                continue;
            }
            // Validate one object per physical line. Arrow's raw JSON reader
            // also accepts pretty-printed/multiple concatenated values, which
            // would make decoding depend on the partition boundaries.
            match serde_json::from_slice::<serde_json::Value>(&line) {
                Ok(value) if value.is_object() => {
                    // Arrow accepts floating JSON numbers for integer columns
                    // by truncation. Preserve Int64's exact input contract.
                    for field in self.schema.fields() {
                        if field.data_type() == &DataType::Int64
                            && let Some(number) =
                                value.get(field.name()).filter(|value| value.is_number())
                            && number.as_i64().is_none()
                        {
                            return Some(Err(invalid(format!(
                                "JSONL field {} is not an Int64",
                                field.name()
                            ))));
                        }
                    }
                    rows.push(value);
                }
                Ok(_) => return Some(Err(invalid("JSONL records must be objects"))),
                Err(error) => return Some(Err(invalid(format!("Invalid JSONL record: {error}")))),
            }
        }
        if rows.is_empty() {
            return None;
        }
        Some((|| {
            let mut decoder = arrow::json::ReaderBuilder::new(self.schema.clone())
                .with_batch_size(self.batch_size.get())
                .build_decoder()?;
            decoder.serialize(&rows)?;
            decoder
                .flush()?
                .ok_or_else(|| invalid("JSONL decoder produced no batch"))
        })())
    }
}

/// Reject malformed quoting and embedded CR/LF before Arrow's permissive CSV
/// parser can merge physical lines or accept an unterminated quoted field.
fn validate_csv(bytes: &[u8], delimiter: u8) -> Result<()> {
    if let Err(error) = simdutf8::basic::from_utf8(bytes) {
        return Err(invalid(format!("CSV is not UTF-8: {error}")));
    }
    let mut pos = 0;
    while let Some(rel) = memchr::memchr(b'"', &bytes[pos..]) {
        let quote = pos + rel;
        if quote > 0 {
            let prev = bytes[quote - 1];
            if prev != delimiter && prev != b'\n' && prev != b'\r' {
                return Err(invalid("Invalid CSV quoting"));
            }
        }
        let mut cur = quote + 1;
        loop {
            let Some(rel_inner) = memchr::memchr3(b'"', b'\n', b'\r', &bytes[cur..]) else {
                return Err(invalid("Unterminated CSV quoted field"));
            };
            let hit = cur + rel_inner;
            let byte = bytes[hit];
            if byte == b'\n' || byte == b'\r' {
                return Err(invalid("CSV embedded newlines are not supported"));
            }
            let next = hit + 1;
            if next == bytes.len() {
                return Ok(());
            }
            let after = bytes[next];
            if after == b'"' {
                cur = next + 1;
                continue;
            }
            if after == delimiter || after == b'\n' || after == b'\r' {
                pos = next + 1;
                break;
            }
            return Err(invalid("Invalid CSV quoting"));
        }
    }
    Ok(())
}
