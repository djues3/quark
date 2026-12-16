//! Batch-native sinks. Arrow owns scalar formatting and quoting; this is not a
//! row-engine fallback or a promise of byte-identical v1 float formatting.
//! CSV headers are emitted once, only when there are output rows. Text is
//! tab-delimited CSV without a header. CSV/text reject embedded record newlines.

use crate::{
    Result,
    error::ComputeError,
    schema::{Schema, TIMESTAMP_DATA_TYPE},
};
use arrow::{
    array::{RecordBatch, StringArray},
    datatypes::DataType,
};
use bytes::Bytes;
use quark_plan::OutputFormat;

pub struct EncodedOutput {
    pub bytes: Bytes,
    pub row_count: usize,
}

fn validate_output_schema(schema: &Schema) -> Result<()> {
    for field in schema.fields() {
        if !matches!(
            field.data_type(),
            DataType::Int64 | DataType::Float64 | DataType::Utf8 | DataType::Boolean
        ) && *field.data_type() != TIMESTAMP_DATA_TYPE
        {
            return Err(ComputeError::UnsupportedDataType(field.data_type().clone()));
        }
    }
    Ok(())
}

/// Drains the entire batch stream without serializing rows, returning the total
/// row count only after every batch has succeeded.
pub fn discard_batches(
    schema: Schema,
    batches: impl IntoIterator<Item = Result<RecordBatch>>,
) -> Result<usize> {
    validate_output_schema(&schema)?;
    let mut row_count = 0usize;
    for batch in batches {
        check_batch(&schema, batch?, &mut row_count)?;
    }
    Ok(row_count)
}

/// Returns output only after the whole stream has succeeded. Null JSON fields
/// are explicit, and zero-column batches retain their number of output records.
pub fn encode_batches(
    schema: Schema,
    batches: impl IntoIterator<Item = Result<RecordBatch>>,
    format: OutputFormat,
) -> Result<EncodedOutput> {
    validate_output_schema(&schema)?;
    let mut bytes = Vec::new();
    let mut row_count = 0usize;
    match format {
        OutputFormat::JsonLines => {
            let mut writer = arrow::json::WriterBuilder::new()
                .with_explicit_nulls(true)
                .build::<_, arrow::json::writer::LineDelimited>(&mut bytes);
            for batch in batches {
                let batch = check_batch(&schema, batch?, &mut row_count)?;
                writer.write(&batch)?;
            }
            writer.finish()?;
        }
        OutputFormat::Csv | OutputFormat::Text => {
            if schema
                .fields()
                .iter()
                .any(|field| field.name().contains(['\n', '\r']))
            {
                return Err(ComputeError::PlanError(
                    "Line-based sink column names cannot contain newlines".into(),
                ));
            }
            let mut writer = arrow::csv::WriterBuilder::new()
                .with_header(format == OutputFormat::Csv && !schema.fields().is_empty())
                .with_delimiter(if format == OutputFormat::Csv {
                    b','
                } else {
                    b'\t'
                })
                .with_null(String::new())
                .build(&mut bytes);
            for batch in batches {
                let batch = check_batch(&schema, batch?, &mut row_count)?;
                for column in batch.columns() {
                    if let Some(strings) = column.as_any().downcast_ref::<StringArray>()
                        && strings
                            .iter()
                            .flatten()
                            .any(|value| value.contains(['\n', '\r']))
                    {
                        return Err(ComputeError::PlanError(
                            "Cannot write embedded newlines to a line-based sink".into(),
                        ));
                    }
                }
                if batch.num_rows() != 0 {
                    writer.write(&batch)?;
                }
            }
            // Arrow's CSV writer flushes at the end of each write.
        }
    }
    Ok(EncodedOutput {
        bytes: bytes.into(),
        row_count,
    })
}

fn check_batch(schema: &Schema, batch: RecordBatch, row_count: &mut usize) -> Result<RecordBatch> {
    if schema.fields() != batch.schema().fields() {
        return Err(ComputeError::PlanError(
            "Sink batch schema changed during execution".into(),
        ));
    }
    *row_count = row_count
        .checked_add(batch.num_rows())
        .ok_or_else(|| ComputeError::PlanError("Sink row count overflow".into()))?;
    Ok(batch)
}
