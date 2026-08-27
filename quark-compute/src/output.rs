use std::borrow::Cow;

use quark_plan::OutputFormat;

use crate::error::{ComputeError, Result};
use crate::row::Row;
use crate::types::Value;

pub(crate) fn serialize_rows(rows: &[Row<'_>], format: OutputFormat) -> Result<Vec<u8>> {
    serialize_rows_with_header(rows, format, true)
}

/// Like `serialize_rows` but omits the CSV header. Used for the eagerly
/// serialized records chunk of a block; header ownership is resolved later.
pub(crate) fn serialize_rows_without_header(
    rows: &[Row<'_>],
    format: OutputFormat,
) -> Result<Vec<u8>> {
    serialize_rows_with_header(rows, format, false)
}

/// Serializes only the CSV header for `rows`. Other sink formats have no
/// header and return an empty buffer.
pub(crate) fn serialize_rows_header(rows: &[Row<'_>], format: OutputFormat) -> Result<Vec<u8>> {
    match format {
        OutputFormat::Csv => serialize_csv_header(rows),
        OutputFormat::JsonLines | OutputFormat::Text => Ok(Vec::new()),
    }
}

fn serialize_rows_with_header(
    rows: &[Row<'_>],
    format: OutputFormat,
    with_header: bool,
) -> Result<Vec<u8>> {
    match format {
        OutputFormat::JsonLines => serialize_json_lines(rows),
        OutputFormat::Csv => serialize_csv(rows, with_header),
        OutputFormat::Text => serialize_text(rows),
    }
}

fn serialize_json_lines(rows: &[Row<'_>]) -> Result<Vec<u8>> {
    let mut output = Vec::new();
    for row in rows {
        output.push(b'{');
        for (index, (name, value)) in row.iter().enumerate() {
            if index > 0 {
                output.push(b',');
            }
            serde_json::to_writer(&mut output, name)?;
            output.push(b':');
            write_json_value(&mut output, value)?;
        }
        output.push(b'}');
        output.push(b'\n');
    }
    Ok(output)
}

fn write_json_value(output: &mut Vec<u8>, value: &Value<'_>) -> Result<()> {
    match value {
        Value::Null => serde_json::to_writer(output, &None::<()>)?,
        Value::Utf8(value) => serde_json::to_writer(output, value)?,
        Value::Int64(value) => serde_json::to_writer(output, value)?,
        Value::Float64(value) => serde_json::to_writer(output, value)?,
        Value::Boolean(value) => serde_json::to_writer(output, value)?,
    }
    Ok(())
}

// Column names come from the first row (all rows share one schema); every
// following row contributes one record of values. NULL decodes to the empty
// string in `value_text` and is emitted as an empty field.
fn serialize_csv(rows: &[Row<'_>], with_header: bool) -> Result<Vec<u8>> {
    let Some(first) = rows.first() else {
        return Ok(Vec::new());
    };

    let mut writer = csv::Writer::from_writer(Vec::new());
    if with_header {
        writer.write_record(first.iter().map(|(name, _)| name))?;
    }
    for row in rows {
        let values = row.values().map(value_text).collect::<Result<Vec<_>>>()?;
        writer.write_record(values.iter().map(|value| value.as_ref()))?;
    }
    writer_bytes(writer)
}

fn serialize_csv_header(rows: &[Row<'_>]) -> Result<Vec<u8>> {
    let Some(first) = rows.first() else {
        return Ok(Vec::new());
    };

    let mut writer = csv::Writer::from_writer(Vec::new());
    writer.write_record(first.iter().map(|(name, _)| name))?;
    writer_bytes(writer)
}

// TSV is just CSV with a tab delimiter, so the `csv` crate covers both
// formats.
fn serialize_text(rows: &[Row<'_>]) -> Result<Vec<u8>> {
    let mut writer = csv::WriterBuilder::new()
        .delimiter(b'\t')
        .from_writer(Vec::new());
    for row in rows {
        let values = row.values().map(value_text).collect::<Result<Vec<_>>>()?;
        writer.write_record(values.iter().map(|value| value.as_ref()))?;
    }
    writer_bytes(writer)
}

// `into_inner` flushes the writer and hands back the buffer and this function transforms the error
// into `csv::Error`
fn writer_bytes(writer: csv::Writer<Vec<u8>>) -> Result<Vec<u8>> {
    writer
        .into_inner()
        .map_err(|error| ComputeError::Csv(csv::Error::from(error.into_error())))
}

fn value_text<'v>(value: &'v Value<'_>) -> Result<Cow<'v, str>> {
    match value {
        Value::Null => Ok(Cow::Borrowed("")),
        Value::Utf8(value) => {
            if value.contains(['\n', '\r']) {
                return Err(ComputeError::InvalidStructuredInput(format!(
                    "cannot write a value containing a newline to a line-based sink: {value:?}"
                )));
            }
            Ok(Cow::Borrowed(value.as_ref()))
        }
        Value::Int64(value) => Ok(Cow::Owned(value.to_string())),
        Value::Float64(value) => Ok(Cow::Owned(value.to_string())),
        Value::Boolean(value) => Ok(Cow::Owned(value.to_string())),
    }
}
