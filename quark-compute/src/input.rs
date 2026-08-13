use quark_plan::{CsvOptions, DataType, Field, LogicalPlan, Schema};

use crate::error::{ComputeError, Result};
use crate::row::Row;
use crate::types::Value;

pub(crate) fn scan_source(plan: &LogicalPlan, input: &[u8]) -> Result<Vec<Row>> {
    match plan {
        LogicalPlan::Lines { input: child } => match child.as_ref() {
            LogicalPlan::TextFile { .. } => Ok(String::from_utf8_lossy(input)
                .lines()
                // TODO: remove this alloc
                .map(|line| Row::line(line.into()))
                .collect()),
            _ => Err(ComputeError::UnsupportedPlan(
                "Lines currently supports only TextFile input".to_string(),
            )),
        },
        LogicalPlan::Csv {
            schema, options, ..
        } => decode_csv(input, schema, options),
        LogicalPlan::JsonLines { schema, .. } => decode_json_lines(input, schema),
        LogicalPlan::TextFile { .. } => Err(ComputeError::UnsupportedPlan(
            "TextFile must be followed by Lines".to_string(),
        )),
        _ => Err(ComputeError::UnsupportedPlan(
            "plan node is not a source scan".to_string(),
        )),
    }
}

pub(crate) fn decode_csv(input: &[u8], schema: &Schema, options: &CsvOptions) -> Result<Vec<Row>> {
    let text = std::str::from_utf8(input).map_err(|error| {
        ComputeError::InvalidStructuredInput(format!("CSV input is not valid UTF-8: {error}"))
    })?;

    if options.delimiter == b'\n' || options.delimiter == b'\r' || options.delimiter == b'"' {
        return Err(ComputeError::InvalidStructuredInput(
            "CSV delimiter cannot be a newline or quote".to_string(),
        ));
    }

    // Let the `csv` crate do the parsing, but treat every record alike: the
    // header, when present, is just the first record and is consumed
    // explicitly below instead of being handled by the reader itself. Width
    // validation is left to the crate's strict default: a record with more or
    // fewer columns than the header is rejected with a positional error. This
    // is stricter than the parser this replaces (which only checked width for
    // headerless files) but the crate's error includes the offending line and
    // column, which the hand-rolled one never had.
    let mut reader = csv::ReaderBuilder::new()
        .delimiter(options.delimiter)
        // set to false since we handle the header separately
        .has_headers(false)
        .from_reader(text.as_bytes());
    let mut records = reader.records();

    // Resolve each schema field to a column position up front. With a header
    // row the schema order and the file order can differ, so columns are
    // looked up by name (which consumes the header record); an empty input
    // has no header, and therefore no rows, so we can stop here. Without a
    // header the schema order *is* the file order, so each field maps to its
    // own index.
    let field_indexes = if options.has_header {
        let header = match records.next() {
            Some(Ok(header)) => header,
            Some(Err(error)) => return Err(csv_error(error)),
            None => return Ok(Vec::new()),
        };
        schema
            .fields()
            .iter()
            .map(|field| {
                header
                    .iter()
                    .position(|name| name == field.name)
                    .ok_or_else(|| {
                        ComputeError::InvalidStructuredInput(format!(
                            "CSV header is missing field {}",
                            field.name
                        ))
                    })
            })
            .collect::<Result<Vec<_>>>()?
    } else {
        (0..schema.fields().len()).collect()
    };

    // Pair each schema field with the column it comes from once. Rows are
    // always decoded in schema order regardless of the column order in the
    // file, and since the pairing is identical for every record it is built
    // here once and reused below rather than rezipped inside the loop.
    let fields: Vec<(&Field, usize)> = schema
        .fields()
        .iter()
        .zip(field_indexes.iter().copied())
        .collect();

    records
        .enumerate()
        .map(|(row_index, record)| {
            let record = record.map_err(csv_error)?;
            // With a header, the crate already enforces that every record has
            // the header's width. Without one there is no reference to compare
            // against, and the crate only checks records against the *first*
            // record's width -- so check every record against the schema
            // width ourselves, which also catches a ragged first record.
            if !options.has_header && record.len() != schema.fields().len() {
                return Err(ComputeError::InvalidStructuredInput(format!(
                    "CSV record {} has {} fields, expected {}",
                    row_index + 1,
                    record.len(),
                    schema.fields().len()
                )));
            }
            let mut row = Row::new();
            for (field, column_index) in fields.iter().copied() {
                row.insert(
                    field.name.clone(),
                    decode_csv_field(record.get(column_index), field, row_index + 1)?,
                );
            }
            Ok(row)
        })
        .collect()
}

fn csv_error(error: csv::Error) -> ComputeError {
    ComputeError::InvalidStructuredInput(error.to_string())
}

fn decode_csv_field(raw: Option<&str>, field: &Field, row_number: usize) -> Result<Value> {
    match raw {
        None | Some("") if field.nullable => Ok(Value::Null),
        None | Some("") => Err(ComputeError::NullabilityViolation(format!(
            "CSV row {row_number} field {} is required",
            field.name
        ))),
        Some(value) => decode_text_value(value, field, format!("CSV row {row_number}")),
    }
}

pub(crate) fn decode_json_lines(input: &[u8], schema: &Schema) -> Result<Vec<Row>> {
    let text = std::str::from_utf8(input).map_err(|error| {
        ComputeError::InvalidStructuredInput(format!(
            "JSON Lines input is not valid UTF-8: {error}"
        ))
    })?;

    text.lines()
        .enumerate()
        .filter(|(_, line)| !line.trim().is_empty())
        .map(|(line_index, line)| {
            let value = serde_json::from_str::<serde_json::Value>(line).map_err(|error| {
                ComputeError::InvalidStructuredInput(format!(
                    "JSON Lines line {} is malformed: {error}",
                    line_index + 1
                ))
            })?;
            let serde_json::Value::Object(object) = value else {
                return Err(ComputeError::InvalidStructuredInput(format!(
                    "JSON Lines line {} is not an object",
                    line_index + 1
                )));
            };

            let mut row = Row::new();
            for field in schema.fields() {
                let value = object.get(&field.name);
                row.insert(
                    field.name.clone(),
                    decode_json_field(value, field, line_index + 1)?,
                );
            }
            Ok(row)
        })
        .collect()
}

fn decode_json_field(
    value: Option<&serde_json::Value>,
    field: &Field,
    line_number: usize,
) -> Result<Value> {
    match value {
        None | Some(serde_json::Value::Null) if field.nullable => Ok(Value::Null),
        None | Some(serde_json::Value::Null) => Err(ComputeError::NullabilityViolation(format!(
            "JSON Lines line {line_number} field {} is required",
            field.name
        ))),
        Some(serde_json::Value::String(value)) => {
            decode_text_value(value, field, format!("JSON Lines line {line_number}"))
        }
        Some(serde_json::Value::Number(value)) => decode_json_number(value, field, line_number),
        Some(serde_json::Value::Bool(value)) => match field.data_type {
            DataType::Boolean => Ok(Value::Boolean(*value)),
            _ => Err(ComputeError::InvalidStructuredInput(format!(
                "JSON Lines line {line_number} field {} cannot decode boolean as {:?}",
                field.name, field.data_type
            ))),
        },
        Some(other) => Err(ComputeError::InvalidStructuredInput(format!(
            "JSON Lines line {line_number} field {} has unsupported value {other}",
            field.name
        ))),
    }
}

fn decode_json_number(
    value: &serde_json::Number,
    field: &Field,
    line_number: usize,
) -> Result<Value> {
    match field.data_type {
        DataType::Int64 => value.as_i64().map(Value::Int64).ok_or_else(|| {
            ComputeError::InvalidStructuredInput(format!(
                "JSON Lines line {line_number} field {} is not an Int64",
                field.name
            ))
        }),
        DataType::Float64 => value.as_f64().map(Value::Float64).ok_or_else(|| {
            ComputeError::InvalidStructuredInput(format!(
                "JSON Lines line {line_number} field {} is not a Float64",
                field.name
            ))
        }),
        _ => Err(ComputeError::InvalidStructuredInput(format!(
            "JSON Lines line {line_number} field {} cannot decode number as {:?}",
            field.name, field.data_type
        ))),
    }
}

fn decode_text_value(value: &str, field: &Field, context: String) -> Result<Value> {
    match field.data_type {
        DataType::Utf8 => Ok(Value::Utf8(value.to_string())),
        DataType::Int64 => value.parse::<i64>().map(Value::Int64).map_err(|error| {
            ComputeError::InvalidStructuredInput(format!(
                "{context} field {} is not an Int64: {error}",
                field.name
            ))
        }),
        DataType::Float64 => value.parse::<f64>().map(Value::Float64).map_err(|error| {
            ComputeError::InvalidStructuredInput(format!(
                "{context} field {} is not a Float64: {error}",
                field.name
            ))
        }),
        DataType::Boolean => value.parse::<bool>().map(Value::Boolean).map_err(|error| {
            ComputeError::InvalidStructuredInput(format!(
                "{context} field {} is not a Boolean: {error}",
                field.name
            ))
        }),
    }
}
