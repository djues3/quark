use quark_plan::{CsvOptions, DataType, Field, LogicalPlan, Schema};

use crate::error::{ComputeError, Result};
use crate::row::Row;
use crate::types::Value;

fn lines(input: &[u8]) -> Vec<String> {
    String::from_utf8_lossy(input)
        .lines()
        .map(ToString::to_string)
        .collect()
}

pub(crate) fn scan_source(plan: &LogicalPlan, input: &[u8]) -> Result<Vec<Row>> {
    match plan {
        LogicalPlan::Lines { input: child } => match child.as_ref() {
            LogicalPlan::TextFile { .. } => Ok(lines(input).into_iter().map(Row::line).collect()),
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
    let mut records = parse_csv_records(text, options.delimiter)?;
    if records.is_empty() {
        return Ok(Vec::new());
    }

    let field_indexes = if options.has_header {
        let header = records.remove(0);
        schema
            .fields()
            .iter()
            .map(|field| {
                header
                    .iter()
                    .position(|name| name == &field.name)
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

    records
        .into_iter()
        .enumerate()
        .map(|(row_index, record)| {
            if !options.has_header && record.len() != schema.fields().len() {
                return Err(ComputeError::InvalidStructuredInput(format!(
                    "CSV record {} has {} fields, expected {}",
                    row_index + 1,
                    record.len(),
                    schema.fields().len()
                )));
            }
            let mut row = Row::new();
            for (field, column_index) in schema.fields().iter().zip(field_indexes.iter().copied()) {
                let raw = record.get(column_index).map(String::as_str);
                row.insert(
                    field.name.clone(),
                    decode_csv_field(raw, field, row_index + 1)?,
                );
            }
            Ok(row)
        })
        .collect()
}

fn parse_csv_records(text: &str, delimiter: u8) -> Result<Vec<Vec<String>>> {
    if delimiter == b'\n' || delimiter == b'\r' || delimiter == b'"' {
        return Err(ComputeError::InvalidStructuredInput(
            "CSV delimiter cannot be a newline or quote".to_string(),
        ));
    }

    let delimiter = delimiter as char;
    let mut records = Vec::new();
    let mut record = Vec::new();
    let mut field = String::new();
    let mut in_quotes = false;
    let mut chars = text.chars().peekable();

    while let Some(ch) = chars.next() {
        if in_quotes {
            if ch == '"' {
                if chars.peek() == Some(&'"') {
                    chars.next();
                    field.push('"');
                } else {
                    in_quotes = false;
                }
            } else {
                field.push(ch);
            }
        } else if ch == '"' && field.is_empty() {
            in_quotes = true;
        } else if ch == delimiter {
            record.push(std::mem::take(&mut field));
        } else if ch == '\n' || ch == '\r' {
            if ch == '\r' && chars.peek() == Some(&'\n') {
                chars.next();
            }
            record.push(std::mem::take(&mut field));
            records.push(std::mem::take(&mut record));
        } else {
            field.push(ch);
        }
    }

    if in_quotes {
        return Err(ComputeError::InvalidStructuredInput(
            "CSV input ended inside a quoted field".to_string(),
        ));
    }
    if !field.is_empty() || !record.is_empty() || text.ends_with(delimiter) {
        record.push(field);
        records.push(record);
    }

    Ok(records)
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
