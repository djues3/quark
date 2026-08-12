use quark_plan::OutputFormat;

use crate::error::Result;
use crate::row::Row;
use crate::types::Value;

pub(crate) fn serialize_rows(rows: &[Row], format: OutputFormat) -> Result<Vec<u8>> {
    match format {
        OutputFormat::JsonLines => serialize_json_lines(rows),
        OutputFormat::Csv => Ok(serialize_csv(rows)),
        OutputFormat::Text => Ok(serialize_text(rows)),
    }
}

fn serialize_json_lines(rows: &[Row]) -> Result<Vec<u8>> {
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

fn write_json_value(output: &mut Vec<u8>, value: &Value) -> Result<()> {
    match value {
        Value::Null => serde_json::to_writer(output, &None::<()>)?,
        Value::Utf8(value) => serde_json::to_writer(output, value)?,
        Value::Int64(value) => serde_json::to_writer(output, value)?,
        Value::Float64(value) => serde_json::to_writer(output, value)?,
        Value::Boolean(value) => serde_json::to_writer(output, value)?,
    }
    Ok(())
}

fn serialize_text(rows: &[Row]) -> Vec<u8> {
    rows.iter()
        .map(|row| {
            row.values()
                .map(value_text)
                .fold(String::new(), separate_with('\t'))
        })
        .fold(String::new(), lines)
        .into_bytes()
}

fn serialize_csv(rows: &[Row]) -> Vec<u8> {
    let Some(first) = rows.first() else {
        return Vec::new();
    };

    let csv = std::iter::once(
        first
            .iter()
            .map(|(name, _)| escape_csv_field(name))
            .fold(String::new(), separate_with(',')),
    )
    .chain(rows.iter().map(|row| {
        row.values()
            .map(|value| escape_csv_field(&value_text(value)))
            .fold(String::new(), separate_with(','))
    }))
    .fold(String::new(), lines);
    csv.into_bytes()
}

fn value_text(value: &Value) -> String {
    match value {
        Value::Null => String::new(),
        Value::Utf8(value) => value.clone(),
        Value::Int64(value) => value.to_string(),
        Value::Float64(value) => value.to_string(),
        Value::Boolean(value) => value.to_string(),
    }
}

fn separate_with(c: char) -> impl Fn(String, String) -> String {
    move |mut acc, next| {
        if !acc.is_empty() {
            acc.push(c);
        }
        acc.push_str(&next);
        acc
    }
}

fn lines(mut acc: String, line: String) -> String {
    acc.push_str(&line);
    acc.push('\n');
    acc
}

fn escape_csv_field(value: &str) -> String {
    // CSV requires fields with special characters (comma, quote, CR, LF)
    // to be escaped by quotes (so field: a,b,c becomes "a,b,c" in CSV).
    // Quotes additionally need to be escaped with another quote
    // (field: TV 55" becomes "TV 55""" in CSV).
    if !value
        .bytes()
        .any(|b| matches!(b, b',' | b'"' | b'\n' | b'\r'))
    {
        return value.to_string();
    }

    let mut result = String::with_capacity(value.len() + 2);
    result.push('"');
    for c in value.chars() {
        if c == '"' {
            result.push('"');
        }
        result.push(c);
    }
    result.push('"');
    result
}
