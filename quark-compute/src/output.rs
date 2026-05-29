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
            serde_json::to_writer(&mut output, &json_value(value))?;
        }
        output.push(b'}');
        output.push(b'\n');
    }
    Ok(output)
}

fn serialize_text(rows: &[Row]) -> Vec<u8> {
    let mut output = String::new();
    for row in rows {
        let fields = row.values().map(value_text).collect::<Vec<_>>();
        output.push_str(&fields.join("\t"));
        output.push('\n');
    }
    output.into_bytes()
}

fn serialize_csv(rows: &[Row]) -> Vec<u8> {
    let mut output = String::new();
    let Some(first) = rows.first() else {
        return output.into_bytes();
    };

    let header = first
        .iter()
        .map(|(name, _)| escape_csv_field(name))
        .collect::<Vec<_>>();
    output.push_str(&header.join(","));
    output.push('\n');

    for row in rows {
        let fields = row
            .values()
            .map(|value| escape_csv_field(&value_text(value)))
            .collect::<Vec<_>>();
        output.push_str(&fields.join(","));
        output.push('\n');
    }

    output.into_bytes()
}

fn escape_csv_field(value: &str) -> String {
    if value.contains(',') || value.contains('"') || value.contains('\n') || value.contains('\r') {
        format!("\"{}\"", value.replace('"', "\"\""))
    } else {
        value.to_string()
    }
}

fn json_value(value: &Value) -> serde_json::Value {
    match value {
        Value::Null => serde_json::Value::Null,
        Value::Utf8(value) => serde_json::Value::String(value.clone()),
        Value::Int64(value) => serde_json::Value::Number((*value).into()),
        Value::Float64(value) => serde_json::Number::from_f64(*value)
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        Value::Boolean(value) => serde_json::Value::Bool(*value),
    }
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
