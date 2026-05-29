use quark_plan::{
    BinaryOp, CsvOptions, DataType, Expr, Field, JobPlan, Literal, LogicalPlan, OutputFormat,
    Schema, Sink, UnaryOp,
};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ComputeError {
    #[error("unsupported plan: {0}")]
    UnsupportedPlan(String),
    #[error("unsupported output format: {0}")]
    UnsupportedOutputFormat(String),
    #[error("unknown column: {0}")]
    UnknownColumn(String),
    #[error("invalid expression: {0}")]
    InvalidExpression(String),
    #[error("invalid structured input: {0}")]
    InvalidStructuredInput(String),
    #[error("nullability violation: {0}")]
    NullabilityViolation(String),
    #[error("serialization error: {0}")]
    Serialization(#[from] serde_json::Error),
}

pub type Result<T> = std::result::Result<T, ComputeError>;

#[derive(Clone, Debug)]
pub struct ExecutionTask {
    pub job_id: String,
    pub task_id: String,
    pub partition_index: u32,
    pub partition_path: String,
    pub plan: JobPlan,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TaskOutputFormat {
    JsonLines,
    Csv,
    Text,
}

#[derive(Clone, Debug)]
pub struct TaskOutput {
    pub path: String,
    pub format: TaskOutputFormat,
    pub bytes: Vec<u8>,
    pub row_count: usize,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Null,
    Utf8(String),
    Int64(i64),
    Float64(f64),
    Boolean(bool),
}

#[derive(Clone, Debug, Default)]
struct Row(Vec<(String, Value)>);

impl Row {
    fn new() -> Self {
        Self::default()
    }

    fn line(line: String) -> Self {
        Self(vec![("line".to_string(), Value::Utf8(line))])
    }

    fn get(&self, name: &str) -> Option<&Value> {
        self.0
            .iter()
            .find_map(|(field, value)| (field == name).then_some(value))
    }

    fn insert(&mut self, name: String, value: Value) {
        if let Some((_, existing)) = self.0.iter_mut().find(|(field, _)| field == &name) {
            *existing = value;
        } else {
            self.0.push((name, value));
        }
    }

    fn iter(&self) -> impl Iterator<Item = (&String, &Value)> {
        self.0.iter().map(|(name, value)| (name, value))
    }

    fn values(&self) -> impl Iterator<Item = &Value> {
        self.0.iter().map(|(_, value)| value)
    }
}

pub async fn execute_task(task: ExecutionTask, input: &[u8]) -> Result<TaskOutput> {
    let rows = execute_logical_plan(&task.plan.input, input)?;
    let Sink::Save { path, format } = &task.plan.sink;
    let bytes = serialize_rows(&rows, *format)?;
    let extension = match format {
        OutputFormat::JsonLines => "jsonl",
        OutputFormat::Csv => "csv",
        OutputFormat::Text => "txt",
    };

    Ok(TaskOutput {
        path: format!(
            "{}/part-{}.{}",
            path.trim_end_matches('/'),
            task.partition_index,
            extension
        ),
        format: match format {
            OutputFormat::JsonLines => TaskOutputFormat::JsonLines,
            OutputFormat::Csv => TaskOutputFormat::Csv,
            OutputFormat::Text => TaskOutputFormat::Text,
        },
        bytes,
        row_count: rows.len(),
    })
}

fn execute_logical_plan(plan: &LogicalPlan, input: &[u8]) -> Result<Vec<Row>> {
    match plan {
        LogicalPlan::TextFile { .. }
        | LogicalPlan::Lines { .. }
        | LogicalPlan::Csv { .. }
        | LogicalPlan::JsonLines { .. } => scan_source(plan, input),
        LogicalPlan::Filter {
            input: child,
            predicate,
        } => execute_logical_plan(child, input)?
            .into_iter()
            .filter_map(|row| match eval_expr(predicate, &row) {
                Ok(Value::Boolean(true)) => Some(Ok(row)),
                Ok(Value::Boolean(false) | Value::Null) => None,
                Ok(value) => Some(Err(ComputeError::InvalidExpression(format!(
                    "filter predicate returned {value:?}, expected boolean"
                )))),
                Err(error) => Some(Err(error)),
            })
            .collect(),
        LogicalPlan::Project {
            input: child,
            exprs,
        } => execute_logical_plan(child, input)?
            .into_iter()
            .map(|row| {
                let mut projected = Row::new();
                for expr in exprs {
                    projected.insert(expr_output_name(expr)?, eval_expr(expr, &row)?);
                }
                Ok(projected)
            })
            .collect(),
        LogicalPlan::WithColumn {
            input: child,
            name,
            expr,
        } => execute_logical_plan(child, input)?
            .into_iter()
            .map(|mut row| {
                row.insert(name.clone(), eval_expr(expr, &row)?);
                Ok(row)
            })
            .collect(),
        LogicalPlan::Aggregate { .. } => Err(ComputeError::UnsupportedPlan(
            "Aggregate is not supported by the execution MVP".to_string(),
        )),
    }
}

fn lines(input: &[u8]) -> Vec<String> {
    String::from_utf8_lossy(input)
        .lines()
        .map(ToString::to_string)
        .collect()
}

fn scan_source(plan: &LogicalPlan, input: &[u8]) -> Result<Vec<Row>> {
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

fn decode_csv(input: &[u8], schema: &Schema, options: &CsvOptions) -> Result<Vec<Row>> {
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

fn decode_json_lines(input: &[u8], schema: &Schema) -> Result<Vec<Row>> {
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

fn expr_output_name(expr: &Expr) -> Result<String> {
    match expr {
        Expr::Column(name) => Ok(name.clone()),
        Expr::Alias { alias, .. } => Ok(alias.clone()),
        _ => Err(ComputeError::InvalidExpression(
            "project expressions must be columns or aliases".to_string(),
        )),
    }
}

fn eval_expr(expr: &Expr, row: &Row) -> Result<Value> {
    match expr {
        Expr::Column(name) => row
            .get(name)
            .cloned()
            .ok_or_else(|| ComputeError::UnknownColumn(name.clone())),
        Expr::Literal(literal) => Ok(literal_value(literal)),
        Expr::Alias { expr, .. } => eval_expr(expr, row),
        Expr::Cast { expr, data_type } => cast(eval_expr(expr, row)?, data_type),
        Expr::Unary { op, expr } => eval_unary(*op, eval_expr(expr, row)?),
        Expr::Binary { op, left, right } => {
            eval_binary(*op, eval_expr(left, row)?, eval_expr(right, row)?)
        }
    }
}

fn literal_value(literal: &Literal) -> Value {
    match literal {
        Literal::Null => Value::Null,
        Literal::Utf8(value) => Value::Utf8(value.clone()),
        Literal::Int64(value) => Value::Int64(*value),
        Literal::Float64(value) => Value::Float64(*value),
        Literal::Boolean(value) => Value::Boolean(*value),
    }
}

fn eval_unary(op: UnaryOp, value: Value) -> Result<Value> {
    match op {
        UnaryOp::Not => match value {
            Value::Boolean(value) => Ok(Value::Boolean(!value)),
            other => Err(ComputeError::InvalidExpression(format!(
                "NOT expects boolean, got {other:?}"
            ))),
        },
        UnaryOp::IsNull => Ok(Value::Boolean(value == Value::Null)),
        UnaryOp::IsNotNull => Ok(Value::Boolean(value != Value::Null)),
    }
}

fn eval_binary(op: BinaryOp, left: Value, right: Value) -> Result<Value> {
    match op {
        BinaryOp::Eq => Ok(Value::Boolean(left == right)),
        BinaryOp::NotEq => Ok(Value::Boolean(left != right)),
        BinaryOp::Gt => compare(left, right, |ordering| ordering.is_gt()),
        BinaryOp::GtEq => compare(left, right, |ordering| ordering.is_ge()),
        BinaryOp::Lt => compare(left, right, |ordering| ordering.is_lt()),
        BinaryOp::LtEq => compare(left, right, |ordering| ordering.is_le()),
        BinaryOp::And => bool_binary(left, right, |left, right| left && right),
        BinaryOp::Or => bool_binary(left, right, |left, right| left || right),
        BinaryOp::Contains => match (left, right) {
            (Value::Utf8(haystack), Value::Utf8(needle)) => {
                Ok(Value::Boolean(haystack.contains(&needle)))
            }
            (left, right) => Err(ComputeError::InvalidExpression(format!(
                "contains expects strings, got {left:?} and {right:?}"
            ))),
        },
        BinaryOp::Add => numeric_binary(
            left,
            right,
            |left, right| Ok(left + right),
            |left, right| left + right,
        ),
        BinaryOp::Subtract => numeric_binary(
            left,
            right,
            |left, right| Ok(left - right),
            |left, right| left - right,
        ),
        BinaryOp::Multiply => numeric_binary(
            left,
            right,
            |left, right| Ok(left * right),
            |left, right| left * right,
        ),
        BinaryOp::Divide => numeric_binary(
            left,
            right,
            |left, right| {
                if right == 0 {
                    Err(ComputeError::InvalidExpression(
                        "division by zero".to_string(),
                    ))
                } else {
                    Ok(left / right)
                }
            },
            |left, right| left / right,
        ),
    }
}

fn bool_binary(left: Value, right: Value, op: impl FnOnce(bool, bool) -> bool) -> Result<Value> {
    match (left, right) {
        (Value::Boolean(left), Value::Boolean(right)) => Ok(Value::Boolean(op(left, right))),
        (left, right) => Err(ComputeError::InvalidExpression(format!(
            "boolean operator expects booleans, got {left:?} and {right:?}"
        ))),
    }
}

fn numeric_binary(
    left: Value,
    right: Value,
    int_op: impl FnOnce(i64, i64) -> Result<i64>,
    float_op: impl FnOnce(f64, f64) -> f64,
) -> Result<Value> {
    match (left, right) {
        (Value::Int64(left), Value::Int64(right)) => int_op(left, right).map(Value::Int64),
        (left, right) => {
            let Some(left) = number_as_f64(&left) else {
                return Err(ComputeError::InvalidExpression(format!(
                    "numeric operator received non-number {left:?}"
                )));
            };
            let Some(right) = number_as_f64(&right) else {
                return Err(ComputeError::InvalidExpression(format!(
                    "numeric operator received non-number {right:?}"
                )));
            };
            Ok(Value::Float64(float_op(left, right)))
        }
    }
}

fn compare(
    left: Value,
    right: Value,
    op: impl FnOnce(std::cmp::Ordering) -> bool,
) -> Result<Value> {
    let ordering = match (&left, &right) {
        (Value::Utf8(left), Value::Utf8(right)) => left.cmp(right),
        (Value::Int64(left), Value::Int64(right)) => left.cmp(right),
        _ => {
            let Some(left_number) = number_as_f64(&left) else {
                return Err(ComputeError::InvalidExpression(format!(
                    "comparison received unsupported value {left:?}"
                )));
            };
            let Some(right_number) = number_as_f64(&right) else {
                return Err(ComputeError::InvalidExpression(format!(
                    "comparison received unsupported value {right:?}"
                )));
            };
            return Ok(Value::Boolean(op(left_number
                .partial_cmp(&right_number)
                .ok_or_else(|| {
                ComputeError::InvalidExpression("cannot compare NaN".to_string())
            })?)));
        }
    };

    Ok(Value::Boolean(op(ordering)))
}

fn number_as_f64(value: &Value) -> Option<f64> {
    match value {
        Value::Int64(value) => Some(*value as f64),
        Value::Float64(value) => Some(*value),
        _ => None,
    }
}

fn cast(value: Value, data_type: &DataType) -> Result<Value> {
    match (value, data_type) {
        (Value::Null, _) => Ok(Value::Null),
        (Value::Utf8(value), DataType::Utf8) => Ok(Value::Utf8(value)),
        (Value::Utf8(value), DataType::Int64) => value
            .parse::<i64>()
            .map(Value::Int64)
            .map_err(|error| ComputeError::InvalidExpression(error.to_string())),
        (Value::Utf8(value), DataType::Float64) => value
            .parse::<f64>()
            .map(Value::Float64)
            .map_err(|error| ComputeError::InvalidExpression(error.to_string())),
        (Value::Utf8(value), DataType::Boolean) => value
            .parse::<bool>()
            .map(Value::Boolean)
            .map_err(|error| ComputeError::InvalidExpression(error.to_string())),
        (Value::Int64(value), DataType::Utf8) => Ok(Value::Utf8(value.to_string())),
        (Value::Int64(value), DataType::Int64) => Ok(Value::Int64(value)),
        (Value::Int64(value), DataType::Float64) => Ok(Value::Float64(value as f64)),
        (Value::Int64(value), DataType::Boolean) => Ok(Value::Boolean(value != 0)),
        (Value::Float64(value), DataType::Utf8) => Ok(Value::Utf8(value.to_string())),
        (Value::Float64(value), DataType::Int64) => Ok(Value::Int64(value as i64)),
        (Value::Float64(value), DataType::Float64) => Ok(Value::Float64(value)),
        (Value::Float64(value), DataType::Boolean) => Ok(Value::Boolean(value != 0.0)),
        (Value::Boolean(value), DataType::Utf8) => Ok(Value::Utf8(value.to_string())),
        (Value::Boolean(value), DataType::Int64) => Ok(Value::Int64(i64::from(value))),
        (Value::Boolean(value), DataType::Float64) => Ok(Value::Float64(i64::from(value) as f64)),
        (Value::Boolean(value), DataType::Boolean) => Ok(Value::Boolean(value)),
    }
}

fn serialize_rows(rows: &[Row], format: OutputFormat) -> Result<Vec<u8>> {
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

#[cfg(test)]
mod tests {
    use super::*;
    use quark_plan::{CsvOptions, DataType, Field, Schema, col, line_schema, lit};

    #[tokio::test]
    async fn executes_filter_project_json_lines() {
        let task = task(
            LogicalPlan::Project {
                input: Box::new(LogicalPlan::Filter {
                    input: Box::new(lines_plan()),
                    predicate: col("line").contains(lit("ERROR")),
                }),
                exprs: vec![col("line").alias("message")],
            },
            OutputFormat::JsonLines,
        );

        let output = execute_task(task, b"INFO ok\nERROR broken\nERROR bad\n")
            .await
            .unwrap();

        assert_eq!(output.row_count, 2);
        assert_eq!(
            String::from_utf8(output.bytes).unwrap(),
            "{\"message\":\"ERROR broken\"}\n{\"message\":\"ERROR bad\"}\n"
        );
    }

    #[tokio::test]
    async fn executes_with_column_and_text_output() {
        let task = task(
            LogicalPlan::Project {
                input: Box::new(LogicalPlan::WithColumn {
                    input: Box::new(lines_plan()),
                    name: "is_error".to_string(),
                    expr: col("line").contains(lit("ERROR")),
                }),
                exprs: vec![col("line"), col("is_error")],
            },
            OutputFormat::Text,
        );

        let output = execute_task(task, b"INFO ok\nERROR broken\n")
            .await
            .unwrap();

        assert_eq!(
            String::from_utf8(output.bytes).unwrap(),
            "INFO ok\tfalse\nERROR broken\ttrue\n"
        );
    }

    #[tokio::test]
    async fn executes_structured_filter_with_column_project_json_lines() {
        let task = task(
            LogicalPlan::Project {
                input: Box::new(LogicalPlan::WithColumn {
                    input: Box::new(LogicalPlan::Filter {
                        input: Box::new(csv_plan()),
                        predicate: col("region")
                            .eq(lit("eu-west"))
                            .and(col("status").gt_eq(lit(500_i64))),
                    }),
                    name: "double_status".to_string(),
                    expr: col("status") + col("status"),
                }),
                exprs: vec![
                    col("path"),
                    col("status").cast(DataType::Utf8).alias("status_text"),
                    col("double_status"),
                ],
            },
            OutputFormat::JsonLines,
        );

        let output = execute_task(
            task,
            b"path,status,ratio,active,region\n/ok,200,1.5,true,eu-west\n/fail,500,2.0,false,eu-west\n/skip,503,3.0,true,us-east\n",
        )
        .await
        .unwrap();

        assert_eq!(output.row_count, 1);
        assert_eq!(
            String::from_utf8(output.bytes).unwrap(),
            "{\"path\":\"/fail\",\"status_text\":\"500\",\"double_status\":1000}\n"
        );
    }

    #[tokio::test]
    async fn executes_structured_contains_boolean_and_null_predicates() {
        let task = task(
            LogicalPlan::Project {
                input: Box::new(LogicalPlan::Filter {
                    input: Box::new(LogicalPlan::JsonLines {
                        path: "/requests.jsonl".to_string(),
                        schema: structured_schema(),
                    }),
                    predicate: col("path")
                        .contains(lit("api"))
                        .and(col("active"))
                        .and(col("region").is_null()),
                }),
                exprs: vec![col("path"), col("region")],
            },
            OutputFormat::JsonLines,
        );

        let output = execute_task(
            task,
            b"{\"path\":\"/api/users\",\"status\":200,\"ratio\":1.0,\"active\":true,\"region\":null}\n{\"path\":\"/api/admin\",\"status\":200,\"ratio\":1.0,\"active\":false,\"region\":null}\n{\"path\":\"/home\",\"status\":200,\"ratio\":1.0,\"active\":true,\"region\":null}\n",
        )
        .await
        .unwrap();

        assert_eq!(output.row_count, 1);
        assert_eq!(
            String::from_utf8(output.bytes).unwrap(),
            "{\"path\":\"/api/users\",\"region\":null}\n"
        );
    }

    #[tokio::test]
    async fn serializes_structured_rows_as_csv() {
        let task = task(
            LogicalPlan::Project {
                input: Box::new(LogicalPlan::Csv {
                    path: "/requests.csv".to_string(),
                    schema: Schema::new([
                        Field::new("path", DataType::Utf8, false),
                        Field::new("status", DataType::Int64, false),
                        Field::new("message", DataType::Utf8, true),
                    ])
                    .unwrap(),
                    options: CsvOptions::default(),
                }),
                exprs: vec![col("path"), col("status"), col("message")],
            },
            OutputFormat::Csv,
        );

        let output = execute_task(
            task,
            b"path,status,message\n/ok,200,done\n/fail,500,\"bad, with \"\"quotes\"\"\"\n/empty,204,\n",
        )
        .await
        .unwrap();

        assert_eq!(output.format, TaskOutputFormat::Csv);
        assert_eq!(output.path, "/out/errors/part-7.csv");
        assert_eq!(
            String::from_utf8(output.bytes).unwrap(),
            "path,status,message\n/ok,200,done\n/fail,500,\"bad, with \"\"quotes\"\"\"\n/empty,204,\n"
        );
    }

    #[test]
    fn decodes_csv_with_header_by_schema_name() {
        let rows = decode_csv(
            b"status,path,ratio,active,region\n200,/ok,1.5,true,eu-west\n500,/fail,2.0,false,\n",
            &structured_schema(),
            &CsvOptions::default(),
        )
        .unwrap();

        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].get("path"), Some(&Value::Utf8("/ok".to_string())));
        assert_eq!(rows[0].get("status"), Some(&Value::Int64(200)));
        assert_eq!(rows[0].get("ratio"), Some(&Value::Float64(1.5)));
        assert_eq!(rows[0].get("active"), Some(&Value::Boolean(true)));
        assert_eq!(
            rows[0].get("region"),
            Some(&Value::Utf8("eu-west".to_string()))
        );
        assert_eq!(rows[1].get("region"), Some(&Value::Null));
    }

    #[test]
    fn decodes_csv_without_header_by_schema_order() {
        let rows = decode_csv(
            b"/ok,200,1.5,true,eu-west\n/fail,500,2.0,false,us-east\n",
            &structured_schema(),
            &CsvOptions {
                has_header: false,
                delimiter: b',',
            },
        )
        .unwrap();

        assert_eq!(rows.len(), 2);
        assert_eq!(rows[1].get("path"), Some(&Value::Utf8("/fail".to_string())));
        assert_eq!(rows[1].get("status"), Some(&Value::Int64(500)));
    }

    #[test]
    fn decodes_csv_quoted_fields() {
        let schema = Schema::new([Field::new("message", DataType::Utf8, false)]).unwrap();
        let rows = decode_csv(
            b"message\n\"bad, request with \"\"quotes\"\"\"\n",
            &schema,
            &CsvOptions::default(),
        )
        .unwrap();

        assert_eq!(
            rows[0].get("message"),
            Some(&Value::Utf8("bad, request with \"quotes\"".to_string()))
        );
    }

    #[test]
    fn decodes_json_lines_objects() {
        let rows = decode_json_lines(
            b"{\"path\":\"/ok\",\"status\":200,\"ratio\":1.5,\"active\":true,\"region\":\"eu-west\"}\n{\"path\":\"/fail\",\"status\":500,\"ratio\":2.0,\"active\":false,\"region\":null}\n",
            &structured_schema(),
        )
        .unwrap();

        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].get("status"), Some(&Value::Int64(200)));
        assert_eq!(rows[1].get("region"), Some(&Value::Null));
    }

    #[test]
    fn rejects_missing_non_nullable_json_lines_field() {
        let error = decode_json_lines(
            b"{\"path\":\"/missing-status\",\"ratio\":1.0,\"active\":true}\n",
            &structured_schema(),
        )
        .unwrap_err()
        .to_string();

        assert!(error.contains("field status is required"));
    }

    #[test]
    fn rejects_malformed_csv() {
        let error = decode_csv(
            b"path,status,ratio,active,region\n\"unterminated,200,1.0,true,eu-west\n",
            &structured_schema(),
            &CsvOptions::default(),
        )
        .unwrap_err()
        .to_string();

        assert!(error.contains("ended inside a quoted field"));
    }

    #[test]
    fn rejects_invalid_csv_type_conversion() {
        let error = decode_csv(
            b"path,status,ratio,active,region\n/oops,nope,1.0,true,eu-west\n",
            &structured_schema(),
            &CsvOptions::default(),
        )
        .unwrap_err()
        .to_string();

        assert!(error.contains("field status is not an Int64"));
    }

    #[test]
    fn rejects_int64_division_by_zero_without_panicking() {
        let error = eval_expr(
            &Expr::Binary {
                left: Box::new(lit(10_i64)),
                op: BinaryOp::Divide,
                right: Box::new(lit(0_i64)),
            },
            &Row::new(),
        )
        .unwrap_err()
        .to_string();

        assert!(error.contains("division by zero"));
    }

    fn task(input: LogicalPlan, format: OutputFormat) -> ExecutionTask {
        ExecutionTask {
            job_id: "job".to_string(),
            task_id: "task".to_string(),
            partition_index: 7,
            partition_path: "block".to_string(),
            plan: JobPlan {
                input,
                input_schema: line_schema(),
                sink: Sink::Save {
                    path: "/out/errors".to_string(),
                    format,
                },
            },
        }
    }

    fn lines_plan() -> LogicalPlan {
        LogicalPlan::Lines {
            input: Box::new(LogicalPlan::TextFile {
                path: "/input.log".to_string(),
            }),
        }
    }

    fn csv_plan() -> LogicalPlan {
        LogicalPlan::Csv {
            path: "/requests.csv".to_string(),
            schema: structured_schema(),
            options: CsvOptions::default(),
        }
    }

    fn structured_schema() -> Schema {
        Schema::new([
            Field::new("path", DataType::Utf8, false),
            Field::new("status", DataType::Int64, false),
            Field::new("ratio", DataType::Float64, false),
            Field::new("active", DataType::Boolean, false),
            Field::new("region", DataType::Utf8, true),
        ])
        .unwrap()
    }
}
