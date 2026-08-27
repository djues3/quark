use std::borrow::Cow;

use quark_plan::{BinaryOp, DataType, Expr, Literal, UnaryOp};

use crate::error::{ComputeError, Result};
use crate::row::Row;
use crate::types::Value;

pub(crate) fn expr_output_name(expr: &Expr) -> Result<&str> {
    match expr {
        Expr::Column(name) => Ok(name),
        Expr::Alias { alias, .. } => Ok(alias),
        _ => Err(ComputeError::InvalidExpression(
            "project expressions must be columns or aliases".to_string(),
        )),
    }
}

/// Evaluates an expression over a row. Column references and string literals
/// clone `Cow`s, so values that borrow the input buffer are propagated as
/// cheap re-borrows; only computed (owned) strings are deep-copied.
pub(crate) fn eval_expr<'a>(expr: &'a Expr, row: &Row<'a>) -> Result<Value<'a>> {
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

fn literal_value(literal: &Literal) -> Value<'_> {
    match literal {
        Literal::Null => Value::Null,
        Literal::Utf8(value) => Value::Utf8(Cow::Borrowed(value)),
        Literal::Int64(value) => Value::Int64(*value),
        Literal::Float64(value) => Value::Float64(*value),
        Literal::Boolean(value) => Value::Boolean(*value),
    }
}

fn eval_unary(op: UnaryOp, value: Value<'_>) -> Result<Value<'_>> {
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

fn eval_binary<'a>(op: BinaryOp, left: Value<'a>, right: Value<'a>) -> Result<Value<'a>> {
    match op {
        BinaryOp::Eq => {
            let (left, right) = coerce_pair(left, right)?;
            Ok(Value::Boolean(
                compare_values(&left, &right)? == std::cmp::Ordering::Equal,
            ))
        }
        BinaryOp::NotEq => {
            let (left, right) = coerce_pair(left, right)?;
            Ok(Value::Boolean(
                compare_values(&left, &right)? != std::cmp::Ordering::Equal,
            ))
        }
        BinaryOp::Gt => compare(left, right, |ordering| ordering.is_gt()),
        BinaryOp::GtEq => compare(left, right, |ordering| ordering.is_ge()),
        BinaryOp::Lt => compare(left, right, |ordering| ordering.is_lt()),
        BinaryOp::LtEq => compare(left, right, |ordering| ordering.is_le()),
        BinaryOp::And => bool_binary(left, right, |left, right| left && right),
        BinaryOp::Or => bool_binary(left, right, |left, right| left || right),
        BinaryOp::Contains => match (left, right) {
            (Value::Utf8(haystack), Value::Utf8(needle)) => {
                Ok(Value::Boolean(haystack.contains(needle.as_ref())))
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

fn bool_binary<'a>(
    left: Value<'a>,
    right: Value<'a>,
    op: impl FnOnce(bool, bool) -> bool,
) -> Result<Value<'a>> {
    match (left, right) {
        (Value::Boolean(left), Value::Boolean(right)) => Ok(Value::Boolean(op(left, right))),
        (left, right) => Err(ComputeError::InvalidExpression(format!(
            "boolean operator expects booleans, got {left:?} and {right:?}"
        ))),
    }
}

fn numeric_binary<'a>(
    left: Value<'a>,
    right: Value<'a>,
    int_op: impl FnOnce(i64, i64) -> Result<i64>,
    float_op: impl FnOnce(f64, f64) -> f64,
) -> Result<Value<'a>> {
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

fn compare<'a>(
    left: Value<'a>,
    right: Value<'a>,
    op: impl FnOnce(std::cmp::Ordering) -> bool,
) -> Result<Value<'a>> {
    let (left, right) = coerce_pair(left, right)?;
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

/// Implicitly coerces a string/number pair for comparison and equality:
/// when one side is `Utf8` and the other is numeric, the string side is parsed
/// into the numeric side's type so that `col("status") >= 200` compares
/// numerically. String/string pairs are left untouched (lexical comparison).
fn coerce_pair<'a>(left: Value<'a>, right: Value<'a>) -> Result<(Value<'a>, Value<'a>)> {
    let left = coerce_string_number(left, &right)?;
    let right = coerce_string_number(right, &left)?;
    Ok((left, right))
}

fn coerce_string_number<'a>(value: Value<'a>, other: &Value<'_>) -> Result<Value<'a>> {
    match (value, other) {
        (Value::Utf8(text), Value::Int64(_)) => {
            text.parse::<i64>().map(Value::Int64).map_err(|error| {
                ComputeError::InvalidExpression(format!("cannot parse {text:?} as Int64: {error}"))
            })
        }
        (Value::Utf8(text), Value::Float64(_)) => {
            text.parse::<f64>().map(Value::Float64).map_err(|error| {
                ComputeError::InvalidExpression(format!(
                    "cannot parse {text:?} as Float64: {error}"
                ))
            })
        }
        (value, _) => Ok(value),
    }
}

pub(crate) fn compare_values(left: &Value<'_>, right: &Value<'_>) -> Result<std::cmp::Ordering> {
    match (left, right) {
        (Value::Utf8(left), Value::Utf8(right)) => Ok(left.cmp(right)),
        (Value::Int64(left), Value::Int64(right)) => Ok(left.cmp(right)),
        (Value::Boolean(left), Value::Boolean(right)) => Ok(left.cmp(right)),
        _ => {
            let Some(left_number) = number_as_f64(left) else {
                return Err(ComputeError::InvalidExpression(format!(
                    "comparison received unsupported value {left:?}"
                )));
            };
            let Some(right_number) = number_as_f64(right) else {
                return Err(ComputeError::InvalidExpression(format!(
                    "comparison received unsupported value {right:?}"
                )));
            };
            left_number
                .partial_cmp(&right_number)
                .ok_or_else(|| ComputeError::InvalidExpression("cannot compare NaN".to_string()))
        }
    }
}

pub(crate) fn number_as_f64(value: &Value<'_>) -> Option<f64> {
    match value {
        Value::Int64(value) => Some(*value as f64),
        Value::Float64(value) => Some(*value),
        _ => None,
    }
}

fn cast<'a>(value: Value<'a>, data_type: &DataType) -> Result<Value<'a>> {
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
        (Value::Int64(value), DataType::Utf8) => Ok(Value::Utf8(value.to_string().into())),
        (Value::Int64(value), DataType::Int64) => Ok(Value::Int64(value)),
        (Value::Int64(value), DataType::Float64) => Ok(Value::Float64(value as f64)),
        (Value::Int64(value), DataType::Boolean) => Ok(Value::Boolean(value != 0)),
        (Value::Float64(value), DataType::Utf8) => Ok(Value::Utf8(value.to_string().into())),
        (Value::Float64(value), DataType::Int64) => Ok(Value::Int64(value as i64)),
        (Value::Float64(value), DataType::Float64) => Ok(Value::Float64(value)),
        (Value::Float64(value), DataType::Boolean) => Ok(Value::Boolean(value != 0.0)),
        (Value::Boolean(value), DataType::Utf8) => Ok(Value::Utf8(value.to_string().into())),
        (Value::Boolean(value), DataType::Int64) => Ok(Value::Int64(i64::from(value))),
        (Value::Boolean(value), DataType::Float64) => Ok(Value::Float64(i64::from(value) as f64)),
        (Value::Boolean(value), DataType::Boolean) => Ok(Value::Boolean(value)),
    }
}
