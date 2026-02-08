#[cfg(feature = "executor")]
use crate::compute::rdd::value::Value;
use serde::{Deserialize, Serialize};
/// Serialized representation of operations that can be used on RDDs
#[derive(
    Clone, Debug, Serialize, Deserialize, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub enum SerializedOp {
    // (flat)-map ops
    // String ops
    ToUpperCase,
    ToLowerCase,
    Split { delimiter: String },
    Length,
    // Numeric ops
    Sqrt,
    Abs,
    Floor,
    Mul { multiplier: f64 },
    Add { offset: f64 },
    Pow { exponent: f64 },
    // filter ops
    IsNotEmpty,
}

#[cfg(feature = "executor")]
impl SerializedOp {
    /// Execute as map
    pub fn execute_map(&self, input: Value) -> Result<Value, ExecutionError> {
        match self {
            SerializedOp::ToUpperCase => {
                let s: String = input.try_into()?;
                Ok(Value::String(s.to_uppercase()))
            }
            SerializedOp::ToLowerCase => {
                let s: String = input.try_into()?;
                Ok(Value::String(s.to_lowercase()))
            }
            SerializedOp::Length => {
                let s: String = input.try_into()?;
                Ok(Value::Int64(s.len() as i64))
            }
            SerializedOp::Sqrt => {
                let n = input.coerce_to_f64()?;
                Ok(Value::Float64(n.sqrt()))
            }
            SerializedOp::Abs => {
                let n = input.coerce_to_f64()?;
                Ok(Value::Float64(n.abs()))
            }
            SerializedOp::Floor => {
                let n: f64 = input.try_into()?;
                Ok(Value::Int64(n.floor() as i64))
            }
            SerializedOp::Mul { multiplier } => {
                let n = input.coerce_to_f64()?;
                Ok(Value::Float64(n * multiplier))
            }
            SerializedOp::Add { offset } => {
                let n = input.coerce_to_f64()?;
                Ok(Value::Float64(n + offset))
            }
            SerializedOp::Pow { exponent } => {
                let n: f64 = input.try_into()?;
                Ok(Value::Float64(n.powf(*exponent)))
            }
            SerializedOp::Split { .. } => {
                Err(ExecutionError::WrongMethod("Split is a flat_map operation"))
            }
            SerializedOp::IsNotEmpty => Err(ExecutionError::WrongMethod(
                "IsNotEmpty is a predicate operation",
            )),
        }
    }

    /// Execute as flat_map (1:N transformation)
    pub fn execute_flat_map(&self, input: Value) -> Result<Vec<Value>, ExecutionError> {
        match self {
            SerializedOp::Split { delimiter } => {
                let s: String = input.try_into()?;
                Ok(s.split(delimiter)
                    .map(|p| Value::String(p.to_string()))
                    .collect())
            }
            SerializedOp::IsNotEmpty => Err(ExecutionError::WrongMethod(
                "IsNotEmpty is a predicate operation",
            )),
            // Other ops produce a single output
            other => Ok(vec![other.execute_map(input)?]),
        }
    }

    /// Execute as predicate (for filter)
    pub fn execute_predicate(&self, input: &Value) -> Result<bool, ExecutionError> {
        // To be expanded with predicate operations like IsNotEmpty, GreaterThan, etc.
        match self {
            SerializedOp::IsNotEmpty => match input {
                Value::String(s) => Ok(!s.is_empty()),
                _ => Err(ExecutionError::ValueError(
                    crate::compute::rdd::value::Error::TypeMismatch {
                        expected: "String".to_string(),
                        found: format!("{:?}", input),
                    },
                )),
            },
            _ => Err(ExecutionError::WrongMethod(
                "IsNotEmpty is a predicate operation",
            )),
        }
    }
}

#[derive(Debug, thiserror::Error, PartialEq, Clone)]
pub enum ExecutionError {
    #[error("Tried to use incompatible method: {0}")]
    WrongMethod(&'static str),
    #[error("{0}")]
    ValueError(#[from] crate::compute::rdd::value::Error),
}
