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
    pub fn apply_map(&self, value: Value) -> Result<Value, ApplyError> {
        match self {
            SerializedOp::ToLowerCase => match value {
                Value::String(s) => Ok(Value::String(s.to_lowercase())),
                other => Err(ApplyError::TypeError {
                    expected: "String",
                    found: other.type_name(),
                }),
            },
            SerializedOp::ToUpperCase => match value {
                Value::String(s) => Ok(Value::String(s.to_uppercase())),
                other => Err(ApplyError::TypeError {
                    expected: "String",
                    found: other.type_name(),
                }),
            },
            SerializedOp::Length => match value {
                Value::String(s) => Ok(Value::Int64(s.len() as i64)),
                other => Err(ApplyError::TypeError {
                    expected: "String",
                    found: other.type_name(),
                }),
            },
            SerializedOp::Sqrt => {
                let f = value.coerce_to_f64()?;
                Ok(Value::Float64(f.sqrt()))
            }
            SerializedOp::Abs => {
                let f = value.coerce_to_f64()?;
                Ok(Value::Float64(f.abs()))
            }
            SerializedOp::Floor => match value {
                Value::Float64(f) => Ok(Value::Int64(f.floor() as i64)),
                other => Err(ApplyError::TypeError {
                    expected: "Float64",
                    found: other.type_name(),
                }),
            },
            SerializedOp::Mul { multiplier } => {
                let f = value.coerce_to_f64()?;
                Ok(Value::Float64(f * multiplier))
            }
            SerializedOp::Add { offset } => {
                let f = value.coerce_to_f64()?;
                Ok(Value::Float64(f + offset))
            }
            SerializedOp::Pow { exponent } => match value {
                Value::Float64(f) => Ok(Value::Float64(f.powf(*exponent))),
                other => Err(ApplyError::TypeError {
                    expected: "Float64",
                    found: other.type_name(),
                }),
            },
            SerializedOp::Split { .. } => {
                Err(ApplyError::WrongMethod("Split is a flat_map operation"))
            }
            SerializedOp::IsNotEmpty => Err(ApplyError::WrongMethod(
                "IsNotEmpty is a predicate operation",
            )),
        }
    }

    pub fn apply_filter(&self, value: &Value) -> Result<bool, ApplyError> {
        match self {
            SerializedOp::IsNotEmpty => match value {
                Value::String(s) => Ok(!s.is_empty()),
                other => Err(ApplyError::TypeError {
                    expected: "is_not_empty",
                    found: other.type_name(),
                }),
            },
            _ => Err(ApplyError::WrongMethod("Not a filter operation")),
        }
    }

    pub fn apply_flat_map(&self, value: Value) -> Result<Vec<Value>, ApplyError> {
        match self {
            SerializedOp::Split { delimiter } => match value {
                Value::String(s) => Ok(s
                    .split(delimiter.as_str())
                    .map(|p| Value::String(p.to_owned()))
                    .collect()),
                other => Err(ApplyError::TypeError {
                    expected: "split",
                    found: other.type_name(),
                }),
            },
            _ => Err(ApplyError::WrongMethod("Not a flat_map operation")),
        }
    }
}

#[derive(Debug, thiserror::Error, PartialEq, Clone)]
pub enum ApplyError {
    #[error("Tried to use incompatible method: {0}")]
    WrongMethod(&'static str),
    #[error("{0}")]
    ValueError(#[from] crate::compute::rdd::value::Error),
    #[error("Mismatched types: expected {expected}, found {found:?}")]
    TypeError {
        expected: &'static str,
        found: String,
    },
}
