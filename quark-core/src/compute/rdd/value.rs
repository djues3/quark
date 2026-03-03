use serde::{Deserialize, Serialize};

#[derive(
    Clone,
    Debug,
    PartialEq,
    Serialize,
    Deserialize,
    rkyv::Archive,
    rkyv::Serialize,
    rkyv::Deserialize,
)]
pub enum Value {
    Null,
    String(String),
    Int64(i64),
    Float64(f64),
    Boolean(bool),
    // Note: Vec<Value> removed to allow rkyv derives (recursive types are complex in rkyv 0.8)
    // Can be added back later with manual trait implementations if needed
}

impl Value {
    pub fn coerce_to_f64(&self) -> Result<f64, Error> {
        match self {
            Value::Int64(i) => Ok(*i as f64),
            Value::Float64(f) => Ok(*f),
            _ => Err(Error::TypeMismatch {
                expected: "coercible to f64".to_string(),
                found: format!("{self:?}"),
            }),
        }
    }
    #[must_use]
    pub fn type_name(&self) -> String {
        match self {
            Value::Null => "Null".to_string(),
            Value::String(_) => "String".to_string(),
            Value::Int64(_) => "Int64".to_string(),
            Value::Float64(_) => "Float64".to_string(),
            Value::Boolean(_) => "Boolean".to_string(),
        }
    }
}

#[derive(Debug, thiserror::Error, PartialEq, Clone)]
pub enum Error {
    #[error("Type mismatch: expected {expected}, found {found}")]
    TypeMismatch { expected: String, found: String },
    #[error("Unknown type: {0}")]
    UnknownType(String),
    #[error("Conversion error: {0}")]
    Conversion(String),
}

impl TryFrom<Value> for String {
    type Error = Error;

    fn try_from(value: Value) -> Result<Self, Self::Error> {
        match value {
            Value::String(s) => Ok(s),
            _ => Err(Error::TypeMismatch {
                expected: "String".to_string(),
                found: format!("{value:?}"),
            }),
        }
    }
}

impl TryFrom<Value> for i64 {
    type Error = Error;

    fn try_from(value: Value) -> Result<Self, Self::Error> {
        match value {
            Value::Int64(i) => Ok(i),
            _ => Err(Error::TypeMismatch {
                expected: "Int64".to_string(),
                found: format!("{value:?}"),
            }),
        }
    }
}

impl TryFrom<Value> for f64 {
    type Error = Error;

    fn try_from(value: Value) -> Result<Self, Self::Error> {
        match value {
            Value::Float64(f) => Ok(f),
            _ => Err(Error::TypeMismatch {
                expected: "Float64".to_string(),
                found: format!("{value:?}"),
            }),
        }
    }
}

impl TryFrom<Value> for bool {
    type Error = Error;

    fn try_from(value: Value) -> Result<Self, Self::Error> {
        match value {
            Value::Boolean(b) => Ok(b),
            _ => Err(Error::TypeMismatch {
                expected: "Boolean".to_string(),
                found: format!("{value:?}"),
            }),
        }
    }
}
