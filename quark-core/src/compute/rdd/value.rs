use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Value {
    String(String),
    Int64(i64),
    Float64(f64),
    Boolean(bool),
    Vec(Vec<Value>),
}

impl Value {
    pub fn coerce_to_f64(&self) -> Result<f64, Error> {
        match self {
            Value::Int64(i) => Ok(*i as f64),
            Value::Float64(f) => Ok(*f),
            _ => Err(Error::TypeMismatch {
                expected: "coercible to f64".to_string(),
                found: format!("{:?}", self),
            }),
        }
    }
}

#[derive(Debug, thiserror::Error)]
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
                found: format!("{:?}", value),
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
                found: format!("{:?}", value),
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
                found: format!("{:?}", value),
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
                found: format!("{:?}", value),
            }),
        }
    }
}

impl<T> TryFrom<Value> for Vec<T>
where
    T: TryFrom<Value>,
    <T as TryFrom<Value>>::Error: std::fmt::Display,
{
    type Error = Error;

    fn try_from(value: Value) -> Result<Self, Self::Error> {
        match value {
            Value::Vec(vec) => vec
                .into_iter()
                .map(|v| T::try_from(v).map_err(|e| Error::Conversion(e.to_string())))
                .collect(),
            _ => Err(Error::TypeMismatch {
                expected: "Vec".to_string(),
                found: format!("{:?}", value),
            }),
        }
    }
}
