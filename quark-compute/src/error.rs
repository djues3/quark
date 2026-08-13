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
    #[error("csv serialization error: {0}")]
    Csv(#[from] csv::Error),
}

pub type Result<T> = std::result::Result<T, ComputeError>;
