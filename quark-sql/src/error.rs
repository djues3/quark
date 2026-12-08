use thiserror::Error;

#[derive(Debug, Error)]
pub enum SqlError {
    #[error("SQL parse error: {0}")]
    Parse(#[from] sqlparser::parser::ParserError),

    #[error("unknown table `{0}`")]
    UnknownTable(String),

    #[error("unknown column `{0}`")]
    UnknownColumn(String),

    #[error("ambiguous column `{0}`")]
    AmbiguousColumn(String),

    #[error("unsupported SQL feature: {0}")]
    Unsupported(String),

    #[error("invalid SQL query: {0}")]
    InvalidQuery(String),

    #[error("plan validation error: {0}")]
    Plan(#[from] quark_plan::PlanError),

    #[error("Parquet metadata error: {0}")]
    Parquet(#[from] parquet::errors::ParquetError),

    #[error("Quark client error: {0}")]
    Client(#[from] quark_client::ClientError),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("JSON result decode error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("analysis job `{job_id}` failed: {message}")]
    JobFailed { job_id: String, message: String },
}

pub type Result<T> = std::result::Result<T, SqlError>;
