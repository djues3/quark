use arrow::datatypes::DataType;

#[derive(Debug, thiserror::Error)]
pub enum ComputeError {
    #[error("Placeholder error :)")]
    Placeholder,
    #[error("Arrow error: {0}")]
    ArrowError(#[from] arrow::error::ArrowError),
    #[error("Parquet error: {0}")]
    ParquetError(#[from] parquet::errors::ParquetError),
    #[error("Column index out of bounds")]
    ColumnIndexOutOfBounds,
    #[error("Unsupported data type: {0}")]
    UnsupportedDataType(DataType),
    #[error("Wrong data type expected: {0}")]
    WrongDataType(&'static str),
    #[error("Plan error: {0}")]
    PlanError(String),
    #[error("Invalid structured input: {0}")]
    InvalidStructuredInput(String),
    #[error("Internal error: {0}")]
    InternalError(String),
}

pub type Result<T> = std::result::Result<T, ComputeError>;

/// Returns an internal error with a formatted message.
#[macro_export]
macro_rules! internal_err {
    ($($arg:tt)*) => {
        ::std::result::Result::Err($crate::error::ComputeError::InternalError(
            ::std::format!($($arg)*),
        ))
    };
}
