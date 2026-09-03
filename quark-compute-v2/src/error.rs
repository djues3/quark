use arrow::datatypes::DataType;

#[derive(Debug, thiserror::Error)]
pub enum ComputeError {
    #[error("Placeholder error :)")]
    Placeholder,
    #[error("Arrow error: {0}")]
    ArrowError(#[from] arrow::error::ArrowError),
    #[error("Column index out of bounds")]
    ColumnIndexOutOfBounds,
    #[error("Unsupported data type: {0}")]
    UnsupportedDataType(DataType),
    #[error("Wrong data type expected: {0}")]
    WrongDataType(&'static str),
}

pub type Result<T> = std::result::Result<T, ComputeError>;
