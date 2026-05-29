//! Error types for the client library.

use thiserror::Error;

/// Result type alias for client operations.
pub type Result<T> = std::result::Result<T, ClientError>;

/// Errors that can occur during client operations.
#[derive(Debug, Error)]
pub enum ClientError {
    /// Failed to connect to the coordinator or worker.
    #[error("connection failed: {0}")]
    Connection(#[from] tonic::transport::Error),

    /// gRPC call returned an error status.
    #[error("rpc error: {0}")]
    Rpc(#[from] tonic::Status),

    /// I/O error (e.g., reading local file).
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    /// Data integrity error (checksum mismatch).
    #[error("checksum mismatch for block {block_id}")]
    ChecksumMismatch { block_id: String },

    /// The requested file or block was not found.
    #[error("not found: {0}")]
    NotFound(String),

    /// The file is locked by another client.
    #[error("file is locked: {0}")]
    FileLocked(String),

    /// Lease expired during operation.
    #[error("lease expired for file {0}")]
    LeaseExpired(String),

    /// No workers available to handle the request.
    #[error("no workers available")]
    NoWorkersAvailable,

    /// Invalid argument provided.
    #[error("invalid argument: {0}")]
    InvalidArgument(String),
}

impl From<quark_plan::PlanError> for ClientError {
    fn from(error: quark_plan::PlanError) -> Self {
        ClientError::InvalidArgument(error.to_string())
    }
}

impl From<quark_plan::CodecError> for ClientError {
    fn from(error: quark_plan::CodecError) -> Self {
        ClientError::InvalidArgument(error.to_string())
    }
}

impl ClientError {
    /// Returns true if this error is retryable.
    #[must_use]
    pub fn is_retryable(&self) -> bool {
        matches!(
            self,
            ClientError::Connection(_) | ClientError::NoWorkersAvailable
        )
    }
}
