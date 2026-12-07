use thiserror::Error;

#[derive(Error, Debug)]
pub enum QuarkError {
    #[error("Opendal error: {0}")]
    OpendalError(#[from] opendal_core::Error),

    #[error("Quark client error: {0}")]
    QuarkClientError(#[from] quark_client::ClientError),

    #[error("Tonic error: {0}")]
    TonicError(#[from] tonic::transport::Error),
}

pub type Result<T> = std::result::Result<T, QuarkError>;

impl From<QuarkError> for opendal_core::Error {
    fn from(error: QuarkError) -> Self {
        use opendal_core::ErrorKind;
        use quark_client::ClientError;
        use tonic::Code;

        let kind = match &error {
            QuarkError::OpendalError(err) => err.kind(),
            QuarkError::QuarkClientError(ClientError::NotFound(_)) => ErrorKind::NotFound,
            QuarkError::QuarkClientError(ClientError::Rpc(status)) => match status.code() {
                Code::NotFound => ErrorKind::NotFound,
                Code::PermissionDenied | Code::Unauthenticated => ErrorKind::PermissionDenied,
                Code::AlreadyExists => ErrorKind::AlreadyExists,
                Code::ResourceExhausted => ErrorKind::RateLimited,
                _ => ErrorKind::Unexpected,
            },
            QuarkError::QuarkClientError(ClientError::Io(error))
                if error.kind() == std::io::ErrorKind::NotFound =>
            {
                ErrorKind::NotFound
            }
            _ => ErrorKind::Unexpected,
        };

        opendal_core::Error::new(kind, error.to_string())
    }
}
