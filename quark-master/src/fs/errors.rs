use std::io::Error;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum FileError {
    #[error("Tried to create directory with non directory path")]
    DirectoryError,
    #[error("Tried to create file with a directory-like path")]
    FileError,
    #[error("Cannot modify root directory")]
    RootForbidden,
    #[error("File as parent")]
    FileAsParent,
    #[error("File not found")]
    NotFound,
    #[error("File system probably corrupted, file was directory now is file")]
    PossibleCorruption,
    #[error("Error while traversing file system: {0}")]
    TraversalError(#[from] TraversalError),
    #[error("Specified name already exists")]
    AlreadyExists,
    #[error("Invalid path: {0}")]
    PathError(#[from] PathNormalizationError),
    #[error("Tried to delete directory without recursive mode")]
    NonRecursiveDelete,
    #[error("Trying to delete root is forbidden")]
    CannotDeleteRoot,
    #[error("Tried to append blocks to a directory")]
    AppendBlocksToDirectory,
    #[error(
        "Tried to move parent to child, this cannot be done as it would make a filesystem cycle, or disconnect the nodes"
    )]
    CannotMoveToChild,
    #[error("Invalid path provided")]
    InvalidPath,
    #[error("Failed to append to write-ahead-log: {0}")]
    WalError(#[from] Error),
    #[error("Corrupted format: {0}")]
    Corrupted(String),
}

#[derive(Debug, Error, PartialEq)]
pub enum TraversalError {
    #[error("Tried to walk through File INode")]
    WalkThroughFile,
    #[error("Couldn't find root, filesystem is probably corrupted")]
    RootError,
}
#[derive(Debug, Error, PartialEq)]
pub enum PathNormalizationError {
    #[error("Path must be absolute (start with '/')")]
    NotAbsolute,
    #[error("Invalid UTF-8 character in path")]
    InvalidUtf8,
    #[error("Path cannot be empty")]
    EmptyPath,
    #[error("Path contains null bytes")]
    NullByte,
    #[error("Path prefixes are not supported")]
    PrefixNotSupported,
}
