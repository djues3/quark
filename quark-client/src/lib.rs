//! Quark client library for interacting with the distributed filesystem.
//!
//! This crate provides high-level abstractions for:
//! - Communicating with the coordinator (metadata operations, block allocation)
//! - Communicating with workers (block upload/download)
//! - File upload/download workflows
//!
//! Used by both the CLI and workers (during shuffle operations).

mod coordinator;
mod error;
mod identity;
mod reader;
mod worker;
mod writer;

pub use coordinator::CoordinatorClient;
pub use error::{ClientError, Result};
pub use identity::ClientIdentity;
pub use reader::BlockReader;
pub use worker::WorkerClient;
pub use writer::{BlockWriter, BlockWriterConfig};

