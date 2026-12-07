//! Quark client library for interacting with the distributed filesystem.
//!
//! This crate provides high-level abstractions for:
//! - Communicating with the coordinator (metadata operations, block allocation)
//! - Communicating with workers (block upload/download)
//! - File upload/download workflows
//!
//! Used by both the CLI and workers (during shuffle operations).

mod context;
mod coordinator;
mod error;
mod identity;
mod reader;
mod worker;
mod writer;

pub use context::{Dataset, JobSubmission, QuarkContext};
pub use coordinator::CoordinatorClient;
pub use error::{ClientError, Result};
pub use identity::ClientIdentity;
pub use reader::BlockReader;
pub use worker::{WorkerClient, WorkerPool};
pub use writer::{BlockWriter, BlockWriterConfig};

pub mod prelude {
    pub use crate::{Dataset, JobSubmission, QuarkContext, Result};
    pub use quark_plan::{
        AggregateExpr, AggregateFunction, CsvOptions, DataType, DatePartUnit, Expr, Field, JobPlan,
        Literal, LogicalPlan, OutputFormat, ScalarFunction, Schema, Sink, SortExpr, asc, avg,
        case_when, col, count, count_if, date_part, date_trunc, desc, extract, lit, max, min,
        octet_length, regexp_replace, sum, to_timestamp_seconds,
    };
}
