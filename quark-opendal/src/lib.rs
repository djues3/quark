//! OpenDAL operator for Quark.
//!
//! Supported operations:
//! - Read (full, range, suffix)
//! - Write (single-shot, multi-chunk streaming, empty files, `if_not_exists`, overwrite)
//! - Stat
//! - List (flat and recursive)
//! - Create directory
//! - Delete (single and recursive)
//! - Rename (overwrite and `if_not_exists`)

mod backend;
mod block_cache;
mod config;
mod core;
mod deleter;
mod error;
mod lister;
mod local_layer;
pub mod metrics;
mod reader;
mod writer;

pub use backend::{QuarkBackend, QuarkBuilder};
pub use block_cache::{BlockMapCache, CachedBlockMap};
pub use config::QuarkConfig;
pub use core::QuarkCore;
pub use deleter::QuarkDeleter;
pub use error::QuarkError;
pub use lister::QuarkLister;
pub use local_layer::LocalBlockLayer;
pub use reader::QuarkReader;
pub use writer::QuarkWriter;

pub const QUARK_SCHEME: &str = "qfs";

pub fn register_quark_service(registry: &opendal_core::OperatorRegistry) {
    registry.register::<QuarkBuilder>(QUARK_SCHEME)
}
