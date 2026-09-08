//! OpenDAL operator for Quark.
//! Currently supported operations are:
//! - Reading
//! - Stat
//! - Ls

mod backend;
mod config;
mod core;
mod error;
mod lister;
mod reader;

pub use backend::QuarkBackend;
pub use backend::QuarkBuilder;
pub use core::QuarkCore;
pub use error::QuarkError;
pub use lister::QuarkLister;
pub use reader::QuarkReader;

pub const QUARK_SCHEME: &str = "qfs";

pub fn register_quark_service(_registry: &opendal_core::OperatorRegistry) {
    //   registry::register(QUARK_SCHEME)
}
