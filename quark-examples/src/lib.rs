//! Shared helpers for the example programs: booting an in-process Quark
//! cluster, running analysis jobs against it, and reading back the results.
//!
//! The library is deliberately small — it only contains the plumbing that
//! every example needs (cluster bootstrapping, job polling, result
//! inspection).

pub mod analysis;
pub mod cluster;
pub mod util;

pub use analysis::{print_tasks, read_sink, wait_for_job};
pub use cluster::{Cluster, Node};
pub use util::get_free_port;
