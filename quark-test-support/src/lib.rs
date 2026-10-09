//! Shared test infrastructure for Quark: booting an in-process cluster (one
//! coordinator plus any number of workers), running analysis jobs against it,
//! and reading results back. This is the home of the workspace's end-to-end
//! tests and the plumbing they share (and that `quark-examples` reuses).
//!
//! The crate is `publish = false` and is meant to be consumed only as a
//! `dev-dependency` (or by `quark-examples`) — never shipped in a binary.

pub mod analysis;
pub mod cluster;
pub mod util;

pub use analysis::{
    print_tasks, read_sink, read_worker_file_containing, wait_for_job, wait_for_terminal_job,
    wait_for_terminal_job_resilient, worker_files_containing,
};
pub use cluster::{
    Cluster, CoordinatorServer, Node, WorkerServer, register_worker, spawn_analysis_worker,
    spawn_analysis_worker_with_compute_threads, spawn_coordinator,
    spawn_coordinator_with_lease_timeout, spawn_worker, spawn_worker_server,
    spawn_worker_with_heartbeat, test_coordinator_config, worker_operator,
};
pub use util::{get_free_port, init_tracing};
