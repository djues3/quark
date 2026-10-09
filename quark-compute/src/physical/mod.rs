//! Compile task descriptions once; execution uses only index-bound operators.
mod expr;
mod pruning;
mod task;

pub use expr::lower_physical_expr;
pub use pruning::{CsvScanProjection, prepare_scan};
pub(crate) use task::lower_final_task;
pub use task::{ExecutionTask, TaskInput, TaskOutput, lower_task};
