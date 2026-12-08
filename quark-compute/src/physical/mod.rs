//! Compile task descriptions once; execution uses only index-bound operators.
mod expr;
mod pruning;
mod task;

pub use expr::lower_physical_expr;
pub(crate) use pruning::collect_expr_columns;
pub use pruning::{CsvScanProjection, ScanProjection, prepare_scan};
pub use task::{ExecutionTask, TaskInput, TaskOutput, lower_task};
pub(crate) use task::{lower_final_aggregate_limit_task, lower_final_task};
