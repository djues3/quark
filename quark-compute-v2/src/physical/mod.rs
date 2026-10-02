//! Compile task descriptions once; execution uses only index-bound operators.
mod expr;
mod task;

pub use expr::lower_physical_expr;
pub use task::{ExecutionTask, TaskInput, TaskOutput, lower_task};
