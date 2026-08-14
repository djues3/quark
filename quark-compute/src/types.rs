use quark_plan::JobPlan;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug)]
pub struct ExecutionTask {
    pub job_id: String,
    pub task_id: String,
    pub partition_index: u32,
    pub partition_path: String,
    pub plan: JobPlan,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TaskOutputFormat {
    JsonLines,
    Csv,
    Text,
}

#[derive(Clone, Debug)]
pub struct TaskOutput {
    pub path: String,
    pub format: TaskOutputFormat,
    pub bytes: Vec<u8>,
    pub row_count: usize,
    /// Some(i) for shuffle partition outputs, None for sink outputs.
    pub shuffle_partition: Option<u32>,
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub enum Value {
    Null,
    Utf8(String),
    Int64(i64),
    Float64(f64),
    Boolean(bool),
}

#[derive(Clone, Debug, Default)]
pub struct PhysicalTaskInput {
    pub source: Vec<u8>,
    pub shuffle_inputs: Vec<Vec<u8>>,
}
