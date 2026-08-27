use std::borrow::Cow;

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

/// A scalar value. String values borrow the input buffer (or the plan's
/// literals) whenever the decoder could avoid copying; computed and
/// deserialized strings are owned.
#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub enum Value<'a> {
    Null,
    Utf8(Cow<'a, str>),
    Int64(i64),
    Float64(f64),
    Boolean(bool),
}

impl Value<'_> {
    /// Detaches the value from whatever buffer it borrows. Used where values
    /// must outlive the scanned input, e.g. at the shuffle boundary.
    pub fn into_owned(self) -> Value<'static> {
        match self {
            Value::Null => Value::Null,
            Value::Utf8(value) => Value::Utf8(Cow::Owned(value.into_owned())),
            Value::Int64(value) => Value::Int64(value),
            Value::Float64(value) => Value::Float64(value),
            Value::Boolean(value) => Value::Boolean(value),
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct PhysicalTaskInput {
    pub source: Vec<u8>,
    pub shuffle_inputs: Vec<Vec<u8>>,
}
