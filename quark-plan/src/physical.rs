use serde::{Deserialize, Serialize};

use crate::{AggregateExpr, Expr, LogicalPlan, Sink};

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub struct PhysicalTaskPlan {
    pub job_id: String,
    pub stage_id: u32,
    pub task_id: String,
    pub kind: PhysicalTaskKind,
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub enum PhysicalTaskKind {
    ScanWrite {
        input: LogicalPlan,
        sink: Sink,
        source: SourcePartition,
    },
    PartialAggregate {
        input: LogicalPlan,
        group_exprs: Vec<Expr>,
        aggr_exprs: Vec<AggregateExpr>,
        source: SourcePartition,
        shuffle: ShuffleSpec,
    },
    FinalAggregate {
        /// Schema immediately before Partial aggregation (after scan transforms).
        aggregate_input_schema: crate::Schema,
        group_exprs: Vec<Expr>,
        aggr_exprs: Vec<AggregateExpr>,
        inputs: Vec<ShuffleInput>,
        sink: Sink,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct SourcePartition {
    pub partition_index: u32,
    pub source_path: String,
    pub block_id: String,
    /// Last nominal block of the file. Scans may extend earlier partitions to
    /// complete their owned records; EOF terminates a final unterminated record.
    pub is_last_block: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct ShuffleSpec {
    pub partition_count: u32,
    pub base_path: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct ShuffleInput {
    pub stage_id: u32,
    pub partition_index: u32,
    pub path: String,
    pub size_bytes: u64,
    pub format: String,
    pub row_count: u64,
}

pub const BATCH_SHUFFLE_FORMAT: &str = "arrow-ipc";
