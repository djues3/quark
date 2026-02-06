use crate::compute::rdd::ops::serialized::SerializedOp;
use crate::compute::types::RddId;
use serde::{Deserialize, Serialize};
use std::fmt::Debug;

/// A single node in the RDD DAG
#[derive(
    Debug, Clone, Serialize, Deserialize, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub struct RddNode {
    pub id: RddId,
    pub parent_ids: Vec<RddId>,
    pub kind: RddKind,
}

/// The type of RDD operation
#[derive(
    Debug, Clone, Serialize, Deserialize, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub enum RddKind {
    TextFile {
        path: String,
    },

    Mapped {
        op: SerializedOp,
    },

    FlatMapped {
        op: SerializedOp,
    },

    Filtered {
        predicate: SerializedOp,
    },

    Shuffled {
        num_partitions: u32,
        // Could include partitioner info
    },
}

#[derive(Debug, Clone, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct PartitionInfo {
    pub rdd_id: RddId,
    pub index: u32,
    pub preferred_locations: Vec<String>,
}
