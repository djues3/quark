use serde::{Deserialize, Serialize};

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    rkyv::Archive,
    rkyv::Serialize,
    rkyv::Deserialize,
)]
#[rkyv(derive(PartialEq, Eq, Hash))]
pub struct RddId(uuid::Uuid);

impl RddId {
    #[must_use]
    pub fn new() -> Self {
        RddId(uuid::Uuid::now_v7())
    }
}

impl Default for RddId {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Partition {
    pub rdd_id: RddId,
    pub index: usize,
    // TODO: change to appropriate type (holds worker address)
    pub preferred_locations: Vec<String>,
}

pub enum Dependency {
    Narrow {
        parent: RddId,
    },
    Wide {
        parent: RddId,
        partitioner: Partitioner,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Partitioner {
    HashPartitioner { num_partitions: usize },
}
