use crate::compute::serialize::{RddKind, RddNode};
use crate::compute::traits::{RddBase, RddGraph};
use crate::compute::types::{Dependency, Partition, RddId};
use std::sync::Arc;

#[derive(Debug, Clone)]
pub struct TextFileRdd {
    pub id: RddId,
    pub path: String,
}

impl TextFileRdd {
    #[must_use]
    pub fn new(path: String) -> Self {
        Self {
            id: RddId::new(),
            path,
        }
    }
}

impl RddGraph for TextFileRdd {
    fn id(&self) -> RddId {
        self.id
    }

    fn to_node(&self) -> RddNode {
        RddNode {
            id: self.id,
            parent_ids: vec![],
            kind: RddKind::TextFile {
                path: self.path.clone(),
            },
        }
    }

    fn parents(&self) -> Vec<Arc<dyn RddGraph>> {
        vec![]
    }
}

impl RddBase for TextFileRdd {
    type Item = String;

    fn partitions(&self) -> Vec<Partition> {
        vec![]
    }

    fn dependencies(&self) -> Vec<Dependency> {
        Vec::new()
    }
}
