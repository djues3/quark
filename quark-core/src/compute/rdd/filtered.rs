use crate::compute::serialize::{RddKind, RddNode};
use crate::compute::traits::{FilterFn, RddBase, RddGraph, SerializableOp};
use crate::compute::types::{Dependency, Partition, RddId};
use std::marker::PhantomData;
use std::sync::Arc;

pub struct FilteredRdd<T, Op> {
    pub id: RddId,
    pub parent: Arc<dyn RddBase<Item = T>>,
    pub op: Op,
    pub _phantom: PhantomData<T>,
}

impl<T, Op> FilteredRdd<T, Op>
where
    T: Send + Sync + 'static,
    Op: FilterFn<T> + SerializableOp,
{
    pub fn new(parent: Arc<dyn RddBase<Item = T>>, op: Op) -> Self {
        Self {
            id: RddId::new(),
            parent,
            op,
            _phantom: PhantomData,
        }
    }
}

impl<T, Op> RddGraph for FilteredRdd<T, Op>
where
    T: Send + Sync + 'static,
    Op: FilterFn<T> + SerializableOp,
{
    fn id(&self) -> RddId {
        self.id
    }

    fn to_node(&self) -> RddNode {
        RddNode {
            id: self.id,
            parent_ids: vec![self.parent.id()],
            kind: RddKind::Filtered {
                predicate: self.op.to_serialized_op(),
            },
        }
    }

    fn parents(&self) -> Vec<Arc<dyn RddGraph>> {
        vec![self.parent.clone()]
    }
}

impl<T, Op> RddBase for FilteredRdd<T, Op>
where
    T: Send + Sync + 'static,
    Op: FilterFn<T> + SerializableOp,
{
    type Item = T;

    fn partitions(&self) -> Vec<Partition> {
        self.parent.partitions()
    }

    fn dependencies(&self) -> Vec<Dependency> {
        let mut res = vec![Dependency::Narrow {
            parent: self.parent.id(),
        }];
        res.extend(self.parent.dependencies());
        res
    }
}
