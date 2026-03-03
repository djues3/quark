use crate::compute::serialize::{RddKind, RddNode};
use crate::compute::traits::{FlatMapFn, RddBase, RddGraph, SerializableOp};
use crate::compute::types::{Dependency, Partition, RddId};
use std::fmt::Debug;
use std::marker::PhantomData;
use std::sync::Arc;

pub struct FlatMappedRdd<T, U, Op> {
    pub id: RddId,
    pub parent: Arc<dyn RddBase<Item = T>>,
    pub op: Op,
    pub _phantom: PhantomData<U>,
}

impl<T, U, Op> FlatMappedRdd<T, U, Op> {
    pub fn new(parent: Arc<dyn RddBase<Item = T>>, op: Op) -> Self {
        Self {
            id: RddId::new(),
            parent,
            op,
            _phantom: PhantomData,
        }
    }
}

impl<T, U, Op> RddGraph for FlatMappedRdd<T, U, Op>
where
    T: Send + Sync + 'static,
    U: Send + Sync + 'static,
    Op: FlatMapFn<T, U> + SerializableOp,
{
    fn id(&self) -> RddId {
        self.id
    }

    fn to_node(&self) -> RddNode {
        RddNode {
            id: self.id,
            parent_ids: vec![self.parent.id()],
            kind: RddKind::FlatMapped {
                op: self.op.to_serialized_op(),
            },
        }
    }

    fn parents(&self) -> Vec<Arc<dyn RddGraph>> {
        vec![self.parent.clone()]
    }
}

impl<T, U, Op> RddBase for FlatMappedRdd<T, U, Op>
where
    T: Send + Sync + 'static,
    U: Send + Sync + 'static,
    Op: FlatMapFn<T, U> + SerializableOp,
{
    type Item = U;

    fn partitions(&self) -> Vec<Partition> {
        self.parent.partitions()
    }

    fn dependencies(&self) -> Vec<Dependency> {
        let mut ret = vec![Dependency::Narrow {
            parent: self.parent.id(),
        }];
        ret.extend(self.parent.dependencies());
        ret
    }
}

impl<T, U, Op> Debug for FlatMappedRdd<T, U, Op>
where
    T: Send + Sync + 'static,
    U: Send + Sync + 'static,
    Op: FlatMapFn<T, U> + SerializableOp,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FlatMappedRdd")
            .field("id", &self.id)
            .field("parent", &self.parent.id())
            .field("op", &self.op.to_serialized_op())
            .finish()
    }
}
