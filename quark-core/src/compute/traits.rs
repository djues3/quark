use crate::compute::context::QuarkContext;
use crate::compute::rdd::filtered::FilteredRdd;
use crate::compute::rdd::flatmapped::FlatMappedRdd;
use crate::compute::rdd::mapped::MappedRdd;
use crate::compute::rdd::ops::serialized::SerializedOp;
use crate::compute::rdd::value::Value;
use crate::compute::serialize::RddNode;
use crate::compute::types::{Dependency, Partition, RddId};
use std::error::Error;
use std::sync::Arc;

use crate::compute::plan::build_execution_plan;

pub trait MapFn<T, U>: Send + Sync + 'static {
    fn apply(&self, item: T) -> U;
}

pub trait FilterFn<T>: Send + Sync + 'static {
    fn apply(&self, item: T) -> bool;
}

pub trait FlatMapFn<T, U>: Send + Sync + 'static {
    fn apply(&self, item: T) -> impl Iterator<Item = U>;
}

pub trait SerializableOp: Send + Sync + 'static {
    fn to_serialized_op(&self) -> SerializedOp;
}

pub trait RddGraph: Send + Sync {
    fn id(&self) -> RddId;
    fn to_node(&self) -> RddNode;
    fn parents(&self) -> Vec<Arc<dyn RddGraph>>;
}

pub trait RddBase: RddGraph {
    type Item: Send + Sync + 'static;

    fn partitions(&self) -> Vec<Partition>;
    fn dependencies(&self) -> Vec<Dependency>;
}

pub trait Rdd<T>: RddBase {
    fn map<U, Op>(self, op: Op) -> MappedRdd<T, U, Op>
    where
        Op: MapFn<T, U> + SerializableOp,
        U: Send + Sync + 'static;

    fn flat_map<U, Op>(self, op: Op) -> FlatMappedRdd<T, U, Op>
    where
        Op: FlatMapFn<T, U> + SerializableOp,
        U: Send + Sync + 'static;

    fn filter<Op>(self, op: Op) -> FilteredRdd<T, Op>
    where
        Op: FilterFn<T> + SerializableOp;

    fn collect(&self, ctx: &QuarkContext) -> impl Future<Output = Result<Vec<T>, Box<dyn Error>>>
    where
        T: TryFrom<Value, Error = crate::compute::rdd::value::Error>;
}

impl<R> Rdd<R::Item> for R
where
    R: RddBase + Send + Sync + 'static,
{
    fn map<U, Op>(self, op: Op) -> MappedRdd<R::Item, U, Op>
    where
        Op: MapFn<R::Item, U> + SerializableOp,
        U: Send + Sync + 'static,
    {
        MappedRdd::new(Arc::new(self), op)
    }

    fn flat_map<U, Op>(self, op: Op) -> FlatMappedRdd<R::Item, U, Op>
    where
        Op: FlatMapFn<R::Item, U> + SerializableOp,
        U: Send + Sync + 'static,
    {
        FlatMappedRdd::new(Arc::new(self), op)
    }

    fn filter<Op>(self, op: Op) -> FilteredRdd<R::Item, Op>
    where
        Op: FilterFn<R::Item> + SerializableOp,
    {
        FilteredRdd::new(Arc::new(self), op)
    }

    async fn collect(&self, ctx: &QuarkContext) -> Result<Vec<R::Item>, Box<dyn Error>>
    where
        R::Item: TryFrom<Value, Error = crate::compute::rdd::value::Error>,
    {
        let plan = build_execution_plan(self);
        // let plan_bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&plan)
        //     .map_err(|e| {
        //         Box::new(crate::compute::context::ContextError::SerializationError(
        //             e.to_string(),
        //         )) as Box<dyn Error>
        //     })?
        //     .to_vec();

        let job_id = ctx
            .submit_job(&plan)
            .await
            .map_err(|e| Box::new(e) as Box<dyn Error>)?;
        let result = ctx
            .await_job(job_id)
            .await
            .map_err(|e| Box::new(e) as Box<dyn Error>)?;

        let values: Vec<Value> = rkyv::from_bytes::<Vec<Value>, rkyv::rancor::Error>(&result.data)
            .map_err(|e| {
                Box::new(crate::compute::context::ContextError::DeserializationError(
                    e.to_string(),
                )) as Box<dyn Error>
            })?;

        values
            .into_iter()
            .map(|v| R::Item::try_from(v).map_err(|e| Box::new(e) as Box<dyn Error>))
            .collect()
    }
}
