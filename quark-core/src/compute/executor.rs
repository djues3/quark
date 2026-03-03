use crate::compute::plan::ExecutionError;
use crate::compute::rdd::ops::serialized::SerializedOp;
use crate::compute::rdd::value::Value;
use smallvec::{SmallVec, smallvec};

#[derive(Clone, Debug)]
pub enum StageOp {
    Map(SerializedOp),
    Filter(SerializedOp),
    FlatMap(SerializedOp),
}

pub struct FusedPipeline {
    ops: Vec<StageOp>,
}

impl FusedPipeline {
    #[must_use]
    pub fn new(ops: Vec<StageOp>) -> Self {
        Self { ops }
    }

    pub fn apply(&self, input: Value) -> Result<SmallVec<[Value; 1]>, ExecutionError> {
        let mut current: SmallVec<[Value; 1]> = smallvec![input];

        for op in &self.ops {
            match op {
                StageOp::Map(sop) => {
                    for v in &mut current {
                        let owned = std::mem::replace(v, Value::Null);
                        *v = sop.apply_map(owned)?;
                    }
                }
                StageOp::Filter(sop) => {
                    let mut i = 0;
                    while i < current.len() {
                        if sop.apply_filter(&current[i])? {
                            i += 1;
                        } else {
                            current.swap_remove(i);
                        }
                    }
                }
                StageOp::FlatMap(sop) => {
                    let prev = std::mem::take(&mut current);
                    for v in prev {
                        current.extend(sop.apply_flat_map(v)?);
                    }
                }
            }

            if current.is_empty() {
                break;
            }
        }

        Ok(current)
    }
}
