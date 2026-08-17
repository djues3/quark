use crate::{JobPlan, PhysicalTaskPlan};
use serde::{Deserialize, Serialize};

pub const PLAN_CODEC_VERSION: u16 = 1;

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub struct PlanEnvelope<T> {
    pub version: u16,
    pub payload: T,
}

impl<T> PlanEnvelope<T> {
    #[must_use]
    pub fn new(payload: T) -> Self {
        Self {
            version: PLAN_CODEC_VERSION,
            payload,
        }
    }
}

pub fn encode_plan(plan: &JobPlan) -> Result<Vec<u8>, CodecError> {
    let envelope = PlanEnvelope::new(plan.clone());
    serde_json::to_vec(&envelope).map_err(|_| CodecError::Serialize)
}

pub fn decode_plan(bytes: &[u8]) -> Result<JobPlan, CodecError> {
    let envelope: PlanEnvelope<JobPlan> =
        serde_json::from_slice(bytes).map_err(|_| CodecError::Deserialize)?;

    if envelope.version != PLAN_CODEC_VERSION {
        return Err(CodecError::UnsupportedVersion(envelope.version));
    }

    Ok(envelope.payload)
}

pub fn encode_physical_task_plan(plan: &PhysicalTaskPlan) -> Result<Vec<u8>, CodecError> {
    let envelope = PlanEnvelope::new(plan.clone());
    serde_json::to_vec(&envelope).map_err(|_| CodecError::Serialize)
}

pub fn decode_physical_task_plan(bytes: &[u8]) -> Result<PhysicalTaskPlan, CodecError> {
    let envelope: PlanEnvelope<PhysicalTaskPlan> =
        serde_json::from_slice(bytes).map_err(|_| CodecError::Deserialize)?;

    if envelope.version != PLAN_CODEC_VERSION {
        return Err(CodecError::UnsupportedVersion(envelope.version));
    }

    Ok(envelope.payload)
}

#[derive(Debug, thiserror::Error, PartialEq)]
pub enum CodecError {
    #[error("unsupported plan codec version {0}")]
    UnsupportedVersion(u16),

    #[error("failed to serialize plan")]
    Serialize,

    #[error("failed to deserialize plan")]
    Deserialize,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        LogicalPlan, OutputFormat, PhysicalTaskKind, Sink, SourcePartition, col, line_schema, lit,
    };

    #[test]
    fn job_plan_round_trips_through_versioned_envelope() {
        let input_schema = line_schema();
        let plan = JobPlan {
            input: LogicalPlan::Filter {
                input: Box::new(LogicalPlan::Lines {
                    input: Box::new(LogicalPlan::TextFile {
                        path: "qfs://logs/app.log".to_string(),
                    }),
                }),
                predicate: col("line").contains(lit("ERROR")),
            },
            input_schema,
            sink: Sink::Save {
                path: "qfs://out/errors".to_string(),
                format: OutputFormat::JsonLines,
            },
        };

        let bytes = encode_plan(&plan).unwrap();
        let decoded = decode_plan(&bytes).unwrap();

        assert_eq!(decoded, plan);
    }

    #[test]
    fn physical_task_plan_round_trips_through_versioned_envelope() {
        let task_plan = PhysicalTaskPlan {
            job_id: "job-1".to_string(),
            stage_id: 0,
            task_id: "job-1-0".to_string(),
            kind: PhysicalTaskKind::ScanWrite {
                input: LogicalPlan::Lines {
                    input: Box::new(LogicalPlan::TextFile {
                        path: "qfs://logs/app.log".to_string(),
                    }),
                },
                sink: Sink::Save {
                    path: "qfs://out/errors".to_string(),
                    format: OutputFormat::JsonLines,
                },
                source: SourcePartition {
                    partition_index: 0,
                    source_path: "qfs://logs/app.log".to_string(),
                    block_id: "block-1".to_string(),
                    is_last_block: true,
                },
            },
        };

        let bytes = encode_physical_task_plan(&task_plan).unwrap();
        let decoded = decode_physical_task_plan(&bytes).unwrap();

        assert_eq!(decoded, task_plan);
    }
}
